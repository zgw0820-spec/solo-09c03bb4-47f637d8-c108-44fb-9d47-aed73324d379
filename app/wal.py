"""Append-only write-ahead log with CRC-framed records and torn-tail recovery.

Record layout (all integers little-endian)::

    offset  size  field
    0       4     magic  b"PWAL"
    4       1     format version (=1)
    5       1     track  (0 = L, 1 = R; 0 for round-open markers)
    6       2     round id (uint16; 1 = baseline, >=2 = re-record rounds;
                             legacy records carried 0 here and are
                             normalized to 1 on recovery)
    8       4     segment number (uint32, starts at 1)
    12      4     payload length in bytes (uint32; 0 = round-open marker)
    16      4     crc32(payload)
    20      4     crc32(header bytes 0..19)
    24      N     payload (raw PCM); absent for marker records

Two record kinds share the same framing:

* PCM record (``plen == expected_payload_len``): one track of one segment
  of one round.
* round-open marker (``plen == 0``): durable fact that a re-record round
  was opened for a segment; carries no payload. The round state survives
  restarts purely by replaying the log, so late fragments of older rounds
  are rejected after a restart as well.

A record is durable only after ``append()`` returns (write + fsync).
On ``recover()`` the log is scanned from byte 0; the first record that
fails any check (short read, bad magic/version, bad header CRC, bad
payload CRC, unexpected payload length) is treated as a torn tail:
the file is truncated at that record's start offset and everything
from there on is discarded.
"""

from __future__ import annotations

import hashlib
import os
import struct
import zlib
from dataclasses import dataclass

MAGIC = b"PWAL"
VERSION = 1

# Record kinds (derived from the payload length, no extra header byte).
KIND_PCM = "pcm"
KIND_ROUND_OPEN = "round_open"

BASELINE_ROUND = 1  # round 1 is the version collected via the legacy API
MAX_ROUND = 0xFFFF

_HEAD_BODY = struct.Struct("<4sBBHIII")  # everything except the header CRC
_HEAD_CRC = struct.Struct("<I")
HEADER_SIZE = _HEAD_BODY.size + _HEAD_CRC.size  # 24 bytes


@dataclass(frozen=True)
class WalEntry:
    """A validated record's location inside the WAL file."""

    kind: str
    track: int  # 0 = L, 1 = R (0 for round-open markers)
    round_id: int
    segno: int
    payload_offset: int  # absolute file offset of the payload
    payload_len: int
    sha1: str  # "" for marker records


class Wal:
    def __init__(self, path: str, expected_payload_len: int):
        self.path = path
        self.expected_payload_len = expected_payload_len
        self._fd: int | None = None
        self.write_offset = 0  # first byte after the last valid record

    # ---------------------------------------------------------- lifecycle
    @property
    def fd(self) -> int:
        if self._fd is None:
            raise RuntimeError("WAL is not open")
        return self._fd

    def open(self) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        existed = os.path.exists(self.path)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        if not existed:
            # make the directory entry itself durable
            dirfd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dirfd)
            finally:
                os.close(dirfd)

    def close(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    # ------------------------------------------------------------- write
    @staticmethod
    def build_pcm_record(track: int, segno: int, payload: bytes,
                         round_id: int = BASELINE_ROUND) -> bytes:
        body = _HEAD_BODY.pack(
            MAGIC, VERSION, track, round_id, segno,
            len(payload), zlib.crc32(payload),
        )
        return body + _HEAD_CRC.pack(zlib.crc32(body)) + payload

    @staticmethod
    def build_round_open_record(segno: int, round_id: int) -> bytes:
        body = _HEAD_BODY.pack(
            MAGIC, VERSION, 0, round_id, segno, 0, 0,
        )
        return body + _HEAD_CRC.pack(zlib.crc32(body))

    def append(self, track: int, segno: int, payload: bytes,
               round_id: int = BASELINE_ROUND) -> WalEntry:
        """Append one PCM record and fsync. Durable once it returns."""
        record = self.build_pcm_record(track, segno, payload, round_id)
        offset = self.write_offset
        view = memoryview(record)
        written = 0
        while written < len(record):
            written += os.pwrite(self.fd, view[written:], offset + written)
        os.fsync(self.fd)
        self.write_offset = offset + len(record)
        return WalEntry(
            KIND_PCM, track, round_id, segno,
            offset + HEADER_SIZE, len(payload),
            hashlib.sha1(payload).hexdigest(),
        )

    def append_round_open(self, segno: int, round_id: int) -> WalEntry:
        """Append a round-open marker and fsync."""
        record = self.build_round_open_record(segno, round_id)
        offset = self.write_offset
        view = memoryview(record)
        written = 0
        while written < len(record):
            written += os.pwrite(self.fd, view[written:], offset + written)
        os.fsync(self.fd)
        self.write_offset = offset + len(record)
        return WalEntry(
            KIND_ROUND_OPEN, 0, round_id, segno,
            offset + HEADER_SIZE, 0, "",
        )

    def simulate_torn_append(self, track: int, segno: int, payload: bytes,
                             cut: int,
                             round_id: int = BASELINE_ROUND) -> int:
        """DEBUG ONLY: write just the first ``cut`` bytes of a record and
        fsync, mimicking a power cut in the middle of an append. The caller
        is expected to kill the process right after this returns."""
        record = self.build_pcm_record(track, segno, payload, round_id)
        cut = max(1, min(cut, len(record) - 1))  # keep it genuinely torn
        offset = self.write_offset
        view = memoryview(record[:cut])
        written = 0
        while written < cut:
            written += os.pwrite(self.fd, view[written:], offset + written)
        os.fsync(self.fd)
        return offset

    # ---------------------------------------------------------- recovery
    def recover(self) -> tuple[list[WalEntry], int, int]:
        """Replay the log. Returns (valid entries, valid end offset,
        discarded tail bytes). A torn/corrupt tail is truncated in place."""
        size = os.fstat(self.fd).st_size
        entries: list[WalEntry] = []
        offset = 0
        while offset + HEADER_SIZE <= size:
            header = os.pread(self.fd, HEADER_SIZE, offset)
            magic, version, track, round_id, segno, plen, pcrc = \
                _HEAD_BODY.unpack(header[:_HEAD_BODY.size])
            (hcrc,) = _HEAD_CRC.unpack(header[_HEAD_BODY.size:])
            if magic != MAGIC or version != VERSION or track not in (0, 1):
                break
            if zlib.crc32(header[:_HEAD_BODY.size]) != hcrc:
                break
            if plen not in (0, self.expected_payload_len):
                break
            if offset + HEADER_SIZE + plen > size:
                break  # payload only partially written
            if plen == 0:
                # round-open marker: track field is unused, round >= 2
                if round_id < BASELINE_ROUND + 1:
                    break
                entries.append(WalEntry(
                    KIND_ROUND_OPEN, 0, round_id, segno,
                    offset + HEADER_SIZE, 0, "",
                ))
            else:
                payload = os.pread(self.fd, plen, offset + HEADER_SIZE)
                if zlib.crc32(payload) != pcrc:
                    break
                # Legacy records predate rounds: their field was 0, which is
                # the immutable baseline version (round 1).
                rid = round_id if round_id >= BASELINE_ROUND else BASELINE_ROUND
                entries.append(WalEntry(
                    KIND_PCM, track, rid, segno,
                    offset + HEADER_SIZE, plen,
                    hashlib.sha1(payload).hexdigest(),
                ))
            offset += HEADER_SIZE + plen

        discarded = size - offset
        if discarded:
            os.ftruncate(self.fd, offset)
            os.fsync(self.fd)
        self.write_offset = offset
        return entries, offset, discarded

    # ------------------------------------------------------------- read
    def read_payload(self, entry: WalEntry) -> bytes:
        """Positioned read; safe to call while other threads append."""
        return os.pread(self.fd, entry.payload_len, entry.payload_offset)
