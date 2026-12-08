"""Per-session segment store on top of the WAL, with re-record rounds.

A segment has one immutable **baseline version** (round 1), collected via
the legacy ingest API, plus zero or more **re-record rounds** (2, 3, ...)
opened from the web page. Each round is a pair of PCM records (L and R).

Rules implemented here:

* A fragment is accepted only for the segment's *latest* round. Fragments
  for an older round (a late delivery after another round was opened) are
  rejected with :class:`StaleRoundError`, including after a restart —
  round membership is reconstructed purely by replaying WAL records and
  round-open markers.
* Within one round, same track + same content resends are idempotent
  (``'duplicate'``), different content raises :class:`ConflictError`.
* Playback uses the highest round that has BOTH tracks of the segment;
  while a newer round is incomplete the previous complete version stays
  on air. A segment whose baseline is still incomplete is not playable.
* Opening a round requires a complete baseline; multiple rounds may be
  open concurrently (an unfinished round does not block opening another).

Payloads stay in the WAL file (single source of truth) and are read back
with positioned reads, so ingestion and playback never block each other
beyond the short append critical section.
"""

from __future__ import annotations

import hashlib
import os
import threading

from wal import (
    BASELINE_ROUND,
    KIND_PCM,
    KIND_ROUND_OPEN,
    MAX_ROUND,
    Wal,
    WalEntry,
)

TRACKS = {"L": 0, "R": 1}
TRACK_NAMES = {0: "L", 1: "R"}


class ConflictError(Exception):
    """Same round/track/segment already stored with different content."""


class StaleRoundError(Exception):
    """A newer round superseded the round this fragment belongs to."""


class RoundNotFoundError(Exception):
    """The referenced round was never opened for this segment."""


class BaselineIncompleteError(Exception):
    """A re-record round needs a complete baseline (both tracks)."""


class SegmentStore:
    def __init__(self, session_dir: str, segment_bytes: int):
        self.wal = Wal(os.path.join(session_dir, "wal.log"), segment_bytes)
        self._lock = threading.Lock()
        # segno -> round_id -> track -> WalEntry
        self._rounds: dict[int, dict[int, dict[int, WalEntry]]] = {}
        self.recovered_records = 0
        self.recovered_truncated_bytes = 0

    def open(self) -> None:
        self.wal.open()
        entries, _offset, discarded = self.wal.recover()
        with self._lock:
            for entry in entries:
                rounds = self._rounds.setdefault(entry.segno, {})
                if entry.kind == KIND_ROUND_OPEN:
                    # The marker itself is the durable "round opened" fact;
                    # an empty dict means the round has no fragments yet.
                    rounds.setdefault(entry.round_id, {})
                else:
                    tracks = rounds.setdefault(entry.round_id, {})
                    # The WAL never contains conflicts (they are rejected
                    # before append), so first writer wins defensively.
                    tracks.setdefault(entry.track, entry)
            self.recovered_records = len(entries)
            self.recovered_truncated_bytes = discarded

    # ----------------------------------------------------------- helpers
    def _latest_round_locked(self, segno: int) -> int:
        rounds = self._rounds.get(segno)
        if not rounds:
            return BASELINE_ROUND
        return max(rounds)

    def _is_complete_locked(self, tracks: dict[int, WalEntry]) -> bool:
        return 0 in tracks and 1 in tracks

    def _active_round_locked(self, segno: int) -> int | None:
        """Highest fully-collected round for the segment, if any."""
        rounds = self._rounds.get(segno)
        if not rounds:
            return None
        for rid in sorted(rounds, reverse=True):
            if self._is_complete_locked(rounds[rid]):
                return rid
        return None

    # ------------------------------------------------------------- write
    def put(self, track: int, segno: int, payload: bytes) -> str:
        """Legacy ingest: store one baseline (round 1) segment.

        Returns 'stored' or 'duplicate'. Raises ConflictError if the same
        track+segment already exists with different content. Dedup is by
        content SHA-1, exactly as before rounds existed.
        """
        return self._put_round(BASELINE_ROUND, track, segno, payload,
                               require_open=False)

    def open_round(self, segno: int) -> int:
        """Open a new re-record round for a fully-collected segment.

        Returns the new round id. The open fact is fsynced before return,
        so it survives a restart. An unfinished previous round does not
        block opening the next one.
        """
        with self._lock:
            baseline = self._rounds.get(segno, {}).get(BASELINE_ROUND, {})
            if not self._is_complete_locked(baseline):
                raise BaselineIncompleteError(
                    f"segment {segno} baseline is not fully collected "
                    f"(missing: "
                    f"{','.join(TRACK_NAMES[t] for t in (0, 1) if t not in baseline) or 'none'})"
                )
            next_round = self._latest_round_locked(segno) + 1
            if next_round > MAX_ROUND:
                raise ConflictError(f"segment {segno} exhausted round ids")
            self.wal.append_round_open(segno, next_round)
            self._rounds.setdefault(segno, {})[next_round] = {}
            return next_round

    def put_round(self, round_id: int, track: int, segno: int,
                  payload: bytes) -> str:
        """Store one fragment of a re-record round."""
        return self._put_round(round_id, track, segno, payload,
                               require_open=True)

    def _put_round(self, round_id: int, track: int, segno: int,
                   payload: bytes, require_open: bool) -> str:
        digest = hashlib.sha1(payload).hexdigest()
        with self._lock:
            rounds = self._rounds.setdefault(segno, {})
            if require_open and round_id not in rounds:
                raise RoundNotFoundError(
                    f"round {round_id} is not open for segment {segno}"
                )
            latest = self._latest_round_locked(segno)
            if round_id != latest:
                raise StaleRoundError(
                    f"round {round_id} of segment {segno} is closed: "
                    f"round {latest} is the current round, late fragments "
                    f"of older rounds are rejected"
                )
            tracks = rounds.setdefault(round_id, {})
            existing = tracks.get(track)
            if existing is not None:
                if existing.sha1 == digest:
                    return "duplicate"
                raise ConflictError(
                    f"{TRACK_NAMES[track]} segment {segno} round {round_id} "
                    f"already stored with different content"
                )
            entry = self.wal.append(track, segno, payload, round_id)
            tracks[track] = entry
            return "stored"

    # ------------------------------------------------------------- read
    def segments(self, track: int) -> list[int]:
        """Baseline segment numbers held on a track (legacy status view)."""
        with self._lock:
            return sorted(
                segno for segno, rounds in self._rounds.items()
                if track in rounds.get(BASELINE_ROUND, {})
            )

    def segment_numbers(self) -> list[int]:
        with self._lock:
            return sorted(self._rounds)

    def latest_round(self, segno: int) -> int:
        with self._lock:
            return self._latest_round_locked(segno)

    def active_round(self, segno: int) -> int | None:
        with self._lock:
            return self._active_round_locked(segno)

    def baseline_complete(self, segno: int) -> bool:
        with self._lock:
            baseline = self._rounds.get(segno, {}).get(BASELINE_ROUND, {})
            return self._is_complete_locked(baseline)

    def round_overview(self) -> dict:
        """Full round state, used by the status API and the web page."""
        with self._lock:
            out: dict[str, dict] = {}
            for segno in sorted(self._rounds):
                rounds = self._rounds[segno]
                rounds_view = {}
                for rid in sorted(rounds):
                    tracks = rounds[rid]
                    rounds_view[str(rid)] = {
                        "tracks": [TRACK_NAMES[t] for t in sorted(tracks)],
                        "complete": self._is_complete_locked(tracks),
                    }
                out[str(segno)] = {
                    "latest_round": self._latest_round_locked(segno),
                    "active_round": self._active_round_locked(segno),
                    "baseline_complete": self._is_complete_locked(
                        rounds.get(BASELINE_ROUND, {})
                    ),
                    "rounds": rounds_view,
                }
            return out

    def continuous_run(self, start: int):
        """Longest run of segments [start..end] playable as stereo.

        A segment is playable when some round (the highest complete one)
        holds both tracks; both channels of a segment therefore always
        come from the same round/version. Returns
        ``(segs, entries, next_seg, missing_next)`` where ``entries`` holds
        (L-entry, R-entry) pairs snapped under the lock, ``next_seg`` is
        the first segment after the run, and ``missing_next`` lists the
        channels the segment's current (latest) round is still waiting on.
        """
        with self._lock:
            segs: list[int] = []
            entries: list[tuple[WalEntry, WalEntry]] = []
            i = start
            while True:
                rounds = self._rounds.get(i)
                if not rounds:
                    break
                active = self._active_round_locked(i)
                if active is None:
                    break
                tracks = rounds[active]
                segs.append(i)
                entries.append((tracks[0], tracks[1]))
                i += 1
            latest = self._latest_round_locked(i)
            current = self._rounds.get(i, {}).get(latest, {})
            missing = [TRACK_NAMES[t] for t in (0, 1) if t not in current]
        return segs, entries, i, missing

    def read_payload(self, entry: WalEntry) -> bytes:
        return self.wal.read_payload(entry)
