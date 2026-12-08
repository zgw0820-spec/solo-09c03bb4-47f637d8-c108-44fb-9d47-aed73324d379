"""FastAPI ingest + re-record rounds + on-demand stereo mix.

Left and right tracks arrive as separate fixed-length PCM segments,
numbered from 1, possibly out of order. Every accepted fragment is
appended to the session WAL and fsynced before the ACK goes out.

Two ingest surfaces share the same WAL:

* the legacy surface (``POST .../segments/{track}/{seq}``) feeds the
  immutable baseline version (round 1) and keeps its original
  first-upload content dedup semantics;
* the re-record surface (``POST .../rounds/{seq}`` plus
  ``.../rounds/{rid}/...``) collects replacement takes. Only the
  segment's latest round accepts fragments; late fragments of older
  rounds are rejected, also after a restart.
"""

from __future__ import annotations

import io
import logging
import os
import re
import threading
import wave

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response

from store import (
    BaselineIncompleteError,
    ConflictError,
    RoundNotFoundError,
    SegmentStore,
    StaleRoundError,
    TRACKS,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("pcm-ingest")

# ------------------------------------------------------------------ config
SAMPLE_RATE = int(os.environ.get("SAMPLE_RATE", "16000"))
SEGMENT_SECONDS = float(os.environ.get("SEGMENT_SECONDS", "1"))
SAMPLE_WIDTH = 2  # bytes, 16-bit little-endian mono per track
SEGMENT_BYTES = int(SAMPLE_RATE * SEGMENT_SECONDS) * SAMPLE_WIDTH
DATA_DIR = os.environ.get("DATA_DIR", "./data")
ENABLE_DEBUG_CRASH = os.environ.get("ENABLE_DEBUG_CRASH", "") == "1"

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

app = FastAPI(title="PCM segment ingest, re-record rounds & stereo mix")

_stores: dict[str, SegmentStore] = {}
_stores_lock = threading.Lock()
_SESSION_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def get_store(session: str) -> SegmentStore:
    if not _SESSION_RE.match(session):
        raise HTTPException(400, "invalid session name")
    with _stores_lock:
        store = _stores.get(session)
        if store is None:
            store = SegmentStore(os.path.join(DATA_DIR, session), SEGMENT_BYTES)
            store.open()
            _stores[session] = store
            log.info(
                "session %r: recovered %d WAL records, discarded %d torn tail bytes",
                session, store.recovered_records, store.recovered_truncated_bytes,
            )
        return store


def _parse_track(track: str) -> int:
    t = TRACKS.get(track.upper())
    if t is None:
        raise HTTPException(400, "track must be L or R")
    return t


def _check_seq(seq: int) -> None:
    if seq < 1:
        raise HTTPException(422, "segment numbers start at 1")


async def _read_payload(request: Request) -> bytes:
    payload = await request.body()
    if len(payload) != SEGMENT_BYTES:
        raise HTTPException(
            422,
            f"segment must be exactly {SEGMENT_BYTES} bytes "
            f"({SAMPLE_RATE} Hz x {SEGMENT_SECONDS}s x {SAMPLE_WIDTH}B), "
            f"got {len(payload)}",
        )
    return payload


# --------------------------------------------------- legacy ingest (round 1)
@app.post("/sessions/{session}/segments/{track}/{seq}", status_code=201)
async def put_segment(session: str, track: str, seq: int, request: Request):
    """Baseline ingest. Original rules unchanged: first upload wins,
    same-content resend is 200 duplicate, different content is 409."""
    t = _parse_track(track)
    _check_seq(seq)
    payload = await _read_payload(request)
    store = get_store(session)
    try:
        result = await run_in_threadpool(store.put, t, seq, payload)
    except ConflictError as exc:
        raise HTTPException(409, str(exc))
    body = {"session": session, "track": track.upper(), "seq": seq,
            "round": 1}
    if result == "duplicate":
        return JSONResponse({**body, "status": "duplicate"}, status_code=200)
    return {**body, "status": "stored"}


# --------------------------------------------------------- re-record rounds
@app.post("/sessions/{session}/rounds/{seq}", status_code=201)
def open_round(session: str, seq: int):
    """Open a new re-record round for a fully-collected segment."""
    _check_seq(seq)
    store = get_store(session)
    try:
        round_id = store.open_round(seq)
    except BaselineIncompleteError as exc:
        raise HTTPException(409, str(exc))
    log.info("session %r: segment %d re-record round %d opened",
             session, seq, round_id)
    return {"session": session, "seq": seq, "round": round_id,
            "status": "opened", "missing_tracks": ["L", "R"]}


@app.post(
    "/sessions/{session}/rounds/{seq}/{round_id}/{track}",
    status_code=201,
)
async def put_round_fragment(session: str, seq: int, round_id: int,
                             track: str, request: Request):
    """Upload one track of one re-record round.

    Only the segment's latest round accepts fragments; late fragments of
    superseded rounds get 409 (also after a restart).
    """
    t = _parse_track(track)
    _check_seq(seq)
    if round_id < 2:
        raise HTTPException(422, "re-record round ids start at 2")
    payload = await _read_payload(request)
    store = get_store(session)
    try:
        result = await run_in_threadpool(
            store.put_round, round_id, t, seq, payload
        )
    except RoundNotFoundError as exc:
        raise HTTPException(404, str(exc))
    except (StaleRoundError, ConflictError) as exc:
        raise HTTPException(409, str(exc))
    body = {"session": session, "track": track.upper(), "seq": seq,
            "round": round_id}
    if result == "duplicate":
        return JSONResponse({**body, "status": "duplicate"}, status_code=200)
    latest = store.latest_round(seq)
    state = store.round_overview().get(str(seq))
    missing = [
        name for name in ("L", "R")
        if name not in state["rounds"][str(round_id)]["tracks"]
    ]
    return {**body, "status": "stored", "latest_round": latest,
            "missing_tracks": missing}


@app.get("/sessions/{session}/rounds")
def rounds_status(session: str):
    """Per-segment round board: current round, active version, missing track."""
    store = get_store(session)
    overview = store.round_overview()
    board = []
    for seq, info in overview.items():
        latest = info["latest_round"]
        latest_tracks = info["rounds"][str(latest)]["tracks"]
        missing = [name for name in ("L", "R") if name not in latest_tracks]
        board.append({
            "seq": int(seq),
            "latest_round": latest,
            "active_round": info["active_round"],
            "baseline_complete": info["baseline_complete"],
            "missing_tracks": missing,
            "rounds": info["rounds"],
        })
    return {"session": session, "segments": board}


# -------------------------------------------------------------------- mix
def _interleave(left: bytes, right: bytes) -> bytearray:
    """Interleave two mono 16-bit LE tracks into stereo frames."""
    frame = bytearray(len(left) * 2)
    frame[0::4] = left[0::2]
    frame[1::4] = left[1::2]
    frame[2::4] = right[0::2]
    frame[3::4] = right[1::2]
    return frame


def _build_wav(store: SegmentStore, entries) -> bytes:
    stereo = bytearray()
    for l_entry, r_entry in entries:
        stereo += _interleave(
            store.read_payload(l_entry), store.read_payload(r_entry)
        )
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(2)
        wav.setsampwidth(SAMPLE_WIDTH)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(bytes(stereo))
    return buf.getvalue()


@app.get("/sessions/{session}/mix")
def mix(session: str, start: int = 1):
    if start < 1:
        raise HTTPException(422, "start segment must be >= 1")
    store = get_store(session)
    segs, entries, next_seg, missing = store.continuous_run(start)
    headers = {
        "X-Mix-Next-Segment": str(next_seg),
        "X-Mix-Next-Missing-Channels": ",".join(missing),
    }
    if not segs:
        return JSONResponse(
            {
                "detail": f"no complete segments from {start}",
                "next_segment": next_seg,
                "missing_channels": missing,
            },
            status_code=404,
            headers=headers,
        )
    # Both tracks of every mixed segment come from the same round.
    versions = [store.active_round(s) for s in segs]
    wav_bytes = _build_wav(store, entries)
    headers.update({
        "X-Mix-Start-Segment": str(segs[0]),
        "X-Mix-End-Segment": str(segs[-1]),
        "X-Mix-Segment-Count": str(len(segs)),
        "X-Mix-Segment-Rounds": ",".join(str(v) for v in versions),
    })
    return Response(content=wav_bytes, media_type="audio/wav", headers=headers)


# ------------------------------------------------------------------ status
@app.get("/sessions/{session}/status")
def status(session: str):
    store = get_store(session)
    left = store.segments(0)
    right = store.segments(1)
    both = set(left) & set(right)
    prefix = 0
    while prefix + 1 in both:
        prefix += 1
    return {
        "session": session,
        "spec": {
            "sample_rate": SAMPLE_RATE,
            "segment_seconds": SEGMENT_SECONDS,
            "sample_width": SAMPLE_WIDTH,
            "segment_bytes": SEGMENT_BYTES,
        },
        "tracks": {"L": left, "R": right},
        "complete_prefix_from_1": prefix,
        "rounds": store.round_overview(),
        "wal": {
            "valid_bytes": store.wal.write_offset,
            "recovered_records": store.recovered_records,
            "recovered_truncated_bytes": store.recovered_truncated_bytes,
        },
    }


# ----------------------------------------------------------- debug: crash
if ENABLE_DEBUG_CRASH:
    @app.post("/debug/crash")
    def debug_crash(session: str, track: str, seq: int, cut: int = 10,
                    round: int = 1):  # noqa: A002 - query param name kept
        """Write a torn WAL record, fsync, then die (simulated power cut)."""
        t = _parse_track(track)
        store = get_store(session)
        round_id = round
        payload = bytes((i * 31 + seq) & 0xFF for i in range(SEGMENT_BYTES))
        offset = store.wal.simulate_torn_append(
            t, seq, payload, cut, round_id
        )
        log.warning(
            "simulated crash: wrote %d torn bytes (round %d) at WAL offset "
            "%d, exiting", cut, round_id, offset,
        )
        os._exit(1)


# ------------------------------------------------------------------- page
@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
