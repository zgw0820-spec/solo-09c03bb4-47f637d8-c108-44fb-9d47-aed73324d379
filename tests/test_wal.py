"""Unit tests for WAL torn-tail recovery and the segment store.

Run from the repo root:  python3 -m unittest discover -s tests -v
"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from store import (  # noqa: E402
    BaselineIncompleteError,
    ConflictError,
    RoundNotFoundError,
    SegmentStore,
    StaleRoundError,
)
from wal import (  # noqa: E402
    BASELINE_ROUND,
    HEADER_SIZE,
    KIND_PCM,
    KIND_ROUND_OPEN,
    Wal,
)

SEG = 32000  # pretend segment size


def payload(seed: int, size: int = SEG) -> bytes:
    return bytes((seed + i) & 0xFF for i in range(size))


class WalRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "wal.log")

    def tearDown(self):
        self.dir.cleanup()

    def open_wal(self):
        wal = Wal(self.path, SEG)
        wal.open()
        return wal

    def test_append_recover_roundtrip(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        wal.append(1, 1, payload(2))
        wal.append(0, 2, payload(3))
        wal.close()

        wal = self.open_wal()
        entries, offset, discarded = wal.recover()
        self.assertEqual(len(entries), 3)
        self.assertEqual(discarded, 0)
        self.assertEqual(offset, os.path.getsize(self.path))
        self.assertEqual(wal.read_payload(entries[0]), payload(1))
        self.assertEqual(wal.read_payload(entries[2]), payload(3))
        self.assertTrue(all(e.round_id == BASELINE_ROUND for e in entries))
        wal.close()

    def test_round_records_and_open_markers_replay(self):
        wal = self.open_wal()
        wal.append(0, 4, payload(1))
        wal.append(1, 4, payload(2))
        marker = wal.append_round_open(4, 2)
        wal.append(0, 4, payload(3), round_id=2)
        wal.close()
        self.assertEqual(marker.kind, KIND_ROUND_OPEN)
        self.assertEqual(marker.payload_len, 0)

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual(discarded, 0)
        kinds = [e.kind for e in entries]
        self.assertEqual(kinds, [KIND_PCM, KIND_PCM, KIND_ROUND_OPEN, KIND_PCM])
        self.assertEqual(entries[2].round_id, 2)
        self.assertEqual(entries[3].round_id, 2)
        wal.close()

    def test_torn_header_is_truncated(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        good_end = wal.write_offset
        wal.simulate_torn_append(1, 1, payload(2), cut=10)  # half a header
        wal.close()
        self.assertEqual(os.path.getsize(self.path), good_end + 10)

        wal = self.open_wal()
        entries, offset, discarded = wal.recover()
        self.assertEqual(len(entries), 1)
        self.assertEqual(discarded, 10)
        self.assertEqual(os.path.getsize(self.path), good_end)
        wal.close()

    def test_torn_round_marker_is_truncated(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        good_end = wal.write_offset
        marker = wal.build_round_open_record(1, 2)
        cut = 12  # header only partially on disk
        with open(self.path, "ab") as f:
            f.write(marker[:cut])
        wal.close()

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual(len(entries), 1)
        self.assertEqual(discarded, cut)
        self.assertEqual(os.path.getsize(self.path), good_end)
        wal.close()

    def test_torn_payload_is_truncated(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        # full header + part of the payload
        wal.simulate_torn_append(1, 1, payload(2), cut=HEADER_SIZE + 5000)
        wal.close()

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual(len(entries), 1)
        self.assertEqual(discarded, HEADER_SIZE + 5000)
        wal.close()

    def test_corrupt_payload_crc_stops_replay(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        entry2 = wal.append(1, 1, payload(2))
        wal.append(0, 2, payload(3))
        wal.close()
        # flip one byte inside the second record's payload
        with open(self.path, "r+b") as f:
            f.seek(entry2.payload_offset + 100)
            f.write(b"\xaa")

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual([e.segno for e in entries], [1])
        self.assertGreater(discarded, 0)
        wal.close()

    def test_append_after_recovery_lands_at_truncated_end(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        good_end = wal.write_offset
        wal.simulate_torn_append(1, 1, payload(2), cut=17)
        wal.close()

        wal = self.open_wal()
        wal.recover()
        self.assertEqual(wal.write_offset, good_end)
        wal.append(1, 1, payload(9))
        wal.close()

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual(discarded, 0)
        self.assertEqual(len(entries), 2)
        self.assertEqual(wal.read_payload(entries[1]), payload(9))
        wal.close()


class SegmentStoreTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.store = SegmentStore(self.dir.name, SEG)
        self.store.open()

    def tearDown(self):
        self.store.wal.close()
        self.dir.cleanup()

    def reopen(self):
        self.store.wal.close()
        reopened = SegmentStore(self.dir.name, SEG)
        reopened.open()
        return reopened

    def feed_baseline(self, seq=1):
        self.store.put(0, seq, payload(seq * 10 + 1))
        self.store.put(1, seq, payload(seq * 10 + 2))

    def test_duplicate_and_conflict(self):
        p = payload(1)
        self.assertEqual(self.store.put(0, 1, p), "stored")
        self.assertEqual(self.store.put(0, 1, p), "duplicate")
        with self.assertRaises(ConflictError):
            self.store.put(0, 1, payload(99))

    def test_continuous_run_and_missing_channels(self):
        self.store.put(0, 1, payload(1))
        self.store.put(1, 1, payload(2))
        self.store.put(0, 2, payload(3))          # R:2 missing
        self.store.put(0, 3, payload(4))
        self.store.put(1, 3, payload(5))
        segs, entries, next_seg, missing = self.store.continuous_run(1)
        self.assertEqual(segs, [1])
        self.assertEqual(len(entries), 1)
        self.assertEqual(next_seg, 2)
        self.assertEqual(missing, ["R"])
        segs, _, next_seg, missing = self.store.continuous_run(2)
        self.assertEqual(segs, [])
        self.assertEqual(next_seg, 2)
        self.assertEqual(missing, ["R"])

    def test_unpaired_track_survives_restart(self):
        self.store.put(0, 1, payload(1))  # L only
        reopened = self.reopen()
        self.assertEqual(reopened.segments(0), [1])
        self.assertEqual(reopened.segments(1), [])
        reopened.put(1, 1, payload(2))  # pair it up after restart
        segs, _, next_seg, missing = reopened.continuous_run(1)
        self.assertEqual(segs, [1])
        self.assertEqual(next_seg, 2)
        self.assertEqual(missing, ["L", "R"])
        reopened.wal.close()
        self.store = reopened

    # ------------------------------------------------------------- rounds
    def test_open_round_requires_complete_baseline(self):
        self.store.put(0, 5, payload(1))  # R missing
        with self.assertRaises(BaselineIncompleteError):
            self.store.open_round(5)

    def test_round_lifecycle_single_track_keeps_old_version_on_air(self):
        self.feed_baseline(1)
        self.feed_baseline(2)
        rid = self.store.open_round(1)
        self.assertEqual(rid, 2)
        self.assertEqual(self.store.latest_round(1), 2)
        # only one track of the new round: baseline (round 1) still on air
        self.assertEqual(self.store.put_round(2, 0, 1, payload(71)), "stored")
        self.assertEqual(self.store.active_round(1), 1)
        segs, entries, next_seg, missing = self.store.continuous_run(1)
        self.assertEqual(segs, [1, 2])
        self.assertEqual(next_seg, 3)
        # segment 1 is complete via baseline even while round 2 waits on R;
        # the missing header describes the segment after the run
        self.assertEqual(missing, ["L", "R"])
        # same-track resend follows the original idempotency/conflict rules
        self.assertEqual(self.store.put_round(2, 0, 1, payload(71)),
                         "duplicate")
        with self.assertRaises(ConflictError):
            self.store.put_round(2, 0, 1, payload(72))
        # second track completes the round -> new version goes on air
        self.assertEqual(self.store.put_round(2, 1, 1, payload(72)), "stored")
        self.assertEqual(self.store.active_round(1), 2)
        segs, entries, _next, _missing = self.store.continuous_run(1)
        self.assertEqual(self.store.read_payload(entries[0][0]), payload(71))
        self.assertEqual(self.store.read_payload(entries[0][1]), payload(72))

    def test_mix_pair_always_from_same_round(self):
        self.feed_baseline(1)
        self.feed_baseline(2)
        rid2 = self.store.open_round(1)
        self.store.put_round(rid2, 0, 1, payload(81))  # L only
        self.store.put_round(rid2, 1, 1, payload(82))
        rid3 = self.store.open_round(1)                 # another round
        self.store.put_round(rid3, 0, 1, payload(91))  # L only, R missing
        # round 3 incomplete -> round 2 (complete) stays on air
        self.assertEqual(self.store.active_round(1), 2)
        _segs, entries, _next, _missing = self.store.continuous_run(1)
        self.assertEqual(
            self.store.read_payload(entries[0][0]), payload(81),
        )
        self.assertEqual(
            self.store.read_payload(entries[0][1]), payload(82),
        )
        # the rounds board is where the engineer sees the missing current
        # track for a segment already inside the run
        overview = self.store.round_overview()
        self.assertEqual(overview["1"]["latest_round"], rid3)
        self.assertEqual(overview["1"]["rounds"][str(rid3)]["tracks"], ["L"])

    def test_stale_round_rejected_then_survives_restart(self):
        self.feed_baseline(1)
        r2 = self.store.open_round(1)
        self.store.put_round(r2, 0, 1, payload(31))
        self.store.put_round(r2, 1, 1, payload(32))
        r3 = self.store.open_round(1)  # round 2 becomes an old round
        with self.assertRaises(StaleRoundError):
            self.store.put_round(r2, 0, 1, payload(33))  # late fragment
        with self.assertRaises(RoundNotFoundError):
            self.store.put_round(99, 0, 1, payload(34))

        reopened = self.reopen()
        # round-open marker replayed: late old-round fragment still rejected
        with self.assertRaises(StaleRoundError):
            reopened.put_round(r2, 0, 1, payload(33))
        self.assertEqual(reopened.latest_round(1), r3)
        # and the completed round 2 remains the on-air version
        self.assertEqual(reopened.active_round(1), r2)
        # the new round can still be completed after the restart
        reopened.put_round(r3, 0, 1, payload(41))
        reopened.put_round(r3, 1, 1, payload(42))
        self.assertEqual(reopened.active_round(1), r3)
        reopened.wal.close()
        self.store = reopened

    def test_acked_both_tracks_switch_after_restart(self):
        self.feed_baseline(1)
        r2 = self.store.open_round(1)
        self.store.put_round(r2, 0, 1, payload(51))
        self.store.put_round(r2, 1, 1, payload(52))
        self.assertEqual(self.store.active_round(1), r2)
        reopened = self.reopen()
        self.assertEqual(reopened.active_round(1), r2)
        _segs, entries, _next, _missing = reopened.continuous_run(1)
        self.assertEqual(reopened.read_payload(entries[0][0]), payload(51))
        self.assertEqual(reopened.read_payload(entries[0][1]), payload(52))
        reopened.wal.close()
        self.store = reopened

    def test_single_track_round_completed_after_restart(self):
        self.feed_baseline(1)
        r2 = self.store.open_round(1)
        self.store.put_round(r2, 0, 1, payload(61))  # one ACK, then crash
        reopened = self.reopen()
        self.assertEqual(reopened.active_round(1), 1)  # old version on air
        self.assertEqual(reopened.latest_round(1), r2)
        reopened.put_round(r2, 1, 1, payload(62))       #补另一轨
        self.assertEqual(reopened.active_round(1), r2)  # new音 switches
        reopened.wal.close()
        self.store = reopened

    def test_concurrent_rounds_on_different_segments(self):
        self.feed_baseline(1)
        self.feed_baseline(2)
        r1 = self.store.open_round(1)
        r2 = self.store.open_round(2)
        self.assertEqual((r1, r2), (2, 2))
        self.store.put_round(r1, 0, 1, payload(101))
        overview = self.store.round_overview()
        self.assertEqual(overview["1"]["latest_round"], 2)
        self.assertEqual(overview["1"]["rounds"]["2"]["tracks"], ["L"])
        self.assertEqual(overview["2"]["rounds"]["2"]["tracks"], [])


if __name__ == "__main__":
    unittest.main()
