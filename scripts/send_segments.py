#!/usr/bin/env python3
"""Send sample PCM segments to the ingest server (stdlib only).

Baseline (round 1) examples:
  python3 send_segments.py                          # send all, in order
  python3 send_segments.py --shuffle --delay 0.3    # out of order, slowly
  python3 send_segments.py --skip R:7               # leave R track of seg 7 out
  python3 send_segments.py --duplicate 3 --conflict 5

Re-record round examples (an open round is created first, then one PCM
per recorder is uploaded to that round):
  python3 send_segments.py --seq 4 --rounds 1                 # open + L/R
  python3 send_segments.py --seq 4 --round 2 --tracks L       # one track only
  python3 send_segments.py --seq 4 --round 2 --tracks R       # the other later
  python3 send_segments.py --seq 4 --rounds 2                 # open 2 new rounds
  python3 send_segments.py --seq 4 --round 2 --tracks L --duplicate 4
  python3 send_segments.py --seq 4 --round 2 --tracks L --conflict 4
"""

import argparse
import json
import os
import random
import time
import urllib.error
import urllib.request


def parse_skip(values):
    pairs = set()
    for v in values or []:
        track, _, seq = v.partition(":")
        pairs.add((track.upper(), int(seq)))
    return pairs


def post(base, path, payload):
    url = base + path
    req = urllib.request.Request(
        url, data=payload, method="POST",
        headers={"Content-Type": "application/octet-stream"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def post_json(base, path):
    req = urllib.request.Request(url=base + path, method="POST")
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def load_sample(sample_dir, track, seq):
    with open(os.path.join(sample_dir, track, f"{seq:06d}.pcm"), "rb") as f:
        return f.read()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--session", default="default")
    ap.add_argument("--dir", default=os.path.join(os.path.dirname(__file__), "..", "samples"))
    ap.add_argument("--start", type=int, default=1)
    ap.add_argument("--end", type=int, default=12)
    ap.add_argument("--seq", type=int,
                    help="only this segment (implies a single-segment run)")
    ap.add_argument("--tracks", default="LR")
    ap.add_argument("--shuffle", action="store_true")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--skip", action="append", help="e.g. R:7 (repeatable)")
    ap.add_argument("--round", type=int,
                    help="upload into this existing re-record round (>=2)")
    ap.add_argument("--rounds", type=int, default=0,
                    help="open N new re-record rounds for --seq, then upload "
                         "to the newest one")
    ap.add_argument("--duplicate", type=int, metavar="SEQ",
                    help="resend this segment after the run (expect duplicate)")
    ap.add_argument("--conflict", type=int, metavar="SEQ",
                    help="send corrupted content for this segment (expect 409)")
    args = ap.parse_args()

    if args.seq is not None:
        args.start = args.end = args.seq
    if args.round is not None and args.round < 2:
        ap.error("--round must be >= 2 (round 1 is the baseline)")
    if (args.round or args.rounds) and args.seq is None:
        ap.error("re-record uploads need --seq SEG")
    if args.round and args.rounds:
        ap.error("--round and --rounds are mutually exclusive")

    counts = {}

    def report(label, code, body):
        counts[code] = counts.get(code, 0) + 1
        print(f"{label:<10} -> {code} {body[:110]}")

    # ------------------------------------------------ re-record round flow
    if args.rounds or args.round:
        seq = args.seq
        round_id = args.round
        for _ in range(args.rounds):
            code, body = post_json(
                args.base,
                f"/sessions/{args.session}/rounds/{seq}",
            )
            report("open-round", code, body)
            if code == 201:
                round_id = json.loads(body)["round"]
        if round_id is None:
            ap.error("no round to upload to (open failed and no --round given)")
        for track in ("L", "R"):
            if track not in args.tracks:
                continue
            payload = load_sample(args.dir, track, seq)
            code, body = post(
                args.base,
                f"/sessions/{args.session}/rounds/{seq}/{round_id}/{track}",
                payload,
            )
            report(f"R{round_id} {track}:{seq}", code, body)
            if args.delay:
                time.sleep(args.delay)
        if args.duplicate:
            for track in ("L", "R"):
                if track not in args.tracks:
                    continue
                payload = load_sample(args.dir, track, args.duplicate)
                code, body = post(
                    args.base,
                    f"/sessions/{args.session}/rounds/{seq}/{round_id}/{track}",
                    payload,
                )
                report(f"resend R{round_id} {track}", code, body)
        if args.conflict:
            track = "L" if "L" in args.tracks else "R"
            payload = bytearray(load_sample(args.dir, track, args.conflict))
            payload[100:108] = b"\xff" * 8
            code, body = post(
                args.base,
                f"/sessions/{args.session}/rounds/{seq}/{round_id}/{track}",
                bytes(payload),
            )
            report(f"conflict R{round_id} {track}", code, body)
        print("status code counts:", dict(sorted(counts.items())))
        return

    # --------------------------------------------------------- baseline flow
    skip = parse_skip(args.skip)
    jobs = []
    for seq in range(args.start, args.end + 1):
        for track in ("L", "R"):
            if track in args.tracks and (track, seq) not in skip:
                jobs.append((track, seq))
    if args.shuffle:
        random.Random(args.seed).shuffle(jobs)

    for track, seq in jobs:
        payload = load_sample(args.dir, track, seq)
        code, body = post(
            args.base,
            f"/sessions/{args.session}/segments/{track}/{seq}",
            payload,
        )
        report(f"{track}:{seq}", code, body)
        if args.delay:
            time.sleep(args.delay)

    if args.duplicate:
        for track in ("L", "R"):
            payload = load_sample(args.dir, track, args.duplicate)
            code, body = post(
                args.base,
                f"/sessions/{args.session}/segments/{track}/{args.duplicate}",
                payload,
            )
            report(f"resend {track}:{args.duplicate}", code, body)

    if args.conflict:
        payload = bytearray(load_sample(args.dir, "L", args.conflict))
        payload[100:108] = b"\xff" * 8  # same length, different content
        code, body = post(
            args.base,
            f"/sessions/{args.session}/segments/L/{args.conflict}",
            bytes(payload),
        )
        report(f"conflict L:{args.conflict}", code, body)

    print("status code counts:", dict(sorted(counts.items())))


if __name__ == "__main__":
    main()
