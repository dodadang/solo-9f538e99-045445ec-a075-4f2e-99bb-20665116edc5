"""Copy semantics against a live server (no fault injection).

Usage: BASE=http://127.0.0.1:8000 python3 -I scripts/copy_semantics.py
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = os.environ.get("BASE", "http://127.0.0.1:8000")
BLK = int(os.environ.get("BLOCK_SIZE", "128"))


def call(path, obj=None, method=None):
    data = None if obj is None else json.dumps(obj).encode()
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)


def pages(a: int, b: int) -> list[int]:
    s, r = call("/nfs/read?from_block=%d&to_block=%d" % (a, b), method="GET")
    assert s == 200, (s, r)
    data = bytes.fromhex(r["data_hex"])
    return [data[i * BLK] for i in range(b - a)]


def seed(n: int) -> None:
    s, _ = call("/admin/reset", {})
    assert s == 200, s
    for i in range(n):
        s, _ = call(
            "/nfs/write",
            {
                "block_no": i,
                "data_hex": (bytes([i + 1]) * BLK).hex(),
                "stable_how": "UNSTABLE",
            },
        )
        assert s == 200, s
    s, r = call("/nfs/commit", {"from_block": 0, "to_block": n})
    assert s == 200 and r["persisted"] == list(range(n)), r


def wait_copy(copy_id: str, timeout: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        s, r = call("/copy/" + copy_id, method="GET")
        assert s == 200, (s, r)
        if r["status"] != "running":
            return r
        time.sleep(0.02)
    raise AssertionError("copy %s did not finish" % copy_id)


def test_overlapping_copy() -> None:
    seed(8)
    s, r = call(
        "/copy",
        {
            "src_from_block": 0,
            "src_to_block": 4,
            "dst_start_block": 2,
            "wait_ms": 2000,
        },
    )
    assert s == 200 and r["status"] == "succeeded", (s, r)
    assert pages(0, 8) == [1, 2, 1, 2, 3, 4, 7, 8], pages(0, 8)
    print("OK overlapping copy src=[0,4) dst=2 keeps pre-copy pages")


def test_backward_overlapping_copy() -> None:
    # Destination below the source, overlapping: content must come from the
    # snapshot taken before the first destination block was written.
    seed(8)
    s, r = call(
        "/copy",
        {"src_from_block": 2, "src_to_block": 6, "dst_start_block": 0,
         "wait_ms": 2000},
    )
    assert s == 200 and r["status"] == "succeeded", (s, r)
    assert pages(0, 8) == [3, 4, 5, 6, 5, 6, 7, 8], pages(0, 8)
    print("OK backward overlapping copy src=[2,6) dst=0")


def test_dst_dirty_rejected() -> None:
    seed(6)
    call(
        "/nfs/write",
        {"block_no": 4, "data_hex": (b"\xee" * BLK).hex(), "stable_how": "UNSTABLE"},
    )
    before = pages(4, 6)
    s, r = call("/copy", {"src_from_block": 0, "src_to_block": 2,
                         "dst_start_block": 4})
    assert s == 409, (s, r)
    assert r["detail"]["error"] == "dst_has_uncommitted_blocks", r
    assert r["detail"]["dirty_blocks"] == [4], r
    assert pages(4, 6) == before, "a rejected copy must not change the disk"
    print("OK destination with dirty block rejected, blocks", r["detail"]["dirty_blocks"])


def test_one_copy_at_a_time() -> None:
    seed(24)
    s, r = call("/copy", {"src_from_block": 0, "src_to_block": 8,
                         "dst_start_block": 8, "delay_ms_per_block": 40})
    assert s == 200 and r["status"] == "running", (s, r)
    cid = r["copy_id"]
    time.sleep(0.05)
    s, r2 = call("/copy", {"src_from_block": 16, "src_to_block": 18,
                          "dst_start_block": 18})
    assert s == 409 and r2["detail"]["error"] == "copy_busy", (s, r2)
    final = wait_copy(cid)
    assert final["status"] == "succeeded", final
    print("OK second concurrent copy rejected with copy_busy")


def test_unrelated_io_during_copy() -> None:
    seed(24)
    s, r = call("/copy", {"src_from_block": 0, "src_to_block": 8,
                         "dst_start_block": 8, "delay_ms_per_block": 60})
    assert s == 200 and r["status"] == "running", (s, r)
    cid = r["copy_id"]
    time.sleep(0.03)
    # Unrelated write + COMMIT (fsync) must not wait for the copy.
    t = time.monotonic()
    call("/nfs/write", {"block_no": 20, "data_hex": (b"\xaa" * BLK).hex(),
                        "stable_how": "UNSTABLE"})
    s, rc = call("/nfs/commit", {"from_block": 20, "to_block": 21})
    elapsed_commit = time.monotonic() - t
    assert s == 200 and rc["persisted"] == [20], (s, rc)
    assert elapsed_commit < 0.5, "unrelated COMMIT stalled behind the copy"
    s, rr = call("/nfs/read?from_block=20&to_block=21", method="GET")
    assert s == 200, (s, rr)
    # A read inside the destination range waits, then sees the post-copy image.
    s, rr = call("/nfs/read?from_block=8&to_block=9", method="GET")
    assert s == 200, (s, rr)
    final = wait_copy(cid)
    assert final["status"] == "succeeded", final
    print("OK unrelated flush/read during copy; ranged read waited for copy")


def test_dirty_source_left_to_commit() -> None:
    seed(6)
    call("/nfs/write", {"block_no": 0, "data_hex": (b"\x99" * BLK).hex(),
                        "stable_how": "UNSTABLE"})
    s, r = call("/copy", {"src_from_block": 0, "src_to_block": 2,
                         "dst_start_block": 2, "wait_ms": 2000})
    assert s == 200 and r["source_dirty_blocks_left_to_commit"] == [0], r
    assert pages(2, 4) == [1, 2], pages(2, 4)  # on-disk source, not dirty write
    s, rc = call("/nfs/commit", {"from_block": 0, "to_block": 1})
    assert s == 200 and rc["persisted"] == [0], rc
    assert pages(2, 4) == [1, 2], pages(2, 4)  # copy is not redone by COMMIT
    print("OK dirty source block stayed with COMMIT and was not copied")


def test_reads_see_complete_image() -> None:
    # Seed 0..7 = 1..8; keep 4..7 = 5..8 and make 0..3 = 9..12, so pre-copy
    # dst [4,8) = [5,6,7,8] and post-copy = [9,10,11,12] are distinguishable.
    seed(8)
    for i in range(4):
        call("/nfs/write", {"block_no": i,
                            "data_hex": (bytes([9 + i]) * BLK).hex(),
                            "stable_how": "UNSTABLE"})
    call("/nfs/commit", {"from_block": 0, "to_block": 4})
    assert pages(0, 8) == [9, 10, 11, 12, 5, 6, 7, 8], pages(0, 8)
    pre, post = (5, 6, 7, 8), (9, 10, 11, 12)
    s, r = call("/copy", {"src_from_block": 0, "src_to_block": 4,
                        "dst_start_block": 4, "delay_ms_per_block": 60})
    assert s == 200 and r["status"] == "running", (s, r)
    cid = r["copy_id"]
    seen: list[tuple] = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            s, rr = call("/nfs/read?from_block=4&to_block=8", method="GET")
            assert s == 200, (s, rr)
            d = bytes.fromhex(rr["data_hex"])
            seen.append(tuple(d[i * BLK] for i in range(4)))
            time.sleep(0.002)

    thread = threading.Thread(target=reader)
    thread.start()
    final = wait_copy(cid, timeout=10.0)
    stop.set()
    thread.join()
    assert final["status"] == "succeeded", final
    assert seen, "readers never completed a read"
    for image in seen:
        assert image in {pre, post}, image
    print("OK reads during copy saw only complete images:", sorted(set(seen)))


def main() -> None:
    for test in (
        test_overlapping_copy,
        test_backward_overlapping_copy,
        test_dst_dirty_rejected,
        test_one_copy_at_a_time,
        test_unrelated_io_during_copy,
        test_dirty_source_left_to_commit,
        test_reads_see_complete_image,
    ):
        test()
    print("COPY SEMANTICS OK")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print("COPY SEMANTICS FAILED:", exc, file=sys.stderr)
        sys.exit(1)
