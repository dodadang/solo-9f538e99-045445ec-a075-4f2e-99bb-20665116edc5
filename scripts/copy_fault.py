"""Mid-copy disk write failure: destination restored, service still serving.

Run against a server started with FAIL_AT_DST_BLOCK=<n> (the supervised fault
server in copy_selftest.sh).

Usage: BASE=http://127.0.0.1:8011 python3 -I scripts/copy_fault.py
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("BASE", "http://127.0.0.1:8011")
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


def main() -> None:
    # Blocks 0..9 hold values 1..10; destination [4,8) starts as [5,6,7,8].
    # The fault server fails the copy's disk write after 2 destination blocks.
    assert call("/admin/reset", {})[0] == 200
    for i in range(10):
        assert call(
            "/nfs/write",
            {"block_no": i, "data_hex": (bytes([i + 1]) * BLK).hex(),
             "stable_how": "UNSTABLE"},
        )[0] == 200
    assert call("/nfs/commit", {"from_block": 0, "to_block": 10})[0] == 200
    before = pages(4, 8)

    s, r = call(
        "/copy",
        {"src_from_block": 0, "src_to_block": 4, "dst_start_block": 4,
         "wait_ms": 3000},
    )
    assert s == 200, (s, r)
    assert r["status"] == "failed", r
    assert r["dst_restored"] is True, r
    assert "simulated disk write failure" in (r["error"] or ""), r

    after = pages(4, 8)
    assert after == before, (before, after)

    # Service still up and serving other ranges.
    s, stats = call("/stats", method="GET")
    assert s == 200 and stats["copy_failures"] >= 1 and stats["copy_rollbacks"] >= 1
    assert stats["copy_in_flight"] is None
    s, rr = call("/nfs/read?from_block=0&to_block=4", method="GET")
    assert s == 200, (s, rr)
    # A later copy on other blocks is still accepted and handled cleanly:
    # under the supervised fault env it fails and rolls back to the (zeroed)
    # destination, and the service keeps serving.
    s, r2 = call(
        "/copy",
        {"src_from_block": 8, "src_to_block": 10, "dst_start_block": 10,
         "wait_ms": 3000},
    )
    assert s == 200, (s, r2)
    if r2["status"] == "failed":
        assert r2["dst_restored"] is True, r2
        assert pages(10, 12) == [0, 0], pages(10, 12)  # untouched before copy
        note = "later copy also injected-failed and restored"
    else:  # fail injection consumes once at boot; either outcome is fine here
        note = "later copy succeeded"

    print("OK mid-copy failure: dst", before, "->", after,
          "| restored, service serving,", note)


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print("COPY FAULT TEST FAILED:", exc, file=sys.stderr)
        sys.exit(1)
