"""NFSv3 write-back drill on a single-file export, with in-place block copy.

Simulates an NFSv3 server whose "disk" is one local file:
  - WRITE(UNSTABLE) lands in an in-memory dirty-block cache only.
  - COMMIT(block range) flushes dirty blocks in [from_block, to_block) to the
    file with one fsync (the sync-to-disk point) and drops them from the cache.
  - COPY(src range, dst start) reuses template blocks in place on the same
    export. The two ranges may overlap. Only one copy runs at a time. A copy is
    rejected (409, with the exact block numbers) if any destination block is
    still dirty. The source image is the content already on disk when the copy
    is accepted; dirty source blocks are left to COMMIT. Writes are staged and
    the whole destination range is written and fsynced before the copy reports
    success, so reads see either the complete pre-copy or the complete post-copy
    image (reads touching either range are held until the copy finishes, and
    get 409 + Retry-After if it takes too long). If the copy fails midway (disk
    write error) the original destination is written back and stays readable
    while the service keeps running. Requests outside the two ranges proceed
    normally during the copy; requests touching either range are held or told
    to retry.
  - /admin/restart simulates a server reboot: uncommitted (UNSTABLE) writes are
    lost and the 8-byte write verifier (writeverf3) is regenerated.

The client side of the drill (/exercise/run) keeps every written block in a
pending map together with the verifier returned by its last WRITE. On flush it
COMMITs the range, compares verifiers, rewrites the latest content of every
still-unconfirmed block whose write verifier is stale, COMMITs again, and only
then releases the blocks the server confirmed as persisted. Blocks outside the
flushed range keep their pre-restart verifier, so a later flush of another
range still recognizes the earlier restart.
"""
from __future__ import annotations

import os
import secrets
import threading
import time
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "128"))
DATA_FILE = Path(os.environ.get("DATA_FILE", "data/export.bin"))
MAX_BLOCKS = 1 << 16
STABLE_HOWS = {"UNSTABLE", "DATA_SYNC", "FILE_SYNC"}
# Max seconds a request touching a copy range waits before returning 409.
COPY_WAIT_SECONDS = float(os.environ.get("COPY_WAIT_SECONDS", "2.5"))
# Supervised fault injection: fail the copy's disk write once this many
# destination blocks have been written (0 = fail on the first block). Unset
# means no injection. Used by scripts/copy_selftest.sh against a private,
# disposable server instance so the live service is never asked to fail.
FAIL_AT_DST_BLOCK = os.environ.get("FAIL_AT_DST_BLOCK")


def new_verifier() -> str:
    """NFSv3 writeverf3 is 8 bytes; regenerated on every (re)boot."""
    return secrets.token_hex(8)


def ranges_overlap(a: int, b: int, c: int, d: int) -> bool:
    """Do the half-open block ranges [a,b) and [c,d) share any block?"""
    return a < d and c < b


def retry_detail(**fields) -> dict:
    return {
        "error": "copy_in_progress",
        "message": "the block range is busy with an in-place copy; "
        "retry shortly",
        "retry_after_seconds": 0.1,
        **fields,
    }


def copy_conflict(copy: dict, from_block: int, to_block: int) -> dict | None:
    """The given in-flight copy if [from_block,to_block) touches either of its
    two ranges; else None."""
    for a, b in (copy["src"], copy["dst"]):
        if ranges_overlap(from_block, to_block, a, b):
            return {
                "copy_id": copy["id"],
                "src": list(copy["src"]),
                "dst": list(copy["dst"]),
                "copy_phase": copy["phase"],
            }
    return None


class NFSServer:
    """In-memory write-back cache in front of one local file (the disk)."""

    def __init__(self, path: Path, block_size: int) -> None:
        self.path = path
        self.block_size = block_size
        self.dirty: dict[int, bytes] = {}  # uncommitted UNSTABLE writes
        self.verifier = new_verifier()
        self.boot = 1

        # Single in-flight copy:
        #   {"id", "src": (a,b), "dst": (c,d), "phase", "accepted_at"}
        self.copy: dict | None = None
        # Finished/unfinished copy reports keyed by copy id, plus newest first.
        self.copy_results: dict[str, dict] = {}
        self.copy_order: list[str] = []
        # File operations currently touching the disk, so a copy can wait for
        # them to drain before it snapshots/writes: {op_id: (from,to,kind)}
        self.active_ops: dict[str, tuple[int, int, str]] = {}

        # simulator metrics (kept across simulated reboots on purpose)
        self.requests = 0
        self.writes = 0
        self.commits = 0
        self.reads = 0
        self.syncs = 0
        self.copies = 0
        self.copy_failures = 0
        self.copy_rollbacks = 0
        self.copy_rejected_dirty = 0
        self.copy_busy_rejections = 0

        # self.cv guards all in-memory state above; file I/O is done outside it
        # using separate file descriptors, and range bookkeeping in
        # active_ops/self.copy keeps overlapping I/O apart.
        self.cv = threading.Condition()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    # ---- helpers (caller must hold self.cv) ------------------------------

    def _copy_conflict(self, from_block: int, to_block: int) -> dict | None:
        """The in-flight copy if [from_block,to_block) touches either of its
        two ranges."""
        cp = self.copy
        if cp is None:
            return None
        return copy_conflict(cp, from_block, to_block)

    def _wait_for_free_range(self, from_block: int, to_block: int) -> None:
        """Wait until no copy touches [from_block,to_block); 409 on timeout."""
        deadline = time.monotonic() + COPY_WAIT_SECONDS
        while True:
            conflict = self._copy_conflict(from_block, to_block)
            if conflict is None:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise HTTPException(
                    409,
                    detail=retry_detail(range=[from_block, to_block], **conflict),
                    headers={"Retry-After": "1"},
                )
            self.cv.wait(remaining)

    def _register_op(self, from_block: int, to_block: int, kind: str) -> str:
        op_id = secrets.token_hex(4)
        self.active_ops[op_id] = (from_block, to_block, kind)
        return op_id

    def _finish_op(self, op_id: str) -> None:
        with self.cv:
            self.active_ops.pop(op_id, None)
            self.cv.notify_all()

    def _remember_copy(self, copy_id: str, result: dict) -> None:
        self.copy_results[copy_id] = result
        self.copy_order.append(copy_id)
        while len(self.copy_order) > 100:  # bounded report history
            old = self.copy_order.pop(0)
            self.copy_results.pop(old, None)

    # ---- file I/O (never called with self.cv held) -----------------------

    def _flush_blocks(self, blocks: dict[int, bytes]) -> None:
        with open(self.path, "r+b") as f:
            for blk, data in blocks.items():
                f.seek(blk * self.block_size)
                f.write(data)
            f.flush()
            os.fsync(f.fileno())
        with self.cv:
            self.syncs += 1  # every COMMIT/FILE_SYNC write is one sync-to-disk

    def _read_disk(self, from_block: int, to_block: int) -> bytes:
        start = from_block * self.block_size
        length = (to_block - from_block) * self.block_size
        with open(self.path, "rb") as f:
            f.seek(start)
            data = f.read(length)
        return data.ljust(length, b"\x00")  # never-written tail reads as zeros

    # ---- NFS operations --------------------------------------------------

    def write(self, block_no: int, data: bytes, stable_how: str) -> dict:
        with self.cv:
            self.requests += 1
            self.writes += 1
            self._wait_for_free_range(block_no, block_no + 1)
            if stable_how == "UNSTABLE":
                self.dirty[block_no] = data
                return {
                    "block_no": block_no,
                    "committed": "UNSTABLE",
                    "verifier": self.verifier,
                }
            # DATA_SYNC / FILE_SYNC: straight to disk, one fsync
            op_id = self._register_op(block_no, block_no + 1, "stable_write")
        try:
            self._flush_blocks({block_no: data})
        finally:
            self._finish_op(op_id)
        with self.cv:
            return {
                "block_no": block_no,
                "committed": "FILE_SYNC",
                "verifier": self.verifier,
            }

    def commit(self, from_block: int, to_block: int) -> dict:
        with self.cv:
            self.requests += 1
            self._wait_for_free_range(from_block, to_block)
            op_id = self._register_op(from_block, to_block, "commit")
            self.commits += 1
            in_range = {
                b: d for b, d in self.dirty.items() if from_block <= b < to_block
            }
            for b in in_range:
                del self.dirty[b]
            verifier = self.verifier
        persisted = sorted(in_range)
        try:
            self._flush_blocks(in_range)  # fsync even when empty: sync point
        except Exception:
            with self.cv:  # put uncommitted data back if the flush failed
                for b, d in in_range.items():
                    self.dirty.setdefault(b, d)
            raise
        finally:
            self._finish_op(op_id)
        return {
            "from_block": from_block,
            "to_block": to_block,
            "persisted": persisted,
            "verifier": verifier,
        }

    def read(self, from_block: int, to_block: int) -> bytes:
        with self.cv:
            self.requests += 1
            self.reads += 1
            self._wait_for_free_range(from_block, to_block)
            op_id = self._register_op(from_block, to_block, "read")
        try:
            return self._read_disk(from_block, to_block)
        finally:
            self._finish_op(op_id)

    # ---- in-place copy ---------------------------------------------------

    def start_copy(
        self,
        src_from: int,
        src_to: int,
        dst_start: int,
        wait_ms: int = 0,
        delay_ms_per_block: int = 0,
    ) -> dict:
        length = src_to - src_from
        dst_to = dst_start + length
        if dst_to > MAX_BLOCKS:
            raise HTTPException(422, "destination range exceeds MAX_BLOCKS")
        with self.cv:
            self.requests += 1
            if self.copy is not None:
                self.copy_busy_rejections += 1
                raise HTTPException(
                    409,
                    detail={
                        "error": "copy_busy",
                        "message": "only one copy at a time",
                        "copy_id": self.copy["id"],
                        "src": list(self.copy["src"]),
                        "dst": list(self.copy["dst"]),
                    },
                    headers={"Retry-After": "1"},
                )
            dirty_dst = sorted(b for b in self.dirty if dst_start <= b < dst_to)
            if dirty_dst:
                self.copy_rejected_dirty += 1
                raise HTTPException(
                    409,
                    detail={
                        "error": "dst_has_uncommitted_blocks",
                        "message": "COMMIT (or restart) those destination "
                        "blocks, then retry the copy; nothing was changed",
                        "dst": [dst_start, dst_to],
                        "dirty_blocks": dirty_dst,
                    },
                    headers={"Retry-After": "1"},
                )
            dirty_src = sorted(b for b in self.dirty if src_from <= b < src_to)
            copy_id = "%d-%s" % (self.boot, secrets.token_hex(4))
            self.copy = {
                "id": copy_id,
                "src": (src_from, src_to),
                "dst": (dst_start, dst_to),
                "phase": "waiting",
                "accepted_at": time.monotonic(),
            }
            self.copies += 1
            result = {
                "copy_id": copy_id,
                "status": "running",
                "src": [src_from, src_to],
                "dst": [dst_start, dst_to],
                "blocks": length,
                "dst_restored": None,
                "source_dirty_blocks_left_to_commit": dirty_src,
                "note": "source dirty blocks are not copied; COMMIT handles them"
                if dirty_src
                else None,
                "error": None,
                "duration_seconds": None,
            }
            self._remember_copy(copy_id, result)
            self.cv.notify_all()
        threading.Thread(
            target=self._run_copy,
            args=(copy_id, delay_ms_per_block),
            name="nfs-copy-" + copy_id,
            daemon=True,
        ).start()
        if wait_ms > 0:
            return self.wait_for_copy(copy_id, wait_ms)
        return dict(result)

    def wait_for_copy(self, copy_id: str, wait_ms: int) -> dict:
        deadline = time.monotonic() + wait_ms / 1000.0
        with self.cv:
            result = self.copy_results.get(copy_id)
            if result is None:
                raise HTTPException(404, "unknown copy_id")
            while result["status"] == "running":
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.cv.wait(remaining)
            return dict(result)

    def _fail_copy(
        self, copy_id: str, error: str, restored: bool, started: float
    ) -> None:
        """Record a failed copy (caller must hold self.cv)."""
        result = self.copy_results.get(copy_id)
        self.copy_failures += 1
        if result is not None:
            result["status"] = "failed"
            result["error"] = error
            result["dst_restored"] = restored
            result["duration_seconds"] = round(time.monotonic() - started, 3)
        if self.copy is not None and self.copy["id"] == copy_id:
            self.copy = None

    def _run_copy(
        self,
        copy_id: str,
        delay_ms_per_block: int,
    ) -> None:
        started = time.monotonic()
        with self.cv:
            cp = self.copy
            if cp is None or cp["id"] != copy_id:
                return
            src_a, src_b = cp["src"]
            dst_a, dst_b = cp["dst"]
            # Wait for file ops that were accepted before the copy to drain.
            # New ops touching either range are already held by _copy_conflict.
            drain_deadline = started + max(COPY_WAIT_SECONDS, 1.0)
            while any(
                ranges_overlap(a, b, src_a, src_b)
                or ranges_overlap(a, b, dst_a, dst_b)
                for a, b, _kind in self.active_ops.values()
            ):
                remaining = drain_deadline - time.monotonic()
                if remaining <= 0:
                    self._fail_copy(
                        copy_id,
                        "timed out waiting for earlier I/O on the copy ranges",
                        restored=False,
                        started=started,
                    )
                    self.cv.notify_all()
                    return
                self.cv.wait(remaining)
            cp["phase"] = "copying"

        error: str | None = None
        rolled_back = False
        original = b""
        try:
            # Snapshot before touching the destination so overlapping copies
            # still read pre-copy pages. Dirty blocks are not on disk and are
            # deliberately excluded.
            snapshot = self._read_disk(src_a, src_b)
            original = self._read_disk(dst_a, dst_b)
            if len(snapshot) != (src_b - src_a) * self.block_size:
                raise RuntimeError("short source snapshot")
            with open(self.path, "r+b") as f:
                written = 0
                for i in range(src_b - src_a):
                    if FAIL_AT_DST_BLOCK is not None and written >= int(
                        FAIL_AT_DST_BLOCK
                    ):
                        raise OSError(
                            "simulated disk write failure after %d of %d "
                            "destination blocks" % (written, src_b - src_a)
                        )
                    f.seek((dst_a + i) * self.block_size)
                    f.write(snapshot[i * self.block_size:(i + 1) * self.block_size])
                    written += 1
                    if delay_ms_per_block:
                        time.sleep(delay_ms_per_block / 1000.0)
                f.flush()
                os.fsync(f.fileno())
            with self.cv:
                self.syncs += 1
        except Exception as exc:
            error = "%s: %s" % (type(exc).__name__, exc)
            # Roll the destination back to its pre-copy image. The copy is
            # still reserved, so overlapping reads cannot observe the
            # intermediate state. Only roll back if the original image was
            # captured in full; otherwise there is nothing safe to write.
            can_restore = len(original) == (src_b - src_a) * self.block_size
            if not can_restore:
                rolled_back = False
            else:
                try:
                    with open(self.path, "r+b") as f:
                        for i in range(src_b - src_a):
                            f.seek((dst_a + i) * self.block_size)
                            f.write(original[i * self.block_size:(i + 1) * self.block_size])
                        f.flush()
                        os.fsync(f.fileno())
                    with self.cv:
                        self.syncs += 1
                        self.copy_rollbacks += 1
                    rolled_back = True
                except Exception:
                    rolled_back = False
        finally:
            with self.cv:
                result = self.copy_results.get(copy_id)
                if result is None:  # history evicted; not observable anyway
                    self.cv.notify_all()
                    return
                if error is None:
                    # Destination is fully durable; any dirty destination left
                    # over (there should be none) must not shadow the copy.
                    for blk in list(self.dirty):
                        if dst_a <= blk < dst_b:
                            del self.dirty[blk]
                    result["status"] = "succeeded"
                    result["duration_seconds"] = round(
                        time.monotonic() - started, 3
                    )
                    if self.copy is not None and self.copy["id"] == copy_id:
                        self.copy = None
                else:
                    self._fail_copy(copy_id, error, rolled_back, started)
                self.cv.notify_all()

    def copy_report(self, copy_id: str) -> dict:
        with self.cv:
            result = self.copy_results.get(copy_id)
            if result is None:
                raise HTTPException(404, "unknown copy_id")
            return dict(result)

    # ---- admin / stats ---------------------------------------------------

    def restart(self) -> dict:
        with self.cv:
            if self.copy is not None:
                raise HTTPException(409, detail=retry_detail(copy_id=self.copy["id"]))
            dropped = sorted(self.dirty)
            self.dirty.clear()  # uncommitted writes are lost
            self.verifier = new_verifier()  # new boot -> new write verifier
            self.boot += 1
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "dropped_unstable_blocks": dropped,
            }

    def reset(self) -> dict:
        """Format the disk (truncate export, drop dirty). Not a reboot."""
        with self.cv:
            if self.copy is not None:
                raise HTTPException(409, detail=retry_detail(copy_id=self.copy["id"]))
            deadline = time.monotonic() + COPY_WAIT_SECONDS
            while self.active_ops:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise HTTPException(
                        409,
                        detail={
                            "error": "busy",
                            "active_ops": len(self.active_ops),
                        },
                    )
                self.cv.wait(remaining)
            self.dirty.clear()
            try:
                os.truncate(self.path, 0)
            except FileNotFoundError:
                self.path.touch()
            return {"truncated": True, "verifier": self.verifier}

    def stats(self) -> dict:
        with self.cv:
            cp = self.copy
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "block_size": self.block_size,
                "data_file": str(self.path),
                "requests": self.requests,
                "writes": self.writes,
                "commits": self.commits,
                "reads": self.reads,
                "syncs": self.syncs,
                "copies": self.copies,
                "copy_failures": self.copy_failures,
                "copy_rollbacks": self.copy_rollbacks,
                "copy_rejected_dirty": self.copy_rejected_dirty,
                "copy_busy_rejections": self.copy_busy_rejections,
                "copy_in_flight": (
                    None
                    if cp is None
                    else {
                        "copy_id": cp["id"],
                        "src": list(cp["src"]),
                        "dst": list(cp["dst"]),
                        "phase": cp["phase"],
                    }
                ),
                "active_ops": len(self.active_ops),
                "dirty_blocks": sorted(self.dirty),
            }


server = NFSServer(DATA_FILE, BLOCK_SIZE)
app = FastAPI(
    title="NFSv3 write-back drill + in-place block copy",
    description=(
        "Single-file export with UNSTABLE writes, COMMIT, and an in-place "
        "block-copy API for reusing template blocks on the shared export. "
        "Open /docs to run the endpoints."
    ),
)


class WriteReq(BaseModel):
    block_no: int = Field(ge=0, lt=MAX_BLOCKS, description="fixed-size block index")
    data_hex: str = Field(description="block content as hex (exactly BLOCK_SIZE bytes)")
    stable_how: str = Field(
        default="UNSTABLE", description="UNSTABLE, DATA_SYNC or FILE_SYNC"
    )


class CommitReq(BaseModel):
    from_block: int = Field(ge=0)
    to_block: int = Field(gt=0, le=MAX_BLOCKS, description="exclusive")


class CopyReq(BaseModel):
    src_from_block: int = Field(
        ge=0, lt=MAX_BLOCKS, description="first source block (inclusive)"
    )
    src_to_block: int = Field(
        gt=0, le=MAX_BLOCKS, description="source end block (exclusive)"
    )
    dst_start_block: int = Field(
        ge=0,
        lt=MAX_BLOCKS,
        description="destination start block (inclusive); the destination is "
        "[dst_start_block, dst_start_block + (src_to_block - src_from_block))",
    )
    wait_ms: int = Field(
        default=0,
        ge=0,
        le=60000,
        description="if > 0, wait up to this long and return the final report",
    )
    delay_ms_per_block: int = Field(
        default=0,
        ge=0,
        le=1000,
        description="test hook: sleep after each destination block write, to "
        "hold the copy open while other requests are observed",
    )


@app.get("/")
def index() -> dict:
    return {
        "service": "NFSv3 write-back drill + in-place block copy",
        "export": str(server.path),
        "block_size": server.block_size,
        "endpoints": [
            "POST /nfs/write",
            "POST /nfs/commit",
            "GET  /nfs/read",
            "POST /copy",
            "GET  /copy/{copy_id}",
            "POST /admin/restart",
            "POST /admin/reset",
            "GET  /stats",
            "POST /exercise/run",
        ],
    }


@app.post("/nfs/write")
def nfs_write(req: WriteReq) -> dict:
    if req.stable_how not in STABLE_HOWS:
        raise HTTPException(422, f"stable_how must be one of {sorted(STABLE_HOWS)}")
    try:
        data = bytes.fromhex(req.data_hex)
    except ValueError:
        raise HTTPException(422, "data_hex is not valid hex")
    if len(data) != server.block_size:
        raise HTTPException(
            422,
            f"fixed-size blocks only: need {server.block_size} bytes, "
            f"got {len(data)}",
        )
    return server.write(req.block_no, data, req.stable_how)


@app.post("/nfs/commit")
def nfs_commit(req: CommitReq) -> dict:
    if req.from_block >= req.to_block:
        raise HTTPException(422, "from_block must be < to_block")
    return server.commit(req.from_block, req.to_block)


@app.get("/nfs/read")
def nfs_read(
    from_block: int = Query(ge=0),
    to_block: int = Query(gt=0, le=MAX_BLOCKS),
) -> dict:
    if from_block >= to_block:
        raise HTTPException(422, "from_block must be < to_block")
    data = server.read(from_block, to_block)
    return {"from_block": from_block, "to_block": to_block, "data_hex": data.hex()}


@app.post(
    "/copy",
    summary="Copy a block range in place on the export",
    description=(
        "Copies blocks [src_from_block, src_to_block) to the destination "
        "starting at dst_start_block. The ranges may overlap; the source "
        "image is whichever content is already on disk when the copy is "
        "accepted (dirty source blocks stay for COMMIT). Only one copy runs "
        "at a time. If a destination block is dirty the copy is rejected with "
        "409 and the dirty block numbers. On success the whole destination is "
        "durable; on a midway write failure the original destination is "
        "restored. Reads/writes/commits outside both ranges keep working "
        "during the copy; requests touching either range are held and retried "
        "or get 409 + Retry-After."
    ),
)
def copy_create(req: CopyReq) -> dict:
    if req.src_from_block >= req.src_to_block:
        raise HTTPException(422, "src_from_block must be < src_to_block")
    return server.start_copy(
        req.src_from_block,
        req.src_to_block,
        req.dst_start_block,
        wait_ms=req.wait_ms,
        delay_ms_per_block=req.delay_ms_per_block,
    )


@app.get("/copy/{copy_id}", summary="Get the report for a copy")
def copy_report(copy_id: str) -> dict:
    return server.copy_report(copy_id)


@app.post("/admin/restart")
def admin_restart() -> dict:
    return server.restart()


@app.post("/admin/reset")
def admin_reset() -> dict:
    return server.reset()


@app.get("/stats")
def get_stats() -> dict:
    return server.stats()


@app.post("/exercise/run")
async def exercise_run() -> dict:
    """Full drill: write /docs as fixed-size blocks (UNSTABLE), simulate a
    server restart, then flush in two block-range segments, rewriting whatever
    the restart lost, and read the disk back for verification."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://nfsdrill"
    ) as c:
        stats0 = (await c.get("/stats")).json()
        await c.post("/admin/reset")  # clean disk so verification is honest

        # 1. fetch /docs and write it as fixed-size UNSTABLE blocks
        src = (await c.get("/docs")).content
        n = max(2, -(-len(src) // BLOCK_SIZE))  # ceil, at least 2 blocks
        src_padded = src.ljust(n * BLOCK_SIZE, b"\x00")
        pending: dict[int, dict] = {}  # block_no -> {data, verifier}
        for i in range(n):
            blk = src_padded[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE]
            w = (
                await c.post(
                    "/nfs/write",
                    json={
                        "block_no": i,
                        "data_hex": blk.hex(),
                        "stable_how": "UNSTABLE",
                    },
                )
            ).json()
            pending[i] = {"data": blk, "verifier": w["verifier"]}
        verifier_before = pending[0]["verifier"]

        # 2. simulate server restart: unstable writes lost, verifier changes
        rst = (await c.post("/admin/restart")).json()
        verifier_after = rst["verifier"]

        # 3. flush in two block-range segments
        mid = n // 2
        segments = [(0, mid), (mid, n)]
        known_verifier = verifier_before  # verifier the client last believed in
        seg_reports = []
        rewritten_all: list[int] = []
        released_all: list[int] = []
        for a, b in segments:
            c1 = (
                await c.post(
                    "/nfs/commit", json={"from_block": a, "to_block": b}
                )
            ).json()
            commit_verifier = c1["verifier"]
            verifier_changed = commit_verifier != known_verifier
            known_verifier = commit_verifier
            # blocks still unconfirmed whose write verifier is stale
            stale = [
                i
                for i in range(a, b)
                if i in pending and pending[i]["verifier"] != commit_verifier
            ]
            for i in stale:  # rewrite latest content of each stale block
                w = (
                    await c.post(
                        "/nfs/write",
                        json={
                            "block_no": i,
                            "data_hex": pending[i]["data"].hex(),
                            "stable_how": "UNSTABLE",
                        },
                    )
                ).json()
                pending[i]["verifier"] = w["verifier"]
            c2 = (
                await c.post(
                    "/nfs/commit", json={"from_block": a, "to_block": b}
                )
            ).json()
            persisted = sorted(c2["persisted"])
            # release only blocks this flush confirmed as persisted
            released = sorted(i for i in persisted if i in pending)
            for i in released:
                del pending[i]
            rewritten_all.extend(stale)
            released_all.extend(released)
            if verifier_changed:
                note = (
                    "commit verifier changed -> restart detected at flush "
                    "time; rewrote every unconfirmed block in range"
                )
            elif stale:
                note = (
                    "commit verifier unchanged, but pending blocks still "
                    "carried the pre-restart write verifier -> rewrote them"
                )
            else:
                note = "no rewrite needed"
            seg_reports.append(
                {
                    "range": [a, b],
                    "commit_verifier_changed": verifier_changed,
                    "rewritten": stale,
                    "released": released,
                    "pending_after": sorted(pending),
                    "note": note,
                }
            )

        # 4. read the disk back and verify against the source
        rd = (
            await c.get("/nfs/read", params={"from_block": 0, "to_block": n})
        ).json()
        disk = bytes.fromhex(rd["data_hex"])
        mismatch_at = next(
            (k for k in range(len(src_padded)) if disk[k] != src_padded[k]), None
        )
        stats1 = (await c.get("/stats")).json()

    return {
        "source": "/docs",
        "source_bytes": len(src),
        "block_size": BLOCK_SIZE,
        "blocks_total": n,
        "write_verifier": {
            "before_restart": verifier_before,
            "after_restart": verifier_after,
        },
        "restart": {
            "boot": rst["boot"],
            "dropped_unstable_blocks": rst["dropped_unstable_blocks"],
        },
        "segments": seg_reports,
        "rewritten_blocks": rewritten_all,
        "released_blocks": released_all,
        "server_requests": stats1["requests"] - stats0["requests"],
        "request_breakdown": {
            "writes": stats1["writes"] - stats0["writes"],
            "commits": stats1["commits"] - stats0["commits"],
            "reads": stats1["reads"] - stats0["reads"],
        },
        "syncs": stats1["syncs"] - stats0["syncs"],
        "disk_matches_source": mismatch_at is None,
        "first_mismatch_offset": mismatch_at,
        "client_pending_after": sorted(pending),
        "server_dirty_after": stats1["dirty_blocks"],
    }
