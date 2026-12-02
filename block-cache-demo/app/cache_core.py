"""Block cache core: capacity, prewarm, startup reads, eviction, sharing.

Design rules implemented here
-----------------------------
* The cache holds at most ``capacity`` blocks, counted as cached entries plus
  in-flight *reservations*. Only a fetch for a block that has no entry yet
  (prewarm, or a refresh of a missing block) reserves a slot; a refresh of a
  cached block keeps using the entry's existing slot, so ``reserved`` can
  never exceed ``capacity``.
* Prewarm only fills empty slots: cached blocks and blocks already being
  fetched are skipped with an explicit reason.
* A startup read that hits a prewarmed block converts it into a startup block
  (no origin traffic).
* A startup read of an uncached block always goes to the origin. When the
  payload comes back it is stored if a slot is free; otherwise one evictable
  block is evicted (unused prewarmed blocks first, then LRU). If no evictable
  block exists, the payload is still returned to the reader but is not cached.
* A **refreshing** block stays in its original slot:
  - its old content remains readable (startup reads hit the old entry);
  - automatic eviction skips it while the refresh is in flight;
  - on success the payload is replaced in place and the block kind captured
    at refresh start is preserved;
  - on failure the old block is kept untouched;
  - when the refresh ends (either way) the block is evictable again.
* A slow prewarm never blocks other blocks: each fetch runs as its own
  task; startup reads go to the origin immediately and *share* the in-flight
  fetch for the same block.
* A failed fetch never removes an existing block; the next request retries
  the origin.
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Optional

# Entry kinds.
KIND_PREWARM = "prewarm"
KIND_STARTUP = "startup"

# Request reasons.
REASON_PREWARM = "prewarm"
REASON_STARTUP = "startup"
REASON_REFRESH = "refresh"

# Skip / outcome reasons reported to the UI.
SKIP_CACHED_PREWARM = "skip-already-cached-prewarm"
SKIP_CACHED_STARTUP = "skip-already-cached-startup"
SKIP_INFLIGHT = "skip-inflight-prewarm"
SKIP_FULL = "skip-cache-full"
SKIP_FAILED = "skip-previous-fetch-failed"


@dataclass
class Entry:
    index: int
    data: bytes
    kind: str
    used: bool = False
    created_at: float = field(default_factory=time.time)
    last_read_at: float = field(default_factory=time.time)
    # True while a refresh fetch for this entry is in flight. The entry keeps
    # its slot, stays readable with the old content and is eviction-proof.
    refreshing: bool = False


@dataclass
class FetchJob:
    index: int
    reason: str
    waiter_count: int = 1  # number of requests sharing this fetch
    waiters: dict[str, bool] = field(default_factory=dict)  # reason -> True
    task: Optional[asyncio.Task] = None
    data: Optional[bytes] = None
    error: Optional[str] = None
    done: asyncio.Event = field(default_factory=asyncio.Event)
    # A fetch for a block without an entry occupies a capacity slot up front.
    # A refresh of a cached block reuses that entry's slot and does not reserve.
    reserves_slot: bool = True
    # Set once the fetch has finished: True when the payload was stored,
    # False when the reader got data but nothing was cached (no slot).
    stored: Optional[bool] = None


class CacheCore:
    def __init__(
        self,
        capacity: int,
        fetch: Callable[[int], Awaitable[bytes]],
        max_events: int = 300,
    ) -> None:
        self.capacity = capacity
        self._fetch = fetch
        self.entries: dict[int, Entry] = {}
        self.jobs: dict[int, FetchJob] = {}
        self._lock = asyncio.Lock()
        self._events: deque[dict] = deque(maxlen=max_events)
        # block index -> counters
        self.stats: dict[int, dict] = {}
        self.generation = 0

    # ------------------------------------------------------------------ utils
    def _stat(self, idx: int) -> dict:
        return self.stats.setdefault(
            idx,
            {
                "hits": 0,
                "misses": 0,
                "prewarm_requests": 0,
                "startup_requests": 0,
                "fetches": 0,
                "fetch_failures": 0,
                "evictions": 0,
            },
        )

    def log(self, event: str, index: int | None, **extra) -> None:
        item = {"ts": round(time.time(), 3), "event": event}
        if index is not None:
            item["block"] = index
        item.update(extra)
        self._events.append(item)

    def events(self) -> list[dict]:
        return list(self._events)

    def _reserved(self) -> int:
        """Cached entries plus in-flight slot reservations.

        Refresh fetches of cached blocks do not reserve: they reuse the
        entry's own slot, so this value can never exceed ``capacity``.
        """
        reservations = sum(1 for job in self.jobs.values() if job.reserves_slot)
        return len(self.entries) + reservations

    def _evict_one_locked(self, needed_for: int) -> int | None:
        """Evict one eligible entry under the lock.

        Priority: never-used prewarmed blocks (oldest first), then the least
        recently read entry. Blocks currently being refreshed are pinned in
        their slot and are never automatic-eviction victims. Returns the
        victim index, or ``None`` when nothing is evictable.
        """
        candidates = [e for e in self.entries.values() if not e.refreshing]
        if not candidates:
            self.log(
                "evict-skip-no-eligible",
                needed_for,
                reason="all-cached-blocks-refreshing",
            )
            return None
        prewarm_unused = [
            e for e in candidates if e.kind == KIND_PREWARM and not e.used
        ]
        if prewarm_unused:
            victim = min(prewarm_unused, key=lambda e: e.created_at)
        else:
            # Fallback: least recently read entry of any kind.
            victim = min(candidates, key=lambda e: e.last_read_at)
        del self.entries[victim.index]
        self._stat(victim.index)["evictions"] += 1
        self.log(
            "evict",
            victim.index,
            evicted_kind=victim.kind,
            evicted_used=victim.used,
            to_make_room_for=needed_for,
        )
        return victim.index

    # ------------------------------------------------------------- fetch jobs
    def _start_job_locked(
        self, idx: int, reason: str, reserves_slot: bool = True
    ) -> FetchJob:
        job = FetchJob(index=idx, reason=reason, reserves_slot=reserves_slot)
        job.waiters[reason] = True
        self.jobs[idx] = job
        self._stat(idx)["fetches"] += 1
        self.log("fetch-start", idx, reason=reason, reserves_slot=reserves_slot)
        gen = self.generation
        job.task = asyncio.create_task(self._run_fetch(idx, gen))
        return job

    async def _run_fetch(self, idx: int, gen: int) -> None:
        job = self.jobs.get(idx)
        try:
            data = await self._fetch(idx)
            job.data = data
            self.log("fetch-ok", idx, bytes=len(data), waiters=sorted(job.waiters))
        except Exception as exc:  # noqa: BLE001 - surface any origin failure
            job.error = f"{type(exc).__name__}: {exc}"
            self._stat(idx)["fetch_failures"] += 1
            self.log("fetch-failed", idx, error=job.error, waiters=sorted(job.waiters))
        finally:
            async with self._lock:
                # A reset may have wiped the world while we were away.
                if self.generation != gen or self.jobs.get(idx) is not job:
                    job.done.set()
                    return
                del self.jobs[idx]
                if job.error is None:
                    await self._store_after_fetch_locked(idx, job)
                else:
                    await self._handle_fetch_failure_locked(idx, job)
            job.done.set()

    async def _handle_fetch_failure_locked(self, idx: int, job: FetchJob) -> None:
        """Rule: a failed fetch never removes an existing block."""
        entry = self.entries.get(idx)
        kept = entry is not None
        if entry is not None:
            # The refresh window ends: the block becomes evictable again.
            entry.refreshing = False
        job.stored = False
        self.log(
            "fetch-fail-kept-old",
            idx,
            kept=kept,
            reason=REASON_REFRESH if job.reason == REASON_REFRESH else job.reason,
        )

    async def _store_after_fetch_locked(self, idx: int, job: FetchJob) -> None:
        if idx in self.entries:
            # Refresh of a cached block: replace the payload in the same slot.
            # The block kind captured at refresh start is preserved; used flag
            # and read timestamps are left untouched.
            old = self.entries[idx]
            old.data = job.data
            old.refreshing = False
            job.stored = True
            self.log(
                "store-replace",
                idx,
                kind=old.kind,
                preserved_kind=True,
                waiters=sorted(job.waiters),
            )
            return

        # No entry: store the fetched payload if capacity allows. Startup
        # fetches do not reserve up front, so evict at most one victim here;
        # prewarm/refresh-of-missing jobs reserved their slot before starting.
        kind = KIND_STARTUP if REASON_STARTUP in job.waiters else KIND_PREWARM
        while self._reserved() >= self.capacity:
            victim = self._evict_one_locked(idx)
            if victim is None:
                # Every cached block is pinned by an in-flight refresh. The
                # reader still gets the payload; caching it is skipped.
                job.stored = False
                self.log("store-skipped-no-slot", idx, kind=kind)
                return
        self.entries[idx] = Entry(
            index=idx,
            data=job.data,
            kind=kind,
            used=(kind == KIND_STARTUP),
        )
        job.stored = True
        self.log("store", idx, kind=kind, waiters=sorted(job.waiters))

    # ------------------------------------------------------------------ public
    async def request_prewarm(self, idx: int) -> dict:
        """Prewarm one block. Never raises for business skips."""
        async with self._lock:
            self._stat(idx)["prewarm_requests"] += 1
            if idx in self.entries:
                reason = (
                    SKIP_CACHED_PREWARM
                    if self.entries[idx].kind == KIND_PREWARM
                    else SKIP_CACHED_STARTUP
                )
                self.log("prewarm-skip", idx, reason=reason)
                return {"block": idx, "action": "skipped", "reason": reason}
            if idx in self.jobs:
                self.log("prewarm-skip", idx, reason=SKIP_INFLIGHT)
                return {"block": idx, "action": "skipped", "reason": SKIP_INFLIGHT}
            if self._reserved() >= self.capacity:
                self.log("prewarm-skip", idx, reason=SKIP_FULL, capacity=self.capacity)
                return {"block": idx, "action": "skipped", "reason": SKIP_FULL}
            job = self._start_job_locked(idx, REASON_PREWARM, reserves_slot=True)

        await job.done.wait()
        if job.error is not None:
            return {"block": idx, "action": "failed", "reason": job.error}
        return {
            "block": idx,
            "action": "prewarmed",
            "kind": KIND_PREWARM,
            "stored": job.stored,
        }

    async def startup_read(self, idx: int) -> dict:
        """VM boot read of one block. Returns data plus hit/miss diagnostics."""
        async with self._lock:
            self._stat(idx)["startup_requests"] += 1
            entry = self.entries.get(idx)
            if entry is not None:
                # A refreshing entry still serves its old content.
                entry.used = True
                entry.last_read_at = time.time()
                converted = entry.kind == KIND_PREWARM
                if converted:
                    entry.kind = KIND_STARTUP
                self._stat(idx)["hits"] += 1
                self.log(
                    "startup-hit",
                    idx,
                    converted=converted,
                    kind=KIND_STARTUP,
                    refreshing=entry.refreshing,
                )
                return {
                    "block": idx,
                    "result": "hit",
                    "converted_from_prewarm": converted,
                    "data": entry.data,
                    "origin_fetch": False,
                    "stored": True,
                }

            self._stat(idx)["misses"] += 1
            job = self.jobs.get(idx)
            if job is not None:
                # Share the in-flight (possibly slow prewarm/refresh) fetch.
                job.waiter_count += 1
                job.waiters[REASON_STARTUP] = True
                shared = True
                self.log("startup-join-inflight", idx, original_reason=job.reason)
            else:
                # Startup reads always go to the origin even when the cache is
                # full; no slot is reserved up front. Storage is decided once
                # the payload arrives.
                job = self._start_job_locked(
                    idx, REASON_STARTUP, reserves_slot=False
                )
                shared = False
                self.log("startup-miss-fetch", idx)

        await job.done.wait()
        if job.error is not None:
            self.log("startup-read-failed", idx, error=job.error, shared=shared)
            return {
                "block": idx,
                "result": "error",
                "shared_inflight": shared,
                "origin_fetch": True,
                "stored": False,
                "error": job.error,
            }

        async with self._lock:
            entry = self.entries.get(idx)
            data = entry.data if entry is not None else job.data
            if entry is not None and entry.kind == KIND_PREWARM:
                entry.kind = KIND_STARTUP
                entry.used = True
        self.log(
            "startup-read-from-origin",
            idx,
            shared_inflight=shared,
            stored=job.stored,
            stored_kind=KIND_STARTUP,
        )
        return {
            "block": idx,
            "result": "miss",
            "shared_inflight": shared,
            "origin_fetch": True,
            "stored": bool(job.stored),
            "data": data,
        }

    async def refresh_block(self, idx: int) -> dict:
        """Force a re-fetch.

        A cached block keeps its slot and old content while the refresh runs,
        is protected from automatic eviction, keeps its kind on success and
        keeps the whole old entry on failure. A missing block is fetched like
        a normal uncached read and stored when a slot is available.
        """
        async with self._lock:
            if idx in self.jobs:
                self.log("refresh-skip", idx, reason=SKIP_INFLIGHT)
                return {"block": idx, "action": "skipped", "reason": SKIP_INFLIGHT}
            entry = self.entries.get(idx)
            if entry is not None:
                # Pin the entry in its slot for the duration of the refresh.
                entry.refreshing = True
                kind_at_start = entry.kind
                job = self._start_job_locked(
                    idx, REASON_REFRESH, reserves_slot=False
                )
            else:
                kind_at_start = None
                job = self._start_job_locked(
                    idx, REASON_REFRESH, reserves_slot=True
                )
            self.log(
                "refresh-start",
                idx,
                had_entry=entry is not None,
                kind=kind_at_start,
            )

        await job.done.wait()
        async with self._lock:
            kept_after = idx in self.entries
        if job.error is not None:
            return {
                "block": idx,
                "action": "failed",
                "reason": job.error,
                "kept_old_block": kept_after,
                "stored": False,
            }
        return {
            "block": idx,
            "action": "refreshed",
            "kept_old_block": kept_after,
            "stored": bool(job.stored),
            "kind": self.entries[idx].kind if kept_after else KIND_PREWARM,
        }

    async def evict(self, idx: int) -> dict:
        async with self._lock:
            if idx in self.jobs:
                return {"block": idx, "action": "skipped", "reason": SKIP_INFLIGHT}
            if idx not in self.entries:
                return {"block": idx, "action": "skipped", "reason": "not-cached"}
            kind = self.entries[idx].kind
            del self.entries[idx]
            self.log("manual-evict", idx, kind=kind)
            return {"block": idx, "action": "evicted", "kind": kind}

    async def reset(self) -> None:
        async with self._lock:
            self.generation += 1
            for job in self.jobs.values():
                if job.task:
                    job.task.cancel()
            self.jobs.clear()
            self.entries.clear()
            self.stats.clear()
            self._events.clear()
            self.log("reset", None)

    # --------------------------------------------------------------- snapshots
    def snapshot(self) -> dict:
        entries = [
            {
                "block": e.index,
                "kind": e.kind,
                "used": e.used,
                "refreshing": e.refreshing,
                "bytes": len(e.data),
                "created_at": round(e.created_at, 3),
                "last_read_at": round(e.last_read_at, 3),
            }
            for e in sorted(self.entries.values(), key=lambda e: e.index)
        ]
        inflight = [
            {
                "block": j.index,
                "reason": j.reason,
                "waiters": sorted(j.waiters),
                "waiter_count": j.waiter_count,
                "reserves_slot": j.reserves_slot,
            }
            for j in sorted(self.jobs.values(), key=lambda j: j.index)
        ]
        return {
            "capacity": self.capacity,
            "used": len(self.entries),
            "reserved": self._reserved(),
            "entries": entries,
            "inflight": inflight,
            "stats": {str(i): self.stats.get(i, {}) for i in self.stats},
        }
