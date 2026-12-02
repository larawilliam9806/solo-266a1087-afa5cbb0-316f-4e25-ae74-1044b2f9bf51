"""Deterministic in-process race tests for CacheCore.

The HTTP e2e suite needs a running aiohttp deployment; the cache core itself
only depends on asyncio + stdlib, so the refresh/eviction race can be
reproduced and verified here without Docker or third-party packages.

Run from the project root:

    python3 -I tests/test_core_race.py
"""
from __future__ import annotations

import asyncio
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "app"))

from cache_core import (  # noqa: E402
    KIND_PREWARM,
    KIND_STARTUP,
    REASON_REFRESH,
    CacheCore,
)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


class FakeOrigin:
    """In-memory origin with per-block gates, failures and versioned payloads."""

    def __init__(self) -> None:
        self.gates: dict[int, asyncio.Event] = {}
        self.fail_tokens: dict[int, int] = {}
        self.versions: dict[int, int] = {}
        self.counts: dict[int, int] = {}

    def gate(self, idx: int) -> asyncio.Event:
        return self.gates.setdefault(idx, asyncio.Event())

    def payload(self, idx: int) -> bytes:
        ver = self.versions.get(idx, 0)
        return f"BLOCK {idx:03d} v{ver}".encode().ljust(64, b"x")

    async def fetch(self, idx: int) -> bytes:
        self.counts[idx] = self.counts.get(idx, 0) + 1
        gate = self.gates.get(idx)
        if gate is not None:
            await gate.wait()
        tokens = self.fail_tokens.get(idx, 0)
        if tokens > 0:
            self.fail_tokens[idx] = tokens - 1
            raise RuntimeError(f"injected origin failure for block {idx}")
        return self.payload(idx)


async def fill(core: CacheCore, indexes) -> None:
    for idx in indexes:
        r = await core.request_prewarm(idx)
        assert r["action"] == "prewarmed", r


async def capacity_monitor(core: CacheCore, stop: asyncio.Event, cap: int) -> list[int]:
    seen = []
    while not stop.is_set():
        snap = core.snapshot()
        seen.append(snap["reserved"])
        assert snap["reserved"] <= cap, f"reserved {snap['reserved']} > capacity {cap}"
        assert snap["used"] <= cap, f"used {snap['used']} > capacity {cap}"
        await asyncio.sleep(0.005)
    return seen


async def main() -> int:
    cap = 3
    origin = FakeOrigin()
    core = CacheCore(capacity=cap, fetch=origin.fetch)

    print("# 1. full cache: slow refresh + concurrent startup miss (refresh SUCCESS)")
    await fill(core, [0, 1, 2])
    old_data_0 = core.entries[0].data
    # New origin content for block 0; its fetch blocks on a gate (slow origin).
    origin.versions[0] = 1
    origin.gate(0)  # create the gate BEFORE the fetch so it actually blocks
    stop = asyncio.Event()
    monitor = asyncio.create_task(capacity_monitor(core, stop, cap))

    refresh_task = asyncio.create_task(core.refresh_block(0))
    await asyncio.sleep(0.05)  # let the refresh fetch start

    snap = core.snapshot()
    check("refresh job does not reserve an extra slot",
          all(j["reserves_slot"] is False for j in snap["inflight"]
              if j["block"] == 0), str(snap["inflight"]))
    check("refreshing block stays in its slot while in flight",
          any(e["block"] == 0 and e["refreshing"] for e in snap["entries"]),
          str(snap["entries"]))
    check("reserved stays at capacity, never above",
          snap["reserved"] == cap and snap["used"] == cap, str(snap))

    # Old content remains readable during the refresh (startup read hits).
    hit = await core.startup_read(0)
    check("startup read during refresh hits old content",
          hit["result"] == "hit" and hit["data"] == old_data_0
          and hit["origin_fetch"] is False and hit["stored"] is True, str(hit))

    # A startup miss of an uncached block races with the in-flight refresh.
    evictions_before = sum(s.get("evictions", 0) for s in core.stats.values())
    miss_task = asyncio.create_task(core.startup_read(3))
    await asyncio.sleep(0.05)
    check("two fetches in flight but reserved still <= capacity",
          core.snapshot()["reserved"] <= cap, str(core.snapshot()))

    origin.gate(0).set()  # release the slow refresh
    refresh_result, miss_result = await asyncio.gather(refresh_task, miss_task)
    stop.set()
    reserved_seen = await monitor

    check("reserved never exceeded capacity during the race",
          max(reserved_seen) <= cap, str(max(reserved_seen)))
    check("refresh succeeded on the cached block",
          refresh_result["action"] == "refreshed"
          and refresh_result["kept_old_block"] is True
          and refresh_result["stored"] is True, str(refresh_result))
    check("refreshed block got new content in the same slot",
          core.entries[0].data == origin.payload(0)
          and core.entries[0].data != old_data_0, "content not replaced")
    check("refresh preserved the block's then-current kind (startup after hit)",
          core.entries[0].kind == KIND_STARTUP, str(core.entries[0]))
    check("refreshing flag cleared after success",
          core.entries[0].refreshing is False, "")
    check("raced startup miss returned origin payload",
          miss_result["result"] == "miss"
          and miss_result["data"] == origin.payload(3)
          and miss_result["stored"] is True, str(miss_result))
    check("missed block stored as startup",
          3 in core.entries and core.entries[3].kind == KIND_STARTUP, "")
    check("cache still holds exactly capacity entries",
          len(core.entries) == cap, str(sorted(core.entries)))
    evictions_after = sum(s.get("evictions", 0) for s in core.stats.values())
    check("the single miss evicted exactly ONE old block (not two)",
          evictions_after - evictions_before == 1,
          f"{evictions_before} -> {evictions_after}")
    check("automatic eviction never picked the refreshing block",
          0 in core.entries, str(sorted(core.entries)))
    ev = [e for e in core.events() if e["event"] == "evict"]
    check("eviction event recorded for a non-refreshing victim",
          ev and ev[-1]["to_make_room_for"] == 3 and ev[-1]["block"] != 0, str(ev))

    print("# 2. full cache: refresh FAILURE + concurrent startup miss keeps old block")
    await core.reset()
    origin.gates.clear()
    origin.versions.clear()
    origin.fail_tokens.clear()
    await fill(core, [0, 1, 2])
    old_data_0 = core.entries[0].data
    old_kind_0 = core.entries[0].kind
    origin.gate(0)  # slow origin so the refresh is still in flight for the race
    origin.fail_tokens[0] = 1  # refresh attempt fails once

    stop = asyncio.Event()
    monitor = asyncio.create_task(capacity_monitor(core, stop, cap))
    refresh_task = asyncio.create_task(core.refresh_block(0))
    await asyncio.sleep(0.05)
    check("block 0 still reported as cached during failed refresh",
          any(e["block"] == 0 and e["refreshing"]
              for e in core.snapshot()["entries"]), "")
    miss_task = asyncio.create_task(core.startup_read(3))
    await asyncio.sleep(0.05)
    origin.gate(0).set()
    refresh_result, miss_result = await asyncio.gather(refresh_task, miss_task)
    stop.set()
    await monitor

    check("refresh reports failure",
          refresh_result["action"] == "failed", str(refresh_result))
    check("failure response truthfully reports the old block was kept",
          refresh_result["kept_old_block"] is True, str(refresh_result))
    check("old block content and kind untouched after failed refresh",
          core.entries[0].data == old_data_0
          and core.entries[0].kind == old_kind_0
          and core.entries[0].refreshing is False, "")
    check("block 0 is evictable again once the failed refresh ends",
          any(e["block"] == 0 and e["refreshing"] is False
              for e in core.snapshot()["entries"]), "")
    check("concurrent miss still succeeded and was stored",
          miss_result["result"] == "miss" and miss_result["stored"] is True,
          str(miss_result))
    check("refreshing block was not evicted to make room",
          0 in core.entries and 3 in core.entries and len(core.entries) == cap,
          str(sorted(core.entries)))
    check("exactly one eviction during the failure race",
          sum(s.get("evictions", 0) for s in core.stats.values()) == 1, "")

    print("# 3. no evictable slot: miss returns content but is not cached")
    cap3 = 2
    origin3 = FakeOrigin()  # isolated gates, untouched by earlier sections
    core3 = CacheCore(capacity=cap3, fetch=origin3.fetch)
    await fill(core3, [0, 1])  # cache full
    origin3.gate(0)
    origin3.gate(1)
    stop = asyncio.Event()
    monitor = asyncio.create_task(capacity_monitor(core3, stop, cap3))
    r0 = asyncio.create_task(core3.refresh_block(0))
    r1 = asyncio.create_task(core3.refresh_block(1))
    await asyncio.sleep(0.05)
    check("both cached blocks are refreshing and stay cached",
          {e["block"] for e in core3.snapshot()["entries"]} == {0, 1}
          and all(e["refreshing"] for e in core3.snapshot()["entries"]), "")
    check("full cache with two refreshing blocks reports reserved == capacity",
          core3.snapshot()["reserved"] == cap3, str(core3.snapshot()))
    # Every entry is pinned; nothing can be evicted.
    uncached = await core3.startup_read(4)
    check("miss with no evictable slot still returns payload",
          uncached["result"] == "miss"
          and uncached["data"] == origin3.payload(4), str(uncached))
    check("payload is not cached when no slot is available",
          uncached["stored"] is False and 4 not in core3.entries, str(uncached))
    check("cache contents unchanged after no-slot miss",
          sorted(core3.entries) == [0, 1], str(sorted(core3.entries)))
    no_slot_events = [e for e in core3.events()
                      if e["event"] == "store-skipped-no-slot"]
    check("store-skipped-no-slot event emitted", bool(no_slot_events), "")
    origin3.gate(0).set()
    origin3.gate(1).set()
    await asyncio.gather(r0, r1)
    stop.set()
    await monitor
    check("after refreshes end, blocks regain normal eviction eligibility",
          all(not e.refreshing for e in core3.entries.values()), "")
    later = await core3.startup_read(5)
    check("post-refresh miss evicts one block by normal priority and stores",
          later["stored"] is True and 5 in core3.entries
          and len(core3.entries) == cap3, str(later))

    print("# 4. refresh preserves the startup kind and read timestamps semantics")
    await core.reset()
    origin.gates.clear()
    await fill(core, [0])
    origin.versions[0] = 2
    r = await core.refresh_block(0)  # no startup read in between: stays prewarm
    check("refresh of an untouched prewarm block preserves the prewarm kind",
          r["action"] == "refreshed"
          and core.entries[0].kind == KIND_PREWARM
          and core.entries[0].data == origin.payload(0), str(r))
    await core.startup_read(0)  # prewarm -> startup
    origin.versions[0] = 3
    r = await core.refresh_block(0)
    check("refresh of a startup block keeps startup kind",
          r["action"] == "refreshed"
          and core.entries[0].kind == KIND_STARTUP
          and core.entries[0].data == origin.payload(0), str(r))

    print("# 5. eviction priority still prefers unused prewarm, skipping refreshing")
    await core.reset()
    origin.gates.clear()
    origin.versions.clear()
    await fill(core, [0, 1, 2])  # all unused prewarm, created in order
    origin.versions[1] = 3
    origin.gate(1)
    rt = asyncio.create_task(core.refresh_block(1))  # pin block 1
    await asyncio.sleep(0.05)
    miss = await core.startup_read(3)
    origin.gate(1).set()
    await rt
    check("unused prewarm priority skips the refreshing block",
          miss["stored"] is True and 1 in core.entries and 3 in core.entries,
          str(sorted(core.entries)))
    victim = next(e for e in core.events()
                  if e["event"] == "evict" and e["to_make_room_for"] == 3)
    check("oldest unused non-refreshing prewarm block (0) is the victim",
          victim["block"] == 0 and victim["evicted_kind"] == KIND_PREWARM,
          str(victim))

    print("# 6. shared slow prewarm still stores once; reserved never over capacity")
    await core.reset()
    origin.gates.clear()
    origin.gate(7)
    stop = asyncio.Event()
    monitor = asyncio.create_task(capacity_monitor(core, stop, cap))
    pre = asyncio.create_task(core.request_prewarm(7))
    await asyncio.sleep(0.05)
    check("prewarm reserves its slot up front",
          core.snapshot()["reserved"] == 1, str(core.snapshot()))
    joined = asyncio.create_task(core.startup_read(7))
    await asyncio.sleep(0.05)
    origin.gate(7).set()
    pre_res, joined_res = await asyncio.gather(pre, joined)
    stop.set()
    await monitor
    check("one origin fetch shared by prewarm + startup",
          origin.counts[7] == 1, str(origin.counts))
    check("shared fetch stored as startup",
          pre_res["action"] == "prewarmed"
          and joined_res["result"] == "miss"
          and joined_res["shared_inflight"] is True
          and core.entries[7].kind == KIND_STARTUP, "")

    print("# 7. refresh of a missing block behaves like an uncached fetch")
    await core.reset()
    origin.gates.clear()
    r = await core.refresh_block(9)
    check("refresh of missing block fetches and stores",
          r["action"] == "refreshed" and r["stored"] is True
          and 9 in core.entries and core.entries[9].kind == KIND_PREWARM, str(r))
    origin.fail_tokens[10] = 1
    r = await core.refresh_block(10)
    check("failed refresh of missing block caches nothing and reports kept=False",
          r["action"] == "failed" and r["kept_old_block"] is False
          and 10 not in core.entries, str(r))

    print(f"\n== {PASS} passed, {FAIL} failed ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
