"""End-to-end checks for the block-cache demo.

Runs against any deployment of the two services, defaulting to the local
venv-run instance on localhost. With docker compose:

    python3 tests/test_e2e.py --base http://localhost:8080

The script uses only the Python standard library.
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import threading
import time
import urllib.error
import urllib.request

PASS = 0
FAIL = 0


def req(method: str, url: str, body=None, expect_error: bool = False):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        r.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(r, timeout=35) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        payload = e.read().decode()
        try:
            payload = json.loads(payload)
        except Exception:
            pass
        if expect_error:
            return e.code, payload
        raise AssertionError(f"{method} {url} -> HTTP {e.code}: {payload}")


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def wait_ready(base: str) -> None:
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            req("GET", f"{base}/api/meta")
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("service did not become ready")


def run(base: str) -> int:
    wait_ready(base)
    _, meta = req("GET", f"{base}/api/meta")
    cap = meta["capacity"]
    nblocks = meta["block_count"]
    print(f"# capacity={cap} blocks={nblocks}")

    print("# 1. reset + basic prewarm / capacity / skip reasons")
    req("POST", f"{base}/api/reset", {})
    req("POST", f"{base}/api/origin/config/reset", {})
    # Fill all slots with prewarm.
    _, r = req("POST", f"{base}/api/prewarm", {"blocks": list(range(cap))})
    check("prewarm fills empty slots",
          all(x["action"] == "prewarmed" for x in r["results"]), str(r))
    _, state = req("GET", f"{base}/api/state")
    check("cache reports full capacity", state["used"] == cap, str(state["used"]))
    # Prewarm one more block: must skip, no origin fetch.
    before = req("GET", f"{base}/api/state")[1]["origin_stats"]["per_block"][str(cap)]
    _, r = req("POST", f"{base}/api/blocks/{cap}/prewarm")
    after = req("GET", f"{base}/api/state")[1]["origin_stats"]["per_block"][str(cap)]
    check("prewarm skips when full", r["action"] == "skipped" and r["reason"] == "skip-cache-full", str(r))
    check("skipped prewarm does not touch origin", before == after, f"{before} -> {after}")
    # Re-prewarm a cached block.
    _, r = req("POST", f"{base}/api/blocks/0/prewarm")
    check("prewarm skips already-cached block",
          r["action"] == "skipped" and r["reason"].startswith("skip-already-cached"), str(r))

    print("# 2. startup read hit converts prewarm -> startup, no origin fetch")
    before = req("GET", f"{base}/api/state")[1]["origin_stats"]["per_block"]["0"]
    _, r = req("GET", f"{base}/api/blocks/0")
    after = req("GET", f"{base}/api/state")[1]["origin_stats"]["per_block"]["0"]
    check("startup read is a hit", r["result"] == "hit", str(r))
    check("hit converts prewarm block", r["converted_from_prewarm"] is True, str(r))
    check("hit serves payload", base64.b64decode(r["content"]["base64"]).startswith(b"BLOCK 000"),
          r["content"]["preview"])
    check("hit causes zero origin fetch", before == after, f"{before} -> {after}")
    _, state = req("GET", f"{base}/api/state")
    e0 = next(e for e in state["entries"] if e["block"] == 0)
    check("entry kind is now startup", e0["kind"] == "startup" and e0["used"] is True, str(e0))

    print("# 3. eviction prefers unused prewarm blocks on a miss")
    # Cache is full; block 'cap' is not cached. Read it -> must evict a
    # prewarm (unused) block, never the startup block 0.
    _, r = req("GET", f"{base}/api/blocks/{cap}")
    check("miss goes to origin", r["result"] == "miss" and r["origin_fetch"] is True, str(r))
    _, state = req("GET", f"{base}/api/state")
    idx = {e["block"]: e for e in state["entries"]}
    check("startup block 0 survives eviction", 0 in idx and idx[0]["kind"] == "startup", str(sorted(idx)))
    check("missed block stored as startup", idx[cap]["kind"] == "startup", str(idx[cap]))
    ev_events = [e for e in reversed(state["events"]) if e["event"] == "evict"]
    check("eviction event recorded with prewarm victim",
          ev_events and ev_events[0]["evicted_kind"] == "prewarm", str(ev_events[:1]))

    print("# 4. slow prewarm does not block startup reads; same-block fetch is shared")
    req("POST", f"{base}/api/reset", {})
    req("POST", f"{base}/api/origin/config/reset", {})
    slow = 2
    other = 3
    req("POST", f"{base}/api/origin/blocks/{slow}/config",
        {"delay_seconds": 3.0, "fail_times": 0, "failing": False})
    # Origin counters are cumulative across resets; compare deltas here.
    per_block_before = req("GET", f"{base}/api/state")[1]["origin_stats"]["per_block"]
    # Kick off a slow prewarm in the background.
    t0 = time.time()
    prewarm_out = {}

    def do_prewarm():
        prewarm_out["r"] = req("POST", f"{base}/api/blocks/{slow}/prewarm")

    th = threading.Thread(target=do_prewarm)
    th.start()
    time.sleep(0.7)  # let the slow fetch start
    _, state = req("GET", f"{base}/api/state")
    check("slow prewarm is in flight",
          any(j["block"] == slow and j["reason"] == "prewarm" for j in state["inflight"]),
          str(state["inflight"]))
    # Startup read of a DIFFERENT block returns immediately.
    t1 = time.time()
    _, r = req("GET", f"{base}/api/blocks/{other}")
    dt_other = time.time() - t1
    check("other block startup read not blocked (<1s)", dt_other < 1.0, f"{dt_other:.2f}s")
    check("other block is a miss from origin", r["result"] == "miss", str(r))
    # Startup read of the SAME slow block shares the fetch, waits ~remaining delay.
    t1 = time.time()
    _, r = req("GET", f"{base}/api/blocks/{slow}")
    dt_slow = time.time() - t1
    check("same-block startup read joins in-flight fetch",
          r["shared_inflight"] is True and r["result"] == "miss", str(r))
    check("shared read waited for the single fetch (<3s, not a second 3s fetch)",
          dt_slow < 2.5, f"{dt_slow:.2f}s")
    th.join(timeout=10)
    check("background prewarm finished", "r" in prewarm_out, str(prewarm_out))
    _, state = req("GET", f"{base}/api/state")
    e_slow = next((e for e in state["entries"] if e["block"] == slow), None)
    check("shared fetch stored block as startup (startup wins over prewarm)",
          e_slow is not None and e_slow["kind"] == "startup", str(e_slow))
    # Exactly one origin fetch for the slow block despite two requesters.
    _, ostats = req("GET", f"{base}/api/state")
    check("origin saw exactly one fetch for shared block",
          ostats["origin_stats"]["per_block"][str(slow)]
          == per_block_before[str(slow)] + 1,
          str(ostats["origin_stats"]["per_block"]))
    check("whole scenario finished inside one delay window",
          time.time() - t0 < 5.5, f"{time.time() - t0:.2f}s")

    print("# 5. fetch failure keeps old block; retry hits origin again and recovers")
    victim = 5
    req("POST", f"{base}/api/blocks/{victim}/prewarm")
    _, before_state = req("GET", f"{base}/api/state")
    before_entry = next(e for e in before_state["entries"] if e["block"] == victim)
    # 5a. Cached block + one injected refresh failure: old block must survive.
    req("POST", f"{base}/api/origin/blocks/{victim}/config",
        {"delay_seconds": 0, "fail_times": 1, "failing": False})
    _, r = req("POST", f"{base}/api/blocks/{victim}/refresh", expect_error=False)
    check("refresh reports failure", r["action"] == "failed", str(r))
    check("failure kept the old block", r["kept_old_block"] is True, str(r))
    _, state = req("GET", f"{base}/api/state")
    kept = next((e for e in state["entries"] if e["block"] == victim), None)
    check("old cached block still present after failed fetch",
          kept is not None and kept["bytes"] == before_entry["bytes"], str(kept))
    # Retry: fail token consumed, origin healthy again -> refresh succeeds.
    _, r = req("POST", f"{base}/api/blocks/{victim}/refresh")
    check("retry after failure succeeds", r["action"] == "refreshed", str(r))
    # A startup read while the block is cached never touches the (failing) origin.
    req("POST", f"{base}/api/origin/blocks/{victim}/config",
        {"delay_seconds": 0, "fail_times": 0, "failing": True})
    _, r = req("GET", f"{base}/api/blocks/{victim}")
    check("cached startup read hits locally even when origin is failing",
          r["result"] == "hit" and r["origin_fetch"] is False, str(r))
    req("POST", f"{base}/api/origin/config/reset", {})

    # 5b. Missing block + failing origin: startup read returns the origin
    # error and nothing is cached; after recovery the retry fetches again.
    req("POST", f"{base}/api/blocks/{victim}/evict")
    req("POST", f"{base}/api/origin/blocks/{victim}/config",
        {"delay_seconds": 0, "fail_times": 0, "failing": True})
    _, r = req("GET", f"{base}/api/blocks/{victim}")
    check("startup read on a missing block reports origin error",
          r.get("result") == "error" and r["origin_fetch"] is True, str(r))
    _, state = req("GET", f"{base}/api/state")
    check("nothing cached after failed fetch of missing block",
          all(e["block"] != victim for e in state["entries"]), str(state["entries"]))
    failed_fetches = state["stats"].get(str(victim), {}).get("fetch_failures", 0)
    check("failed attempt is counted in block stats", failed_fetches >= 1, str(failed_fetches))
    # Clear the fault and retry the same read.
    req("POST", f"{base}/api/origin/config/reset", {})
    fetches_before = req("GET", f"{base}/api/state")[1]["origin_stats"]["per_block"][str(victim)]
    _, r = req("GET", f"{base}/api/blocks/{victim}")
    check("retry after origin recovery succeeds and stores the block",
          r["result"] == "miss" and r["origin_fetch"] is True and
          base64.b64decode(r["content"]["base64"]).startswith(f"BLOCK {victim:03d}".encode()),
          str(r.get("content", {})))
    _, state = req("GET", f"{base}/api/state")
    check("retry caused one more origin fetch",
          state["origin_stats"]["per_block"][str(victim)] == fetches_before + 1,
          str(state["origin_stats"]["per_block"]))
    check("recovered block cached as startup",
          any(e["block"] == victim and e["kind"] == "startup" for e in state["entries"]),
          str(state["entries"]))
    _, r = req("GET", f"{base}/api/blocks/{victim}")
    check("follow-up read is a hit with valid payload",
          r["result"] == "hit" and
          base64.b64decode(r["content"]["base64"]).startswith(f"BLOCK {victim:03d}".encode()),
          str(r.get("content", {})))

    print("# 6. prewarm skip reasons when inflight / cached (event log content)")
    req("POST", f"{base}/api/reset", {})
    req("POST", f"{base}/api/origin/config/reset", {})
    req("POST", f"{base}/api/origin/blocks/7/config",
        {"delay_seconds": 2.0, "fail_times": 0, "failing": False})
    th = threading.Thread(target=lambda: req("POST", f"{base}/api/blocks/7/prewarm"))
    th.start()
    time.sleep(0.6)
    _, r = req("POST", f"{base}/api/blocks/7/prewarm")
    check("concurrent prewarm skips inflight block",
          r["action"] == "skipped" and r["reason"] == "skip-inflight-prewarm", str(r))
    th.join()
    _, r = req("POST", f"{base}/api/blocks/7/prewarm")
    check("prewarm after completion skips cached",
          r["action"] == "skipped" and r["reason"] == "skip-already-cached-prewarm", str(r))

    print("# 7. refresh race at full capacity: slow refresh + concurrent startup miss")
    req("POST", f"{base}/api/reset", {})
    req("POST", f"{base}/api/origin/config/reset", {})
    # 7a. Refresh SUCCEEDS while an uncached block does a startup read.
    refresh_block, miss_block = 1, cap + 1
    req("POST", f"{base}/api/prewarm", {"blocks": list(range(cap))})
    req("POST", f"{base}/api/origin/blocks/{refresh_block}/config",
        {"delay_seconds": 2.0, "fail_times": 0, "failing": False})
    _, state = req("GET", f"{base}/api/state")
    before = next(e for e in state["entries"] if e["block"] == refresh_block)
    assert before["refreshing"] is False

    out = {}
    th = threading.Thread(
        target=lambda: out.update(refresh=req(
            "POST", f"{base}/api/blocks/{refresh_block}/refresh")[1]))
    th.start()
    time.sleep(0.7)  # let the slow refresh start
    _, state = req("GET", f"{base}/api/state")
    check("refresh is in flight without an extra slot reservation",
          any(j["block"] == refresh_block and j["reason"] == "refresh"
              and j["reserves_slot"] is False for j in state["inflight"])
          and state["reserved"] <= cap, str(state["inflight"]))
    check("refreshing block stays cached and is marked refreshing",
          any(e["block"] == refresh_block and e["refreshing"] is True
              for e in state["entries"]), str(state["entries"]))
    # Old content remains hittable while the refresh runs.
    _, r = req("GET", f"{base}/api/blocks/{refresh_block}")
    check("startup read during refresh hits the old cached content",
          r["result"] == "hit" and r["origin_fetch"] is False
          and r["stored"] is True, str(r))
    _, r = req("GET", f"{base}/api/blocks/{miss_block}")
    check("concurrent startup miss goes to origin and reports storage",
          r["result"] == "miss" and r["origin_fetch"] is True
          and r["stored"] is True, str(r))
    th.join(timeout=15)
    check("refresh request completed successfully",
          out.get("refresh", {}).get("action") == "refreshed", str(out))
    _, state = req("GET", f"{base}/api/state")
    idx = {e["block"]: e for e in state["entries"]}
    check("refreshed block keeps its slot and kind, flag cleared",
          refresh_block in idx and idx[refresh_block]["refreshing"] is False
          and idx[refresh_block]["kind"] == "startup", str(idx.get(refresh_block)))
    check("missed block stored as startup",
          miss_block in idx and idx[miss_block]["kind"] == "startup", str(idx))
    check("cache never exceeds capacity and holds exactly capacity entries",
          state["used"] == cap and state["reserved"] <= cap,
          f'{state["used"]}/{state["reserved"]}')
    evicts = [e for e in reversed(state["events"]) if e["event"] == "evict"]
    check("exactly one block evicted, never the refreshing block",
          len(evicts) == 1 and evicts[0]["block"] != refresh_block
          and evicts[0]["to_make_room_for"] == miss_block, str(evicts))

    # 7b. Refresh FAILS while another uncached block does a startup read.
    req("POST", f"{base}/api/reset", {})
    req("POST", f"{base}/api/origin/config/reset", {})
    req("POST", f"{base}/api/prewarm", {"blocks": list(range(cap))})
    req("POST", f"{base}/api/origin/blocks/{refresh_block}/config",
        {"delay_seconds": 1.5, "fail_times": 1, "failing": False})
    _, state = req("GET", f"{base}/api/state")
    before = next(e for e in state["entries"] if e["block"] == refresh_block)
    miss_block_b = cap + 2
    out = {}
    th = threading.Thread(
        target=lambda: out.update(refresh=req(
            "POST", f"{base}/api/blocks/{refresh_block}/refresh")[1]))
    th.start()
    time.sleep(0.6)
    _, r = req("GET", f"{base}/api/blocks/{miss_block_b}")
    check("startup miss alongside failing refresh still returns data",
          r["result"] == "miss" and r["stored"] is True, str(r))
    th.join(timeout=15)
    check("refresh reports failure and honestly says the old block was kept",
          out.get("refresh", {}).get("action") == "failed"
          and out["refresh"].get("kept_old_block") is True, str(out))
    _, state = req("GET", f"{base}/api/state")
    idx = {e["block"]: e for e in state["entries"]}
    kept = idx.get(refresh_block)
    check("failed refresh leaves the old block in cache, evictable again",
          kept is not None and kept["refreshing"] is False
          and kept["bytes"] == before["bytes"]
          and kept["kind"] == before["kind"], str(kept))
    check("missed block was stored and cache stays within capacity",
          miss_block_b in idx and state["used"] == cap
          and state["reserved"] <= cap, str(state["used"]))
    check("the refreshing block was never the eviction victim",
          all(e["block"] != refresh_block
              for e in state["events"] if e["event"] == "evict"), "")

    # 7c. No evictable slot: content is returned but not cached.
    req("POST", f"{base}/api/reset", {})
    req("POST", f"{base}/api/origin/config/reset", {})
    req("POST", f"{base}/api/prewarm", {"blocks": list(range(cap))})
    # Pin every entry with a slow refresh so nothing is evictable.
    for b in range(cap):
        req("POST", f"{base}/api/origin/blocks/{b}/config",
            {"delay_seconds": 3.0, "fail_times": 0, "failing": False})
    threads = [
        threading.Thread(target=lambda b=b: req(
            "POST", f"{base}/api/blocks/{b}/refresh"))
        for b in range(cap)
    ]
    for t in threads:
        t.start()
    time.sleep(1.0)
    _, state = req("GET", f"{base}/api/state")
    check("all entries refreshing while cache is full",
          len(state["entries"]) == cap
          and all(e["refreshing"] for e in state["entries"]), "")
    no_slot_block = cap + 3
    _, r = req("GET", f"{base}/api/blocks/{no_slot_block}")
    check("no-slot miss still returns the origin payload",
          r["result"] == "miss" and r["origin_fetch"] is True
          and base64.b64decode(r["content"]["base64"]).startswith(
              f"BLOCK {no_slot_block:03d}".encode()), str(r))
    check("no-slot miss is not cached and explains it via stored=false",
          r["stored"] is False, str(r))
    _, state = req("GET", f"{base}/api/state")
    check("cache contents and capacity unchanged after no-slot miss",
          all(e["block"] != no_slot_block for e in state["entries"])
          and state["used"] == cap and state["reserved"] <= cap,
          str(state["entries"]))
    check("store-skipped-no-slot event recorded",
          any(e["event"] == "store-skipped-no-slot"
              and e["block"] == no_slot_block for e in state["events"]), "")
    for t in threads:
        t.join(timeout=20)
    req("POST", f"{base}/api/origin/config/reset", {})

    print(f"\n== {PASS} passed, {FAIL} failed ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8080")
    args = ap.parse_args()
    sys.exit(run(args.base))
