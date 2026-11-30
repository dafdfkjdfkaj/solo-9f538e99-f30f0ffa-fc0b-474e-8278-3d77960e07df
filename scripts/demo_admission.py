#!/usr/bin/env python3
"""Demonstration of the staging admission policy for POST /docs.

Assumes the three services are up via `docker compose up` (or
scripts/run_local.sh) and drives the new behaviour through the public
HTTP API only:

  * small packages consume spare bytes behind a blocked head-of-queue;
  * the head is overtaken at most twice, then spare bytes are reserved;
  * wait_ms bounds the admission wait and returns HTTP 429 on expiry
    (the rejected package never opens a stream);
  * GET /gateway/stats shows packages waiting for quota and the peak.

All sizes are derived from the gateway's reported staging cap, so the
demo works with any STAGING_CAP_BYTES >= 16 KiB.

Usage:  python3 scripts/demo_admission.py [--gateway URL] [--old URL]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

import httpx

KiB = 1024
MAX_DOC = 8 * KiB


def body(tag: str, size: int) -> str:
    return (tag * (size // len(tag) + 1))[:size]


def show(title: str, obj) -> None:
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


async def post(client, base, doc_id, payload, wait_ms=None):
    json_body = {"id": doc_id, "body": payload}
    if wait_ms is not None:
        json_body["wait_ms"] = wait_ms
    t0 = time.monotonic()
    resp = await client.post(f"{base}/docs", json=json_body, timeout=60)
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    try:
        data = resp.json()
    except Exception:
        data = {"raw": resp.text}
    return resp.status_code, elapsed_ms, data


async def wait_stats(client, base, what, fn, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        stats = (await client.get(f"{base}/gateway/stats")).json()
        if fn(stats):
            return stats
        await asyncio.sleep(0.1)
    raise TimeoutError(f"timed out waiting for: {what}")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gateway", default="http://127.0.0.1:8000")
    ap.add_argument("--old", default="http://127.0.0.1:19001")
    args = ap.parse_args()
    run = str(int(time.time()))[-6:]
    ok = True

    async with httpx.AsyncClient() as client:
        await client.post(f"{args.gateway}/gateway/reset")
        await client.post(f"{args.old}/control/reset")
        # Withhold receipts so admitted packages stay staged (holding quota)
        # until the demo explicitly releases them.
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})
        cap = (await client.get(
            f"{args.gateway}/gateway/stats")).json()["staging"]["cap_bytes"]
        if cap < 16 * KiB:
            print(f"staging cap {cap} too small for this demo "
                  "(needs >= 16 KiB)")
            sys.exit(2)
        print(f"staging cap = {cap} bytes ({cap // KiB} KiB)")

        # ================================================== part 1: 429
        print("\n########## part 1: wait_ms deadline -> 429, no stream opened")
        # Fill the ENTIRE budget (split under the 8 KiB per-package limit).
        fills = []
        remaining = cap
        i = 0
        while remaining > 0:
            size = min(remaining, MAX_DOC)
            fills.append(asyncio.create_task(post(
                client, args.gateway, f"fill{run}-{i}", body("F", size))))
            remaining -= size
            i += 1
        await wait_stats(
            client, args.gateway, "staging full",
            lambda s: s["staging"]["current_bytes"] == cap)
        print(f"{len(fills)} fill packages hold the full {cap} bytes")

        # Nothing fits now: a 1 KiB package with wait_ms must time out.
        status, elapsed, data = await post(
            client, args.gateway, f"late{run}", body("L", KiB),
            wait_ms=300)
        print(f"wait_ms=300 package -> HTTP {status} after {elapsed} ms")
        show("429 response", data)
        ok &= status == 429 and elapsed < 3000

        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        show("stats after the rejection", {"staging": stats["staging"]})
        ok &= stats["staging"]["admission_timeouts"] >= 1
        late = next(p for p in stats["packages"].values()
                    if p["id"] == f"late{run}")
        ok &= late["state"] == "rejected" and late["stream_id"] is None

        # A package with no wait_ms queues (still no room), then proceeds
        # once the withheld receipts are released.
        patient = asyncio.create_task(post(
            client, args.gateway, f"patient{run}", body("P", KiB)))
        await asyncio.sleep(0.3)
        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        waiting = [p["id"] for p in stats["staging"]["waiting_packages"]]
        print(f"patient package (no wait_ms) is queued: {waiting}")
        ok &= f"patient{run}" in waiting

        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": False})
        await client.post(f"{args.old}/control/release")
        for t in fills:
            s, _, _ = await t
            ok &= s == 200
        sp, _, dp = await patient
        print(f"patient after quota release -> HTTP {sp} "
              f"status={dp.get('status')!r}")
        ok &= sp == 200 and dp["status"] == "archived"

        # ====================================== part 2: overtaking + reserve
        print("\n########## part 2: small packets overtake a blocked head "
              "(max twice), then bytes are reserved for the head")
        await client.post(f"{args.gateway}/gateway/reset")
        await client.post(f"{args.old}/control/reset")
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})

        # Hold all but 2 KiB of the budget with in-flight packages.
        held = cap - 2 * KiB
        hold_tasks = []
        remaining = held
        i = 0
        while remaining > 0:
            size = min(remaining, MAX_DOC)
            hold_tasks.append(asyncio.create_task(post(
                client, args.gateway, f"hold{run}-{i}", body("K", size))))
            remaining -= size
            i += 1
        await wait_stats(
            client, args.gateway, "hold staged",
            lambda s: s["staging"]["current_bytes"] == held)

        # Head needs more than the 2 KiB free -> blocked.
        head_size = min(3 * KiB, MAX_DOC)
        head = asyncio.create_task(post(
            client, args.gateway, f"head{run}", body("H", head_size)))
        # A 1 KiB follower fits the 2 KiB spare and overtakes the head once.
        s1 = asyncio.create_task(post(
            client, args.gateway, f"small{run}-1", body("1", KiB)))
        # Another queued 1 KiB packet behind the head: with 1 KiB left it
        # would fit, and overtakes the head the second time.
        s2 = asyncio.create_task(post(
            client, args.gateway, f"small{run}-2", body("2", KiB)))
        await asyncio.sleep(0.4)
        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        head_rec = next(p for p in stats["packages"].values()
                        if p["id"] == f"head{run}")
        s1_rec = next(p for p in stats["packages"].values()
                      if p["id"] == f"small{run}-1")
        s2_rec = next(p for p in stats["packages"].values()
                      if p["id"] == f"small{run}-2")
        print(f"head state={head_rec['state']} overtaken="
              f"{head_rec['overtaken']}; small1={s1_rec['state']}, "
              f"small2={s2_rec['state']}")
        ok &= head_rec["state"] == "queued"
        ok &= head_rec["overtaken"] == 2
        ok &= s1_rec["state"] in ("inflight", "archived")
        ok &= s2_rec["state"] in ("inflight", "archived")

        # A third 1 KiB packet queues behind the now-twice-overtaken head.
        # Once the holds are released below it must NOT jump the head: the
        # spare bytes are reserved for the head until it is admitted.
        s3 = asyncio.create_task(post(
            client, args.gateway, f"small{run}-3", body("3", KiB)))
        await asyncio.sleep(0.4)
        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        waiting_ids = [p["id"] for p in stats["staging"]["waiting_packages"]]
        print(f"queue after two overtakes: {waiting_ids}")
        ok &= f"head{run}" in waiting_ids and f"small{run}-3" in waiting_ids
        show("waiting packages (head reserved)",
             stats["staging"]["waiting_packages"])

        # Release everything: the head is admitted before small3 (which was
        # not allowed to overtake), and all packages finish.
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": False})
        await client.post(f"{args.old}/control/release")
        sh, _, dh = await head
        r1, _, _ = await s1
        r2, _, _ = await s2
        r3, _, d3 = await s3
        for t in hold_tasks:
            sc, _, _ = await t
            ok &= sc == 200
        ok &= sh == 200 and r1 == 200 and r2 == 200 and r3 == 200
        print(f"head status={dh.get('status')!r}; small3 (not allowed to "
              f"jump) status={d3.get('status')!r}")

        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        show("final stats", {
            "staging": stats["staging"],
            "admission_timeouts": stats["staging"]["admission_timeouts"],
            "max_head_overtakes": stats["staging"]["max_head_overtakes"],
        })
        ok &= stats["staging"]["current_bytes"] == 0
        ok &= stats["staging"]["max_head_overtakes"] == 2

        print("\n" + ("DEMO OK" if ok else "DEMO FAILED"))
        if not ok:
            sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
