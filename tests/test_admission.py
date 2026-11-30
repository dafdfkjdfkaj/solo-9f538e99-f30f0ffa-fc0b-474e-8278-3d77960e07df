"""Unit tests for the staging admission scheduler (stdlib only).

The policy under test lives in gateway/admission.py and deliberately has
no third-party dependencies, so these tests run without the h2/FastAPI
stack installed:

    python3 -m unittest discover -s tests -v

Rules covered:
  * head of queue is admitted first whenever it fits (strict FIFO there);
  * a head that does not fit can be overtaken at most twice by the
    earliest fitting package behind it;
  * after two overtakes spare bytes are reserved for the head;
  * wait_ms deadlines reject unadmitted packages (-> API 429) without
    consuming quota, and a head expiry re-judges the new head immediately
    even with no quota release;
  * staging is counted by actual bytes and peak tracking is correct;
  * reset aborts every waiting package.
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from gateway.admission import (  # noqa: E402
    AdmissionController, AdmissionTimeout, MAX_HEAD_OVERTAKES)

KiB = 1024


@dataclass
class FakeRec:
    seq: int
    doc_id: str
    size: int
    wait_ms: int | None = None
    state: str = "new"
    overtaken: int = 0
    enqueued_at: float = 0.0
    note: str | None = None
    staged: bool = False
    _admit_future: object = None


class AdmissionTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.ctrl = AdmissionController(cap=10 * KiB)
        await self.ctrl.start()
        self._seq = 0

    async def asyncTearDown(self):
        await self.ctrl.close()

    def rec(self, size, wait_ms=None, doc_id=None) -> FakeRec:
        self._seq += 1
        return FakeRec(seq=self._seq,
                       doc_id=doc_id or f"pkg-{self._seq}",
                       size=size, wait_ms=wait_ms)

    async def acquire(self, rec):
        return await self.ctrl.acquire(rec)

    # ------------------------------------------------------------ baseline
    async def test_fifo_when_head_fits(self):
        # 6 KiB staged, 4 KiB free: head (3 KiB) fits and goes first, then
        # the 1 KiB follower, even though the follower also fits.
        self.ctrl.staged_bytes = 6 * KiB
        head, small = self.rec(3 * KiB), self.rec(1 * KiB)
        t_head = asyncio.create_task(self.acquire(head))
        t_small = asyncio.create_task(self.acquire(small))
        await asyncio.gather(t_head, t_small)
        self.assertEqual(head.state, "inflight")
        self.assertEqual(small.state, "inflight")
        self.assertEqual(self.ctrl.staged_bytes, 10 * KiB)
        self.assertEqual(self.ctrl.peak_bytes, 10 * KiB)

    async def test_small_package_uses_spare_bytes_behind_blocked_head(self):
        # 8 KiB staged (2 KiB free). A 6 KiB head cannot fit; a 2 KiB
        # follower is the earliest fitting package and jumps once.
        self.ctrl.staged_bytes = 8 * KiB
        head = self.rec(6 * KiB)
        jump1 = self.rec(2 * KiB)
        t_head = asyncio.create_task(self.acquire(head))
        t_jump = asyncio.create_task(self.acquire(jump1))
        await asyncio.sleep(0.05)
        self.assertFalse(t_head.done(), "head must wait")
        self.assertTrue(t_jump.done(), "small fitting package jumps head")
        self.assertEqual(head.overtaken, 1)
        self.assertEqual(self.ctrl.staged_bytes, 10 * KiB)

        # Release 4 KiB (free=4, still < head's 6 KiB). A new 3 KiB package
        # fits and overtakes the head the second time.
        self.ctrl.release(4 * KiB)
        self.assertEqual(self.ctrl.staged_bytes, 6 * KiB)
        jump2 = self.rec(3 * KiB)
        t_jump2 = asyncio.create_task(self.acquire(jump2))
        await asyncio.sleep(0.05)
        self.assertTrue(t_jump2.done())
        self.assertEqual(head.overtaken, 2)

        # A third fitting package must NOT jump: spare bytes reserved.
        jump3 = self.rec(1 * KiB)
        t_jump3 = asyncio.create_task(self.acquire(jump3))
        await asyncio.sleep(0.05)
        self.assertFalse(t_jump3.done())
        self.assertEqual(head.overtaken, 2)
        self.assertEqual([r.doc_id for r in self.ctrl.queue],
                         [head.doc_id, jump3.doc_id])

        # Releasing enough for the head admits it; the waiter then follows.
        before = self.ctrl.staged_bytes          # 9 KiB staged
        self.ctrl.release(6 * KiB)               # 3 KiB staged, 7 free
        await asyncio.gather(t_head, t_jump3)    # +6 KiB then +1 KiB
        self.assertEqual(head.state, "inflight")
        self.assertEqual(jump3.state, "inflight")
        self.assertEqual(self.ctrl.staged_bytes,
                         before - 6 * KiB + head.size + jump3.size)

    async def test_earliest_fitting_package_is_chosen_to_overtake(self):
        # 1 KiB free. Head blocked; the second package (3 KiB) also does
        # not fit, the third (1 KiB) does: only it may overtake.
        self.ctrl.staged_bytes = 9 * KiB
        head = self.rec(5 * KiB)
        big = self.rec(3 * KiB)
        fit = self.rec(1 * KiB)
        tasks = [asyncio.create_task(self.acquire(r))
                 for r in (head, big, fit)]
        await asyncio.sleep(0.05)
        self.assertFalse(tasks[0].done())
        self.assertFalse(tasks[1].done())
        self.assertTrue(tasks[2].done(), "only the fitting follower jumps")
        self.assertEqual(head.overtaken, 1)
        self.assertEqual([r.doc_id for r in self.ctrl.queue],
                         [head.doc_id, big.doc_id])
        for t in tasks[:2]:
            t.cancel()

    async def test_zero_byte_package_always_fits(self):
        self.ctrl.staged_bytes = self.ctrl.cap
        zero = self.rec(0)
        await self.acquire(zero)
        self.assertEqual(zero.state, "inflight")
        self.assertEqual(self.ctrl.staged_bytes, self.ctrl.cap)

    # ------------------------------------------------------------- timeouts
    async def test_wait_ms_timeout_rejects_without_consuming_quota(self):
        self.ctrl.staged_bytes = 8 * KiB  # 2 KiB free
        head = self.rec(7 * KiB, wait_ms=100)  # cannot fit
        with self.assertRaises(AdmissionTimeout):
            await self.acquire(head)
        self.assertEqual(head.state, "rejected")
        self.assertNotIn(head, self.ctrl.queue)
        self.assertEqual(self.ctrl.staged_bytes, 8 * KiB,
                         "timed-out package consumes no staging bytes")
        self.assertEqual(self.ctrl.timeouts, 1)

    async def test_expired_followers_are_dropped_on_next_wakeup(self):
        self.ctrl.staged_bytes = self.ctrl.cap
        head = self.rec(4 * KiB)             # unbounded wait
        soon = self.rec(1 * KiB, wait_ms=80)
        later = self.rec(2 * KiB, wait_ms=60_000)
        t_head = asyncio.create_task(self.acquire(head))
        t_soon = asyncio.create_task(self.acquire(soon))
        t_later = asyncio.create_task(self.acquire(later))
        await asyncio.sleep(0.05)
        # `soon` times out while still queued; no quota moves.
        with self.assertRaises(AdmissionTimeout):
            await t_soon
        self.assertEqual(self.ctrl.timeouts, 1)
        self.assertEqual([r.doc_id for r in self.ctrl.queue],
                         [head.doc_id, later.doc_id])
        # Freeing quota admits by arrival order: head first, then later
        # (need 6 KiB free for both).
        self.ctrl.release(6 * KiB)
        await asyncio.gather(t_head, t_later)
        self.assertEqual(head.state, "inflight")
        self.assertEqual(later.state, "inflight")
        self.assertEqual(self.ctrl.timeouts, 1)

    async def test_head_expiry_reevaluates_new_head_without_quota_release(self):
        # Cap full. Head expires; the new head is a zero-byte package that
        # fits immediately — admitted purely via the expiry re-judge.
        self.ctrl.staged_bytes = self.ctrl.cap
        doomed = self.rec(4 * KiB, wait_ms=80)
        zero = self.rec(0)
        t_doomed = asyncio.create_task(self.acquire(doomed))
        t_zero = asyncio.create_task(self.acquire(zero))
        with self.assertRaises(AdmissionTimeout):
            await t_doomed
        await asyncio.sleep(0.05)
        self.assertTrue(t_zero.done(),
                        "new head judged immediately when old head expires")
        self.assertEqual(zero.state, "inflight")
        self.assertEqual(doomed.state, "rejected")
        self.assertEqual(self.ctrl.staged_bytes, self.ctrl.cap)
        self.assertEqual(self.ctrl.timeouts, 1)

    async def test_wait_ms_none_means_unlimited(self):
        self.ctrl.staged_bytes = self.ctrl.cap
        rec = self.rec(512)  # no wait_ms
        task = asyncio.create_task(self.acquire(rec))
        await asyncio.sleep(0.15)
        self.assertFalse(task.done(), "no deadline -> keeps waiting")
        self.ctrl.release(512)
        await asyncio.wait_for(task, timeout=2.0)
        self.assertEqual(rec.state, "inflight")
        self.assertEqual(self.ctrl.timeouts, 0)

    async def test_admission_before_deadline_succeeds(self):
        self.ctrl.staged_bytes = self.ctrl.cap
        rec = self.rec(2 * KiB, wait_ms=10_000)
        task = asyncio.create_task(self.acquire(rec))
        await asyncio.sleep(0.02)
        self.ctrl.release(2 * KiB)
        await asyncio.wait_for(task, timeout=2.0)
        self.assertEqual(rec.state, "inflight")
        self.assertEqual(self.ctrl.timeouts, 0)

    # ---------------------------------------------------------------- reset
    async def test_abort_all_rejects_every_waiting_package(self):
        self.ctrl.staged_bytes = self.ctrl.cap
        recs = [self.rec(1024), self.rec(2048, wait_ms=9999)]
        tasks = [asyncio.create_task(self.acquire(r)) for r in recs]
        await asyncio.sleep(0.05)
        await self.ctrl.abort_all("gateway reset")
        for task, rec in zip(tasks, recs):
            with self.assertRaises(AdmissionTimeout):
                await task
            self.assertEqual(rec.state, "rejected")
        self.assertEqual(self.ctrl.queue, [])
        self.assertEqual(self.ctrl.timeouts, 2)

    async def test_reset_then_new_packages_are_admitted_normally(self):
        # abort_all followed by reset_ledger is the gateway reset sequence:
        # packages enqueued afterwards must not inherit the abort.
        self.ctrl.staged_bytes = self.ctrl.cap
        doomed = self.rec(1024, wait_ms=9999)
        t_doomed = asyncio.create_task(self.acquire(doomed))
        await asyncio.sleep(0.05)
        await self.ctrl.abort_all("gateway reset")
        with self.assertRaises(AdmissionTimeout):
            await t_doomed
        self.ctrl.reset_ledger()
        fresh = self.rec(2 * KiB)
        await asyncio.wait_for(self.acquire(fresh), timeout=2.0)
        self.assertEqual(fresh.state, "inflight")
        self.assertEqual(self.ctrl.staged_bytes, 2 * KiB)
        self.assertEqual(self.ctrl.timeouts, 0)

    async def test_cancelled_waiter_leaves_the_queue_without_quota_use(self):
        self.ctrl.staged_bytes = self.ctrl.cap
        head = self.rec(4 * KiB)
        follower = self.rec(1 * KiB)
        t_head = asyncio.create_task(self.acquire(head))
        t_follower = asyncio.create_task(self.acquire(follower))
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.ctrl.queue), 2)
        t_follower.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await t_follower
        self.assertEqual([r.doc_id for r in self.ctrl.queue], [head.doc_id])
        self.assertEqual(self.ctrl.staged_bytes, self.ctrl.cap)
        # The head can still be admitted once quota frees.
        self.ctrl.release(4 * KiB)
        await asyncio.wait_for(t_head, timeout=2.0)
        self.assertEqual(head.state, "inflight")

    # ---------------------------------------------------------------- stats
    async def test_stats_reports_waiting_packages_and_peak(self):
        self.ctrl.staged_bytes = 7 * KiB
        head = self.rec(5 * KiB)
        small = self.rec(1 * KiB)
        t_head = asyncio.create_task(self.acquire(head))
        t_small = asyncio.create_task(self.acquire(small))
        await asyncio.sleep(0.05)
        s = self.ctrl.stats()
        self.assertEqual(s["waiting"], 1)
        self.assertEqual(s["waiting_packages"][0]["id"], head.doc_id)
        self.assertEqual(s["waiting_packages"][0]["overtaken"], 1)
        self.assertEqual(s["peak_bytes"], 8 * KiB)
        self.assertEqual(s["cap_bytes"], 10 * KiB)
        self.assertEqual(s["max_head_overtakes"], MAX_HEAD_OVERTAKES)
        self.ctrl.release(5 * KiB)
        await asyncio.gather(t_head, t_small)

    # -------------------------------------------------------------- stress
    async def test_mixed_burst_all_admitted_within_cap_invariants(self):
        # A burst of mixed sizes against a small cap, with quota released
        # as admissions "complete". Invariants: staged bytes never exceed
        # the cap; every package is admitted exactly once; the peak is
        # tracked; no wakeup is lost (all tasks finish).
        cap = 8 * KiB
        ctrl = AdmissionController(cap=cap)
        await ctrl.start()
        try:
            sizes = [0, 1024, 4096, 512, 8192, 2048, 3072, 256, 4096, 1024,
                     777, 8 * KiB, 1, 2048, 0, 3000]
            recs = [FakeRec(seq=i + 1, doc_id=f"b{i}", size=s)
                    for i, s in enumerate(sizes)]
            results = {"admitted": [], "rejected": []}

            async def worker(rec):
                try:
                    await ctrl.acquire(rec)
                    results["admitted"].append(rec.doc_id)
                    # Simulate a short in-flight period, then release.
                    await asyncio.sleep(0.002)
                    ctrl.release(rec.size)
                except AdmissionTimeout:
                    results["rejected"].append(rec.doc_id)

            tasks = [asyncio.create_task(worker(r)) for r in recs]
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=5)
            self.assertEqual(len(results["admitted"]), len(recs))
            self.assertEqual(results["rejected"], [])
            self.assertEqual(ctrl.staged_bytes, 0)
            self.assertLessEqual(ctrl.peak_bytes, cap)
            # The two 5 KiB packages each alone touch the cap.
            self.assertEqual(ctrl.peak_bytes, cap)
        finally:
            await ctrl.close()


if __name__ == "__main__":
    unittest.main()
