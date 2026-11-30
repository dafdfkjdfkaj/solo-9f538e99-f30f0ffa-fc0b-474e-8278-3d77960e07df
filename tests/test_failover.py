"""In-process integration tests: gateway core + FastAPI app + two receivers.

Run:  python3 -m unittest discover -s tests -v   (from the repo root)
"""

from __future__ import annotations

import asyncio
import hashlib
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402

from gateway.app import create_app  # noqa: E402
from gateway.core import GatewayCore  # noqa: E402
from receiver.server import ArchiveReceiver  # noqa: E402

KiB = 1024


async def wait_for(cond, timeout=5.0, interval=0.02):
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if cond():
            return True
        await asyncio.sleep(interval)
    return False


class Fixture:
    """Two receivers + one gateway core sharing the test event loop."""

    def __init__(self, cap=64 * KiB, old_delay_ms=0):
        self.cap = cap
        self.old_delay_ms = old_delay_ms

    async def __aenter__(self):
        self.old = ArchiveReceiver("receiver-old",
                                   process_delay_ms=self.old_delay_ms)
        self.new = ArchiveReceiver("receiver-new")
        self.old.start_worker()
        self.new.start_worker()
        self.srv_old = await asyncio.start_server(
            self.old.handle_connection, "127.0.0.1", 0)
        self.srv_new = await asyncio.start_server(
            self.new.handle_connection, "127.0.0.1", 0)
        port_old = self.srv_old.sockets[0].getsockname()[1]
        port_new = self.srv_new.sockets[0].getsockname()[1]
        self.core = GatewayCore(
            endpoints=[("receiver-old", "127.0.0.1", port_old),
                       ("receiver-new", "127.0.0.1", port_new)],
            staging_cap_bytes=self.cap)
        await self.core.start()
        return self

    async def __aexit__(self, *exc):
        await self.core.close()
        for srv in (self.srv_old, self.srv_new):
            srv.close()
            await srv.wait_closed()

    def submit_many(self, specs):
        """specs: list of (doc_id, body) -> {doc_id: Task}."""
        return {doc_id: asyncio.create_task(self.core.submit(doc_id, body))
                for doc_id, body in specs}

    def submit(self, doc_id, body, wait_ms=None):
        return asyncio.create_task(
            self.core.submit(doc_id, body, wait_ms=wait_ms))

    def rec_by_id(self, doc_id):
        for rec in self.core.records.values():
            if rec.doc_id == doc_id:
                return rec
        raise KeyError(doc_id)


def bodies(prefix, n, size):
    out = []
    for i in range(1, n + 1):
        tag = f"{prefix}{i}-".encode()
        out.append((f"{prefix}{i}", (tag * (size // len(tag) + 1))[:size]))
    return out


class GatewayTests(unittest.IsolatedAsyncioTestCase):

    async def test_happy_path_archived_at_old(self):
        async with Fixture() as fx:
            specs = bodies("p", 3, 1500) + [("empty", b"")]
            tasks = fx.submit_many(specs)
            results = dict(zip(tasks, await asyncio.gather(*tasks.values())))
            for doc_id, res in results.items():
                self.assertEqual(res["status"], "archived", res)
                self.assertEqual(res["endpoint"], "receiver-old", res)
                self.assertFalse(res["retransmitted"])
            for doc_id, body in specs:
                self.assertEqual(fx.old.archives[doc_id]["count"], 1)
                self.assertEqual(fx.old.archives[doc_id]["sha256"],
                                 [hashlib.sha256(body).hexdigest()])
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertGreaterEqual(fx.core.peak_bytes, 1500)

    async def test_quota_wait_for_new_packages(self):
        # Cap fits one 6 KiB package, not two: the second must wait.
        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            t1 = asyncio.create_task(fx.core.submit("a", b"a" * (6 * KiB)))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 6 * KiB))
            t2 = asyncio.create_task(fx.core.submit("b", b"b" * (6 * KiB)))
            await asyncio.sleep(0.3)
            self.assertFalse(t2.done(), "second package must wait for quota")
            self.assertEqual(fx.core.staged_bytes, 6 * KiB)
            # Release receipts: "a" resolves, quota frees, "b" proceeds.
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            r1, r2 = await asyncio.gather(t1, t2)
            self.assertEqual(r1["status"], "archived")
            self.assertEqual(r2["status"], "archived")
            self.assertEqual(fx.old.archives["a"]["count"], 1)
            self.assertEqual(fx.old.archives["b"]["count"], 1)
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertEqual(fx.core.peak_bytes, 6 * KiB)

    async def test_goaway_retransmits_only_above_last_stream(self):
        async with Fixture(old_delay_ms=250) as fx:
            await fx.old.set_withhold(True)
            specs = bodies("g", 6, 1 * KiB)
            tasks = fx.submit_many(specs)
            # Wait until all six are in flight on the old connection.
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 6 and all(
                    r.state == "inflight" for r in fx.core.records.values())))
            self.assertEqual(fx.core.staged_bytes, 6 * KiB)

            # GOAWAY at the second-lowest stream id: streams <= it were
            # processed by the old endpoint; the rest must be retransmitted.
            by_stream = sorted(fx.core.records.values(),
                               key=lambda r: r.stream_id)
            cut = by_stream[1].stream_id
            old_set = {r.doc_id for r in by_stream if r.stream_id <= cut}
            moved_set = {r.doc_id for r in by_stream if r.stream_id > cut}
            self.assertEqual(len(old_set), 2)
            await fx.old.send_goaway(last_stream_id=cut)
            # Wait for the failover to finish, then a new package with
            # available quota goes straight to the new endpoint, even
            # before the old streams' receipts arrive.
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))
            t_new = asyncio.create_task(fx.core.submit("fresh", b"x" * 512))
            done, _ = await asyncio.wait(
                [tasks[d] for d in moved_set] + [t_new], timeout=5)
            for t in done:
                self.assertEqual(t.result()["status"], "archived")
            self.assertEqual(t_new.result()["endpoint"], "receiver-new")
            for doc_id in moved_set:
                self.assertTrue(tasks[doc_id].result()["retransmitted"])
                self.assertEqual(tasks[doc_id].result()["endpoint"],
                                 "receiver-new")
            # Old streams still wait for their withheld receipts.
            for doc_id in old_set:
                self.assertFalse(tasks[doc_id].done())

            # Release the withheld receipts on the old connection.
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            for doc_id in old_set:
                res = await asyncio.wait_for(tasks[doc_id], 5)
                self.assertEqual(res["status"], "archived")
                self.assertEqual(res["endpoint"], "receiver-old")
                self.assertFalse(res["retransmitted"])

            # Exactly one archive per package across both endpoints.
            for doc_id, _ in specs:
                total = fx.old.archives.get(doc_id, {}).get("count", 0) \
                    + fx.new.archives.get(doc_id, {}).get("count", 0)
                self.assertEqual(total, 1, doc_id)
            for doc_id in old_set:
                self.assertIn(doc_id, fx.old.archives)
            for doc_id in moved_set | {"fresh"}:
                self.assertIn(doc_id, fx.new.archives)
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertEqual(fx.core.peak_bytes, 6 * KiB)

    async def test_disconnect_marks_inflight_unknown_then_fails_over(self):
        async with Fixture() as fx:
            await fx.old.set_withhold(True)
            specs = bodies("d", 3, 2 * KiB)
            tasks = fx.submit_many(specs)
            self.assertTrue(await wait_for(
                lambda: len(fx.old.archives) == 3))
            closed = await fx.old.disconnect_all()
            self.assertEqual(closed, 1)
            for doc_id, t in tasks.items():
                res = await asyncio.wait_for(t, 5)
                self.assertEqual(res["status"], "unknown", res)
            # The packages really were archived at the old endpoint; the
            # gateway simply cannot know -> "unknown" is the honest answer.
            for doc_id, _ in specs:
                self.assertEqual(fx.old.archives[doc_id]["count"], 1)
            self.assertEqual(fx.core.staged_bytes, 0)
            # Failover: new packages go to the new endpoint.
            res = await fx.core.submit("after", b"y" * 100)
            self.assertEqual(res["status"], "archived")
            self.assertEqual(res["endpoint"], "receiver-new")
            self.assertEqual(fx.core.active.endpoint_name, "receiver-new")

    # ------------------------------ admission scheduling (new policy)
    async def test_admission_small_packets_use_spare_bytes_then_reserve(self):
        # Cap 10 KiB. An 8 KiB withheld fill holds most of the budget. A
        # 7 KiB head cannot fit; a small follower overtakes it once. After
        # the connection drops (freeing all quota) and a new 6 KiB fill is
        # staged on the new endpoint, a second follower overtakes the head
        # again; the third small follower must then wait because after two
        # overtakes the spare bytes are reserved for the head.
        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            t_fill = fx.submit("fill", b"f" * (8 * KiB))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 8 * KiB))

            head = fx.submit("head", b"H" * (7 * KiB))
            small1 = fx.submit("small1", b"1" * (2 * KiB))  # overtake 1
            await asyncio.sleep(0.1)
            self.assertFalse(head.done())
            self.assertTrue(small1.done())
            self.assertEqual(fx.rec_by_id("head").overtaken, 1)
            self.assertEqual(fx.core.staged_bytes, 10 * KiB)

            # Drop the connection: every in-flight package resolves unknown
            # and its staging is released; failover reaches the new endpoint.
            await fx.old.disconnect_all()
            fill_res = await asyncio.wait_for(t_fill, 5)
            small1_res = await asyncio.wait_for(small1, 5)
            self.assertEqual(fill_res["status"], "unknown")
            self.assertEqual(small1_res["status"], "unknown")
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 0))
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))

            # Stage 6 KiB on the new endpoint: the 7 KiB head still cannot
            # fit (4 KiB free). A 3 KiB follower overtakes it the 2nd time.
            t_hold = fx.submit("hold", b"k" * (6 * KiB))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 6 * KiB))
            small2 = fx.submit("small2", b"2" * (3 * KiB))
            self.assertTrue(await wait_for(lambda: small2.done()))
            self.assertEqual(fx.rec_by_id("head").overtaken, 2)
            self.assertEqual(fx.core.staged_bytes, 9 * KiB)

            # A further 1 KiB follower fits mathematically (1 KiB free) but
            # must NOT jump: bytes are reserved for the head now.
            small3 = fx.submit("small3", b"3" * KiB)
            await asyncio.sleep(0.1)
            self.assertFalse(small3.done())
            self.assertEqual(
                [p["id"] for p in
                 fx.core.stats()["staging"]["waiting_packages"]],
                ["head", "small3"])

            # Once the hold completes (6 KiB released), 7 KiB are free:
            # the head is admitted first, then small3.
            hold_res = await asyncio.wait_for(t_hold, 5)
            self.assertEqual(hold_res["status"], "archived")
            head_res = await asyncio.wait_for(head, 5)
            small3_res = await asyncio.wait_for(small3, 5)
            self.assertEqual(head_res["status"], "archived")
            self.assertEqual(small3_res["status"], "archived")
            self.assertEqual(
                (await asyncio.wait_for(small2, 5))["status"], "archived")
            self.assertTrue(
                await wait_for(lambda: fx.core.staged_bytes == 0))

    async def test_admission_wait_ms_returns_429_and_never_opens_stream(self):
        from gateway.admission import AdmissionTimeout

        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            t_fill = fx.submit("fill", b"f" * (10 * KiB))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 10 * KiB))
            # Nothing fits; a 1 KiB package with a short deadline must time
            # out of the admission queue without consuming any quota.
            t_late = fx.submit("late", b"L" * KiB, wait_ms=150)
            with self.assertRaises(AdmissionTimeout):
                await asyncio.wait_for(t_late, 5)
            self.assertEqual(fx.core.staged_bytes, 10 * KiB)
            self.assertEqual(fx.core.admission.timeouts, 1)
            self.assertNotIn("late", fx.old.archives,
                             "a rejected package must never open a stream")
            # Releasing quota lets an unbounded package through afterwards.
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            await asyncio.wait_for(t_fill, 5)
            t_after = fx.submit("after", b"a" * KiB)
            self.assertEqual(
                (await asyncio.wait_for(t_after, 5))["status"], "archived")

    async def test_head_expiry_promotes_new_head_without_quota_release(self):
        from gateway.admission import AdmissionTimeout

        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            t_fill = fx.submit("fill", b"f" * (10 * KiB))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 10 * KiB))
            t_doomed = fx.submit("doomed", b"D" * (4 * KiB), wait_ms=250)
            # A zero-byte package behind it fits the moment the head expires.
            t_zero = fx.submit("zero", b"")
            # Make sure both are queued before the deadline runs.
            self.assertTrue(await wait_for(
                lambda: [p["id"] for p in fx.core.admission.queue]
                == ["doomed", "zero"]))
            with self.assertRaises(AdmissionTimeout):
                await asyncio.wait_for(t_doomed, 5)
            self.assertTrue(await wait_for(lambda: t_zero.done()))
            self.assertEqual(t_zero.result()["status"], "archived")
            self.assertEqual(fx.core.staged_bytes, 10 * KiB,
                             "zero-byte admission adds no staging bytes")
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            await asyncio.wait_for(t_fill, 5)

    async def test_stats_reports_waiting_packages_and_staging_peak(self):
        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            t_fill = fx.submit("fill", b"f" * (8 * KiB))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 8 * KiB))
            t_head = fx.submit("head", b"H" * (6 * KiB))
            t_small = fx.submit("small", b"s" * (2 * KiB))
            await asyncio.sleep(0.1)
            stats = fx.core.stats()
            self.assertEqual(stats["staging"]["cap_bytes"], 10 * KiB)
            self.assertEqual(stats["staging"]["current_bytes"], 10 * KiB)
            self.assertGreaterEqual(stats["staging"]["peak_bytes"], 10 * KiB)
            self.assertEqual(stats["staging"]["waiting"], 1)
            self.assertEqual(
                stats["staging"]["waiting_packages"][0]["id"], "head")
            self.assertEqual(
                stats["staging"]["waiting_packages"][0]["overtaken"], 1)
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            await asyncio.gather(t_fill, t_head, t_small)

    async def test_goaway_retransmit_keeps_original_staging_quota(self):
        # The retransmitted body keeps its original staging reservation; no
        # extra quota is charged and it is released only after the resend.
        async with Fixture(cap=12 * KiB, old_delay_ms=250) as fx:
            await fx.old.set_withhold(True)
            specs = bodies("r", 4, 1 * KiB)
            tasks = fx.submit_many(specs)
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 4 and all(
                    r.state == "inflight"
                    for r in fx.core.records.values())))
            self.assertEqual(fx.core.staged_bytes, 4 * KiB)
            by_stream = sorted(fx.core.records.values(),
                               key=lambda r: r.stream_id)
            cut = by_stream[0].stream_id
            await fx.old.send_goaway(last_stream_id=cut)
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))
            # Retransmissions never charged extra staging: still <= 4 KiB.
            self.assertLessEqual(fx.core.staged_bytes, 4 * KiB)
            moved = {r.doc_id for r in by_stream if r.stream_id > cut}
            for doc_id in moved:
                res = await asyncio.wait_for(tasks[doc_id], 5)
                self.assertTrue(res["retransmitted"])
                self.assertEqual(res["endpoint"], "receiver-new")
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            for doc_id, t in tasks.items():
                self.assertEqual(
                    (await asyncio.wait_for(t, 5))["status"], "archived")
            self.assertTrue(
                await wait_for(lambda: fx.core.staged_bytes == 0))

    async def test_app_endpoints(self):
        async with Fixture() as fx:
            app = create_app(fx.core)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://gw") as client:
                # Oversized single package: rejected.
                resp = await client.post("/docs", json={
                    "id": "big", "body": "z" * (8 * KiB + 1)})
                self.assertEqual(resp.status_code, 413)
                # Exactly at the limit: accepted and archived.
                resp = await client.post("/docs", json={
                    "id": "max", "body": "z" * (8 * KiB)})
                self.assertEqual(resp.status_code, 200, resp.text)
                data = resp.json()
                self.assertEqual(data["status"], "archived")
                self.assertEqual(data["endpoint"], "receiver-old")
                # base64 body
                import base64
                resp = await client.post("/docs", json={
                    "id": "b64", "body": base64.b64encode(b"\x00\x01").decode(),
                    "body_base64": True})
                self.assertEqual(resp.json()["status"], "archived")
                self.assertEqual(
                    fx.old.archives["b64"]["sha256"],
                    [hashlib.sha256(b"\x00\x01").hexdigest()])
                # stats endpoint exposes the staging peak
                resp = await client.get("/gateway/stats")
                stats = resp.json()
                self.assertEqual(stats["staging"]["cap_bytes"], 64 * KiB)
                self.assertIn("peak_bytes", stats["staging"])
                self.assertEqual(stats["active_endpoint"], "receiver-old")

    async def test_app_returns_429_on_wait_ms_and_rejects_bad_wait_ms(self):
        async with Fixture(cap=8 * KiB) as fx:
            await fx.old.set_withhold(True)
            t_fill = fx.submit("fill", b"f" * (8 * KiB))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 8 * KiB))
            app = create_app(fx.core)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://gw") as client:
                # Full staging + short wait_ms -> 429, and no stream opened.
                resp = await client.post("/docs", json={
                    "id": "late", "body": "x" * KiB, "wait_ms": 120})
                self.assertEqual(resp.status_code, 429)
                self.assertNotIn("late", fx.old.archives)
                # wait_ms must be a positive integer.
                resp = await client.post("/docs", json={
                    "id": "zero", "body": "y", "wait_ms": 0})
                self.assertEqual(resp.status_code, 422)
                resp = await client.post("/docs", json={
                    "id": "neg", "body": "y", "wait_ms": -5})
                self.assertEqual(resp.status_code, 422)
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            await asyncio.wait_for(t_fill, 5)


if __name__ == "__main__":
    unittest.main()
