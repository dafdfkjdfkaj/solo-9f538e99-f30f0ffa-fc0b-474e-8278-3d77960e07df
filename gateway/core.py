"""Gateway core: admission quota, single shared h2 connection, failover.

Staging policy (bodies retained for possible retransmission):
  * A body is staged at admission, bounded by `staging_cap_bytes`. If the
    cap cannot fit it right now the package waits in the admission queue
    (AdmissionController); an oversized single package is rejected before
    this (see app layer). Admission is head-first when the head fits, but a
    blocked head may be overtaken at most twice by earlier-arriving fitting
    packages behind it, after which spare bytes are reserved for the head;
    wait_ms limits how long a package may remain unadmitted (429 otherwise).
  * While a package is in flight on a connection that could still fail over
    (i.e. not the final endpoint) its body stays staged.
  * The body is released as soon as retransmission is no longer needed:
      - a receipt arrived (archived), or
      - GOAWAY says stream_id <= last_stream_id (already processed by the
        old endpoint; we only keep waiting for its receipt), or
      - the package's final allowed attempt has been sent (it was sent to
        the last endpoint, or its one retransmission is done), or
      - the package is resolved "unknown" (connection lost, no receipt).
  * GOAWAY retransmissions keep the body's original staging reservation
    until the retransmission is sent, so they consume no new quota.
  * `peak_bytes` is the high-water mark of staged bytes.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import dataclass, field

from .admission import AdmissionController, AdmissionTimeout
from .h2client import H2ClientConnection

log = logging.getLogger("gateway.core")


@dataclass
class PackageRecord:
    seq: int
    doc_id: str
    body: bytes
    future: asyncio.Future
    size: int = 0
    sha256: str = ""
    # queued|inflight|archived|unknown|rejected (rejected = wait_ms expired
    # before admission; no stream is ever opened for such a package)
    state: str = "queued"
    staged: bool = False
    retransmitted: bool = False
    endpoint: str | None = None
    stream_id: int | None = None
    conn: H2ClientConnection | None = None
    receipt: dict | None = None
    receipt_buf: bytearray = field(default_factory=bytearray)
    note: str | None = None
    # Admission scheduling fields (managed by AdmissionController).
    wait_ms: int | None = None
    enqueued_at: float = 0.0
    overtaken: int = 0
    _admit_future: object = None

    def describe(self) -> dict:
        return {
            "seq": self.seq,
            "id": self.doc_id,
            "size": self.size,
            "sha256": self.sha256,
            "state": self.state,
            "staged": self.staged,
            "retransmitted": self.retransmitted,
            "endpoint": self.endpoint,
            "stream_id": self.stream_id,
            "wait_ms": self.wait_ms,
            "overtaken": self.overtaken,
            "note": self.note,
        }


class GatewayCore:
    def __init__(self, endpoints: list[tuple[str, str, int]],
                 staging_cap_bytes: int):
        if not endpoints:
            raise ValueError("at least one endpoint required")
        self.endpoints = endpoints
        self.endpoint_index = 0
        self.cap = staging_cap_bytes

        self.admission = AdmissionController(staging_cap_bytes)

        self.active: H2ClientConnection | None = None
        self.conns: list[H2ClientConnection] = []
        self._active_ready = asyncio.Event()
        self._failover_task: asyncio.Task | None = None
        self._pending_retransmit: list[PackageRecord] = []

        self.records: dict[int, PackageRecord] = {}
        self._seq = 0
        self.exhausted = False

    @property
    def staged_bytes(self) -> int:
        return self.admission.staged_bytes

    @property
    def peak_bytes(self) -> int:
        return self.admission.peak_bytes

    # ------------------------------------------------------------ lifecycle
    async def start(self):
        await self.admission.start()
        await self._connect_current()

    async def _connect_current(self):
        name, host, port = self.endpoints[self.endpoint_index]
        conn = H2ClientConnection(
            self, name, host, port, self.endpoint_index,
            is_final_endpoint=(self.endpoint_index == len(self.endpoints) - 1))
        await conn.connect()
        self.conns.append(conn)
        self.active = conn
        self._active_ready.set()

    async def close(self):
        for conn in self.conns:
            await conn.close()
        await self.admission.close()

    async def reset(self):
        """Drill aid: drop all connections, resolve everything in flight as
        unknown, forget the ledger/peak, and reconnect to the first endpoint.
        Packages still waiting for admission are rejected (429 at the API).
        """
        if self._failover_task is not None and not self._failover_task.done():
            self._failover_task.cancel()
        await self.admission.abort_all("gateway reset")
        for rec in self._pending_retransmit:
            self._resolve_unknown(rec, "gateway reset")
        self._pending_retransmit.clear()
        for conn in self.conns:
            for rec in list(conn.streams.values()):
                self._resolve_unknown(rec, "gateway reset")
            conn.streams.clear()
            await conn.close()
        self.conns.clear()
        self.active = None
        self._active_ready.clear()
        self.endpoint_index = 0
        self.exhausted = False
        self.records.clear()
        self._seq = 0
        self.admission.reset_ledger(self.cap)
        await self._connect_current()

    # ------------------------------------------------------------- staging
    async def _stage(self, rec: PackageRecord):
        """Block until the admission scheduler stages this package.

        Raises AdmissionTimeout if its wait_ms deadline passes first; in
        that case the package leaves the queue without consuming any quota
        and must never open a stream.
        """
        await self.admission.acquire(rec)
        rec.staged = True

    def _release(self, rec: PackageRecord):
        if rec.staged:
            rec.staged = False
            self.admission.release(rec.size)

    # -------------------------------------------------------------- submit
    async def submit(self, doc_id: str, body: bytes,
                     wait_ms: int | None = None) -> dict:
        self._seq += 1
        rec = PackageRecord(
            seq=self._seq, doc_id=doc_id, body=body,
            future=asyncio.get_event_loop().create_future(),
            size=len(body), sha256=hashlib.sha256(body).hexdigest(),
            wait_ms=wait_ms)
        self.records[rec.seq] = rec

        try:
            await self._stage(rec)
        except AdmissionTimeout:
            # Deadline passed before admission: the record is already out
            # of the scheduler queue and no quota/stream was consumed.
            log.info("admission timeout seq=%d id=%s wait_ms=%s",
                     rec.seq, rec.doc_id, wait_ms)
            raise
        except BaseException:
            # Cancelled while still queued (or during admission): the
            # scheduler already removed a still-queued record; make sure no
            # staging quota leaks if admission had just completed.
            self._release(rec)
            raise
        try:
            while True:
                conn = await self._wait_active()
                try:
                    await conn.send_package(rec)
                    break
                except RuntimeError:
                    # Connection turned unusable just before the send; the
                    # package never touched a stream, so try the new one.
                    continue
            rec.state = "inflight"
            rec.endpoint = conn.endpoint_name
            if conn.is_final_endpoint:
                # Final attempt sent: no retransmission will ever happen,
                # so the body no longer needs to be retained.
                self._release(rec)
        except asyncio.CancelledError:
            self._release(rec)
            raise
        except Exception as exc:
            self._release(rec)
            rec.state = "unknown"
            rec.note = f"send failed: {exc}"
            if not rec.future.done():
                rec.future.set_result(self._result(rec))
        return await rec.future

    async def _wait_active(self) -> H2ClientConnection:
        while True:
            if self.exhausted:
                raise RuntimeError("no receiver endpoint available")
            conn = self.active
            if conn is not None and conn.usable:
                return conn
            self._active_ready.clear()
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())
            await self._active_ready.wait()

    # ------------------------------------------------------------- failover
    async def _failover(self):
        conn = self.active
        if conn is None or not conn.usable:
            if self.endpoint_index + 1 >= len(self.endpoints):
                # Nowhere to fail over to: queued retransmissions -> unknown.
                for rec in self._pending_retransmit:
                    self._resolve_unknown(rec, "no further endpoint")
                self._pending_retransmit.clear()
                self.exhausted = True
                self._active_ready.set()
                return
            self.endpoint_index += 1
            await self._connect_current()
            conn = self.active
        pending, self._pending_retransmit = self._pending_retransmit, []
        for rec in pending:
            try:
                await conn.send_package(rec)
                rec.state = "inflight"
                rec.endpoint = conn.endpoint_name
                self._release(rec)  # the one allowed retransmission is done
                log.info("retransmitted seq=%d id=%s -> %s stream=%d",
                         rec.seq, rec.doc_id, conn.endpoint_name,
                         rec.stream_id)
            except Exception as exc:
                self._resolve_unknown(rec, f"retransmit failed: {exc}")

    # ----------------------------------------------- callbacks from h2client
    def on_receipt(self, conn: H2ClientConnection, stream_id: int,
                   payload: bytes | None):
        rec = conn.streams.pop(stream_id, None)
        if rec is None:
            log.warning("receipt for unknown stream %d from %s",
                        stream_id, conn.endpoint_name)
            return
        if payload is None:
            # Stream reset by the receiver: nothing definitive known.
            self._resolve_unknown(rec, "stream reset by receiver")
            return
        try:
            rec.receipt = json.loads(payload.decode())
        except (ValueError, UnicodeDecodeError):
            rec.receipt = {"raw": payload[:64].hex()}
        rec.state = "archived"
        rec.endpoint = conn.endpoint_name
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    def on_goaway(self, conn: H2ClientConnection, last_stream_id: int):
        conn.draining = True
        conn.goaway_last = last_stream_id
        log.info("GOAWAY from %s last_stream_id=%d",
                 conn.endpoint_name, last_stream_id)
        can_retransmit = self.endpoint_index + 1 < len(self.endpoints)
        for sid, rec in list(conn.streams.items()):
            if sid > last_stream_id and not rec.retransmitted \
                    and can_retransmit:
                # In flight but not processed by the old endpoint:
                # retransmit once, with the original body, to the new one.
                rec.retransmitted = True
                conn.streams.pop(sid, None)
                self._pending_retransmit.append(rec)
            else:
                # stream_id <= last_stream_id: already processed, only the
                # receipt is pending -> body no longer needed for a resend.
                # (Also covers streams we may not retransmit again.)
                self._release(rec)
        if conn is self.active:
            self.active = None
            self._active_ready.clear()
        if self._pending_retransmit or self.active is None:
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())

    def on_disconnect(self, conn: H2ClientConnection):
        conn.closed = True
        for sid, rec in list(conn.streams.items()):
            # Connection lost and no receipt: archive result is unknown.
            self._resolve_unknown(
                rec, f"connection to {conn.endpoint_name} lost before receipt")
        conn.streams.clear()
        if conn is self.active:
            self.active = None
            self._active_ready.clear()
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())

    # -------------------------------------------------------------- resolve
    def _resolve_unknown(self, rec: PackageRecord, note: str):
        rec.state = "unknown"
        rec.note = note
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    @staticmethod
    def _result(rec: PackageRecord) -> dict:
        out = {
            "id": rec.doc_id,
            "seq": rec.seq,
            "status": rec.state,
            "sha256": rec.sha256,
            "size": rec.size,
            "retransmitted": rec.retransmitted,
        }
        if rec.state == "archived":
            out["endpoint"] = rec.endpoint
            out["stream_id"] = rec.stream_id
            out["receipt"] = rec.receipt
        if rec.note:
            out["note"] = rec.note
        return out

    # --------------------------------------------------------------- stats
    def stats(self) -> dict:
        return {
            "staging": self.admission.stats(),
            "active_endpoint": (self.active.endpoint_name
                                if self.active else None),
            "endpoint_index": self.endpoint_index,
            "connections": [c.describe() for c in self.conns],
            "packages": {str(seq): rec.describe()
                         for seq, rec in self.records.items()},
        }
