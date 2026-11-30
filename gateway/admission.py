"""Staging admission scheduler for POST /docs.

The site batches fault snapshots and short logs, so uploads arrive in
bursts with mixed sizes. Staging capacity (`cap`) is shared and bodies are
counted by their *actual* byte length. Instead of a strict FIFO gate (one
large head-of-queue package would idle every spare byte behind it), the
scheduler runs this policy:

  1. If the head of the queue fits right now, admit the head.
  2. Otherwise admit the *earliest-arriving* waiting package behind the
     head that fits; the head may be overtaken at most
     ``MAX_HEAD_OVERTAKES`` (two) times.
  3. Once the head has been overtaken twice, the spare bytes are reserved
     for it: no further package jumps it until the head is admitted or
     times out.
  4. A package may carry ``wait_ms`` (a positive integer): a deadline
     measured from enqueue time in milliseconds. Omitted means no limit.
     A package still unadmitted at its deadline is rejected (HTTP 429 at
     the API layer) and never opens a stream. When the *head* expires the
     new head is judged immediately, even if no quota was released.

Design: one dedicated scheduler task performs every queue judgment;
acquirers only wait on per-record futures. This avoids the thundering-herd
condition-variable pattern (many waiters re-acquiring one lock can starve
a long-waiting head) and makes the policy serial and easy to reason about.

Everything here depends on the standard library only, so the policy can
be unit-tested without the h2/FastAPI stack installed.
"""

from __future__ import annotations

import asyncio
import time

# Head of queue may be jumped at most this many times before its quota is
# reserved exclusively for it.
MAX_HEAD_OVERTAKES = 2


class AdmissionTimeout(Exception):
    """Raised when a package's wait_ms deadline passes before admission."""

    def __init__(self, doc_id: str, wait_ms: int):
        super().__init__(
            f"package {doc_id!r} not admitted within {wait_ms} ms")
        self.doc_id = doc_id
        self.wait_ms = wait_ms


class AdmissionController:
    """Serializes staging admission for one GatewayCore."""

    def __init__(self, cap: int, time_func=time.monotonic):
        self.cap = cap
        self.staged_bytes = 0
        self.peak_bytes = 0
        # Waiting records in arrival order; each is a PackageRecord-like
        # object exposing: size, wait_ms, enqueued_at, overtaken, state,
        # and an asyncio Future at ``_admit_future``.
        self.queue: list = []
        self.timeouts = 0
        self.time_func = time_func
        self._abort_note: str | None = None

        # Wakeup protocol: each scheduler pass gets a fresh future. A kick
        # (enqueue/release/abort) resolves that future if one is registered,
        # otherwise it bumps ``_pending_kicks`` so the next pass skips its
        # wait. Either way no wakeup can be lost, and wait_for's deadline
        # cancellation never touches the shared wake future.
        self._wake_future: asyncio.Future | None = None
        self._pending_kicks = 0
        self._scheduler_task: asyncio.Task | None = None

    # ------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        if self._scheduler_task is None or self._scheduler_task.done():
            self._scheduler_task = asyncio.create_task(self._scheduler())

    async def close(self) -> None:
        task = self._scheduler_task
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._scheduler_task = None

    def _kick(self) -> None:
        fut = self._wake_future
        if fut is not None and not fut.done():
            fut.set_result(None)
        else:
            # Scheduler is judging (or no pass yet): don't let this event
            # vanish — the next pass must run another judgment immediately.
            self._pending_kicks += 1

    # ------------------------------------------------------------- release
    def release(self, size: int) -> None:
        """Return bytes to the pool (must match a prior admission).

        Synchronous on purpose: callers (receipt callbacks, failover
        decisions) run outside the scheduler and the freed quota must be
        visible to the very next scheduling pass.
        """
        self.staged_bytes = max(0, self.staged_bytes - size)
        self._kick()

    # ------------------------------------------------------- policy engine
    def _fits(self, size: int) -> bool:
        return self.staged_bytes + size <= self.cap

    def _deadline(self, rec) -> float | None:
        if rec.wait_ms is None:
            return None
        return rec.enqueued_at + rec.wait_ms / 1000.0

    def _admit(self, rec) -> None:
        self.queue.remove(rec)
        rec.state = "inflight"
        self.staged_bytes += rec.size
        if self.staged_bytes > self.peak_bytes:
            self.peak_bytes = self.staged_bytes
        fut = rec._admit_future
        if fut is not None and not fut.done():
            fut.set_result(None)

    def _reject(self, rec, note: str) -> None:
        if rec in self.queue:
            self.queue.remove(rec)
        rec.state = "rejected"
        rec.note = note
        self.timeouts += 1
        fut = rec._admit_future
        if fut is not None and not fut.done():
            fut.set_exception(
                AdmissionTimeout(rec.doc_id, rec.wait_ms or 0))

    def _purge_expired(self, now: float) -> None:
        """Drop queued records whose wait_ms deadline has passed."""
        for rec in list(self.queue):
            deadline = self._deadline(rec)
            if deadline is not None and now >= deadline:
                self._reject(
                    rec, f"admission wait_ms={rec.wait_ms} deadline exceeded")

    def _try_admit(self) -> None:
        """One scheduling pass over the queue (caller holds no lock)."""
        while self.queue:
            head = self.queue[0]
            # Rule 1: head fits -> head always goes first (a head that
            # became admissible is never skipped).
            if self._fits(head.size):
                self._admit(head)
                continue
            # Head does not fit. If it has already been overtaken twice,
            # the spare bytes are reserved for it: nothing else may jump.
            if head.overtaken >= MAX_HEAD_OVERTAKES:
                return
            # Rule 2: jump the head with the earliest fitting package.
            jump = next((rec for rec in self.queue[1:]
                         if self._fits(rec.size)), None)
            if jump is None:
                return
            head.overtaken += 1
            self._admit(jump)
            # Loop again: the same head may be overtaken up to twice.

    async def _scheduler(self) -> None:
        """Single owner of all admission judgments."""
        try:
            while True:
                now = self.time_func()
                # Expiring the head can expose a new head that fits right
                # now, so purge before every admission pass — this is the
                # "head expiry re-judges immediately even with no quota
                # release" guarantee.
                self._purge_expired(now)
                self._try_admit()
                # A kick landed while this pass was judging: re-run
                # immediately instead of sleeping.
                if self._pending_kicks:
                    self._pending_kicks = 0
                    continue
                # Wait for the next interesting event: an explicit kick
                # (enqueue/release/abort) wakes immediately; otherwise the
                # earliest wait_ms deadline wakes us. The deadline is a
                # separate future so its timeout never cancels the shared
                # wake future.
                loop = asyncio.get_event_loop()
                timeout = None
                if self.queue:
                    deadlines = [d for d in (self._deadline(r)
                                             for r in self.queue)
                                 if d is not None]
                    if deadlines:
                        timeout = max(0.0, min(deadlines) - self.time_func())
                wake = loop.create_future()
                self._wake_future = wake
                deadline_fut: asyncio.Future | None = None
                if timeout is not None:
                    deadline_fut = loop.create_future()
                    loop.call_later(
                        timeout,
                        lambda f=deadline_fut: f.done() or f.set_result(None))
                try:
                    if deadline_fut is not None:
                        await asyncio.wait(
                            (wake, deadline_fut),
                            return_when=asyncio.FIRST_COMPLETED)
                    else:
                        await wake
                finally:
                    self._wake_future = None
                    if deadline_fut is not None and not deadline_fut.done():
                        deadline_fut.cancel()
        except asyncio.CancelledError:
            raise

    # -------------------------------------------------------------- acquire
    async def acquire(self, rec) -> None:
        """Wait until ``rec`` is admitted (staged) or raise AdmissionTimeout.

        On entry the record is appended to the queue (arrival order). On
        normal return the record's bytes have been counted into
        ``staged_bytes``; on timeout the record is removed and counted in
        ``self.timeouts``, and no stream may ever be opened for it.
        """
        if self._scheduler_task is None:
            await self.start()
        rec.enqueued_at = self.time_func()
        rec.overtaken = 0
        rec.state = "queued"
        rec._admit_future = asyncio.get_event_loop().create_future()
        if self._abort_note is not None:
            rec.state = "rejected"
            rec.note = self._abort_note
            raise AdmissionTimeout(rec.doc_id, rec.wait_ms or 0)
        self.queue.append(rec)
        self._kick()
        try:
            await rec._admit_future
        except asyncio.CancelledError:
            # The caller (e.g. an HTTP request whose client disconnected)
            # gave up: drop it from the queue so it can never be admitted.
            if rec in self.queue:
                self.queue.remove(rec)
            raise
        finally:
            rec._admit_future = None

    # ---------------------------------------------------------------- abort
    async def abort_all(self, note: str) -> None:
        """Reject every package still waiting for admission (gateway reset).

        The abort note is cleared by the following ``reset_ledger`` (which
        always runs as part of the same gateway reset), so packages
        enqueued after the reset are admitted normally.
        """
        self._abort_note = note
        for rec in list(self.queue):
            self._reject(rec, note)
        self.queue.clear()
        self._kick()

    def reset_ledger(self, cap: int | None = None) -> None:
        """Reset counters/queue alongside a gateway ledger reset."""
        if cap is not None:
            self.cap = cap
        self.queue.clear()
        self.staged_bytes = 0
        self.peak_bytes = 0
        self.timeouts = 0
        self._abort_note = None
        self._pending_kicks = 0
        self._kick()

    # ---------------------------------------------------------------- stats
    def stats(self) -> dict:
        return {
            "current_bytes": self.staged_bytes,
            "peak_bytes": self.peak_bytes,
            "cap_bytes": self.cap,
            "waiting": len(self.queue),
            "waiting_packages": [
                {
                    "seq": rec.seq,
                    "id": rec.doc_id,
                    "size": rec.size,
                    "wait_ms": rec.wait_ms,
                    "overtaken": rec.overtaken,
                }
                for rec in self.queue
            ],
            "admission_timeouts": self.timeouts,
            "max_head_overtakes": MAX_HEAD_OVERTAKES,
        }
