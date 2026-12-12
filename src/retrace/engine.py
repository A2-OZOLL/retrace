"""Bounded async DAG scheduling over durable checkpoints."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from retrace.store import Lease, LeaseLost, Store
from retrace.workflow import Context, Task, Workflow, encode


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: str
    outputs: dict[str, Any]
    errors: dict[str, str]


class Engine:
    def __init__(self, store: Store, *, concurrency: int = 4, lease_ttl: float = 15.0):
        if not isinstance(store, Store):
            raise TypeError("store must be a Store")
        if type(concurrency) is not int or concurrency < 1:
            raise ValueError("concurrency must be a positive integer")
        if (
            isinstance(lease_ttl, bool)
            or not isinstance(lease_ttl, (int, float))
            or not math.isfinite(lease_ttl)
            or lease_ttl < 0.3
        ):
            raise ValueError("lease_ttl must be finite and at least 0.3 seconds")
        self.store = store
        self.concurrency = concurrency
        self.lease_ttl = lease_ttl

    async def run(
        self, workflow: Workflow, input: Any = None, *, key: str | None = None
    ) -> RunResult:
        """Create and execute a run, optionally under an idempotent submission key.

        Repeating the same key with the same workflow and input resumes or
        returns the original run instead of executing a duplicate.
        """
        run_id = self.store.create(workflow, input, key=key)
        return await self.resume(workflow, run_id)

    async def retry(
        self, workflow: Workflow, run_id: str, *, tasks: Sequence[str] | None = None
    ) -> RunResult:
        """Retry selected failures (all by default) and their eligible blocked descendants."""
        self.store.retry_failed(workflow, run_id, tasks)
        return await self.resume(workflow, run_id)

    def _result(self, run_id: str) -> RunResult:
        tasks = self.store.tasks(run_id)
        return RunResult(
            run_id,
            self.store.run(run_id)["status"],
            {name: task["output"] for name, task in tasks.items() if task["status"] == "succeeded"},
            {name: task["error"] for name, task in tasks.items() if task["status"] == "failed"},
        )

    async def resume(self, workflow: Workflow, run_id: str) -> RunResult:
        lease = self.store.claim(run_id, workflow, self.lease_ttl)
        if lease is None:
            return self._result(run_id)
        return await self._run_claimed(workflow, lease)

    async def _run_claimed(self, workflow: Workflow, lease: Lease) -> RunResult:
        """Execute a lease already acquired by a worker dispatcher."""
        run_id = lease.run_id
        scheduler = asyncio.create_task(self._schedule(workflow, lease))
        heartbeat = asyncio.create_task(self._heartbeat(lease))
        try:
            done, _ = await asyncio.wait(
                (scheduler, heartbeat), return_when=asyncio.FIRST_COMPLETED
            )
            if heartbeat in done:
                await heartbeat  # Propagate ownership or storage failures; never keep executing.
            status = await scheduler
            self.store.release(lease, status)
            return self._result(run_id)
        except LeaseLost:
            if self.store.run(run_id)["status"] == "cancelled":
                return self._result(run_id)
            raise
        finally:
            scheduler.cancel()
            heartbeat.cancel()
            await asyncio.gather(scheduler, heartbeat, return_exceptions=True)
            with contextlib.suppress(LeaseLost):
                # A successful release has already cleared the owner and is fenced out here.
                self.store.release(lease, "paused")

    async def _heartbeat(self, lease: Lease) -> None:
        while True:
            await asyncio.sleep(self.lease_ttl / 3)
            self.store.heartbeat(lease, self.lease_ttl)

    async def _execute(
        self,
        task: Task,
        lease: Lease,
        state: dict[str, Any],
        run_input: Any = None,
        dependencies: dict[str, Any] | None = None,
    ) -> None:
        if dependencies is None:
            snapshots = self.store.tasks(lease.run_id)
            dependencies = {name: snapshots[name]["output"] for name in task.needs}
            run_input = self.store.run(lease.run_id)["input"]
        attempt = self.store.start_task(lease, task.name)
        signal = None
        if task.wait_for is not None:
            present, signal = self.store.signal_payload(lease.run_id, task.wait_for)
            if not present:
                raise RuntimeError(f"task {task.name} started without signal {task.wait_for}")
        # Copy through JSON so a task mutating its context cannot leak into
        # siblings that share the scheduler's snapshot.
        context = Context(
            lease.run_id,
            task.name,
            attempt,
            json.loads(encode(run_input)),
            json.loads(encode(dependencies)),
            signal,
        )
        try:
            output = await asyncio.wait_for(task.fn(context), timeout=task.timeout)
            # Normalize values through JSON before checkpointing; resumed and fresh values agree.
            output = json.loads(encode(output))
        except Exception as exc:
            failures = state["failures"] + 1
            retry_at = (
                time.time() + task.retry.delay(failures)
                if task.retry.can_retry(exc, failures)
                else None
            )
            error = f"{type(exc).__name__}: {exc}"[:4000]
            self.store.finish_task(lease, task.name, error=error, retry_at=retry_at)
        else:
            self.store.finish_task(lease, task.name, output=output)

    async def _schedule(self, workflow: Workflow, lease: Lease) -> str:
        run_input = self.store.run(lease.run_id)["input"]
        active: dict[str, asyncio.Task[None]] = {}
        try:
            while True:
                # Retrieve every completed task, including exceptions, before scheduling more work.
                for name in list(active):
                    if active[name].done():
                        await active.pop(name)
                states = self.store.tasks(lease.run_id)
                for task in workflow.tasks:
                    state = states[task.name]
                    if task.name in active or state["status"] not in ("pending", "retrying"):
                        continue
                    dependencies = [states[name]["status"] for name in task.needs]
                    if any(status in ("failed", "blocked") for status in dependencies):
                        self.store.block_task(lease, task.name)
                        states[task.name]["status"] = "blocked"
                    elif (
                        len(active) < self.concurrency
                        and state["next_at"] <= time.time()
                        and all(status == "succeeded" for status in dependencies)
                    ):
                        if task.wait_for is not None:
                            present, _ = self.store.signal_payload(lease.run_id, task.wait_for)
                            if not present:
                                self.store.mark_waiting(lease, task.name, task.wait_for)
                                continue
                        active[task.name] = asyncio.create_task(
                            self._execute(
                                task,
                                lease,
                                state,
                                run_input,
                                {name: states[name]["output"] for name in task.needs},
                            )
                        )
                states = self.store.tasks(lease.run_id)
                if not active and all(
                    t["status"] in ("succeeded", "failed", "blocked") for t in states.values()
                ):
                    return (
                        "failed"
                        if any(t["status"] == "failed" for t in states.values())
                        else "succeeded"
                    )
                if not active and any(t["status"] == "waiting" for t in states.values()):
                    runnable = any(
                        states[t.name]["status"] in ("pending", "retrying")
                        and all(states[dep]["status"] == "succeeded" for dep in t.needs)
                        for t in workflow.tasks
                    )
                    if not runnable:
                        return "waiting"
                # Sleep until the next retry deadline instead of busy-polling
                # the database every 50ms through a long backoff. The one
                # second cap keeps cancellation and signal checks responsive;
                # the heartbeat fences ownership independently.
                now = time.time()
                deadlines = [
                    states[t.name]["next_at"]
                    for t in workflow.tasks
                    if states[t.name]["status"] in ("pending", "retrying")
                    and states[t.name]["next_at"] > now
                    and all(states[dep]["status"] == "succeeded" for dep in t.needs)
                ]
                delay = min(max(min(deadlines) - now, 0.01), 1.0) if deadlines else 0.05
                if active:
                    await asyncio.wait(
                        active.values(), timeout=delay, return_when=asyncio.FIRST_COMPLETED
                    )
                else:
                    await asyncio.sleep(delay)
        finally:
            for future in active.values():
                future.cancel()
            await asyncio.gather(*active.values(), return_exceptions=True)
