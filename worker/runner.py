"""Worker process: polls the PG task queue and dispatches handlers.

Run with:  uv run python -m worker

Runtime is configured by env (read through the pydantic Settings):
  WORKER_QUEUES           comma-separated task_type filter (empty = all)
  WORKER_CONCURRENCY      max concurrent in-flight tasks per worker (default 1)
  WORKER_RSS_LIMIT_BYTES  exit when RSS exceeds this after a task (0=off)

Why the config-via-env: all worker pods share one image. Different K8s
Deployments flip which queues they subscribe to by setting WORKER_QUEUES
alone — no code path for "browser worker" vs "general worker".
"""

import asyncio
import contextlib
import logging
import signal
import time
from pathlib import Path

from config import get_settings
from db.base import SessionLocal
from infra.metrics import (
    TASK_DURATION_SECONDS,
    TASK_TOTAL,
    WORKER_RSS_BYTES,
    WORKER_RSS_KILLS,
    WORKER_TASKS_INFLIGHT,
)
from infra.proc import rss_bytes
from worker.handlers import dispatch
from worker.queue import (
    complete, dequeue, extend_lock, fail, reap_dead_tasks, sample_queue_metrics,
)

logger = logging.getLogger(__name__)

_POLL_INTERVAL = 1.0  # seconds between empty-queue polls
_HEARTBEAT_PATH = Path("/tmp/worker-heartbeat")
# Heartbeat is refreshed on this cadence by a background coroutine, decoupled
# from task execution. Must stay well under the container healthcheck's
# staleness window (120 s) so a long-but-healthy task (e.g. serially fetching
# many slow images) doesn't get the pod autoheal-killed mid-run.
_HEARTBEAT_REFRESH_INTERVAL = 15.0
# Task lock lease renewal cadence. Must be well below queue._LOCK_TTL (5 min)
# so long Paddle/ASR/Vision tasks never get re-claimed by a sibling worker.
_LOCK_RENEW_INTERVAL = 60.0
_DEAD_TASK_REAP_INTERVAL = 300  # seconds between dead-task reap cycles
# Queue-depth gauges updated every N seconds — cheaper than per-poll, and
# Prometheus scrape cadence is 15 s+ anyway so finer resolution is wasted.
_QUEUE_METRICS_INTERVAL = 10.0
_shutdown = False


def _handle_signal(sig, _frame):
    global _shutdown  # noqa: PLW0603
    logger.info("Received signal %s, shutting down after current task...", sig)
    _shutdown = True


def _touch_heartbeat() -> None:
    """Write current timestamp to heartbeat file for external liveness checks."""
    try:
        _HEARTBEAT_PATH.write_text(str(int(time.time())))
    except OSError:
        pass


async def _heartbeat_loop() -> None:
    """Refresh the liveness heartbeat on a fixed cadence, independent of task
    execution.

    A long task that stays on the event loop between awaits (serial async
    image downloads, LLM calls) keeps this coroutine schedulable, so the
    healthcheck stays green while real work is in flight. A genuinely wedged
    loop — a sync CPU block or deadlock — starves this coroutine too, so the
    heartbeat still goes stale and the pod is correctly restarted. That's the
    property we want: liveness reflects the event loop, not task duration.
    """
    while not _shutdown:
        _touch_heartbeat()
        await asyncio.sleep(_HEARTBEAT_REFRESH_INTERVAL)


async def _lock_renew_loop(task_id: str) -> None:
    """Periodically extend ``locked_until`` while ``task_id`` is running.

    Runs as a sibling coroutine to ``dispatch()``. Best-effort: transient DB
    errors are logged and retried on the next tick so they never crash an
    otherwise healthy task.
    """
    while True:
        await asyncio.sleep(_LOCK_RENEW_INTERVAL)
        try:
            ok = await extend_lock(task_id)
            if not ok:
                logger.warning("Lock renewal found task %s no longer running", task_id)
                return
        except Exception:  # noqa: BLE001 — renewal must never kill the task
            logger.exception("Failed to extend lock for task %s", task_id)


def _parse_queues(raw: str) -> list[str] | None:
    """Parse WORKER_QUEUES env value. Empty/whitespace ⇒ None (accept all)."""
    items = [q.strip() for q in raw.split(",") if q.strip()]
    return items or None


def _sample_rss_and_maybe_exit(rss_limit: int) -> bool:
    """Update WORKER_RSS_BYTES and return True iff this worker should exit.

    Reads VmRSS once (O(1) syscall); on platforms without procfs (macOS
    dev) ``rss_bytes()`` returns 0 so this always returns False there.
    """
    rss = rss_bytes()
    if not rss:
        return False
    WORKER_RSS_BYTES.set(rss)
    if rss_limit > 0 and rss > rss_limit:
        logger.warning(
            "Worker RSS %d B exceeds limit %d B — exiting for restart",
            rss, rss_limit,
        )
        WORKER_RSS_KILLS.inc()
        return True
    return False


async def _execute_task(task) -> None:
    """Execute one dequeued task with lock-lease renewal and metrics."""
    logger.info("Processing task %s type=%s", task.id, task.task_type)
    t_start = time.monotonic()
    status = "completed"
    WORKER_TASKS_INFLIGHT.inc()
    renewer = asyncio.create_task(_lock_renew_loop(task.id))
    try:
        await dispatch(task.task_type, task.payload)
        await complete(task.id)
    except Exception as e:
        status = "failed"
        logger.exception("Task %s failed: %s", task.id, e)
        await fail(task.id, str(e))
    finally:
        renewer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await renewer
        WORKER_TASKS_INFLIGHT.dec()
        elapsed = time.monotonic() - t_start
        TASK_DURATION_SECONDS.labels(
            task_type=task.task_type, status=status,
        ).observe(elapsed)
        TASK_TOTAL.labels(task_type=task.task_type, status=status).inc()


async def run_worker(*, max_iterations: int | None = None) -> int:
    """Main worker loop. Returns the number of tasks processed.

    ``max_iterations`` is for testing — in production pass None for infinite.
    When ``WORKER_CONCURRENCY > 1``, up to that many dequeued tasks execute
    concurrently on the asyncio event loop; shutdown and RSS self-kill always
    drain all in-flight tasks cleanly before returning.
    """
    cfg = get_settings()
    rss_limit = cfg.worker_rss_limit_bytes
    task_types = _parse_queues(cfg.worker_queues)
    concurrency = max(1, int(getattr(cfg, "worker_concurrency", 1) or 1))

    processed = 0
    started = 0
    inflight: set[asyncio.Task] = set()
    rss_exit = False
    last_reap = time.monotonic()
    last_queue_sample = 0.0  # force immediate first sample
    logger.info(
        "Worker started queues=%s concurrency=%d rss_limit=%d",
        task_types or "*", concurrency, rss_limit,
    )
    _touch_heartbeat()
    heartbeat = asyncio.create_task(_heartbeat_loop())

    def _reap_done_inflight() -> None:
        nonlocal processed, rss_exit
        done_now = [t for t in inflight if t.done()]
        for t in done_now:
            inflight.discard(t)
            processed += 1
            if _sample_rss_and_maybe_exit(rss_limit):
                rss_exit = True

    try:
        while not _shutdown and not rss_exit:
            if max_iterations is not None and started >= max_iterations:
                break

            _reap_done_inflight()
            if rss_exit:
                break

            # Respect bounded concurrency: wait for at least one slot to free up.
            if concurrency > 1 and len(inflight) >= concurrency:
                await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                _reap_done_inflight()
                continue

            # Periodically reap dead tasks (mark exhausted-retry tasks 'dead')
            now = time.monotonic()
            if now - last_reap > _DEAD_TASK_REAP_INTERVAL:
                reaped = await reap_dead_tasks()
                if reaped:
                    logger.info("Reaped %d stale tasks", reaped)
                last_reap = now

            # Queue-depth metrics: sampled on a coarser clock than the poll
            # loop so we don't hammer PG with one aggregate SELECT per second.
            if now - last_queue_sample > _QUEUE_METRICS_INTERVAL:
                try:
                    await sample_queue_metrics()
                except Exception:  # noqa: BLE001 — telemetry must never crash the loop
                    logger.exception("queue metric sampling failed")
                last_queue_sample = now

            async with SessionLocal() as session:
                task = await dequeue(session, task_types=task_types)

            if task is None:
                # Gauge update on idle loops too, so RSS graphs don't flatline
                # when the queue is empty but the pod is still drifting.
                _sample_rss_and_maybe_exit(rss_limit=0)
                if inflight:
                    await asyncio.wait(
                        inflight,
                        timeout=_POLL_INTERVAL,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    _reap_done_inflight()
                else:
                    await asyncio.sleep(_POLL_INTERVAL)
                continue

            started += 1
            if concurrency <= 1:
                await _execute_task(task)
                processed += 1
                # Self-kill check AFTER task completion so we never abort mid-task.
                # If RSS breached during the task and we exit here, K8s restarts us
                # and the next task gets a fresh heap. Much cleaner than waiting
                # for the OOM-killer to end the pod unpredictably.
                if _sample_rss_and_maybe_exit(rss_limit):
                    break
            else:
                inflight.add(asyncio.create_task(_execute_task(task)))
    finally:
        # Drain any in-flight concurrent tasks before exiting so we never
        # abandon a claimed row mid-flight on SIGTERM or RSS self-kill.
        if inflight:
            await asyncio.gather(*inflight, return_exceptions=True)
            _reap_done_inflight()
        heartbeat.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat

    logger.info("Worker stopped after processing %d tasks", processed)
    return processed


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    asyncio.run(run_worker())
