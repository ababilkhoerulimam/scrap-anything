"""Batch dispatch loop shared by the backfill and topic harvest workers."""

import asyncio
import logging
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional
from urllib.parse import urlparse

from processors.crawl_frontier import interleave_by_portal
from processors.domain_policy import DomainCircuitBreaker, default_circuit_breaker
from processors.record_writer import JsonlSink

logger = logging.getLogger("worker_loop")

ProcessItem = Callable[[Dict[str, Any], JsonlSink], Awaitable[None]]

WORKER_ERROR_MAX_CHARS = 300
# Consecutive per-item exceptions beyond this look systemic (broken session,
# disk full) and abort the worker so the parent resets in_progress rows instead
# of burning every URL's retry budget.
WORKER_ERROR_LIMIT = 5


async def run_async_worker(
    worker_id: int,
    frontier,
    output_part_file: str,
    process_item: ProcessItem,
    concurrency: int,
    limit_per_worker: int,
    label: str,
    portal_filter: Optional[str] = None,
    interleave: bool = True,
    startup_stagger: float = 0.0,
    breaker: Optional[DomainCircuitBreaker] = None,
    claim: Optional[Callable[[int], list]] = None,
) -> int:
    """Claims frontier batches and dispatches them over an async worker pool.

    process_item receives one candidate and the sink, and is responsible for
    fetching it and emitting either a record or a failure. The loop owns batch
    claiming, portal interleaving, per-domain throttling from domain_policy,
    and final flush. A tripped circuit breaker forces single-flight dispatch
    with backoff delay for that domain until its cooldown expires.
    """
    part_path = Path(output_part_file)
    part_path.parent.mkdir(parents=True, exist_ok=True)
    breaker = breaker or default_circuit_breaker

    with open(part_path, "a", encoding="utf-8") as out_f:
        sink = JsonlSink(out_f, frontier, label=label, output_name=part_path.name)
        domain_semaphores: Dict[tuple, asyncio.Semaphore] = {}
        consecutive_errors = 0

        async def invoke(item: Dict[str, Any]) -> None:
            nonlocal consecutive_errors
            try:
                await process_item(item, sink)
                consecutive_errors = 0
            except Exception as exc:
                consecutive_errors += 1
                url = item.get("url", "")
                reason = f"Worker error: {exc}"[:WORKER_ERROR_MAX_CHARS]
                logger.exception("worker_error label=%s url=%s error=%s", label, url, exc)
                try:
                    await sink.fail(url, reason)
                except Exception:
                    logger.exception("worker_error_record_failed label=%s url=%s", label, url)
                if consecutive_errors >= WORKER_ERROR_LIMIT:
                    logger.error(
                        "worker_abort label=%s consecutive_errors=%s error=%s",
                        label, consecutive_errors, exc,
                    )
                    raise

        async def dispatch(item: Dict[str, Any]) -> None:
            domain = urlparse(item.get("url", "")).netloc.replace("www.", "").lower()
            policy = breaker.effective_policy(domain)
            if policy.concurrency <= 0 and policy.delay <= 0:
                await invoke(item)
                return
            semaphore = None
            if policy.concurrency > 0:
                key = (domain, policy.concurrency)
                semaphore = domain_semaphores.get(key)
                if semaphore is None:
                    semaphore = asyncio.Semaphore(policy.concurrency)
                    domain_semaphores[key] = semaphore
            if semaphore is not None:
                async with semaphore:
                    if policy.delay > 0:
                        await asyncio.sleep(policy.delay)
                    await invoke(item)
            else:
                await asyncio.sleep(policy.delay)
                await invoke(item)

        async def consume(queue: asyncio.Queue) -> None:
            while True:
                try:
                    item = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await dispatch(item)
                finally:
                    queue.task_done()

        while sink.count < limit_per_worker:
            if startup_stagger and worker_id > 0:
                await asyncio.sleep(startup_stagger * worker_id)

            remaining = limit_per_worker - sink.count
            if remaining <= 0:
                break
            claim_limit = min(concurrency * 4, remaining)
            if claim is not None:
                batch = claim(claim_limit)
            else:
                batch = frontier.claim_pending_batch(limit=claim_limit, portal=portal_filter)
            if not batch:
                break
            if interleave and not portal_filter:
                batch = interleave_by_portal(batch)

            queue: asyncio.Queue = asyncio.Queue()
            for item in batch:
                queue.put_nowait(item)

            await asyncio.gather(*[asyncio.create_task(consume(queue)) for _ in range(concurrency)])
            await sink.flush()
            logger.info("%s Batch completed | Extracted: %s articles", label, sink.count)

        return sink.count
