from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import time
from collections.abc import Sequence
from dataclasses import dataclass

from petbowl.ingest.config import Settings
from petbowl.ingest.db import PgEvents, apply_schema, open_pool
from petbowl.ingest.repair import repair_state
from petbowl.ingest.service import (
    BatchResult,
    EventStore,
    ItemResult,
    Outcome,
    StateStore,
    process_batch,
)
from petbowl.kv.store import KV
from petbowl.mq import Consumer, Message
from petbowl.mq.kafka import KafkaConsumer, create_topic

log = logging.getLogger("petbowl.ingest.consumer")


@dataclass(frozen=True)
class ConsumerSettings:
    kafka_bootstrap: str = "127.0.0.1:9092"
    topic: str = "petbowl.events"
    partitions: int = 3
    group: str = "petbowl-ingest"
    max_batch: int = 500


def consumer_settings_from_env() -> ConsumerSettings:
    return ConsumerSettings(
        kafka_bootstrap=os.environ.get("PETBOWL_KAFKA", "127.0.0.1:9092"),
        topic=os.environ.get("PETBOWL_TOPIC", "petbowl.events"),
        partitions=int(os.environ.get("PETBOWL_TOPIC_PARTITIONS", "3")),
        group=os.environ.get("PETBOWL_GROUP", "petbowl-ingest"),
    )


@dataclass
class Stats:
    batches: int = 0
    consumed: int = 0
    accepted: int = 0
    duplicates: int = 0
    rejected: int = 0
    gaps: int = 0
    late: int = 0
    failures: int = 0


def _counts(result: BatchResult) -> tuple[int, int, int, int, int]:
    accepted = [r for r in result.items if r.outcome is Outcome.ACCEPTED]
    return (
        len(accepted),
        result.count(Outcome.DUPLICATE),
        result.count(Outcome.REJECTED),
        sum(1 for r in accepted if r.detail.startswith("gap")),
        sum(1 for r in accepted if r.detail == "late"),
    )


def _rejects(result: BatchResult) -> list[ItemResult]:
    # MATCH: the per-item results on your BatchResult
    return [r for r in result.items if r.outcome is Outcome.REJECTED]


async def _process_with_retry(
    msgs: Sequence[Message],
    events: EventStore,
    state: StateStore,
    stop: asyncio.Event,
    stats: Stats,
    retry_base_s: float,
    retry_cap_s: float,
) -> BatchResult | None:
    delay = retry_base_s
    while True:
        try:
            return await process_batch([m.value for m in msgs], events, state)
        except Exception:
            stats.failures += 1
            log.exception("batch of %d failed, retrying in %.1fs", len(msgs), delay)
            if stop.is_set():
                return None  # not committed, will be redelivered
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), delay)
            delay = min(delay * 2, retry_cap_s)


async def run_consumer(
    consumer: Consumer,
    events: EventStore,
    state: StateStore,
    *,
    stop: asyncio.Event,
    max_batch: int = 500,
    poll_timeout_s: float = 0.5,
    retry_base_s: float = 0.2,
    retry_cap_s: float = 5.0,
    report_every_s: float = 5.0,
) -> Stats:
    stats = Stats()
    started = last_report = time.monotonic()
    while not stop.is_set():
        msgs = await asyncio.to_thread(consumer.poll, max_batch, poll_timeout_s)
        if not msgs:
            continue
        result = await _process_with_retry(
            msgs, events, state, stop, stats, retry_base_s, retry_cap_s
        )
        if result is None:
            break

        accepted, duplicates, rejected, gaps, late = _counts(result)
        stats.batches += 1
        stats.consumed += len(msgs)
        stats.accepted += accepted
        stats.duplicates += duplicates
        stats.rejected += rejected
        stats.gaps += gaps
        stats.late += late
        for r in _rejects(result)[:20]:
            m = msgs[r.index]
            log.warning("rejected %s[%d]@%d: %s", m.topic, m.partition, m.offset, r.detail)

        await asyncio.to_thread(consumer.commit, msgs)

        now = time.monotonic()
        if now - last_report >= report_every_s:
            last_report = now
            log.info(
                "consumed=%d accepted=%d dup=%d rejected=%d gaps=%d late=%d "
                "failures=%d rate=%.0f/s",
                stats.consumed,
                stats.accepted,
                stats.duplicates,
                stats.rejected,
                stats.gaps,
                stats.late,
                stats.failures,
                stats.consumed / (now - started),
            )
    return stats


def open_kv(s: Settings) -> KV:
    s.kv_path.parent.mkdir(parents=True, exist_ok=True)
    return KV(s.kv_path, s.kv_policy, s.kv_interval_s)  # type: ignore[arg-type]


async def amain(settings: Settings, cs: ConsumerSettings) -> None:
    kv = open_kv(settings)  # fails fast if another process holds the lock
    pool = await open_pool(settings.db_url, schema=settings.schema)
    try:
        await apply_schema(pool)
        await repair_state(pool, kv)
        await asyncio.to_thread(create_topic, cs.kafka_bootstrap, cs.topic, cs.partitions)
        consumer = KafkaConsumer(cs.kafka_bootstrap, cs.group, [cs.topic])

        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)

        log.info("consuming %s as group %s", cs.topic, cs.group)
        try:
            stats = await run_consumer(
                consumer, PgEvents(pool), kv, stop=stop, max_batch=cs.max_batch
            )
            log.info("stopped: %s", stats)
        finally:
            consumer.close()
    finally:
        await pool.close()
        kv.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    asyncio.run(amain(Settings.from_env(), consumer_settings_from_env()))


if __name__ == "__main__":
    main()
