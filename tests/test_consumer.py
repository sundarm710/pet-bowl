import asyncio
import time
from collections.abc import Callable, Sequence

import pytest
from helpers import line  # MATCH: import it the way test_app.py does

from petbowl.ingest.consumer import Stats, run_consumer
from petbowl.ingest.service import decode_state, state_key
from petbowl.mq import MemoryBroker, MemoryConsumer, MemoryPublisher, Message

TOPIC = "t"


def _b(x: str | bytes) -> bytes:
    return x if isinstance(x, bytes) else x.encode()


class FakeEvents:
    def __init__(self) -> None:
        self.rows: set[tuple[str, int]] = set()
        self.fail = 0

    async def insert(self, events):
        if self.fail:
            self.fail -= 1
            raise RuntimeError("db down")
        out = []
        for e in events:
            k = (e.device_id, e.seq)
            out.append(k not in self.rows)
            self.rows.add(k)
        return out


class FakeState:
    def __init__(self) -> None:
        self.d: dict[bytes, bytes] = {}

    def get(self, key: bytes) -> bytes | None:
        return self.d.get(key)

    def put(self, key: bytes, value: bytes) -> None:
        self.d[key] = value


class CrashOnCommit:
    """Polls normally, dies on commit: the crash between Postgres and the offset commit."""

    def __init__(self, inner: MemoryConsumer) -> None:
        self._inner = inner

    def poll(self, max_messages: int, timeout_s: float) -> list[Message]:
        return self._inner.poll(max_messages, timeout_s)

    def commit(self, messages: Sequence[Message]) -> None:
        raise RuntimeError("crash before commit")

    def close(self) -> None:
        self._inner.close()


def all_committed(broker: MemoryBroker, group: str, n: int) -> bool:
    return sum(broker.committed(group, TOPIC, p) for p in range(3)) == n


def world(per_device: int = 40, extra: list[tuple[bytes, bytes]] | None = None):
    devices = ("dev-a", "dev-b", "dev-c")
    broker = MemoryBroker()
    broker.create_topic(TOPIC, 3)
    items = [(d.encode(), _b(line(d, s))) for s in range(1, per_device + 1) for d in devices] + (
        extra or []
    )
    asyncio.run(MemoryPublisher(broker).publish(TOPIC, items))
    return broker, len(items)


async def run_until(pred: Callable[[], bool], consumer, events, state, **kw) -> Stats:
    stop = asyncio.Event()
    task = asyncio.create_task(
        run_consumer(consumer, events, state, stop=stop, poll_timeout_s=0.01, **kw)
    )
    deadline = time.monotonic() + 5
    while not pred() and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    stop.set()
    return await task


def test_consumes_everything_and_commits() -> None:
    broker, n = world()
    events, state = FakeEvents(), FakeState()
    stats = asyncio.run(
        run_until(
            lambda: len(events.rows) == n,
            MemoryConsumer(broker, "g", [TOPIC]),
            events,
            state,
            max_batch=25,
        )
    )
    assert len(events.rows) == n
    assert stats.accepted == n
    assert stats.batches > 1
    assert decode_state(state.get(state_key("dev-a"))).max_seq == 40
    assert MemoryConsumer(broker, "g", [TOPIC]).poll(10, 0) == []


def test_db_failure_retries_without_losing_anything() -> None:
    broker, n = world()
    events, state = FakeEvents(), FakeState()
    events.fail = 2
    stats = asyncio.run(
        run_until(
            lambda: len(events.rows) == n,
            MemoryConsumer(broker, "g", [TOPIC]),
            events,
            state,
            retry_base_s=0.01,
        )
    )
    assert stats.failures == 2
    assert len(events.rows) == n


def test_crash_before_commit_redelivers_harmlessly() -> None:
    broker, n = world()
    events, state = FakeEvents(), FakeState()

    with pytest.raises(RuntimeError, match="crash before commit"):
        asyncio.run(
            run_consumer(
                CrashOnCommit(MemoryConsumer(broker, "g", [TOPIC])),
                events,
                state,
                stop=asyncio.Event(),
                poll_timeout_s=0.01,
            )
        )
    stored = len(events.rows)
    assert stored > 0

    stats = asyncio.run(
        run_until(
            lambda: all_committed(broker, "g", n),
            MemoryConsumer(broker, "g", [TOPIC]),
            events,
            state,
        )
    )
    assert len(events.rows) == n
    assert stats.duplicates == stored
    assert decode_state(state.get(state_key("dev-c"))).max_seq == 40


def test_rejects_are_counted_and_committed() -> None:
    broker, n = world(per_device=5, extra=[(b"dev-a", b'{"nope": 1}')])
    events, state = FakeEvents(), FakeState()
    stats = asyncio.run(
        run_until(
            lambda: len(events.rows) == n - 1,
            MemoryConsumer(broker, "g", [TOPIC]),
            events,
            state,
        )
    )
    assert stats.rejected == 1
    assert stats.accepted == n - 1
    assert MemoryConsumer(broker, "g", [TOPIC]).poll(10, 0) == []
