"""24/7 historical IDX tick & disclosure Kafka replay producer."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pipelines.replay.producer import (
        DEFAULT_REPLAY_SPEED,
        DEFAULT_REPLAY_TICKERS,
        PIPELINE_NAME_KAFKA_REPLAY,
        AioKafkaTransport,
        DuckDBReplaySourceReader,
        FixtureReplaySourceReader,
        HistoricalKafkaReplayProducer,
        IdxDisclosureEvent,
        IdxTickEvent,
        QueuedKafkaMessage,
        ReplayInputBundle,
        ReplayRunSummary,
        ReplaySettings,
        S3ReplaySourceReader,
        assert_local_kafka_bootstrap,
        build_kafka_ssl_context,
        build_replay_events,
        load_replay_settings,
        parse_ticker_list,
        resolve_replay_inputs,
    )

_LAZY_EXPORTS: dict[str, str] = {
    "DEFAULT_REPLAY_SPEED": "pipelines.replay.producer",
    "DEFAULT_REPLAY_TICKERS": "pipelines.replay.producer",
    "PIPELINE_NAME_KAFKA_REPLAY": "pipelines.replay.producer",
    "AioKafkaTransport": "pipelines.replay.producer",
    "DuckDBReplaySourceReader": "pipelines.replay.producer",
    "FixtureReplaySourceReader": "pipelines.replay.producer",
    "HistoricalKafkaReplayProducer": "pipelines.replay.producer",
    "IdxDisclosureEvent": "pipelines.replay.producer",
    "IdxTickEvent": "pipelines.replay.producer",
    "QueuedKafkaMessage": "pipelines.replay.producer",
    "ReplayInputBundle": "pipelines.replay.producer",
    "ReplayRunSummary": "pipelines.replay.producer",
    "ReplaySettings": "pipelines.replay.producer",
    "S3ReplaySourceReader": "pipelines.replay.producer",
    "assert_local_kafka_bootstrap": "pipelines.replay.producer",
    "build_kafka_ssl_context": "pipelines.replay.producer",
    "build_replay_events": "pipelines.replay.producer",
    "load_replay_settings": "pipelines.replay.producer",
    "parse_ticker_list": "pipelines.replay.producer",
    "resolve_replay_inputs": "pipelines.replay.producer",
}

__all__ = [
    "DEFAULT_REPLAY_SPEED",
    "DEFAULT_REPLAY_TICKERS",
    "PIPELINE_NAME_KAFKA_REPLAY",
    "AioKafkaTransport",
    "DuckDBReplaySourceReader",
    "FixtureReplaySourceReader",
    "HistoricalKafkaReplayProducer",
    "IdxDisclosureEvent",
    "IdxTickEvent",
    "QueuedKafkaMessage",
    "ReplayInputBundle",
    "ReplayRunSummary",
    "ReplaySettings",
    "S3ReplaySourceReader",
    "assert_local_kafka_bootstrap",
    "build_kafka_ssl_context",
    "build_replay_events",
    "load_replay_settings",
    "parse_ticker_list",
    "resolve_replay_inputs",
]


def __getattr__(name: str) -> Any:
    """Lazily resolve package re-exports so ``python -m`` never double-imports CLI modules."""
    module_name = _LAZY_EXPORTS.get(name)
    if module_name is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    value = getattr(importlib.import_module(module_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Expose lazy re-exports to ``dir()`` and interactive tooling."""
    return sorted({*globals(), *__all__})
