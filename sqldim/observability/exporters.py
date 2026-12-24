"""Span and metric exporters — pluggable backends for OTel-compatible telemetry.

All exporters implement the :class:`SpanExporter` and :class:`MetricExporter`
protocols.  The :class:`ConsoleExporter` ships as a zero-dependency default;
:class:`OTLPSpanExporter` requires the ``[otel]`` optional dependency group.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol, runtime_checkable

from sqldim.observability.metrics import MetricSample
from sqldim.observability.span import PipelineSpan

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Protocols
# ---------------------------------------------------------------------------


@runtime_checkable
class SpanExporter(Protocol):
    """Protocol for exporting :class:`PipelineSpan` instances."""

    def export(self, span: PipelineSpan) -> None: ...


@runtime_checkable
class MetricExporter(Protocol):
    """Protocol for exporting :class:`MetricSample` instances."""

    def export(self, sample: MetricSample) -> None: ...


# ---------------------------------------------------------------------------
# Console exporter (zero dependencies)
# ---------------------------------------------------------------------------


class ConsoleExporter:
    """Writes spans and metrics as JSON lines to *stream* (default ``stderr``).

    This is the zero-dependency fallback — no OTel SDK required.
    Implements both :class:`SpanExporter` and :class:`MetricExporter`
    via type-based dispatch.
    """

    def __init__(self, *, stream=None) -> None:
        self._stream = stream or sys.stderr

    def export(self, item: PipelineSpan | MetricSample) -> None:
        """Dispatch to the correct serializer based on *item* type."""
        if isinstance(item, PipelineSpan):
            self._write(_span_to_dict(item))
        else:
            self._write(_metric_to_dict(item))

    # -- internal --

    def _write(self, obj: dict) -> None:
        try:
            self._stream.write(json.dumps(obj, default=str) + "\n")
            self._stream.flush()
        except Exception:  # noqa: BLE001 — never crash the pipeline
            pass


# ---------------------------------------------------------------------------
# OTLP exporter (optional dependency)
# ---------------------------------------------------------------------------


class OTLPSpanExporter:
    """Exports spans via the OpenTelemetry OTLP gRPC/HTTP exporter.

    Requires the ``[otel]`` optional dependency group.  Raises
    :exc:`ImportError` with a helpful message if the SDK is not installed.
    """

    def __init__(self, endpoint: str = "http://localhost:4317") -> None:
        try:
            from opentelemetry import trace  # noqa: F401  # type: ignore[import-not-found]
            from opentelemetry.sdk.trace import TracerProvider  # type: ignore[import-not-found]
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (  # type: ignore[import-not-found]
                OTLPSpanExporter as _OTLPSpanExporter,
            )
            from opentelemetry.sdk.trace.export import BatchSpanProcessor  # type: ignore[import-not-found]
            from opentelemetry.sdk.resources import Resource  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "The [otel] optional dependency group is required for OTLP "
                "export.  Install it with:  pip install sqldim[otel]"
            ) from exc

        resource = Resource.create({"service.name": "sqldim"})
        provider = TracerProvider(resource=resource)
        provider.add_span_processor(
            BatchSpanProcessor(_OTLPSpanExporter(endpoint=endpoint))
        )
        trace.set_tracer_provider(provider)
        self._trace = trace
        self._tracer = trace.get_tracer("sqldim.pipeline")

    def export(self, span: PipelineSpan) -> None:
        # The span is over: it is sent with the times it had, not those of now.
        otel_span = self._tracer.start_span(
            span.name, start_time=_nanoseconds(span.start_time)
        )
        for k, v in span.attributes.items():
            otel_span.set_attribute(k, v)
        if span.status.value == "error":
            otel_span.set_status(self._trace.StatusCode.ERROR, span.error)
        otel_span.end(end_time=_nanoseconds(span.end_time))


class OTLPMetricExporter:
    """Exports metrics via the OpenTelemetry OTLP metric exporter.

    Requires the ``[otel]`` optional dependency group.  Raises
    :exc:`ImportError` with a helpful message if the SDK is not installed.
    """

    def __init__(self, endpoint: str = "http://localhost:4317") -> None:
        try:
            from opentelemetry import metrics  # noqa: F401  # type: ignore[import-not-found]
            from opentelemetry.sdk.metrics import MeterProvider  # type: ignore[import-not-found]
            from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (  # type: ignore[import-not-found]
                OTLPMetricExporter as _OTLPMetricExporter,
            )
            from opentelemetry.sdk.metrics.export import (  # type: ignore[import-not-found]
                PeriodicExportingMetricReader,
            )
            from opentelemetry.sdk.resources import Resource  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "The [otel] optional dependency group is required for OTLP "
                "metric export.  Install it with:  pip install sqldim[otel]"
            ) from exc

        resource = Resource.create({"service.name": "sqldim"})
        reader = PeriodicExportingMetricReader(_OTLPMetricExporter(endpoint=endpoint))
        provider = MeterProvider(resource=resource, metric_readers=[reader])
        metrics.set_meter_provider(provider)
        self._meter = metrics.get_meter("sqldim.pipeline")
        self._recorders: dict[str, Any] = {}

    def export(self, sample: MetricSample) -> None:
        key = f"{sample.name}:{sample.kind.value}"
        if key not in self._recorders:
            self._recorders[key] = self._create_recorder(sample)
        self._recorders[key](sample.value, attributes=sample.labels)

    def _create_recorder(self, sample: MetricSample) -> Any:
        """The method that records *sample*: each OTel instrument names it differently."""
        if sample.kind.value == "counter":
            return self._meter.create_counter(sample.name).add
        if sample.kind.value == "histogram":
            return self._meter.create_histogram(sample.name).record
        return self._meter.create_gauge(sample.name).set


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _nanoseconds(at: datetime | None) -> int | None:
    """*at* as OpenTelemetry counts time, to the microsecond."""
    if at is None:
        return None
    return (at - _EPOCH) // timedelta(microseconds=1) * 1000


def _span_to_dict(span: PipelineSpan) -> dict:
    return {
        "type": "span",
        "name": span.name,
        "status": span.status.value,
        "duration_s": span.duration_s,
        "start_time": span.start_time.isoformat() if span.start_time else None,
        "end_time": span.end_time.isoformat() if span.end_time else None,
        "attributes": span.attributes,
        "error": span.error,
    }


def _metric_to_dict(sample: MetricSample) -> dict:
    return {
        "type": "metric",
        "name": sample.name,
        "value": sample.value,
        "kind": sample.kind.value,
        "labels": sample.labels,
        "timestamp": sample.timestamp.isoformat() if sample.timestamp else None,
    }
