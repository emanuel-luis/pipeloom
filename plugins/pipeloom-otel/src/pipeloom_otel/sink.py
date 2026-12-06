"""Turn pipeloom run and unit events into one OpenTelemetry trace per run (ADR-0061).

The run is the root span and each unit attempt a child span. Trace and span ids are hashes of the
pipeloom ids, so every process of one run (unit tasks, finalize) reports into the same trace and
the children find their parent without talking to the process that ends the run. A span is built
when its terminal event arrives, with start times taken from the events, so a process that never
saw the start (finalize) still reports the root span.
"""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Final

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.id_generator import IdGenerator
from opentelemetry.trace import NonRecordingSpan, SpanContext, Status, StatusCode, TraceFlags

from pipeloom.events.bus import PlanInfo
from pipeloom.events.model import Event
from pipeloom.secrets.resolve import contains_secret

_UNIT_END: Final = {
    "unit.succeeded": "success",
    "unit.failed": "failure",
    "unit.timed_out": "timeout",
    "unit.cancelled": "cancellation",
    "unit.skipped": "skip",  # only one that follows unit.started: a gate skip (ADR-0071)
}
_FAILING_SKIPS: Final = frozenset({"upstream_failed", "fail_fast"})
_RUN_END: Final = {"succeeded": "success", "failed": "failure", "cancelled": "cancellation"}


def _digest(label: str, size: int) -> int:
    value = int.from_bytes(hashlib.sha256(label.encode()).digest()[:size], "big")
    return value or 1  # all-zero ids are invalid


def trace_id(run_id: str) -> int:
    """The trace id of a pipeloom run: 128 bits of a hash of the run id."""
    return _digest(f"run:{run_id}", 16)


def run_span_id(run_id: str) -> int:
    return _digest(f"span:run:{run_id}", 8)


def unit_span_id(run_id: str, unit_id: str, attempt: int) -> int:
    return _digest(f"span:unit:{run_id}:{unit_id}:{attempt}", 8)


class _RaisingProcessor(SpanProcessor):
    """Exports each span as it ends and raises when the export fails, so the event bus counts the
    failure against the sink (SimpleSpanProcessor logs and swallows it)."""

    def __init__(self, exporter: SpanExporter) -> None:
        self._exporter = exporter

    def on_end(self, span: ReadableSpan) -> None:
        if self._exporter.export((span,)) is SpanExportResult.FAILURE:
            raise RuntimeError("OpenTelemetry span export failed")

    def shutdown(self) -> None:
        self._exporter.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


class _Ids(IdGenerator):
    """Hands out the ids the sink set just before it starts a span."""

    def __init__(self) -> None:
        self.trace = 1
        self.span = 1

    def generate_span_id(self) -> int:
        return self.span

    def generate_trace_id(self) -> int:
        return self.trace


def _ns(ts: datetime) -> int:
    return int(ts.timestamp()) * 1_000_000_000 + ts.microsecond * 1000


class OtelSink:
    """Emits one span per run and per unit attempt."""

    name = "otel"

    def __init__(
        self,
        *,
        service_name: str = "pipeloom",
        endpoint: str | None = None,
        headers: Mapping[str, str] | None = None,
        exporter: SpanExporter | None = None,
    ) -> None:
        self._service_name = service_name
        self._endpoint = endpoint
        self._headers = None if headers is None else dict(headers)
        self._exporter = exporter
        self._provider: TracerProvider | None = None
        self._ids = _Ids()
        self._lock = threading.Lock()
        self._project: str | None = None
        self._target: str | None = None
        self._open: dict[str, tuple[int, datetime]] = {}
        """Unit id to the attempt that started and has not ended, with its start time."""

    def __repr__(self) -> str:  # headers may hold credentials
        return "OtelSink()"

    def plan_ready(self, info: PlanInfo) -> None:
        meta = info.manifest["metadata"]
        self._project, self._target = str(meta["project"]), str(meta["target"])

    def emit(self, event: Event) -> None:
        if event.run_id is None:
            return
        if event.type == "run.started":
            self._project = str(event.data.get("project", self._project or ""))
            self._target = str(event.data.get("target", self._target or ""))
        elif event.type == "run.completed":
            if event.data.get("replay") is not True:  # a retried finalize: the first reported
                self._run_span(event)
        elif event.type == "unit.started" and event.unit_id and event.attempt is not None:
            self._open[event.unit_id] = (event.attempt, event.ts)
        elif event.type in _UNIT_END and event.unit_id:
            started = self._open.pop(event.unit_id, None)
            failing = event.type == "unit.skipped" and event.data.get("reason") in _FAILING_SKIPS
            if (started is not None or event.attempt is not None) and not failing:
                attempt = event.attempt if event.attempt is not None else (started or (1,))[0]
                self._unit_span(event, attempt, started[1] if started else None)

    def flush(self) -> None:
        if self._provider is not None:
            self._provider.force_flush()

    def close(self) -> None:
        if self._provider is not None:
            self._provider.shutdown()

    # -- spans --------------------------------------------------------------------------------

    def _tracer(self) -> trace.Tracer | None:
        if self._provider is None:
            exporter = self._exporter
            if exporter is None:
                if self._headers and contains_secret(json.dumps(self._headers)):
                    return None  # built without secret resolution: a command that never runs
                from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

                exporter = OTLPSpanExporter(endpoint=self._endpoint, headers=self._headers)
            self._provider = TracerProvider(
                resource=Resource.create({"service.name": self._service_name}),
                id_generator=self._ids,
            )
            self._provider.add_span_processor(_RaisingProcessor(exporter))
        return self._provider.get_tracer("pipeloom_otel")

    def _record(
        self,
        name: str,
        trace_: int,
        span_id: int,
        parent: int | None,
        start: int,
        end: int,
        attributes: dict[str, Any],
        status: Status,
    ) -> None:
        with self._lock:
            tracer = self._tracer()
            if tracer is None:
                return
            context = Context()  # never the ambient span: the run span is a root
            if parent is not None:
                ctx = SpanContext(trace_, parent, False, TraceFlags(TraceFlags.SAMPLED))
                context = trace.set_span_in_context(NonRecordingSpan(ctx))
            self._ids.trace, self._ids.span = trace_, span_id
            span = tracer.start_span(name, context=context, start_time=start, attributes=attributes)
            span.set_status(status)
            span.end(end_time=end)

    def _run_span(self, event: Event) -> None:
        assert event.run_id is not None
        project = self._project or "pipeloom"
        result = _RUN_END.get(str(event.data.get("status")), "failure")
        duration_ms = event.data.get("duration_ms")
        end = _ns(event.ts)
        start = end - (duration_ms * 1_000_000 if isinstance(duration_ms, int) else 0)
        attributes: dict[str, Any] = {
            "cicd.pipeline.name": project,
            "cicd.pipeline.run.id": event.run_id,
            "cicd.pipeline.result": result,
            "pipeloom.project": project,
            "pipeloom.target": self._target or "",
            "pipeloom.run_id": event.run_id,
            "pipeloom.status": str(event.data.get("status")),
        }
        for key in ("exit_code", "rows_written", "bytes_written"):
            if isinstance(event.data.get(key), int):
                attributes[f"pipeloom.{key}"] = event.data[key]
        status = Status(StatusCode.OK if result == "success" else StatusCode.ERROR)
        self._record(
            f"run {project}",
            trace_id(event.run_id),
            run_span_id(event.run_id),
            None,
            start,
            end,
            attributes,
            status,
        )

    def _unit_span(self, event: Event, attempt: int, started: datetime | None) -> None:
        assert event.run_id is not None and event.unit_id is not None
        project = self._project or "pipeloom"
        result = _UNIT_END[event.type]
        end = _ns(event.ts)
        duration_ms = event.data.get("duration_ms")
        if started is not None:
            start = _ns(started)
        else:
            start = end - (duration_ms * 1_000_000 if isinstance(duration_ms, int) else 0)
        attributes: dict[str, Any] = {
            "cicd.pipeline.name": project,
            "cicd.pipeline.run.id": event.run_id,
            "cicd.pipeline.task.name": event.unit_id,
            "cicd.pipeline.task.run.id": f"{event.run_id}:{event.unit_id}:{attempt}",
            "cicd.pipeline.task.run.result": result,
            "pipeloom.run_id": event.run_id,
            "pipeloom.unit_id": event.unit_id,
            "pipeloom.attempt": attempt,
        }
        for key in ("materialization", "strategy", "relation", "rows_written", "bytes_written"):
            value = event.data.get(key)
            if isinstance(value, (str, int)) and not isinstance(value, bool):
                attributes[f"pipeloom.{key}"] = value
        error = event.data.get("error")
        status = Status(StatusCode.OK if result in ("success", "skip") else StatusCode.ERROR)
        if isinstance(error, dict):
            attributes["error.type"] = str(error.get("code"))
            status = Status(StatusCode.ERROR, str(error.get("message")))
        elif event.type == "unit.timed_out":
            attributes["error.type"] = "timeout"
        self._record(
            f"task {event.unit_id}",
            trace_id(event.run_id),
            unit_span_id(event.run_id, event.unit_id, attempt),
            run_span_id(event.run_id),
            start,
            end,
            attributes,
            status,
        )


__all__ = ["OtelSink", "run_span_id", "trace_id", "unit_span_id"]
