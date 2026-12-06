"""The OTel sink, offline: an in-memory exporter stands in for the collector."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from tests.runtime.test_runner import shop

from pipeloom.api import Project, ProjectOptions
from pipeloom.events.bus import EventBus
from pipeloom.graph.selectors import Selection
from pipeloom.runtime.run import RunOptions
from pipeloom.testing.clock import FakeClock
from pipeloom_otel.sink import OtelSink, run_span_id, trace_id, unit_span_id
from pipeloom_otel.spec import SPEC, OtelOptions

CLOCK = FakeClock(datetime(2026, 1, 1, tzinfo=UTC), step=timedelta(milliseconds=1))
STAGING = ("stg_customers", "stg_orders", "stg_payments")


def test_a_three_unit_process_run_is_one_trace(tmp_path: Path) -> None:
    root = shop(tmp_path)
    exporter = InMemorySpanExporter()
    sink = OtelSink(exporter=exporter)
    project = Project(
        ProjectOptions(project_dir=root, target="ci", env={"PIPELOOM_USER": "tester"}),
        clock=CLOCK,
        invocation_id="inv",
    )
    with EventBus([(sink, 1)], clock=CLOCK, invocation_id="inv") as bus:
        outcome = project.run(
            RunOptions(Selection(select=STAGING), run_id="run1", workers=3, boundary="task"), bus
        )
    assert outcome.exit_code == 0
    spans = exporter.get_finished_spans()
    assert len(spans) == 4
    assert {s.context.trace_id for s in spans} == {trace_id("run1")}
    [run] = [s for s in spans if s.parent is None]
    assert run.name == "run shop" and run.context.span_id == run_span_id("run1")
    assert run.attributes is not None
    assert run.attributes["cicd.pipeline.result"] == "success"
    assert run.attributes["pipeloom.run_id"] == "run1"
    children = [s for s in spans if s.parent is not None]
    assert len(children) == 3
    for child in children:
        assert child.parent is not None and child.parent.span_id == run.context.span_id
        assert child.status.status_code is StatusCode.OK
        assert child.attributes is not None
        unit = str(child.attributes["pipeloom.unit_id"])
        assert unit in STAGING and child.name == f"task {unit}"
        assert child.context.span_id == unit_span_id("run1", unit, 1)
        assert child.attributes["cicd.pipeline.task.name"] == unit
        assert child.start_time is not None and child.end_time is not None
        assert child.start_time <= child.end_time


def test_the_spec_builds_the_sink_and_keeps_secrets_out_of_repr() -> None:
    opts = OtelOptions(headers={"authorization": "Bearer abc"})
    sink = SPEC.factory(opts)
    assert repr(sink) == "OtelSink()"
    assert OtelOptions().service_name == "pipeloom"
