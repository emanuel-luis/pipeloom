# OpenTelemetry

`pipeloom-otel` sends each run as an [OpenTelemetry](https://opentelemetry.io) trace
([ADR-0061](../adr/0061-opentelemetry-sink.md)).

```console
$ pip install "pipeloom[otel]"
```

```yaml
events:
  sinks:
    - kind: otel
      buffered: true
      endpoint: http://localhost:4318/v1/traces
```

The run is the root span (`run <project>`). Each unit attempt is a child span (`task <unit>`), so a retried
unit shows one span per attempt. The trace id is a hash of the run id, and span ids are hashes of the run id, unit
and attempt. Every process of one run (unit tasks, `pipeloom finalize`) therefore reports into the same trace,
with children under the root span, without sharing state.

Attributes on every span: `pipeloom.run_id`, `cicd.pipeline.name` and `cicd.pipeline.run.id`. The run span
adds `cicd.pipeline.result`. Unit spans add `cicd.pipeline.task.name`, `cicd.pipeline.task.run.id`,
`cicd.pipeline.task.run.result`, `pipeloom.unit_id`, `pipeloom.attempt`, `pipeloom.materialization`,
`pipeloom.rows_written` and, on failure, `error.type`.

Options: `service_name` (default `pipeloom`), `endpoint` (OTLP over HTTP; without it the exporter reads the
`OTEL_EXPORTER_OTLP_*` variables) and `headers`.
