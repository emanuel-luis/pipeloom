# pipeloom-otel

An [OpenTelemetry](https://opentelemetry.io) trace sink for
[pipeloom](https://github.com/emanuel-luis/pipeloom). Each run is one trace: the run is the root span
and each unit attempt is a child span.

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

- The trace id is a hash of the pipeloom run id, so every process of one run (unit tasks,
  `pipeloom finalize`) reports into the same trace.
- Attributes: `pipeloom.*` plus the OpenTelemetry CI/CD semantic conventions (`cicd.pipeline.*`).
- Options: `service_name` (default `pipeloom`), `endpoint` (without it the exporter reads the
  `OTEL_EXPORTER_OTLP_*` variables) and `headers`.

Documentation: https://emanuel-luis.github.io/pipeloom/latest/

License: Apache-2.0.
