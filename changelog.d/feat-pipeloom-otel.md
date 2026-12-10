### Added

- `pipeloom-otel`: an OpenTelemetry trace sink (`kind: otel`, extra `pipeloom[otel]`). A run is the root span and each unit attempt a child span, with ids derived from the run id ([ADR-0061](docs/adr/0061-opentelemetry-sink.md)).
