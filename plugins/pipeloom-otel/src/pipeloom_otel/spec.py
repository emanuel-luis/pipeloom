"""The plugin spec. It imports no OpenTelemetry code: the SDK loads when the sink is built."""

from __future__ import annotations

from typing import Any

from pipeloom.events.bus import EventSink
from pipeloom.plugins import API_VERSION, OptionsModel, PluginSpec


class OtelOptions(OptionsModel):
    service_name: str = "pipeloom"
    """The `service.name` resource attribute of every span."""
    endpoint: str | None = None
    """OTLP/HTTP traces endpoint. Without it the exporter reads the OTEL_EXPORTER_OTLP_* variables."""
    headers: dict[str, str] | None = None
    """OTLP request headers. May hold secret references; a sink built without secret resolution
    sends nothing."""


def _build(opts: Any) -> EventSink:
    from pipeloom_otel.sink import OtelSink

    return OtelSink(service_name=opts.service_name, endpoint=opts.endpoint, headers=opts.headers)


SPEC: PluginSpec[EventSink] = PluginSpec(
    "otel",
    "otel",
    "sinks",
    API_VERSION,
    _build,
    OtelOptions,
    description="Sends each run as an OpenTelemetry trace: the run is the root span, each unit attempt a child.",
)
