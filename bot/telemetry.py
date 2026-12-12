"""One safe span per delivery attempt, no idle poll or prompt capture."""

import logging
import os
from contextlib import contextmanager
from functools import cache

from opentelemetry import trace
from opentelemetry.propagate import extract
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor


def make_tracer(exporter):
    attributes = {
        "service.name": "aws-skeetbot",
        "service.version": os.getenv("SERVICE_VERSION", "dev"),
        "deployment.environment": os.getenv("DEPLOYMENT_ENVIRONMENT", "dev"),
        "telemetry.scope": os.getenv("TELEMETRY_SCOPE", "dev"),
    }
    for key, variable in (
        ("agent.session.id", "CLAUDE_CODE_SESSION_ID"),
        ("agent.session.id", "CODEX_SESSION_ID"),
        ("agent.harness", "AI_AGENT"),
        ("t3.thread.id", "T3CODE_THREAD_ID"),
    ):
        if value := os.getenv(variable):
            attributes[key] = value
    provider = TracerProvider(resource=Resource.create(attributes))
    # Lambda can freeze the process immediately after the handler returns.
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer("aws-skeetbot")


@cache
def tracer():
    if not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return trace.NoOpTracer()
    try:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )

        return make_tracer(OTLPSpanExporter(timeout=2))
    except ImportError, ValueError, TypeError:
        logging.getLogger(__name__).warning("Could not configure OTLP export")
        return trace.NoOpTracer()


@contextmanager
def delivery_span(key):
    parent = os.getenv("TRACEPARENT")
    with tracer().start_as_current_span(
        "skeetbot.deliver",
        context=extract({"traceparent": parent}) if parent else None,
        attributes={"announcement.key": key},
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        try:
            yield span
        except Exception as error:
            span.set_attribute("error.type", type(error).__name__)
            span.set_status(trace.StatusCode.ERROR)
            raise
