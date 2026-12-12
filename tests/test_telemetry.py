import os
import unittest
from unittest.mock import Mock, patch

from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

import skeetbot
from telemetry import make_tracer


class TelemetryTests(unittest.TestCase):
    def setUp(self):
        self.exporter = InMemorySpanExporter()
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "SERVICE_VERSION": "test-release",
                    "TELEMETRY_SCOPE": "test",
                    "DEPLOYMENT_ENVIRONMENT": "preview",
                    "CODEX_SESSION_ID": "session",
                    "AI_AGENT": "codex",
                    "T3CODE_THREAD_ID": "thread",
                    "TRACEPARENT": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
                },
            )
        )
        self.enterContext(
            patch("telemetry.tracer", return_value=make_tracer(self.exporter))
        )
        self.due = self.enterContext(
            patch.object(skeetbot, "due_items", return_value=["url#123"])
        )
        self.send = self.enterContext(
            patch.object(skeetbot, "deliver", return_value=True)
        )
        self.enterContext(patch.object(skeetbot, "count"))
        self.enterContext(patch.object(skeetbot, "logger"))
        self.enterContext(patch.object(skeetbot, "CIRCUIT_BREAKER_TABLE", None))

    def drain(self):
        context = Mock()
        context.get_remaining_time_in_millis.return_value = 200000
        skeetbot.drain(None, context)
        return self.exporter.get_finished_spans()

    def test_no_idle_span(self):
        self.due.return_value = []
        self.assertEqual(len(self.drain()), 0)

    def test_success_has_release_and_origin(self):
        (span,) = self.drain()
        self.assertEqual(span.name, "skeetbot.deliver")
        self.assertEqual(span.parent.span_id, 0x0123456789ABCDEF)
        self.assertTrue(span.attributes["delivery.published"])
        for name, expected in {
            "service.name": "aws-skeetbot",
            "service.version": "test-release",
            "deployment.environment": "preview",
            "telemetry.scope": "test",
            "agent.session.id": "session",
            "agent.harness": "codex",
            "t3.thread.id": "thread",
        }.items():
            self.assertEqual(span.resource.attributes[name], expected)

    def test_failure_excludes_private_content(self):
        self.send.side_effect = ValueError("sensitive model output")
        (span,) = self.drain()
        self.assertEqual(span.status.status_code, StatusCode.ERROR)
        self.assertEqual(span.attributes["error.type"], "ValueError")
        self.assertNotIn("sensitive", span.to_json())
