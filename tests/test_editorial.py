import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from editorial import compose


class EditorialTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.reply = self.client.messages.create.return_value
        self.reply.stop_reason = "end_turn"

    def response(self, body):
        self.reply.content = [SimpleNamespace(type="text", text=body)]
        return compose(
            self.client,
            "Blue and green widgets",
            "<p>Only blue widgets can use the preview.</p>",
            40,
        )

    def test_conditions_survive_publication_budget(self):
        body = "Blue widgets can opt into the preview."
        self.assertEqual(self.response(body), body)
        request = self.client.messages.create.call_args.kwargs
        self.assertIn("Only blue widgets", request["messages"][0]["content"])
        self.assertIn("Blue and green widgets", request["messages"][0]["content"])
        with self.assertRaises(ValueError):
            self.response(
                "Widgets get a productivity boost, but only blue widgets qualify."
            )
        with self.assertRaises(ValueError):
            self.response("")

    def test_incomplete_or_refused_outputs_retry(self):
        for reason in ("max_tokens", "refusal", "tool_use"):
            with self.subTest(reason=reason):
                self.reply.stop_reason = reason
                with self.assertRaises(ValueError):
                    self.response("Partial")
