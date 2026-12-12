import io
import os
import time
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import ANY, patch

import feedparser
from botocore.exceptions import ClientError

import skeetbot as bot
from delivery import enqueue
from feed_source import FeedError, FeedPoller


class HandlerTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(
            patch.dict(
                os.environ, {"PostsTableName": "posts", "PostRecencyThreshold": "7000"}
            )
        )
        self.enterContext(patch.object(bot, "poller", FeedPoller()))
        self.download = self.enterContext(
            patch(
                "feed_source.download",
                return_value=("https://example.org/feed", b"<rss/>"),
            )
        )
        self.context = SimpleNamespace(
            function_name="test",
            memory_limit_in_mb=624,
            invoked_function_arn="test",
            aws_request_id="test",
            get_remaining_time_in_millis=lambda: 200000,
        )
        self.table = self.enterContext(patch.object(bot, "table")).return_value
        self.logger = self.enterContext(patch.object(bot, "logger"))
        self.enterContext(patch.object(bot, "record_pending_age"))
        self.enterContext(patch.object(bot, "CIRCUIT_BREAKER_TABLE", None))
        self.enqueue = self.enterContext(patch("feed_source.enqueue"))
        self.enterContext(
            patch.object(bot, "due_items", return_value=["saved-delivery"])
        )
        self.deliver = self.enterContext(
            patch.object(bot, "deliver", return_value=True)
        )
        self.enterContext(redirect_stdout(io.StringIO()))

    def valid_entry(self):
        return SimpleNamespace(
            published_parsed=time.gmtime(),
            title="Launch",
            link="https://example.org/launch",
            guid="launch",
            description="An announcement",
        )

    def run_feed(self, entries):
        bot.poller = FeedPoller()
        with patch.object(
            feedparser,
            "parse",
            return_value=SimpleNamespace(entries=entries, version="rss20", bozo=False),
        ):
            bot.lambda_handler({}, self.context)

    def test_malformed_entries_do_not_block_valid_entries_or_saved_deliveries(self):
        # RSS permits items without pubDate; feedparser then omits published_parsed.
        undated = feedparser.parse(
            "<rss version='2.0'><channel><title>AWS</title><item>"
            "<title>Undated</title><link>https://aws.amazon.com/undated/</link>"
            "<guid>undated</guid><description>Announcement</description>"
            "</item></channel></rss>"
        ).entries[0]
        valid = self.valid_entry()
        for malformed in (undated, SimpleNamespace(published_parsed=None)):
            with self.subTest(entry=malformed):
                self.enqueue.reset_mock()
                self.deliver.reset_mock()
                self.run_feed([malformed, valid])
                self.enqueue.assert_called_once_with(self.table, valid)
                self.deliver.assert_called_once_with(
                    self.table, bot.bluesky, "saved-delivery", ANY
                )

    def test_malformed_entry_fields_do_not_block_saved_deliveries(self):
        fields = {
            "link": "https://aws.amazon.com/announcement/",
            "guid": "announcement",
            "title": "Announcement",
            "description": "An announcement",
        }
        self.table.get_item.return_value = {}
        self.enqueue.side_effect = enqueue
        for missing in fields:
            with self.subTest(missing=missing):
                self.deliver.reset_mock()
                entry = SimpleNamespace(
                    published_parsed=time.gmtime(),
                    **{
                        name: value for name, value in fields.items() if name != missing
                    },
                )
                self.run_feed([entry])
                self.deliver.assert_called_once()
        self.table.put_item.assert_not_called()

    def test_dynamodb_failures_still_fail_the_invocation(self):
        self.enqueue.side_effect = ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
            "PutItem",
        )
        with self.assertRaises(ClientError):
            self.run_feed([self.valid_entry()])
        self.deliver.assert_not_called()

    def test_feed_failure_drains_queue_then_fails_invocation(self):
        for failure in (FeedError("Timeout"), None):
            with self.subTest(failure=failure):
                self.download.side_effect = failure
                self.download.return_value = (
                    "https://example.org/feed",
                    b"<html>Maintenance</html>",
                )
                self.deliver.reset_mock()
                with self.assertRaises(FeedError):
                    bot.lambda_handler({}, self.context)
                self.deliver.assert_called_once()
                self.enqueue.assert_not_called()

    def test_identical_feed_does_not_hide_failed_writes_or_due_retries(self):
        self.enqueue.side_effect = [
            ClientError(
                {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
                "PutItem",
            ),
            None,
            None,
        ]
        feed = SimpleNamespace(
            entries=[self.valid_entry()],
            version="rss20",
            bozo=False,
        )
        with patch("feed_source.feedparser.parse", return_value=feed):
            with self.assertRaises(ClientError):
                bot.lambda_handler({}, self.context)
            bot.lambda_handler({}, self.context)
            bot.lambda_handler({}, self.context)
            self.assertEqual(self.enqueue.call_count, 2)
            self.assertEqual(self.deliver.call_count, 2)
            bot.poller.refresh_at = 0
            bot.lambda_handler({}, self.context)
            self.assertEqual(self.enqueue.call_count, 3)

    def test_idle_and_low_time_invocations_avoid_credentials(self):
        with (
            patch.object(bot, "ssm") as ssm,
            patch.object(bot, "due_items", return_value=[]) as due,
        ):
            self.run_feed([])
            due.return_value = ["saved-delivery"]
            self.context.get_remaining_time_in_millis = lambda: 5000
            self.run_feed([])
            self.deliver.assert_not_called()
            ssm.assert_not_called()

    def test_login_failure_does_not_poison_warm_invocations(self):
        bot.bluesky.cache_clear()
        self.addCleanup(bot.bluesky.cache_clear)
        with (
            patch.object(bot, "Client") as client,
            patch.object(bot, "secret", return_value="test"),
        ):
            client.return_value.login.side_effect = [TimeoutError(), None]
            with self.assertRaises(bot.LoginError):
                bot.bluesky()
            self.assertIs(bot.bluesky(), bot.bluesky())
            self.assertEqual(client.return_value.login.call_count, 2)

    def test_auth_failure_stops_batch_and_discards_stale_session(self):
        self.deliver.side_effect = bot.exceptions.UnauthorizedError()
        with (
            patch.object(bot, "bluesky") as login,
            patch.object(bot, "due_items", return_value=["first", "second"]),
        ):
            self.run_feed([])
            self.deliver.assert_called_once()
            login.cache_clear.assert_called_once()

    def test_saved_draft_does_not_require_model_access(self):
        def send(posts, get_client, key, generate):
            get_client()
            return True

        self.deliver.side_effect = send
        with patch.object(bot, "model") as ai, patch.object(bot, "bluesky") as login:
            self.run_feed([])
            ai.assert_not_called()
            login.assert_called_once()

    def test_custom_parameter_paths_and_client_budget(self):
        import boto3
        from moto import mock_aws

        for factory in (bot.ssm, bot.model, bot.bluesky):
            factory.cache_clear()
            self.addCleanup(factory.cache_clear)
        with (
            mock_aws(),
            patch.dict(
                os.environ,
                {
                    "AWS_DEFAULT_REGION": "us-west-2",
                    "SKEETBOT_USERNAME_PARAM": "/custom/name",
                    "SKEETBOT_PASSWORD_PARAM": "/custom/password",
                    "ANTHROPIC_API_KEY_PARAM": "/custom/model",
                },
            ),
            patch.object(bot, "Client") as client,
            patch("anthropic.Anthropic") as model,
        ):
            ssm = boto3.client("ssm")
            values = {name: f"test-{name}" for name in ("name", "password", "model")}
            for name, value in values.items():
                ssm.put_parameter(
                    Name=f"/custom/{name}", Type="SecureString", Value=value
                )
            bot.bluesky()
            client.return_value.login.assert_called_once_with(
                values["name"], values["password"]
            )
            model.assert_not_called()
            bot.model()
            model.assert_called_once_with(
                api_key=values["model"], timeout=60, max_retries=0
            )
