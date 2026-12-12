import io
import json
import os
import time
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch

import boto3
from atproto import exceptions
from atproto_client.request import Response
from botocore.exceptions import ClientError
from moto import mock_aws

import skeetbot as bot
from delivery import announcement_key, deliver, due_items, enqueue, fit
from feed_source import FeedPoller


@mock_aws
class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.table = boto3.resource("dynamodb", region_name="us-west-2").create_table(
            TableName="posts",
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[{"AttributeName": "guid", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": k, "AttributeType": t}
                for k, t in (
                    ("guid", "S"),
                    ("pending", "S"),
                    ("due", "N"),
                    ("created_at", "S"),
                )
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "PendingDelivery",
                    "KeySchema": [
                        {"AttributeName": "pending", "KeyType": "HASH"},
                        {"AttributeName": "due", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                },
                {
                    "IndexName": "PendingByCreation",
                    "KeySchema": [
                        {"AttributeName": "pending", "KeyType": "HASH"},
                        {"AttributeName": "created_at", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                },
            ],
        )
        self.entry = SimpleNamespace(
            title="Résumé",
            link="https://aws.amazon.com/news/test/",
            guid="feed-guid",
            description="An announcement",
        )
        self.key = announcement_key(self.entry.link)
        self.client = Mock()
        self.get_client = Mock(return_value=self.client)
        self.client.me.did = "did:plc:test"
        self.posts = self.client.app.bsky.feed.post
        self.generate = Mock(return_value="Short summary.")

    def expire_lease(self):
        self.table.update_item(
            Key={"guid": self.key},
            UpdateExpression="SET #due = :now",
            ExpressionAttributeNames={"#due": "due"},
            ExpressionAttributeValues={":now": 0},
        )

    def test_recovers_after_publish_without_feed_entry(self):
        enqueue(self.table, self.entry)
        self.entry.guid = "second-feed-guid"
        self.entry.link = self.entry.link.rstrip("/")
        enqueue(self.table, self.entry)
        self.assertEqual(due_items(self.table), [self.key])
        self.posts.create.side_effect = [
            TimeoutError("lost response"),
            exceptions.BadRequestError(),
        ]
        with self.assertRaises(TimeoutError):
            deliver(self.table, self.get_client, self.key, self.generate)
        repo, record = self.posts.create.call_args.args
        rkey = self.posts.create.call_args.kwargs["rkey"]
        self.assertRegex(
            rkey, r"^[234567abcdefghij][234567abcdefghijklmnopqrstuvwxyz]{12}$"
        )
        uri = f"at://{repo}/app.bsky.feed.post/{rkey}"
        self.posts.get.return_value = SimpleNamespace(uri=uri, value=record)
        self.expire_lease()
        self.assertTrue(
            deliver(
                self.table, self.get_client, due_items(self.table)[0], self.generate
            )
        )
        self.assertEqual(due_items(self.table), [])
        self.assertFalse(deliver(self.table, self.get_client, self.key, self.generate))
        self.assertEqual(
            self.posts.create.call_args_list[0], self.posts.create.call_args_list[1]
        )
        self.posts.get.assert_called_once_with(repo, rkey)
        self.assertEqual(
            self.table.get_item(Key={"guid": self.key})["Item"]["post_uri"], uri
        )
        self.generate.assert_called_once()

    def test_pending_work_during_index_backfill(self):
        enqueue(self.table, self.entry)
        error = ClientError(
            {
                "Error": {
                    "Code": "ValidationException",
                    "Message": "Cannot read from backfilling global secondary index: PendingDelivery",
                }
            },
            "Query",
        )
        with patch.object(self.table, "query", side_effect=error):
            self.assertEqual(due_items(self.table), [self.key])
            self.posts.create.return_value.uri = "at://finished"
            self.assertTrue(
                deliver(self.table, self.get_client, self.key, self.generate)
            )
            self.assertEqual(due_items(self.table), [])
        with (
            patch.object(
                self.table,
                "query",
                side_effect=ClientError(
                    {
                        "Error": {
                            "Code": "AccessDeniedException",
                            "Message": "Access denied",
                        }
                    },
                    "Query",
                ),
            ),
            self.assertRaises(ClientError),
        ):
            due_items(self.table)

    def test_existing_post_recovers_when_duplicate_create_returns_500(self):
        enqueue(self.table, self.entry)
        self.posts.create.side_effect = TimeoutError("lost response")
        with self.assertRaises(TimeoutError):
            deliver(self.table, self.get_client, self.key, self.generate)
        repo, record = self.posts.create.call_args.args
        rkey = self.posts.create.call_args.kwargs["rkey"]
        uri = f"at://{repo}/app.bsky.feed.post/{rkey}"
        self.posts.get.return_value = SimpleNamespace(uri=uri, value=record)
        self.posts.create.side_effect = exceptions.RequestException(
            Response(False, 500, None, {})
        )
        self.expire_lease()
        self.assertTrue(deliver(self.table, self.get_client, self.key, self.generate))
        self.assertEqual(due_items(self.table), [])
        self.assertEqual(
            self.table.get_item(Key={"guid": self.key})["Item"]["post_uri"], uri
        )
        self.posts.get.assert_called_once_with(repo, rkey)
        self.generate.assert_called_once()
        self.assertEqual(
            self.posts.create.call_args_list[0], self.posts.create.call_args_list[1]
        )

    def test_server_error_without_matching_post_stays_pending(self):
        for case, lookup_error in enumerate((True, False)):
            with self.subTest(lookup_error=lookup_error):
                self.entry.link = f"https://aws.amazon.com/news/server-error-{case}/"
                key = announcement_key(self.entry.link)
                enqueue(self.table, self.entry)

                def server_error(repo, record, lookup_error=lookup_error, **kwargs):
                    if lookup_error:
                        self.posts.get.side_effect = exceptions.BadRequestError()
                    else:
                        self.posts.get.side_effect = None
                        self.posts.get.return_value = SimpleNamespace(
                            uri="at://conflict",
                            value=record.model_copy(update={"text": "Different post"}),
                        )
                    raise exceptions.RequestException(Response(False, 500, None, {}))

                self.posts.create.side_effect = server_error
                with self.assertRaises(
                    exceptions.BadRequestError if lookup_error else ValueError
                ):
                    deliver(self.table, self.get_client, key, self.generate)
                row = self.table.get_item(Key={"guid": key})["Item"]
                self.assertEqual(row["pending"], "yes")
                self.assertEqual(row["draft"], "Short summary.")
                self.assertNotIn("post_uri", row)

    def test_authentication_and_rate_limit_failures_do_not_read_records(self):
        for code, exception_type in (
            (401, exceptions.UnauthorizedError),
            (429, exceptions.RateLimitExceededError),
        ):
            with self.subTest(code=code):
                self.entry.link = f"https://aws.amazon.com/news/status-{code}/"
                key = announcement_key(self.entry.link)
                enqueue(self.table, self.entry)
                self.posts.create.side_effect = exception_type(
                    Response(False, code, None, {})
                )
                with self.assertRaises(exception_type):
                    deliver(self.table, self.get_client, key, self.generate)
                self.posts.get.assert_not_called()

    def test_login_failure_preserves_draft_for_retry(self):
        enqueue(self.table, self.entry)
        self.get_client.side_effect = bot.LoginError("offline")
        with self.assertRaises(bot.LoginError):
            deliver(self.table, self.get_client, self.key, self.generate)
        row = self.table.get_item(Key={"guid": self.key})["Item"]
        self.assertEqual(row["draft"], "Short summary.")
        self.assertNotIn("claim_token", row)
        self.expire_lease()
        self.get_client.side_effect = None
        self.posts.create.return_value.uri = "at://retried"
        self.assertTrue(deliver(self.table, self.get_client, self.key, self.generate))
        self.generate.assert_called_once()
        self.posts.create.assert_called_once()

    def test_generation_failure_and_lease_takeover(self):
        enqueue(self.table, self.entry)
        with self.assertRaises(ValueError):
            deliver(
                self.table,
                self.get_client,
                self.key,
                Mock(side_effect=ValueError("model unavailable")),
            )
        self.expire_lease()

        def overlapping_generation(*_):
            self.expire_lease()
            self.posts.create.return_value.uri = "at://winner"
            self.assertTrue(
                deliver(self.table, self.get_client, self.key, self.generate)
            )
            return "Late draft"

        self.assertFalse(
            deliver(self.table, self.get_client, self.key, overlapping_generation)
        )
        self.posts.create.assert_called_once()
        self.assertEqual(
            self.posts.create.call_args.args[1].text, "Résumé\n\nShort summary."
        )

    def test_rate_limit_reset_keeps_delivery_pending_until_server_allows_retry(self):
        now = 2_000_000_000
        reset = now + 3600
        failure = exceptions.RateLimitExceededError(
            Response(False, 429, None, {"ratelimit-reset": str(reset)})
        )
        self.assertIsNone(failure.retry_after)
        self.assertEqual(failure.reset_at.timestamp(), reset)
        enqueue(self.table, self.entry)
        self.posts.create.side_effect = failure
        with (
            patch("delivery.time.time", return_value=now),
            self.assertRaises(exceptions.RateLimitExceededError),
        ):
            deliver(self.table, self.get_client, self.key, self.generate)
        row = self.table.get_item(Key={"guid": self.key})["Item"]
        self.assertGreater(row["due"], reset)
        self.assertEqual(row["pending"], "yes")
        self.assertNotIn("claim_token", row)
        with patch("delivery.time.time", return_value=reset - 1):
            self.assertEqual(due_items(self.table), [])
        self.posts.create.side_effect = None
        self.posts.create.return_value.uri = "at://recovered"
        with patch("delivery.time.time", return_value=int(row["due"])):
            self.assertEqual(due_items(self.table), [self.key])
            self.assertTrue(
                deliver(self.table, self.get_client, self.key, self.generate)
            )
        self.generate.assert_called_once()
        self.assertEqual(
            self.posts.create.call_args_list[0], self.posts.create.call_args_list[1]
        )

    def test_rate_limit_headers_preserve_backoff_and_explicit_retry_after(self):
        now = 2_000_000_000.75
        cases = (
            ({"retry-after": "3600.5"}, 1, 2_000_003_602),
            ({"retry-after": "30", "ratelimit-reset": "2000003600"}, 1, 2_000_000_240),
            (
                {"retry-after": "invalid", "ratelimit-reset": "2000003600"},
                1,
                2_000_003_601,
            ),
            ({"ratelimit-reset": "1999999999"}, 1, 2_000_000_240),
            ({"ratelimit-reset": "invalid"}, 1, 2_000_000_240),
            ({}, 1, 2_000_000_240),
            ({"ratelimit-reset": "2000003600"}, 7, 2_000_015_360),
        )
        for headers, attempt, expected in cases:
            with self.subTest(headers=headers, attempt=attempt):
                enqueue(self.table, self.entry)
                self.table.update_item(
                    Key={"guid": self.key},
                    UpdateExpression="SET attempts = :attempts",
                    ExpressionAttributeValues={":attempts": attempt - 1},
                )
                failure = exceptions.RateLimitExceededError(
                    Response(False, 429, None, headers)
                )
                self.posts.create.side_effect = failure
                with (
                    patch("delivery.time.time", return_value=now),
                    self.assertRaises(exceptions.RateLimitExceededError),
                ):
                    deliver(self.table, self.get_client, self.key, self.generate)
                row = self.table.get_item(Key={"guid": self.key})["Item"]
                self.assertEqual(row["due"], expected)
                self.table.delete_item(Key={"guid": self.key})

    def test_backfill_is_idempotent_and_preserves_pending_work(self):
        from scripts.backfill_delivery import backfill

        self.table.put_item(Item={"guid": "old-guid", "link": self.entry.link})
        self.table.put_item(Item={"guid": "failed", "link": "FAILED_POST"})
        # Exercise the low-level client used by the production migration.
        client = boto3.client("dynamodb", region_name="us-west-2")
        self.assertEqual(backfill(client, "posts", False), (1, 0))
        self.assertEqual(backfill(client, "posts", True), (1, 1))
        self.assertEqual(backfill(client, "posts", True), (1, 0))
        self.entry.guid = "reissued-guid"
        enqueue(self.table, self.entry)
        self.assertEqual(due_items(self.table), [])
        self.entry.link += "second"
        enqueue(self.table, self.entry)
        self.table.put_item(Item={"guid": "other-old-guid", "link": self.entry.link})
        self.assertEqual(backfill(client, "posts", True), (2, 0))
        self.assertEqual(due_items(self.table), [announcement_key(self.entry.link)])

    def test_existing_records_and_text_limits(self):
        self.table.put_item(Item={"guid": self.entry.guid, "link": self.entry.link})
        enqueue(self.table, self.entry)
        self.assertEqual(due_items(self.table), [])
        self.assertEqual(fit("😀" * 4, 3), "😀😀…")
        self.assertEqual(fit("👨‍👩‍👧‍👧" * 2, 2), "👨‍👩‍👧‍👧" * 2)
        self.assertLessEqual(len(fit("👨‍👩‍👧‍👧" * 300, 300, 200).encode()), 200)

    def test_scheduled_handler(self):
        rss = time.strftime(
            "<rss version='2.0'><channel><item><title>Résumé</title>"
            "<link>https://aws.amazon.com/news/test/</link><guid>feed-guid</guid>"
            "<description>An announcement</description>"
            "<pubDate>%a, %d %b %Y %H:%M:%S GMT</pubDate></item></channel></rss>",
            time.gmtime(),
        ).encode()
        response = SimpleNamespace(
            content=[
                SimpleNamespace(type="thinking"),
                SimpleNamespace(type="text", text="Working draft."),
            ],
            stop_reason="end_turn",
        )
        self.posts.create.return_value.uri = "at://post"
        context = SimpleNamespace(
            function_name="test",
            memory_limit_in_mb=624,
            invoked_function_arn="test",
            aws_request_id="test",
            get_remaining_time_in_millis=lambda: 200000,
        )
        with (
            patch.dict(
                os.environ, {"PostsTableName": "posts", "PostRecencyThreshold": "7000"}
            ),
            patch.object(bot, "table", return_value=self.table),
            patch.object(bot, "bluesky", self.get_client),
            patch.object(bot, "model") as ai,
            patch.object(bot, "poller", FeedPoller()),
            patch(
                "feed_source.download", return_value=("https://example.org/feed", rss)
            ),
        ):
            model = ai.return_value.messages.create
            model.return_value = response
            with redirect_stdout(io.StringIO()) as stdout:
                bot.lambda_handler({}, context)
                bot.lambda_handler({}, context)
        observations = [
            json.loads(line)
            for line in stdout.getvalue().splitlines()
            if '"_aws"' in line
        ]
        self.assertEqual(len(observations), 2)
        for sample in observations:
            emf = sample["_aws"]["CloudWatchMetrics"][0]
            self.assertEqual(emf["Namespace"], "SkeetBotMetrics")
            self.assertEqual(emf["Dimensions"], [["service"]])
            self.assertEqual(sample["service"], "skeetbot")
            self.assertEqual(sample["OldestPendingAge"], [0.0])
        self.assertEqual(observations[0]["AnthropicRequests"], [1.0])
        self.assertEqual(observations[1]["AnthropicRequests"], [0.0])
        self.assertEqual(observations[0]["ItemsProcessed"], [1.0])
        self.assertEqual(observations[1]["ItemsProcessed"], [0.0])
        self.assertEqual(model.call_count, 1)
        self.assertEqual(model.call_args.kwargs["model"], "claude-opus-5-5")
        self.posts.create.assert_called_once()

    def test_malformed_feed_entry_does_not_block_pending_or_valid_entries(self):
        import time
        from email.utils import formatdate

        context = SimpleNamespace(
            function_name="test",
            memory_limit_in_mb=624,
            invoked_function_arn="test",
            aws_request_id="test",
            get_remaining_time_in_millis=lambda: 200000,
        )
        self.enterContext(
            patch.dict(
                os.environ, {"PostsTableName": "posts", "PostRecencyThreshold": "7000"}
            )
        )
        fields = {
            "title": "New launch",
            "link": "https://aws.amazon.com/news/new/",
            "guid": "new-guid",
            "description": "New announcement",
            "pubDate": formatdate(time.time(), usegmt=True),
        }
        for missing in ("title", "description", "pubDate"):
            with self.subTest(missing=missing):
                fields["link"] = f"https://aws.amazon.com/news/new/{missing}/"
                fields["guid"] = f"new-guid-{missing}"
                malformed = "".join(
                    f"<{tag}>{value}</{tag}>"
                    for tag, value in fields.items()
                    if tag != missing
                )
                valid = "".join(
                    f"<{tag}>{value}</{tag}>" for tag, value in fields.items()
                )
                feed = (
                    f"<rss version='2.0'><channel><title>AWS</title>"
                    f"<item>{malformed}</item><item>{valid}</item></channel></rss>"
                )
                enqueue(self.table, self.entry)
                with (
                    patch.object(bot, "table", return_value=self.table),
                    patch.object(bot, "bluesky", self.get_client),
                    patch(
                        "feed_source.download",
                        return_value=("https://example.org/feed", feed.encode()),
                    ),
                    patch.object(bot, "model"),
                    patch.object(bot, "compose", self.generate),
                    patch.object(bot.logger, "warning") as log,
                ):
                    self.posts.create.return_value.uri = "at://post"
                    bot.lambda_handler({}, context)
                log.assert_called_once()
                self.assertEqual(due_items(self.table), [])
                new_key = announcement_key(fields["link"])
                for key in (self.key, new_key):
                    row = self.table.get_item(Key={"guid": key})["Item"]
                    self.assertEqual(row["post_uri"], "at://post")
                    self.table.delete_item(Key={"guid": key})

    def test_unavailable_feed_still_publishes_a_pending_draft(self):
        from feed_source import FeedError

        context = SimpleNamespace(
            function_name="test",
            memory_limit_in_mb=624,
            invoked_function_arn="test",
            aws_request_id="test",
            get_remaining_time_in_millis=lambda: 200000,
        )
        with (
            patch.dict(
                os.environ, {"PostsTableName": "posts", "PostRecencyThreshold": "7000"}
            ),
            patch.object(bot, "table", return_value=self.table),
            patch.object(bot, "model") as model,
            patch.object(bot, "bluesky", self.get_client),
            patch("feed_source.download") as download,
            redirect_stdout(io.StringIO()),
        ):
            download.side_effect = [
                ("https://example.org/feed", b""),
                FeedError("Timeout"),
            ]
            for index in range(2):
                self.entry.link = f"https://example.org/launch/{index}"
                enqueue(self.table, self.entry)
                key = announcement_key(self.entry.link)
                self.table.update_item(
                    Key={"guid": key},
                    UpdateExpression="SET #draft = :draft",
                    ExpressionAttributeNames={"#draft": "draft"},
                    ExpressionAttributeValues={":draft": "Saved summary."},
                )
                self.posts.create.return_value.uri = f"at://example/{index}"
                with self.assertRaises(FeedError):
                    bot.lambda_handler({}, context)
                self.assertEqual(due_items(self.table), [])
                row = self.table.get_item(Key={"guid": key})["Item"]
                self.assertEqual(row["post_uri"], f"at://example/{index}")
            self.assertEqual(self.posts.create.call_count, 2)
            model.assert_not_called()
