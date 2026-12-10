import importlib
import io
import json
import os
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch

import boto3
from botocore.exceptions import ClientError
from atproto import exceptions
from atproto_client.request import Response
from moto import mock_aws

from delivery import announcement_key, deliver, due_items, enqueue, fit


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
            deliver(self.table, self.client, self.key, self.generate)
        repo, record = self.posts.create.call_args.args
        rkey = self.posts.create.call_args.kwargs["rkey"]
        self.assertRegex(
            rkey, r"^[234567abcdefghij][234567abcdefghijklmnopqrstuvwxyz]{12}$"
        )
        uri = f"at://{repo}/app.bsky.feed.post/{rkey}"
        self.posts.get.return_value = SimpleNamespace(uri=uri, value=record)
        self.expire_lease()
        self.assertTrue(
            deliver(self.table, self.client, due_items(self.table)[0], self.generate)
        )
        self.assertEqual(due_items(self.table), [])
        self.assertFalse(deliver(self.table, self.client, self.key, self.generate))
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
            self.assertTrue(deliver(self.table, self.client, self.key, self.generate))
            self.assertEqual(due_items(self.table), [])
        with patch.object(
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
        ):
            with self.assertRaises(ClientError):
                due_items(self.table)

    def test_generation_failure_and_lease_takeover(self):
        enqueue(self.table, self.entry)
        with self.assertRaises(ValueError):
            deliver(
                self.table,
                self.client,
                self.key,
                Mock(side_effect=ValueError("model unavailable")),
            )
        self.expire_lease()

        def overlapping_generation(*_):
            self.expire_lease()
            self.posts.create.return_value.uri = "at://winner"
            self.assertTrue(deliver(self.table, self.client, self.key, self.generate))
            return "Late draft"

        self.assertFalse(
            deliver(self.table, self.client, self.key, overlapping_generation)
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
        with patch("delivery.time.time", return_value=now):
            with self.assertRaises(exceptions.RateLimitExceededError):
                deliver(self.table, self.client, self.key, self.generate)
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
            self.assertTrue(deliver(self.table, self.client, self.key, self.generate))
        self.generate.assert_called_once()
        self.assertEqual(
            self.posts.create.call_args_list[0], self.posts.create.call_args_list[1]
        )

    def test_rate_limit_headers_preserve_backoff_and_explicit_retry_after(self):
        now = 2_000_000_000.75
        cases = (
            ({"retry-after": "3600.5"}, 1, 2_000_003_602),
            ({"retry-after": "30", "ratelimit-reset": "2000003600"}, 1, 2_000_000_240),
            ({"retry-after": "invalid", "ratelimit-reset": "2000003600"}, 1, 2_000_003_601),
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
                with patch("delivery.time.time", return_value=now):
                    with self.assertRaises(exceptions.RateLimitExceededError):
                        deliver(self.table, self.client, self.key, self.generate)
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

    def load_handler(self):
        with (
            patch.dict(
                os.environ,
                {
                    "AWS_DEFAULT_REGION": "us-west-2",
                    "PostsTableName": "posts",
                    "PostRecencyThreshold": "7000",
                    "POWERTOOLS_SERVICE_NAME": "skeetbot",
                },
            ),
            patch("atproto.Client.login"),
            patch(
                "aws_lambda_powertools.utilities.parameters.SSMProvider.get",
                return_value="test",
            ),
        ):
            bot = importlib.import_module("skeetbot")
        context = SimpleNamespace(
            function_name="test",
            memory_limit_in_mb=624,
            invoked_function_arn="test",
            aws_request_id="test",
            get_remaining_time_in_millis=lambda: 200000,
        )
        return bot, context

    def test_scheduled_handler(self):
        bot, context = self.load_handler()
        import time
        import feedparser

        self.entry.published_parsed = time.gmtime()
        response = SimpleNamespace(
            content=[
                SimpleNamespace(type="thinking"),
                SimpleNamespace(type="text", text="Working draft."),
            ],
            stop_reason="end_turn",
        )
        self.posts.create.return_value.uri = "at://post"
        with (
            patch.object(bot, "posts_table", self.table),
            patch.object(bot, "client", self.client),
            patch.object(
                feedparser, "parse", return_value=SimpleNamespace(entries=[self.entry])
            ),
            patch.object(
                bot.ai_client.messages, "create", return_value=response
            ) as model,
        ):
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
        self.assertEqual(model.call_count, 1)
        self.assertEqual(model.call_args.kwargs["model"], "claude-opus-5-5")
        self.posts.create.assert_called_once()

    def test_malformed_feed_entry_does_not_block_pending_or_valid_entries(self):
        import time
        from email.utils import formatdate

        import feedparser

        bot, context = self.load_handler()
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
                feed = feedparser.parse(
                    f"<rss version='2.0'><channel><title>AWS</title>"
                    f"<item>{malformed}</item><item>{valid}</item></channel></rss>"
                )
                enqueue(self.table, self.entry)
                with (
                    patch.object(bot, "posts_table", self.table),
                    patch.object(bot, "client", self.client),
                    patch.object(feedparser, "parse", return_value=feed),
                    patch.object(bot, "cloudsplain", self.generate),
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
