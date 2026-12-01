import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import boto3
from aws_lambda_powertools.metrics import MetricUnit
from botocore.exceptions import ClientError
from moto import mock_aws

from queue_health import record_pending_age


@mock_aws
class QueueHealthTests(unittest.TestCase):
    def setUp(self):
        self.table = boto3.resource("dynamodb", region_name="us-west-2").create_table(
            TableName="news",
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[{"AttributeName": "guid", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": name, "AttributeType": "S"}
                for name in ("guid", "pending", "created_at")
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "PendingByCreation",
                    "KeySchema": [
                        {"AttributeName": "pending", "KeyType": "HASH"},
                        {"AttributeName": "created_at", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            ],
        )
        self.metrics = Mock()
        self.logger = Mock()
        self.now = datetime.now(timezone.utc)

    def write(self, key, minutes_old, **attributes):
        self.table.put_item(
            Item={
                "guid": key,
                "created_at": (self.now - timedelta(minutes=minutes_old)).isoformat(),
                **attributes,
            }
        )

    def assert_age(self, expected):
        with patch("queue_health.datetime", wraps=datetime) as clock:
            clock.now.return_value = self.now
            record_pending_age(self.table, self.metrics, self.logger)
        self.metrics.add_metric.assert_called_with(
            name="OldestPendingAge", unit=MetricUnit.Seconds, value=expected
        )

    def test_retry_and_lease_keep_original_age_until_terminal(self):
        self.write("historical", 200, status="legacy")
        self.assert_age(0)
        future = int(self.now.timestamp()) + 3600
        self.write("leased", 60, pending="yes", due=future, claim_token="owner")
        self.write("backoff", 40, pending="yes", due=future)
        self.write("ready", 5, pending="yes", due=0)
        self.assert_age(3600)
        self.write("leased", 60, post_uri="at://done")
        self.assert_age(2400)
        self.write("backoff", 40, status="skipped")
        self.assert_age(300)
        self.write("ready", 5, post_uri="at://done2")
        self.assert_age(0)

    def test_unknown_queue_does_not_emit_a_healthy_zero(self):
        error = ClientError(
            {"Error": {"Code": "ValidationException", "Message": "Backfilling"}},
            "Query",
        )
        with patch.object(self.table, "query", side_effect=error):
            record_pending_age(self.table, self.metrics, self.logger)
        self.logger.exception.assert_called_once()
        self.metrics.add_metric.assert_not_called()
