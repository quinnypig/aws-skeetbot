"""Observe delivery age without changing a queue row or blocking publication."""

from datetime import datetime, timezone

from aws_lambda_powertools.metrics import MetricUnit
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError


def record_pending_age(table, metrics, logger):
    try:
        page = table.query(
            IndexName="PendingByCreation",
            KeyConditionExpression=Key("pending").eq("yes"),
            ProjectionExpression="created_at",
            ScanIndexForward=True,
            Limit=1,
        )
    except (BotoCoreError, ClientError):
        # Missing samples alarm separately from a known empty queue, including
        # while DynamoDB is building the index during the first rollout.
        logger.exception("Could not measure the oldest pending delivery")
        return

    age = 0
    if page["Items"]:
        created = datetime.fromisoformat(page["Items"][0]["created_at"])
        age = max(0, int((datetime.now(timezone.utc) - created).total_seconds()))
    metrics.add_metric(name="OldestPendingAge", unit=MetricUnit.Seconds, value=age)
