"""Scheduled AWS What's New ingestion and Bluesky delivery."""

import os
import time
from functools import cache

import anthropic
import boto3
from atproto import Client, exceptions
from atproto_client.request import Request
from aws_lambda_powertools import Logger, Metrics
from aws_lambda_powertools.metrics import MetricUnit
from aws_lambda_powertools.utilities import parameters
from strip_tags import strip_tags

from delivery import deliver, due_items, fit
from editorial import compose
from feed_source import DEFAULT_URL, FeedError, FeedPoller
from queue_health import record_pending_age
from telemetry import delivery_span

logger = Logger(service="skeetbot")
metrics = Metrics(namespace="SkeetBotMetrics", service="skeetbot")
poller = FeedPoller()
CIRCUIT_BREAKER_TABLE = os.getenv("CircuitBreakerTableName")


@cache
def table(name):
    return boto3.resource("dynamodb").Table(name)


@cache
def ssm():
    return parameters.SSMProvider()


def secret(variable, default):
    return ssm().get(os.getenv(variable, default), decrypt=True)


class LoginError(Exception):
    """Stop the batch when the bot cannot establish a Bluesky session."""


@cache
def bluesky():
    try:
        client = Client(request=Request(timeout=8))
        client.login(
            secret("SKEETBOT_USERNAME_PARAM", "/skeetbot/SKEETBOT_USERNAME"),
            secret("SKEETBOT_PASSWORD_PARAM", "/skeetbot/SKEETBOT_PASSWORD"),
        )
        return client
    except exceptions.RateLimitExceededError:
        raise
    except Exception as error:  # noqa: BLE001 - never log a login response or a secret
        raise LoginError(type(error).__name__) from None


@cache
def model():
    # Retry from the durable queue, preserving the Lambda's time budget.
    return anthropic.Anthropic(
        api_key=secret("ANTHROPIC_API_KEY_PARAM", "/skeetbot/ANTHROPIC_API_KEY"),
        timeout=60,
        max_retries=0,
    )


def check_circuit_breaker():
    if not CIRCUIT_BREAKER_TABLE:
        return False
    try:
        breaker = table(CIRCUIT_BREAKER_TABLE)
        key = {"id": "circuit_status"}
        status = breaker.get_item(Key=key).get("Item", {})
        if status.get("is_open"):
            if time.time() - float(status["open_time"]) < 300:
                return True
            breaker.delete_item(Key=key)
    except Exception:
        logger.exception("Could not check circuit breaker")
    return False


def update_circuit_breaker(high_usage):
    if not CIRCUIT_BREAKER_TABLE:
        return
    try:
        breaker = table(CIRCUIT_BREAKER_TABLE)
        key = {"id": "failure_count"}
        if high_usage:
            response = breaker.update_item(
                Key=key,
                UpdateExpression="ADD failure_count :inc",
                ExpressionAttributeValues={":inc": 1},
                ReturnValues="ALL_NEW",
            )
            count = response["Attributes"]["failure_count"]
            if count < 5:
                return
            breaker.put_item(
                Item={
                    "id": "circuit_status",
                    "is_open": True,
                    "open_time": int(time.time()),
                    "reason": f"Opened after {count} consecutive failures",
                }
            )
            logger.error("Circuit breaker opened")
        breaker.delete_item(Key=key)
    except Exception:
        logger.exception("Could not update circuit breaker")


def count(name, value=1):
    metrics.add_metric(name=name, unit=MetricUnit.Count, value=value)


def drain(posts, context):
    requests = published = 0

    def generate(title, text, limit):
        nonlocal requests
        if os.getenv("CLOUDSPLAIN_IT", "true").lower() == "false":
            return fit(strip_tags(text), limit, 2998 - len(title.encode()))
        ai = model()
        requests += 1
        return compose(ai, title, text, limit)

    for key in due_items(posts):
        # Leave room for generation, login, publication and the final queue write.
        if context.get_remaining_time_in_millis() < 90000:
            break
        try:
            with delivery_span(key) as span:
                sent = deliver(posts, bluesky, key, generate)
                span.set_attribute("delivery.published", sent)
                published += int(sent)
        except exceptions.RateLimitExceededError:
            logger.warning("Bluesky rate limited delivery, pending posts will retry")
            break
        except Exception as error:  # noqa: BLE001 - isolate failures per queue row
            count("FailedPosts")
            logger.error(
                "Delivery failed", announcement_key=key, error_type=type(error).__name__
            )
            if isinstance(
                error,
                (
                    LoginError,
                    exceptions.UnauthorizedError,
                    exceptions.TokenRefreshError,
                ),
            ):
                bluesky.cache_clear()
                break
            if isinstance(error, anthropic.AuthenticationError):
                model.cache_clear()
                break

    count("AnthropicRequests", requests)
    count("ItemsProcessed", published)
    if requests > 10:
        count("HighAPIUsage")
        logger.warning("High API usage", requests=requests)
    update_circuit_breaker(requests > 10)


@metrics.log_metrics()
@logger.inject_lambda_context
def lambda_handler(event, context):
    posts = table(os.environ["PostsTableName"])
    record_pending_age(posts, metrics, logger)
    if check_circuit_breaker():
        count("CircuitBreakerOpen")
        return {"statusCode": 200, "body": "Circuit breaker is open"}

    try:
        poller.poll(
            posts,
            os.getenv("RSS_FEED_URL", DEFAULT_URL),
            int(os.environ["PostRecencyThreshold"]),
            logger,
        )
    except FeedError:
        # Keep the Lambda error alarm meaningful even when saved work succeeds.
        drain(posts, context)
        raise
    drain(posts, context)
