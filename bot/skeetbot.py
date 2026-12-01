from atproto import Client, exceptions
from delivery import deliver, due_items, enqueue, fit
from editorial import compose
from queue_health import record_pending_age
from rss_feed import read_entries
import httpx
import os
import boto3
from aws_lambda_powertools.utilities import parameters
import time
from aws_lambda_powertools import Logger, Metrics
from strip_tags import strip_tags
from aws_lambda_powertools.metrics import MetricUnit


# Function to fetch environment variables with default values
def get_env_var(name, default):
    return os.environ.get(name, default)


# disable this if you don't want to enable degenerative AI summarization
cloudsplain_it = True


# This should be all the stuff you need to change if you want to customize this any
USERNAME_PARAM = os.environ.get(
    "SKEETBOT_USERNAME_PARAM", "/skeetbot/SKEETBOT_USERNAME"
)
PASSWORD_PARAM = os.environ.get(
    "SKEETBOT_PASSWORD_PARAM", "/skeetbot/SKEETBOT_PASSWORD"
)
ANTHROPIC_API_KEY_PARAM = os.environ.get(
    "ANTHROPIC_API_KEY_PARAM", "/skeetbot/ANTHROPIC_API_KEY"
)

RSS_FEED_URL = get_env_var("RSS_FEED_URL", "https://aws.amazon.com/new/feed/")
REGION = "us-west-2"

# Setting these up here so that they're only loaded once per function instantiation
ssm_provider = parameters.SSMProvider()
USERNAME = ssm_provider.get(USERNAME_PARAM, decrypt=True)
APP_PASSWORD = ssm_provider.get(PASSWORD_PARAM, decrypt=True)
ANTHROPIC_API_KEY = ssm_provider.get(ANTHROPIC_API_KEY_PARAM, decrypt=True)
posts_table = boto3.resource("dynamodb", region_name=REGION).Table(
    os.environ["PostsTableName"]
)
recency_threshold = int(os.environ["PostRecencyThreshold"])
logger = Logger()
client = Client()
client.login(USERNAME, APP_PASSWORD)
metrics = Metrics(namespace="SkeetBotMetrics")
# These will be initialized in the lambda handler to prevent accumulation across invocations
anthropic_counter = None
items = None


# Check if the given time is within the specified number of minutes from now
def within(t: time.struct_time, minutes: int) -> bool:
    return abs(time.mktime(time.gmtime()) - time.mktime(t)) <= (minutes * 60)


if cloudsplain_it:
    import anthropic

    ai_client = anthropic.Anthropic(
        # defaults to os.environ.get("ANTHROPIC_API_KEY")
        api_key=ANTHROPIC_API_KEY,
    )

    def cloudsplain(title, text, limit):
        global anthropic_counter
        if anthropic_counter is not None:
            anthropic_counter += 1
        return compose(ai_client, title, text, limit)


# Circuit breaker: Track consecutive failures
CIRCUIT_BREAKER_TABLE = os.environ.get('CircuitBreakerTableName', None)
FAILURE_THRESHOLD = 5  # Number of consecutive failures before opening circuit

def check_circuit_breaker():
    """Check if circuit breaker is open"""
    if not CIRCUIT_BREAKER_TABLE:
        return False  # No circuit breaker table configured

    try:
        breaker_table = boto3.resource("dynamodb", region_name=REGION).Table(CIRCUIT_BREAKER_TABLE)
        response = breaker_table.get_item(Key={"id": "circuit_status"})
        if "Item" in response:
            status = response["Item"]
            if status.get("is_open", False):
                # Check if cooldown period has passed (5 minutes)
                open_time = float(status.get("open_time", 0))
                if time.time() - open_time < 300:  # 5 minutes
                    logger.warning("Circuit breaker is OPEN - skipping execution")
                    return True
                else:
                    # Reset circuit breaker
                    breaker_table.delete_item(Key={"id": "circuit_status"})
    except Exception as e:
        logger.error(f"Error checking circuit breaker: {e}")

    return False

def record_failure():
    """Record a failure and potentially open the circuit breaker"""
    if not CIRCUIT_BREAKER_TABLE:
        return

    try:
        breaker_table = boto3.resource("dynamodb", region_name=REGION).Table(CIRCUIT_BREAKER_TABLE)
        response = breaker_table.update_item(
            Key={"id": "failure_count"},
            UpdateExpression="ADD failure_count :inc",
            ExpressionAttributeValues={":inc": 1},
            ReturnValues="ALL_NEW"
        )

        failure_count = response["Attributes"].get("failure_count", 0)
        if failure_count >= FAILURE_THRESHOLD:
            # Open the circuit breaker
            breaker_table.put_item(
                Item={
                    "id": "circuit_status",
                    "is_open": True,
                    "open_time": time.time(),
                    "reason": f"Opened after {failure_count} consecutive failures"
                }
            )
            logger.error(f"Circuit breaker OPENED after {failure_count} failures")
            # Reset failure count
            breaker_table.delete_item(Key={"id": "failure_count"})
    except Exception as e:
        logger.error(f"Error recording failure: {e}")

def reset_failure_count():
    """Reset failure count on successful execution"""
    if not CIRCUIT_BREAKER_TABLE:
        return

    try:
        breaker_table = boto3.resource("dynamodb", region_name=REGION).Table(CIRCUIT_BREAKER_TABLE)
        breaker_table.delete_item(Key={"id": "failure_count"})
    except Exception as e:
        logger.error(f"Error resetting failure count: {e}")

# Lambda handler function
@metrics.log_metrics()
@logger.inject_lambda_context
def lambda_handler(event, context):
    global anthropic_counter, items

    # A paused worker must still report aging deliveries.
    record_pending_age(posts_table, metrics, logger)
    if check_circuit_breaker():
        metrics.add_metric(
            name="CircuitBreakerOpen", unit=MetricUnit.Count, value=1
        )
        return {"statusCode": 200, "body": "Circuit breaker is open"}

    # Initialize counters for each invocation
    anthropic_counter = 0
    items = 0

    start_time = time.time()
    logger.info(f"Lambda started at {start_time} - Fetching RSS feed from {RSS_FEED_URL}")
    feed_failure = None
    entries = []
    try:
        entries = read_entries(RSS_FEED_URL)
    except (httpx.HTTPError, ValueError) as error:
        feed_failure = error
        logger.exception("RSS ingestion failed; attempting pending deliveries")
    logger.info(f"RSS feed parsed - Found {len(entries)} entries")

    for entry in entries:
        required = ("published_parsed", "title", "link", "guid", "description")
        if not all(getattr(entry, field, None) for field in required):
            logger.warning("Ignoring RSS entry missing required announcement fields")
            continue
        if within(entry.published_parsed, minutes=recency_threshold):
            enqueue(posts_table, entry)

    generate = cloudsplain if cloudsplain_it else lambda title, text, limit: fit(
        strip_tags(text), limit, 2998 - len(title.encode())
    )
    for key in due_items(posts_table):
        if context.get_remaining_time_in_millis() < 20000:
            break
        try:
            if deliver(posts_table, client, key, generate):
                items += 1
        except exceptions.RateLimitExceededError:
            logger.warning("Bluesky rate limited delivery; pending posts will retry")
            break
        except Exception:
            metrics.add_metric(name="FailedPosts", unit=MetricUnit.Count, value=1)
            logger.exception(f"Delivery failed for {key}; retry after the lease expires")
    elapsed_time = time.time() - start_time
    logger.info(f"Lambda completed in {elapsed_time:.2f}s - Anthropic calls: {anthropic_counter}, Items processed: {items}")
    metrics.add_metric(
        name="AnthropicRequests", unit=MetricUnit.Count, value=anthropic_counter
    )
    metrics.add_metric(name="ItemsProcessed", unit=MetricUnit.Count, value=items)

    if feed_failure is not None:
        raise RuntimeError(
            "RSS ingestion failed after attempting pending deliveries"
        ) from feed_failure

    # Alert if we're making too many API calls
    if anthropic_counter > 10:
        logger.warning(f"High API usage detected: {anthropic_counter} calls in single run")
        metrics.add_metric(
            name="HighAPIUsage", unit=MetricUnit.Count, value=1
        )
        record_failure()  # Record this as a failure
    else:
        reset_failure_count()  # Reset on successful execution
