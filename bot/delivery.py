"""Durable delivery of one Bluesky post per announcement in this bot's table."""

import hashlib
import secrets
import time
from datetime import UTC, datetime
from urllib.parse import urlsplit

import regex
from atproto import client_utils, exceptions, models
from boto3.dynamodb.conditions import Attr, Key
from botocore.exceptions import ClientError


def announcement_key(url):
    parts = urlsplit(url)
    canonical = parts._replace(fragment="", path=parts.path.rstrip("/")).geturl()
    return "url#" + hashlib.sha256(canonical.encode()).hexdigest()


def new_record_key():
    # AT Protocol TID: microseconds since the epoch, 10 clock bits, base32-sort.
    number = (time.time_ns() // 1000 << 10) | secrets.randbits(10)
    alphabet = "234567abcdefghijklmnopqrstuvwxyz"
    return "".join(alphabet[(number >> shift) & 31] for shift in range(60, -1, -5))


def fit(text, limit, byte_limit=3000):
    text = text.strip()
    clusters = regex.findall(r"\X", text)
    if len(clusters) <= limit and len(text.encode()) <= byte_limit:
        return text
    kept = []
    size = len("…".encode())
    for cluster in clusters[: limit - 1]:
        size += len(cluster.encode())
        if size > byte_limit:
            break
        kept.append(cluster)
    prefix = "".join(kept).rstrip()
    return (prefix.rsplit(" ", 1)[0] if " " in prefix else prefix) + "…"


def condition_failed(error):
    return error.response["Error"]["Code"] == "ConditionalCheckFailedException"


def enqueue(table, entry):
    key = announcement_key(entry.link)
    if table.get_item(Key={"guid": key}, ProjectionExpression="guid").get("Item"):
        return
    legacy = table.get_item(Key={"guid": entry.guid}, ConsistentRead=True).get("Item")
    item = {"guid": key, "link": entry.link, "title": fit(entry.title, 200, 1500)}
    if legacy and legacy.get("link") != "FAILED_POST":
        item["status"] = "legacy"
    else:
        item.update(
            pending="yes",
            due=0,
            description=entry.description[:40000],
            rkey=new_record_key(),
            created_at=datetime.now(UTC).isoformat(),
        )
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(guid)")
    except ClientError as error:
        if not condition_failed(error):
            raise


def due_items(table):
    # The next poll picks up the next page once leased/finished keys leave this range.
    now = int(time.time())
    try:
        response = table.query(
            IndexName="PendingDelivery",
            Limit=20,
            KeyConditionExpression=Key("pending").eq("yes") & Key("due").lte(now),
        )
        return [item["guid"] for item in response["Items"]]
    except ClientError as error:
        reason = error.response["Error"]
        if (
            reason["Code"] != "ValidationException"
            or "backfilling global secondary index" not in reason["Message"]
        ):
            raise

    # CloudFormation may finish the stack update before this index accepts reads.
    keys = []
    scan = {
        "ProjectionExpression": "guid",
        "FilterExpression": Attr("pending").eq("yes") & Attr("due").lte(now),
    }
    while len(keys) < 20:
        page = table.scan(**scan)
        keys.extend(item["guid"] for item in page["Items"])
        if not page.get("LastEvaluatedKey"):
            break
        scan["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    return keys[:20]


def publish(client, item, draft):
    text = (
        client_utils.TextBuilder()
        .link(item["title"], item["link"])
        .text("\n\n")
        .text(draft)
    )
    record = models.AppBskyFeedPost.Record(
        text=text.build_text(),
        facets=text.build_facets(),
        created_at=item["created_at"],
        langs=["en"],
    )
    posts = client.app.bsky.feed.post
    try:
        return posts.create(client.me.did, record, rkey=item["rkey"]).uri
    except (exceptions.BadRequestError, exceptions.RequestException) as failure:
        if not isinstance(failure, exceptions.BadRequestError) and (
            failure.response is None or failure.response.status_code < 500
        ):
            raise
        # An existing key can return 400 or 500 after a successful send lost its reply.
        existing = posts.get(client.me.did, item["rkey"])
        if models.get_model_as_dict(existing.value) != models.get_model_as_dict(record):
            raise ValueError(
                "Record key already contains a different post"
            ) from failure
        return existing.uri


def deliver(table, get_client, key, generate):
    token = secrets.token_hex(16)
    now = int(time.time())
    key_args = {"Key": {"guid": key}}
    item = None
    try:
        claimed = table.update_item(
            **key_args,
            ConditionExpression="#pending = :pending AND #due <= :now",
            UpdateExpression="SET #due = :lease, claim_token = :token ADD attempts :one",
            ExpressionAttributeNames={"#due": "due", "#pending": "pending"},
            ExpressionAttributeValues={
                ":pending": "yes",
                ":now": now,
                ":lease": now + 240,
                ":token": token,
                ":one": 1,
            },
            ReturnValues="ALL_NEW",
        )
        item = claimed["Attributes"]
        draft = item.get("draft")
        if draft is None:
            limit = 298 - len(regex.findall(r"\X", item["title"]))
            draft = generate(item["title"], item["description"], limit)
            if (
                not isinstance(draft, str)
                or not draft.strip()
                or draft != fit(draft, limit, 2998 - len(item["title"].encode()))
            ):
                raise ValueError("Draft empty or exceeds the Bluesky budget")
            table.update_item(
                **key_args,
                ConditionExpression="claim_token = :token",
                UpdateExpression="SET #draft = :draft",
                ExpressionAttributeNames={"#draft": "draft"},
                ExpressionAttributeValues={":token": token, ":draft": draft},
            )
        uri = publish(get_client(), item, draft)
        table.update_item(
            **key_args,
            ConditionExpression="claim_token = :token",
            UpdateExpression="SET post_uri = :uri REMOVE #pending, #due, claim_token, #description",
            ExpressionAttributeNames={
                "#pending": "pending",
                "#due": "due",
                "#description": "description",
            },
            ExpressionAttributeValues={":token": token, ":uri": uri},
        )
        return True
    except ClientError as error:
        if condition_failed(error):
            return False  # A competing worker owns this row or already finished it.
        raise
    except Exception as failure:
        if item is not None:
            attempts = int(item["attempts"])
            delay = min(21600, 240 * 2 ** min(attempts - 1, 7))
            retry_at = int(time.time()) + delay
            if isinstance(failure, exceptions.RateLimitExceededError):
                retry_after = failure.retry_after
                if retry_after is not None:
                    retry_at = max(retry_at, int(time.time() + retry_after) + 1)
                elif (reset_at := failure.reset_at) is not None:
                    retry_at = max(retry_at, int(reset_at.timestamp()) + 1)
            try:
                table.update_item(
                    **key_args,
                    ConditionExpression="claim_token = :token",
                    UpdateExpression="SET #due = :retry REMOVE claim_token",
                    ExpressionAttributeNames={"#due": "due"},
                    ExpressionAttributeValues={
                        ":token": token,
                        ":retry": retry_at,
                    },
                )
            except ClientError as error:
                if not condition_failed(error):
                    raise
        raise
