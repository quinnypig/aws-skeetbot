"""Index historical successful RSS GUIDs by announcement URL before rollout."""

import argparse
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.exceptions import ClientError

from bot.delivery import announcement_key, condition_failed


def backfill(client, table, apply):
    urls = {}
    pages = client.get_paginator("scan").paginate(
        TableName=table, ProjectionExpression="guid, link", ConsistentRead=True
    )
    for page in pages:
        for row in page["Items"]:
            url = row.get("link", {}).get("S", "")
            if not row["guid"]["S"].startswith("url#") and url.startswith(
                ("https://", "http://")
            ):
                urls[announcement_key(url)] = url
    if not apply:
        return len(urls), 0

    def insert(pair):
        key, url = pair
        try:
            client.put_item(
                TableName=table,
                ConditionExpression="attribute_not_exists(guid)",
                Item={
                    "guid": {"S": key},
                    "link": {"S": url},
                    "status": {"S": "legacy"},
                },
            )
            return 1
        except ClientError as error:
            if condition_failed(error):
                return 0
            raise

    with ThreadPoolExecutor(max_workers=8) as pool:
        return len(urls), sum(pool.map(insert, urls.items()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    eligible, added = backfill(boto3.client("dynamodb"), args.table, args.apply)
    print(f"{eligible} distinct historical URLs, {added} markers inserted")
