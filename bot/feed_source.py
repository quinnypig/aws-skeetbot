"""Fetch AWS What's New independently of the durable delivery queue."""

import hashlib
import time
from calendar import timegm
from io import BytesIO
from urllib.parse import urlsplit

import feedparser
import httpx

from delivery import enqueue

DEFAULT_URL = "https://aws.amazon.com/about-aws/whats-new/recent/feed/"


class FeedError(Exception):
    """The poll could not obtain a usable feed."""


def download(url):
    deadline = time.monotonic() + 12
    content = bytearray()
    try:
        with httpx.stream("GET", url, follow_redirects=True, timeout=5) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                if time.monotonic() > deadline or len(content) + len(chunk) > 4_194_304:
                    raise FeedError("Feed exceeded time or size budget")
                content.extend(chunk)
    except (httpx.HTTPError, httpx.InvalidURL) as error:
        raise FeedError(f"Feed request failed ({type(error).__name__})") from None
    return str(response.url), bytes(content)


class FeedPoller:
    def __init__(self):
        self.digest = None
        self.refresh_at = 0

    def poll(self, table, url, minutes, logger):
        base, data = download(url)
        digest = (base, hashlib.sha256(data).digest())
        # Recheck periodically even when the upstream bytes do not change.
        if digest == self.digest and time.monotonic() < self.refresh_at:
            return

        try:
            feed = feedparser.parse(
                BytesIO(data),
                response_headers={
                    "content-location": base,
                    "content-type": "application/rss+xml",
                },
            )
        except Exception as error:  # noqa: BLE001 - isolate third-party parsing from delivery
            raise FeedError(f"Feed parser failed ({type(error).__name__})") from None
        if not getattr(feed, "version", None) or (feed.bozo and not feed.entries):
            raise FeedError("Unrecognized or unreadable feed")

        now = time.time()
        for entry in feed.entries:
            try:
                if not all(
                    isinstance(value, str) and value.strip()
                    for value in (
                        entry.title,
                        entry.link,
                        entry.guid,
                        entry.description,
                    )
                ):
                    raise ValueError("Empty announcement field")
                link = urlsplit(entry.link)
                if link.scheme not in ("http", "https") or not link.hostname:
                    raise ValueError("Invalid announcement URL")
                published = timegm(entry.published_parsed)
            except AttributeError, LookupError, TypeError, ValueError, OverflowError:
                logger.warning("Skipping malformed RSS entry")
                continue
            if abs(now - published) <= minutes * 60:
                enqueue(table, entry)

        # A failed DynamoDB write must leave this feed eligible for the next poll.
        self.digest = digest
        self.refresh_at = time.monotonic() + 600
