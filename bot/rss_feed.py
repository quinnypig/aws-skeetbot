"""Fetch announcements with bounded network waits and explicit failure handling."""

import feedparser
import httpx


def read_entries(url):
    response = httpx.get(url, timeout=10, follow_redirects=True)
    response.raise_for_status()
    feed = feedparser.parse(
        response.content,
        response_headers={
            "content-type": response.headers.get("content-type", ""),
            "content-location": str(response.url),
        },
    )
    if not feed.entries and (feed.bozo or not feed.get("version")):
        raise ValueError("RSS response was not a valid feed") from feed.get(
            "bozo_exception"
        )
    return feed.entries
