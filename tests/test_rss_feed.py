import unittest
from unittest.mock import patch

import httpx

from rss_feed import read_entries


class FeedTests(unittest.TestCase):
    def read(self, handler):
        with (
            httpx.Client(transport=httpx.MockTransport(handler)) as client,
            patch("rss_feed.httpx.get", side_effect=client.get),
        ):
            return read_entries("https://example.com/feed")

    def test_http_errors_are_rejected_even_with_feed_content(self):
        def handler(request):
            return httpx.Response(
                503,
                text="<rss version='2.0'><channel><item><title>Not a launch</title>"
                "</item></channel></rss>",
            )

        with self.assertRaises(httpx.HTTPStatusError):
            self.read(handler)

    def test_stalled_response_propagates_with_bounded_socket_timeouts(self):
        def handler(request):
            self.assertEqual(
                request.extensions["timeout"],
                {"connect": 10, "read": 10, "write": 10, "pool": 10},
            )
            raise httpx.ReadTimeout("Response stalled", request=request)

        with self.assertRaises(httpx.ReadTimeout):
            self.read(handler)

    def test_redirects_preserve_the_base_for_relative_announcement_links(self):
        def handler(request):
            if request.url.path == "/feed":
                return httpx.Response(301, headers={"location": "/news/feed.xml"})
            return httpx.Response(
                200,
                headers={"content-type": "application/rss+xml; charset=utf-8"},
                text="<rss version='2.0'><channel><item><title>Launch</title>"
                "<link>launch/</link></item></channel></rss>",
            )

        entries = self.read(handler)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].link, "https://example.com/news/launch/")

    def test_invalid_response_is_distinct_from_a_valid_empty_feed(self):
        for body in ("upstream failed", ""):
            with self.subTest(body=body), self.assertRaises(ValueError):
                self.read(lambda request: httpx.Response(200, text=body))
        self.assertEqual(
            self.read(
                lambda request: httpx.Response(
                    200,
                    headers={"content-type": "application/rss+xml"},
                    text="<rss version='2.0'><channel><title>AWS</title></channel></rss>",
                )
            ),
            [],
        )
