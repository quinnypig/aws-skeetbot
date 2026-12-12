import unittest
from unittest.mock import Mock, patch

import httpx

from feed_source import DEFAULT_URL, FeedError, FeedPoller, download


class FeedDownloadTests(unittest.TestCase):
    def stream(self, status, data):
        stream = self.enterContext(patch("httpx.stream"))
        stream.return_value.__enter__.return_value = httpx.Response(
            status, content=data, request=httpx.Request("GET", DEFAULT_URL)
        )
        return stream

    def test_fetch_uses_timeout_and_checks_status(self):
        stream = self.stream(503, b"<rss/>")
        with self.assertRaises(FeedError):
            download(DEFAULT_URL)
        self.assertGreater(stream.call_args.kwargs["timeout"], 0)

    def test_timeout_is_a_feed_failure(self):
        with (
            patch("httpx.stream", side_effect=httpx.ReadTimeout("timed out")),
            self.assertRaises(FeedError),
        ):
            download(DEFAULT_URL)

    def test_feed_size_is_bounded(self):
        self.stream(200, b"x" * (4 * 1024 * 1024 + 1))
        with self.assertRaises(FeedError):
            download(DEFAULT_URL)

    def test_success(self):
        self.stream(200, b"<rss/>")
        self.assertEqual(download(DEFAULT_URL), (DEFAULT_URL, b"<rss/>"))

    def test_redirect_uses_final_location_for_relative_links(self):
        def respond(request):
            if request.url.path == "/feed":
                return httpx.Response(301, headers={"location": "/news/rss.xml"})
            return httpx.Response(
                200,
                content=b"""<rss version="2.0"><channel><item>
                <title>Launch</title><link>launch/</link><guid>launch</guid>
                <description>New feature</description>
                <pubDate>Mon, 01 Jan 2024 00:00:00 GMT</pubDate>
                </item></channel></rss>""",
            )

        with (
            httpx.Client(transport=httpx.MockTransport(respond)) as client,
            patch("httpx.stream", side_effect=client.stream),
            patch("feed_source.enqueue") as enqueue,
            patch("feed_source.time.time", return_value=1704067200),
        ):
            FeedPoller().poll(None, "https://example.org/feed", 60, Mock())
        self.assertEqual(
            enqueue.call_args.args[1].link, "https://example.org/news/launch/"
        )

    def test_valid_empty_feed_is_distinct_from_an_invalid_response(self):
        poller = FeedPoller()
        for body in (b"", b"maintenance", b"<html>offline</html>"):
            with self.subTest(body=body), self.assertRaises(FeedError):
                self.stream(200, body)
                poller.poll(None, DEFAULT_URL, 60, Mock())
        self.stream(
            200, b'<rss version="2.0"><channel><title>AWS</title></channel></rss>'
        )
        poller.poll(None, DEFAULT_URL, 60, Mock())
