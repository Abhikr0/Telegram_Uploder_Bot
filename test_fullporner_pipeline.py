import asyncio
import unittest
from unittest import mock

import httpx

import fullporner_scraper
import scraper


class TestFullPornerPipeline(unittest.TestCase):
    def test_url_parsing(self):
        cases = [
            (
                "https://fullporner.com/watch/6b2326472f78355914470987",
                ("fullporner.com", "fullporner", "6b2326472f78355914470987", "6b2326472f78355914470987"),
            ),
            (
                "https://fullporner.com/pornstar/lasirena69/2",
                ("fullporner.com", "fullporner", "pornstar/lasirena69", None),
            ),
            (
                "https://fullporner.com/category/big-tits",
                ("fullporner.com", "fullporner", "category/big-tits", None),
            ),
            (
                "https://fullporner.com/search?q=kendra&p=2",
                ("fullporner.com", "fullporner", "search/kendra", None),
            ),
            (
                "https://fullporner.com/",
                ("fullporner.com", "fullporner", "home", None),
            ),
        ]
        for url, expected in cases:
            self.assertEqual(fullporner_scraper.parse_fullporner_url(url), expected)
            self.assertEqual(scraper.parse_media_url(url), expected)

        direct = scraper.parse_media_url(
            "https://v5.xiaoshenke.net/s1/3448748/1080/token/1798551351"
        )
        # Signed stream endpoint without extension is still recognized if extension present
        self.assertEqual(scraper.parse_media_url("https://v5.xiaoshenke.net/clip.mp4")[1], "direct")

    def test_watch_and_player_resolution_numeric_and_hex_ids(self):
        watch_html = """
        <html>
          <head>
            <title>Movie Night Turns Naughty - fullporner.com | FullPorner.com</title>
            <meta name="description" content="Sample description"/>
          </head>
          <body>
            <h2>Movie Night Turns Naughty</h2>
            <div class="video-info">
              <div><span class="create">1797485351</span></div>
              <div>29:54</div>
            </div>
            <a href="/pornstar/lasirena69">lasirena69</a>
            <iframe src="//fullporner.com/player/8478443/14"></iframe>
          </body>
        </html>
        """
        player_html = """
        <script>
          var id = "8478443".split('').reverse().join('');
          var quality = parseInt("14");
          let base = `xiaoshenke.net`;
        </script>
        """
        player_hex_html = """
        <script>
          var id = "f9ee7e6b6e1b6".split('').reverse().join('');
          var quality = parseInt("4");
          let base = `xiaoshenke.net`;
        </script>
        """
        cands_hex, poster_hex = fullporner_scraper._extract_player_candidates(
            player_hex_html, "https://fullporner.com/player/f9ee7e6b6e1b6/4"
        )
        self.assertEqual(
            cands_hex,
            [
                "https://xiaoshenke.net/vid/6b1e6b6e7ee9f/720",
                "https://xiaoshenke.net/vid/6b1e6b6e7ee9f/720/b",
            ],
        )
        self.assertEqual(poster_hex, "https://xiaoshenke.net/vid/6b1e6b6e7ee9f/720/i")

        seen_referers = []

        def handler(req: httpx.Request) -> httpx.Response:
            u = str(req.url)
            if u == "https://fullporner.com/watch/6b2326472f78355914470987":
                return httpx.Response(200, text=watch_html)
            if u == "https://fullporner.com/player/8478443/14":
                return httpx.Response(200, text=player_html)
            if u == "https://xiaoshenke.net/vid/3448748/1080":
                seen_referers.append(req.headers.get("referer"))
                return httpx.Response(
                    302,
                    headers={"Location": "https://v5.xiaoshenke.net/s1/3448748/1080/tok/1798551351"},
                )
            if req.url.host == "v5.xiaoshenke.net":
                return httpx.Response(
                    206,
                    headers={"Content-Range": "bytes 0-1024/705630307", "Content-Type": "video/mp4"},
                    content=b"x" * 1025,
                )
            return httpx.Response(404)

        async def run():
            transport = httpx.MockTransport(handler)
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                posts = await fullporner_scraper.fetch_fullporner_all_posts(
                    "https://fullporner.com/watch/6b2326472f78355914470987", client=client
                )
                self.assertEqual(len(posts), 1)
                self.assertEqual(posts[0]["duration"], 29 * 60 + 54)
                self.assertEqual(posts[0]["actors"], ["Lasirena69"])

                vids = scraper.extract_video_urls("fullporner.com", posts)
                self.assertEqual(len(vids), 1)
                self.assertEqual(vids[0]["fullporner_url"], "https://fullporner.com/watch/6b2326472f78355914470987")

                info = await scraper.resolve_media_stream_info("fullporner.com", dict(vids[0]), client=client)
                self.assertEqual(info["status"], "ok")
                self.assertEqual(info["file_size"], 705630307)
                self.assertEqual(info["url"], "https://v5.xiaoshenke.net/s1/3448748/1080/tok/1798551351")
                self.assertEqual(info["headers"]["Referer"], "https://fullporner.com/")
                self.assertEqual(seen_referers, ["https://fullporner.com/"])

        asyncio.run(run())

    def test_listing_html_pagination_and_cards(self):
        page1 = """
        <html><body>
          <div class="video-card">
            <div class="video-card-image">
              <a class="popout" href="/watch/6b2fafd97e3c9641e8e9cd85">
                <img alt="Demo One" data-src="https://imgs.xiaoshenke.net/thumb/1.jpg" src="//static.xiaoshenke.net/img/blank.gif"/>
              </a>
              <div class="time">39:26</div>
            </div>
            <div class="video-card-body">
              <div class="video-title"><a class="popout" href="/watch/6b2fafd97e3c9641e8e9cd85">Demo One</a></div>
            </div>
          </div>
          <ul class="pagination">
            <li><a href="/pornstar/lasirena69/1">1</a></li>
            <li><a href="/pornstar/lasirena69/2">2</a></li>
          </ul>
        </body></html>
        """
        page2 = """
        <html><body>
          <div class="video-card">
            <div class="video-card-image">
              <a class="popout" href="/watch/6b1e8c5a7e3c9641e8e9c0f4">
                <img alt="Demo Two" data-src="https://imgs.xiaoshenke.net/thumb/2.jpg" src="//static.xiaoshenke.net/img/blank.gif"/>
              </a>
              <div class="time">25:41</div>
            </div>
            <div class="video-card-body">
              <div class="video-title"><a class="popout" href="/watch/6b1e8c5a7e3c9641e8e9c0f4">Demo Two</a></div>
            </div>
          </div>
        </body></html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            if str(req.url).endswith("/2"):
                return httpx.Response(200, text=page2)
            return httpx.Response(200, text=page1)

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
                items = await fullporner_scraper.fetch_fullporner_all_posts(
                    "https://fullporner.com/pornstar/lasirena69", page_range=(1, 2), client=client
                )
            self.assertEqual(len(items), 2)
            self.assertEqual(items[0]["url"], "https://fullporner.com/watch/6b2fafd97e3c9641e8e9cd85")
            self.assertEqual(items[0]["thumbnail"], "https://imgs.xiaoshenke.net/thumb/1.jpg")
            self.assertEqual(items[1]["duration"], 25 * 60 + 41)

        asyncio.run(run())

    def test_listing_scrapling_fallback_and_stops_without_spurious_404(self):
        page_last = """
        <html><body>
          <div class="video-card">
            <div class="video-card-image">
              <a class="popout" href="/watch/abc123">
                <img alt="Final Clip" data-src="https://imgs.xiaoshenke.net/thumb/3.jpg" src="//static.xiaoshenke.net/img/blank.gif"/>
              </a>
            </div>
            <div class="video-card-body">
              <div class="video-title"><a class="popout" href="/watch/abc123">Final Clip</a></div>
            </div>
          </div>
          <ul class="pagination">
            <li><a href="/pornstar/kendra-sunderland/1">1</a></li>
            <li><a href="/pornstar/kendra-sunderland/2">Next</a></li>
          </ul>
        </body></html>
        """
        seen_urls = []

        def handler(req: httpx.Request) -> httpx.Response:
            seen_urls.append(str(req.url))
            return httpx.Response(403, text="<html><title>Just a moment...</title></html>")

        async def run():
            with (
                mock.patch.object(scraper, "HAS_SCRAPLING", True),
                mock.patch.object(
                    scraper,
                    "scrapling_fetch_html",
                    return_value=(200, "https://fullporner.com/pornstar/kendra-sunderland", page_last),
                ) as sc_mock,
                mock.patch("fullporner_scraper.asyncio.sleep", return_value=None),
            ):
                async with httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
                    items = await fullporner_scraper.fetch_fullporner_all_posts(
                        "https://fullporner.com/pornstar/kendra-sunderland", client=client
                    )
            sc_mock.assert_called_once()
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["id"], "abc123")
            # Page 2 is not in numeric pagination links, so Next -> /2 is skipped (2 retry attempts on page 1)
            self.assertEqual(
                seen_urls,
                [
                    "https://fullporner.com/pornstar/kendra-sunderland",
                    "https://fullporner.com/pornstar/kendra-sunderland",
                ],
            )

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
