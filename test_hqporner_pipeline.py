import asyncio
import re
import unittest
from unittest import mock

import httpx

import bot
import hqporner_scraper
import scraper


class TestHQPornerPipeline(unittest.TestCase):
    def test_url_parsing(self):
        cases = [
            (
                "https://hqporner.com/?q=digital+playground",
                ("hqporner.com", "hqporner", "search/digital playground", None),
            ),
            (
                "https://hqporner.com/?q=digital+playground&p=2",
                ("hqporner.com", "hqporner", "search/digital playground", None),
            ),
            (
                "https://hqporner.com/category/1080p-porn/2",
                ("hqporner.com", "hqporner", "category/1080p-porn", None),
            ),
            (
                "https://hqporner.com/actress/peta-jensen",
                ("hqporner.com", "hqporner", "actress/peta-jensen", None),
            ),
            (
                "https://hqporner.com/top",
                ("hqporner.com", "hqporner", "top", None),
            ),
            (
                "https://hqporner.com/",
                ("hqporner.com", "hqporner", "home", None),
            ),
            (
                "https://hqporner.com/hdporn/99585-Captain_America_a_XXX_parody.html",
                ("hqporner.com", "hqporner", "99585", "99585-Captain_America_a_XXX_parody.html"),
            ),
        ]
        for url, expected in cases:
            self.assertEqual(hqporner_scraper.parse_hqporner_url(url), expected)
            self.assertEqual(scraper.parse_media_url(url), expected)

        direct = scraper.parse_media_url("https://s71.bigcdn.cc/pubs/abc/1080.mp4")
        self.assertEqual(direct[1], "direct")

    def test_fetch_search_paginates_and_parses_cards(self):
        page1 = """
        <html><body>
          <section class="box feature">
            <a href="/hdporn/99585-Captain_America_a_XXX_parody.html">
              <img id="cover_99585" src="//fastporndelivery.hqporner.com/imgs/1_main.jpg" alt="Captain America"/>
            </a>
            <h3 class="meta-data-title"><a href="/hdporn/99585-Captain_America_a_XXX_parody.html">Captain America, a XXX parody</a></h3>
            <span class="icon fa-clock-o meta-data">35m 45s</span>
          </section>
          <ul class="actions pagination">
            <li><span class="button">1</span></li>
            <li><a href="/?q=digital+playground&amp;p=2">2</a></li>
            <li><a href="/?q=digital+playground&amp;p=2">Next</a></li>
          </ul>
        </body></html>
        """
        page2 = """
        <html><body>
          <section class="box feature">
            <a href="/hdporn/87260-Julia_Ann_fucks_teens.html">
              <img id="cover_87260" src="//fastporndelivery.hqporner.com/imgs/2_main.jpg" alt="Julia Ann"/>
            </a>
            <h3 class="meta-data-title"><a href="/hdporn/87260-Julia_Ann_fucks_teens.html">Julia Ann fucks teens</a></h3>
            <span class="icon fa-clock-o meta-data">37m 42s</span>
          </section>
          <ul class="actions pagination">
            <li><a href="/?q=digital+playground">1</a></li>
            <li><span class="button">2</span></li>
          </ul>
        </body></html>
        """
        requests_seen = []

        def handler(req: httpx.Request) -> httpx.Response:
            requests_seen.append(str(req.url))
            if req.url.params.get("p") == "2":
                return httpx.Response(200, text=page2)
            return httpx.Response(200, text=page1)

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await hqporner_scraper.fetch_hqporner_all_posts(
                    "https://hqporner.com/?q=digital+playground", client=client
                )

        items = asyncio.run(run())
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]["id"], "99585")
        self.assertEqual(items[0]["duration"], 2145)
        self.assertEqual(items[0]["thumbnail"], "https://fastporndelivery.hqporner.com/imgs/1_main.jpg")
        self.assertEqual(items[1]["id"], "87260")
        self.assertEqual(items[1]["duration"], 2262)
        self.assertEqual(len(requests_seen), 2)

    def test_resolve_media_stream_info_steps_down_when_1080p_exceeds_limit(self):
        video_html = """
        <html><head>
          <meta name="description" content="Watch porn video Long Feature. Video duration is 1h 10min 0sec."/>
        </head><body>
          <h1>Long Feature Scene</h1>
          <a href="/actress/peta-jensen">Peta Jensen</a>
          <iframe src="//mydaddy.cc/video/abc123/"></iframe>
        </body></html>
        """
        embed_html = """
        <html><body><script>
        $("#jw").html("<video poster=\\"//s71.bigcdn.cc/pubs/xyz/main.jpg\\"><source src=\\"//s71.bigcdn.cc/pubs/xyz/360.mp4\\" /><source src=\\"//s71.bigcdn.cc/pubs/xyz/720.mp4\\" /><source src=\\"//s71.bigcdn.cc/pubs/xyz/1080.mp4\\" /></video>");
        </script></body></html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            u = str(req.url)
            if "hqporner.com/hdporn/" in u:
                return httpx.Response(200, text=video_html)
            if "mydaddy.cc/video/" in u:
                return httpx.Response(200, text=embed_html)
            if u.endswith("/1080.mp4"):
                return httpx.Response(
                    206,
                    content=b"a" * 1025,
                    headers={"Content-Type": "video/mp4", "Content-Range": "bytes 0-1024/2500000000"},
                )
            if u.endswith("/720.mp4"):
                return httpx.Response(
                    206,
                    content=b"b" * 1025,
                    headers={"Content-Type": "video/mp4", "Content-Range": "bytes 0-1024/950000000"},
                )
            return httpx.Response(404, text="Not Found")

        transport = httpx.MockTransport(handler)
        vid = {
            "id": "99585",
            "service": "hqporner",
            "name": "Long_Feature.mp4",
            "url": "https://hqporner.com/hdporn/99585-Long_Feature.html",
        }

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await scraper.resolve_media_stream_info("hqporner.com", vid, client=client)

        info = asyncio.run(run())
        self.assertEqual(info["status"], "ok")
        self.assertEqual(info["url"], "https://s71.bigcdn.cc/pubs/xyz/720.mp4")
        self.assertEqual(info["file_size"], 950000000)
        self.assertEqual(info["headers"]["Referer"], "https://mydaddy.cc/")
        self.assertEqual(vid["actors"], ["Peta Jensen"])
        self.assertEqual(vid["thumbnail"], "https://s71.bigcdn.cc/pubs/xyz/main.jpg")

    def test_bot_hqporner_command_dispatches_url(self):
        dispatched = []

        async def fake_dispatch(event, url, page_range, usage):
            dispatched.append((url, page_range, usage))

        ev = type("Ev", (), {"sender_id": 101})()
        m = re.match(
            r"^/hqporner(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$",
            "/hqporner https://hqporner.com/?q=digital+playground 1-3",
        )
        self.assertIsNotNone(m)
        ev.pattern_match = m
        with mock.patch.object(bot, "_dispatch_url_command", side_effect=fake_dispatch):
            asyncio.run(bot.hqporner_command_handler(ev))
        self.assertEqual(len(dispatched), 1)
        self.assertEqual(dispatched[0][0], "https://hqporner.com/?q=digital+playground")
        self.assertEqual(dispatched[0][1], "1-3")


if __name__ == "__main__":
    unittest.main()
