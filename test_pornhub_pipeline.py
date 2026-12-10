import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

import bot
import pornhub_scraper
import scraper


class TestPornHubPipeline(unittest.TestCase):
    def test_url_parsing(self):
        cases = [
            (
                "https://www.pornhub.org/model/sweetfantassy",
                ("www.pornhub.org", "pornhub", "model/sweetfantassy", None),
            ),
            (
                "https://www.pornhub.org/model/sweetfantassy/videos",
                ("www.pornhub.org", "pornhub", "model/sweetfantassy/videos", None),
            ),
            (
                "https://www.pornhub.com/pornstar/liz-vicious",
                ("www.pornhub.com", "pornhub", "pornstar/liz-vicious", None),
            ),
            (
                "https://www.pornhub.org/playlist/987654",
                ("www.pornhub.org", "pornhub", "playlist/987654", None),
            ),
            (
                "https://www.pornhub.org/view_video.php?viewkey=ph65abc123def",
                ("www.pornhub.org", "pornhub", "ph65abc123def", "ph65abc123def"),
            ),
            (
                "https://www.pornhub.org/video/show?viewkey=ph65abc123def",
                ("www.pornhub.org", "pornhub", "ph65abc123def", "ph65abc123def"),
            ),
            (
                "https://www.pornhub.org/embed/ph65abc123def",
                ("www.pornhub.org", "pornhub", "ph65abc123def", "ph65abc123def"),
            ),
        ]
        for url, expected in cases:
            self.assertEqual(pornhub_scraper.parse_pornhub_url(url), expected)
            self.assertEqual(scraper.parse_media_url(url), expected)

        # Direct CDN video URLs should stay "direct"
        direct = scraper.parse_media_url("https://cv-h.phncdn.com/videos/202501/01/12345/720P_4000K_12345.mp4")
        self.assertEqual(direct[1], "direct")

    def test_listing_skips_nav_and_paginates_model_videos(self):
        seen_cookies = []

        page1_html = """
        <html><body>
          <header id="header">
            <div class="dropdown">
              <a href="/view_video.php?viewkey=navignore1" title="Dropdown Video">Dropdown</a>
            </div>
          </header>
          <div class="title-container"><h1>Sweetfantassy</h1></div>
          <div class="container">
            <ul class="videos">
              <li class="pcVideoListItem" data-video-vkey="ph111aaa">
                <a href="/view_video.php?viewkey=ph111aaa" title="First Sweet Clip">
                  <img data-mediumthumb="https://di.phncdn.com/thumbs/111.jpg" alt="First Sweet Clip"/>
                  <var class="duration">12:34</var>
                </a>
              </li>
              <li class="pcVideoListItem" data-video-vkey="ph222bbb">
                <a href="/view_video.php?viewkey=ph222bbb" title="Second Sweet Clip">
                  <img data-src="https://di.phncdn.com/thumbs/222.jpg" alt="Second Sweet Clip"/>
                  <var class="duration">05:10</var>
                </a>
              </li>
            </ul>
          </div>
          <ul>
            <li class="page_number"><a href="/model/sweetfantassy/videos?page=2">2</a></li>
            <li class="page_next"><a href="/model/sweetfantassy/videos?page=2">Next</a></li>
          </ul>
        </body></html>
        """

        page2_html = """
        <html><body>
          <div class="title-container"><h1>Sweetfantassy</h1></div>
          <div class="container">
            <ul class="videos">
              <li class="pcVideoListItem" data-video-vkey="ph333ccc">
                <a href="/view_video.php?viewkey=ph333ccc" title="Third Sweet Clip">
                  <img data-mediumthumb="https://di.phncdn.com/thumbs/333.jpg" alt="Third Sweet Clip"/>
                  <var class="duration">1:02:03</var>
                </a>
              </li>
            </ul>
          </div>
        </body></html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            seen_cookies.append(req.headers.get("cookie", ""))
            if req.url.path == "/model/sweetfantassy/videos":
                page = dict(req.url.params).get("page")
                if page == "2":
                    return httpx.Response(200, text=page2_html)
                return httpx.Response(200, text=page1_html)
            return httpx.Response(404, text="Not Found")

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await pornhub_scraper.fetch_pornhub_all_posts(
                    "https://www.pornhub.org/model/sweetfantassy",
                    client=client,
                )

        items = asyncio.run(run())
        self.assertEqual([i["id"] for i in items], ["ph111aaa", "ph222bbb", "ph333ccc"])
        self.assertEqual(items[0]["url"], "https://www.pornhub.org/view_video.php?viewkey=ph111aaa")
        self.assertEqual(items[0]["actors"], ["Sweetfantassy"])
        self.assertEqual(items[0]["duration"], 754)
        self.assertEqual(items[2]["duration"], 3723)
        self.assertEqual(items[0]["name"], "First Sweet Clip.mp4")
        self.assertTrue(any("accessAgeDisclaimerPH=1" in c for c in seen_cookies))

    def test_model_fallback_when_videos_subpath_404s(self):
        fallback_html = """
        <html><body>
          <ul class="videos">
            <li class="pcVideoListItem">
              <a href="/view_video.php?viewkey=ph999zzz" title="Profile Only Clip">
                <img src="https://di.phncdn.com/thumbs/999.jpg"/>
              </a>
            </li>
          </ul>
        </body></html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path == "/model/sweetfantassy/videos":
                return httpx.Response(404, text="Not Found")
            if req.url.path == "/model/sweetfantassy":
                return httpx.Response(200, text=fallback_html)
            return httpx.Response(404, text="Not Found")

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await pornhub_scraper.fetch_pornhub_all_posts(
                    "https://www.pornhub.org/model/sweetfantassy",
                    client=client,
                )

        items = asyncio.run(run())
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["id"], "ph999zzz")
        self.assertEqual(items[0]["actors"], ["Sweetfantassy"])

    def test_video_resolution_via_flashvars_and_get_media_api(self):
        video_html = """
        <html><head>
          <meta name="twitter:title" content="Sweetfantassy Sunset Show - Pornhub.org"/>
          <meta property="og:image" content="https://di.phncdn.com/poster.jpg"/>
        </head><body>
          <a data-label="tag">Solo</a>
          <a data-label="pornstar">Sweetfantassy</a>
          <script>
            var MODEL_PROFILE = {"username": "Sweetfantassy", "modelProfileLink": "/model/sweetfantassy"};
            var flashvars_445566 = {
              "image_url": "https://di.phncdn.com/flash_poster.jpg",
              "video_duration": 615,
              "mediaDefinitions": [
                {"format": "hls", "videoUrl": "https://ev-h.phncdn.com/hls/720.m3u8", "quality": "720"},
                {"format": "mp4", "videoUrl": "https://www.pornhub.org/video/get_media?s=abc123", "quality": []}
              ]
            };
          </script>
        </body></html>
        """
        media_json = [
            {"format": "mp4", "quality": "480", "videoUrl": "https://cv-h.phncdn.com/480p.mp4?ttl=1"},
            {"format": "mp4", "quality": "1080", "videoUrl": "https://cv-h.phncdn.com/1080p.mp4?ttl=1"},
            {"format": "hls", "quality": "720", "videoUrl": "https://ev-h.phncdn.com/720p.m3u8?ttl=1"},
        ]

        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path == "/view_video.php":
                return httpx.Response(200, text=video_html)
            if req.url.path == "/video/get_media":
                return httpx.Response(200, json=media_json)
            return httpx.Response(404, text="Not Found")

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await pornhub_scraper.resolve_pornhub_direct_url(
                    "https://www.pornhub.org/view_video.php?viewkey=ph65abc123",
                    client=client,
                )

        direct_url, fname, meta = asyncio.run(run())
        self.assertEqual(direct_url, "https://cv-h.phncdn.com/1080p.mp4?ttl=1")
        self.assertEqual(fname, "Sweetfantassy Sunset Show.mp4")
        self.assertEqual(meta["duration"], 615)
        self.assertEqual(meta["actors"], ["Sweetfantassy"])
        self.assertEqual(meta["tags"], ["Solo"])

    def test_474_mp4_falls_back_to_hls(self):
        video_html = """
        <html><head><meta name="twitter:title" content="Fallback Test"/></head><body>
          <script>
            var flashvars_1 = {
              "video_duration": 100,
              "mediaDefinitions": [
                {"format": "hls", "videoUrl": "https://hv-h.phncdn.com/1080.m3u8", "quality": "1080"},
                {"format": "mp4", "videoUrl": "https://ev.phncdn.com/1080.mp4", "quality": "1080"}
              ]
            };
          </script>
        </body></html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.host == "ev.phncdn.com":
                return httpx.Response(474, headers={"content-type": "text/html"}, text="<h1>Unauthorized</h1>")
            return httpx.Response(200, text=video_html)

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await pornhub_scraper.resolve_pornhub_direct_url(
                    "https://www.pornhub.org/view_video.php?viewkey=phfallback1",
                    client=client,
                    verify_mp4=True,
                )

        direct_url, _, _ = asyncio.run(run())
        self.assertEqual(direct_url, "https://hv-h.phncdn.com/1080.m3u8")

    def test_working_mp4_preferred_for_ram_streaming_when_verified(self):
        video_html = """
        <html><head><meta name="twitter:title" content="RAM Stream Test"/></head><body>
          <script>
            var flashvars_2 = {
              "video_duration": 90,
              "mediaDefinitions": [
                {"format": "hls", "videoUrl": "https://hv-h.phncdn.com/1080.m3u8", "quality": "1080"},
                {"format": "mp4", "videoUrl": "https://ev.phncdn.com/1080.mp4", "quality": "1080"}
              ]
            };
          </script>
        </body></html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.host == "ev.phncdn.com":
                return httpx.Response(206, headers={"content-type": "video/mp4"}, content=b"\x00" * 64)
            return httpx.Response(200, text=video_html)

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await pornhub_scraper.resolve_pornhub_direct_url(
                    "https://www.pornhub.org/view_video.php?viewkey=phram1",
                    client=client,
                    verify_mp4=True,
                )

        direct_url, _, _ = asyncio.run(run())
        self.assertEqual(direct_url, "https://ev.phncdn.com/1080.mp4")

    def test_js_concat_var_fallback(self):
        js_html = """
        <html><head><title>Legacy Video - Pornhub.com</title></head><body>
        <script>
          var playerObjList = {};
          var p1 = "https://cv-h.phncdn.com/";
          var p2 = "720p_4000K.mp4?tok=ok";
          var quality_720p = p1 + p2;
        </script>
        </body></html>
        """
        parsed = pornhub_scraper.parse_pornhub_video_html(
            "https://www.pornhub.org/view_video.php?viewkey=phlegacy1",
            js_html,
        )
        self.assertEqual(parsed["url"], "https://cv-h.phncdn.com/720p_4000K.mp4?tok=ok")
        self.assertEqual(parsed["name"], "Legacy Video.mp4")

    def test_scraper_and_bot_integration(self):
        fake_posts = [
            {
                "id": "ph111",
                "service": "pornhub",
                "name": "Sweet Clip.mp4",
                "title": "Sweet Clip",
                "content": "",
                "url": "https://www.pornhub.org/view_video.php?viewkey=ph111",
                "webpage_url": "https://www.pornhub.org/view_video.php?viewkey=ph111",
                "thumbnail": "https://di.phncdn.com/111.jpg",
                "poster": "https://di.phncdn.com/111.jpg",
                "actors": ["Sweetfantassy"],
                "platform": "pornhub",
                "duration": 120,
                "user": "Sweetfantassy",
            }
        ]
        extracted = scraper.extract_video_urls("www.pornhub.org", fake_posts)
        self.assertEqual(len(extracted), 1)
        self.assertEqual(extracted[0]["service"], "pornhub")
        self.assertEqual(extracted[0]["webpage_url"], "https://www.pornhub.org/view_video.php?viewkey=ph111")

        headers = scraper.get_headers("www.pornhub.org", is_media=True)
        self.assertEqual(headers["Origin"], "https://www.pornhub.org")
        self.assertEqual(headers["Referer"], "https://www.pornhub.org/")

        self.assertTrue(callable(bot.pornhub_command_handler))

        with tempfile.TemporaryDirectory() as tmp:
            jpath = Path(tmp) / "out.json"
            cpath = Path(tmp) / "out.csv"
            pornhub_scraper.export_json(extracted, jpath)
            pornhub_scraper.export_csv(extracted, cpath)
            self.assertEqual(json.loads(jpath.read_text())[0]["id"], "ph111")
            self.assertIn("Sweet Clip", cpath.read_text())


if __name__ == "__main__":
    unittest.main()
