import asyncio
import unittest
from unittest import mock

import httpx

import scraper


class TestBunkrPipeline(unittest.TestCase):
    def test_url_parsing(self):
        cases = [
            ("https://bunkr.cr/a/zGfQScmN", ("bunkr.cr", "bunkr", "zGfQScmN", None)),
            ("https://bunkr.cr/a/zGfQScmN/", ("bunkr.cr", "bunkr", "zGfQScmN", None)),
            ("https://bunkr.si/f/GNEtZbuqWiQmk", ("bunkr.si", "bunkr", "GNEtZbuqWiQmk", "f_GNEtZbuqWiQmk")),
            ("https://bunkrr.su/v/abc123", ("bunkrr.su", "bunkr", "abc123", "v_abc123")),
        ]
        for url, expected in cases:
            self.assertEqual(scraper.parse_media_url(url), expected)

        direct_cdn = scraper.parse_media_url("https://psu.scdn.st/storage/media/clip.mp4?token=1&ex=2")
        self.assertEqual(direct_cdn[1], "direct")

    def test_extract_sign_urls_and_headers(self):
        html = r"""
        <script>
            var jsCDN = "https:\/\/c6no4-b.cdn.cr\/storage\/media\/demo.MP4";
            var signUrl = "https://sign-1sze5u7f.cdn.cr/sign";
        </script>
        """
        urls = scraper._extract_bunkr_sign_urls(html)
        self.assertEqual(urls, ["https://sign-1sze5u7f.cdn.cr/sign", scraper.BUNKR_SIGN_API])
        self.assertTrue(scraper._is_bunkr_host("psu.scdn.st"))
        self.assertTrue(scraper._is_bunkr_host("c6no4-b.cdn.cr"))
        self.assertFalse(scraper._is_bunkr_host("psu.scdn.st", include_cdn=False))

    def test_fetch_bunkr_album_parses_cards_and_scrapling_fallback(self):
        album_html = """
        <html><body>
          <div class="group/item">
            <img class="theImage" src="https://static.scdn.st/thumbs/clip1.png"/>
            <div class="mt-2">
              <p class="truncate theName">Demo Clip One - 1080p.MP4</p>
              <a href="/f/GNEtZbuqWiQmk" target="_blank"></a>
            </div>
          </div>
          <div class="group/item">
            <img class="theImage" data-src="https://static.scdn.st/thumbs/clip2.png" src="/images/placeholder.svg"/>
            <div class="mt-2">
              <p class="truncate theName">Demo Clip Two.mp4</p>
              <a href="/f/1TsdFQHiedP90" target="_blank"></a>
            </div>
          </div>
        </body></html>
        """

        class _FakeClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def get(self, url):
                return httpx.Response(403, text="<html><title>Just a moment...</title></html>", request=httpx.Request("GET", url))

        async def run():
            with (
                mock.patch.object(scraper, "HAS_SCRAPLING", True),
                mock.patch.object(scraper, "scrapling_fetch_html", return_value=(200, "https://bunkr.cr/a/zGfQScmN?page=1", album_html)) as sc_mock,
                mock.patch("scraper.httpx.AsyncClient", _FakeClient),
                mock.patch("scraper.asyncio.sleep", return_value=None),
            ):
                items = await scraper.fetch_bunkr_album("bunkr.cr", "zGfQScmN")
                sc_mock.assert_called_once()
                self.assertEqual(len(items), 2)
                self.assertEqual(items[0]["bunkr_f_url"], "https://bunkr.cr/f/GNEtZbuqWiQmk")
                self.assertEqual(items[0]["name"], "Demo_Clip_One_-_1080p.MP4")
                self.assertEqual(items[1]["thumbnail"], "https://static.scdn.st/thumbs/clip2.png")

                vids = scraper.extract_video_urls("bunkr.cr", items)
                self.assertEqual(len(vids), 2)

        asyncio.run(run())

    def test_resolve_bunkr_direct_url_uses_dynamic_sign_url_and_scdn_st(self):
        file_html = r"""
        <html>
          <body><h1 class="text-subs font-semibold">Clip Title.MP4</h1></body>
          <script>
            var jsCDN = "https:\/\/psu.scdn.st\/storage\/media\/video-id.MP4";
            var signUrl = "https://sign-1sze5u7f.cdn.cr/sign";
          </script>
        </html>
        """
        seen = []

        def handler(req: httpx.Request) -> httpx.Response:
            seen.append((req.method, str(req.url), dict(req.headers)))
            if str(req.url).startswith("https://bunkr.cr/f/"):
                return httpx.Response(200, text=file_html)
            if req.url.host == "glb-apisign.cdn.cr":
                return httpx.Response(403, text="Forbidden")
            if req.url.host == "sign-1sze5u7f.cdn.cr":
                return httpx.Response(200, json={"token": "tok123", "ex": 1798553027})
            if req.url.host == "psu.scdn.st":
                return httpx.Response(
                    206,
                    headers={"Content-Range": "bytes 0-1024/10485760", "Content-Type": "video/mp4"},
                    content=b"x" * 1025,
                )
            return httpx.Response(404)

        async def run():
            transport = httpx.MockTransport(handler)
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                info = await scraper.resolve_media_stream_info(
                    "bunkr.cr",
                    {"id": "1TsdFQHiedP90", "service": "bunkr", "bunkr_f_url": "https://bunkr.cr/f/1TsdFQHiedP90", "name": "demo.mp4"},
                    client=client,
                )
            self.assertEqual(info["status"], "ok")
            self.assertEqual(info["file_size"], 10485760)
            self.assertEqual(info["url"], "https://psu.scdn.st/storage/media/video-id.MP4?token=tok123&ex=1798553027")
            self.assertEqual(info["headers"]["Referer"], scraper.BUNKR_DL_REFERER)
            self.assertEqual(info["headers"]["Origin"], "https://bunkr.cr")
            # Dynamic signUrl succeeded first, so dead glb-apisign.cdn.cr was never needed
            self.assertFalse(any("glb-apisign.cdn.cr" in u for _, u, _ in seen))

        asyncio.run(run())

    def test_resolve_bunkr_direct_url_api_fallback_tries_next_sign_api(self):
        file_html = """
        <html>
          <head><title>Fallback Clip.mp4</title></head>
          <body>
            <a href="https://dl.bunkr.cr/file/63635333">Download</a>
            <script>var signUrl = "https://sign-dead.cdn.cr/sign";</script>
          </body>
        </html>
        """

        def handler(req: httpx.Request) -> httpx.Response:
            if str(req.url).startswith("https://bunkr.cr/f/"):
                return httpx.Response(200, text=file_html)
            if str(req.url) == "https://dl.bunkr.cr/api/_001_v2":
                return httpx.Response(
                    200,
                    json={
                        "mediafiles": "https://c6no4-b.cdn.cr",
                        "path": "/storage/media/fallback.mp4",
                        "original": "Fallback Clip.mp4",
                    },
                )
            if req.url.host == "sign-dead.cdn.cr":
                return httpx.Response(403, text="Forbidden")
            if req.url.host == "glb-apisign.cdn.cr":
                return httpx.Response(200, json={"token": "bak999", "ex": 1799999999})
            return httpx.Response(404)

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
                direct_url, name = await scraper.resolve_bunkr_direct_url(
                    "https://bunkr.cr/f/GNEtZbuqWiQmk",
                    scraper.get_headers("bunkr.cr"),
                    client=client,
                )
            self.assertEqual(
                direct_url,
                "https://c6no4-b.cdn.cr/storage/media/fallback.mp4?token=bak999&ex=1799999999",
            )
            self.assertEqual(name, "Fallback_Clip.mp4")

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
