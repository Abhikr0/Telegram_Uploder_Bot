import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

import scraper


class TestPornTrexAndKVSPipeline(unittest.TestCase):
    def test_url_parsing_single_and_model_listing(self):
        dom, srv, uid, pid = scraper.parse_media_url(
            "https://www.porntrex.com/video/2654296/kendra-sunderland-first-time-dvp-and-threesome"
        )
        self.assertEqual(dom, "www.porntrex.com")
        self.assertEqual(srv, "porntrex")
        self.assertIsNotNone(pid)

        dom2, srv2, uid2, pid2 = scraper.parse_media_url(
            "https://www.porntrex.com/models/kendra-sunderland/"
        )
        self.assertEqual(dom2, "www.porntrex.com")
        self.assertEqual(srv2, "porntrex")
        self.assertEqual(uid2, "models/kendra-sunderland")
        self.assertIsNone(pid2)

    def test_extract_native_video_preserves_kvs_fallback_urls_and_clean_filename(self):
        html = """
        <html>
          <head>
            <meta property="og:title" content="kendra sunderland first time dvp and threesome"/>
            <meta property="og:image" content="//ptx.cdntrex.com/contents/videos_screenshots/2654000/2654296/preview.jpg"/>
          </head>
          <body>
            <script>
              var flashvars = {
                video_url: 'https://www.porntrex.com/get_file/24/hash480/2654000/2654296/2654296.mp4/',
                video_alt_url: 'https://www.porntrex.com/get_file/24/hash720/2654000/2654296/2654296_720p.mp4/',
                video_alt_url2: 'https://www.porntrex.com/get_file/24/hash1080/2654000/2654296/2654296_1080p.mp4/'
              };
            </script>
          </body>
        </html>
        """
        data = asyncio.run(
            scraper.extract_native_video(
                html,
                "https://www.porntrex.com/video/2654296/kendra-sunderland-first-time-dvp-and-threesome",
            )
        )
        self.assertEqual(
            data["url"],
            "https://www.porntrex.com/get_file/24/hash1080/2654000/2654296/2654296_1080p.mp4/",
        )
        self.assertEqual(
            data["fallback_urls"],
            [
                "https://www.porntrex.com/get_file/24/hash720/2654000/2654296/2654296_720p.mp4/",
                "https://www.porntrex.com/get_file/24/hash480/2654000/2654296/2654296.mp4/",
            ],
        )
        self.assertEqual(data["filename"], "kendra_sunderland_first_time_dvp_and_threesome.mp4")

    def test_stream_and_download_fall_back_when_1080p_returns_404(self):
        payload = b"0" * 12000

        def handler(req: httpx.Request) -> httpx.Response:
            u = str(req.url)
            if "2654296_1080p.mp4" in u:
                if req.url.host == "www.porntrex.com":
                    return httpx.Response(
                        302,
                        headers={"Location": "https://pcdn.cdntrex.com/porntrex/2654296_1080p.mp4?md5=a"},
                    )
                return httpx.Response(404, headers={"Content-Type": "text/html"}, text="404 Not Found")
            if "2654296_720p.mp4" in u:
                if req.url.host == "www.porntrex.com":
                    return httpx.Response(
                        302,
                        headers={"Location": "https://pcdn.cdntrex.com/porntrex/2654296_720p.mp4?md5=b"},
                    )
                return httpx.Response(
                    206,
                    headers={"Content-Range": f"bytes 0-{len(payload) - 1}/{len(payload)}", "Content-Type": "video/mp4"},
                    content=payload,
                )
            return httpx.Response(404)

        post = {
            "id": "kendra_sunderland_first_time_dvp_and_threesome",
            "service": "porntrex",
            "name": "kendra_sunderland_first_time_dvp_and_threesome.mp4",
            "title": "kendra sunderland first time dvp and threesome",
            "url": "https://www.porntrex.com/get_file/24/hash1080/2654000/2654296/2654296_1080p.mp4/",
            "fallback_urls": [
                "https://www.porntrex.com/get_file/24/hash720/2654000/2654296/2654296_720p.mp4/",
                "https://www.porntrex.com/get_file/24/hash480/2654000/2654296/2654296.mp4/",
            ],
        }
        vids = scraper.extract_video_urls("www.porntrex.com", [post])
        self.assertEqual(len(vids), 1)
        self.assertEqual(vids[0]["fallback_urls"], post["fallback_urls"])

        async def run():
            transport = httpx.MockTransport(handler)
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                info = await scraper.resolve_media_stream_info("www.porntrex.com", dict(vids[0]), client=client)
            self.assertEqual(info["status"], "ok")
            self.assertEqual(info["file_size"], len(payload))
            self.assertEqual(info["url"], "https://pcdn.cdntrex.com/porntrex/2654296_720p.mp4?md5=b")

            with tempfile.TemporaryDirectory() as tmp:
                async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                    dl_ok = await scraper.download_video(
                        "www.porntrex.com", dict(vids[0]), Path(tmp), client=client, http_connections=1
                    )
                self.assertTrue(dl_ok is True)
                out_file = Path(tmp) / f"{vids[0]['id']}_{vids[0]['name']}"
                self.assertTrue(out_file.exists())
                self.assertEqual(out_file.stat().st_size, len(payload))

        asyncio.run(run())

    def test_http_get_retries_with_ipv4_on_transport_error(self):
        calls = []

        class _PrimaryClient:
            headers = {"User-Agent": "UA"}
            follow_redirects = True
            timeout = 10

            async def get(self, url, **kwargs):
                calls.append(("primary", url))
                raise httpx.ConnectError("IPv6 drop")

        class _FallbackClient:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def get(self, url, **kwargs):
                calls.append(("ipv4", url))
                return httpx.Response(200, text="ok", request=httpx.Request("GET", url))

        async def run():
            with (
                mock.patch("scraper.httpx.AsyncHTTPTransport", return_value="v4-tp") as tp_mock,
                mock.patch("scraper.httpx.AsyncClient", return_value=_FallbackClient()) as ac_mock,
            ):
                resp = await scraper._http_get_with_ipv4_fallback(
                    _PrimaryClient(), "https://www.porntrex.com/video/2654296/demo"
                )
            self.assertEqual(resp.status_code, 200)
            tp_mock.assert_called_once_with(local_address="0.0.0.0")
            self.assertEqual(ac_mock.call_args.kwargs["transport"], "v4-tp")
            self.assertEqual(len(calls), 2)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
