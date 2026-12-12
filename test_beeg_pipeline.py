import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

import beeg_scraper
import bot
import scraper


class TestBeegPipeline(unittest.TestCase):
    def test_url_parsing(self):
        cases = [
            (
                "https://beeg.com/AnnyWalker",
                ("beeg.com", "beeg", "AnnyWalker", None),
            ),
            (
                "https://beeg.com/AnnyWalker/blonde",
                ("beeg.com", "beeg", "AnnyWalker/blonde", None),
            ),
            (
                "https://beeg.com/tag/blonde",
                ("beeg.com", "beeg", "blonde", None),
            ),
            (
                "https://beeg.com/",
                ("beeg.com", "beeg", "index", None),
            ),
            (
                "https://beeg.com/-0607475819055914",
                ("beeg.com", "beeg", "video", "607475819055914"),
            ),
            (
                "https://beeg.com/AnnyWalker/-0607475819055914?t=4-861",
                ("beeg.com", "beeg", "AnnyWalker", "607475819055914"),
            ),
            (
                "https://beeg.com/video/607475819055914",
                ("beeg.com", "beeg", "video", "607475819055914"),
            ),
        ]
        for url, expected in cases:
            self.assertEqual(beeg_scraper.parse_beeg_url(url), expected)
            self.assertEqual(scraper.parse_media_url(url), expected)

        direct = scraper.parse_media_url("https://video.beeg.com/key=abc/media=hls4A/1080p/607475819055914.mp4.m3u8")
        self.assertEqual(direct[1], "direct")

    def test_fetch_listing_paginates_and_extracts_metadata(self):
        requests_seen = []

        def make_entry(fid: str, title: str, dur: int = 300):
            return {
                "file": {
                    "id": int(fid),
                    "fl_duration": dur,
                    "data": [{"cd_column": "sf_name", "cd_value": title}],
                },
                "fc_facts": [{"fc_thumbs": [2], "id": 100}],
                "tags": [{"tg_name": "Anny Walker", "is_owner": True, "is_person": True}],
            }

        page1 = [make_entry(str(100000 + i), f"Anny Clip {i}") for i in range(24)]
        page2 = [make_entry("200001", "Anny Final Clip", dur=600)]

        def handler(req: httpx.Request) -> httpx.Response:
            requests_seen.append((req.url.path, dict(req.url.params)))
            if req.url.path == "/tag/videos/annywalker":
                off = int(req.url.params.get("offset", "0"))
                if off == 0:
                    return httpx.Response(200, json=page1)
                if off == 24:
                    return httpx.Response(200, json=page2)
                return httpx.Response(200, json=[])
            return httpx.Response(404, text="Not Found")

        transport = httpx.MockTransport(handler)

        async def run():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await beeg_scraper.fetch_beeg_all_posts(
                    "https://beeg.com/AnnyWalker", client=client
                )

        items = asyncio.run(run())
        self.assertEqual(len(items), 25)
        self.assertEqual(items[0]["title"], "Anny Clip 0")
        self.assertEqual(items[0]["actors"], ["Anny Walker"])
        self.assertEqual(items[0]["thumbnail"], "https://thumbs.externulls.com/videos/100000/2.jpg")
        self.assertEqual(items[-1]["id"], "200001")
        self.assertEqual(items[-1]["url"], "https://beeg.com/-0200001")
        self.assertEqual(requests_seen, [
            ("/tag/videos/annywalker", {"offset": "0", "limit": "24"}),
            ("/tag/videos/annywalker", {"offset": "24", "limit": "24"}),
        ])

    def test_select_best_hls_variant_prefers_h264_and_respects_size_limit(self):
        master = """#EXTM3U
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=2500000,BANDWIDTH=3500000,RESOLUTION=1280x720,CODECS="avc1.640020,mp4a.40.2"
/key=k720/media=hls4A/720p/123.mp4.m3u8
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=6000000,BANDWIDTH=8000000,RESOLUTION=1920x1080,CODECS="avc1.64002A,mp4a.40.2"
/key=k1080/media=hls4A/1080p/123.mp4.m3u8
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=4200000,BANDWIDTH=6000000,RESOLUTION=1920x1080,CODECS="av01.0.09M.08,mp4a.40.2"
/key=kav1/media=hls4A/av1_1080p/123.mp4.m3u8
"""
        # Short clip: picks 1080p H.264 over AV1 1080p
        chosen_1080 = beeg_scraper._select_best_hls_variant(master, duration_s=600)
        self.assertIn("/1080p/123.mp4.m3u8", chosen_1080)

        # Very long clip where 1080p (6 Mbps * 3600s / 8 = ~2.7 GB) > 1900 MB: steps down to 720p (~1.125 GB)
        chosen_720 = beeg_scraper._select_best_hls_variant(master, duration_s=3600)
        self.assertIn("/720p/123.mp4.m3u8", chosen_720)

    def test_resolve_media_stream_info_and_download_video_beeg(self):
        master_m3u8 = """#EXTM3U
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=2000000,BANDWIDTH=3000000,RESOLUTION=1280x720,CODECS="avc1.640020,mp4a.40.2"
/key=abc/media=hls4A/720p/607475819055914.mp4.m3u8
"""
        facts_json = {
            "file": {
                "id": 607475819055914,
                "fl_duration": 300,
                "data": [{"cd_column": "sf_name", "cd_value": "Beeg Test Scene"}],
            },
            "fc_facts": [{"fc_thumbs": [0]}],
            "tags": [{"tg_name": "Anny Walker", "is_owner": True}],
        }

        def handler(req: httpx.Request) -> httpx.Response:
            u = str(req.url)
            if u.endswith("/facts/file/607475819055914"):
                return httpx.Response(200, json=facts_json)
            if u.endswith("/video/play_url/607475819055914"):
                return httpx.Response(200, text="key=master/media=hls4A/_TPL_/607475819055914.mp4.m3u8")
            if u == "https://video.beeg.com/key=master/media=hls4A/_TPL_/607475819055914.mp4.m3u8":
                return httpx.Response(200, text=master_m3u8)
            return httpx.Response(404, text="Not Found")

        transport = httpx.MockTransport(handler)
        vid = {
            "id": "607475819055914",
            "service": "beeg",
            "name": "Beeg_Test_Scene.mp4",
            "url": "https://beeg.com/-0607475819055914",
        }

        async def run_stream_check():
            async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                return await scraper.resolve_media_stream_info("beeg.com", vid, client=client)

        stream_info = asyncio.run(run_stream_check())
        self.assertEqual(stream_info["status"], "error_html")
        self.assertIn("HLS", stream_info["error"])
        self.assertEqual(
            vid["url"],
            "https://video.beeg.com/key=abc/media=hls4A/720p/607475819055914.mp4.m3u8",
        )

        # Verify download_video hands the resolved m3u8 URL cleanly to yt-dlp
        ydl_calls = []

        class FakeYDL:
            def __init__(self, opts):
                self.opts = opts

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def download(self, urls):
                ydl_calls.append((urls, self.opts))
                Path(self.opts["outtmpl"]).write_bytes(b"0" * 10000)

        with tempfile.TemporaryDirectory() as tmpdir:
            vid_dl = {
                "id": "607475819055914",
                "service": "beeg",
                "name": "Beeg_Test_Scene.mp4",
                "url": "https://beeg.com/-0607475819055914",
            }

            async def run_dl():
                async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
                    with (
                        mock.patch.object(scraper, "HAS_YTDLP", True),
                        mock.patch.object(scraper.yt_dlp, "YoutubeDL", FakeYDL),
                    ):
                        return await scraper.download_video("beeg.com", vid_dl, Path(tmpdir), client=client)

            ok = asyncio.run(run_dl())
            self.assertTrue(ok)
            self.assertEqual(len(ydl_calls), 1)
            self.assertEqual(
                ydl_calls[0][0],
                ["https://video.beeg.com/key=abc/media=hls4A/720p/607475819055914.mp4.m3u8"],
            )

    def test_bot_beeg_command_dispatches_url(self):
        dispatched = []

        async def fake_dispatch(event, url, page_range, usage):
            dispatched.append((url, page_range, usage))

        ev = type("Ev", (), {"sender_id": 101})()
        import re

        m = re.match(
            r"^/beeg(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$",
            "/beeg https://beeg.com/AnnyWalker 1-2",
        )
        self.assertIsNotNone(m)
        ev.pattern_match = m
        with mock.patch.object(bot, "_dispatch_url_command", side_effect=fake_dispatch):
            asyncio.run(bot.beeg_command_handler(ev))
        self.assertEqual(len(dispatched), 1)
        self.assertEqual(dispatched[0][0], "https://beeg.com/AnnyWalker")
        self.assertEqual(dispatched[0][1], "1-2")


if __name__ == "__main__":
    unittest.main()
