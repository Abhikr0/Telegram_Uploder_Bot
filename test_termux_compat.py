import asyncio
import importlib
import inspect
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

import bot
import fasttelethon


class TestTermuxCompatibility(unittest.TestCase):
    def test_supabase_client_reuses_http_pool_between_requests(self):
        created = []
        transport = httpx.MockTransport(
            lambda req: httpx.Response(201) if req.method == "POST" else httpx.Response(
                206, headers={"Content-Range": "0-0/5"}
            )
        )
        original_client = httpx.AsyncClient

        def make_client(*args, **kwargs):
            kwargs["transport"] = transport
            client = original_client(*args, **kwargs)
            created.append(client)
            return client

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co", "test-key")
            with mock.patch("bot.httpx.AsyncClient", side_effect=make_client):
                await client.insert("media", {"id": "1"})
                self.assertEqual(await client.count("media"), 5)
            await client.close()

        asyncio.run(run())
        self.assertEqual(len(created), 1)
        self.assertTrue(created[0].is_closed)

    def test_supabase_rest_client_insert_and_count(self):
        captured = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append((request.method, str(request.url), dict(request.headers), request.content))
            if request.method == "POST":
                return httpx.Response(201)
            if request.method == "GET":
                return httpx.Response(206, headers={"Content-Range": "0-0/42"})
            return httpx.Response(404)

        transport = httpx.MockTransport(handler)
        orig_async_client = httpx.AsyncClient

        def mock_async_client(*args, **kwargs):
            kwargs["transport"] = transport
            return orig_async_client(*args, **kwargs)

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co/", "test-key")
            with mock.patch("bot.httpx.AsyncClient", side_effect=mock_async_client):
                await client.insert("media", {"id": "1", "title": "hello"})
                total = await client.count("media")
                await client.close()
            return total

        total = asyncio.run(run())
        self.assertEqual(total, 42)
        self.assertEqual(len(captured), 2)
        self.assertEqual(captured[0][0], "POST")
        self.assertEqual(captured[0][1], "https://example.supabase.co/rest/v1/media")
        self.assertEqual(captured[0][2]["apikey"], "test-key")
        self.assertEqual(captured[1][0], "GET")
        self.assertEqual(captured[1][1], "https://example.supabase.co/rest/v1/media?select=id")

    def test_supabase_rest_client_empty_table_416(self):
        transport = httpx.MockTransport(
            lambda req: httpx.Response(416, headers={"Content-Range": "*/0"})
        )
        orig_async_client = httpx.AsyncClient

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co", "test-key")
            with mock.patch(
                "bot.httpx.AsyncClient",
                side_effect=lambda *a, **kw: orig_async_client(*a, transport=transport, **kw),
            ):
                result = await client.count("media")
                await client.close()
                return result

        self.assertEqual(asyncio.run(run()), 0)

    def test_supabase_rest_client_upsert_select_delete(self):
        captured = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append((request.method, str(request.url), dict(request.headers), request.content))
            if request.method == "POST":
                return httpx.Response(201)
            if request.method == "GET":
                return httpx.Response(200, json=[{"topic_id": 47, "title": "Dainty Wilder"}])
            if request.method == "DELETE":
                return httpx.Response(204)
            return httpx.Response(404)

        transport = httpx.MockTransport(handler)
        orig_async_client = httpx.AsyncClient

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co", "test-key")
            with mock.patch(
                "bot.httpx.AsyncClient",
                side_effect=lambda *a, **kw: orig_async_client(*a, transport=transport, **kw),
            ):
                await client.upsert("forum_topics", [], on_conflict="chat_id,topic_id")
                await client.upsert(
                    "forum_topics",
                    {"chat_id": -1004425382912, "topic_id": 47, "title": "Dainty Wilder"},
                    on_conflict="chat_id,topic_id",
                    ignore_duplicates=True,
                )
                rows = await client.select("forum_topics", params={"chat_id": "eq.-1004425382912"})
                await client.delete("forum_topics", params={"chat_id": "eq.-1004425382912", "topic_id": "eq.47"})
                await client.close()
            return rows

        rows = asyncio.run(run())
        self.assertEqual(rows, [{"topic_id": 47, "title": "Dainty Wilder"}])
        self.assertEqual(len(captured), 3)
        self.assertEqual(captured[0][0], "POST")
        self.assertIn("on_conflict=chat_id", captured[0][1])
        self.assertEqual(captured[0][2]["prefer"], "resolution=ignore-duplicates,return=minimal")
        self.assertEqual(captured[1][0], "GET")
        self.assertEqual(captured[2][0], "DELETE")

    def test_forum_topics_supabase_sync_and_fallback(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            topics_file = Path(tmpdir) / "forum_topics.json"
            topics_file.write_text(
                json.dumps({
                    "-1004425382912": {
                        "8": {"id": 8, "title": "Charli O", "created_at": 1731657000},
                    }
                }),
                encoding="utf-8",
            )

            fake_sb = mock.MagicMock()
            fake_sb.upsert = mock.AsyncMock()
            fake_sb.select = mock.AsyncMock(return_value=[
                {"topic_id": 47, "title": "Dainty Wilder", "closed": False, "updated_at": "2026-11-29T00:00:00+00:00"},
                {"topic_id": 8, "title": "Charli O", "closed": False, "updated_at": "2026-11-29T00:00:00+00:00"},
            ])
            fake_sb.delete = mock.AsyncMock()

            async def run():
                with (
                    mock.patch.object(bot, "FORUM_TOPICS_FILE", topics_file),
                    mock.patch.object(bot, "supabase_client", fake_sb),
                    mock.patch.object(bot, "_supabase_topics_missing_warned", False),
                    mock.patch.object(bot.client, "get_entity", side_effect=RuntimeError("bot cannot call")),
                ):
                    synced = await bot.sync_forum_topics_to_supabase()
                    self.assertEqual(synced, 1)
                    fake_sb.upsert.assert_awaited_once()
                    self.assertTrue(fake_sb.upsert.call_args.kwargs["ignore_duplicates"])

                    # Saving a real topic updates local cache and upserts with overwrite
                    fake_sb.upsert.reset_mock()
                    await bot.save_forum_topic(-1004425382912, 47, "Dainty Wilder")
                    fake_sb.upsert.assert_awaited_once()
                    self.assertFalse(fake_sb.upsert.call_args.kwargs["ignore_duplicates"])

                    # Auto-tracking with overwrite=False skips DB call when already cached locally
                    fake_sb.upsert.reset_mock()
                    fake_sb.select.reset_mock()
                    await bot.save_forum_topic(-1004425382912, 47, "Topic #47", overwrite=False)
                    fake_sb.select.assert_not_awaited()
                    fake_sb.upsert.assert_not_awaited()

                    # Listing pulls from Supabase and caches locally
                    topics = await bot.get_forum_topics_list(-1004425382912, limit=40)
                    self.assertEqual([t["id"] for t in topics], [47, 8])

                    # Delete removes from both local JSON and Supabase
                    await bot.delete_forum_topic(-1004425382912, 47)
                    fake_sb.delete.assert_awaited_once()
                    self.assertNotIn("47", bot.load_forum_topics().get("-1004425382912", {}))

                    # On a fresh local cache, overwrite=False fetches existing Supabase title instead of clobbering
                    topics_file.unlink()
                    fake_sb.select.return_value = [
                        {"topic_id": 47, "title": "Dainty Wilder", "closed": False, "updated_at": "2026-11-29T00:00:00+00:00"}
                    ]
                    fake_sb.upsert.reset_mock()
                    await bot.save_forum_topic(-1004425382912, 47, "Topic #47", overwrite=False)
                    fake_sb.upsert.assert_not_awaited()
                    self.assertEqual(await bot.get_forum_topic_title(-1004425382912, 47), "Dainty Wilder")

                    # DB takes precedence over stale local forum_topics.json for title, list, and count
                    topics_file.write_text(
                        json.dumps({
                            "-1004425382912": {
                                "47": {"id": 47, "title": "Stale Local Title", "closed": False},
                                "999": {"id": 999, "title": "Deleted In DB", "closed": False},
                            }
                        }),
                        encoding="utf-8",
                    )
                    fake_sb.select.side_effect = None
                    fake_sb.select.return_value = [
                        {"topic_id": 47, "title": "Fresh DB Title", "closed": False, "updated_at": "2026-12-10T00:00:00+00:00"}
                    ]
                    fake_sb.count = mock.AsyncMock(return_value=1)
                    self.assertEqual(await bot.get_forum_topic_title(-1004425382912, 47), "Fresh DB Title")
                    self.assertEqual(await bot._get_forum_topics_count(), 1)
                    db_list = await bot.get_forum_topics_list(-1004425382912, limit=40)
                    self.assertEqual([t["id"] for t in db_list], [47])
                    self.assertEqual(db_list[0]["title"], "Fresh DB Title")

                    # Missing table 404 PGRST205 falls back cleanly to local forum_topics.json
                    req = httpx.Request("GET", "https://example.supabase.co/rest/v1/forum_topics")
                    resp = httpx.Response(404, request=req, text='{"code":"PGRST205"}')
                    fake_sb.select.side_effect = httpx.HTTPStatusError("not found", request=req, response=resp)
                    fallback_topics = await bot.get_forum_topics_list(-1004425382912, limit=40)
                    self.assertEqual(
                        fallback_topics,
                        [
                            {"id": 999, "title": "Deleted In DB", "closed": False},
                            {"id": 47, "title": "Fresh DB Title", "closed": False},
                        ],
                    )

            asyncio.run(run())

    def test_discover_topics_beyond_id_59_and_edits(self):
        from types import SimpleNamespace
        from telethon.tl import types

        with tempfile.TemporaryDirectory() as tmpdir:
            topics_file = Path(tmpdir) / "forum_topics.json"
            fake_sb = mock.MagicMock()
            fake_sb.upsert = mock.AsyncMock()

            async def fake_get_messages(cid, ids=None):
                id_list = list(ids or [])
                out = []
                for mid in id_list:
                    if mid in (1, 100, 300, 600, 1000, 1500):
                        out.append(SimpleNamespace(id=mid, action=None, reply_to=None))
                    elif mid == 536:
                        out.append(SimpleNamespace(
                            id=536,
                            action=types.MessageActionTopicCreate(title="Fantasybabe", icon_color=0),
                            reply_to=None,
                        ))
                    elif mid == 1489:
                        out.append(SimpleNamespace(
                            id=1489,
                            action=types.MessageActionTopicCreate(title="Old Name", icon_color=0),
                            reply_to=None,
                        ))
                    elif mid == 1495:
                        out.append(SimpleNamespace(
                            id=1495,
                            action=types.MessageActionTopicEdit(title="Sweet Fantassy", closed=False),
                            reply_to=SimpleNamespace(forum_topic=True, reply_to_top_id=1489, reply_to_msg_id=1489),
                        ))
                    else:
                        out.append(None)
                return out

            async def run():
                with (
                    mock.patch.object(bot, "FORUM_TOPICS_FILE", topics_file),
                    mock.patch.object(bot, "supabase_client", fake_sb),
                    mock.patch.object(bot, "_supabase_topics_missing_warned", False),
                    mock.patch.object(bot.client, "get_messages", side_effect=fake_get_messages),
                ):
                    discovered = await bot.discover_topics_from_chat(-1004425382912)
                    self.assertEqual(
                        discovered,
                        [
                            {"id": 1489, "title": "Sweet Fantassy", "closed": False},
                            {"id": 536, "title": "Fantasybabe", "closed": False},
                        ],
                    )
                    fake_sb.upsert.assert_awaited_once()
                    upserted_rows = fake_sb.upsert.call_args.args[1]
                    self.assertEqual({r["topic_id"]: r["title"] for r in upserted_rows}, {1489: "Sweet Fantassy", 536: "Fantasybabe"})

            asyncio.run(run())

    def test_fasttelethon_accepts_connection_count(self):
        for fn in (fasttelethon.upload_file, fasttelethon.upload_stream, fasttelethon.upload_http_stream):
            sig = inspect.signature(fn)
            self.assertIn("connection_count", sig.parameters)

    def test_termux_env_defaults(self):
        env_patch = {
            "TERMUX_VERSION": "0.118.0",
            "ENABLE_STREAM_UPLOAD": "",
            "STREAM_CONCURRENCY": "",
            "DOWNLOAD_CONCURRENCY": "",
            "MTPROTO_CONNECTIONS": "",
            "STREAM_PROBE_BYTES": "",
        }
        clean_env = {k: v for k, v in os.environ.items() if k not in env_patch}
        clean_env["TERMUX_VERSION"] = "0.118.0"
        with mock.patch.dict(os.environ, clean_env, clear=True):
            with mock.patch("dotenv.load_dotenv"):
                reloaded = importlib.reload(bot)
                self.assertTrue(reloaded.IS_TERMUX)
                self.assertFalse(reloaded.ENABLE_STREAM_UPLOAD)
                self.assertEqual(reloaded.STREAM_CONCURRENCY, 1)
                self.assertEqual(reloaded.DOWNLOAD_CONCURRENCY, 2)
                self.assertEqual(reloaded.MTPROTO_CONNECTIONS, 2)
                self.assertEqual(reloaded.STREAM_PROBE_BYTES, 6 * 1024 * 1024)
        # Restore desktop defaults after test
        importlib.reload(bot)


if __name__ == "__main__":
    unittest.main()
