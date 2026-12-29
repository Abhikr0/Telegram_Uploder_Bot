import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from telethon.extensions import html as tl_html

import bot


class _DummyCallbackEvent:
    def __init__(self, data: bytes, sender_id: int = 101, sender=None):
        self.data = data
        self.sender_id = sender_id
        self.sender = sender
        self.calls = []
        self.answers = []

    async def get_sender(self):
        return self.sender

    async def edit(self, text, **kwargs):
        self.calls.append(("edit", text, kwargs))
        return _DummyMessage()

    async def respond(self, text, **kwargs):
        self.calls.append(("respond", text, kwargs))
        return _DummyMessage()

    async def answer(self, text="", alert=False):
        self.answers.append((text, alert))


class _DummyMessage:
    id = 42

    def __init__(self):
        self.edits = []

    async def edit(self, text, **kwargs):
        self.edits.append((text, kwargs))
        return self


class _DummyNewMessageEvent:
    def __init__(self, text: str, sender_id: int = 101, is_group: bool = False, chat_id: int = 101, sender=None):
        self.text = text
        self.sender_id = sender_id
        self.is_group = is_group
        self.chat_id = chat_id
        self.sender = sender
        self.id = 77
        self.responses = []

    async def get_sender(self):
        return self.sender

    async def respond(self, text, **kwargs):
        self.responses.append((text, kwargs))
        return _DummyMessage()


def _assert_valid_ui(testcase: unittest.TestCase, text: str, buttons=None):
    parsed_text, _ = tl_html.parse(text)
    testcase.assertTrue(len(parsed_text.strip()) > 0)
    if not buttons:
        return
    for row in buttons:
        items = row if isinstance(row, list) else [row]
        testcase.assertLessEqual(len(items), 4)
        for btn in items:
            raw = btn.button if hasattr(btn, "button") else btn
            testcase.assertTrue(len(raw.text) > 0)
            btn_type = getattr(raw, "type", raw)
            if getattr(btn_type, "data", None) is not None:
                testcase.assertLessEqual(len(btn_type.data), 64)
            elif getattr(btn_type, "url", None) is not None:
                testcase.assertTrue(btn_type.url.startswith("https://"))


class _FakeSupabaseQueueDB:
    """In-memory PostgREST simulator for download_queue tests."""

    def __init__(self):
        self.rows: dict[str, dict] = {}
        self.fail_pgrst205 = False

    def _raise_if_missing(self):
        if self.fail_pgrst205:
            import httpx
            req = httpx.Request("GET", "https://example.supabase.co/rest/v1/download_queue")
            resp = httpx.Response(404, text='{"code":"PGRST205","message":"Could not find the table"}', request=req)
            raise httpx.HTTPStatusError("Missing table", request=req, response=resp)

    def _matches(self, row: dict, params: dict | None) -> bool:
        if not params:
            return True
        for k, v in params.items():
            if k in ("order", "select", "limit", "on_conflict"):
                continue
            val = row.get(k)
            if isinstance(v, str) and v.startswith("eq."):
                if str(val) != v[3:]:
                    return False
            elif isinstance(v, str) and v.startswith("in.(") and v.endswith(")"):
                allowed = [p.strip() for p in v[4:-1].split(",")]
                if str(val) not in allowed:
                    return False
        return True

    async def select(self, table: str, params: dict | None = None) -> list[dict]:
        self._raise_if_missing()
        matched = [dict(r) for r in self.rows.values() if self._matches(r, params)]
        if params and "order" in params and "position" in params["order"]:
            matched.sort(key=lambda r: (int(r.get("position") or 0), str(r.get("queued_at") or "")))
        return matched

    async def upsert(self, table: str, rows: dict | list[dict], on_conflict: str, ignore_duplicates: bool = False) -> None:
        self._raise_if_missing()
        items = rows if isinstance(rows, list) else [rows]
        for row in items:
            tid = str(row["task_id"])
            if ignore_duplicates and tid in self.rows:
                continue
            self.rows[tid] = dict(row)

    async def delete(self, table: str, params: dict) -> None:
        self._raise_if_missing()
        to_del = [tid for tid, row in self.rows.items() if self._matches(row, params)]
        for tid in to_del:
            del self.rows[tid]

    async def update(self, table: str, params: dict, values: dict) -> None:
        self._raise_if_missing()
        for row in self.rows.values():
            if self._matches(row, params):
                row.update(values)


class TestBotUI(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_supabase = bot.supabase_client
        self._orig_queue_file = bot.DOWNLOAD_QUEUE_FILE
        bot.supabase_client = None
        bot.DOWNLOAD_QUEUE_FILE = Path(self._tmpdir.name) / "download_queue.json"
        bot.USER_STATES.clear()
        bot.RUNNING_TASKS.clear()
        bot.ACTIVE_TASKS.clear()
        bot.DB_ACTIVE_TASKS.clear()
        bot._RECENTLY_FINISHED_TASKS.clear()
        bot.TASK_QUEUE.clear()
        bot.LAST_TASK_INFO.clear()
        bot.ADMIN_NAMES_CACHE.clear()
        bot.ACTIVE_USERS.clear()
        bot._reset_supabase_queue_warning()

    def tearDown(self):
        bot.supabase_client = self._orig_supabase
        bot.DOWNLOAD_QUEUE_FILE = self._orig_queue_file
        bot.USER_STATES.clear()
        bot.RUNNING_TASKS.clear()
        bot.ACTIVE_TASKS.clear()
        bot.DB_ACTIVE_TASKS.clear()
        bot._RECENTLY_FINISHED_TASKS.clear()
        bot.TASK_QUEUE.clear()
        bot.LAST_TASK_INFO.clear()
        bot.ADMIN_NAMES_CACHE.clear()
        bot.ACTIVE_USERS.clear()
        bot._reset_supabase_queue_warning()
        self._tmpdir.cleanup()

    def test_start_menu_restored_design(self):
        ev = _DummyNewMessageEvent("/start", sender_id=101)

        async def run():
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "STORAGE_CHANNELS", [-1001234567890]),
                mock.patch.object(bot, "STORAGE_CHANNEL_ID", -1001234567890),
                mock.patch.object(bot, "_get_supabase_media_count", return_value="42"),
                mock.patch.object(bot, "load_forum_topics", return_value={"-1001234567890": {"8": {"id": 8}}}),
            ):
                await bot.start_handler(ev)

                bot.ACTIVE_TASKS["t_start"] = {
                    "task_id": "t_start",
                    "task": None,
                    "user_id": 101,
                    "admin": "Abhishek",
                    "url": "https://bunkr.cr/a/start-demo",
                    "stage": "running",
                    "state": {
                        "total": 4,
                        "downloaded": 2,
                        "uploaded": 1,
                        "skipped": 0,
                        "failed": 0,
                        "active_downloads": {},
                        "active_uploads": {"clip2.mp4": "50%"},
                    },
                    "pending_items": {2: "clip3.mp4", 3: "clip4.mp4"},
                    "upload_queue": None,
                }
                ev_busy = _DummyNewMessageEvent("/start", sender_id=101)
                await bot.start_handler(ev_busy)
                return ev_busy

        ev_busy = asyncio.run(run())
        self.assertEqual(len(ev.responses), 1)
        text, kw = ev.responses[0]
        _assert_valid_ui(self, text, kw["buttons"])
        self.assertIn("Ultimate Media Downloader", text)
        self.assertNotIn("Supported Sources", text)
        self.assertIn("Videos Uploaded:</b> <code>42</code>", text)
        self.assertIn("Saved Topics:</b> <code>1</code>", text)
        self.assertIn("Active Tasks:</b> <code>0</code>", text)
        self.assertIn("Upcoming Queue:</b> <code>0</code>", text)
        labels = [b.text for row in kw["buttons"] for b in row]
        self.assertIn("🚀 New Download", labels)
        self.assertIn("👥 Active (0) · Queue (0)", labels)
        self.assertIn("📊 Storage Stats", labels)
        self.assertIn("📋 Queue (0)", labels)
        self.assertIn("📜 Logs", labels)
        self.assertIn("🧹 Clear Temp", labels)
        self.assertIn("🔄 Refresh", labels)
        self.assertIn("🔁 Restart Bot", labels)
        self.assertIn("❓ Help Guide", labels)
        self.assertIn("📂 View Storage Channel", labels)

        busy_text, busy_kw = ev_busy.responses[0]
        _assert_valid_ui(self, busy_text, busy_kw["buttons"])
        self.assertIn("Busy (1 active)", busy_text)
        self.assertIn("Current Running Task(s):", busy_text)
        self.assertIn("Started by:", busy_text)
        self.assertIn("Abhishek", busy_text)
        self.assertIn("25.0%", busy_text)
        self.assertIn("Left:</b> <code>3</code>", busy_text)
        self.assertIn("Waiting:</b> <code>2</code>", busy_text)

    def test_stats_and_help_views_render_clean_html(self):
        async def run():
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "_get_supabase_media_count", return_value="12"),
            ):
                ev_stats = _DummyNewMessageEvent("/stats", sender_id=101)
                await bot.stats_command_handler(ev_stats)
                self.assertEqual(len(ev_stats.responses), 1)
                _assert_valid_ui(self, ev_stats.responses[0][0], ev_stats.responses[0][1]["buttons"])
                self.assertIn("Uploader & Storage Overview", ev_stats.responses[0][0])

                ev_help = _DummyNewMessageEvent("/help", sender_id=101)
                await bot.help_command_handler(ev_help)
                self.assertEqual(len(ev_help.responses), 1)
                _assert_valid_ui(self, ev_help.responses[0][0])
                self.assertIn("/download", ev_help.responses[0][0])
                self.assertIn("/viralchut", ev_help.responses[0][0])

        asyncio.run(run())

    def test_progress_bar_formatting(self):
        bar_mid = bot.get_progress_bar(50 * 1024 * 1024, 100 * 1024 * 1024)
        self.assertIn("🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜", bar_mid)
        self.assertIn("50.0%", bar_mid)
        bar_unknown = bot.get_progress_bar(10 * 1024 * 1024, 0)
        self.assertIn("10.0 MB", bar_unknown)

    def test_direct_url_pasting_single_and_collection_and_html_escape(self):
        ev_single = _DummyNewMessageEvent("https://pimpbunny.com/videos/test-clip/")
        ev_col = _DummyNewMessageEvent("https://bunkr.cr/a/album123?x=1&y=<tag>")

        async def run():
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "STORAGE_CHANNELS", [-1001234567890]),
                mock.patch.object(bot, "STORAGE_CHANNEL_ID", -1001234567890),
            ):
                await bot.message_handler(ev_single)
                self.assertEqual(len(ev_single.responses), 1)
                text_s, kw_s = ev_single.responses[0]
                _assert_valid_ui(self, text_s, kw_s["buttons"])
                self.assertIn("Single Media Detected!", text_s)
                labels_s = [b.text for row in kw_s["buttons"] for b in row]
                self.assertEqual(labels_s, ["🚀 Download Now", "🧵 Topic Options", "📍 Custom Channel", "❌ Cancel"])

                # Pasting a new URL while an earlier menu prompt is open should start the new URL flow
                bot.USER_STATES[101] = {"url": "https://bunkr.cr/a/old", "state": "WAITING_RANGE"}
                ev_override = _DummyNewMessageEvent("https://bunkr.cr/a/zGfQScmN")
                await bot.message_handler(ev_override)
                self.assertEqual(len(ev_override.responses), 1)
                self.assertIn("Album/Profile Detected!", ev_override.responses[0][0])
                self.assertEqual(bot.USER_STATES[101]["url"], "https://bunkr.cr/a/zGfQScmN")

                bot.USER_STATES.clear()
                await bot.message_handler(ev_col)
                self.assertEqual(len(ev_col.responses), 1)
                text_c, kw_c = ev_col.responses[0]
                _assert_valid_ui(self, text_c, kw_c["buttons"])
                self.assertIn("Album/Profile Detected!", text_c)
                labels_c = [b.text for row in kw_c["buttons"] for b in row]
                self.assertEqual(
                    labels_c,
                    ["📋 Browse & Select Files", "📄 All Pages / Videos", "🔢 Custom Range", "❌ Cancel"],
                )

        asyncio.run(run())

    def test_callback_navigation_and_topic_picker_limits(self):
        async def run():
            long_title = "🔥 " + ("Very Long Topic Name " * 3)
            topics = [{"id": 88, "title": long_title, "closed": False}]

            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "STORAGE_CHANNELS", [-1001234567890]),
                mock.patch.object(bot, "STORAGE_CHANNEL_ID", -1001234567890),
                mock.patch.object(bot, "get_chat_title_cached", return_value="Forum Group"),
                mock.patch.object(bot, "is_forum_chat", return_value=True),
                mock.patch.object(bot, "get_forum_topics_list", return_value=topics),
            ):
                ev1 = _DummyCallbackEvent(b"new_download")
                await bot.callback_handler(ev1)
                self.assertEqual(bot.USER_STATES[101]["state"], "WAITING_URL")
                self.assertEqual(ev1.calls[0][0], "respond")
                _assert_valid_ui(self, ev1.calls[0][1], ev1.calls[0][2]["buttons"])

                bot.USER_STATES[101] = {"url": "https://bunkr.cr/a/abc", "dest": -1001234567890}
                ev2 = _DummyCallbackEvent(b"topic_existing_0")
                await bot.callback_handler(ev2)
                text2, kw2 = ev2.calls[0][1], ev2.calls[0][2]
                _assert_valid_ui(self, text2, kw2["buttons"])
                first_btn = kw2["buttons"][0][0]
                first_data = getattr(getattr(first_btn, "type", first_btn), "data", None)
                self.assertEqual(first_data, b"top_pick:88")

                ev_dest = _DummyCallbackEvent(b"quick_choose_dest")
                await bot.callback_handler(ev_dest)
                self.assertEqual(bot.USER_STATES[101]["state"], "WAITING_CHANNEL")
                self.assertIn("Step 3: Choose Destination", ev_dest.calls[0][1])
                _assert_valid_ui(self, ev_dest.calls[0][1], ev_dest.calls[0][2]["buttons"])

                bot.USER_STATES[101] = {"state": "WAITING_URL"}
                ev5 = _DummyCallbackEvent(b"cancel_flow")
                await bot.callback_handler(ev5)
                self.assertNotIn(101, bot.USER_STATES)
                _assert_valid_ui(self, ev5.calls[0][1])

        asyncio.run(run())

    def test_set_bot_commands_restored_menu(self):
        captured = {}

        async def fake_client_call(req):
            captured["commands"] = req.commands

        async def run():
            with mock.patch.object(bot, "client", side_effect=fake_client_call):
                await bot.set_bot_commands()

        asyncio.run(run())
        names = [c.command for c in captured["commands"]]
        self.assertEqual(
            names,
            [
                "start", "download", "crawl", "newtopic", "addtopic", "deltopic",
                "topics", "id", "xmovies", "uxseries", "hdmaal", "pimpbunny", "beeg", "hqporner",
                "pornhub", "gofile", "viralchut", "bunkr", "status", "queue", "stats", "logs", "help",
            ],
        )

    def test_status_shows_active_tasks_admin_left_and_queue(self):
        async def run():
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "_get_supabase_media_count", return_value="15"),
            ):
                # Idle /status
                ev_idle = _DummyNewMessageEvent("/status", sender_id=101)
                await bot.status_command_handler(ev_idle)
                self.assertEqual(len(ev_idle.responses), 1)
                idle_text, idle_kw = ev_idle.responses[0]
                _assert_valid_ui(self, idle_text, idle_kw["buttons"])
                self.assertIn("Active Tasks:</b> <code>0</code>", idle_text)
                self.assertIn("Upcoming Queue:</b> <code>0</code>", idle_text)
                self.assertIn("Items Left (Active):</b> <code>0</code>  ·  <b>Waiting:</b> <code>0</code>", idle_text)

                # Active tasks by two different admins (one transferring with ratios + upload queue, one scanning)
                q = asyncio.Queue()
                await q.put(("buffered", "path"))
                bot.ACTIVE_TASKS["t1"] = {
                    "task_id": "t1",
                    "task": None,
                    "user_id": 101,
                    "admin": "Abhishek (@abhikr)",
                    "url": "https://bunkr.cr/a/sample-album",
                    "stage": "running",
                    "state": {
                        "total": 6,
                        "downloaded": 3,
                        "uploaded": 1,
                        "skipped": 0,
                        "failed": 0,
                        "active_downloads": {"clip2.mp4": "50%"},
                        "active_uploads": {"clip3.mp4": "80%"},
                        "active_dl_ratios": {"clip2.mp4": 0.5},
                        "active_up_ratios": {"clip3.mp4": 0.8},
                    },
                    "pending_items": {4: "clip4.mp4", 5: "clip5.mp4"},
                    "upload_queue": q,
                }
                bot.ACTIVE_TASKS["t2"] = {
                    "task_id": "t2",
                    "task": None,
                    "user_id": 202,
                    "admin": "202",
                    "url": "https://pimpbunny.com/models/demo/",
                    "stage": "scanning",
                    "state": None,
                    "pending_items": None,
                    "upload_queue": None,
                }
                bot.TASK_QUEUE.append({
                    "queue_id": "q111",
                    "user_id": 202,
                    "admin": "202",
                    "url": "https://viralchut.com/queued-clip/",
                    "page_range": "1-2",
                    "dest": -1001234567890,
                    "dest_name": "Archive",
                    "selected_videos": None,
                    "topic_id": None,
                    "topic_title": None,
                })

                ev_active = _DummyNewMessageEvent("/status", sender_id=101)
                await bot.status_command_handler(ev_active)
                active_text, active_kw = ev_active.responses[0]
                _assert_valid_ui(self, active_text, active_kw["buttons"])
                self.assertIn("Active Tasks:</b> <code>2</code>", active_text)
                self.assertIn("Upcoming Queue:</b> <code>1</code>", active_text)
                self.assertIn("Items Left (Active):</b> <code>5</code>  ·  <b>Waiting:</b> <code>3</code>", active_text)
                self.assertIn("Started by:</b>", active_text)
                self.assertIn("Current File:</b> <code>clip3.mp4, clip2.mp4</code>", active_text)
                self.assertIn("Admins:</b>", active_text)
                self.assertIn("Abhishek (@abhikr)", active_text)
                self.assertIn("<code>101</code>", active_text)
                self.assertIn("<code>202</code>", active_text)
                self.assertIn("34.2%", active_text)
                self.assertIn("1/6 done", active_text)
                self.assertIn("Left:</b> <code>5</code>", active_text)
                self.assertIn("<b>Active:</b> <code>2</code> (📥 1 · 🚀 1) · <b>Waiting:</b> <code>3</code> (📤 1 buffered)", active_text)
                self.assertIn("clip4.mp4", active_text)
                self.assertIn("Scanning source... (0.0%)", active_text)
                self.assertIn("Upcoming Download Queue (1):", active_text)
                self.assertIn("queued-clip", active_text)

                # Refresh callback edits in place
                ev_ref = _DummyCallbackEvent(b"status_refresh", sender_id=101)
                await bot.callback_handler(ev_ref)
                self.assertEqual(ev_ref.calls[0][0], "edit")
                _assert_valid_ui(self, ev_ref.calls[0][1], ev_ref.calls[0][2]["buttons"])

                # Admin label helper resolves sender attributes cleanly
                from types import SimpleNamespace
                sender = SimpleNamespace(first_name="Alice", last_name="Admin", username="alice")
                ev_sender = SimpleNamespace(sender=sender)
                self.assertEqual(await bot._resolve_admin_label(ev_sender, 999), "Alice Admin (@alice)")

        asyncio.run(run())

    def test_cross_admin_queue_and_auto_advance(self):
        from types import SimpleNamespace

        async def run():
            gates: dict[str, asyncio.Event] = {}
            started_order: list[tuple[int, str, str]] = []

            async def fake_download(
                event,
                url,
                page_range_str,
                target_channel_id=None,
                selected_videos=None,
                topic_id=None,
                _task_info=None,
            ):
                gate = asyncio.Event()
                gates[url] = gate
                started_order.append((event.sender_id, url, _task_info["admin"] if _task_info else ""))
                if _task_info is not None:
                    _task_info["stage"] = "running"
                    _task_info["state"] = {
                        "total": 2,
                        "downloaded": 1,
                        "uploaded": 0,
                        "skipped": 0,
                        "failed": 0,
                        "active_downloads": {},
                        "active_uploads": {"part1.mp4": "50%"},
                        "active_dl_ratios": {},
                        "active_up_ratios": {"part1.mp4": 0.5},
                    }
                try:
                    await gate.wait()
                finally:
                    if _task_info is not None:
                        bot.ACTIVE_TASKS.pop(_task_info["task_id"], None)
                    bot.RUNNING_TASKS.pop(event.sender_id, None)
                    bot._pump_task_queue()

            admin1 = SimpleNamespace(first_name="Alice", last_name="", username="alice")
            admin2 = SimpleNamespace(first_name="Bob", last_name="", username="bob")

            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "MAX_CONCURRENT_TASKS", 1),
                mock.patch.object(bot, "STORAGE_CHANNELS", [-1001234567890]),
                mock.patch.object(bot, "STORAGE_CHANNEL_ID", -1001234567890),
                mock.patch.object(bot, "get_chat_title_cached", return_value="Main Vault"),
                mock.patch.object(bot, "_get_supabase_media_count", return_value="99"),
                mock.patch.object(bot, "download_and_upload", side_effect=fake_download),
            ):
                # Admin 1 starts Task 1 immediately
                ev1 = _DummyNewMessageEvent("/download https://bunkr.cr/a/first", sender_id=101, sender=admin1)
                await bot._dispatch_url_command(ev1, "https://bunkr.cr/a/first", None, "usage")
                await asyncio.sleep(0)
                self.assertEqual(len(started_order), 1)
                self.assertEqual(len(bot.TASK_QUEUE), 0)

                # Admin 1 can still open New Download wizard while Task 1 runs
                ev_nd = _DummyCallbackEvent(b"new_download", sender_id=101, sender=admin1)
                await bot.callback_handler(ev_nd)
                self.assertEqual(bot.USER_STATES[101]["state"], "WAITING_URL")

                # Admin 2 submits Task 2 -> goes into shared queue (#1)
                ev2 = _DummyNewMessageEvent("/download https://bunkr.cr/a/second 1-3", sender_id=202, sender=admin2)
                await bot._dispatch_url_command(ev2, "https://bunkr.cr/a/second", "1-3", "usage")
                self.assertEqual(len(bot.TASK_QUEUE), 1)
                self.assertEqual(len(ev2.responses), 1)
                q_msg, q_kw = ev2.responses[0]
                _assert_valid_ui(self, q_msg, q_kw["buttons"])
                self.assertIn("Added to Download Queue (#1)", q_msg)
                self.assertIn("Bob (@bob)", q_msg)
                self.assertIn("Alice (@alice)", q_msg)
                self.assertIn("25.0%", q_msg)

                # Admin 1 submits Task 3 -> goes into shared queue (#2)
                ev3 = _DummyNewMessageEvent("/download https://bunkr.cr/a/third", sender_id=101, sender=admin1)
                await bot._dispatch_url_command(ev3, "https://bunkr.cr/a/third", None, "usage")
                self.assertEqual(len(bot.TASK_QUEUE), 2)
                self.assertIn("Added to Download Queue (#2)", ev3.responses[0][0])

                # Both admins can see Admin 1's active task + percentage + upcoming queue in /status & /queue
                st_admin2 = _DummyNewMessageEvent("/status", sender_id=202, sender=admin2)
                await bot.status_command_handler(st_admin2)
                st_text = st_admin2.responses[0][0]
                self.assertIn("Alice (@alice)", st_text)
                self.assertIn("25.0%", st_text)
                self.assertIn("Upcoming Download Queue (2):", st_text)
                self.assertIn("Bob (@bob)", st_text)

                # Completing Task 1 automatically launches Task 2 (Bob), then completing Task 2 launches Task 3
                gates["https://bunkr.cr/a/first"].set()
                await asyncio.sleep(0.02)
                self.assertEqual(len(started_order), 2)
                self.assertEqual(started_order[1][:2], (202, "https://bunkr.cr/a/second"))
                self.assertEqual(len(bot.TASK_QUEUE), 1)

                gates["https://bunkr.cr/a/second"].set()
                await asyncio.sleep(0.02)
                self.assertEqual(len(started_order), 3)
                self.assertEqual(started_order[2][:2], (101, "https://bunkr.cr/a/third"))
                self.assertEqual(len(bot.TASK_QUEUE), 0)

                gates["https://bunkr.cr/a/third"].set()
                await asyncio.sleep(0.02)
                self.assertEqual(len(bot.ACTIVE_TASKS), 0)

        asyncio.run(run())

    def test_queue_edit_reorder_range_url_and_delete(self):
        async def run():
            hold = asyncio.Event()
            holder_task = asyncio.create_task(hold.wait())
            bot.ACTIVE_TASKS["live1"] = {
                "task_id": "live1",
                "task": holder_task,
                "user_id": 101,
                "admin": "Alice (@alice)",
                "url": "https://bunkr.cr/a/running-job",
                "stage": "running",
                "state": {
                    "total": 4,
                    "downloaded": 2,
                    "uploaded": 2,
                    "skipped": 0,
                    "failed": 0,
                    "active_downloads": {},
                    "active_uploads": {},
                },
                "pending_items": {2: "c.mp4", 3: "d.mp4"},
                "upload_queue": None,
            }
            bot.TASK_QUEUE.extend([
                {
                    "queue_id": "q_one",
                    "user_id": 101,
                    "admin": "Alice (@alice)",
                    "url": "https://bunkr.cr/a/one",
                    "page_range": "1-2",
                    "dest": -1001234567890,
                    "dest_name": "Vault",
                    "selected_videos": None,
                    "topic_id": None,
                    "topic_title": None,
                },
                {
                    "queue_id": "q_two",
                    "user_id": 202,
                    "admin": "Bob (@bob)",
                    "url": "https://bunkr.cr/a/two",
                    "page_range": "3-4",
                    "dest": -1001234567890,
                    "dest_name": "Vault",
                    "selected_videos": None,
                    "topic_id": None,
                    "topic_title": None,
                },
                {
                    "queue_id": "q_three",
                    "user_id": 101,
                    "admin": "Alice (@alice)",
                    "url": "https://bunkr.cr/a/three",
                    "page_range": None,
                    "dest": -1001234567890,
                    "dest_name": "Vault",
                    "selected_videos": None,
                    "topic_id": None,
                    "topic_title": None,
                },
            ])

            try:
                with mock.patch.object(bot, "is_admin", return_value=True):
                    ev_q = _DummyNewMessageEvent("/queue", sender_id=202)
                    await bot.queue_command_handler(ev_q)
                    q_text, q_kw = ev_q.responses[0]
                    _assert_valid_ui(self, q_text, q_kw["buttons"])
                    self.assertIn("Download Queue Manager</b> (3 queued)", q_text)
                    self.assertIn("50.0%", q_text)
                    self.assertIn("Alice (@alice)", q_text)
                    self.assertIn("Bob (@bob)", q_text)

                    # Reorder q_two: up -> #1, down -> #2, top for q_three -> #1
                    await bot.callback_handler(_DummyCallbackEvent(b"q_up:q_two", sender_id=101))
                    self.assertEqual([j["queue_id"] for j in bot.TASK_QUEUE], ["q_two", "q_one", "q_three"])

                    await bot.callback_handler(_DummyCallbackEvent(b"q_down:q_two", sender_id=101))
                    self.assertEqual([j["queue_id"] for j in bot.TASK_QUEUE], ["q_one", "q_two", "q_three"])

                    await bot.callback_handler(_DummyCallbackEvent(b"q_top:q_three", sender_id=101))
                    self.assertEqual([j["queue_id"] for j in bot.TASK_QUEUE], ["q_three", "q_one", "q_two"])

                    # Edit page range of q_two
                    await bot.callback_handler(_DummyCallbackEvent(b"q_range:q_two", sender_id=101))
                    self.assertEqual(bot.USER_STATES[101]["state"], "WAITING_QUEUE_RANGE")
                    await bot.message_handler(_DummyNewMessageEvent("bad-range", sender_id=101))
                    self.assertEqual(bot.TASK_QUEUE[2]["page_range"], "3-4")
                    ev_set_r = _DummyNewMessageEvent("5-8", sender_id=101)
                    await bot.message_handler(ev_set_r)
                    self.assertEqual(bot.TASK_QUEUE[2]["page_range"], "5-8")
                    self.assertIn("Updated Queue Pages!", ev_set_r.responses[0][0])

                    # Edit URL of q_two
                    await bot.callback_handler(_DummyCallbackEvent(b"q_url:q_two", sender_id=101))
                    self.assertEqual(bot.USER_STATES[101]["state"], "WAITING_QUEUE_URL")
                    ev_set_u = _DummyNewMessageEvent("https://pimpbunny.com/videos/updated/", sender_id=101)
                    await bot.message_handler(ev_set_u)
                    self.assertEqual(bot.TASK_QUEUE[2]["url"], "https://pimpbunny.com/videos/updated/")
                    self.assertIn("Updated Queue URL!", ev_set_u.responses[0][0])

                    # Remove q_one, then clear remaining
                    await bot.callback_handler(_DummyCallbackEvent(b"q_del:q_one", sender_id=101))
                    self.assertEqual([j["queue_id"] for j in bot.TASK_QUEUE], ["q_three", "q_two"])

                    await bot.callback_handler(_DummyCallbackEvent(b"q_clear", sender_id=101))
                    self.assertEqual(len(bot.TASK_QUEUE), 0)
            finally:
                hold.set()
                await holder_task

        asyncio.run(run())

    def test_database_queue_persistence_and_cross_admin_edit(self):
        from types import SimpleNamespace

        fake_db = _FakeSupabaseQueueDB()

        async def run():
            gates: dict[str, asyncio.Event] = {}
            launched_urls: list[str] = []

            async def fake_download(
                event,
                url,
                page_range_str,
                target_channel_id=None,
                selected_videos=None,
                topic_id=None,
                _task_info=None,
            ):
                gate = asyncio.Event()
                gates[url] = gate
                launched_urls.append(url)
                if _task_info is not None:
                    _task_info["stage"] = "running"
                    _task_info["state"] = {
                        "total": 4,
                        "downloaded": 1,
                        "uploaded": 1,
                        "skipped": 0,
                        "failed": 0,
                        "active_downloads": {"movie2.mp4": "40%"},
                        "active_uploads": {"movie1.mp4": "75%"},
                        "active_dl_ratios": {"movie2.mp4": 0.4},
                        "active_up_ratios": {"movie1.mp4": 0.75},
                    }
                    _task_info["pending_items"] = {2: "movie3.mp4", 3: "movie4.mp4"}
                    await bot._sync_active_task_to_db(_task_info)
                try:
                    await gate.wait()
                finally:
                    if _task_info is not None:
                        bot._RECENTLY_FINISHED_TASKS[_task_info["task_id"]] = 9999999999.0
                        bot.ACTIVE_TASKS.pop(_task_info["task_id"], None)
                    bot.RUNNING_TASKS.pop(event.sender_id, None)
                    bot._pump_task_queue(finished_task_id=_task_info["task_id"] if _task_info else None)

            admin1 = SimpleNamespace(first_name="Alice", last_name="", username="alice")
            admin2 = SimpleNamespace(first_name="Bob", last_name="", username="bob")
            admin3 = SimpleNamespace(first_name="Cara", last_name="", username="cara")

            with (
                mock.patch.object(bot, "supabase_client", fake_db),
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "ADMIN_IDS", [101, 202, 303]),
                mock.patch.object(bot, "MAX_CONCURRENT_TASKS", 1),
                mock.patch.object(bot, "STORAGE_CHANNELS", [-1001234567890]),
                mock.patch.object(bot, "STORAGE_CHANNEL_ID", -1001234567890),
                mock.patch.object(bot, "get_chat_title_cached", return_value="Vault"),
                mock.patch.object(bot, "_get_supabase_media_count", return_value="55"),
                mock.patch.object(bot, "download_and_upload", side_effect=fake_download),
            ):
                # 1. Admin 1 starts active job, Admin 2 & Admin 3 add to DB queue
                ev1 = _DummyNewMessageEvent("/download https://bunkr.cr/a/db-active", sender_id=101, sender=admin1)
                await bot._dispatch_url_command(ev1, "https://bunkr.cr/a/db-active", None, "usage")
                await asyncio.sleep(0.01)

                ev2 = _DummyNewMessageEvent("/download https://bunkr.cr/a/db-q1 1-2", sender_id=202, sender=admin2)
                await bot._dispatch_url_command(ev2, "https://bunkr.cr/a/db-q1", "1-2", "usage")

                ev3 = _DummyNewMessageEvent("/download https://bunkr.cr/a/db-q2 3-4", sender_id=303, sender=admin3)
                await bot._dispatch_url_command(ev3, "https://bunkr.cr/a/db-q2", "3-4", "usage")

                # Verify active task + both queued jobs exist in DB with current_file & admins
                self.assertEqual(len(fake_db.rows), 3)
                active_rows = [r for r in fake_db.rows.values() if r["status"] == "running"]
                queued_rows = sorted(
                    [r for r in fake_db.rows.values() if r["status"] == "queued"],
                    key=lambda r: r["position"],
                )
                self.assertEqual(len(active_rows), 1)
                self.assertEqual(active_rows[0]["admin_label"], "Alice (@alice)")
                self.assertEqual(active_rows[0]["current_file"], "movie1.mp4, movie2.mp4")
                self.assertAlmostEqual(active_rows[0]["progress_pct"], 48.75, places=1)
                self.assertEqual([r["url"] for r in queued_rows], [
                    "https://bunkr.cr/a/db-q1",
                    "https://bunkr.cr/a/db-q2",
                ])

                # 2. Simulate another admin viewing active file + admins + queue rebuilt purely from DB
                saved_active = dict(bot.ACTIVE_TASKS)
                bot.ACTIVE_TASKS.clear()
                bot.TASK_QUEUE.clear()
                bot.ADMIN_NAMES_CACHE.clear()

                ev_status = _DummyNewMessageEvent("/status", sender_id=202, sender=admin2)
                await bot.status_command_handler(ev_status)
                st_text = ev_status.responses[0][0]
                self.assertIn("Queue DB:</b> 🟢 Supabase Synced", st_text)
                self.assertIn("Alice (@alice)", st_text)
                self.assertIn("Current File:</b> <code>movie1.mp4, movie2.mp4</code>", st_text)
                self.assertIn("48.8%", st_text)
                self.assertIn("Bob (@bob)", st_text)
                self.assertIn("Cara (@cara)", st_text)
                self.assertIn("Upcoming Download Queue (2):", st_text)

                # Restore local task handle so finishing works cleanly
                bot.ACTIVE_TASKS.update(saved_active)
                bot.DB_ACTIVE_TASKS.clear()

                # 3. Admin 3 rearranges Cara's task to #1 via DB-synced callback
                q2_id = queued_rows[1]["task_id"]
                q1_id = queued_rows[0]["task_id"]
                await bot.callback_handler(_DummyCallbackEvent(f"q_up:{q2_id}".encode(), sender_id=303, sender=admin3))
                self.assertEqual(fake_db.rows[q2_id]["position"], 1)
                self.assertEqual(fake_db.rows[q1_id]["position"], 2)

                # 4. Admin 2 edits page range & URL -> persisted to DB
                await bot.callback_handler(_DummyCallbackEvent(f"q_range:{q1_id}".encode(), sender_id=202, sender=admin2))
                await bot.message_handler(_DummyNewMessageEvent("5-9", sender_id=202, sender=admin2))
                self.assertEqual(fake_db.rows[q1_id]["page_range"], "5-9")

                await bot.callback_handler(_DummyCallbackEvent(f"q_url:{q1_id}".encode(), sender_id=202, sender=admin2))
                await bot.message_handler(_DummyNewMessageEvent("https://bunkr.cr/a/db-q1-edited", sender_id=202, sender=admin2))
                self.assertEqual(fake_db.rows[q1_id]["url"], "https://bunkr.cr/a/db-q1-edited")

                # 5. Finish active task so DB-reordered q2 launches first, then clear memory and test restart recovery
                gates["https://bunkr.cr/a/db-active"].set()
                await asyncio.sleep(0.03)
                self.assertEqual(launched_urls[1], "https://bunkr.cr/a/db-q2")

                # Finish q2 and simulate crash/reboot before q1 launches:
                # Clear in-memory active + queue, insert an interrupted 'running' row and keep queued row in DB
                bot.ACTIVE_TASKS.pop(q2_id, None)
                fake_db.rows[q2_id]["status"] = "running"
                bot.TASK_QUEUE.clear()
                bot.RUNNING_TASKS.clear()
                bot.DB_ACTIVE_TASKS.clear()
                bot._RECENTLY_FINISHED_TASKS.clear()

                count = await bot.sync_download_queue_on_startup()
                await asyncio.sleep(0.02)
                self.assertNotIn(q2_id, fake_db.rows)  # stale interrupted active row cleaned
                self.assertIn("https://bunkr.cr/a/db-q1-edited", launched_urls)
                self.assertEqual(count, 1)

                # Cleanly release gates
                for g in list(gates.values()):
                    g.set()
                await asyncio.sleep(0.02)

                # 6. Graceful fallback to local download_queue.json when PGRST205 happens
                fake_db.fail_pgrst205 = True
                ev_busy = _DummyNewMessageEvent("/download https://bunkr.cr/a/local-busy", sender_id=101, sender=admin1)
                await bot._dispatch_url_command(ev_busy, "https://bunkr.cr/a/local-busy", None, "usage")
                ev_fb = _DummyNewMessageEvent("/download https://bunkr.cr/a/local-fallback 2-3", sender_id=202, sender=admin2)
                await bot._dispatch_url_command(ev_fb, "https://bunkr.cr/a/local-fallback", "2-3", "usage")
                self.assertTrue(bot.DOWNLOAD_QUEUE_FILE.exists())
                bot.ACTIVE_TASKS.clear()
                bot.RUNNING_TASKS.clear()
                bot.TASK_QUEUE.clear()
                restored_local = await bot.sync_download_queue_on_startup()
                await asyncio.sleep(0.02)
                self.assertEqual(restored_local, 1)
                self.assertIn("https://bunkr.cr/a/local-fallback", launched_urls)
                for g in list(gates.values()):
                    g.set()
                await asyncio.sleep(0.02)

        asyncio.run(run())

    def test_group_non_url_messages_do_not_trigger_admin_error(self):
        ev = _DummyNewMessageEvent("hello everyone", sender_id=999999, is_group=True, chat_id=-1001)

        async def run():
            with mock.patch.object(bot, "check_admin_or_notify") as chk:
                await bot.message_handler(ev)
                chk.assert_not_called()

        asyncio.run(run())

    def test_outgoing_and_self_bot_messages_do_not_loop_access_restricted(self):
        async def run():
            with (
                mock.patch.object(bot, "BOT_USER_ID", 8561742733),
                mock.patch.object(bot, "load_dotenv"),
                mock.patch.dict("os.environ", {"ADMIN_IDS": '"1071616816,507168915"'}),
            ):
                # Bot itself is never treated as admin, even with ADMIN_IDS empty
                with mock.patch.dict("os.environ", {"ADMIN_IDS": ""}):
                    self.assertFalse(bot.is_admin(8561742733))

                # Outgoing message from the bot in DM (previously triggered self-reply loop)
                ev_out = _DummyNewMessageEvent("✨ Ultimate Media Downloader", sender_id=8561742733)
                ev_out.out = True
                await bot.message_handler(ev_out)
                self.assertEqual(ev_out.responses, [])

                # Event whose sender matches BOT_USER_ID even if out=False
                ev_self = _DummyNewMessageEvent("⛔ Access Restricted", sender_id=8561742733)
                await bot.message_handler(ev_self)
                await bot.start_handler(ev_self)
                self.assertEqual(ev_self.responses, [])

                # Unauthorized human user still receives a single Access Restricted notice
                ev_human = _DummyNewMessageEvent("hello", sender_id=999999)
                await bot.message_handler(ev_human)
                self.assertEqual(len(ev_human.responses), 1)
                self.assertIn("Access Restricted", ev_human.responses[0][0])

                # Configured admins pass
                self.assertTrue(bot.is_admin(1071616816))
                self.assertTrue(bot.is_admin(507168915))

        asyncio.run(run())

    def test_logs_menu_command_and_filter_callbacks(self):
        import logging
        import re

        async def run():
            orig_log_file = bot.LOG_FILE
            orig_buffer = list(bot._LOG_BUFFER)
            fake_log_file = Path(self._tmpdir.name) / "bot.log"
            fake_log_file.write_text(
                "2026-12-10 10:00:00,000 - root - INFO - Disk boot ok\n"
                "2026-12-10 10:00:01,000 - scraper - WARNING - HTTP 429 rate limited\n",
                encoding="utf-8",
            )
            bot.LOG_FILE = fake_log_file
            bot._LOG_BUFFER.clear()
            try:
                with mock.patch.object(bot, "is_admin", return_value=True):
                    # 1. Falls back to bot.log when memory buffer is empty
                    text_file, btns_file = bot._build_logs_view("ALL")
                    _assert_valid_ui(self, text_file, btns_file)
                    self.assertIn("bot.log", text_file)
                    self.assertIn("Disk boot ok", text_file)

                    # 2. Captures live logs & filters warnings/errors + escapes HTML
                    bot._LOG_BUFFER.append((logging.INFO, "2026-12-10 10:01:00 - bot - INFO - <started>"))
                    bot._LOG_BUFFER.append((logging.ERROR, "2026-12-10 10:01:05 - scraper - ERROR - HTTP 403 blocked"))

                    ev_cmd = _DummyNewMessageEvent("/logs", sender_id=101)
                    ev_cmd.pattern_match = re.match(r"^/logs(?:@\S+)?(?:\s+(warn|err|errors|all))?$", "/logs")
                    await bot.logs_command_handler(ev_cmd)
                    all_text, all_kw = ev_cmd.responses[0]
                    _assert_valid_ui(self, all_text, all_kw["buttons"])
                    self.assertIn("&lt;started&gt;", all_text)
                    self.assertIn("HTTP 403 blocked", all_text)

                    ev_warn = _DummyCallbackEvent(b"logs_view:WARN", sender_id=101)
                    await bot.callback_handler(ev_warn)
                    warn_text, warn_kw = ev_warn.calls[0][1], ev_warn.calls[0][2]
                    _assert_valid_ui(self, warn_text, warn_kw["buttons"])
                    self.assertNotIn("&lt;started&gt;", warn_text)
                    self.assertIn("HTTP 403 blocked", warn_text)

                    sent_files = []

                    async def fake_send_file(chat_id, file_path, **kwargs):
                        sent_files.append((chat_id, Path(file_path).name))

                    with mock.patch.object(bot.client, "send_file", side_effect=fake_send_file):
                        ev_dl = _DummyCallbackEvent(b"logs_file", sender_id=101)
                        ev_dl.chat_id = 101
                        await bot.callback_handler(ev_dl)
                        self.assertEqual(sent_files, [(101, "bot.log")])
            finally:
                bot.LOG_FILE = orig_log_file
                bot._LOG_BUFFER.clear()
                bot._LOG_BUFFER.extend(orig_buffer)

        asyncio.run(run())

    def test_bounded_item_runner_limits_scheduled_work_and_processes_all_items(self):
        async def run():
            active = 0
            peak = 0
            seen = []

            async def handle(index, item):
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                await asyncio.sleep(0)
                seen.append((index, item))
                active -= 1

            await bot._run_bounded_items(list(range(100)), 4, handle)
            self.assertEqual(peak, 4)
            self.assertEqual(len(seen), 100)
            self.assertEqual(set(index for index, _ in seen), set(range(100)))

        asyncio.run(run())

    def test_git_pull_for_restart_rejects_dirty_worktree(self):
        completed = mock.Mock(returncode=0, stdout=" M bot.py\n", stderr="")
        with mock.patch.object(bot.subprocess, "run", return_value=completed) as run_cmd:
            ok, message = bot._git_pull_for_restart()
        self.assertFalse(ok)
        self.assertIn("uncommitted", message.lower())
        self.assertEqual(run_cmd.call_count, 1)

    def test_git_pull_for_restart_runs_ff_only_for_clean_worktree(self):
        clean = mock.Mock(returncode=0, stdout="", stderr="")
        pulled = mock.Mock(returncode=0, stdout="Already up to date.\\n", stderr="")
        with mock.patch.object(bot.subprocess, "run", side_effect=[clean, pulled]) as run_cmd:
            ok, message = bot._git_pull_for_restart()
        self.assertTrue(ok)
        self.assertIn("up to date", message)
        self.assertEqual(run_cmd.call_args_list[1].args[0], ["git", "pull", "--ff-only"])

    def test_restart_button_prompt_confirm_and_post_restart_notice(self):
        async def run():
            orig_marker = bot.RESTART_MARKER_FILE
            orig_restart_flag = bot._RESTART_REQUESTED
            marker_file = Path(self._tmpdir.name) / ".restart_marker.json"
            bot.RESTART_MARKER_FILE = marker_file
            bot._RESTART_REQUESTED = False

            hold = asyncio.Event()
            active_task = asyncio.create_task(hold.wait())
            bot.ACTIVE_TASKS["t_rst"] = {
                "task_id": "t_rst",
                "task": active_task,
                "user_id": 101,
                "admin": "Abhishek",
                "url": "https://bunkr.cr/a/demo",
                "stage": "running",
                "state": {"total": 2, "downloaded": 0, "uploaded": 0, "skipped": 0, "failed": 0},
            }
            bot.TASK_QUEUE.append({
                "queue_id": "q_rst",
                "user_id": 101,
                "admin": "Abhishek",
                "url": "https://bunkr.cr/a/queued",
                "dest": -1001234567890,
            })

            try:
                with mock.patch.object(bot, "is_admin", return_value=True):
                    ev_prompt = _DummyCallbackEvent(b"restart_prompt", sender_id=101)
                    await bot.callback_handler(ev_prompt)
                    p_text, p_kw = ev_prompt.calls[0][1], ev_prompt.calls[0][2]
                    _assert_valid_ui(self, p_text, p_kw["buttons"])
                    self.assertIn("Restart Bot?", p_text)
                    self.assertIn("1</code> active", p_text)
                    self.assertIn("1</code> queued", p_text)

                    ev_confirm = _DummyCallbackEvent(b"restart_confirm", sender_id=101)
                    ev_confirm.chat_id = 101
                    ev_confirm.message_id = 777
                    with mock.patch.object(bot, "_git_pull_for_restart", return_value=(True, "pulled")) as pull_mock:
                        with mock.patch.object(bot.client, "disconnect", new_callable=mock.AsyncMock) as mock_disc:
                            await bot.callback_handler(ev_confirm)
                            mock_disc.assert_awaited_once()
                        pull_mock.assert_called_once_with()

                    self.assertTrue(bot._RESTART_REQUESTED)
                    self.assertTrue(active_task.cancelled())
                    self.assertTrue(marker_file.exists())
                    self.assertTrue(bot.DOWNLOAD_QUEUE_FILE.exists())

                    with mock.patch.object(bot.client, "edit_message", new_callable=mock.AsyncMock) as mock_edit:
                        await bot._notify_post_restart()
                        mock_edit.assert_awaited_once_with(
                            101, 777, "✅ <b>Bot restarted and online!</b>", parse_mode="html"
                        )
                    self.assertFalse(marker_file.exists())
            finally:
                if not active_task.done():
                    active_task.cancel()
                    await asyncio.gather(active_task, return_exceptions=True)
                bot.RESTART_MARKER_FILE = orig_marker
                bot._RESTART_REQUESTED = orig_restart_flag

        asyncio.run(run())

    def test_concurrent_two_admins_queue_and_active_users_button(self):
        from types import SimpleNamespace

        async def run():
            gate = asyncio.Event()
            launched = []

            async def fake_download(
                event,
                url,
                page_range_str,
                target_channel_id=None,
                selected_videos=None,
                topic_id=None,
                _task_info=None,
            ):
                launched.append((event.sender_id, url))
                if _task_info is not None:
                    _task_info["stage"] = "running"
                    _task_info["state"] = {
                        "total": 2,
                        "downloaded": 0,
                        "uploaded": 0,
                        "skipped": 0,
                        "failed": 0,
                        "active_downloads": {},
                        "active_uploads": {"clip1.mp4": "10%"},
                    }
                await gate.wait()

            alice = SimpleNamespace(first_name="Alice", last_name="", username="alice")
            bob = SimpleNamespace(first_name="Bob", last_name="", username="bob")
            ev1 = _DummyNewMessageEvent("/download https://bunkr.cr/a/one", sender_id=101, sender=alice)
            ev2 = _DummyNewMessageEvent("/download https://bunkr.cr/a/two", sender_id=202, sender=bob)

            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "MAX_CONCURRENT_TASKS", 1),
                mock.patch.object(bot, "STORAGE_CHANNELS", [-1001234567890]),
                mock.patch.object(bot, "STORAGE_CHANNEL_ID", -1001234567890),
                mock.patch.object(bot, "get_chat_title_cached", return_value="Vault"),
                mock.patch.object(bot, "_get_supabase_media_count", return_value="10"),
                mock.patch.object(bot, "download_and_upload", side_effect=fake_download),
            ):
                res1, res2 = await asyncio.gather(
                    bot.enqueue_download_task(ev1, "https://bunkr.cr/a/one", None, -1001234567890),
                    bot.enqueue_download_task(ev2, "https://bunkr.cr/a/two", None, -1001234567890),
                )
                await asyncio.sleep(0.01)

                # Exactly one launched and the second queued atomically
                self.assertEqual(len(launched), 1)
                self.assertTrue((not res1[0] and res2[0]) or (res1[0] and not res2[0]))
                self.assertEqual(len(bot.TASK_QUEUE), 1)

                ev_start = _DummyNewMessageEvent("/start", sender_id=101, sender=alice)
                await bot.start_handler(ev_start)
                text, kw = ev_start.responses[0]
                _assert_valid_ui(self, text, kw["buttons"])
                self.assertIn("Active Users:</b>", text)
                self.assertIn("Alice (@alice)", text)
                self.assertIn("Bob (@bob)", text)
                labels = [b.text for row in kw["buttons"] for b in row]
                self.assertIn("👥 Active (1) · Queue (1)", labels)
                self.assertIn("📋 Queue (1)", labels)

                gate.set()
                await asyncio.sleep(0.01)

        asyncio.run(run())

    def test_stream_thumbnail_uses_poster_without_disk_part_probe(self):
        async def run():
            thumb_path = Path(self._tmpdir.name) / "poster_thumb.jpg"
            vid = {
                "thumbnail": "https://cdn.example.com/poster.jpg",
                "duration": 125,
            }
            with (
                mock.patch.object(
                    bot,
                    "_run_ffmpeg_thumbnail",
                    new=mock.AsyncMock(return_value=(False, "Stream #0:0: Video: h264, 1920x1080")),
                ),
                mock.patch.object(bot, "_fetch_fallback_thumbnail", new=mock.AsyncMock(return_value=True)) as mock_fb,
                mock.patch("httpx.AsyncClient") as mock_http,
            ):
                meta, has_thumb = await bot.generate_stream_thumbnail_and_metadata(
                    "https://cdn.example.com/video.mp4",
                    {},
                    thumb_path,
                    file_size=50 * 1024 * 1024,
                    vid=vid,
                )
                self.assertTrue(has_thumb)
                self.assertEqual(meta["duration"], 125)
                self.assertEqual((meta["width"], meta["height"]), (1920, 1080))
                mock_fb.assert_awaited_once()
                mock_http.assert_not_called()

        asyncio.run(run())

    def test_topics_sync_button_and_auto_track_resolves_real_title(self):
        from types import SimpleNamespace
        from telethon.tl import types

        async def run():
            synced_topics = [
                {"id": 682, "title": "Pervmom", "closed": False},
                {"id": 536, "title": "Fantasybabe", "closed": False},
            ]
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "_resolve_forum_dest", new=mock.AsyncMock(return_value=-1004425382912)),
                mock.patch.object(bot, "get_chat_title_cached", new=mock.AsyncMock(return_value="Premium")),
                mock.patch.object(bot, "get_forum_topics_list", new=mock.AsyncMock(return_value=synced_topics[:1])),
                mock.patch.object(bot, "discover_topics_from_chat", new=mock.AsyncMock(return_value=synced_topics)) as mock_disc,
            ):
                ev_cmd = _DummyNewMessageEvent("/topics", sender_id=101)
                await bot.topics_command_handler(ev_cmd)
                self.assertEqual(len(ev_cmd.responses), 1)
                self.assertIn("Fetching topics from group", ev_cmd.responses[0][0])

            # Verify _build_topics_view and topics_sync callback directly
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "get_chat_title_cached", new=mock.AsyncMock(return_value="Premium")),
                mock.patch.object(bot, "discover_topics_from_chat", new=mock.AsyncMock(return_value=synced_topics)) as mock_disc,
            ):
                ev_sync = _DummyCallbackEvent(b"topics_sync:-1004425382912", sender_id=101)
                await bot.callback_handler(ev_sync)
                mock_disc.assert_awaited_once_with(-1004425382912)
                final_call = ev_sync.calls[-1]
                _assert_valid_ui(self, final_call[1], final_call[2]["buttons"])
                self.assertIn("Pervmom", final_call[1])
                self.assertIn("Fantasybabe", final_call[1])
                btn_labels = [b.text for row in final_call[2]["buttons"] for b in row]
                self.assertIn("🔄 Sync from Telegram", btn_labels)

            # Verify auto_track_topics_in_groups resolves real title from root message
            root_msg = SimpleNamespace(
                id=682,
                action=types.MessageActionTopicCreate(title="Pervmom", icon_color=0),
            )
            group_msg = SimpleNamespace(
                id=999,
                action=None,
                reply_to=SimpleNamespace(forum_topic=True, reply_to_top_id=682, reply_to_msg_id=682),
            )
            ev_msg = SimpleNamespace(is_group=True, chat_id=-1004425382912, message=group_msg)
            with (
                mock.patch.object(bot, "get_forum_topic_title", new=mock.AsyncMock(return_value="Topic #682")),
                mock.patch.object(bot.client, "get_messages", new=mock.AsyncMock(return_value=[root_msg])),
                mock.patch.object(bot, "save_forum_topic", new=mock.AsyncMock()) as mock_save,
            ):
                await bot.auto_track_topics_in_groups(ev_msg)
                mock_save.assert_awaited_once_with(
                    -1004425382912, 682, "Pervmom", closed=False, overwrite=True
                )

        asyncio.run(run())

    def test_crawl_album_handles_message_not_modified_and_double_tap(self):
        from telethon import errors as tl_errors

        async def run():
            bot.USER_STATES[101] = {"url": "https://pimpbunny.com/onlyfans-creators/luna-doll-leaks/"}
            ev = _DummyCallbackEvent(b"crawl_album", sender_id=101)
            calls = [0]

            async def flaky_edit(text, **kwargs):
                calls[0] += 1
                if calls[0] == 1:
                    raise tl_errors.MessageNotModifiedError(request=None)
                ev.calls.append(("edit", text, kwargs))
                return _DummyMessage()

            ev.edit = flaky_edit
            posts = [{"id": "1", "service": "pimpbunny", "url": "https://pimpbunny.com/videos/a/", "name": "A.mp4", "title": "A"}]
            with (
                mock.patch.object(bot, "is_admin", return_value=True),
                mock.patch.object(bot, "fetch_all_posts", new=mock.AsyncMock(return_value=posts)),
                mock.patch.object(bot, "extract_video_urls", return_value=posts),
            ):
                await bot.callback_handler(ev)
                self.assertEqual(ev.answers[0], ("⏳ Crawling...", False))
                self.assertEqual(len(ev.calls), 1)
                self.assertIn("Album File Browser", ev.calls[0][1])

        asyncio.run(run())

    def test_wal_session_and_single_instance_lock(self):
        import sqlite3

        with tempfile.TemporaryDirectory() as tmpdir:
            sess_path = str(Path(tmpdir) / "unit_test_sess")
            sess = bot._WalSQLiteSession(sess_path)
            try:
                mode = sess._conn.execute("PRAGMA journal_mode").fetchone()[0]
                timeout_ms = sess._conn.execute("PRAGMA busy_timeout").fetchone()[0]
                self.assertEqual(mode.lower(), "wal")
                self.assertEqual(timeout_ms, 30000)
            finally:
                sess.close()

            lock_path = Path(tmpdir) / ".bot.lock"
            prev_fh = bot._INSTANCE_LOCK_FH
            bot._INSTANCE_LOCK_FH = None
            try:
                bot._acquire_instance_lock(lock_path)
                self.assertTrue(lock_path.exists())
                if bot.fcntl is not None:
                    with mock.patch.object(bot.fcntl, "flock", side_effect=BlockingIOError("locked")):
                        bot._INSTANCE_LOCK_FH, saved_fh = None, bot._INSTANCE_LOCK_FH
                        try:
                            with self.assertRaises(RuntimeError) as ctx:
                                bot._acquire_instance_lock(lock_path)
                            self.assertIn("Another bot instance", str(ctx.exception))
                        finally:
                            bot._INSTANCE_LOCK_FH = saved_fh
            finally:
                bot._release_instance_lock(lock_path)
                bot._INSTANCE_LOCK_FH = prev_fh
            self.assertFalse(lock_path.exists())

    def test_status_updater_shows_active_upload_on_first_edit(self):
        edits = []

        async def slow_resolve(domain, vid):
            await asyncio.sleep(0.45)
            return {"status": "skipped_size", "file_size": 2500 * 1024 * 1024}

        class DummyMsg:
            id = 77

            async def edit(self, text, *args, **kwargs):
                edits.append(text)
                return self

        class DummyEvent:
            sender_id = 101
            chat_id = 101
            id = 55

            async def respond(self, *args, **kwargs):
                return DummyMsg()

        async def run():
            with (
                mock.patch.object(bot, "ENABLE_STREAM_UPLOAD", True),
                mock.patch.object(bot, "supabase_client", None),
                mock.patch.object(bot, "resolve_media_stream_info", side_effect=slow_resolve),
            ):
                await bot.download_and_upload(
                    DummyEvent(),
                    "https://pimpbunny.com/onlyfans-creators/luna-doll-leaks/",
                    None,
                    selected_videos=[
                        {
                            "id": "v1",
                            "name": "Clip_One.mp4",
                            "url": "https://pimpbunny.com/videos/clip-one/",
                            "service": "pimpbunny",
                        }
                    ],
                )

        asyncio.run(run())
        progress_edits = [e for e in edits if "Pipeline Progress" in e]
        self.assertGreaterEqual(len(progress_edits), 1)
        self.assertIn("Active Uploads:", progress_edits[0])
        self.assertIn("Clip_One.mp4", progress_edits[0])

    def test_session_scoped_per_bot_id_and_mismatch_resets_session(self):
        self.assertTrue(
            bot.SESSION_NAME == f"uploader_bot_{bot._raw_bot_id}_session"
            or not bot._raw_bot_id.isdigit()
            or bot.os.getenv("TELETHON_SESSION", "").strip()
        )

        class FakeSession:
            def __init__(self):
                self.closed = 0
                self.deleted = 0

            def close(self):
                self.closed += 1

            def delete(self):
                self.deleted += 1

        fake_sess = FakeSession()
        fake_client = mock.MagicMock()
        fake_client.session = fake_sess
        fake_client.connect = mock.AsyncMock()
        fake_client.disconnect = mock.AsyncMock()
        fake_client.is_user_authorized = mock.AsyncMock(return_value=True)
        fake_client.get_me = mock.AsyncMock(return_value=type("Me", (), {"id": 8561742733, "username": "old_bot"})())
        fake_client.sign_in = mock.AsyncMock()

        async def run():
            with (
                mock.patch.object(bot, "client", fake_client),
                mock.patch.object(bot, "_raw_bot_id", "9090806772"),
                mock.patch.object(bot, "_setup_file_logging"),
                mock.patch.object(bot, "_acquire_instance_lock"),
                mock.patch.object(bot, "_release_instance_lock"),
            ):
                await bot.main()

        prev_restart = bot._RESTART_REQUESTED
        try:
            asyncio.run(run())
            self.assertTrue(bot._RESTART_REQUESTED)
            self.assertEqual(fake_sess.deleted, 1)
            self.assertGreaterEqual(fake_sess.closed, 1)
            fake_client.disconnect.assert_awaited_once()
            fake_client.sign_in.assert_not_called()
        finally:
            bot._RESTART_REQUESTED = prev_restart


if __name__ == "__main__":
    unittest.main()
