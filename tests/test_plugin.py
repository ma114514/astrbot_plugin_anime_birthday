"""离线接口替身验证指令与调度；不会连接或向真实平台发送消息。"""

import asyncio
import datetime as dt
import importlib.util
import logging
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from aiocqhttp.exceptions import ActionFailed, ApiNotAvailable, NetworkError
from test_cache import CHARACTERS

import storage
from storage import Attempt, BirthdayEntry, Subscription


class MessageChain:
    def __init__(self, chain):
        self.chain = chain


class Component:
    def __init__(self, text=None, **kwargs):
        self.text = text
        self.__dict__.update(kwargs)


class Star:
    def __init__(self, context):
        self.context = context


def load_plugin():
    modules = {
        name: types.ModuleType(name)
        for name in (
            "astrbot",
            "astrbot.api",
            "astrbot.api.event",
            "astrbot.api.message_components",
            "astrbot.api.star",
        )
    }
    api = modules["astrbot.api"]
    api.AstrBotConfig = dict
    api.logger = logging.getLogger("plugin-test")
    event = modules["astrbot.api.event"]
    event.AstrMessageEvent = object
    event.MessageChain = MessageChain
    event.filter = types.SimpleNamespace(command=lambda *args: lambda function: function)
    components = modules["astrbot.api.message_components"]
    components.Node = components.Nodes = components.Plain = Component
    star = modules["astrbot.api.star"]
    star.Star, star.Context = Star, object
    star.StarTools = object
    spec = importlib.util.spec_from_file_location(
        "birthday_plugin_under_test", ROOT / "main.py", submodule_search_locations=[str(ROOT)]
    )
    module = importlib.util.module_from_spec(spec)
    modules[spec.name] = module
    modules[f"{spec.name}.storage"] = storage
    with patch.dict(sys.modules, modules):
        spec.loader.exec_module(module)
    return module


plugin_module = load_plugin()


class PluginTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.context = Mock()
        self.context.send_message = AsyncMock(return_value=True)
        self.context.get_platform_inst.return_value = None
        self.plugin = plugin_module.AnimeBirthdayPlugin(self.context, {})
        self.plugin._data_dir = lambda: Path(self.temp.name)
        self.now = dt.datetime(2026, 9, 5, 9, tzinfo=plugin_module.BEIJING)
        self.plugin._now = lambda: self.now
        await self.plugin.initialize()
        await asyncio.sleep(0)  # 让调度器在无订阅时进入等待。
        self.addAsyncCleanup(self.plugin.terminate)
        self.plugin._service.get = AsyncMock(return_value=BirthdayEntry(CHARACTERS, time.time()))

    def add_subscription(self, umo, feed="all"):
        self.plugin._subscriptions[umo] = self.plugin._store.subscribe(umo, feed)

    async def reload(self):
        await self.plugin.terminate()
        new = plugin_module.AnimeBirthdayPlugin(self.context, self.plugin.config)
        new._data_dir = lambda: Path(self.temp.name)
        new._now = lambda: self.now
        # Advance the scheduler explicitly under the test clock.
        new._scheduler_loop = AsyncMock()
        await new.initialize()
        self.addAsyncCleanup(new.terminate)
        new._service.get = AsyncMock(return_value=BirthdayEntry(CHARACTERS, time.time()))
        self.plugin = new

    async def tick(self):
        return await self.plugin._push_to_all(
            self.now.month, self.now.day, self.now.date().isoformat()
        )

    @staticmethod
    def event(admin=True, umo="qq:group:1"):
        event = Mock(unified_msg_origin=umo)
        event.is_admin.return_value = admin
        event.plain_result.side_effect = lambda text: text
        event.chain_result.side_effect = lambda chain: chain
        return event

    async def test_no_subscriptions_never_fetches_and_no_polling(self):
        self.assertIsNone(self.plugin._next_delay(self.now))
        self.assertEqual(await self.plugin._push_to_all(9, 5), (0, 0))
        self.plugin._service.get.assert_not_awaited()
        self.context.send_message.assert_not_awaited()
        self.assertFalse(self.plugin._sched_task.done())

    async def test_schedule_accepts_midnight_and_waits_until_tomorrow_when_sent(self):
        self.plugin.config["send_hour"] = 0
        self.add_subscription("one")
        midnight = self.now.replace(hour=0, minute=0)
        self.assertEqual(self.plugin._next_delay(midnight), 0)
        self.plugin._subscriptions["one"] = Subscription("all", "2026-09-05")
        self.assertEqual(self.plugin._next_delay(midnight), 86400)

    async def test_only_failed_session_is_retried_and_success_persists(self):
        self.add_subscription("one")
        self.add_subscription("two")
        self.context.send_message.side_effect = [True, ActionFailed({"retcode": 100}), True]
        self.assertEqual(await self.plugin._push_to_all(9, 5, "2026-09-05"), (1, 2))
        stored = self.plugin._store.subscriptions()
        self.assertEqual(stored["one"].last_sent, "2026-09-05")
        self.assertEqual(stored["two"].last_sent, "")
        self.assertEqual(self.plugin._next_delay(self.now), 600)
        self.now += dt.timedelta(minutes=10)
        self.assertEqual(await self.plugin._push_to_all(9, 5, "2026-09-05"), (1, 1))
        self.assertEqual(
            [call.args[0] for call in self.context.send_message.call_args_list],
            ["one", "two", "two"],
        )
        self.assertGreater(self.plugin._next_delay(self.now), 600)

    async def test_fetch_failure_never_marks_sent_and_retries_are_bounded(self):
        self.add_subscription("one")
        self.plugin._service.get.side_effect = ConnectionError("offline")
        for _ in range(3):
            self.assertEqual(await self.tick(), (0, 1))
            self.now += dt.timedelta(minutes=10)
            await self.reload()
            self.plugin._service.get.side_effect = ConnectionError("offline")
        self.assertEqual(self.plugin._store.subscriptions()["one"].last_sent, "")
        self.assertGreater(self.plugin._next_delay(self.now), 600)
        self.context.send_message.assert_not_awaited()

    async def test_filter_change_reuses_full_unfiltered_cache(self):
        self.plugin.config["only_with_origin"] = True
        text = await self.plugin._query_text("9月5日", "all")
        self.assertNotIn("角色 B", text)
        self.plugin.config["only_with_origin"] = False
        text = await self.plugin._query_text("9月5日", "all")
        self.assertIn("角色 B", text)
        self.assertEqual(len(self.plugin._service.get.return_value.characters), 2)

    async def test_invalid_date_and_feed_do_not_access_cache(self):
        for date in ("2月30日", "13-1", "hello", "3月8日垃圾"):
            self.assertIn("查询失败", await self.plugin._query_text(date, "all"))
        self.assertIn("请选择类型", await self.plugin._query_text("9月5日", "bad"))
        self.plugin._service.get.assert_not_awaited()
        self.assertEqual(self.plugin._parse_date("2/29"), (2, 29))

    async def test_query_uses_cache_and_refresh_requires_admin(self):
        result = [text async for text in self.plugin.query_birthday(self.event(), "3月8日", "游戏")]
        self.assertIn("3月8日", result[0])
        self.plugin._service.get.assert_awaited_once_with(3, 8, force=False)
        self.plugin._service.get.reset_mock()
        result = [
            text async for text in self.plugin.refresh_birthday(self.event(admin=False), "3月8日")
        ]
        self.assertIn("只有管理员", result[0])
        self.plugin._service.get.assert_not_awaited()

    async def test_no_match_send_error_is_contained(self):
        self.add_subscription("one", "gal")
        self.context.send_message.side_effect = ApiNotAvailable()
        self.assertEqual(await self.plugin._push_to_all(9, 5, "2026-09-05"), (0, 1))
        text = self.context.send_message.call_args.args[1].chain[0].text
        self.assertIn("没有符合", text)
        self.assertEqual(self.plugin._store.subscriptions()["one"].last_sent, "")

    async def test_unsubscribe_during_fetch_prevents_delivery(self):
        self.add_subscription("one")

        async def fetch(*args):
            self.plugin._subscriptions.pop("one")
            return BirthdayEntry(CHARACTERS, time.time())

        self.plugin._service.get.side_effect = fetch
        await self.plugin._push_to_all(9, 5)
        self.context.send_message.assert_not_awaited()

    async def test_fetch_across_midnight_does_not_send_yesterday(self):
        self.add_subscription("one")

        async def fetch(*args):
            self.now += dt.timedelta(days=1)
            return BirthdayEntry(CHARACTERS, time.time())

        self.plugin._service.get.side_effect = fetch
        await self.plugin._push_to_all(9, 5, "2026-09-05")
        self.context.send_message.assert_not_awaited()

    async def test_forward_is_bounded_and_unsupported_platform_uses_text(self):
        self.plugin.config.update(use_forward=True, max_characters=1, max_forward_characters=2)
        chain = self.plugin._build_forward_chain(CHARACTERS * 10, 9, 5)
        self.assertEqual(len(chain.chain[0].nodes), 5)
        self.add_subscription("one")
        await self.plugin._push_to_all(9, 5)
        self.assertIsNotNone(self.context.send_message.call_args.args[1].chain[0].text)

    async def test_test_push_does_not_change_daily_delivery_state(self):
        self.add_subscription("one")
        await self.plugin._push_to_all(9, 5)
        self.assertEqual(self.plugin._store.subscriptions()["one"].last_sent, "")

    async def test_three_failures_persist_and_next_beijing_day_resets(self):
        self.add_subscription("one")
        self.context.send_message.return_value = False
        for count in range(1, 4):
            self.assertEqual(await self.tick(), (0, 1))
            self.assertEqual(self.context.send_message.await_count, count)
            await self.reload()
            self.assertEqual(
                self.plugin._subscriptions["one"].attempt,
                Attempt("2026-09-05", count, self.now.timestamp() + 600),
            )
            self.now += dt.timedelta(seconds=599)
            self.assertEqual(await self.tick(), (0, 0))
            self.plugin._service.get.assert_not_awaited()
            if count != 3:
                self.assertEqual(self.plugin._next_delay(self.now), 1)
            self.now += dt.timedelta(seconds=1)
        await self.reload()
        self.assertEqual(await self.tick(), (0, 0))
        self.assertEqual(self.context.send_message.await_count, 3)
        status = [msg async for msg in self.plugin.sub_list(self.event())]
        self.assertIn("今日已失败 3 次", status[0])
        self.now = self.now.replace(day=6, hour=7, minute=59, second=59)
        self.assertEqual(self.plugin._next_delay(self.now), 1)
        self.now += dt.timedelta(seconds=1)
        self.assertEqual(self.plugin._next_delay(self.now), 0)
        self.context.send_message.return_value = True
        self.assertEqual(await self.tick(), (1, 1))
        await self.reload()
        self.assertEqual(await self.tick(), (0, 0))
        self.assertEqual(self.context.send_message.await_count, 4)
        self.assertEqual(self.plugin._subscriptions["one"], Subscription("all", "2026-09-06"))

    async def test_slow_fetch_and_send_wait_ten_minutes_from_rejection(self):
        self.add_subscription("one")

        async def delayed_fetch(*args):
            self.now += dt.timedelta(minutes=13)
            return BirthdayEntry(CHARACTERS, time.time())

        async def delayed_rejection(*args):
            self.now += dt.timedelta(seconds=42)
            raise ApiNotAvailable()

        self.plugin._service.get.side_effect = delayed_fetch
        self.context.send_message.side_effect = delayed_rejection
        await self.tick()
        await self.reload()
        self.assertEqual(self.plugin._next_delay(self.now), 600)
        self.assertEqual(self.now.strftime("%H:%M:%S"), "09:13:42")
        result = [msg async for msg in self.plugin.sub_list(self.event())]
        self.assertIn("09:23:42", result[0])
        result = [msg async for msg in self.plugin.subscribe(self.event(umo="one"), "番剧")]
        self.assertIn("番剧", result[0])
        self.assertEqual(self.plugin._next_delay(self.now), 600)

    async def test_two_schedulers_cannot_double_send(self):
        self.add_subscription("one")
        second = plugin_module.AnimeBirthdayPlugin(self.context, {})
        second._data_dir = lambda: Path(self.temp.name)
        second._scheduler_loop = AsyncMock()
        second._now = lambda: self.now
        await second.initialize()
        self.addAsyncCleanup(second.terminate)
        second._service.get = AsyncMock(return_value=BirthdayEntry(CHARACTERS, time.time()))
        await asyncio.gather(self.tick(), second._push_to_all(9, 5, "2026-09-05"))
        self.context.send_message.assert_awaited_once()
        self.assertEqual(self.plugin._store.subscriptions()["one"].last_sent, "2026-09-05")
        self.assertGreater(self.plugin._next_delay(self.now), 0)
        self.assertGreater(second._next_delay(self.now), 0)

    async def test_ambiguous_result_is_never_retried_that_day(self):
        for outcome in (
            None,
            NetworkError("no ack"),
            TimeoutError(),
            RuntimeError("lost response"),
        ):
            with self.subTest(outcome=outcome):
                self.add_subscription("one")
                self.context.send_message.reset_mock()
                self.context.send_message.side_effect = [outcome]
                self.assertEqual(await self.tick(), (0, 1))
                self.now += dt.timedelta(minutes=11)
                await self.reload()
                self.assertEqual(await self.tick(), (0, 0))
                self.context.send_message.assert_awaited_once()
                self.assertEqual(self.plugin._subscriptions["one"].last_sent, "")
                result = [msg async for msg in self.plugin.sub_list(self.event())]
                self.assertIn("待确认", result[0])
                self.now += dt.timedelta(days=1)

    async def test_close_during_fetch_does_not_charge_any_target(self):
        self.add_subscription("one")
        started = asyncio.Event()

        async def wait(*args):
            started.set()
            await asyncio.Event().wait()

        self.plugin._service.get.side_effect = wait
        job = asyncio.create_task(self.tick())
        await asyncio.wait_for(started.wait(), timeout=3)
        job.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await job
        await self.reload()
        self.assertEqual(self.plugin._next_delay(self.now), 0)
        self.assertEqual(await self.tick(), (1, 1))
        self.context.send_message.assert_awaited_once()

    async def test_cancel_before_platform_releases_only_our_reservation(self):
        self.add_subscription("one")
        entered = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        write = self.plugin._store.begin_attempt

        def hold(*args, **kwargs):
            result = write(*args, **kwargs)
            loop.call_soon_threadsafe(entered.set)
            self.assertTrue(release.wait(timeout=5))
            return result

        with patch.object(self.plugin._store, "begin_attempt", side_effect=hold):
            job = asyncio.create_task(self.tick())
            try:
                await asyncio.wait_for(entered.wait(), timeout=3)
                job.cancel()
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await job
        self.context.send_message.assert_not_awaited()
        await self.reload()
        self.assertIsNone(self.plugin._subscriptions["one"].attempt)
        self.assertEqual(await self.tick(), (1, 1))

    async def test_cancellation_during_send_preserves_uncertainty_but_not_later_targets(self):
        self.add_subscription("one")
        self.add_subscription("two")
        started = asyncio.Event()

        async def block(*args):
            started.set()
            await asyncio.Event().wait()

        self.context.send_message.side_effect = block
        job = asyncio.create_task(self.tick())
        await asyncio.wait_for(started.wait(), timeout=3)
        job.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await job
        await self.reload()
        self.now += dt.timedelta(minutes=20)
        self.assertIsNone(self.plugin._subscriptions["two"].attempt)
        self.context.send_message.side_effect = None
        self.assertEqual(await self.tick(), (1, 1))
        self.assertEqual(
            [c.args[0] for c in self.context.send_message.await_args_list], ["one", "two"]
        )

    async def test_failed_reservation_prevents_send_and_failed_receipt_does_not_duplicate(self):
        self.add_subscription("one")
        with patch.object(
            self.plugin._store, "begin_attempt", side_effect=sqlite3.OperationalError("disk")
        ):
            with self.assertRaises(sqlite3.OperationalError):
                await self.tick()
        self.context.send_message.assert_not_awaited()
        with patch.object(
            self.plugin._store, "finish_attempt", side_effect=sqlite3.OperationalError("disk")
        ):
            with self.assertRaises(sqlite3.OperationalError):
                await self.tick()
        await self.reload()
        self.now += dt.timedelta(hours=1)
        self.assertEqual(await self.tick(), (0, 0))
        self.context.send_message.assert_awaited_once()

    async def test_no_yesterdays_delivery_after_waiting_for_lock_or_storage(self):
        self.add_subscription("one")
        self.assertEqual(await self.plugin._push_to_all(9, 4, "2026-09-04"), (0, 0))
        self.plugin._service.get.assert_not_awaited()
        reserve = self.plugin._store.begin_attempt

        def late(*args, **kwargs):
            result = reserve(*args, **kwargs)
            self.now += dt.timedelta(days=1)
            return result

        with patch.object(self.plugin._store, "begin_attempt", side_effect=late):
            await self.tick()
        self.context.send_message.assert_not_awaited()
        self.assertIsNone(self.plugin._store.subscriptions()["one"].attempt)
        self.assertEqual(await self.tick(), (1, 1))

    async def test_preview_only_replies_here_with_subscription_or_all_by_default(self):
        self.add_subscription("one", "gal")
        self.add_subscription("two", "anime")
        self.context.send_message.return_value = False
        await self.tick()
        before = self.plugin._store.subscriptions()
        self.context.send_message.reset_mock()
        result = [r async for r in self.plugin.test_push(self.event(umo="one"))]
        self.assertIn("没有符合「Galgame」", result[0][0].text)
        result = [r async for r in self.plugin.test_push(self.event(umo="two"))]
        self.assertIn("角色 A", result[0][0].text)
        self.assertNotIn("二次元游戏", result[0][0].text)
        result = [r async for r in self.plugin.test_push(self.event(umo="other"))]
        self.assertIn("二次元游戏", result[0][0].text)
        self.context.send_message.assert_not_awaited()
        self.assertEqual(self.plugin._store.subscriptions(), before)
        self.context.send_message.return_value = True
        result = [r async for r in self.plugin.test_all(self.event(umo="other"))]
        self.assertIn("2/2", result[0])
        self.assertEqual(
            [c.args[0] for c in self.context.send_message.await_args_list], ["one", "two"]
        )
        self.assertEqual(self.plugin._store.subscriptions(), before)
        self.assertEqual(self.plugin._next_delay(self.now), 600)

    async def test_bulk_test_always_needs_admin_and_empty_list_does_not_fetch(self):
        ordinary = self.event(admin=False)
        result = [r async for r in self.plugin.test_push(ordinary)]
        self.assertIn("只有管理员", result[0])
        result = [r async for r in self.plugin.test_all(self.event())]
        self.assertIn("暂无订阅", result[0])
        self.add_subscription("one")
        self.plugin.config["admin_only"] = False
        result = [r async for r in self.plugin.test_all(ordinary)]
        self.assertIn("只有管理员", result[0])
        async with self.plugin._push_lock:
            result = [r async for r in self.plugin.test_all(self.event())]
            self.assertIn("正在进行", result[0])
        self.plugin._service.get.assert_not_awaited()
        result = [r async for r in self.plugin.test_push(ordinary)]
        self.assertIn("角色 A", result[0][0].text)
        self.context.send_message.assert_not_awaited()

    async def test_failed_preview_and_bulk_do_not_spend_attempts(self):
        self.add_subscription("one")
        self.plugin._service.get.side_effect = ConnectionError("not public")
        for command in (self.plugin.test_push, self.plugin.test_all):
            result = [r async for r in command(self.event())]
            self.assertIn("重试", result[0])
            self.assertNotIn("not public", result[0])
        self.assertEqual(self.plugin._next_delay(self.now), 0)
        self.assertIsNone(self.plugin._store.subscriptions()["one"].attempt)
        self.context.send_message.assert_not_awaited()

    async def test_reload_waits_for_explicit_rejection_to_commit(self):
        self.add_subscription("one")
        self.context.send_message.return_value = False
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        finish = self.plugin._store.finish_attempt

        def blocked_finish(*args):
            loop.call_soon_threadsafe(entered.set)
            self.assertTrue(release.wait(timeout=5))
            return finish(*args)

        with patch.object(self.plugin._store, "finish_attempt", side_effect=blocked_finish):
            job = asyncio.create_task(self.tick())
            try:
                await asyncio.wait_for(entered.wait(), timeout=3)
                job.cancel()
                await asyncio.sleep(0)
                self.assertFalse(job.done())
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await job
        await self.reload()
        self.assertEqual(self.plugin._next_delay(self.now), 600)
        self.now += dt.timedelta(minutes=10)
        self.context.send_message.return_value = True
        self.assertEqual(await self.tick(), (1, 1))
        self.assertEqual(self.context.send_message.await_count, 2)

    async def test_one_broken_payload_does_not_consume_another_sessions_retry(self):
        self.add_subscription("one")
        self.add_subscription("two")
        message = self.plugin._message

        def render(umo, *args):
            if umo == "one":
                raise ValueError("bad payload")
            return message(umo, *args)

        with patch.object(self.plugin, "_message", side_effect=render):
            self.assertEqual(await self.tick(), (1, 2))
        await self.reload()
        self.assertEqual(self.plugin._next_delay(self.now), 600)
        self.now += dt.timedelta(minutes=10)
        self.assertEqual(await self.tick(), (1, 1))
        self.assertEqual(
            [c.args[0] for c in self.context.send_message.await_args_list], ["two", "one"]
        )

    async def test_retry_past_midnight_waits_for_the_new_days_configured_time(self):
        self.add_subscription("one")
        self.now = self.now.replace(hour=23, minute=56)
        self.context.send_message.return_value = False
        await self.tick()
        await self.reload()
        self.assertEqual(self.plugin._next_delay(self.now), 8 * 3600 + 240)
        self.now += dt.timedelta(minutes=4)
        self.assertEqual(self.plugin._next_delay(self.now), 8 * 3600)
        self.now += dt.timedelta(hours=8)
        self.assertEqual(await self.tick(), (0, 1))
        self.assertEqual(self.plugin._subscriptions["one"].attempt.count, 1)
        self.assertEqual(self.plugin._subscriptions["one"].attempt.day, "2026-09-06")

    async def test_failure_during_shutdown_does_not_mask_scheduler_cancellation(self):
        self.add_subscription("one")
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()

        def blocked_write(*args, **kwargs):
            loop.call_soon_threadsafe(entered.set)
            self.assertTrue(release.wait(timeout=5))
            raise sqlite3.OperationalError("failed write")

        with patch.object(self.plugin._store, "begin_attempt", side_effect=blocked_write):
            self.plugin._wake.set()
            try:
                await asyncio.wait_for(entered.wait(), timeout=3)
                ending = asyncio.create_task(self.plugin.terminate())
                await asyncio.sleep(0)
            finally:
                release.set()
            await asyncio.wait_for(ending, timeout=3)
        self.assertTrue(self.plugin._sched_task.cancelled())
        self.context.send_message.assert_not_awaited()
        await self.reload()
        self.assertEqual(self.plugin._next_delay(self.now), 0)

    async def test_initialize_is_idempotent_and_terminate_waits_for_scheduler(self):
        task = self.plugin._sched_task
        await self.plugin.initialize()
        self.assertIs(task, self.plugin._sched_task)
        await self.plugin.terminate()
        self.assertTrue(task.done())


if __name__ == "__main__":
    unittest.main()
