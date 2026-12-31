"""Install the ZIP and exercise the AstrBot pipeline with an in-process OneBot peer."""

import asyncio
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

PLUGIN = "astrbot_plugin_anime_birthday"
BEIJING = timezone(timedelta(hours=8))


async def exercise(root: Path, archive: Path) -> None:
    from aiocqhttp import Event
    from aiocqhttp.api_impl import ResultStore
    from aiocqhttp.exceptions import NetworkError
    from astrbot.core import astrbot_config, db_helper, sp
    from astrbot.core.astrbot_config_mgr import AstrBotConfigManager
    from astrbot.core.pipeline.context import PipelineContext
    from astrbot.core.pipeline.process_stage.method.star_request import StarRequestSubStage
    from astrbot.core.pipeline.waking_check.stage import WakingCheckStage
    from astrbot.core.platform.platform import Metric
    from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter import AiocqhttpAdapter
    from astrbot.core.star.context import Context
    from astrbot.core.star.star_manager import PluginManager
    from astrbot.core.umop_config_router import UmopConfigRouter

    class OneBotPeer:
        def __init__(self):
            self.requests = []
            self.group_mode = "ok"
            self.private_mode = "ok"

        async def send(self, data):
            request = json.loads(data)
            self.requests.append(request)
            mode = self.group_mode if "group_id" in request["params"] else self.private_mode
            if mode == "lost":
                raise NetworkError("simulated loss of acknowledgement")
            if mode == "timeout":
                await asyncio.Event().wait()
            result = {
                "status": "ok",
                "retcode": 0,
                "data": {"message_id": len(self.requests)},
                "echo": request["echo"],
            }
            if mode == "reject":
                result.update(status="failed", retcode=100)
            asyncio.get_running_loop().call_soon(ResultStore.add, result)

    astrbot_config["wake_prefix"] = ["/"]
    astrbot_config["admins_id"] = ["42"]
    config = {"ws_reverse_host": "localhost", "ws_reverse_port": 0, "id": "test"}
    adapter = AiocqhttpAdapter(config, {}, asyncio.Queue())
    adapters = [adapter]
    peer = OneBotPeer()
    adapter.bot._wsr_api_clients["101"] = peer

    router = UmopConfigRouter(sp)
    await router.initialize()
    profiles = AstrBotConfigManager(astrbot_config, router, sp)
    await profiles.initialize()
    context = Context(
        asyncio.Queue(),
        astrbot_config,
        db_helper,
        Mock(),
        SimpleNamespace(platform_insts=adapters, get_insts=lambda: adapters),
        Mock(),
        Mock(),
        SimpleNamespace(default_persona=""),
        profiles,
        Mock(),
        Mock(),
    )
    manager = PluginManager(context, astrbot_config)
    manager.reserved_plugin_path = str(root / "no-builtins")
    copy = root / archive.name
    shutil.copy2(archive, copy)
    clock = datetime(2026, 9, 5, 7, 59, tzinfo=BEIJING)
    plugin = None
    idle = asyncio.Event()
    characters = [
        {"name": "甲", "origin": "作品甲", "work_type": "anime", "url": ""},
        {"name": "乙", "origin": "作品乙", "work_type": "game", "url": ""},
    ]

    async def load():
        nonlocal plugin
        # Let the real scheduler start only after it has the controlled clock.
        start = asyncio.Event()
        create = asyncio.create_task

        def delay_timer(coro, *, name=None, context=None):
            if name != PLUGIN + ":scheduler":
                return create(coro, name=name, context=context)

            async def run():
                try:
                    await start.wait()
                    await coro
                finally:
                    coro.close()

            return create(run(), name=name, context=context)

        with patch.object(asyncio, "create_task", new=delay_timer):
            if plugin is None:
                await manager.install_plugin_from_file(str(copy))
            else:
                old_task = plugin._sched_task
                assert await manager.reload(PLUGIN) == (True, None)
                assert old_task.done()
        metadata = context.get_registered_star(PLUGIN)
        assert metadata.activated and isinstance(metadata.star_cls, metadata.star_cls_type)
        assert Path(metadata.module.__file__).is_relative_to(root / "data/plugins")
        plugin = metadata.star_cls
        assert plugin._store.path.is_relative_to(root / "data" / "plugin_data")
        plugin._now = lambda: clock
        plugin._service.fetcher.fetch_birthdays = AsyncMock(
            side_effect=AssertionError("cache miss")
        )
        delay = plugin._next_delay

        def watch(now):
            result = delay(now)
            if result != 0:
                idle.set()
            return result

        plugin._next_delay = watch
        idle.clear()
        start.set()
        await asyncio.wait_for(idle.wait(), timeout=6)
        assert not plugin._sched_task.done()

    async def advance(**kwargs):
        nonlocal clock
        clock += timedelta(**kwargs)
        idle.clear()
        plugin._wake.set()
        await asyncio.wait_for(idle.wait(), timeout=6)
        assert not plugin._sched_task.done()

    pipeline = PipelineContext(astrbot_config, manager, "integration")
    waking, handlers = WakingCheckStage(), StarRequestSubStage()
    await waking.initialize(pipeline)
    await handlers.initialize(pipeline)

    async def dispatch(text, *, sender=42, group=1234, deliver=False):
        private = group is None
        raw = Event(
            {
                "time": int(clock.timestamp()),
                "self_id": 101,
                "post_type": "message",
                "message_type": "private" if private else "group",
                "sub_type": "friend" if private else "normal",
                "message_id": 7654,
                "group_id": group,
                "user_id": sender,
                "sender": {"user_id": sender, "nickname": "甲", "card": "甲"},
                "message": [{"type": "text", "data": {"text": text}}],
                "raw_message": text,
            }
        )
        msg = await adapter.convert_message(raw)
        event = adapter.create_event(msg)
        await waking.process(event)
        replies = []
        if not event.is_stopped():
            async for _ in handlers.process(event):
                if result := event.get_result():
                    if deliver:
                        await event.send(result)
                    else:
                        replies.extend(part.text for part in result.chain)
        return "\n".join(replies)

    async def checks():
        nonlocal clock
        await load()
        assert plugin.config["admin_only"] and plugin.config["send_hour"] == 8
        assert plugin._next_delay(clock) is None and not plugin._subscriptions
        for key in ("02-29", "09-05", "09-06", "09-07", "09-08"):
            entry = SimpleNamespace(characters=characters, fetched_at=time.time(), complete=True)
            plugin._store.put_day(key, entry)
        group = "test:GroupMessage:1234"
        private = "test:FriendMessage:42"
        assert "作品甲" in await dispatch("/今日生日", sender=88)
        assert "2月29日" in await dispatch("/生日查询 2/29 游戏")
        assert "日期无效" in await dispatch("/生日查询 2/30")
        assert "只有管理员" in await dispatch("/生日订阅 游戏", sender=88)
        assert "只有管理员" in await dispatch("/生日测试", sender=88)
        assert "暂无订阅" in await dispatch("/生日全量测试")
        assert "已订阅" in await dispatch("/生日订阅 番剧")
        assert "已订阅" in await dispatch("/生日订阅 全部", group=None)
        assert set(plugin._store.subscriptions()) == {group, private}, plugin._subscriptions
        assert "5 个日期" in await dispatch("/生日缓存")
        assert not peer.requests
        before = plugin._store.subscriptions()
        await dispatch("/生日测试", deliver=True)
        assert len(peer.requests) == 1 and peer.requests[0]["params"]["group_id"] == 1234
        assert "作品甲" in str(peer.requests) and "作品乙" not in str(peer.requests)
        await dispatch("/生日测试", group=None, deliver=True)
        assert len(peer.requests) == 2 and peer.requests[1]["params"]["user_id"] == 42
        assert "作品乙" in str(peer.requests[1])
        await dispatch("/生日测试", group=2468, deliver=True)
        assert len(peer.requests) == 3 and peer.requests[-1]["params"]["group_id"] == 2468
        assert "作品乙" in str(peer.requests[-1])
        assert plugin._store.subscriptions() == before
        print(
            "Verified group, private and unsubscribed previews only reply in the requesting session"
        )

        peer.requests.clear()
        peer.group_mode = "reject"
        await advance(minutes=1)
        assert len(peer.requests) == 2, peer.requests
        assert {req["action"] for req in peer.requests} == {"send_group_msg", "send_private_msg"}
        stored = plugin._store.subscriptions()
        assert stored[group].attempt.count == 1 and stored[private].last_sent == "2026-09-05"
        assert "08:10:00" in await dispatch("/生日订阅列表")
        for count in (2, 3):
            clock += timedelta(seconds=599)
            await load()
            assert len(peer.requests) == count
            assert plugin._next_delay(clock) == 1
            await advance(seconds=1)
            assert len(peer.requests) == count + 1
            assert peer.requests[-1]["params"]["group_id"] == 1234
            assert plugin._store.subscriptions()[group].attempt.count == count
        clock += timedelta(minutes=11)
        await load()
        assert len(peer.requests) == 4 and "今日已失败 3 次" in await dispatch("/生日订阅列表")
        assert "已订阅" in await dispatch("/生日订阅 游戏")
        await load()
        assert len(peer.requests) == 4
        print(
            "Verified 599/600-second boundaries across reload, three attempts per day, no fourth attempt after a feed change"
        )

        peer.group_mode = "ok"
        before = plugin._store.subscriptions()
        assert "2/2" in await dispatch("/生日全量测试")
        assert len(peer.requests) == 6 and plugin._store.subscriptions() == before
        assert "只有管理员" in await dispatch("/生日全量测试", sender=88)
        assert len(peer.requests) == 6
        clock = clock.replace(day=6, hour=7, minute=59, second=59)
        await load()
        assert len(peer.requests) == 6
        await advance(seconds=1)
        assert len(peer.requests) == 8
        assert all(s.last_sent == "2026-09-06" for s in plugin._store.subscriptions().values())
        sent = next(r for r in peer.requests[-2:] if "group_id" in r["params"])
        assert "作品乙" in str(sent) and "作品甲" not in str(sent)
        await load()
        assert len(peer.requests) == 8
        print(
            "Verified admin bulk tests leave the schedule intact, both sessions resume on the next Beijing day"
        )

        peer.group_mode = "lost"
        peer.private_mode = "timeout"
        with patch.object(sys.modules[type(plugin).__module__], "SEND_TIMEOUT", 0.2):
            await advance(days=1)
        assert len(peer.requests) == 10
        assert all(s.attempt.retry_at is None for s in plugin._subscriptions.values())
        await advance(minutes=11)
        await load()
        assert len(peer.requests) == 10
        assert (await dispatch("/生日订阅列表")).count("待确认") == 2
        print(
            "Verified lost acknowledgement and actual timeout do not duplicate group or private sends"
        )

        peer.group_mode = peer.private_mode = "ok"
        config = context.get_registered_star(PLUGIN).config
        config.update(
            admin_only=False, use_forward=True, max_characters=1, max_forward_characters=1
        )
        config.save_config()
        await load()
        assert "只有管理员" in await dispatch("/生日全量测试", sender=88)
        assert len(peer.requests) == 10
        await dispatch("/生日测试", sender=88, group=8888, deliver=True)
        assert peer.requests[-1]["action"] == "send_group_forward_msg", peer.requests[-1]
        assert str(peer.requests[-1]["params"]["group_id"]) == "8888"
        assert len(peer.requests[-1]["params"]["messages"]) == 4
        await dispatch("/生日测试", group=None, deliver=True)
        assert peer.requests[-1]["action"] == "send_private_forward_msg"
        assert str(peer.requests[-1]["params"]["user_id"]) == "42"
        assert len(peer.requests) == 12
        assert "已退订" in await dispatch("/生日退订", group=None)
        await load()
        assert set(plugin._subscriptions) == {group}
        plugin._service.fetcher.fetch_birthdays.side_effect = ConnectionError("simulated offline")
        refreshed = await dispatch("/生日刷新")
        assert "上次保存" in refreshed and "作品甲" in refreshed
        await advance(days=1)
        assert len(peer.requests) == 13 and peer.requests[-1]["params"]["group_id"] == 1234
        assert "已退订" in await dispatch("/生日退订")
        await load()
        assert not plugin._subscriptions and plugin._next_delay(clock) is None
        print(
            "Verified admin gating with admin_only off, bounded OneBot forwards, offline fallback, unsubscribe and idle scheduler"
        )

    try:
        with (
            patch.object(Metric, "upload", new=AsyncMock()),
            patch(
                "aiohttp.ClientSession._request", side_effect=AssertionError("unexpected network")
            ),
        ):
            await checks()
    finally:
        if plugin:
            await plugin.terminate()
            assert plugin._sched_task.done()


if __name__ == "__main__":
    archive = Path(sys.argv[1]).resolve()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for path in ("plugins", "config"):
            (root / "data" / path).mkdir(parents=True, exist_ok=True)
        os.environ["ASTRBOT_ROOT"] = directory
        sys.path.insert(0, directory)

        async def run():
            from astrbot.core import db_helper, sp

            try:
                await db_helper.initialize()
                await sp.initialize()
                await asyncio.wait_for(exercise(root, archive), timeout=75)
            finally:
                await sp.close()
                await db_helper.engine.dispose()

        asyncio.run(run())
    from astrbot import __version__

    print(f"AstrBot {__version__} ZIP install and simulated OneBot checks passed.")
