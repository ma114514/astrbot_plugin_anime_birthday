import asyncio
import datetime as dt
import sqlite3
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from birthday_service import BirthdayService
from moegirl_api import FetchResult
from storage import BEIJING, Attempt, BirthdayEntry, BirthdayStore, Subscription, date_key

CHARACTERS = [
    {
        "name": "角色 A",
        "origin": "作品 A",
        "work_type": "game_anime",
        "url": "https://example.test/A",
    },
    {"name": "角色 B", "origin": "", "work_type": "unknown", "url": "https://example.test/B"},
]


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = BirthdayStore(self.temp.name)

        self.now = dt.datetime(2026, 9, 5, 9, tzinfo=BEIJING)

    def reopen(self):
        store = BirthdayStore(self.temp.name)
        store.initialize()
        return store

    def test_initialize_keeps_subscriptions_and_cached_data(self):
        store = self.reopen()
        info = store.subscribe("one", "anime")
        store.put_day("09-05", BirthdayEntry(CHARACTERS, time.time()))
        store.put_work("作品 A", "game", self.now.timestamp())
        restarted = self.reopen()
        self.assertEqual(restarted.subscriptions(), {"one": info})
        self.assertEqual(restarted.get_day("09-05").characters, CHARACTERS)
        self.assertEqual(restarted.get_work("作品 A"), ("game", self.now.timestamp()))

    def test_daily_limit_and_retry_deadline_survive_restart(self):
        store = self.reopen()
        info = store.subscribe("one", "all")
        now = self.now
        for count in range(1, 4):
            won, info = store.begin_attempt("one", info, now)
            self.assertTrue(won)
            self.assertEqual(info.attempt, Attempt("2026-09-05", count, None))
            self.assertIsNone(info.delay(now))
            failed_at = now + dt.timedelta(seconds=28)
            store.finish_attempt("one", info.attempt, False, failed_at)
            store = self.reopen()
            info = store.subscriptions()["one"]
            self.assertEqual(
                info.attempt, Attempt("2026-09-05", count, failed_at.timestamp() + 600)
            )
            before = failed_at + dt.timedelta(seconds=599)
            self.assertFalse(store.begin_attempt("one", info, before)[0])
            now = before + dt.timedelta(seconds=1)
            self.assertEqual(info.delay(now), 0 if count < 3 else None)
        self.assertFalse(store.begin_attempt("one", info, now)[0])
        tomorrow = self.now + dt.timedelta(days=1)
        won, next_info = store.begin_attempt("one", info, tomorrow)
        self.assertTrue(won)
        self.assertEqual(next_info.attempt, Attempt("2026-09-06", 1, None))
        # A late failure from yesterday cannot undo the new reservation.
        store.finish_attempt("one", info.attempt, False, tomorrow)
        self.assertEqual(store.subscriptions()["one"], next_info)

    def test_midnight_in_beijing_clears_yesterdays_wait_even_with_utc_input(self):
        store = self.reopen()
        info = store.subscribe("one", "all")
        now = dt.datetime(2026, 12, 31, 15, 59, tzinfo=dt.timezone.utc)
        _, info = store.begin_attempt("one", info, now, failed=True)
        self.assertEqual(info.attempt.day, "2026-12-31")
        self.assertEqual(info.delay(now), 600)
        midnight = now + dt.timedelta(minutes=1)
        self.assertEqual(info.delay(midnight), 0)
        _, info = store.begin_attempt("one", info, midnight)
        self.assertEqual(info.attempt, Attempt("2027-01-01", 1, None))

    def test_concurrent_stores_only_one_can_reserve_each_attempt(self):
        store = self.reopen()
        info = store.subscribe("one", "all")
        now = self.now
        for i in range(1, 4):
            with ThreadPoolExecutor(max_workers=6) as pool:
                workers = [
                    pool.submit(BirthdayStore(self.temp.name).begin_attempt, "one", info, now)
                    for _ in range(12)
                ]
                results = [worker.result(timeout=15) for worker in workers]
            self.assertEqual(sum(won for won, _ in results), 1)
            self.assertEqual({row.attempt.count for _, row in results}, {i})
            info = store.finish_attempt("one", results[0][1].attempt, False, now)
            now += dt.timedelta(minutes=10)
        self.assertFalse(store.begin_attempt("one", info, now)[0])

    def test_changed_subscription_preserves_failure_and_refuses_stale_worker(self):
        store = self.reopen()
        old = store.subscribe("one", "all")
        changed = store.subscribe("one", "gal")
        self.assertEqual(store.begin_attempt("one", old, self.now), (False, changed))
        _, failed = store.begin_attempt("one", changed, self.now, failed=True)
        current = store.subscribe("one", "game")
        self.assertEqual(current.attempt, failed.attempt)
        self.assertEqual(current.delay(self.now), 600)
        store.unsubscribe("one")
        self.assertNotIn("one", self.reopen().subscriptions())
        self.assertEqual(store.begin_attempt("one", current, self.now), (False, None))
        with closing(store._connect()) as db:
            self.assertFalse(db.execute("SELECT * FROM daily_attempts").fetchall())

    def test_interrupted_send_blocks_retry_but_pre_send_cancel_restores_previous(self):
        store = self.reopen()
        info = store.subscribe("one", "all")
        _, failed = store.begin_attempt("one", info, self.now, failed=True)
        now = self.now + dt.timedelta(minutes=10)
        _, reserved = store.begin_attempt("one", failed, now)
        resumed = self.reopen().subscriptions()["one"]
        self.assertEqual(resumed, reserved)
        self.assertIsNone(resumed.delay(now + dt.timedelta(hours=1)))
        store.cancel_unsent("one", reserved.attempt, failed.attempt)
        self.assertEqual(store.subscriptions()["one"], failed)
        _, reserved = store.begin_attempt("one", failed, now)
        store.finish_attempt("one", reserved.attempt, True, now)
        store.cancel_unsent("one", reserved.attempt, failed.attempt)
        self.assertEqual(store.subscriptions()["one"], Subscription("all", "2026-09-05"))

    def test_corrupt_day_is_not_served_and_other_days_survive(self):
        self.store.initialize()
        self.store.put_day("09-05", BirthdayEntry(CHARACTERS, time.time()))
        with closing(sqlite3.connect(self.store.path)) as db, db:
            db.execute("INSERT INTO birthdays VALUES ('09-06', 'broken-json', 0, 1)")
        self.assertIsNone(self.store.get_day("09-06"))
        self.assertEqual(self.store.get_day("09-05").characters, CHARACTERS)

    def test_date_validation_and_leap_day(self):
        self.assertEqual(date_key(2, 29), "02-29")
        for month, day in ((2, 30), (4, 31), (0, 1), (13, 1), (1, 0)):
            with self.assertRaises(ValueError):
                date_key(month, day)

    def test_subscription_change_preserves_last_sent(self):
        self.store.initialize()
        info = self.store.subscribe("one", "all")
        _, current = self.store.begin_attempt("one", info, self.now)
        self.store.finish_attempt("one", current.attempt, True, self.now)
        self.store.subscribe("one", "gal")
        self.assertEqual(self.store.subscriptions()["one"], Subscription("gal", "2026-09-05"))


class CacheTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = BirthdayStore(self.temp.name)
        self.store.initialize()
        self.fetcher = AsyncMock()
        self.fetcher.fetch_birthdays.return_value = FetchResult(CHARACTERS)
        self.service = BirthdayService(self.store, self.fetcher)
        self.addAsyncCleanup(self.service.close)

    async def test_parallel_queries_fetch_once_and_persist_across_restart(self):
        results = await asyncio.gather(*(self.service.get(9, 5) for _ in range(50)))
        self.assertTrue(all(r.characters == CHARACTERS for r in results))
        self.fetcher.fetch_birthdays.assert_awaited_once_with(9, 5)
        offline = AsyncMock()
        offline.fetch_birthdays.side_effect = ConnectionError("offline")
        restarted = BirthdayService(BirthdayStore(self.temp.name), offline)
        self.addAsyncCleanup(restarted.close)
        self.assertEqual((await restarted.get(9, 5)).characters, CHARACTERS)
        offline.fetch_birthdays.assert_not_awaited()

    async def test_empty_results_are_cached(self):
        self.fetcher.fetch_birthdays.return_value = FetchResult([])
        await self.service.get(2, 29)
        await self.service.get(2, 29)
        self.fetcher.fetch_birthdays.assert_awaited_once()
        self.assertEqual(self.store.get_day("02-29").characters, [])

    async def test_stale_cache_survives_network_failure_with_cooldown(self):
        old = BirthdayEntry(CHARACTERS, time.time() - 40 * 86400)
        self.store.put_day("09-05", old)
        self.fetcher.fetch_birthdays.side_effect = ConnectionError("offline")
        for _ in range(3):
            result = await self.service.get(9, 5)
            self.assertEqual(result, old)
        self.fetcher.fetch_birthdays.assert_awaited_once()
        self.assertEqual(self.store.get_day("09-05"), old)

    async def test_failure_without_cache_is_not_stored_as_empty(self):
        self.fetcher.fetch_birthdays.side_effect = ConnectionError("forbidden")
        for _ in range(2):
            with self.assertRaises(ConnectionError):
                await self.service.get(9, 5)
        self.assertIsNone(self.store.get_day("09-05"))
        self.fetcher.fetch_birthdays.assert_awaited_once()

    async def test_partial_refresh_does_not_replace_previous_data(self):
        old = BirthdayEntry(CHARACTERS, time.time() - 40 * 86400)
        self.store.put_day("09-05", old)
        self.fetcher.fetch_birthdays.return_value = FetchResult(CHARACTERS[:1], complete=False)
        self.assertEqual(await self.service.get(9, 5), old)
        self.assertEqual(self.store.get_day("09-05"), old)

    async def test_first_partial_result_has_short_expiry(self):
        self.fetcher.fetch_birthdays.return_value = FetchResult(CHARACTERS, complete=False)
        result = await self.service.get(9, 5)
        self.assertFalse(result.complete)
        self.assertTrue(self.service.is_fresh(result))
        self.assertFalse(self.service.is_fresh(BirthdayEntry(CHARACTERS, time.time() - 601, False)))

    async def test_cancelling_one_waiter_does_not_cancel_shared_fetch(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def fetch(*args):
            started.set()
            await release.wait()
            return FetchResult(CHARACTERS)

        self.fetcher.fetch_birthdays.side_effect = fetch
        one = asyncio.create_task(self.service.get(9, 5))
        await started.wait()
        two = asyncio.create_task(self.service.get(9, 5))
        await asyncio.sleep(0)
        one.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await one
        release.set()
        self.assertEqual((await two).characters, CHARACTERS)
        self.fetcher.fetch_birthdays.assert_awaited_once()

    async def test_memory_eviction_preserves_disk_cache_and_hot_path_no_io(self):
        self.service.memory_days = 2
        for day in (1, 2, 3):
            await self.service.get(9, day)
        self.assertEqual(list(self.service._memory), ["09-02", "09-03"])
        await self.service.get(9, 1)
        self.assertEqual(self.fetcher.fetch_birthdays.await_count, 3)
        original = self.store.get_day
        self.store.get_day = lambda day: self.fail("hot path touched disk")
        for _ in range(1000):
            await self.service.get(9, 1)
        self.store.get_day = original
        self.assertEqual(self.store.stats()["days"], 3)

    async def test_force_refresh_replaces_successful_data(self):
        await self.service.get(9, 5)
        self.fetcher.fetch_birthdays.return_value = FetchResult(CHARACTERS[:1])
        await self.service.get(9, 5, force=True)
        self.assertEqual(self.fetcher.fetch_birthdays.await_count, 2)
        self.assertEqual(self.store.get_day("09-05").characters, CHARACTERS[:1])

    async def test_forced_failure_reports_fallback_even_when_cache_is_fresh(self):
        first = await self.service.get(9, 5)
        self.fetcher.fetch_birthdays.side_effect = ConnectionError("offline")
        fallback = await self.service.get(9, 5, force=True)
        self.assertTrue(fallback.fallback)
        self.assertEqual(fallback.fetched_at, first.fetched_at)
        self.assertFalse(self.store.get_day("09-05").fallback)

    async def test_close_cancels_fetches_and_closes_http(self):
        started = asyncio.Event()

        async def fetch(*args):
            started.set()
            await asyncio.Event().wait()

        self.fetcher.fetch_birthdays.side_effect = fetch
        task = asyncio.create_task(self.service.get(9, 5))
        await started.wait()
        await self.service.close()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.service._inflight)
        self.fetcher.close.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
