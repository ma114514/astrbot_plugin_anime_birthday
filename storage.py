"""本地 SQLite 存储。同步方法由调用方放入 asyncio.to_thread 执行。"""

import datetime as dt
import json
import logging
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field, replace
from pathlib import Path

logger = logging.getLogger(__name__)
WORK_TYPES = {"gal", "gal_anime", "game", "game_anime", "anime", "other", "unknown"}
BEIJING = dt.timezone(dt.timedelta(hours=8))
MAX_ATTEMPTS = 3
RETRY_SECONDS = 600


@dataclass(frozen=True)
class Attempt:
    day: str
    count: int
    # A missing deadline means we may already have sent the message.
    retry_at: float | None


@dataclass(frozen=True)
class Subscription:
    feed: str
    last_sent: str
    attempt: Attempt | None = None

    def delay(self, now: dt.datetime) -> float | None:
        """Seconds to wait. None means no more automatic sends today."""
        today = now.astimezone(BEIJING).date().isoformat()
        if self.last_sent >= today:
            return None
        attempt = self.attempt
        if attempt is None or attempt.day < today:
            return 0
        if attempt.day > today or attempt.retry_at is None or attempt.count >= MAX_ATTEMPTS:
            return None
        return max(0, attempt.retry_at - now.timestamp())


def date_key(month: int, day: int) -> str:
    # 使用闰年校验，允许查询 2 月 29 日。
    dt.date(2000, month, day)
    return f"{month:02d}-{day:02d}"


def clean_characters(items: object) -> list[dict]:
    if not isinstance(items, list):
        raise TypeError("角色缓存必须是列表")
    result = []
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            raise TypeError("角色缓存格式无效")
        result.append(
            {
                "name": item["name"],
                "origin": item.get("origin") if isinstance(item.get("origin"), str) else "",
                "url": item.get("url") if isinstance(item.get("url"), str) else "",
                "work_type": item.get("work_type")
                if isinstance(item.get("work_type"), str) and item.get("work_type") in WORK_TYPES
                else "unknown",
            }
        )
    return result


@dataclass(frozen=True)
class BirthdayEntry:
    characters: list[dict]
    fetched_at: float
    complete: bool = True
    fallback: bool = field(default=False, compare=False)


class BirthdayStore:
    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.path = self.data_dir / "birthdays.sqlite3"

    def _connect(self):
        # 每次操作独立连接，不在默认线程池之间共享连接或长期占用文件句柄。
        db = sqlite3.connect(self.path, timeout=10)
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def initialize(self):
        self.data_dir.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS birthdays (
                    day TEXT PRIMARY KEY, characters TEXT NOT NULL,
                    fetched_at REAL NOT NULL, complete INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS works (
                    origin TEXT PRIMARY KEY, work_type TEXT NOT NULL,
                    fetched_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS subscriptions (
                    umo TEXT PRIMARY KEY, feed TEXT NOT NULL, last_sent TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS daily_attempts (
                    umo TEXT PRIMARY KEY REFERENCES subscriptions(umo) ON DELETE CASCADE,
                    day TEXT NOT NULL, attempts INTEGER NOT NULL, retry_at REAL
                );
            """)

    def get_day(self, day: str) -> BirthdayEntry | None:
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT characters, fetched_at, complete FROM birthdays WHERE day=?", (day,)
            ).fetchone()
        if row is None:
            return None
        try:
            return BirthdayEntry(clean_characters(json.loads(row[0])), float(row[1]), bool(row[2]))
        except (ValueError, TypeError) as exc:
            logger.warning("忽略损坏的 %s 生日缓存: %s", day, exc)
            return None

    def put_day(self, day: str, entry: BirthdayEntry):
        payload = json.dumps(entry.characters, ensure_ascii=False, separators=(",", ":"))
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT OR REPLACE INTO birthdays VALUES (?, ?, ?, ?)",
                (day, payload, entry.fetched_at, int(entry.complete)),
            )

    def get_work(self, origin: str) -> tuple[str, float] | None:
        with closing(self._connect()) as db:
            return db.execute(
                "SELECT work_type, fetched_at FROM works WHERE origin=?", (origin,)
            ).fetchone()

    def put_work(self, origin: str, kind: str, fetched_at: float):
        with closing(self._connect()) as db, db:
            db.execute("INSERT OR REPLACE INTO works VALUES (?, ?, ?)", (origin, kind, fetched_at))

    _SUBSCRIPTIONS = """
        SELECT s.umo, s.feed, s.last_sent, d.day, d.attempts, d.retry_at
        FROM subscriptions s LEFT JOIN daily_attempts d ON d.umo=s.umo
    """

    @staticmethod
    def _decode(row) -> Subscription:
        _, feed, last_sent, day, count, retry_at = row
        attempt = Attempt(day, count, retry_at) if day is not None else None
        return Subscription(feed, last_sent, attempt)

    def _subscription(self, db, umo: str) -> Subscription | None:
        row = db.execute(self._SUBSCRIPTIONS + " WHERE s.umo=?", (umo,)).fetchone()
        return self._decode(row) if row else None

    def subscriptions(self) -> dict[str, Subscription]:
        with closing(self._connect()) as db:
            return {row[0]: self._decode(row) for row in db.execute(self._SUBSCRIPTIONS)}

    def subscribe(self, umo: str, feed: str) -> Subscription:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT INTO subscriptions (umo, feed) VALUES (?, ?) "
                "ON CONFLICT(umo) DO UPDATE SET feed=excluded.feed",
                (umo, feed),
            )
            return self._subscription(db, umo)

    def unsubscribe(self, umo: str):
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM subscriptions WHERE umo=?", (umo,))

    def begin_attempt(
        self, umo: str, expected: Subscription, now: dt.datetime, *, failed: bool = False
    ) -> tuple[bool, Subscription | None]:
        """Reserve one send or count a preparation failure. Recheck under the write lock."""
        day = now.astimezone(BEIJING).date().isoformat()
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            current = self._subscription(db, umo)
            if current is None or current != expected or current.delay(now) != 0:
                return False, current
            old = current.attempt
            count = old.count + 1 if old and old.day == day else 1
            retry_at = now.timestamp() + RETRY_SECONDS if failed else None
            db.execute(
                """INSERT INTO daily_attempts (umo, day, attempts, retry_at) VALUES (?, ?, ?, ?)
                   ON CONFLICT(umo) DO UPDATE SET
                   day=excluded.day, attempts=excluded.attempts, retry_at=excluded.retry_at""",
                (umo, day, count, retry_at),
            )
            return True, replace(current, attempt=Attempt(day, count, retry_at))

    def finish_attempt(
        self, umo: str, attempt: Attempt, sent: bool, now: dt.datetime
    ) -> Subscription | None:
        """Only the active attempt may update the subscription's delivery state."""
        with closing(self._connect()) as db, db:
            key = umo, attempt.day, attempt.count
            pending = "WHERE umo=? AND day=? AND attempts=? AND retry_at IS NULL"
            if sent:
                if db.execute("DELETE FROM daily_attempts " + pending, key).rowcount:
                    db.execute(
                        "UPDATE subscriptions SET last_sent=? WHERE umo=?", (attempt.day, umo)
                    )
            else:
                db.execute(
                    "UPDATE daily_attempts SET retry_at=? " + pending,
                    (now.timestamp() + RETRY_SECONDS, *key),
                )
            return self._subscription(db, umo)

    def cancel_unsent(self, umo: str, attempt: Attempt, previous: Attempt | None):
        """Cancellation during the reservation write, before calling the platform."""
        with closing(self._connect()) as db, db:
            deleted = db.execute(
                """DELETE FROM daily_attempts
                   WHERE umo=? AND day=? AND attempts=? AND retry_at IS NULL""",
                (umo, attempt.day, attempt.count),
            ).rowcount
            if deleted and previous is not None:
                db.execute(
                    "INSERT INTO daily_attempts (umo, day, attempts, retry_at) VALUES (?, ?, ?, ?)",
                    (umo, previous.day, previous.count, previous.retry_at),
                )

    def stats(self) -> dict:
        with closing(self._connect()) as db:
            days = characters = 0
            # 无需 SQLite 的可选 JSON 扩展；逐行读取，不把全年数据载入内存。
            for (payload,) in db.execute("SELECT characters FROM birthdays"):
                days += 1
                try:
                    items = json.loads(payload)
                    characters += len(items) if isinstance(items, list) else 0
                except ValueError:
                    continue
            works = db.execute("SELECT COUNT(*) FROM works").fetchone()[0]
        return {
            "days": days,
            "characters": characters,
            "works": works,
            "bytes": self.path.stat().st_size,
        }
