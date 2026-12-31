"""Read the public birthday category and at most one character. No bot account is used."""

import asyncio
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from moegirl_api import BASE_URL, MoegirlBirthdayFetcher
from storage import BEIJING


async def main():
    today = dt.datetime.now(BEIJING).date()
    fetcher = MoegirlBirthdayFetcher()
    try:
        sample = await fetcher.fetch_birthdays(today.month, today.day, limit=1)
        if not sample.complete:
            raise RuntimeError("角色或作品页读取不完整")
        if not sample.characters:
            print(f"{today} 公开生日分类读取成功，当天分类为空。")
            return
        (item,) = sample.characters
        if not item["name"] or not item["url"].startswith(BASE_URL + "/"):
            raise RuntimeError("生日条目缺少名称或来源链接")
        print(f"{today} 公开生日分类读取成功，抽查 1 条，作品类型 {item['work_type']}。")
    finally:
        await fetcher.close()


if __name__ == "__main__":
    asyncio.run(main())
