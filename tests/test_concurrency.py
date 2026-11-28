import asyncio
import unittest
from unittest.mock import AsyncMock, patch

import main


class ConcurrentReportsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        main.CACHE.clear()
        main.CITY_REQUEST_LOCKS.clear()

    async def test_same_city_requests_share_one_fetch(self):
        async def collect_city(_city):
            await asyncio.sleep(0.02)
            return {"current": {"us_aqi": 60}}

        collect = AsyncMock(side_effect=collect_city)
        with patch.object(main, "collect", collect), patch.object(
            main, "llm_report", AsyncMock(return_value=None)
        ), patch.object(main, "fallback", return_value={"final": {}}):
            results = await asyncio.gather(*(main.report(city="Chennai") for _ in range(10)))

        self.assertEqual(collect.await_count, 1)
        self.assertTrue(all(result == results[0] for result in results))
        self.assertEqual(main.CITY_REQUEST_LOCKS, {})

    async def test_cache_size_is_bounded(self):
        for index in range(main.CACHE_MAX_ENTRIES + 1):
            main.set_cached_report(str(index), {"id": index})

        self.assertEqual(len(main.CACHE), main.CACHE_MAX_ENTRIES)
        self.assertNotIn("0", main.CACHE)