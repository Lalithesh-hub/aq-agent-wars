import unittest
from unittest.mock import AsyncMock, patch
import httpx
import main


class WeatherResilienceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        main.WEATHER_CACHE.clear()

    async def test_weather_429_returns_unavailable_instead_of_raising(self):
        request = httpx.Request("GET", main.WX)
        response = httpx.Response(429, request=request)
        error = httpx.HTTPStatusError("rate limited", request=request, response=response)
        with patch.object(main, "get_json", AsyncMock(side_effect=error)):
            result = await main.fetch_weather(AsyncMock(), 13.08, 80.27, "2026-11-28T10:00")
        self.assertEqual(result["weather_status"], "unavailable")
        self.assertIsNone(result["weather_now"]["temp_c"])

    async def test_weather_success_is_cached(self):
        payload = {
            "current": {"temperature_2m": 30, "relative_humidity_2m": 60, "precipitation": 0,
                        "wind_speed_10m": 7, "wind_direction_10m": 90},
            "hourly": {"time": ["2026-11-28T10:00"], "precipitation_probability": [10],
                       "wind_speed_10m": [7]},
        }
        fetch = AsyncMock(return_value=payload)
        with patch.object(main, "get_json", fetch):
            first = await main.fetch_weather(AsyncMock(), 13.08, 80.27, "2026-11-28T10:00")
            second = await main.fetch_weather(AsyncMock(), 13.08, 80.27, "2026-11-28T10:00")
        self.assertEqual(first["weather_status"], "live")
        self.assertEqual(second["weather_now"]["temp_c"], 30)
        self.assertEqual(fetch.await_count, 1)


class FallbackSafetyTests(unittest.TestCase):
    def test_fallback_survives_missing_weather_and_aqi(self):
        data = {
            "current": {"us_aqi": None, "pm2_5": None, "pm10": None,
                        "nitrogen_dioxide": None, "sulphur_dioxide": None,
                        "ozone": None, "carbon_monoxide": None},
            "outlook_24h": None,
            "weather_now": {"wind_kmh": None},
            "weather_24h": {"max_rain_chance_pct": None},
            "location": "Test City", "observation_time_local": "10:00", "timezone": "Asia/Kolkata",
        }
        report = main.fallback(data)
        self.assertIn("unavailable", report["final"]["health_risk"].lower())
        self.assertIn("unavailable", report["final"]["weather_impact"].lower())


if __name__ == "__main__":
    unittest.main()
