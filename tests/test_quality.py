import unittest
from unittest.mock import AsyncMock, patch

import httpx
import main


class DataQualityTests(unittest.TestCase):
    def test_band_handles_missing_aqi(self):
        self.assertEqual(main.band(None), "Unknown")

    def test_weather_summary_marks_missing_values(self):
        current, summary = main._weather_summary(None, "2026-11-28T10:00")
        self.assertIsNone(current["temp_c"])
        self.assertIsNone(summary["avg_wind_kmh"])
        self.assertIsNone(summary["max_rain_chance_pct"])

    def test_outlook_requires_six_valid_hours(self):
        data = {"hourly": {"time": [f"2026-11-28T{i:02d}:00" for i in range(5)],
                           "us_aqi": [30, 35, 40, 45, 50]}}
        self.assertIsNone(main._series_outlook(data, "2026-11-28T00:00"))

    def test_fallback_survives_missing_weather_and_pollutants(self):
        data = {
            "location": "Test City", "observation_time_local": "2026-11-28T10:00",
            "timezone": "Asia/Kolkata",
            "current": {"us_aqi": None, "pm2_5": None, "pm10": None,
                        "nitrogen_dioxide": None, "sulphur_dioxide": None,
                        "ozone": None, "carbon_monoxide": None},
            "weather_now": {"wind_kmh": None},
            "weather_24h": {"max_rain_chance_pct": None},
            "outlook_24h": None,
        }
        report = main.fallback(data)
        self.assertIn("unavailable", report["final"]["weather_impact"].lower())
        self.assertTrue(report["final"]["confidence"]["missing_data"])


class OptionalWeatherTests(unittest.IsolatedAsyncioTestCase):
    async def test_weather_failure_does_not_block_air_quality(self):
        air = {
            "timezone": "Asia/Kolkata",
            "current": {"time": "2026-11-28T10:00", "us_aqi": 72, "pm2_5": 18,
                        "pm10": 30, "nitrogen_dioxide": 10, "sulphur_dioxide": 2,
                        "ozone": 40, "carbon_monoxide": 200},
            "hourly": {"time": [f"2026-11-28T{i:02d}:00" for i in range(24)],
                       "us_aqi": [72] * 24},
        }
        with patch.object(main, "get_json", new=AsyncMock(side_effect=[air, httpx.HTTPStatusError(
            "rate limited", request=httpx.Request("GET", "https://weather.invalid"),
            response=httpx.Response(429, request=httpx.Request("GET", "https://weather.invalid"))
        )])):
            result = await main.collect_at_coordinates(13.08, 80.27, "Chennai")
        self.assertEqual(result["current"]["us_aqi"], 72)
        self.assertEqual(result["data_quality"]["weather"], "unavailable")
        self.assertIsNone(result["weather_now"]["temp_c"])


class ApiValidationTests(unittest.TestCase):
    def test_location_rejects_out_of_range_coordinates(self):
        from fastapi.testclient import TestClient
        client = TestClient(main.app)
        response = client.get("/api/location?lat=120&lon=0")
        self.assertEqual(response.status_code, 422)

    def test_city_query_rejects_markup_input(self):
        from fastapi.testclient import TestClient
        client = TestClient(main.app)
        response = client.get("/api/report", params={"city": "<script>alert(1)</script>"})
        self.assertEqual(response.status_code, 422)

    def test_health_route_is_available(self):
        from fastapi.testclient import TestClient
        client = TestClient(main.app)
        response = client.get("/")
        self.assertEqual(response.status_code, 200)


    def test_api_rate_limit_returns_429(self):
        from fastapi.testclient import TestClient
        main.RATE_LIMITS.clear()
        with patch.object(main, "RATE_LIMIT_REQUESTS", 2):
            client = TestClient(main.app)
            client.get("/api/not-a-route")
            client.get("/api/not-a-route")
            response = client.get("/api/not-a-route")
        self.assertEqual(response.status_code, 429)
        self.assertIn("Retry-After", response.headers)
        main.RATE_LIMITS.clear()


if __name__ == "__main__":
    unittest.main()
