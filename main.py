"""Agent Wars: AI Air Quality Assistant (FastAPI backend).

Flow: city -> geocode -> live air quality + weather (Open-Meteo)
      -> Gemini analysis (if GEMINI_API_KEY is set)
      -> rule-based fallback report if Gemini is missing or fails.
"""
import asyncio, json, logging, os, time
from collections import OrderedDict
from dataclasses import dataclass
import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse

app = FastAPI(title="Agent Wars - Air Quality Assistant", docs_url=None, redoc_url=None)
LOGGER = logging.getLogger(__name__)
HERE = os.path.dirname(os.path.abspath(__file__))
MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
GEO = "https://geocoding-api.open-meteo.com/v1/search"
AQ = "https://air-quality-api.open-meteo.com/v1/air-quality"
WX = "https://api.open-meteo.com/v1/forecast"
TTL = 600  # cache seconds: protects free API limits and keeps repeat demos fast
CACHE_MAX_ENTRIES = 256
MAX_ACTIVE_REQUESTS = 64
MAX_DATA_FETCHES = 8
MAX_LLM_REQUESTS = 4
RATE_LIMIT_WINDOW = 60
RATE_LIMIT_REQUESTS = 90
RATE_LIMIT_CLIENTS_MAX = 2048
RATE_LIMITS: OrderedDict[str, tuple[float, int]] = OrderedDict()
CACHE: OrderedDict[str, tuple[float, dict]] = OrderedDict()
ACTIVE_REQUESTS = asyncio.Semaphore(MAX_ACTIVE_REQUESTS)
DATA_FETCHES = asyncio.Semaphore(MAX_DATA_FETCHES)
LLM_REQUESTS = asyncio.Semaphore(MAX_LLM_REQUESTS)
# Keep aggregate Open-Meteo traffic modest across concurrent visitors.
UPSTREAM_REQUESTS = asyncio.Semaphore(2)


@dataclass
class CityRequestLock:
    lock: asyncio.Lock
    users: int = 0


CITY_REQUEST_LOCKS: dict[str, CityRequestLock] = {}
CITY_REQUEST_LOCKS_GUARD = asyncio.Lock()


STALE_TTL = 6 * 60 * 60  # retain reports for temporary upstream outages


def get_cached_report(key: str, allow_stale: bool = False):
    hit = CACHE.get(key)
    if hit is None:
        return None
    age = time.time() - hit[0]
    if age >= (STALE_TTL if allow_stale else TTL):
        if age >= STALE_TTL:
            CACHE.pop(key, None)
        return None
    CACHE.move_to_end(key)
    if allow_stale and age >= TTL:
        stale = dict(hit[1])
        stale["_cache_status"] = "stale"
        stale["_cache_age_seconds"] = int(age)
        stale["_notice"] = "Showing previously retrieved data because the live data provider is temporarily rate-limiting requests."
        return stale
    return hit[1]


def set_cached_report(key: str, report: dict):
    CACHE[key] = (time.time(), report)
    CACHE.move_to_end(key)
    while len(CACHE) > CACHE_MAX_ENTRIES:
        CACHE.popitem(last=False)


async def acquire_city_request_lock(key: str) -> CityRequestLock:
    async with CITY_REQUEST_LOCKS_GUARD:
        entry = CITY_REQUEST_LOCKS.get(key)
        if entry is None:
            entry = CityRequestLock(asyncio.Lock())
            CITY_REQUEST_LOCKS[key] = entry
        entry.users += 1
        return entry


async def release_city_request_lock(key: str, entry: CityRequestLock):
    async with CITY_REQUEST_LOCKS_GUARD:
        entry.users -= 1
        if entry.users == 0:
            CITY_REQUEST_LOCKS.pop(key, None)

BANDS = [(50, "Good"), (100, "Moderate"), (150, "Unhealthy for Sensitive Groups"),
         (200, "Unhealthy"), (300, "Very Unhealthy"), (10**9, "Hazardous")]
# WHO 24h guideline values (ug/m3) used to find the dominant pollutant
WHO = {"pm2_5": 15, "pm10": 45, "nitrogen_dioxide": 25, "sulphur_dioxide": 40,
       "ozone": 100, "carbon_monoxide": 4000}
NAMES = {"pm2_5": "PM2.5", "pm10": "PM10", "nitrogen_dioxide": "NO2",
         "sulphur_dioxide": "SO2", "ozone": "O3", "carbon_monoxide": "CO"}
HEALTH = {
    "Good": "Air is clean. Everyone can enjoy normal outdoor activity.",
    "Moderate": "Fine for most people. Unusually sensitive people (asthma, heart or lung conditions) may notice symptoms during long, hard exercise outdoors.",
    "Unhealthy for Sensitive Groups": "Children, older adults and people with asthma or heart/lung conditions should reduce long or heavy outdoor exertion.",
    "Unhealthy": "Everyone may start to feel effects. Sensitive groups should stay indoors where possible; others should limit hard outdoor exercise.",
    "Very Unhealthy": "Health warning: avoid outdoor exertion for everyone, keep children and older adults indoors.",
    "Hazardous": "Emergency conditions: stay indoors, keep windows closed, use a well-fitted N95 mask if you must go out.",
    "Unknown": "The air-quality index is unavailable, so health risk cannot be classified. Check an official local monitoring source.",
}


def band(aqi):
    return "Unknown" if aqi is None else next(n for m, n in BANDS if aqi <= m)


async def get_json(c, url, params):
    """Fetch JSON with bounded concurrency and retries for transient provider limits."""
    last_error = None
    for attempt in range(3):
        try:
            async with UPSTREAM_REQUESTS:
                r = await c.get(url, params=params)
            if r.status_code == 429 or r.status_code in (500, 502, 503, 504):
                if attempt == 2:
                    r.raise_for_status()
                retry_after = r.headers.get("Retry-After")
                try:
                    delay = min(max(float(retry_after), 1.0), 12.0) if retry_after else 1.5 * (2 ** attempt)
                except ValueError:
                    delay = 1.5 * (2 ** attempt)
                await asyncio.sleep(delay)
                continue
            r.raise_for_status()
            return r.json()
        except httpx.HTTPStatusError as exc:
            last_error = exc
            if exc.response.status_code not in (429, 500, 502, 503, 504) or attempt == 2:
                raise
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            last_error = exc
            if attempt == 2:
                raise
            await asyncio.sleep(1.0 * (2 ** attempt))
    if last_error:
        raise last_error
    raise httpx.HTTPError("Upstream request failed after retries")



AQ_CURRENT = "us_aqi,pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone"
WX_CURRENT = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m"


def _series_outlook(aq: dict, now: str):
    hourly = aq.get("hourly") or {}
    times, values = hourly.get("time") or [], hourly.get("us_aqi") or []
    idx = next((i for i, t in enumerate(times) if t >= now), 0)
    values = [v for v in values[idx:idx + 24] if isinstance(v, (int, float))]
    if len(values) < 6:
        return None
    delta = values[-1] - values[0]
    return {"hours_covered": len(values), "aqi_min": min(values), "aqi_max": max(values),
            "aqi_start": values[0], "aqi_end": values[-1],
            "trend": "worsening" if delta > 10 else "improving" if delta < -10 else "steady"}


def _weather_summary(wx: dict | None, now: str):
    if not wx:
        return ({"temp_c": None, "humidity_pct": None, "rain_mm": None,
                 "wind_kmh": None, "wind_dir_deg": None},
                {"max_rain_chance_pct": None, "avg_wind_kmh": None})
    current = wx.get("current") or {}
    hourly = wx.get("hourly") or {}
    times = hourly.get("time") or []
    idx = next((i for i, t in enumerate(times) if t >= now), 0)
    rain = [v for v in (hourly.get("precipitation_probability") or [])[idx:idx + 24] if isinstance(v, (int, float))]
    wind = [v for v in (hourly.get("wind_speed_10m") or [])[idx:idx + 24] if isinstance(v, (int, float))]
    return (
        {"temp_c": current.get("temperature_2m"), "humidity_pct": current.get("relative_humidity_2m"),
         "rain_mm": current.get("precipitation"), "wind_kmh": current.get("wind_speed_10m"),
         "wind_dir_deg": current.get("wind_direction_10m")},
        {"max_rain_chance_pct": max(rain) if rain else None,
         "avg_wind_kmh": round(sum(wind) / len(wind), 1) if wind else None},
    )


async def collect_at_coordinates(lat: float, lon: float, location: str) -> dict:
    """Shared collector: air quality is essential; weather is optional enrichment."""
    async with DATA_FETCHES:
        async with httpx.AsyncClient(timeout=15) as client:
            aq = await get_json(client, AQ, {
                "latitude": lat, "longitude": lon, "timezone": "auto", "forecast_days": 2,
                "current": AQ_CURRENT, "hourly": "us_aqi",
            })
            try:
                wx = await get_json(client, WX, {
                    "latitude": lat, "longitude": lon, "timezone": "auto", "forecast_days": 2,
                    "current": WX_CURRENT, "hourly": "precipitation_probability,wind_speed_10m",
                })
            except (httpx.HTTPError, KeyError, ValueError, asyncio.TimeoutError) as exc:
                LOGGER.info("Weather enrichment unavailable; returning air-quality report only: %s", exc)
                wx = None

    current = aq.get("current") or {}
    now = current.get("time")
    if not now:
        raise ValueError("Air-quality provider returned no observation time")
    weather_now, weather_24h = _weather_summary(wx, now)
    return {
        "location": location, "coordinates": [lat, lon],
        "observation_time_local": now, "timezone": aq.get("timezone", "unknown"),
        "source": "Open-Meteo Air Quality API (CAMS atmospheric model: modelled, not a ground-station reading)",
        "current": {key: current.get(key) for key in ["us_aqi", *NAMES]},
        "units": "ug/m3 for pollutants; US AQI scale",
        "weather_now": weather_now, "weather_24h": weather_24h,
        "outlook_24h": _series_outlook(aq, now),
        "data_quality": {"air_quality": "available", "weather": "available" if wx else "unavailable"},
    }


async def collect(city: str) -> dict:
    """Resolve a city, then use the shared coordinate collector."""
    async with DATA_FETCHES:
        async with httpx.AsyncClient(timeout=15) as client:
            geo = await get_json(client, GEO, {"name": city, "count": 1})
    results = geo.get("results") or []
    if not results:
        raise HTTPException(404, f"Could not find a place called '{city}'. Check the spelling.")
    place = results[0]
    label = ", ".join(x for x in [place.get("name"), place.get("admin1"), place.get("country")] if x)
    return await collect_at_coordinates(float(place["latitude"]), float(place["longitude"]), label)


async def collect_coordinates(lat: float, lon: float) -> dict:
    return await collect_at_coordinates(lat, lon, f"Current location ({lat:.4f}, {lon:.4f})")


SYSTEM = """You are an AI Air Quality Intelligence System running a six-agent debate. Agents:
1 Air Quality Researcher (pollutants, sources, trends), 2 Health Expert (risks for children, elderly, sensitive people; never diagnose),
3 Environmental Scientist (causes, long-term fixes), 4 Weather Analyst (wind, humidity, rain, temperature effects; will pollution improve or worsen),
5 Critical Debater (challenges all others, flags missing data and unsupported claims), 6 Chief Decision Maker (resolves disagreements, ranks actions by urgency).
Protocol: each agent analyses the DATA independently; the Critical Debater challenges; agents revise only if evidence supports it; the Chief produces one final report.
RULES: use ONLY the supplied DATA. Never invent measurements. Always state the location and observation time. The data is MODELLED (satellite/atmospheric model), not a ground monitor, so say so and tell the user to confirm with a local station (CPCB/TNPCB in India) before high-stakes decisions. Label forecasts as forecasts and judgement as estimates. Use simple language for ordinary people. If a value is null, say it is unavailable.
Respond with ONLY valid JSON (no markdown) in this exact shape:
{"agent_reports":{"researcher":str,"health":str,"scientist":str,"weather":str,"critic":str,"chief":str},
"debate":[{"speaker":str,"challenge":str,"revision":str}],
"final":{"summary":str,"contributors":[str],"health_risk":str,"weather_impact":str,"outlook":str,
"precautions":[{"urgency":"High|Medium|Low","action":str}],"improvements":[str],
"confidence":{"score":int 0-100,"missing_data":[str]}}}
Keep each string under 60 words; 2-4 debate items; 3-5 precautions ordered by urgency."""


async def llm_report(data: dict):
    key = os.getenv("GEMINI_API_KEY")
    if not key:
        return None
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{MODEL}:generateContent"
    async with LLM_REQUESTS:
        async with httpx.AsyncClient(timeout=60) as c:
            r = await c.post(url, headers={"x-goog-api-key": key}, json={
                "systemInstruction": {"parts": [{"text": SYSTEM}]},
                "contents": [{"role": "user", "parts": [{"text": "DATA:\n" + json.dumps(data)}]}],
                "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"}
            })
            r.raise_for_status()
    text = r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
    text = text.removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    rep = json.loads(text)
    if "final" not in rep or "agent_reports" not in rep:
        raise ValueError("bad shape")
    return rep


def fallback(d: dict) -> dict:
    """Deterministic report with the same shape, used when no LLM is available."""
    cur, o, w = d["current"], d["outlook_24h"], d["weather_now"]
    aqi = cur["us_aqi"]
    cat = band(aqi)
    available = {k: cur.get(k) for k in WHO if isinstance(cur.get(k), (int, float))}
    top = max(available, key=lambda k: available[k] / WHO[k]) if available else None
    wind, rain = w.get("wind_kmh"), d.get("weather_24h", {}).get("max_rain_chance_pct")
    wx_parts = []
    if wind is None:
        wx_parts.append("Weather data is unavailable, so wind dispersion cannot be assessed.")
    else:
        wx_parts.append("Wind is light, so pollution can linger." if wind < 8 else "Moderate-to-strong wind may help disperse pollution.")
    if rain is not None and rain >= 50:
        wx_parts.append("Rain is likely; its effect on local particle levels may vary.")
    wx = " ".join(wx_parts)
    outlook = (f"Forecast (modelled): AQI {o['aqi_min']}-{o['aqi_max']} over the next {o['hours_covered']} hours, trend {o['trend']}."
               if o else "No reliable 24-hour forecast was available.")
    sens = aqi is not None and aqi > 100
    return {
        "agent_reports": {
            "researcher": f"US AQI {aqi} ({cat}). " + (f"Highest pollutant relative to WHO guideline: {NAMES[top]}." if top else "Pollutant comparison is unavailable because measurements are missing."),
            "health": HEALTH[cat],
            "scientist": "Typical urban sources: traffic, industry, construction dust, burning. Sources cannot be confirmed from this data alone.",
            "weather": wx,
            "critic": "This is a model estimate, not a street-level monitor. Local readings can differ, especially near traffic or industry.",
            "chief": f"Overall: {cat}. Act on the health guidance, and confirm with a local station if the decision matters.",
        },
        "debate": [{"speaker": "Critical Debater", "challenge": "Is a modelled value reliable enough to act on?",
                    "revision": "Use it as a good guide, and verify with a local monitoring station for important decisions."}],
        "final": {
            "summary": f"{d['location']} at {d['observation_time_local']} ({d['timezone']}): US AQI {aqi}, {cat}.",
            "contributors": [f"Main pollutant by guideline ratio: {NAMES[top]} (estimate)" if top else "Dominant pollutant could not be estimated (measurements unavailable)", "Likely local traffic, industry and dust (not confirmed)"],
            "health_risk": HEALTH[cat], "weather_impact": wx, "outlook": outlook,
            "precautions": [
                {"urgency": "High" if sens else "Low", "action": "Sensitive people: limit long outdoor exertion." if sens else "No special precautions needed for most people."},
                {"urgency": "Medium", "action": "Check a local monitoring station before planning outdoor exercise."},
                {"urgency": "Low", "action": "Keep asthma medication handy if you have it."}],
            "improvements": ["Dust control at construction sites", "Vehicle and industry emission checks", "More public transport and cycling routes"],
            "confidence": {"score": 55 if top else 25, "missing_data": [k for k, v in cur.items() if v is None] + (["weather"] if w.get("wind_kmh") is None else [])}},
    }


@app.middleware("http")
async def security_headers(request, call_next):
    # Best-effort per-process API throttling. Deploy a gateway/WAF for distributed limits.
    if request.url.path.startswith("/api/"):
        client_key = request.client.host if request.client else "unknown"
        now = time.monotonic()
        window_start, count = RATE_LIMITS.get(client_key, (now, 0))
        if now - window_start >= RATE_LIMIT_WINDOW:
            window_start, count = now, 0
        if count >= RATE_LIMIT_REQUESTS:
            response = JSONResponse(
                {"detail": "Too many requests. Please wait before trying again."},
                status_code=429,
                headers={"Retry-After": str(max(1, int(RATE_LIMIT_WINDOW - (now - window_start))))},
            )
        else:
            RATE_LIMITS[client_key] = (window_start, count + 1)
            RATE_LIMITS.move_to_end(client_key)
            while len(RATE_LIMITS) > RATE_LIMIT_CLIENTS_MAX:
                RATE_LIMITS.popitem(last=False)
            response = None
    else:
        response = None

    if response is None:
        try:
            await asyncio.wait_for(ACTIVE_REQUESTS.acquire(), timeout=0.1)
        except asyncio.TimeoutError:
            response = JSONResponse(
                {"detail": "The service is busy. Please retry shortly."},
                status_code=503,
                headers={"Retry-After": "1"},
            )
        else:
            try:
                response = await call_next(request)
            finally:
                ACTIVE_REQUESTS.release()
    response.headers["X-RateLimit-Limit"] = str(RATE_LIMIT_REQUESTS)
    response.headers["X-RateLimit-Remaining"] = str(max(0, RATE_LIMIT_REQUESTS - RATE_LIMITS.get(request.client.host if request.client else "unknown", (0, 0))[1]))
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Permissions-Policy"] = "geolocation=(self), camera=(), microphone=()"
    response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'"
    return response


@app.get("/api/location")
async def location_report(lat: float = Query(..., ge=-90, le=90), lon: float = Query(..., ge=-180, le=180)):
    key = f"coordinates:{lat:.2f}:{lon:.2f}"
    hit = get_cached_report(key)
    if hit is not None:
        return hit
    request_lock = await acquire_city_request_lock(key)
    try:
        async with request_lock.lock:
            hit = get_cached_report(key)
            if hit is not None:
                return hit
            data = await collect_coordinates(lat, lon)
            try:
                rep = await llm_report(data)
            except Exception:
                LOGGER.exception("AI report generation failed; using deterministic fallback")
                rep = None
            out = {"data": data, "category": band(data["current"].get("us_aqi")),
                   "report": rep or fallback(data), "mode": "ai-debate" if rep else "rule-based"}
            set_cached_report(key, out)
            return out
    except (httpx.HTTPError, KeyError, ValueError, asyncio.TimeoutError):
        LOGGER.exception("Current-location environmental report failed")
        stale = get_cached_report(key, allow_stale=True)
        if stale is not None:
            return stale
        raise HTTPException(503, "Live environmental data is unavailable. Try again shortly.",
                            headers={"Retry-After": "30"})
    finally:
        await release_city_request_lock(key, request_lock)


@app.get("/api/report")
async def report(city: str = Query(..., min_length=2, max_length=80, pattern=r"^[\w\s,.'-]+$")):
    city = " ".join(city.split())
    key = city.lower()
    hit = get_cached_report(key)
    if hit is not None:
        return hit
    request_lock = await acquire_city_request_lock(key)
    try:
        async with request_lock.lock:
            hit = get_cached_report(key)
            if hit is not None:
                return hit
            try:
                data = await collect(city)
            except HTTPException:
                raise
            except (httpx.HTTPError, KeyError, ValueError):
                LOGGER.exception("Live air quality data request failed")
                stale = get_cached_report(key, allow_stale=True)
                if stale is not None:
                    return stale
                raise HTTPException(
                    503,
                    "The live environmental data provider is temporarily rate-limiting requests. Please retry shortly.",
                    headers={"Retry-After": "30"},
                )
            try:
                rep, mode = await llm_report(data), "ai-debate"
            except Exception:
                rep, mode = None, "rule-based"
            if not rep:
                rep, mode = fallback(data), "rule-based"
            out = {"data": data, "category": band(data["current"].get("us_aqi")), "report": rep, "mode": mode}
            set_cached_report(key, out)
            return out
    finally:
        await release_city_request_lock(key, request_lock)


@app.get("/earth.jpg")
async def earth_texture():
    return FileResponse(os.path.join(HERE, "earth.jpg"), media_type="image/jpeg")


@app.get("/logo.svg")
async def logo():
    return FileResponse(os.path.join(HERE, "logo.svg"), media_type="image/svg+xml")


@app.get("/")
async def index():
    return FileResponse(os.path.join(HERE, "index.html"))
