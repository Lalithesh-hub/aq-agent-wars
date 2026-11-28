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
WEATHER_TTL = 30 * 60
WEATHER_STALE_TTL = 6 * 60 * 60
WEATHER_CACHE_MAX_ENTRIES = 512
WEATHER_CACHE: OrderedDict[str, tuple[float, dict]] = OrderedDict()
WEATHER_TTL = 30 * 60
WEATHER_STALE_TTL = 6 * 60 * 60
WEATHER_CACHE_MAX_ENTRIES = 512
WEATHER_CACHE: OrderedDict[str, tuple[float, dict]] = OrderedDict()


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



async def fetch_weather(c: httpx.AsyncClient, lat: float, lon: float, observation_time: str) -> dict:
    """Fetch weather as optional context; AQI remains available during weather outages."""
    key = f"{lat:.2f}:{lon:.2f}"
    cached = WEATHER_CACHE.get(key)
    age = time.time() - cached[0] if cached else None
    if cached and age is not None and age < WEATHER_TTL:
        WEATHER_CACHE.move_to_end(key)
        return cached[1]

    params = {
        "latitude": lat, "longitude": lon, "timezone": "auto", "forecast_days": 2,
        "current": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "hourly": "precipitation_probability,wind_speed_10m",
    }
    try:
        wx = await get_json(c, WX, params)
        current, hourly = wx.get("current", {}), wx.get("hourly", {})
        times = hourly.get("time", [])
        index = next((i for i, value in enumerate(times) if value >= observation_time), 0)
        rain_values = hourly.get("precipitation_probability", [])[index:index + 24]
        wind_values = hourly.get("wind_speed_10m", [])[index:index + 24]
        rain = [v for v in rain_values if v is not None]
        wind = [v for v in wind_values if v is not None]
        result = {
            "weather_now": {
                "temp_c": current.get("temperature_2m"),
                "humidity_pct": current.get("relative_humidity_2m"),
                "rain_mm": current.get("precipitation"),
                "wind_kmh": current.get("wind_speed_10m"),
                "wind_dir_deg": current.get("wind_direction_10m"),
            },
            "weather_24h": {
                "max_rain_chance_pct": max(rain) if rain else None,
                "avg_wind_kmh": round(sum(wind) / len(wind), 1) if wind else None,
            },
            "weather_status": "live",
        }
        WEATHER_CACHE[key] = (time.time(), result)
        WEATHER_CACHE.move_to_end(key)
        while len(WEATHER_CACHE) > WEATHER_CACHE_MAX_ENTRIES:
            WEATHER_CACHE.popitem(last=False)
        return result
    except (httpx.HTTPError, KeyError, TypeError, ValueError):
        LOGGER.warning("Weather provider unavailable for coordinates %.2f, %.2f", lat, lon)
        if cached and age is not None and age < WEATHER_STALE_TTL:
            stale = dict(cached[1])
            stale["weather_status"] = "stale"
            return stale
        return {
            "weather_now": {"temp_c": None, "humidity_pct": None, "rain_mm": None,
                            "wind_kmh": None, "wind_dir_deg": None},
            "weather_24h": {"max_rain_chance_pct": None, "avg_wind_kmh": None},
            "weather_status": "unavailable",
        }



async def fetch_weather(c: httpx.AsyncClient, lat: float, lon: float, observation_time: str) -> dict:
    """Fetch weather as optional context; AQI remains available during weather outages."""
    key = f"{lat:.2f}:{lon:.2f}"
    cached = WEATHER_CACHE.get(key)
    age = time.time() - cached[0] if cached else None
    if cached and age is not None and age < WEATHER_TTL:
        WEATHER_CACHE.move_to_end(key)
        return cached[1]

    params = {
        "latitude": lat, "longitude": lon, "timezone": "auto", "forecast_days": 2,
        "current": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "hourly": "precipitation_probability,wind_speed_10m",
    }
    try:
        wx = await get_json(c, WX, params)
        current, hourly = wx.get("current", {}), wx.get("hourly", {})
        times = hourly.get("time", [])
        index = next((i for i, value in enumerate(times) if value >= observation_time), 0)
        rain_values = hourly.get("precipitation_probability", [])[index:index + 24]
        wind_values = hourly.get("wind_speed_10m", [])[index:index + 24]
        rain = [v for v in rain_values if v is not None]
        wind = [v for v in wind_values if v is not None]
        result = {
            "weather_now": {
                "temp_c": current.get("temperature_2m"),
                "humidity_pct": current.get("relative_humidity_2m"),
                "rain_mm": current.get("precipitation"),
                "wind_kmh": current.get("wind_speed_10m"),
                "wind_dir_deg": current.get("wind_direction_10m"),
            },
            "weather_24h": {
                "max_rain_chance_pct": max(rain) if rain else None,
                "avg_wind_kmh": round(sum(wind) / len(wind), 1) if wind else None,
            },
            "weather_status": "live",
        }
        WEATHER_CACHE[key] = (time.time(), result)
        WEATHER_CACHE.move_to_end(key)
        while len(WEATHER_CACHE) > WEATHER_CACHE_MAX_ENTRIES:
            WEATHER_CACHE.popitem(last=False)
        return result
    except (httpx.HTTPError, KeyError, TypeError, ValueError):
        LOGGER.warning("Weather provider unavailable for coordinates %.2f, %.2f", lat, lon)
        if cached and age is not None and age < WEATHER_STALE_TTL:
            stale = dict(cached[1])
            stale["weather_status"] = "stale"
            return stale
        return {
            "weather_now": {"temp_c": None, "humidity_pct": None, "rain_mm": None,
                            "wind_kmh": None, "wind_dir_deg": None},
            "weather_24h": {"max_rain_chance_pct": None, "avg_wind_kmh": None},
            "weather_status": "unavailable",
        }


async def collect(city: str) -> dict:
    """Fetch and normalise all measured/modelled inputs for the agents."""
    async with DATA_FETCHES:
        async with httpx.AsyncClient(timeout=15) as c:
            g = await get_json(c, GEO, {"name": city, "count": 1})
            if not g.get("results"):
                raise HTTPException(404, f"Could not find a place called '{city}'. Check the spelling.")
            p = g["results"][0]
            lat, lon = p["latitude"], p["longitude"]
            aq = await get_json(c, AQ, {"latitude": lat, "longitude": lon, "timezone": "auto", "forecast_days": 2,
                                        "current": "us_aqi,pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone",
                                        "hourly": "us_aqi"})
            weather = await fetch_weather(c, lat, lon, aq["current"]["time"])
    cur, now = aq["current"], aq["current"]["time"]
    h = aq["hourly"]
    idx = next((i for i, t in enumerate(h["time"]) if t >= now), 0)
    nxt = [v for v in h["us_aqi"][idx:idx + 24] if v is not None]
    outlook = None
    if len(nxt) >= 6:
        d = nxt[-1] - nxt[0]
        outlook = {"hours_covered": len(nxt), "aqi_min": min(nxt), "aqi_max": max(nxt),
                   "aqi_start": nxt[0], "aqi_end": nxt[-1],
                   "trend": "worsening" if d > 10 else "improving" if d < -10 else "steady"}
    return {
        "location": ", ".join(x for x in [p["name"], p.get("admin1"), p.get("country")] if x),
        "coordinates": [lat, lon], "observation_time_local": now, "timezone": aq["timezone"],
        "source": "Open-Meteo Air Quality API (CAMS atmospheric model: modelled, not a ground-station reading)",
        "current": {k: cur.get(k) for k in ["us_aqi", *NAMES]},
        "units": "ug/m3 for pollutants; US AQI scale",
        **weather,
        "outlook_24h": outlook,
    }


async def collect_coordinates(lat: float, lon: float) -> dict:
    async with DATA_FETCHES:
        async with httpx.AsyncClient(timeout=15) as c:
            aq = await get_json(c, AQ, {"latitude": lat, "longitude": lon, "timezone": "auto", "forecast_days": 2,
                                        "current": "us_aqi,pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone",
                                        "hourly": "us_aqi"})
            weather = await fetch_weather(c, lat, lon, aq["current"]["time"])
    cur, now = aq["current"], aq["current"]["time"]
    h = aq["hourly"]
    idx = next((i for i, t in enumerate(h["time"]) if t >= now), 0)
    nxt = [v for v in h["us_aqi"][idx:idx + 24] if v is not None]
    outlook = None
    if len(nxt) >= 6:
        d = nxt[-1] - nxt[0]
        outlook = {"hours_covered": len(nxt), "aqi_min": min(nxt), "aqi_max": max(nxt),
                   "aqi_start": nxt[0], "aqi_end": nxt[-1],
                   "trend": "worsening" if d > 10 else "improving" if d < -10 else "steady"}
    return {
        "location": f"Current location ({lat:.4f}, {lon:.4f})",
        "coordinates": [lat, lon], "observation_time_local": now, "timezone": aq["timezone"],
        "source": "Open-Meteo live model data",
        "current": {k: cur.get(k) for k in ["us_aqi", *NAMES]},
        "units": "ug/m3 for pollutants; US AQI scale",
        **weather,
        "outlook_24h": outlook,
    }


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
    ratios = {k: cur.get(k) / WHO[k] for k in WHO if cur.get(k) is not None}
    top = max(ratios, key=ratios.get) if ratios else None
    wind, rain = w.get("wind_kmh"), d.get("weather_24h", {}).get("max_rain_chance_pct")
    if wind is None:
        wx = "Weather data is unavailable; weather impact cannot be assessed."
    else:
        wx = ("Wind is light, so pollution can linger." if wind < 8 else "Wind may help disperse pollution.")
        if rain is not None and rain >= 50:
            wx += " Rain is forecast; this may reduce some airborne particles."
    outlook = (f"Forecast (modelled): AQI {o['aqi_min']}-{o['aqi_max']} over the next {o['hours_covered']} hours, trend {o['trend']}."
               if o else "No reliable 24-hour forecast was available.")
    sens = aqi is not None and aqi > 100
    return {
        "agent_reports": {
            "researcher": (f"US AQI {aqi} ({cat}). Highest pollutant relative to WHO guideline: {NAMES[top]}."
                          if top else f"US AQI is unavailable ({cat}); pollutant comparison cannot be calculated."),
            "health": HEALTH.get(cat, "AQI is unavailable. Check an official local advisory before making outdoor activity decisions."),
            "scientist": "Typical urban sources: traffic, industry, construction dust, burning. Sources cannot be confirmed from this data alone.",
            "weather": wx,
            "critic": "This is a model estimate, not a street-level monitor. Local readings can differ, especially near traffic or industry.",
            "chief": f"Overall: {cat}. Act on the health guidance, and confirm with a local station if the decision matters.",
        },
        "debate": [{"speaker": "Critical Debater", "challenge": "Is a modelled value reliable enough to act on?",
                    "revision": "Use it as a good guide, and verify with a local monitoring station for important decisions."}],
        "final": {
            "summary": f"{d['location']} at {d['observation_time_local']} ({d['timezone']}): US AQI {aqi}, {cat}.",
            "contributors": ([f"Main pollutant by guideline ratio: {NAMES[top]} (estimate)"] if top else ["Pollutant comparison unavailable because measurements are missing"]) + ["Likely local traffic, industry and dust (not confirmed)"],
            "health_risk": HEALTH.get(cat, "AQI is unavailable. Check an official local advisory before making outdoor activity decisions."), "weather_impact": wx, "outlook": outlook,
            "precautions": [
                {"urgency": "High" if sens else "Low", "action": "Sensitive people: limit long outdoor exertion." if sens else "No special precautions needed for most people."},
                {"urgency": "Medium", "action": "Check a local monitoring station before planning outdoor exercise."},
                {"urgency": "Low", "action": "Keep asthma medication handy if you have it."}],
            "improvements": ["Dust control at construction sites", "Vehicle and industry emission checks", "More public transport and cycling routes"],
            "confidence": {"score": 55, "missing_data": []}},
    }


@app.middleware("http")
async def security_headers(request, call_next):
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
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Permissions-Policy"] = "geolocation=(self), camera=(), microphone=()"
    response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'"
    return response


@app.get("/api/location")
async def location_report(lat: float = Query(..., ge=-90, le=90), lon: float = Query(..., ge=-180, le=180)):
    key = f"geo:{lat:.2f}:{lon:.2f}"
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
                data = await collect_coordinates(lat, lon)
            except (httpx.HTTPError, KeyError, ValueError):
                LOGGER.exception("Current-location air quality request failed")
                stale = get_cached_report(key, allow_stale=True)
                if stale is not None:
                    return stale
                raise HTTPException(503, "Live air-quality data is temporarily unavailable. Please retry shortly.",
                                    headers={"Retry-After": "30"})
            try:
                rep = await llm_report(data)
                mode = "ai-debate" if rep else "rule-based"
            except Exception:
                LOGGER.exception("Gemini report generation failed; using deterministic fallback")
                rep, mode = None, "rule-based"
            if not rep:
                rep = fallback(data)
            out = {"data": data, "category": band(data["current"]["us_aqi"]), "report": rep, "mode": mode}
            set_cached_report(key, out)
            return out
    finally:
        await release_city_request_lock(key, request_lock)

@app.get("/api/report")
async def report(city: str = Query(..., min_length=2, max_length=80)):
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
            out = {"data": data, "category": band(data["current"]["us_aqi"]), "report": rep, "mode": mode}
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
