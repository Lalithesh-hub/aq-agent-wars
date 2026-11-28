# Agent Wars: Air Quality Assistant

Six AI agents (Researcher, Health Expert, Environmental Scientist, Weather Analyst, Critical Debater, Chief Decision Maker) debate live air and weather data and produce one report.

## Run locally
    pip install -r requirements.txt
    set GEMINI_API_KEY=your-key
    python -m uvicorn main:app --reload
Open http://localhost:8000

## Deploy
The FastAPI API runs on Render and the static interface runs on Netlify. The Netlify function
proxies `/api/*` requests to the Render service, so the browser only talks to one origin.

### API on Render
Create a Render Blueprint from this repository and use `render.yaml`. After the service is live,
copy its base URL (for example, `https://aq-agent-wars-api.onrender.com`). Set `GEMINI_API_KEY`
in the Render service environment if AI-generated debates are desired; without it, the app uses
the built-in rule-based report. `GEMINI_MODEL` is optional and defaults to `gemini-2.5-flash`.

### Interface on Netlify
Import the same repository into Netlify. The checked-in `netlify.toml` config builds and publishes
only the static interface and API proxy. Set the Netlify environment variable `API_BASE_URL` to
the Render service base URL, without a trailing path, then deploy.

## Data
Open-Meteo Air Quality (CAMS model) + Open-Meteo Forecast. Values are modelled, not ground-station readings.

## AETHER Daily Shield (focused competition features)
After a city or current-location report loads, the interface provides:
- A pollution-aware daily routine with household profile wording for general, sensitive-adult, and child/older-adult households.
- Indoor exposure-reduction actions that adapt to the current modelled AQI band.
- A commute emissions comparison using clearly labelled illustrative direct-CO2 factors. It is an estimate, not a measured emissions inventory.
- An evidence panel explaining which AQI input informed the guidance and warning when weather data is unavailable.

The planner runs in the browser using the returned report data; it does not send household profile choices to the server or claim to diagnose health conditions.

## Tests
Run the standard-library test suite (no pytest dependency required):

    python -m unittest discover -s tests -v

The resilience tests cover weather-provider 429 handling, weather caching, and fallback reports with missing AQI/weather values.
