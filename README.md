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


## Quality upgrade notes

See [PATCH_NOTES.md](PATCH_NOTES.md) for the shared collector, optional weather enrichment, cache protection, validation, accessibility improvements, test coverage, and deployment checklist.

## Verify before deployment

Run the regression suite from the project directory:

```bash
python -m unittest discover -s tests -v
node netlify/build.mjs
```

Keep `GEMINI_API_KEY` in Render environment settings only. Configure Netlify's `API_BASE_URL`
to the Render service URL. The browser calls the same-origin Netlify proxy; do not enable
wildcard CORS for arbitrary origins. The API includes per-process request throttling and
concurrency bounds; use a managed gateway/WAF if you need distributed rate limits.
