# Competition quality upgrade

## Implemented in this source package

- Consolidated city and current-location environmental collection into one shared coordinate pipeline.
- Made weather enrichment optional: an upstream weather failure no longer blocks a valid air-quality report.
- Added explicit `data_quality` metadata so clients can distinguish missing weather from missing air-quality data.
- Added bounded coordinate-report caching and request coalescing for current-location lookups, matching city-report protection.
- Added stale-cache fallback for temporary current-location provider failures.
- Hardened deterministic fallback reporting for missing AQI, pollutant, and weather values.
- Added bounded per-process API request throttling, tightened city query validation, and retained coordinate bounds validation.
- Improved keyboard access for quick-city controls, visible focus indicators, and unavailable-weather messaging.
- Added regression coverage for rate limits, missing values, invalid input, health endpoint, and concurrency.

## Verification

Run from this directory:

```bash
python -m unittest discover -s tests -v
node --check /tmp/aether-inline.js
node netlify/build.mjs
```

The in-memory rate limiter is a best-effort single-process control, not a substitute for a distributed gateway/WAF. The test suite uses mocked upstream responses; it does not require API keys or consume Open-Meteo quota.

## Deployment notes

- Keep `GEMINI_API_KEY` only in Render environment variables; never put it in frontend code or commit it.
- Set Netlify `API_BASE_URL` to the Render service base URL.
- Deploy the backend and frontend together so the Netlify proxy and API response schema stay in sync.
- The Netlify proxy is same-origin for browser requests; no permissive wildcard CORS policy is needed.
- This package does not change the live Netlify or Render deployments. Deploy only after reviewing the diff and running the tests in CI.
