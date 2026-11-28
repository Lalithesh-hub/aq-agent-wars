# AETHER Render rate-limit fix

## What changed

- Added bounded concurrency for Open-Meteo requests.
- Added bounded retries with exponential backoff and `Retry-After` support for HTTP 429 and temporary 5xx responses.
- Changed the air-quality and weather requests to run sequentially instead of bursting both upstream endpoints at once.
- Kept successful city reports in the existing 10-minute cache and retained them for up to 6 hours for clearly labelled stale fallback during provider outages.
- Returns HTTP 503 with `Retry-After` when no cached report is available, instead of a generic 502.
- Preserved the frontend, globe assets, API response structure for normal live responses, and Render configuration.

## Deploy to Render

1. Extract this ZIP.
2. Replace the files in your GitHub repository with the contents of the `aether-render-rate-limit-fix` folder (do not upload `.venv` or local `.git` folders).
3. Commit and push to the branch connected to Render.
4. Wait for the Render deployment to finish, then test Chennai and Delhi.

No new environment variable is required. This reduces request bursts and handles temporary 429 responses, but cannot guarantee availability if the upstream provider continues to rate-limit the Render server's shared outbound IP.
