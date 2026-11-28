# AETHER focused competition upgrade

- Added AETHER Daily Shield: AQI-aware daily routine, household sensitivity wording, practical indoor-air actions, and an illustrative commute CO2 comparison.
- Added evidence/limitations text so users can distinguish modelled AQI guidance from official station readings and avoid treating estimates as measurements.
- Made weather an optional enrichment source. Weather 429/network/shape failures now return explicit unavailable values or bounded stale weather instead of failing the AQI report.
- Added a bounded coordinate-keyed weather cache (30-minute fresh window, up to 6-hour stale fallback).
- Added shared weather-fetch handling for city and current-location collection.
- Added coordinate report caching and same-coordinate request coalescing for `/api/location`.
- Hardened rule-based fallback for missing AQI and weather values.
- Added standard-library regression tests for weather 429 handling, weather caching, and missing-data fallback behavior.

## Verification
- `python -m py_compile main.py tests/*.py`
- `python -m unittest discover -s tests -v`
- `node --check` on the embedded frontend JavaScript

The frontend and backend changes are intended for a separate verification branch. Do not merge to `main` until deployed smoke tests pass.
