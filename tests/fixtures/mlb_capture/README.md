# mlb_capture fixtures

- `849817_pregame.json.gz`: `mlb/raw/2026/849817.json.gz` at `90c1d4bac`, byte for byte. The
  2026-10-18 playoff game (Rays at Guardians) was final on the schedule, but this capture says
  `Scheduled` and has no plays. Stage 02 now refuses such a feed.
- `824445_final.json.gz`: `mlb/raw/statsapi/2026/824445.json.gz` of `baseballr-mlb-raw` at
  `7a2215e3d8d6`, byte for byte. A finished regular-season game (2026-04-29).
