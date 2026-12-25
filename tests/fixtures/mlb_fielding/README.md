# mlb_fielding fixtures

| File | Source | Notes |
|---|---|---|
| `catcher_framing_2024_published_2026_12.parquet` | `mlb_fielding_models` release asset `mlb_catcher_framing_2024.parquet` as published 2026-12-12 (downloaded 2026-12-25) | 100 catchers, not centered: the league adds up to -317.9 runs. The table the framing gate must refuse. |
| `catcher_framing_2024_rebuilt_2026_12_25.parquet` | `compute_fielding(2024)` over the 2024 Savant season pull with sportsdataverse-py 0a8cec7b | The same 100 catchers, league total 0. The table the framing gate must pass. |
