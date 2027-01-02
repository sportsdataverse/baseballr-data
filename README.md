# **baseballr-data** <a href='https://billpetti.github.io/baseballr/'><img alt="baseballr hex logo" src='https://raw.githubusercontent.com/BillPetti/baseballr/master/logo.png' align="right" width="20%" min-width="100px"/></a>

**MLB play-by-play, Statcast pitches and player models, plus college baseball games and rosters, as season-by-season tables.**

<!-- badges: start -->

[![MLB models](https://img.shields.io/github/actions/workflow/status/sportsdataverse/baseballr-data/mlb_models_cron.yml?branch=main&label=MLB%20models&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/mlb_models_cron.yml?query=branch%3Amain)
[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/baseballr-data/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/baseballr-data/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/baseballr-data/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/baseballr-data?style=for-the-badge)](https://github.com/sportsdataverse/baseballr-data/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/baseballr-data?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/baseballr-data)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

This repository builds three groups of baseball tables and publishes them as
[release files](https://github.com/sportsdataverse/sportsdataverse-data/releases): Major League Baseball (MLB) games
from 1988 on, MLB models from 2015 on, and college baseball from 2011 on.

## **Pipeline diagram**

```mermaid
flowchart LR
  A[MLB Stats API] --> D[baseballr-data<br/>python/mlb_raw]
  B[Baseball Savant] --> D
  R[baseballr-mlb-raw<br/>one file per game] --> M[baseballr-data<br/>python/mlb_model_publish]
  C[stats.ncaa.org] --> N[baseballr-data<br/>python/ncaa_pbp, ncaa_baseball_data_build]
  D --> S[sportsdataverse-data<br/>mlb_* and ncaa_baseball_* releases]
  M --> S
  N --> S
  S --> P[baseballr and sportsdataverse-py<br/>load_mlb_*, load_ncaa_baseball_*]
```

## **What it produces**

### **MLB games**

| Release tag | One row per | Seasons |
|---|---|---|
| [`mlb_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_schedules) (files `mlb_schedule_*`) | game | 1988 to current |
| [`mlb_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pbp) | plate appearance | 1988 to current |
| [`mlb_pitches`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitches) | pitch, from the MLB Stats API | 1988 to current |
| [`mlb_runners`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_runners) | runner movement on a play | 1988 to current |
| [`mlb_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_officials) | umpire and game | 1988 to current |
| [`mlb_transactions`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_transactions) | transaction and player, majors and minors | 2001 to current, thin before 2009 |
| [`mlb_statcast`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_statcast) | pitch, with Statcast tracking from Baseball Savant | 2015 to current |

### **MLB models**

Each tag holds several tables, one file per table and season, and a card (`*_card.json`) with how they were built.

| Release tag | Tables | Seasons |
|---|---|---|
| [`mlb_game_state`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_game_state) | Run expectancy, win expectancy, leverage index, win probability added | 2015 to current |
| [`mlb_hitting_models`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_hitting_models) | Expected stats, expected home runs, batter projection | 2015 to current |
| [`mlb_pitching_models`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitching_models) | Expected ERA, Stuff+, Command+ | 2015 to current |
| [`mlb_fielding_models`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_fielding_models) | Outs above average (total and by direction), catcher framing, catcher throwing | 2015 to current |

### **Baseball Savant leaderboards**

There are 36 leaderboards, each on its own `mlb_savant_*` release.

| Seasons | Leaderboards |
|---|---|
| 2008 to 2026 | [pitch arsenals](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_pitch_arsenals), [swing take](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_swing_take) |
| 2010 to 2026 | [pitch tempo](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_pitch_tempo) |
| 2015 to 2026 | [batted ball](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_batted_ball), [exit velocity barrels](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_exit_velocity_barrels), [expected stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_expected_stats), [park factors](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_park_factors), [percentile rankings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_percentile_rankings), [poptime](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_poptime), [running splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_running_splits), [sprint speed](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_sprint_speed) |
| 2016 to 2026 | [baserunning](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_baserunning), [baserunning run value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_baserunning_run_value), [basestealing run value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_basestealing_run_value), [catch probability](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_catch_probability), [catcher throwing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_catcher_throwing), [fielding run value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_fielding_run_value), [outfield directional oaa](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_outfield_directional_oaa), [outfield jump](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_outfield_jump), [outs above average](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_outs_above_average), [pitcher running game](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_pitcher_running_game) |
| 2017 to 2025 | [year to year](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_year_to_year) |
| 2017 to 2026 | [active spin](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_active_spin), [pitch movement](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_pitch_movement) |
| 2018 to 2026 | [catcher blocking](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_catcher_blocking), [catcher framing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_catcher_framing) |
| 2019 to 2026 | [home runs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_home_runs), [pitch arsenal stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_pitch_arsenal_stats) |
| 2020 to 2026 | [arm angles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_arm_angles), [arm strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_arm_strength), [catcher stance](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_catcher_stance), [spin direction](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_spin_direction) |
| 2023 to 2026 | [bat tracking](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_bat_tracking), [swing path](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_swing_path), [swing timing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_swing_timing), [timer infractions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_savant_timer_infractions) |

### **College baseball**

| Release tag | One row per | Seasons |
|---|---|---|
| [`ncaa_baseball_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_schedules) (files `ncaa_baseball_schedule_*`) | team and game, Divisions I to III | 2011 to current |
| [`ncaa_baseball_teams`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_teams) | team and season, Divisions I to III | 2011 to current |
| [`ncaa_baseball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_rosters) | player, team and season | 2011 to current |
| [`ncaa_baseball_games`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_games) | game | 2012 to current |
| [`ncaa_baseball_linescore`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_linescore) | game, team and inning | 2012 to current |
| [`ncaa_baseball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_pbp) | play | 2012 to current |
| [`ncaa_baseball_player_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_stats) | player and game | 2012 to current |
| [`ncaa_baseball_team_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_team_stats) | game and team stat, total and by inning | 2012 to current |
| [`ncaa_baseball_situational_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_situational_stats) | player and game, in situations such as runners on base | 2012 to current |
| [`ncaa_baseball_player_batting_from_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_batting_from_pbp) | player and game, batting lines counted from the plays | 2013 to 2023, with gaps |
| [`ncaa_baseball_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_crosswalk) | team, matching NCAA ids to ESPN ids | not by season |

Two small lookup tables are read straight from this repository instead of a release:
[`ncaa/teams_info/`](ncaa/teams_info/) (teams) and [`ncaa/seasons_info/`](ncaa/seasons_info/) (season ids).

### **Things to know before you use the files**

- A season is the calendar year.
- Season files come as `.parquet`, `.rds` and `.csv.gz`; the model tables use `.csv`. The crosswalk has no `.rds`.
- College games are Division I only. The schedules and teams files cover all three divisions.
- In `ncaa_baseball_pbp`, order plays by `play_number` but don't count with it: 2019 to 2023 can have gaps.
- The hitting, pitching and fielding files hold the regular season in `mlb_{table}_{season}` and the postseason in
  `mlb_{table}_postseason_{season}`. The batter projection is regular season only.
- `mlb_wpa_{season}` holds the regular season and the postseason in one file. The other game-state tables are regular
  season only. To split `mlb_wpa`, use `game_type` from `mlb_pbp`, whose `game_pk` is the
  number in `mlb_wpa`'s text `game_id`.
- Other `mlb_*` and `ncaa_baseball_*` releases, such as Lahman, Retrosheet, ballparks and conference groups, are not
  built here.

## **Usage**

### **Load the data in R**

```r
library(baseballr)

pbp <- load_ncaa_baseball_pbp(seasons = 2024)
schedule <- load_ncaa_baseball_schedule(seasons = 2023:2024)

# these two read the lookup tables in this repository
teams <- load_ncaa_baseball_teams()
season_ids <- load_ncaa_baseball_season_ids()
```

The `load_mlb_*` loaders, for games, models and Savant leaderboards, need baseballr 2.1.0 or later. If CRAN still has
an older version, install it with `remotes::install_github("BillPetti/baseballr")`.

### **Load the data in Python**

```python
from sportsdataverse.mlb import load_mlb_schedule, load_mlb_xera

schedule = load_mlb_schedule([2025])
expected_era = load_mlb_xera([2025])
postseason = load_mlb_xera([2025], season_type="postseason")
```

### **Read a file directly**

```r
url <- paste0(
  "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/",
  "ncaa_baseball_pbp/ncaa_baseball_pbp_2024.parquet"
)
pbp <- arrow::read_parquet(url)
```

### **Rebuild it**

One season of MLB models, from the saved game files and without publishing. Fetch only the season you need: the whole
raw repository is several gigabytes.

```sh
uv sync --all-extras --all-groups

git clone --depth 1 --filter=blob:none --sparse \
  https://github.com/sportsdataverse/baseballr-mlb-raw ../baseballr-mlb-raw
git -C ../baseballr-mlb-raw sparse-checkout set \
  mlb/raw/manifest mlb/raw/savant/2024 mlb/raw/statsapi/2024
export SDV_MLB_RAW_ROOT="$PWD/../baseballr-mlb-raw/mlb/raw"

(cd python && uv run python -m mlb_model_publish pitching --seasons 2024 --build-only)
```

The first argument is `game-state`, `hitting`, `pitching` or `fielding`. **Without `--build-only` or `--dry-run` this
command uploads to the release.** The saved files are used only for a finished season; a season in progress is read live.
The *MLB Model Datasets* workflow reads the same saved files when it is started with `raw_store` ticked.

| To rebuild | Command | Publishes |
|---|---|---|
| MLB game tables, from the season files in `mlb/` | `bash scripts/run_mlb_05_publish.sh --dataset pbp --season 2025 --dry-run` | Only with `--publish` instead of `--dry-run` |
| MLB and minor-league transactions, one request per year | `bash scripts/run_mlb_08_transactions.sh --season 2026` | No; `run_mlb_05_publish.sh --dataset transactions` publishes |
| Savant leaderboards, read live | `bash scripts/run_mlb_07_savant_leaderboards.sh --boards sprint_speed --start 2025 --end 2025` | No; `publish --publish` is a separate step |
| College tables, from the parsed games in `ncaa/json/` | `bash scripts/run_07_datasets_publish.sh build --season 2024` | Only with `--publish` |
| Statcast pitch files, 2015 on, read live from Savant | `bash scripts/run_mlb_statcast_backfill.sh 2026 2015` (newest season first) | No, but it commits and **pushes** each season; `run_mlb_05_publish.sh --dataset statcast` publishes |
| College players matched to ESPN ids | `bash scripts/run_08_player_xwalk_build.sh --season 2026`; `--no-fetch` uses only what is saved, otherwise it asks ESPN for missing games. `scripts/weekly_ncaa_baseball_player_xwalk.sh` runs it weekly from February to June | No, but the weekly script commits and **pushes** |

[`RUNBOOK.md`](RUNBOOK.md) covers collecting the games themselves, backfills and the order of the stages.

| Setting | Default | What it does |
|---|---|---|
| `SDV_MLB_RAW_ROOT` | not set | Where the model builds and the game tables (stages 02 and 03) find saved games; without it the builds read the live sites |
| `SDV_MLB_WORKERS` | `8` | Games fetched at once by the daily MLB job |
| `MLB_SEASON`, `NCAAB_SEASON` | current season | Season the daily jobs collect |
| `PROXY_KEY`, `PROXY_PKG` | not set | Proxy account; the MLB Stats API refuses most cloud servers |

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
baseballr-data/
├── R/   # R pipeline stages and publish toolchain
│   ├── 0000_create_baseballr_releases_init.R
│   ├── 0001_push_existing_release_data.R
│   ├── ncaa_01_schedules_creation.R
│   ├── ncaa_02_pbp_creation.R
│   ├── ncaa_season_ids.R
│   ├── ncaa_teams_info.R
│   ├── ncaa_teams_roster_gapfill.R
│   ├── ncaa_teams_season_team_id_backfill.R
│   ├── ncaa_util_01_schedules_conversion.R
│   ├── ncaa_util_02_pbp_conversion.R
│   └── utils.R
├── docs/   # explainers, model reports and dataset docs
│   └── models/
├── logs/   # per-run logs (gitignored where large)
├── mlb/
│   ├── fielding_models/
│   ├── game_state/
│   ├── hitting_models/
│   ├── pbp/
│   ├── pitching_models/
│   ├── raw/
│   ├── savant_leaderboards/
│   ├── schedule/
│   └── statcast_raw/
├── models/   # model artifacts, cards and the registry
├── ncaa/
│   ├── contest_pbp/
│   ├── game_pbp/
│   ├── games/
│   ├── json/
│   ├── linescore/
│   ├── pages/
│   ├── pbp/
│   ├── player_batting_from_pbp/
│   └── … 17 more
├── python/   # Python pipeline stages, numbered in build order
│   ├── mlb_model_publish/
│   ├── mlb_raw/
│   ├── ncaa_baseball_data_build/
│   ├── ncaa_pbp/
│   ├── tests/
│   ├── mlb_01_schedules_scrape.py
│   ├── mlb_02_games_scrape.py
│   ├── mlb_03_games_parse.py
│   ├── mlb_04_statcast_scrape.py
│   ├── mlb_05_datasets_publish.py
│   ├── mlb_06_statcast_compile.py
│   ├── mlb_07_savant_leaderboards.py
│   ├── mlb_08_transactions.py
│   ├── mlb_model_01_game_state.py
│   ├── mlb_model_02_hitting.py
│   ├── mlb_model_03_pitching.py
│   ├── mlb_model_04_fielding.py
│   └── … 8 more
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── _env.sh
│   ├── _git_commit.sh
│   ├── _venv.sh
│   ├── bash_functions.sh
│   ├── daily_mlb_capture.sh
│   ├── daily_ncaa_baseball_R_processor.sh
│   ├── daily_ncaa_baseball_capture.sh
│   ├── daily_ncaa_baseball_pbp_scraper.sh
│   ├── daily_ncaa_baseball_scraper.sh
│   ├── mlb_models.sh
│   ├── render_model_docs.sh
│   ├── run_01_schedules_scrape.sh
│   ├── run_02_games_scrape.sh
│   ├── run_03_games_parse.sh
│   ├── run_04_rosters_scrape.sh
│   ├── run_05_datasets_build.sh
│   └── … 13 more
├── statcast/
├── tests/   # test suite
│   ├── fixtures/
│   ├── test_batting_from_pbp.py
│   ├── test_capture.py
│   ├── test_catcher_throwing.py
│   ├── test_data_build.py
│   ├── test_data_io.py
│   ├── test_data_publish.py
│   ├── test_discover.py
│   ├── test_git_commit_helper.py
│   ├── test_mlb_capture.py
│   ├── test_mlb_model_publish.py
│   ├── test_mlb_officials.py
│   ├── test_model_manifest.py
│   ├── test_model_publish_sidecars.py
│   ├── test_model_registry.py
│   ├── test_parse_legacy.py
│   └── … 8 more
└── themes/   # plot themes
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## **Automation & status**

| Job | When | What it does |
|---|---|---|
| `scripts/daily_mlb_capture.sh` | Every morning, March to November, on a SportsDataverse server | Collects the season's new MLB games and Statcast pitches, then publishes the game tables |
| `mlb_models_cron.yml` | 10:30 UTC daily, April to November, and by hand | Rebuilds and publishes the four model releases |
| `scripts/daily_ncaa_baseball_capture.sh` | Every morning, February to June, then monthly, on a SportsDataverse server | Collects and parses college games. It does not publish |
| `ncaa_baseball_relabel.yml` | By hand | Corrects play types in the college play-by-play; a dry run by default |
| `daily_ncaa_baseball.yml` | Switched off | The older R build of college schedules and plays |

No job publishes the college tables on a schedule: a maintainer runs stage 07 with `--publish`.

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![daily_ncaa_baseball.yml](https://github.com/sportsdataverse/baseballr-data/actions/workflows/daily_ncaa_baseball.yml/badge.svg)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/daily_ncaa_baseball.yml) | on dispatch | 2026-12-12 |
| [![mlb_models_cron.yml](https://github.com/sportsdataverse/baseballr-data/actions/workflows/mlb_models_cron.yml/badge.svg)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/mlb_models_cron.yml) | daily 10:30 UTC in Apr-Nov | 2026-12-25 |
| [![ncaa_baseball_relabel.yml](https://github.com/sportsdataverse/baseballr-data/actions/workflows/ncaa_baseball_relabel.yml/badge.svg)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/ncaa_baseball_relabel.yml) | on dispatch | 2026-12-24 |
| [![orphan_scripts.yml](https://github.com/sportsdataverse/baseballr-data/actions/workflows/orphan_scripts.yml/badge.svg)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/orphan_scripts.yml) | on push / PR / dispatch | 2026-12-25 |
| [![tests.yml](https://github.com/sportsdataverse/baseballr-data/actions/workflows/tests.yml/badge.svg)](https://github.com/sportsdataverse/baseballr-data/actions/workflows/tests.yml) | on push / PR / dispatch | 2026-12-25 |

| release tag | assets | size | last publish |
|---|---:|---:|---|
| [`mlb_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pbp) | 121 | 471.7 MB | 2026-12-24 |
| [`mlb_pitches`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitches) | 121 | 1,447.8 MB | 2026-12-24 |
| [`mlb_runners`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_runners) | 121 | 150.9 MB | 2026-12-22 |
| [`mlb_statcast`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_statcast) | 40 | 3,495.3 MB | 2026-11-09 |
| [`mlb_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_schedules) | 121 | 4.1 MB | 2026-10-29 |
| [`mlb_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_officials) | 121 | 3.7 MB | 2026-12-22 |
| [`mlb_game_state`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_game_state) | 149 | 93.1 MB | 2026-12-23 |
| [`mlb_hitting_models`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_hitting_models) | 182 | 4.0 MB | 2026-12-12 |
| [`mlb_pitching_models`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitching_models) | 221 | 6.3 MB | 2026-12-12 |
| [`mlb_fielding_models`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_fielding_models) | 293 | 4.3 MB | 2026-12-25 |
| [`ncaa_baseball_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_schedules) | 64 | 83.5 MB | 2026-12-05 |
| [`ncaa_baseball_teams`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_teams) | 52 | 0.4 MB | 2026-12-05 |
| [`ncaa_baseball_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_rosters) | 52 | 11.1 MB | 2026-12-05 |
| [`ncaa_baseball_games`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_games) | 49 | 6.4 MB | 2026-12-05 |
| [`ncaa_baseball_linescore`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_linescore) | 49 | 21.9 MB | 2026-12-05 |
| [`ncaa_baseball_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_pbp) | 56 | 2,532.7 MB | 2026-12-24 |
| [`ncaa_baseball_player_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_stats) | 49 | 159.7 MB | 2026-12-05 |
| [`ncaa_baseball_team_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_team_stats) | 49 | 238.5 MB | 2026-12-05 |
| [`ncaa_baseball_situational_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_situational_stats) | 49 | 262.9 MB | 2026-12-05 |
| [`ncaa_baseball_player_batting_from_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_batting_from_pbp) | 34 | 40.9 MB | 2026-12-24 |
| [`ncaa_baseball_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_crosswalk) | 5 | 0.6 MB | 2026-12-22 |

<!-- END GENERATED: status -->

## **Consumers**

- **R:** [baseballr](https://billpetti.github.io/baseballr/) loads the MLB game tables, the models, the Savant
  leaderboards and the college tables.
- **Python:** [sportsdataverse-py](https://py.sportsdataverse.org) loads the MLB game tables, the models and the
  college tables. Neither package has a loader for the crosswalk.

Related repositories:

- [baseballr-mlb-raw (saved MLB game files)](https://github.com/sportsdataverse/baseballr-mlb-raw)
- [sportsdataverse-data (holds the release files)](https://github.com/sportsdataverse/sportsdataverse-data)
- [baseballr (R package that loads them)](https://github.com/BillPetti/baseballr)
- [sportsdataverse-py (Python package that loads them)](https://github.com/sportsdataverse/sportsdataverse-py)

## **Stage inventory**

MLB games. Stage 06 runs before stage 05, because 05 publishes what 06 builds:

- `python/mlb_01_schedules_scrape.py`
- `python/mlb_02_games_scrape.py`
- `python/mlb_03_games_parse.py`
- `python/mlb_04_statcast_scrape.py`
- `python/mlb_05_datasets_publish.py`
- `python/mlb_06_statcast_compile.py`
- `python/mlb_07_savant_leaderboards.py`
- `python/mlb_08_transactions.py`

MLB models, run together with `scripts/mlb_models.sh`:

- `python/mlb_model_01_game_state.py`
- `python/mlb_model_02_hitting.py`
- `python/mlb_model_03_pitching.py`
- `python/mlb_model_04_fielding.py`

College baseball:

- `python/ncaa_baseball_01_schedules_scrape.py`
- `python/ncaa_baseball_02_games_scrape.py`
- `python/ncaa_baseball_03_games_parse.py`
- `python/ncaa_baseball_04_rosters_scrape.py`
- `python/ncaa_baseball_05_datasets_build.py`
- `python/ncaa_baseball_06_xwalk_build.py`
- `python/ncaa_baseball_07_datasets_publish.py`
- `python/ncaa_baseball_08_player_xwalk_build.py`

## **Maintainer setup**

```sh
uv sync --all-extras --all-groups
uv run pytest -q tests python/tests
(for f in scripts/*.sh; do bash -n "$f" || exit 1; done)
```

- Publishing needs `GH_TOKEN` locally, or the `SDV_GH_TOKEN` secret in GitHub Actions, with write access to
  `sportsdataverse-data`.
- Reading stats.ncaa.org needs proxy credentials; [`RUNBOOK.md`](RUNBOOK.md) lists them. Keep them out of the repository.
- Each model has pass marks it must meet before it is published, in [`models/REGISTRY.md`](models/REGISTRY.md). Never
  lower one to get a build through.
- A full clone is more than 10 GB. For code changes use `git clone --filter=blob:none --sparse` and check out `python`,
  `scripts`, `tests` and `models`.
- Never rename a release tag or file: the R and Python loaders look for these names.
- Keep the `(Start: YYYY End: YYYY)` ending of the data commit subjects.

## **The SportsDataverse**

`baseballr-data` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It builds the `mlb_*` and `ncaa_baseball_*` datasets that the R and Python packages load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/baseballr-data.svg?color=eee&logo=github&style=for-the-badge&label=Star%20baseballr--data&maxAge=2592000)](https://github.com/sportsdataverse/baseballr-data)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{baseballr_data,
  author = {Gilani, Saiem},
  title = {baseballr-data: MLB and college baseball data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/baseballr-data},
  year = {2026}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
