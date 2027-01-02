# RUNBOOK — NCAA baseball raw capture (Python stages)

Numbered, idempotent pipeline stages (SDV pipeline-stage convention), mirroring
`ncaa-mfb-football-raw` / `ncaa-mbb-hoops-raw` so a stage number means the same
thing across the NCAA raw repos. Stage 03 (parse) owns BOTH eras — it is
the offline reconciliation stage: capture bundles and the legacy R-era trees
resolve into one payload shape through the same sdv-py decomposition engine.

Every stage shim in `python/` is a thin argparse wrapper that delegates to the
working `ncaa_pbp.*` modules; `python/ncaa_pbp/run.py` remains the combined
ad-hoc one-session runner.

**`--season` is the calendar year** (2026 = spring 2026); stats.ncaa.org's
`academic_year` param equals it for spring sports — no offset anywhere.
`--division` 1/2/3 = D-I/II/III; online stages default to all three.

## Stages

| NN | stage | entrypoint | launcher | online? | resumability | typical invocation |
| --- | --- | --- | --- | --- | --- | --- |
| 01 | schedules: team lists + team pages → `ncaa/teams_html/{season}_d{div}.html`, `ncaa/schedules_html/{season}/`, `ncaa/schedule_master/parquet/{season}.parquet` | `python/ncaa_baseball_01_schedules_scrape.py` | `scripts/run_01_schedules_scrape.sh` | online (≈1 page/team) | persisted html re-read, not re-fetched; fan out `--shard i/N` (team pages only -- an unsharded run builds the master). A season being played needs `--scoreboard-days N` as well, see *New games in season* | `./scripts/run_01_schedules_scrape.sh --season 2026` |
| 02 | games: 5-tab bundle per contest → `ncaa/raw/{season}/{contest_id}.json.gz` (contest ids from the schedule master, not rediscovery) | `python/ncaa_baseball_02_games_scrape.py` | `scripts/run_02_games_scrape.sh` | online (5 pages/game) | captured contests skipped; ban ⇒ breaker, rc=1 hard-stop, re-run resumes; chunk `--max`, fan out `--shard i/N` (one process each) | `./scripts/run_02_games_scrape.sh --season 2026 --max 200` |
| 03 | parse: raw bundles + legacy R-era trees → `ncaa/json/{game_key}.json.gz` parsed+enriched payloads (both eras through the sdv-py decomposition engine) | `python/ncaa_baseball_03_games_parse.py` | `scripts/run_03_games_parse.sh` | **offline** | resumable (`--force` overwrites); `--season N` and/or `--legacy [--year Y]`; spawn pool `--workers` | `./scripts/run_03_games_parse.sh --legacy --year 2017` |
| 04 | rosters: `teams/{id}/roster` → `ncaa/rosters_html/{season}/` | `python/ncaa_baseball_04_rosters_scrape.py` | `scripts/run_04_rosters_scrape.sh` | online (≈1 page/team) | teams with roster html skipped | `./scripts/run_04_rosters_scrape.sh --season 2026` |
| 05 | datasets: persisted html → `ncaa/teams/parquet/{season}_d{div}.parquet`, `ncaa/schedule_master/parquet/{season}.parquet`, `ncaa/rosters/parquet/{season}.parquet` (sdv-py `scrape.ncaa.reference` parsers) | `python/ncaa_baseball_05_datasets_build.py` | `scripts/run_05_datasets_build.sh` | **offline** (no proxy) | pure function of the tree; re-run overwrites | `./scripts/run_05_datasets_build.sh --season 2026` |
| 06 | xwalk: NCAA↔ESPN game crosswalk → `ncaa/xwalk/espn_game_id/{season}.json`, matched on ESPN team ids via the `ncaa_baseball_crosswalk` release's `ncaa_baseball_espn_team_crosswalk.parquet` (one GitHub download per run); scoreboard sweep cached to `ncaa/xwalk/espn_scoreboard/{season}/{date}.json` | `python/ncaa_baseball_06_xwalk_build.py` | `scripts/run_06_xwalk_build.sh` | offline for NCAA; uncached days hit the ESPN scoreboard API once, then re-runs are fully offline | re-run overwrites; cache makes it offline | `./scripts/run_06_xwalk_build.sh --season 2026` |
| 07 | season datasets: parsed payloads + reference parquet → `ncaa/{dataset}/parquet/ncaa_baseball_{dataset}_{season}.parquet` (+ `ncaa/qa/qa_pbp_finals_{season}.parquet` on `--dataset all`); `--publish` uploads parquet+csv.gz+rds to the `ncaa_baseball_*` releases; `check` audits built vs published | `python/ncaa_baseball_07_datasets_publish.py` | `scripts/run_07_datasets_publish.sh` | **offline** except `gh` | pure function of the tree; re-run overwrites; uploads idempotent (`--clobber`) | `./scripts/run_07_datasets_publish.sh build --season 2024 --publish` |
| 07 | play labels after a parser fix: `relabel` reads the committed `ncaa/pbp/parquet` seasons and labels their plays again with the installed parser; blanks a running score that counts plays instead of runs; refuses if a row, another page column (`builders.PBP_BASE_COLUMNS`) or the runs-add-up count would get worse | `python/ncaa_baseball_07_datasets_publish.py` | `scripts/run_07_datasets_publish.sh`, or the hand-run `ncaa_baseball_relabel.yml` workflow (a dry run by default) | **offline** except `gh` | seasons whose labels are current are skipped (`--force` uploads them anyway); about 2 minutes a season | `./scripts/run_07_datasets_publish.sh relabel --season 2012:2026 --dry-run` |
| 07 | player ids: `player-ids` reads the team and player ids of the committed `ncaa/player_stats/parquet` seasons again from the saved pages (`ncaa/raw/{season}/`), and gives `ncaa/player_batting_from_pbp` the same team ids; refuses if a game has no saved page or a row differs. For seasons built before sportsdataverse-py #2036, whose `team_id` joins to nothing. A later `build` of such a season reads them the same way | `python/ncaa_baseball_07_datasets_publish.py` | `scripts/run_07_datasets_publish.sh`, or the hand-run `ncaa_baseball_player_ids.yml` workflow (a dry run by default) | **offline** except `gh` | re-run gives the same files; about 2 minutes a season | `./scripts/run_07_datasets_publish.sh player-ids --season 2012:2026 --dry-run` |
| 08 | player xwalk: NCAA↔ESPN players → `ncaa/xwalk/espn_athlete_id/{season}.json`, the stage-05 rosters matched to the players ESPN's game summaries name, inside one ESPN team. Only matched games with play-by-play have players (2026: 1,374 games; 2020: none), so teams that never played in one stay null (`no_espn_players`). ESPN gives some players more than one id in a season: the one seen in most games is `espn_athlete_id`, the others are in `espn_other_athlete_ids`. A fuzzy match must agree on the surname. A shortened first name (`N. Squires`, most of ESPN's 2015) is linked last, as `short_first_name`, when it fits one player of the whole roster | `python/ncaa_baseball_08_player_xwalk_build.py` | `scripts/run_08_player_xwalk_build.sh` | offline for NCAA; one ESPN summary per new game, 1 a second (through ProxyBonanza only when both ESPN hosts answer 403) | each game's player list kept in `ncaa/xwalk/espn_game_athletes/{season}/`; a failed fetch leaves nothing and is asked again; 5 failures in a row ⇒ rc=1; `--no-fetch` matches what is on disk | `./scripts/run_08_player_xwalk_build.sh --season 2026` |
| — | combined ad-hoc runner (discover + capture in one browser session) | `python/ncaa_pbp/run.py` | — | online | as above | `NCAA_PROXY_POOL=... python -m ncaa_pbp.run --year 2026 --out ./ncaa` |

`scripts/_env.sh` is sourced by every launcher (not run): repo root, sdv-py
sibling checkout first on `PYTHONPATH` (so its feat branches win over the venv
pin), venv python resolution (this repo's `.venv`, else sdv-py's),
`PYTHONUNBUFFERED`, and — online stages only — `NCAA_PROXY_POOL` (respected if
set; else built from the `.Renviron` Decodo creds at call time). `run_stage`
tees to `logs/<prefix>_<ts>.log` and prints `EXIT=<rc>`.

## Run order (one season)

```sh
./scripts/run_01_schedules_scrape.sh --season 2026            # all 3 divisions
./scripts/run_04_rosters_scrape.sh   --season 2026
./scripts/run_02_games_scrape.sh     --season 2026 --max 200  # repeat until 0 new
./scripts/run_05_datasets_build.sh   --season 2026            # offline
./scripts/run_06_xwalk_build.sh      --season 2026            # ESPN crosswalk
./scripts/run_07_datasets_publish.sh build --season 2026 --publish  # season datasets + release
./scripts/run_08_player_xwalk_build.sh --season 2026          # ESPN players; weekly in season, below
```

Watch any stage live: `tail -f logs/<schedules|games|rosters|datasets|xwalk|datasets_publish|player_xwalk>_<ts>.log`
(the path is printed at start). Completion: grep `EXIT=` in the log.

## New games in season

A team page links a game only once it has been played, and stage 01 never fetches a saved page again. Alone, it leaves
a season in progress at the day its pages were first saved. `--scoreboard-days N` adds the missing step
(`ncaa_pbp/scoreboard.py`): it reads one scoreboard page per day for the N days up to yesterday, fetches again only the
pages of teams that do not link a game listed there, and rebuilds the schedule master. Stage 02 then sees the new
contest ids. The nightly driver runs it for D-I with N = 4.

    ./scripts/run_01_schedules_scrape.sh --season 2027 --division 1 --scoreboard-days 4
    ./scripts/run_01_schedules_scrape.sh --season 2027 --division 1 --scoreboard-days 30   # after a long gap
    ./scripts/run_01_schedules_scrape.sh --season 2027 --division 2 --scoreboard-days 120  # D-II schedule, by hand

A board that cannot be read is skipped and the others are used. The step ends with 1 when:

- any board was not read (three in a row stop that division);
- three or more boards between March 1 and May 9 list no game at all;
- five team pages in a row fail, or more than half of those it had to fetch;
- the fetched pages do not link the games the boards list (`unlinked` in the last line; a few are normal: not posted
  yet, or called off).

Team pages saved until then are kept and go into the master. The next run fetches only what is still missing.

## Backfill

Same stages, different `--season` — no separate implementation. Re-running any
stage for a completed season fetches nothing (01/04 re-read persisted html, 02
skips captured bundles) and exits 0.

stats.ncaa.org is a hostile host: US-residential transport required (datacenter
IPs get an edge 403), ban = breaker hard stop — cool down before re-running.
The legacy trees (`ncaa/game_pbp`, `ncaa/team_schedules`, `ncaa/contest_pbp`,
`ncaa/schedules`, `ncaa/pbp`) belong to the R daily cron and are not touched by
these stages.

## Tests

```sh
uv run pytest -q         # or:
PYTHONPATH="/mnt/sdv_repos/sdv-py:$PWD/python" \
  /mnt/sdv_repos/sdv-py/.venv/bin/python -m pytest tests -q
```

`tests/test_stage_numbering.py` is the stage gate: the built stage set is
exactly {01..08}, each shim delegates to its working module (`ncaa_pbp.*`, or
`ncaa_baseball_data_build.cli` for 07), each `run_NN_*.sh` invokes its own
shim, and this runbook lists every stage and launcher.

## Division scope

**Game capture is D-I only** (2026-08-27 scope call; D-II/III backfill when the
community wants it): stage 02 filters the schedule master by `division`, and
`ncaa_pbp.schedules.DEFAULT_DIVISIONS = (1,)` carries that policy. Widen with
`--division 2` / `--all-divisions` on stage 02 (and `--division` on stage 04).

The raw and parsed trees **archive every division ever captured** (nothing is
thrown away); stage 07 filters to `builders.RELEASE_DIVISIONS` when building,
so a partially-captured division never ships as if it were complete. Widen a
build with `--all-divisions`.

**`play_number` in `ncaa_baseball_pbp` can have gaps (2019-2023).** The R-era copies of those seasons hold rows that
are a half inning's totals ("H: 1 LOB: 1"), not plays. Stage 07 drops them (`builders.drop_inning_totals`) and every play
keeps the number it had. Order plays by it; do not count plays with it.

**2026 D-II/III games are being captured** (owner, 2026-12-21) with `--division 2` and `--division 3`, into the
same `ncaa/raw/2026/`. That is capture only: no parse or publish of them has been approved. Stage 03 has no
division filter, so a later `--season 2026` parse would include them (stage 07 still releases D-I only). Before any 2023
D-II/III capture is parsed, note that 2023 legacy payloads are keyed by contest id, so a D-II/III capture payload
that has plays replaces the legacy one and stage 07 then drops it: the released 2023 data would lose that game.

**Schedule discovery stays D-I..D-III** — the R-era `ncaa_baseball_schedules`
releases ship all three divisions, so a D-I-only master would regress a
published dataset, and team pages are ~3% of a season's fetch cost. The
published `schedule` dataset therefore keeps its full division coverage while
pbp/box datasets are D-I.

## MLB pipeline

Separate producer from the NCAA chain, sharing the repo's `_env.sh` and
`_git_commit.sh`. Floor is **1988** -- the first season with COMPLETE
pitch-by-pitch (measured: 1986-87 carry ~115 pitches/game, 1988-89 carry
241-300). Schedule data exists to 1901 and pbp to 1950, but 1950-87 coverage is
uneven *within* a season and needs a completeness audit before publishing.

| Stage | Script | Notes |
|---|---|---|
| 01 schedules | `run_mlb_01_schedules.sh --season 2026` | **ONE call per season** (181 dates, ~2,450 games, ~1 s). Also the daily delta discovery. |
| 02 capture | `run_mlb_02_games.sh --season 2026` | `feed/live` -> `mlb/raw/{season}/{game_pk}.json.gz`, file-exists resumable, atomic writes. A working copy, not committed: every game is kept in [baseballr-mlb-raw](https://github.com/sportsdataverse/baseballr-mlb-raw) |
| 03 parse | `run_mlb_03_parse.sh --season 2026` | OFFLINE -> `mlb/pbp/mlb_{pbp,pitches,runners,officials}_{season}.parquet`. `--only officials` writes that one table and leaves the others alone |
| 04 statcast | `run_mlb_04_statcast.sh --season 2026` | Savant (no proxy) -> `mlb/statcast_raw/{season}/{season}-MM.parquet`, 2015+, month-resumable |
| 05 publish | `run_mlb_05_publish.sh --dataset <pbp\|pitches\|runners\|statcast\|schedule\|officials\|transactions> --season 2026 --publish` | parquet + csv.gz + rds per season to `mlb_pbp` / `mlb_pitches` / `mlb_runners` / `mlb_statcast` / `mlb_schedules` / `mlb_officials` / `mlb_transactions`; sides built in a tempdir, never kept |
| 06 statcast compile | `run_mlb_06_statcast_compile.sh --season 2026` | OFFLINE monthly raws -> `mlb/statcast/mlb_statcast_{season}.parquet` (+ int `season`, pinned dtypes). **Gitignored** staging: a full season is 86-107 MiB, at/over GitHub's 100 MiB blob limit |
| 07 savant leaderboards | `run_mlb_07_savant_leaderboards.sh` (capture), `... gate`, `... publish --dry-run\|--publish` | Savant (no proxy), 36 boards via sdv-py `mlb_statcast_leaderboard_<board>` -> `mlb/savant_leaderboards/<board>/mlb_savant_<board>_{season}.parquet` (committed; variants stacked with a `variant` column), each board from its own first season; board-season resumable; pace `SDV_MLB_SAVANT_LB_SLEEP`; tags `mlb_savant_<board>` |
| 08 transactions | `run_mlb_08_transactions.sh --season 2026` (or `--start 2001 --end 2026`) | **ONE call per year**, majors and minors -> `mlb/transactions/mlb_transactions_{season}.parquet` (committed), published by stage 05 as `mlb_transactions`. Its own year-round driver, `daily_mlb_transactions.sh`, because the nightly one rests from December to February |

Stages 02 and 03 read a season's games from both places, so a past season is parsed again from saved games:
clone baseballr-mlb-raw with only that season (README, *Configuration*) and set `SDV_MLB_RAW_ROOT` to its `mlb/raw`. Stage 02
asks again only for the finals MLB serves without plays, which are in neither place (120 in 2001, 41 in 2000, up to 4 in other
seasons); stage 03 needs none of them, and it stops when the season's published plays hold a game neither place has.

    ./scripts/daily_mlb_capture.sh                  # nightly: 01 -> 02 -> 03 -> commit
    ./scripts/daily_mlb_transactions.sh             # every day of the year: 08 -> commit -> 05
    ./scripts/run_mlb_backfill.sh 2026 1988         # full corpus, newest-first
    ./scripts/run_mlb_statcast_backfill.sh 2026 2015  # Statcast: 04 -> 06 -> commit, per season
    tail -f logs/daily_mlb_$(date -u +%Y%m%d).log

**Transport.** `statsapi.mlb.com` returns **406 to this host directly** -- every
header variant, it is destination-side IP filtering. The transport routes
through **ProxyBonanza** (`PROXY_KEY` + `PROXY_PKG`; note it is *not*
`PROXYBONANZA_API_KEY` on this box). **Decodo does not work for statsapi**
(0/5 ports, `CONNECT tunnel failed`), so do not point this at the NCAA vendor
config. Baseball Savant needs no proxy.

**Scope.** Default capture is regular season + postseason (`R,F,D,L,W`).
Spring training / exhibition / all-star are excluded: they add ~570 games a
season and carry no Statcast, so including them dilutes every tracking-derived
column with nulls. Override with `--game-types`.

**Measured cost** (1988-2026 = 92,340 games, ~6.93 GB gzipped):

| Phase | Cost |
|---|---|
| scrape | ~2.3 h at 8 workers (17.4 h sequential, ~1 h at 16) |
| build | ~34 min single-core (45.5 games/s) |

Pace is env-only: `SDV_MLB_WORKERS` (default 8 -- 16 was measured at 26 req/s
against one host and is deliberately not the default), `SDV_MLB_SLEEP`,
`SDV_MLB_RETRIES`, `SDV_MLB_TIMEOUT`.

## Daily driver (droplet cron)

`scripts/daily_ncaa_baseball_capture.sh` is the nightly in-season driver,
composing the same numbered stages (01 → 02 → 03 → 04 → 05) at daily pace.
Modelled on `ncaa-mbb-hoops-raw/scripts/daily_mbb_scraper.sh`.

The crontab previously called `run_backfill_all.sh 2026 2026` for this, which
is a **backfill**: it shards, commits per stage, and its season loop, disk guard
and cooldowns are all sized for replaying whole seasons. A nightly incremental
inherited backfill pacing and backfill failure semantics from it.

Guards, both fatal: `NCAA_VENDOR` must be set (a cron shell does not source
`.Renviron`, so the ProxyBonanza fallback cannot work), and `$SDV_PY` must be on
`main` (the stages import sportsdataverse from that working tree, so a feature
branch there runs unreviewed code against a ban-on-sight host).

One dead stage does not stop its siblings; every failure surfaces in the exit
code. Commits once at the end through `_git_commit.sh`.

    NCAA_VENDOR=decodo_patchright ./scripts/daily_ncaa_baseball_capture.sh
    tail -f logs/daily_ncaa_baseball_$(date -u +%Y%m%d).log

Tunables (env only): `NCAAB_SEASON` (default: current calendar year — NCAA
baseball is a spring sport, so season = calendar year), `NCAAB_MAX` (default
200 contests/run; stage 02's not-yet-captured filter makes re-runs free),
`NCAAB_SCOREBOARD_DAYS` (default 4; 0 turns the scoreboard step off).

## Campaign orchestrator

`scripts/run_backfill_all.sh START END` runs the full per-season chain
(01 schedules ×`SHARDS` → 04 rosters ×`SHARDS` → 02 games ×`SHARDS` → 06 xwalk → 03 parse →
05 reference datasets → 07 build+publish), committing and pushing after every
stage — season-sized batches. Resumable end to end; stops at the coverage
floor (empty D1 team list). Proxy pool auto-built from `~/.Renviron` Decodo
creds; Chromium tmp on block storage; 5G root-disk guard.

    ./scripts/run_backfill_all.sh 2026 2024      # capture era
    tail -f logs/bf_<season>_*.log

## Weekly player links (droplet cron)

`scripts/weekly_ncaa_baseball_player_xwalk.sh` runs stage 08 for the current season on Mondays from February to June and
pushes `ncaa/xwalk/espn_athlete_id/{season}.json` with the games it read. It asks ESPN only, one request a second. When
the links drop below 98% of the last push it puts the season file back and exits 1. The crontab line is in its header.
