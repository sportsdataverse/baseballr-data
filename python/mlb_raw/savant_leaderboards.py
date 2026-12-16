"""Stage 07 -- Baseball Savant leaderboards -> committed per-board-season parquet.

Every Savant leaderboard sdv-py wraps as ``mlb_statcast_leaderboard_<board>``
(36 of them; ``custom`` is a query builder, not a board, and is excluded) is
captured season by season through THAT wrapper, never a hand-rolled URL, so the
rows match what the package's own callers and models read.

WHY BOARD SPECS: the wrappers expose ``type`` / ``year`` / ``team``, but Savant's
boards do not share one query scheme. Measured 2026-12-15 against each board's
page (its ``serverParams`` / form selects) and the live CSV:

* ``year=`` works for the classic boards (expected stats, percentile rankings, ...).
* the run-value family (baserunning, catcher blocking/throwing, pitcher running
  game, ...) ignores ``year`` and reads ``season_start`` / ``season_end``;
* the bat-tracking/catcher-framing/stance/FRV family reads ``seasonStart`` /
  ``seasonEnd``; arm angles and timer infractions read ``season``;
* ``active_spin`` folds its variant into the year (``2024_spin-based``).

Sent as ``year`` alone, those boards silently answer with the CURRENT season for
every year asked -- a plausible, non-empty, wrong frame. So each board carries its
season parameters and its variants (the entity ``type`` it offers: batter /
pitcher / catcher / fielder, positions, metric views), passed through the
wrapper's ``params=`` hook, and every answer is checked before it is banked:

* **season echo** -- a frame carrying a ``year``/``season`` column must contain
  the season asked for;
* **season ignored** -- a variant whose rows are byte-identical to another
  season's rows of the same board-variant is Savant ignoring the season: refused;
* **ids** -- ``*_id`` / entity id columns are cast to ``Int64`` with no loss
  (a float id must be integral, a string id all digits), else the board-season fails.

Grain: ONE file per board-season, all variants stacked with a ``variant`` column
(``all`` for a board with a single view) and a ``season`` column. A file is
written whole or not at all, atomically; resume skips board-seasons on disk.

Pace is env-only:
  SDV_MLB_SAVANT_LB_SLEEP     seconds after EVERY request, success or not (default 2)
  SDV_MLB_SAVANT_LB_BACKOFF   base seconds slept after a 403/429 (doubles; default 60)

A 403/429 that outlives sdv-py's own retries counts against the board; two in a
row stop that board (the rest of the run goes on), and three stopped boards stop
the run -- Savant is then refusing us, and hammering on only makes it worse.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import os
import pathlib
import re
import sys
import time
from dataclasses import dataclass, field
from typing import Callable, Optional

SLEEP = float(os.environ.get("SDV_MLB_SAVANT_LB_SLEEP", "2"))
BACKOFF = float(os.environ.get("SDV_MLB_SAVANT_LB_BACKOFF", "60"))
LAST_SEASON = int(os.environ.get("SDV_MLB_SAVANT_LB_LAST", "2026"))  # last season asked for
MAX_CONSECUTIVE_BLOCKS = 2  # 403/429s in a row before a board is stopped
MAX_STOPPED_BOARDS = 3  # stopped boards before the whole run stops
OUT_DIR = pathlib.Path("mlb") / "savant_leaderboards"
TAG_PREFIX = "mlb_savant_"

# Season-parameter templates ("{season}" is filled per request).
YEAR = {"year": "{season}"}
SNAKE = {"season_start": "{season}", "season_end": "{season}"}
CAMEL = {"seasonStart": "{season}", "seasonEnd": "{season}"}
SEASON = {"season": "{season}"}


@dataclass(frozen=True)
class Board:
    """How one leaderboard is asked for one season.

    ``first`` is the board's own first season (the earliest its page offers).
    ``season`` is the season-parameter template; ``variants`` maps a variant
    name to its extra parameters (templated like ``season``). ``all`` is the
    single-view variant. ``cap`` is the row limit Savant puts on every answer of
    a board that is cut short; the gate fails a capped board that does not say so.
    ``dtypes`` pins columns whose type Savant's CSV leaves open (an all-blank or
    all-integral season reads differently from the next), so every season of a
    board concatenates.
    """

    first: int
    season: dict
    variants: dict = field(default_factory=lambda: {"all": {}})
    note: str = ""
    cap: Optional[int] = None
    dtypes: dict = field(default_factory=dict)  # column -> polars dtype name


#: Every park-factor number comes as text from the page's embedded JSON.
_PARK_INTS = ("key_is_year_rolling", "key_num_years_rolling", "key_year", "n_pa") + tuple(
    f"index_{m}"
    for m in (
        "runs woba wobatto wobacon xwobacon xbacon obp so bb bacon hits 1b 2b 3b hr hardhit"
    ).split()
)


def _types(*names: str, key: str = "type") -> dict:
    return {n: {key: n} for n in names}


BOARDS: "dict[str, Board]" = {
    "active_spin": Board(
        2017,
        {},
        {"spin-based": {"year": "{season}_spin-based"}, "observed": {"year": "{season}_observed"}},
        "variant = Savant's active-spin method; `spin-based` starts in 2020",
    ),
    "arm_angles": Board(2020, SEASON, _types("pitcher")),
    "arm_strength": Board(2020, YEAR, _types("player")),
    "baserunning": Board(2016, SNAKE),
    "baserunning_run_value": Board(2016, SNAKE),
    "basestealing_run_value": Board(2016, SNAKE),
    "bat_tracking": Board(2023, CAMEL, _types("batter", "pitcher")),
    "batted_ball": Board(2015, YEAR, _types("batter", "pitcher")),
    "catch_probability": Board(2016, YEAR),
    "catcher_blocking": Board(2018, SNAKE),
    "catcher_framing": Board(2018, CAMEL, _types("catcher", "pitcher", "batter")),
    "catcher_stance": Board(2020, CAMEL, _types("catcher", "pitcher", "batter")),
    "catcher_throwing": Board(2016, SNAKE),
    "exit_velocity_barrels": Board(
        2015, YEAR, _types("batter", "pitcher"), dtypes={"avg_hr_distance": "Float64"}
    ),
    "expected_stats": Board(2015, YEAR, _types("batter", "pitcher")),
    "fielding_run_value": Board(
        2016,
        CAMEL,
        _types("fielder", "pitcher", "batter"),
        "`fielder` is the player's own fielding; `pitcher` is the defense behind that pitcher and "
        "`batter` the defense against that batter",
        dtypes=dict.fromkeys(
            ("fielding_runs_prevented_on_rec1b", "blocking_runs", "abs_runs"), "Float64"
        ),
    ),
    "home_runs": Board(
        2019,
        YEAR,
        _types("Batter", "Pitcher", key="player_type"),
        "counts include postseason home runs",
    ),
    "outfield_directional_oaa": Board(2016, YEAR),
    "outfield_jump": Board(2016, YEAR),
    "outs_above_average": Board(
        2016,
        YEAR,
        {
            "all": {"type": "Fielder", "pos": ""},
            **{
                name: {"type": "Fielder", "pos": code}
                for name, code in (
                    ("1b", "3"),
                    ("2b", "4"),
                    ("3b", "5"),
                    ("ss", "6"),
                    ("lf", "7"),
                    ("cf", "8"),
                    ("rf", "9"),
                )
            },
        },
        "variant = fielding position; `all` is the player's total over every position, under "
        "Savant's default minimum, so some players appear only under a position",
    ),
    "park_factors": Board(
        2015,
        YEAR,
        _types("year"),
        "Savant's default 3-year rolling window ending in the file's season; `year_range` names the "
        "seasons, and a newer park can cover fewer",
        dtypes=dict.fromkeys(_PARK_INTS, "Int64"),
    ),
    "percentile_rankings": Board(2015, YEAR, _types("batter", "pitcher")),
    "pitch_arsenal_stats": Board(2019, YEAR, _types("pitcher", "batter")),
    "pitch_arsenals": Board(
        2008,
        YEAR,
        _types("avg_speed", "n_", "avg_spin"),
        "variant = metric per pitch type: `avg_speed` mph, `avg_spin` rpm, `n_` usage percent; "
        "Savant has no spin values before 2015",
    ),
    "pitch_movement": Board(
        2017,
        YEAR,
        {"all": {"pitch_type": "ALL"}},
        dtypes={"rise": "Float64", "tail": "Float64"},
    ),
    "pitch_tempo": Board(2010, SNAKE, _types("Pit", "Bat")),
    "pitcher_running_game": Board(2016, SNAKE),
    "poptime": Board(2015, YEAR),
    "running_splits": Board(2015, YEAR),  # type=raw|percent: identical CSVs (measured)
    "spin_direction": Board(2020, YEAR, {"all": {"pitch_type": "ALL"}}),
    "sprint_speed": Board(2015, YEAR),
    "swing_path": Board(2023, CAMEL, _types("batter")),
    # The CSV stops at 300 rows: checked against pitch-level Statcast 2015-2019, they
    # are the 300 players with the most pitches in the group.
    "swing_take": Board(
        2008,
        YEAR,
        _types("Batter", "Pitcher", key="group"),
        "Savant answers only the 300 players with the most pitches per variant and season, "
        "so this is not every player",
        cap=300,
    ),
    "swing_timing": Board(2023, {"season[]": "{season}"}, _types("batter", "pitcher")),
    "timer_infractions": Board(2023, SEASON, _types("Pit", "Bat", "Cat")),
    "year_to_year": Board(
        2017,
        YEAR,
        _types("Batter", "Pitcher", key="group"),
        "Savant's default metric, hard-hit percent, for the players with both the file's season and "
        "the next one; every file repeats a player's values for all seasons, so stacking files "
        "repeats players",
    ),
}

#: Columns that hold an id and are pinned to Int64 (exact names, plus any ``*_id``).
_ID_NAMES = {"batter", "pitcher", "catcher", "fielder", "runner", "id", "mlbam_id"}
_ID_RE = re.compile(r"(^|_)id$")
_SEASON_COLS = ("year", "season", "game_year", "start_year", "end_year")

log = logging.getLogger("savant_lb")


class SeasonMismatch(RuntimeError):
    """Savant answered with a different season than the one asked for."""


class IdCastError(RuntimeError):
    """An id column could not be pinned to Int64 without losing a value."""


def is_id_column(name: str) -> bool:
    return name in _ID_NAMES or bool(_ID_RE.search(name))


def pin_ids(df, where: str):
    """Cast every id column to Int64, refusing any cast that would lose a value.

    Integer columns cast directly; a float column must be integral; a string
    column must be all digits (blank -> null). A non-numeric string column named
    like an id (``team_id = "NYY"`` style) is left as read and reported, never
    nulled -- the caller records it.
    """
    import polars as pl

    left = []
    casts = []
    for c, t in df.schema.items():
        if not is_id_column(c) or t == pl.Int64:
            continue
        s = df.get_column(c)
        if t.is_integer():
            casts.append(pl.col(c).cast(pl.Int64))
        elif t.is_float():
            nn = s.drop_nulls().drop_nans()
            if nn.len() and not (nn == nn.round(0)).all():
                raise IdCastError(f"{where}: id column {c!r} holds non-integral floats")
            casts.append(pl.col(c).fill_nan(None).cast(pl.Int64))
        elif t == pl.String:
            st = s.str.strip_chars()
            nonblank = st.filter(st.is_not_null() & (st != ""))
            if nonblank.len() and not nonblank.str.contains(r"^-?\d+(\.0+)?$").all():
                left.append(c)
                continue
            casts.append(
                pl.col(c)
                .str.strip_chars()
                .replace("", None)
                .str.replace(r"\.0+$", "")
                .cast(pl.Int64)
            )
        elif t == pl.Null:
            casts.append(pl.col(c).cast(pl.Int64))
        else:
            left.append(c)
    if not casts:
        return df, left
    out = df.with_columns(casts)
    for c in [c for c in df.columns if c in out.columns and is_id_column(c) and c not in left]:
        before = df.get_column(c)
        if before.dtype.is_float():
            before_n = before.fill_nan(None).null_count()
        elif before.dtype == pl.String:
            before_n = before.str.strip_chars().replace("", None).null_count()
        else:
            before_n = before.null_count()
        if out.get_column(c).null_count() != before_n:
            raise IdCastError(f"{where}: casting {c!r} to Int64 lost values")
    return out, left


def pin_dtypes(df, board: Board):
    """Cast the board's declared columns; a value that does not fit raises."""
    import polars as pl

    return df.with_columns(
        pl.col(c).cast(getattr(pl, t)) for c, t in board.dtypes.items() if c in df.columns
    )


def frame_digest(df) -> str:
    """Order-insensitive content hash of a frame (Savant's row order is not stable)."""
    rows = sorted(df.write_csv(include_header=False).splitlines())
    return hashlib.sha256(("\n".join([",".join(df.columns), *rows])).encode()).hexdigest()


def variant_digest(df) -> str:
    """:func:`frame_digest` of one variant's rows, comparable fresh or read back from disk.

    On disk a variant sits in a frame stacked with the others: ``season``/``variant``
    are added, columns only another variant has are null-filled, and a shared column
    may be widened (Int64 -> Float64) by the diagonal concat. So the bookkeeping
    columns and all-null columns are dropped and every numeric column is compared as
    Float64; the digest of a fresh frame then equals the digest of its banked copy.
    """
    import polars as pl

    df = df.drop([c for c in ("season", "variant") if c in df.columns])
    df = df.select([c for c in df.columns if df.get_column(c).null_count() < df.height])
    return frame_digest(
        df.with_columns(pl.col(c).cast(pl.Float64) for c, t in df.schema.items() if t.is_numeric())
    )


def check_season_echo(df, season: int, where: str) -> None:
    """A frame that names its season must name the one asked for."""
    for c in _SEASON_COLS:
        if c in df.columns and df.height:
            vals = {str(v) for v in df.get_column(c).drop_nulls().unique().to_list()}
            if vals and str(season) not in vals:
                raise SeasonMismatch(f"{where}: asked for {season}, {c} holds {sorted(vals)[:4]}")
            if vals and len(vals) > 1:
                raise SeasonMismatch(f"{where}: asked for {season}, {c} spans {sorted(vals)[:4]}")


def _fill(template: dict, season: int) -> dict:
    return {k: (v.format(season=season) if isinstance(v, str) else v) for k, v in template.items()}


def request_params(board: Board, variant: str, season: int) -> dict:
    return {**_fill(board.season, season), **_fill(board.variants[variant], season)}


def default_fetch(name: str, params: dict):
    from sportsdataverse.mlb import mlb_statcast

    fn = getattr(mlb_statcast, f"mlb_statcast_leaderboard_{name}")
    return fn(params=params)


def board_path(root: pathlib.Path, name: str, season: int) -> pathlib.Path:
    return root / OUT_DIR / name / f"{TAG_PREFIX}{name}_{season}.parquet"


def http_status(exc: BaseException) -> Optional[int]:
    m = re.search(r"HTTP (\d{3})", str(exc))
    return int(m.group(1)) if m else None


@dataclass
class Counters:
    requests: int = 0
    ok: int = 0
    empty: int = 0
    failed: int = 0
    http_403: int = 0  # final answers (after sdv-py's retries)
    http_429: int = 0
    retried_403: int = 0  # every 403/429 sdv-py saw and retried, from its log
    retried_429: int = 0
    stopped_boards: list = field(default_factory=list)


class _RetryCounter(logging.Handler):
    """Counts the 403/429 answers sdv-py's ``download`` retried before giving up or recovering."""

    def __init__(self, counters: Counters):
        super().__init__(logging.WARNING)
        self.c = counters

    def emit(self, record: logging.LogRecord) -> None:
        msg = record.getMessage()
        if "persisted after" in msg:
            return  # the terminal line of a retry chain, already counted
        if msg.startswith("retryable status 403"):
            self.c.retried_403 += 1
        elif msg.startswith("retryable status 429"):
            self.c.retried_429 += 1


class BoardStopped(RuntimeError):
    pass


def fetch_variant(
    name: str,
    board: Board,
    variant: str,
    season: int,
    counters: Counters,
    state: dict,
    fetch: Callable,
    sleep: Callable = time.sleep,
):
    """One request. Returns the normalized frame (maybe 0 rows) or raises."""
    import polars as pl

    params = request_params(board, variant, season)
    where = f"{name}/{variant}/{season}"
    counters.requests += 1
    t0 = time.monotonic()
    try:
        df = fetch(name, params)
    except Exception as exc:  # noqa: BLE001 - classified, logged and re-raised
        status = http_status(exc)
        counters.failed += 1
        print(
            f"  REQ {where} params={params} -> FAIL {type(exc).__name__} status={status}: "
            f"{str(exc)[:160]}",
            flush=True,
        )
        if status in (403, 429):
            counters.http_403 += status == 403
            counters.http_429 += status == 429
            state["blocks"] = state.get("blocks", 0) + 1
            back = BACKOFF * 2 ** (state["blocks"] - 1)
            print(
                f"  BACKOFF {back:.0f}s after HTTP {status} ({state['blocks']} in a row on {name})",
                flush=True,
            )
            sleep(back)
            if state["blocks"] >= MAX_CONSECUTIVE_BLOCKS:
                raise BoardStopped(f"{name}: {state['blocks']} consecutive HTTP 403/429") from exc
        raise
    finally:
        if SLEEP:
            sleep(SLEEP)
    state["blocks"] = 0
    if not isinstance(df, pl.DataFrame):
        raise TypeError(f"{where}: wrapper returned {type(df).__name__}, not a polars frame")
    secs = time.monotonic() - t0
    if df.height == 0:
        counters.empty += 1
        print(f"  REQ {where} params={params} -> EMPTY ({secs:.1f}s)", flush=True)
        return df
    counters.ok += 1
    check_season_echo(df, season, where)
    df, left = pin_ids(df, where)
    df = pin_dtypes(df, board)
    if left:
        print(f"  NOTE {where}: id-named columns left as read (not integer): {left}", flush=True)
    print(
        f"  REQ {where} params={params} -> OK rows={df.height} cols={df.width} ({secs:.1f}s)",
        flush=True,
    )
    return df


def assemble(name: str, season: int, frames: "dict[str, object]"):
    """Stack variants, with ``season`` and ``variant`` first. Empty variants are dropped."""
    import polars as pl

    parts = []
    for v, df in frames.items():
        if df.height == 0:
            continue
        if "season" in df.columns:
            df = df.drop("season")  # check_season_echo already proved it equals `season`
        if "variant" in df.columns:
            raise RuntimeError(f"{name}/{season}: Savant column 'variant' collides with ours")
        parts.append(
            df.with_columns(pl.lit(season, pl.Int64).alias("season"), pl.lit(v).alias("variant"))
        )
    if not parts:
        return None
    out = pl.concat(parts, how="diagonal_relaxed")
    lead = ["season", "variant"]
    return out.select(lead + [c for c in out.columns if c not in lead])


def _banked_digests(root: pathlib.Path, name: str) -> "dict[tuple, int]":
    """(variant, digest) -> season for every season of ``name`` already on disk."""
    import polars as pl

    seen: dict = {}
    for p in sorted((root / OUT_DIR / name).glob(f"{TAG_PREFIX}{name}_*.parquet")):
        df = pl.read_parquet(p)
        season = int(df.get_column("season")[0])
        for v in df.get_column("variant").unique().to_list():
            seen[(v, variant_digest(df.filter(pl.col("variant") == v)))] = season
    return seen


def capture_board(
    root: pathlib.Path,
    name: str,
    seasons: "list[int]",
    counters: Counters,
    manifest: dict,
    *,
    force: bool = False,
    fetch: Callable = default_fetch,
    sleep: Callable = time.sleep,
    today: Optional[str] = None,
) -> dict:
    """Capture every season of one board. Returns per-season status.

    The manifest is saved after every banked, empty or failed season, so a killed
    run keeps the bookkeeping of everything it wrote.
    """
    board = BOARDS[name]
    status: dict = {}
    state: dict = {}
    entries = manifest.setdefault(name, {})
    today = today or dt.datetime.now(dt.timezone.utc).date().isoformat()
    # (variant, digest) -> season: seeded from disk so a resumed or --seasons run is
    # checked against every season already banked, not only this run's.
    seen = _banked_digests(root, name)
    for season in seasons:
        if season < board.first:
            continue
        out = board_path(root, name, season)
        if out.exists() and not force:
            status[season] = "skipped"
            continue
        frames = {}
        this_season: "dict[str, str]" = {}  # digest -> variant, for the variant-ignored guard
        try:
            for v in board.variants:
                df = fetch_variant(name, board, v, season, counters, state, fetch, sleep)
                if df.height:
                    d = variant_digest(df)
                    prior = seen.get((v, d))
                    if prior is not None and prior != season:
                        # Both seasons are suspect: the earlier file may itself hold
                        # whatever season Savant fell back to. Flag it for the gate.
                        if str(prior) in entries:
                            entries[str(prior)]["suspect"] = (
                                f"variant {v!r} rows identical to season {season}"
                            )
                        raise SeasonMismatch(
                            f"{name}/{v}/{season}: rows identical to season {prior} -- "
                            "Savant ignored the season parameter"
                        )
                    if d in this_season:
                        raise SeasonMismatch(
                            f"{name}/{v}/{season}: rows identical to variant {this_season[d]!r} -- "
                            "Savant ignored the variant parameter"
                        )
                    this_season[d] = v
                frames[v] = df
        except BoardStopped:
            save_manifest(root, manifest)
            raise
        except Exception as exc:  # noqa: BLE001 - one season must not kill the board
            status[season] = f"failed: {type(exc).__name__}: {str(exc)[:200]}"
            print(f"  {name} {season}: NOT BANKED ({status[season]})", flush=True)
            save_manifest(root, manifest)
            continue
        per_variant = {v: f.height for v, f in frames.items()}
        df = assemble(name, season, frames)
        if df is None:
            entries[str(season)] = {
                "status": "empty",
                "captured_on": today,
                "variants": per_variant,
            }
            save_manifest(root, manifest)
            status[season] = "empty"
            print(f"  {name} {season}: every variant empty -- no file", flush=True)
            continue
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(f".{os.getpid()}.tmp")
        try:
            df.write_parquet(tmp)
            tmp.replace(out)  # atomic: a killed run never leaves a half-written season
        finally:
            tmp.unlink(missing_ok=True)
        for v, f in frames.items():
            if f.height:
                seen[(v, variant_digest(f))] = season
        entries[str(season)] = {
            "status": "banked",
            "captured_on": today,
            "rows": df.height,
            "variants": per_variant,  # a 0 here is a variant Savant answered empty
            "columns": df.width,
        }
        save_manifest(root, manifest)
        status[season] = f"captured rows={df.height} variants={per_variant}"
        print(f"  {name} {season}: BANKED {out.name} rows={df.height} {per_variant}", flush=True)
    return status


def manifest_path(root: pathlib.Path) -> pathlib.Path:
    return root / OUT_DIR / "manifest.json"


def load_manifest(root: pathlib.Path) -> dict:
    p = manifest_path(root)
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def save_manifest(root: pathlib.Path, manifest: dict) -> None:
    p = manifest_path(root)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(p)


def run_capture(
    root: pathlib.Path, boards: "list[str]", seasons: "list[int]", force: bool, **io
) -> int:
    """Capture ``boards`` x ``seasons``; ``io`` (fetch=, sleep=) is the test seam."""
    if not seasons or not boards:
        raise ValueError("nothing to capture: empty board or season list")
    counters = Counters()
    handler = _RetryCounter(counters)
    logging.getLogger("sdv.dl_utils").addHandler(handler)
    try:
        return _run(root, boards, seasons, force, counters, io)
    finally:
        logging.getLogger("sdv.dl_utils").removeHandler(handler)


def _run(root, boards, seasons, force, counters, io) -> int:
    manifest = load_manifest(root)
    started = dt.datetime.now(dt.timezone.utc)
    print(
        f"START {started:%Y-%m-%dT%H:%M:%SZ} boards={len(boards)} seasons={seasons[0]}-{seasons[-1]} "
        f"sleep={SLEEP}s backoff={BACKOFF}s",
        flush=True,
    )
    rc = 0
    summary = {}
    for name in boards:
        print(
            f"BOARD {name} first={BOARDS[name].first} variants={list(BOARDS[name].variants)}",
            flush=True,
        )
        try:
            summary[name] = capture_board(
                root, name, seasons, counters, manifest, force=force, **io
            )
        except BoardStopped as exc:
            counters.stopped_boards.append(name)
            summary[name] = {"stopped": str(exc)}
            print(f"  STOPPED {exc}", flush=True)
            rc = 1
            if len(counters.stopped_boards) >= MAX_STOPPED_BOARDS:
                print(
                    f"ABORT: {len(counters.stopped_boards)} boards stopped on 403/429", flush=True
                )
                save_manifest(root, manifest)
                break
        save_manifest(root, manifest)  # after every board: resumable bookkeeping
        if any(str(s).startswith("failed") for s in summary[name].values()):
            rc = 1
    finished = dt.datetime.now(dt.timezone.utc)
    print(
        f"FINISH {finished:%Y-%m-%dT%H:%M:%SZ} elapsed={(finished - started).total_seconds():.0f}s "
        f"requests={counters.requests} ok={counters.ok} empty={counters.empty} "
        f"failed={counters.failed} http403={counters.http_403} http429={counters.http_429} "
        f"retried403={counters.retried_403} retried429={counters.retried_429} "
        f"stopped={counters.stopped_boards}",
        flush=True,
    )
    print("SUMMARY " + json.dumps(summary, sort_keys=True), flush=True)
    return rc


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--boards", default="all", help="comma list of board names, or 'all'")
    ap.add_argument(
        "--start", type=int, default=None, help="first season (default: each board's own)"
    )
    ap.add_argument("--end", type=int, default=LAST_SEASON)
    ap.add_argument(
        "--seasons", default=None, help="explicit comma list of seasons (overrides range)"
    )
    ap.add_argument("--root", default=".")
    ap.add_argument("--force", action="store_true", help="refetch board-seasons already on disk")
    a = ap.parse_args(argv)

    boards = sorted(BOARDS) if a.boards == "all" else a.boards.split(",")
    unknown = [b for b in boards if b not in BOARDS]
    if unknown:
        ap.error(f"unknown boards: {unknown}")
    if a.seasons:
        seasons = sorted({int(s) for s in a.seasons.split(",")})
    else:
        lo = a.start if a.start is not None else min(BOARDS[b].first for b in boards)
        seasons = list(range(lo, a.end + 1))
    if not seasons:
        ap.error("empty season range (--start after --end?)")
    return run_capture(pathlib.Path(a.root), boards, seasons, a.force)


if __name__ == "__main__":
    sys.exit(main())
