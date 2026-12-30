"""CLI -- ``ncaa_baseball_data_build build --dataset {ds|all} --season YYYY [--publish|--dry-run]``.

Build maps this repo's tree onto the release layout
(``ncaa/{dataset}/parquet/{stem}_{season}.parquet`` via ``io.write_dataset``,
which also stages the csv.gz release asset and upserts the manifest).
``--publish`` uploads parquet + csv.gz + rds to the dataset's release on
sportsdataverse/sportsdataverse-data (``publish.py``, ported from
ncaa-mfb-football-data). ``--dataset all`` builds every payload-family dataset
from ONE sweep over the 100k+ parsed payloads (``builders.build_season``) and
writes the per-season finals-QA frame to ``ncaa/qa/`` (committed, never
released).

``relabel --season YYYY[:YYYY] [--publish|--dry-run]`` reads the committed pbp
seasons and labels their plays again with the installed parser: no raw pages,
no payloads, about two minutes a season.

``player-ids --season YYYY[:YYYY] [--publish|--dry-run]`` reads the teams' and players' ids
in the committed player stats seasons again from the saved pages, ``ncaa/raw/{season}/``, and
gives the batting lines made from them the same team ids. No statistic changes. About two
minutes a season.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from ncaa_baseball_data_build import batting_from_pbp
from ncaa_baseball_data_build._logging import get_logger
from ncaa_baseball_data_build.builders import (
    PAYLOAD_DATASETS,
    RELEASE_DIVISIONS,
    build_season,
    recaptured_contests,
    refresh_player_ids,
    relabel_season,
    with_new_team_ids,
)
from ncaa_baseball_data_build.config import REGISTRY, DatasetSpec, raw_root
from ncaa_baseball_data_build.io import write_dataset

log = get_logger()

_LEGACY_SCHEDULE_LAST = 2023  # 2012-2023 schedules come from the committed R-era frames


def _reference_frame(spec: DatasetSpec, season: int, raw: Path) -> pl.DataFrame:
    """teams / schedule / rosters from the raw tree's parquet (2024+), with the
    committed legacy R-era frame as the pre-2024 schedule fallback."""
    if spec.name == "teams":
        files = sorted((raw / "ncaa" / "teams" / "parquet").glob(f"{season}_d*.parquet"))
        if not files:
            raise FileNotFoundError(
                f"teams {season}: no {season}_d*.parquet under {raw / 'ncaa/teams/parquet'}"
            )
        return pl.concat([pl.read_parquet(f) for f in files], how="diagonal_relaxed")
    if spec.name == "rosters":
        f = raw / "ncaa" / "rosters" / "parquet" / f"{season}.parquet"
        if not f.is_file():
            raise FileNotFoundError(f"rosters {season}: {f} not found")
        return pl.read_parquet(f)
    # schedule: capture-era schedule master when present, else the committed
    # legacy R-era frame re-emitted AS-IS (loaders depend on its columns --
    # never reshape it; the season stamp is the only addition). Through
    # _LEGACY_SCHEDULE_LAST the legacy frame wins over a master UNLESS the season
    # was re-captured by the Python pipeline (raw bundles exist): a re-scraped
    # season publishes its capture-era master like 2024+ (owner call 2026-10-30),
    # while a season with only legacy payloads keeps its released R-era shape.
    master = raw / "ncaa" / "schedule_master" / "parquet" / f"{season}.parquet"
    legacy = raw / "ncaa" / "schedules" / "parquet" / f"{spec.stem}_{season}.parquet"
    if (
        season <= _LEGACY_SCHEDULE_LAST
        and legacy.is_file()
        and not recaptured_contests(raw, season)
    ):
        return pl.read_parquet(legacy)
    if master.is_file():
        return pl.read_parquet(master)
    if legacy.is_file():
        return pl.read_parquet(legacy)
    raise FileNotFoundError(f"schedule {season}: neither {master} nor {legacy} exists")


def _batting_from_pbp(season: int, base: Path) -> pl.DataFrame:
    """Batting lines from the built pbp, for a season whose box pages have no stat columns."""
    if season not in batting_from_pbp.SEASONS:
        raise ValueError(f"{season} has official batting lines in player_stats")
    pbp, players = (
        pl.read_parquet(base / "ncaa" / s.name / "parquet" / f"{s.stem}_{season}.parquet")
        for s in (REGISTRY["pbp"], REGISTRY["player_stats"])
    )
    listed = players.select("contest_id").unique()
    pbp, _ = relabel_season(pbp.join(listed, on="contest_id", how="semi", maintain_order="left"))
    return batting_from_pbp.batting_from_pbp(pbp, players)


def _finish(
    df: pl.DataFrame, spec: DatasetSpec, season: int, base: Path, *, release: bool
) -> pl.DataFrame:
    # ALWAYS stamp -- never trust an upstream `season` to agree with the asset
    # name (an asset NAMED _2026 whose rows said 2025 once made sdv-db's
    # season-key check silently ingest 0 rows). Name and column can never drift.
    df = df.with_columns(pl.lit(season, dtype=pl.Int64).alias("season"))
    write_dataset(df, spec, season, base=base, release=release)
    return df


def build_dataset(
    spec: DatasetSpec,
    season: int,
    base: Path,
    raw: Path,
    *,
    release: bool = False,
    divisions: "tuple[int, ...]" = RELEASE_DIVISIONS,
) -> pl.DataFrame:
    """Build ONE dataset for a season and write it via ``io``.

    Payload-family datasets run the full season sweep for just this dataset
    (per-dataset builds may re-scan); ``--dataset all`` goes through ``_build``
    which shares one sweep instead.
    """
    if spec.name in PAYLOAD_DATASETS:
        frames = build_season(season, raw, divisions)
        if not frames["games"].height:
            raise FileNotFoundError(
                f"{spec.name} {season}: no parsed payloads under {raw / 'ncaa' / 'json'}"
            )
        df = frames[spec.name]
    elif spec.name == "player_batting_from_pbp":
        df = _batting_from_pbp(season, base)
    else:
        df = _reference_frame(spec, season, raw)
    return _finish(df, spec, season, base, release=release)


def _write_qa(qa: pl.DataFrame, season: int, base: Path) -> None:
    """Finals QA frame -> committed ``ncaa/qa/`` (small, never released)."""
    out = base / "ncaa" / "qa" / f"qa_pbp_finals_{season}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    qa.write_parquet(out)
    ok = (qa.get_column("finals_match") == True).sum()  # noqa: E712
    unv = qa.get_column("finals_match").null_count()
    txt = (qa.get_column("text_match") == True).sum()  # noqa: E712
    stale = qa.filter((pl.col("finals_match") == False) & (pl.col("text_match") == True)).height  # noqa: E712
    log.info(
        "qa %s: %d/%d exact, %d unverifiable, %d flagged (%d stale score column); text runs match %d -> %s",
        season,
        ok,
        qa.height,
        unv,
        qa.height - ok - unv,
        stale,
        txt,
        out,
    )


def _publish(spec: DatasetSpec, season: int, base: Path, dry_run: bool) -> None:
    from ncaa_baseball_data_build import publish

    publish.publish_dataset(spec, season, base=base, dry_run=dry_run)


def _build(args: argparse.Namespace) -> int:
    raw = Path(args.raw_root) if args.raw_root else raw_root()
    base = Path(args.base)
    release = args.publish or args.dry_run
    # release scope: D-I unless explicitly widened (the raw/parsed trees keep
    # every captured division; publishing filters so a partially-captured
    # division never ships as if complete)
    divisions = () if getattr(args, "all_divisions", False) else RELEASE_DIVISIONS

    if args.dataset != "all":
        spec = REGISTRY[args.dataset]
        build_dataset(spec, args.season, base, raw, release=release, divisions=divisions)
        if release:
            _publish(spec, args.season, base, args.dry_run)
        return 0

    # --dataset all: reference frames individually, then EVERY payload-family
    # dataset (+ QA) from one sweep over the payloads.
    for name in ("teams", "schedule", "rosters"):
        spec = REGISTRY[name]
        try:
            build_dataset(spec, args.season, base, raw, release=release, divisions=divisions)
        except FileNotFoundError as exc:
            # pre-capture seasons have no teams/rosters source at all; only the
            # schedule has a legacy fallback, so its absence stays fatal.
            if name == "schedule":
                raise
            log.warning("skipping %s %s: %s", name, args.season, exc)
            continue
        if release:
            _publish(spec, args.season, base, args.dry_run)

    frames = build_season(args.season, raw, divisions)
    if not frames["games"].height:
        raise FileNotFoundError(
            f"season {args.season}: no parsed payloads under {raw / 'ncaa' / 'json'}"
        )
    for name in PAYLOAD_DATASETS:
        spec = REGISTRY[name]
        _finish(frames[name], spec, args.season, base, release=release)
        if release and not frames[name].height:
            # The guard above only proves the season has PARSED payloads, which is a
            # statement about `games`. The box-score datasets are capture-era only
            # (2024+), so a legacy season satisfies that guard and still yields zero
            # rows here -- publishing it ships a schema-only asset that makes the tag
            # advertise coverage it does not have. Build it locally, do not release it.
            log.warning(
                "not publishing %s %s: 0 rows (outside this dataset's capture era)",
                name,
                args.season,
            )
            continue
        if release:
            _publish(spec, args.season, base, args.dry_run)
    _write_qa(frames["qa"], args.season, base)
    return 0


def _seasons(text: str) -> range:
    """``2024`` or ``2012:2026``, both ends included; a range the wrong way round is refused."""
    first, _, last = text.partition(":")
    seasons = range(int(first), int(last or first) + 1)
    if not seasons:
        raise ValueError(f"no season in {text!r}: write the earlier one first")
    return seasons


def _relabel(args: argparse.Namespace) -> int:
    """Label the committed pbp seasons' plays again with the installed parser."""
    from ncaa_baseball_data_build import rds

    spec = REGISTRY["pbp"]
    base = Path(args.base)
    release = args.publish or args.dry_run
    for season in _seasons(args.season):
        parquet = base / "ncaa" / spec.name / "parquet" / f"{spec.stem}_{season}.parquet"
        df, changed = relabel_season(pl.read_parquet(parquet))
        log.info("relabel %s: %d plays, changed %s", season, df.height, changed or "nothing")
        if not changed and not args.force:
            continue
        _finish(df, spec, season, base, release=release)
        if not release:
            continue
        # publish_dataset only warns when the .rds cannot be made, which would leave the
        # old labels in the release's .rds beside a new parquet. Make it here, or stop.
        staged = base / "ncaa" / "_release_build" / spec.name / f"{spec.stem}_{season}.rds"
        rds.to_rds(parquet, staged)
        _publish(spec, season, base, args.dry_run)
    return 0


def _player_ids(args: argparse.Namespace) -> int:
    """Give the committed player stats seasons, and the batting lines made from them, the teams' own ids."""
    from ncaa_baseball_data_build import rds

    base = Path(args.base)
    release = args.publish or args.dry_run
    for season in _seasons(args.season):
        spec = REGISTRY["player_stats"]
        old = pl.read_parquet(
            base / "ncaa" / spec.name / "parquet" / f"{spec.stem}_{season}.parquet"
        )
        df = refresh_player_ids(old, base / "ncaa" / "raw" / str(season), workers=args.workers)
        log.info(
            "player ids %s: %d rows, %d team ids (%d before), %d rows without one",
            season,
            df.height,
            df.get_column("team_id").n_unique(),
            old.get_column("team_id").n_unique(),
            df.get_column("team_id").null_count(),
        )
        # Both are ready before either is written: the lines need the old ids of the first file.
        built = [(spec, df)]
        if season in batting_from_pbp.SEASONS:
            spec = REGISTRY["player_batting_from_pbp"]
            lines = pl.read_parquet(
                base / "ncaa" / spec.name / "parquet" / f"{spec.stem}_{season}.parquet"
            )
            built.append((spec, with_new_team_ids(lines, old, df)))
        for spec, frame in built:
            _finish(frame, spec, season, base, release=release)
        for spec, _ in built if release else ():
            # As in _relabel: a missing .rds must stop the run, not leave the old ids in the release's.
            stem = f"{spec.stem}_{season}"
            parquet = base / "ncaa" / spec.name / "parquet" / f"{stem}.parquet"
            rds.to_rds(parquet, base / "ncaa" / "_release_build" / spec.name / f"{stem}.rds")
            _publish(spec, season, base, args.dry_run)
    return 0


def _check(args: argparse.Namespace) -> int:
    """Compare each dataset's LOCALLY BUILT seasons against what the release holds.

    Semantics ported from ncaa-mfb-football-data: only ``built - live`` is
    fatal; ``GhUnavailable`` exits 2 (could-not-look is not there-are-gaps).
    """
    from ncaa_baseball_data_build.publish import (
        DEFAULT_REPO,
        GhUnavailable,
        published_seasons,
    )

    datasets = list(REGISTRY) if args.dataset == "all" else [args.dataset]
    base = Path(args.base)
    missing_total = 0
    for name in datasets:
        spec = REGISTRY[name]
        built = {
            int(p.stem.rsplit("_", 1)[1])
            for p in (base / "ncaa" / spec.name / "parquet").glob(f"{spec.stem}_*.parquet")
            if p.stem.rsplit("_", 1)[1].isdigit()
        }
        try:
            live = published_seasons(spec, repo=args.repo or DEFAULT_REPO)
        except GhUnavailable as exc:
            log.error("cannot audit %s: %s", name, exc)
            return 2
        if args.porcelain:
            for s in sorted(live):
                print(f"{name} {s}")
            continue
        missing = sorted(built - live)
        extra = sorted(live - built)
        missing_total += len(missing)
        status = "OK  " if not missing else "GAP "
        log.info(
            "%s %-18s built=%d published=%d%s%s",
            status,
            name,
            len(built),
            len(live),
            f" MISSING={missing}" if missing else "",
            f" PUBLISHED_ONLY={extra}" if extra else "",
        )
    if missing_total:
        log.error("%d built season(s) are NOT on their release", missing_total)
    return 1 if missing_total else 0


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(prog="ncaa_baseball_data_build", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    b = sub.add_parser("build", help="payloads/raw parquet -> ncaa/{dataset}/parquet/ [+ publish]")
    b.add_argument("--dataset", default="all", choices=["all", *REGISTRY])
    b.add_argument("--season", type=int, required=True, help="calendar year: 2024 = spring 2024")
    b.add_argument(
        "--base", default=str(Path(__file__).resolve().parents[2]), help="this repo's root"
    )
    b.add_argument(
        "--raw-root",
        default=None,
        help="override $NCAA_BASEBALL_ROOT / the repo root (this repo IS the raw repo)",
    )
    g = b.add_mutually_exclusive_group()
    g.add_argument("--publish", action="store_true", help="upload parquet+csv+rds to the release")
    g.add_argument(
        "--dry-run", action="store_true", help="stage release assets, log would-be uploads"
    )
    b.set_defaults(func=_build)

    r = sub.add_parser("relabel", help="label the committed pbp seasons again [+ publish]")
    r.add_argument("--season", required=True, help="one season or an inclusive range: 2012:2026")
    r.add_argument("--base", default=str(Path(__file__).resolve().parents[2]))
    r.add_argument(
        "--force", action="store_true", help="write and upload a season whose labels are current"
    )
    rg = r.add_mutually_exclusive_group()
    rg.add_argument("--publish", action="store_true", help="upload parquet+csv+rds to the release")
    rg.add_argument(
        "--dry-run", action="store_true", help="stage release assets, log would-be uploads"
    )
    r.set_defaults(func=_relabel)

    i = sub.add_parser(
        "player-ids", help="read the committed player stats' team and player ids again [+ publish]"
    )
    i.add_argument("--season", required=True, help="one season or an inclusive range: 2012:2026")
    i.add_argument("--base", default=str(Path(__file__).resolve().parents[2]))
    i.add_argument("--workers", type=int, default=4)
    ig = i.add_mutually_exclusive_group()
    ig.add_argument("--publish", action="store_true", help="upload parquet+csv+rds to the release")
    ig.add_argument(
        "--dry-run", action="store_true", help="stage release assets, log would-be uploads"
    )
    i.set_defaults(func=_player_ids)

    c = sub.add_parser("check", help="audit built seasons against what each release actually holds")
    c.add_argument("--dataset", default="all", choices=["all", *REGISTRY])
    c.add_argument("--base", default=str(Path(__file__).resolve().parents[2]))
    c.add_argument("--repo", default=None)
    c.add_argument(
        "--porcelain",
        action="store_true",
        help="print '<dataset> <season>' per published unit (resume index)",
    )
    c.set_defaults(func=_check)

    args = ap.parse_args(argv)
    return args.func(args)
