"""Stage 05 -- publish: MLB season parquet -> sportsdataverse-data releases.

Reuses ``mlb_model_publish.artifacts.upload_artifacts`` rather than writing a
second uploader: it already does one ``gh release upload`` per file with
``--clobber`` (a multi-file glob silently drops large assets), creates the
release when absent, and takes an injectable runner so tests never shell out.

COMMITTED vs PUBLISHED, deliberately asymmetric:

  on disk, ever      parquet only -- ``mlb/pbp/*.parquet``, ``mlb/schedule/``,
                     ``mlb/statcast/`` (stage 06 output, gitignored)
  published as assets parquet + csv.gz + rds

csv.gz/rds are built into a TEMPORARY directory and deleted the moment the
upload finishes -- they never exist in the repo, not even gitignored. This is a
space constraint, not a tidiness preference: csv.gz + rds roughly double the
on-disk cost of a 6.4 GB corpus for formats that are fully derivable from the
parquet. A `finally` removes them even when an upload raises, so a failed
publish cannot leave a season's worth of staging behind.

The tempdir is created UNDER the repo root (``dir=root``) rather than /tmp: the
root filesystem is the small one here, and a season's staging is hundreds of MB.

``--dry-run`` and ``--publish`` are mutually exclusive; a season is stamped
``.done_<season>`` only on a clean upload, never on a file merely existing.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import sys
import time

TAGS = {
    "pbp": ("mlb_pbp", "mlb_pbp_{season}.parquet"),
    "pitches": ("mlb_pitches", "mlb_pitches_{season}.parquet"),
    "runners": ("mlb_runners", "mlb_runners_{season}.parquet"),
    "officials": ("mlb_officials", "mlb_officials_{season}.parquet"),
    "statcast": ("mlb_statcast", "mlb_statcast_{season}.parquet"),
    "schedule": ("mlb_schedules", "mlb_schedule_{season}.parquet"),
}
# Committed source per dataset, when it is not mlb/pbp/<asset name>. The schedule
# keeps stage 01's {season}.parquet naming and is uploaded under the asset name.
SOURCES = {
    "statcast": "mlb/statcast/mlb_statcast_{season}.parquet",
    "schedule": "mlb/schedule/{season}.parquet",
}
FLOORS = {"statcast": 2015}  # Statcast's first season
# Published only when named with --dataset: not in "all", which the nightly driver
# runs. Officials are built nightly but have never been released, and a first
# release is a decision, not a side effect. Take it out once 1988-2026 is up.
NOT_IN_ALL = ("officials",)
REPO = "sportsdataverse/sportsdataverse-data"

# Pace/retry for GitHub's secondary (upload) rate limit -- env-only.
RL_SLEEP = float(os.environ.get("SDV_MLB_PUBLISH_SLEEP", "2"))
RL_BACKOFF = float(os.environ.get("SDV_MLB_PUBLISH_BACKOFF", "60"))
RL_RETRIES = int(os.environ.get("SDV_MLB_PUBLISH_RETRIES", "5"))


def source_path(root: pathlib.Path, dataset: str, season: int) -> pathlib.Path:
    rel = SOURCES.get(dataset, "mlb/pbp/" + TAGS[dataset][1])
    return root / rel.format(season=season)


def state_dir(root: pathlib.Path) -> pathlib.Path:
    """Zero-byte `.done_<dataset>_<season>` sentinels only -- never data."""
    return root / "mlb" / "_publish_state"


def build_side_formats(
    root: pathlib.Path, dataset: str, season: int, out: pathlib.Path
) -> "list[pathlib.Path]":
    """Write csv.gz + rds beside the parquet, into gitignored staging.

    rds goes through sdv-py's ``write_rds`` so it carries baseballr's S3 class
    chain -- an R consumer reading a plain serialisation gets a bare data.frame
    and loses the class contract the loaders expect.
    """
    import polars as pl

    _, stem = TAGS[dataset]
    src = source_path(root, dataset, season)
    if not src.exists():
        raise FileNotFoundError(f"{src} -- run the producing stage first")

    base = pathlib.Path(stem.format(season=season)).stem  # mlb_pbp_2024
    return write_side_formats(pl.read_parquet(src), base, out, f"MLB {dataset} data")


def write_side_formats(df, base: str, out: pathlib.Path, label: str) -> "list[pathlib.Path]":
    """Write ``<base>.csv.gz`` + ``<base>.rds`` for ``df`` into ``out``.

    Shared by every parquet tag this repo publishes (stage 05, stage 07), so the
    side formats -- and the rds S3 class chain baseballr's loaders expect --
    never drift between tags. ``label`` becomes the rds ``baseballr_type``.
    """
    import gzip

    import polars as pl

    out.mkdir(parents=True, exist_ok=True)
    made = []
    csv_gz = out / f"{base}.csv.gz"
    # Stream straight into the gzip handle. The previous form wrote the FULL
    # uncompressed CSV, then copyfileobj'd it into a .gz, then unlinked it --
    # which contradicts this module's own reason for existing: a season's
    # plaintext CSV is multiples of the parquet, on the filesystem the space
    # constraint is about. polars 1.x writes to a file handle directly.
    with gzip.open(csv_gz, "wb") as fo:
        df.write_csv(fo)
    made.append(csv_gz)

    try:
        from datetime import datetime, timezone

        from sportsdataverse._rds import write_rds

        # Match mlb_model_publish/builders.py exactly: R has no unsigned integer
        # type, and the S3 class chain is what makes baseballr's loaders see a
        # baseballr_data tibble rather than a bare data.frame.
        rds_df = df.with_columns(
            pl.col(c).cast(pl.Int64)
            for c, t in df.schema.items()
            if t in (pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64)
        )
        rds = out / f"{base}.rds"
        write_rds(
            rds_df,
            rds,
            cls=["baseballr_data", "tbl_df", "tbl", "data.table", "data.frame"],
            attributes={
                "baseballr_timestamp": datetime.now(timezone.utc),
                "baseballr_type": label,
            },
        )
        made.append(rds)
    except (ImportError, AttributeError) as exc:
        # Loud, not silent: an R consumer expecting .rds must not discover the
        # gap by finding the asset missing on the release.
        print(f"  WARN: no rds for {base} ({type(exc).__name__}: {exc})")
    return made


def publish_season(
    root: pathlib.Path, dataset: str, season: int, *, dry_run: bool = True, sides: bool = True
) -> dict:
    """Upload one season. csv.gz/rds exist only for the duration of the upload."""
    import shutil
    import tempfile

    from mlb_model_publish.artifacts import file_sha256, release_digests, upload_artifacts

    tag, stem = TAGS[dataset]
    parquet = source_path(root, dataset, season)
    if not parquet.exists():
        raise FileNotFoundError(f"{parquet} -- run the producing stage first")
    asset = stem.format(season=season)
    base = pathlib.Path(asset).stem  # mlb_pbp_2024

    def _push(d: pathlib.Path) -> int:
        # ONE upload_artifacts call per season: one release listing, then one
        # `gh release upload` per CHANGED file and one sidecar stamp -- the old
        # per-file call re-probed the release and re-stamped the 4 sidecars for
        # every file (66 HTTP requests for a 3-file season, on the shared 5,000/h quota).
        #
        # RETRY ON RATE LIMIT. A 39-season x 3-dataset x 3-format publish is 351
        # uploads, which trips GitHub's SECONDARY (upload) rate limit -- observed
        # as `HTTP 403: API rate limit exceeded` after ~72 season-datasets, with
        # 45 consecutive failures after it. gh exits non-zero and
        # upload_artifacts propagates that, so without this the rest of the run
        # is lost rather than merely delayed. A retry re-lists, so files that
        # already landed are skipped.
        for attempt in range(RL_RETRIES):
            try:
                r = upload_artifacts(d, tag, REPO, pattern="*", dry_run=dry_run)
                if RL_SLEEP and not dry_run:
                    time.sleep(RL_SLEEP)
                return r.get("uploaded", 0) if isinstance(r, dict) else 0
            except Exception as exc:  # noqa: BLE001 - only rate limits are retried
                msg = str(exc).lower()
                rate_limited = "rate limit" in msg or "403" in msg
                if not rate_limited or attempt == RL_RETRIES - 1:
                    raise
                back = RL_BACKOFF * (2**attempt)
                print(
                    f"    rate limited on {tag}/{base}; sleeping {back}s "
                    f"(attempt {attempt + 1}/{RL_RETRIES})",
                    flush=True,
                )
                time.sleep(back)
        return 0

    # Unchanged parquet on the release => the season is fully published: the
    # parquet uploads LAST (upload_artifacts orders it so), and csv.gz/rds are
    # pure functions of it (their bytes differ run to run -- gzip mtime, rds
    # timestamp -- so they cannot be compared themselves). Skipping here also
    # skips building them.
    if not dry_run:
        remote = release_digests(tag, REPO) or {}
        want = [asset] + ([f"{base}.csv.gz", f"{base}.rds"] if sides else [])
        if remote.get(asset) == file_sha256(parquet) and all(n in remote for n in want):
            return {"dataset": dataset, "season": season, "uploaded": 0, "unchanged": True}

    # TemporaryDirectory removes the tree on exit AND on exception, so a
    # failed upload cannot strand hundreds of MB of derivable staging.
    # dir=root keeps it off the small root filesystem (and lets the parquet be
    # hard-linked in under its asset name instead of copied).
    with tempfile.TemporaryDirectory(dir=root, prefix=".publish_tmp_") as td:
        staged = pathlib.Path(td) / asset
        try:
            os.link(parquet, staged)
        except OSError:
            shutil.copyfile(parquet, staged)
        if sides:
            build_side_formats(root, dataset, season, pathlib.Path(td))
        uploaded = _push(pathlib.Path(td))

    if not dry_run and uploaded:
        sd = state_dir(root)
        sd.mkdir(parents=True, exist_ok=True)
        (sd / f".done_{dataset}_{season}").write_text("")
    return {"dataset": dataset, "season": season, "uploaded": uploaded}


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dataset", choices=sorted(TAGS) + ["all"], default="all")
    ap.add_argument("--season", type=int)
    ap.add_argument("--start", type=int)
    ap.add_argument("--end", type=int)
    ap.add_argument("--root", default=".")
    ap.add_argument(
        "--no-sides", action="store_true", help="parquet only; skip the csv.gz/rds release assets"
    )
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--publish", action="store_true")
    a = ap.parse_args(argv)

    if a.season:
        seasons = [a.season]
    elif a.start and a.end:
        lo, hi = sorted((a.start, a.end))
        seasons = list(range(lo, hi + 1))
    else:
        ap.error("need --season, or --start and --end")

    datasets = [d for d in sorted(TAGS) if d not in NOT_IN_ALL] if a.dataset == "all" else [a.dataset]
    root = pathlib.Path(a.root)
    rc = 0
    for ds in datasets:
        for s in seasons:
            if s < FLOORS.get(ds, 0):
                continue  # nothing exists before the dataset's first season
            try:
                st = publish_season(root, ds, s, dry_run=not a.publish, sides=not a.no_sides)
                print(f"  {st}", flush=True)
            except Exception as exc:  # noqa: BLE001 - one season must not kill the range
                print(f"  {ds} {s}: FAILED {type(exc).__name__}: {exc}")
                rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
