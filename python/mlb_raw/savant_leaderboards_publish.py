"""Stage 07 gate + publish: ``mlb/savant_leaderboards/`` -> ``mlb_savant_<board>`` release tags.

GATE (offline, on the committed tree), per board:

* at least one season with rows, and every season from the board's first
  season with data through its last is present (no holes);
* every file has rows; ids are ``Int64``;
* no variant's rows repeat across two seasons (Savant ignoring the season) or
  across two variants of one season (Savant ignoring the variant);
* no variant answers the same row count every season unless the board declares
  that ``cap`` (Savant cutting the answer short);
* a column keeps one dtype in every season and no number is stored as text
  (``*_formatted`` display columns aside): either one means the board's ``dtypes``
  needs an entry;
* columns added or dropped across seasons are REPORTED (Savant adds columns over
  the years), not failed.

PUBLISH reuses the repo's helpers exactly as stage 05 does: csv.gz + rds are built
by :func:`mlb_raw.publish.write_side_formats` into a temporary directory under the
repo root and deleted after the upload; :func:`mlb_model_publish.artifacts.upload_artifacts`
does one ``gh release upload --clobber`` per changed file (parquet last) and stamps
the release sidecars. A missing release is created first with a body that states
source, seasons, variants and capture dates. A publishing run uploads only the
files of the boards it was asked for, never a glob of another tag.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import time

from mlb_raw.savant_leaderboards import (
    BOARDS,
    LAST_SEASON,
    OUT_DIR,
    TAG_PREFIX,
    is_id_column,
    load_manifest,
    variant_digest,
)

REPO = "sportsdataverse/sportsdataverse-data"
PRODUCER = "python/mlb_raw/savant_leaderboards.py"
URL = "https://github.com/{repo}/releases/download/{tag}/{tag}_{{season}}.parquet"


def board_files(root: pathlib.Path, name: str) -> "dict[int, pathlib.Path]":
    d = root / OUT_DIR / name
    pat = re.compile(rf"{re.escape(TAG_PREFIX + name)}_(\d{{4}})\.parquet")
    return {int(m.group(1)): p for p in sorted(d.glob("*.parquet")) if (m := pat.fullmatch(p.name))}


_DIGITS = r"^-?\d+(\.0+)?$"
_NUMBER = r"^\s*-?(\d+\.?\d*|\.\d+)\s*$"


def gate_board(root: pathlib.Path, name: str, manifest: "dict | None" = None) -> dict:
    """Gate one board against its own spec and the capture manifest.

    Coverage: every season from the board's first through ``LAST_SEASON`` is
    either a file or a season Savant answered EMPTY (recorded in the manifest).
    Empty seasons before the first season with rows are the board's real start;
    after the last they are reported (a season Savant has not published yet);
    between two seasons with rows they fail. Anything neither banked nor recorded
    fails. Reported, not failed: column-name drift across seasons, a
    variant Savant answered empty, a season far below the board's median rows.
    """
    import polars as pl

    entries = (manifest if manifest is not None else load_manifest(root)).get(name, {})
    board = BOARDS[name]
    files = board_files(root, name)
    res: dict = {
        "board": name,
        "failures": [],
        "notes": [],
        "seasons": {},
        "drift": [],
        "variants": set(),
    }
    empty = {int(k) for k, e in entries.items() if e.get("status") == "empty"}
    for k, e in entries.items():
        if e.get("suspect"):
            res["failures"].append(f"{k}: suspect -- {e['suspect']}")
    if not files:
        res["failures"].append("no season with rows")
        res["ok"] = False
        return res
    lo, hi = min(files), max(files)
    for s in range(board.first, LAST_SEASON + 1):
        if s in files:
            continue
        if s not in empty:
            res["failures"].append(f"{s}: neither banked nor recorded empty")
        elif lo < s < hi:
            res["failures"].append(f"{s}: empty between seasons with rows")
        elif s > hi:
            res["notes"].append(f"{s}: Savant answered empty (after the last season with rows)")
    seen_season: dict = {}
    dtypes: dict = {}  # column -> (dtype, first season seen)
    counts: dict = {}  # variant -> row count per season
    prev_schema = None
    for s in sorted(files):
        try:
            df = pl.read_parquet(files[s])
            seasons_in = set(df.get_column("season").unique().to_list())
            variants_in = df.get_column("variant").unique(maintain_order=True).to_list()
        except Exception as exc:  # noqa: BLE001 - a broken file is a gate failure, not a crash
            res["failures"].append(f"{s}: unreadable: {type(exc).__name__}: {exc}")
            continue
        res["seasons"][s] = df.height
        if df.height == 0:
            res["failures"].append(f"{s}: file has 0 rows")
            continue
        if seasons_in != {s}:
            res["failures"].append(f"{s}: season column holds {sorted(seasons_in)}")
        for c, t in df.schema.items():
            if not is_id_column(c) or t == pl.Int64:
                continue
            col = df.get_column(c)
            if t != pl.String or col.drop_nulls().str.contains(_DIGITS).all():
                res["failures"].append(f"{s}: id column {c!r} is {t}, not Int64")
        for c, t in df.schema.items():
            if t != pl.String or is_id_column(c) or c.endswith("_formatted"):
                continue
            vals = df.get_column(c).drop_nulls()
            if vals.len() and vals.str.contains(_NUMBER).all():
                res["failures"].append(f"{s}: column {c!r} stores numbers as text")
        rows_v = (entries.get(str(s)) or {}).get("variants", {})
        for v in board.variants:
            if v not in variants_in:
                if rows_v.get(v) == 0:
                    res["notes"].append(f"{s}/{v}: Savant answered empty")
                else:
                    res["failures"].append(f"{s}/{v}: variant missing and not recorded empty")
        extra = set(variants_in) - set(board.variants)
        if extra:
            res["failures"].append(f"{s}: variants not in the board spec: {sorted(extra)}")
        digests: dict = {}
        for v in variants_in:
            res["variants"].add(v)
            rows = df.filter(pl.col("variant") == v)
            counts.setdefault(v, []).append(rows.height)
            d = variant_digest(rows)
            if d in digests:
                res["failures"].append(
                    f"{s}: variants {digests[d]!r} and {v!r} hold identical rows"
                )
            digests[d] = v
            if (v, d) in seen_season:
                res["failures"].append(f"{s}/{v}: rows identical to season {seen_season[(v, d)]}")
            seen_season[(v, d)] = s
        schema = dict(df.schema)
        if prev_schema is not None:
            added = sorted(set(schema) - set(prev_schema))
            dropped = sorted(set(prev_schema) - set(schema))
            if added or dropped:
                res["drift"].append({"season": s, "added": added, "dropped": dropped})
        for c, t in schema.items():
            t0, s0 = dtypes.setdefault(c, (t, s))
            if t != t0:
                res["failures"].append(f"{s}: column {c!r} is {t}, but {t0} in {s0}")
        prev_schema = schema
    for v, ns in counts.items():
        if board.cap is not None and max(ns) > board.cap:
            res["failures"].append(f"{v}: {max(ns)} rows, over the declared cap of {board.cap}")
        elif board.cap is None and len(ns) >= 3 and len(set(ns)) == 1:
            res["failures"].append(f"{v}: {ns[0]} rows in every season -- an undeclared row cap?")
    if res["seasons"]:
        med = sorted(res["seasons"].values())[len(res["seasons"]) // 2]
        for s, n in res["seasons"].items():
            if n < 0.25 * med:
                res["notes"].append(f"{s}: {n} rows, under a quarter of the median {med}")
    res["first"], res["last"] = lo, hi
    res["rows"] = sum(res["seasons"].values())
    res["variants"] = sorted(res["variants"])
    res["ok"] = not res["failures"]
    return res


def release_body(name: str, g: dict, manifest: dict) -> str:
    tag = f"{TAG_PREFIX}{name}"
    board = BOARDS[name]
    banked = set(g["seasons"])
    dates = sorted(
        {
            m["captured_on"]
            for k, m in manifest.get(name, {}).items()
            if int(k) in banked and m.get("status", "banked") == "banked"
        }
    )
    cap = dates[0] if len(dates) == 1 else (f"{dates[0]} to {dates[-1]}" if dates else "unknown")
    url = URL.format(repo=REPO, tag=tag)
    params = {v: {**board.season, **p} for v, p in board.variants.items()}
    n = len(g["seasons"])
    lines = [
        f"**MLB Baseball Savant leaderboard: `{name}`**, one file per season, every variant stacked "
        "with a `variant` column and a `season` column.",
        "",
        f"**{n} seasons** ({g['first']}-{g['last']}) · **{g['rows']:,} rows** · "
        f"variants: {', '.join(f'`{v}`' for v in g['variants'])}"
        + (f" ({board.note})" if board.note else ""),
        "",
        f"Source: Baseball Savant (`baseballsavant.mlb.com`), fetched through sportsdataverse-py "
        f"`sportsdataverse.mlb.mlb_statcast_leaderboard_{name}()`, Savant's default filters for "
        "everything not set here (minimums, game type, team), and these query parameters per variant "
        f"(`{{season}}` = the file's season): `{json.dumps(params)}`.",
        "",
        f"Captured {cap} (UTC dates). Savant revises its leaderboards as data is corrected; a "
        "season's file is what Savant served on its capture date. Built by "
        f"`{PRODUCER}` in sportsdataverse/baseballr-data.",
        "",
        "| Format | Name pattern |",
        "|---|---|",
        f"| `parquet` | `{tag}_{{season}}.parquet` |",
        f"| `csv.gz` | `{tag}_{{season}}.csv.gz` |",
        f"| `rds` | `{tag}_{{season}}.rds` |",
        "",
        "Direct download (no auth, no API key):",
        "",
        "```",
        url.replace("{season}", str(g["last"])),
        "```",
        "",
        "Python: `polars.read_parquet(url)` on the URL above (no sportsdataverse-py loader yet).",
        "",
        "Data: MLB Advanced Media / Baseball Savant.",
    ]
    return "\n".join(lines)


def _gh(args: "list[str]") -> subprocess.CompletedProcess:
    return subprocess.run(["gh", *args], capture_output=True, text=True, timeout=300)


def publish_board(
    root: pathlib.Path, name: str, g: dict, manifest: dict, *, dry_run: bool, runner=None
) -> dict:
    import polars as pl
    from mlb_model_publish.artifacts import (
        _gh_runner,
        release_digests,
        upload_artifacts,
        upload_release_sidecars,
    )

    from mlb_raw.publish import write_side_formats

    tag = f"{TAG_PREFIX}{name}"
    body = release_body(name, g, manifest)
    files = board_files(root, name)
    created = False
    if dry_run:
        print(f"[dry-run] {tag}: {len(files)} seasons -> {3 * len(files)} assets\n{body}\n")
    elif release_digests(tag, REPO) is None:
        r = _gh(
            [
                "release",
                "create",
                tag,
                "-R",
                REPO,
                "--title",
                tag,
                "--notes",
                body,
                "--latest=false",
            ]
        )
        if r.returncode:
            raise RuntimeError(f"gh release create {tag}: {r.stderr.strip()}")
        created = True
    with tempfile.TemporaryDirectory(dir=root, prefix=".publish_tmp_") as td:
        stage = pathlib.Path(td)
        made = []
        for s, p in files.items():
            base = p.stem
            dst = stage / p.name
            dst.write_bytes(p.read_bytes())
            made.append(dst)
            made += write_side_formats(
                pl.read_parquet(p), base, stage, f"MLB Baseball Savant {name} leaderboard"
            )
        if len(made) != 3 * len(files):
            # write_side_formats only WARNS when rds cannot be written; a tag that
            # promises parquet + csv.gz + rds must not ship without one.
            raise RuntimeError(
                f"{tag}: built {len(made)} assets for {len(files)} seasons, not 3 each"
            )
        r = upload_artifacts(
            stage, tag, REPO, files=made, dry_run=dry_run, runner=runner, pkg_function=PRODUCER
        )
    if not dry_run and not r["uploaded"] and "timestamp.txt" not in release_digests(tag, REPO):
        # an earlier run uploaded every asset and died before the stamp
        upload_release_sidecars(tag, runner=runner or _gh_runner, pkg_function=PRODUCER, repo=REPO)
    if not dry_run and not created:
        # a rerun may carry new seasons or a corrected note: keep the text current
        e = _gh(["release", "edit", tag, "-R", REPO, "--notes", body])
        if e.returncode:
            raise RuntimeError(f"gh release edit {tag}: {e.stderr.strip()}")
    return {
        "tag": tag,
        "created": created,
        "assets": len(made),
        **{k: r[k] for k in ("uploaded", "skipped")},
    }


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("step", choices=["gate", "publish"])
    ap.add_argument("--boards", default="all")
    ap.add_argument("--root", default=".")
    ap.add_argument("--report", default=None, help="write the gate result as JSON here")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--publish", action="store_true")
    a = ap.parse_args(argv)
    if a.step == "publish" and not (a.dry_run or a.publish):
        ap.error("publish needs --dry-run or --publish")

    root = pathlib.Path(a.root)
    boards = sorted(BOARDS) if a.boards == "all" else a.boards.split(",")
    unknown = [b for b in boards if b not in BOARDS]
    if unknown:
        ap.error(f"unknown boards: {unknown}")
    manifest = load_manifest(root)
    gates = {b: gate_board(root, b, manifest) for b in boards}
    for b, r in gates.items():
        drift = f" drift@{[d['season'] for d in r['drift']]}" if r["drift"] else ""
        span = f"{r.get('first')}-{r.get('last')}" if r["seasons"] else "-"
        print(
            f"GATE {b}: {'PASS' if r['ok'] else 'FAIL'} seasons={span} n={len(r['seasons'])} "
            f"rows={r.get('rows', 0)} variants={r['variants']}{drift} {r['failures'] or ''}"
        )
    if a.report:
        pathlib.Path(a.report).write_text(
            json.dumps(gates, indent=1, default=str), encoding="utf-8"
        )
    failed = [b for b, r in gates.items() if not r["ok"]]
    if a.step == "gate":
        print(
            f"GATE {'PASS' if not failed else 'FAIL'}: {len(boards) - len(failed)}/{len(boards)} boards"
        )
        return 1 if failed else 0
    if failed:
        print(f"REFUSING to publish: gate failed for {failed}")
        return 1
    rc = 0
    for b in boards:
        try:
            st = publish_board(root, b, gates[b], manifest, dry_run=a.dry_run)
            print(f"PUBLISHED {st}", flush=True)
        except Exception as exc:  # noqa: BLE001 - one board must not stop the others
            print(f"PUBLISH {b}: FAILED {type(exc).__name__}: {exc}", flush=True)
            rc = 1
            if a.publish:
                # gh failed: a rate limit or an outage would fail every board after this one
                # too and leave half-filled public releases. Rerun to resume.
                print("STOPPED: rerun the same command to resume", flush=True)
                break
        if a.publish:
            time.sleep(2)  # GitHub's secondary (upload) rate limit
    return rc


if __name__ == "__main__":
    sys.exit(main())
