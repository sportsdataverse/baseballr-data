"""Capture raw NCAA baseball game bundles from stats.ncaa.org -- idempotent +
resumable.

Fetches all game-detail tabs -- ``/contests/{id}/play_by_play`` plus
``box_score``, ``team_stats``, ``individual_stats`` and ``situational_stats`` --
via an injectable ``fetch_fn`` (live: a held ``NcaaFetcher.with_browser`` session)
and writes one gzipped JSON bundle per contest to ``{out_dir}/{id}.json.gz``
(stage 02 passes ``ncaa/raw/{season}``) -- the tree the ``-data`` ingest + the
sdv-py ``college_baseball_ncaa_*`` parsers read. ``play_by_play`` is the validity
gate; the other tabs are best-effort
(stored ``null`` if a fetch fails, and refetched on the next run). Resume skips only
complete bundles (Ctrl-C safe: bundles are written atomically). A
consecutive-failure breaker hard-stops a ban/challenge storm instead of grinding.

Sport-agnostic: the same capture serves baseball (MBA) and softball (WSB) -- both
render the identical per-inning ``<table class="table">`` markup. The
:func:`sportsdataverse.baseball.college_baseball.parse_college_baseball_ncaa_pbp`
+ ``..._box`` parsers (shipped in sdv-py) consume these bundles.

The umpire crew is on ``/contests/{id}/officials``. It is opt-in (``umpires=True``,
stage 02 ``--umpires``), because the D-I bundles saved without it would otherwise all
count as incomplete. About one game in ten has no such tab: it is asked for only when
the game's own pages link it.
"""

from __future__ import annotations

import gzip
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Optional

FetchFn = Callable[[str], str]

_MIN_PBP_BYTES = 15_000  # a real baseball/softball pbp page is ~45-55 KB; a stub/ban is < 2 KB
# Extra game-detail tabs captured alongside play_by_play (best-effort). Each maps
# to a stats.ncaa.org ``/contests/{id}/{tab}`` page and a sdv-py college_baseball parser.
_EXTRA_TABS = ("box_score", "team_stats", "individual_stats", "situational_stats")
_UMPIRES_TAB = "officials"


def bundle_path(contest_id: "str | int", out_dir: "str | Path") -> Path:
    return Path(out_dir) / f"{contest_id}.json.gz"


def _load_bundle(path: Path) -> "Optional[dict[str, object]]":
    """A saved bundle, or None when absent or unreadable (a write cut short by a kill)."""
    try:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, EOFError, ValueError):
        return None


def _links_umpires(bundle: "dict[str, object]") -> bool:
    link = f"/contests/{bundle.get('contest_id')}/{_UMPIRES_TAB}"
    return any(link in str(bundle.get(tab) or "") for tab in ("play_by_play", *_EXTRA_TABS))


def _missing_tabs(bundle: "dict[str, object]", umpires: bool = False) -> "list[str]":
    missing = [tab for tab in _EXTRA_TABS if bundle.get(tab) is None]
    if umpires and bundle.get(_UMPIRES_TAB) is None and _links_umpires(bundle):
        missing.append(_UMPIRES_TAB)
    return missing


def is_captured(contest_id: "str | int", out_dir: "str | Path", *, umpires: bool = False) -> bool:
    """Resume predicate -- only a COMPLETE bundle is skipped. A tab whose fetch was
    refused (a site-wide Terms lockout) is stored null; counting that bundle as
    captured hid the gap from stage 02's retry passes and its publish gate.
    With ``umpires``, a game that links an umpires tab needs that one too."""
    bundle = _load_bundle(bundle_path(contest_id, out_dir))
    return bundle is not None and not _missing_tabs(bundle, umpires)


def _is_whole(html: "Optional[str]") -> bool:
    # a full-size page whose footer follows its last table. A page cut off on the way would
    # otherwise be stored short of innings, or as a game without plays, for good.
    return (
        bool(html)
        and len(html) >= _MIN_PBP_BYTES
        and html.rfind("Terms and Conditions") > html.rfind("</table>")
    )


def _looks_real(html: "Optional[str]") -> bool:
    # a real pbp page renders innings as <table class="table">; a challenge stub /
    # ban page is tiny and table-less.
    return _is_whole(html) and 'class="table"' in html.lower()


def _is_game_page(html: "Optional[str]", contest_id: "str | int") -> bool:
    # this contest's full page shell (it links its own box score) -- a real game with no
    # pbp on stats.ncaa.org renders it with no inning tables. Retrying never adds them.
    return _is_whole(html) and f"/contests/{contest_id}/box_score" in html


def capture_contest(
    fetch_fn: FetchFn,
    contest_id: "str | int",
    out_dir: "str | Path",
    *,
    pbp_settled: bool = False,
    umpires: bool = False,
) -> str:
    """Fetch + persist one contest bundle, or repair a saved one's null tabs.

    Returns ``"skipped"`` (already complete), ``"captured"`` (written or repaired),
    or ``"failed"`` (fetch raised, the pbp page was not real content, or none of a
    saved bundle's missing tabs came: the file is left as it was).

    ``pbp_settled`` (a past season): this contest's page shell without inning tables
    is final -- stats.ncaa.org never got pbp for the game -- so it is kept, not
    retried forever. Off for the current season, where pbp can post days late.

    ``umpires`` also stores the ``officials`` tab of a game that links one.
    """
    path = bundle_path(contest_id, out_dir)
    bundle = _load_bundle(path)
    saved = bundle is not None
    if bundle is None:
        try:
            pbp = fetch_fn(f"contests/{contest_id}/play_by_play")
        except Exception:  # noqa: BLE001 - any transport failure = a failed capture, breaker counts it
            return "failed"
        if not (_looks_real(pbp) or (pbp_settled and _is_game_page(pbp, contest_id))):
            return "failed"
        bundle = {"contest_id": str(contest_id), "play_by_play": pbp}
    todo = _missing_tabs(bundle, umpires)
    if not todo:
        return "skipped"
    for tab in todo:  # best-effort; pbp already landed, so a tab miss is null (a rerun repairs it)
        try:
            bundle[tab] = fetch_fn(f"contests/{contest_id}/{tab}")
        except Exception:  # noqa: BLE001
            bundle[tab] = None
        if tab == _UMPIRES_TAB and not _is_whole(bundle[tab]):
            bundle[tab] = None
    if saved and all(bundle[tab] is None for tab in todo):
        return "failed"  # an outage must trip the breaker, not rewrite every saved game
    bundle["captured_at"] = datetime.now(timezone.utc).isoformat()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")  # atomic: a kill never leaves a half-written bundle
    with gzip.open(tmp, "wt", encoding="utf-8") as fh:
        json.dump(bundle, fh)
    tmp.replace(path)
    return "captured"


def capture_season(
    contest_ids: Iterable["str | int"],
    fetch_fn: FetchFn,
    out_dir: "str | Path",
    *,
    max_contests: "Optional[int]" = None,
    max_consecutive_failures: int = 25,
    pbp_settled: bool = False,
    umpires: bool = False,
) -> "dict[str, int]":
    """Capture every not-yet-captured contest. Idempotent; hard-stops on a storm.

    Args:
        contest_ids: from the schedule master (stage 02) or ``discover.discover_season``.
        fetch_fn: ``(path) -> html`` (hold one browser session -- no per-call relaunch).
        out_dir: directory the ``{contest_id}.json.gz`` bundles land in.
        max_contests: stop after this many NEW captures (chunking; None = all).
        max_consecutive_failures: trip the breaker after this many failures in a row.
        pbp_settled: keep games with no pbp on the site (past seasons; see capture_contest).
        umpires: also store the umpires tab (see capture_contest).

    Returns:
        ``{"captured": n, "skipped": n, "failed": n}``.

    Raises:
        RuntimeError: the failure breaker tripped (likely a ban / unsolved
            challenge storm) -- raised loudly so a launcher exits non-zero.
    """
    stats = {"captured": 0, "skipped": 0, "failed": 0}
    consecutive = 0
    for contest_id in contest_ids:
        if max_contests is not None and stats["captured"] >= max_contests:
            break
        result = capture_contest(
            fetch_fn, contest_id, out_dir, pbp_settled=pbp_settled, umpires=umpires
        )
        stats[result] += 1
        consecutive = consecutive + 1 if result == "failed" else 0
        if consecutive >= max_consecutive_failures:
            raise RuntimeError(
                f"{consecutive} consecutive failures -- breaker tripped "
                f"(likely a ban / unsolved-challenge storm); captured "
                f"{stats['captured']} before stopping"
            )
    return stats
