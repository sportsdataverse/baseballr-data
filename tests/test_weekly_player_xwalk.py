"""scripts/weekly_ncaa_baseball_player_xwalk.sh -- what it pushes, what it puts back, and its exit code."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
FILE = "ncaa/xwalk/espn_athlete_id/2026.json"


def _git(cwd: Path, *args: str, env: dict) -> str:
    return subprocess.run(
        ["git", *args], cwd=cwd, env=env, check=True, capture_output=True, text=True
    ).stdout


def _rows(linked: int, total: int = 100) -> str:
    return json.dumps([{"espn_athlete_id": str(i) if i < linked else None} for i in range(total)])


@pytest.fixture
def box(tmp_path: Path):
    env = {
        **os.environ,
        "HOME": str(tmp_path),
        "LOCK": str(tmp_path / "lock"),
        "NCAAB_SEASON": "2026",
        **{
            f"GIT_{who}_{what}": "t@t"
            for who in ("AUTHOR", "COMMITTER")
            for what in ("NAME", "EMAIL")
        },
    }
    origin, repo = tmp_path / "origin.git", tmp_path / "box"
    _git(tmp_path, "init", "-q", "--bare", str(origin), env=env)
    _git(tmp_path, "clone", "-q", str(origin), str(repo), env=env)
    _git(repo, "checkout", "-qb", "main", env=env)
    (repo / "scripts").mkdir()
    for name in ("weekly_ncaa_baseball_player_xwalk.sh", "_git_commit.sh"):
        (repo / "scripts" / name).write_text((SCRIPTS / name).read_text())
    (repo / "scripts" / "_venv.sh").write_text(f'PY="{sys.executable}"\n')
    (repo / FILE).parent.mkdir(parents=True)
    (repo / FILE).write_text(_rows(80))
    _git(repo, "add", ".", env=env)
    _git(repo, "commit", "-qm", "chore: init", env=env)
    _git(repo, "push", "-q", "origin", "HEAD:main", env=env)

    def run(linked: "int | None", rc: int = 0, committed: bool = True, **settings: str):
        """One run with a stand-in stage 08 that reads one game and writes ``linked`` links."""
        if not committed:
            _git(repo, "rm", "-q", FILE, env=env)
            _git(repo, "commit", "-qm", "chore: no file yet", env=env)
        stage = f"mkdir -p {Path(FILE).parent} ncaa/xwalk/espn_game_athletes/2026\n"
        stage += "echo [] > ncaa/xwalk/espn_game_athletes/2026/1.json\n"
        if linked is not None:
            stage += f"cat > {FILE} <<'X'\n{_rows(linked)}\nX\n"
        (repo / "scripts" / "run_08_player_xwalk_build.sh").write_text(f"{stage}exit {rc}\n")
        done = subprocess.run(
            ["bash", "scripts/weekly_ncaa_baseball_player_xwalk.sh"],
            cwd=repo,
            env={**env, **settings},
            capture_output=True,
            text=True,
        )
        pushed = _git(origin, "ls-tree", "-r", "--name-only", "main", env=env).split()
        file = json.loads(_git(origin, "show", f"main:{FILE}", env=env)) if FILE in pushed else []
        links = sum(r["espn_athlete_id"] is not None for r in file)
        return (
            done.returncode,
            links,
            "ncaa/xwalk/espn_game_athletes/2026/1.json" in pushed,
            done.stdout,
        )

    return run


def test_more_links_are_pushed(box):
    assert box(85)[:3] == (0, 85, True)


def test_a_drop_in_links_is_put_back_and_the_games_are_kept(box):
    code, links, games, out = box(70)
    assert (code, links, games) == (1, 80, True)
    assert "80 -> 70" in out


def test_a_run_espn_cut_short_pushes_what_it_read_and_fails(box):
    assert box(None, rc=1)[:3] == (1, 80, True)


def test_the_first_run_of_a_season(box):
    assert box(5, committed=False)[:3] == (0, 5, True)


def test_a_season_without_players_yet(box):  # the stage writes no season file until ESPN names one
    assert box(None, committed=False)[:3] == (0, 0, True)


def test_nothing_starts_while_a_daily_capture_runs(box):
    capture = subprocess.Popen(["bash", "-c", "exec -a scripts/daily_mlb_capture.sh sleep 60"])
    try:
        code, links, games, out = box(85, PAUSE="0")
    finally:
        capture.kill()
        capture.wait()
    assert (code, links, games) == (1, 80, False)
    assert "still running" in out
