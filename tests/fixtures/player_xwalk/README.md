Real captures for `tests/test_player_xwalk.py`, cut to the fields the stage reads.

| file | source |
|---|---|
| `summary_401874444.json` | ESPN college-baseball game summary, event 401874444 (Georgia at Oklahoma, 2026-06-15): team and athlete ids, names and jerseys of `rosters` and `boxscore.players`. The full payload is sportsdataverse-py's `tests/fixtures/league_ports/college_baseball_summary.json`. 26 athletes: 23 in `rosters`, 3 relievers or substitutes only in `boxscore`; every jersey is "0". |
| `scoreboard_2026.json` | Three events of this repo's `ncaa/xwalk/espn_scoreboard/2026/`: two with play-by-play (2026-06-15), one without |
| `rosters_2026.parquet` | `ncaa/rosters/parquet/2026.parquet`: Georgia, Oklahoma and one team with no ESPN id |
| `team_xwalk_2026.parquet` | The two teams' rows of the published `ncaa_baseball_espn_team_crosswalk.parquet` |
| `summary_391661058.json` | The same cut of event 391661058, Florida State only (2019-06-15): 13 athletes, with J.C. Flowers under two ESPN ids, `J.C. (H) Flowers` and `J.C. (P) Flowers` |
| `rosters_2019.parquet` | `ncaa/rosters/parquet/2019.parquet`: Florida State |

Cut 2026-12-22.
