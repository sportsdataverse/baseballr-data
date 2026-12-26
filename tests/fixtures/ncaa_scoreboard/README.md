# stats.ncaa.org scoreboards

Real pages, saved through the residential transport, never fetched by a test.

| File | What it is |
|---|---|
| `mba_d1_2026-05-16.html` | Division I baseball, May 16, 2026: the date line and the 138 box-score links. Copied from sportsdataverse-py `tests/fixtures/ncaa_scoreboard/`, where it was cut to those lines on 2026-11-03 |
| `mba_d1_2026-05-16_teams.csv` | The 276 team-games of the same day in `ncaa/schedule_master/parquet/2026.parquet`, which is built from the saved team pages. It is the independent check on the page above |
| `mbb_d1_2025-11-11.html` | Division I men's basketball, November 11, 2025: the date line, team links and box-score links, in page order. Cut from sportsdataverse-py `tests/fixtures/ncaa/bigballr/html/scoreboard_18703_11-11-2025.html` |

No baseball page with its team links is saved yet, so how a page lists teams is tested on basketball, whose scoreboard
is the same page of the site. To replace that, save this page whole from a machine the site accepts:

`https://stats.ncaa.org/season_divisions/18783/scoreboards?utf8=%E2%9C%93&season_division_id=&game_date=05%2F16%2F2026&conference_id=0&tournament_id=&commit=Submit`

`../mba_team_page_614564.html` is Butler's page from `ncaa/schedules_html/2026/`, whole.
