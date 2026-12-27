# MLB game state — RE24, Win Expectancy, WPA


The game-state family publishes the three classical baseball state-value
surfaces on the `mlb_game_state` release tag: the **RE24 matrix**
(expected runs to the end of the inning for each of the 24 base-out
states), a **win expectancy table** over inning / score-differential /
base-out buckets, and per-plate-appearance **WPA** (the change in win
expectancy each plate appearance made, one row per plate appearance).
They are computed by sdv-py’s `mlb_run_expectancy` /
`mlb_win_expectancy` over statsapi.mlb.com play-by-play and committed
per season under `mlb/game_state/`. The WPA file holds the regular
season and the postseason; the other tables are regular season only.

The RE24 matrix and the win expectancy table are **empirical conditional
means over observed states** — the “model” is the state definition and
the estimator. That design choice buys two things: the surfaces are
assumption-free (no parametric form to misfit), and their internal
accounting is *exactly* checkable. This document runs those checks at
render time from the committed parquet — the WPA zero-sum identity, the
RE24 monotonicity structure, and the stability of the run environment
across seasons.

There is deliberately no feature-importance or SHAP section here: with
no fitted coefficients or trees, attribution reduces to the state
definition itself. The nearest analogue — how much each dimension of the
state moves the estimate — is exactly what the heatmaps below show.

## Training data

<div id="ydazulbtax" style="padding-left:0px;padding-right:0px;padding-top:10px;padding-bottom:10px;overflow-x:auto;overflow-y:auto;width:auto;height:auto;">
<style>
#ydazulbtax table {
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, 'Helvetica Neue', 'Fira Sans', 'Droid Sans', Arial, sans-serif;
          -webkit-font-smoothing: antialiased;
          -moz-osx-font-smoothing: grayscale;
        }
&#10;#ydazulbtax thead, tbody, tfoot, tr, td, th { border-style: none; }
 tr { background-color: transparent; }
#ydazulbtax p { margin: 0; padding: 0; }
 #ydazulbtax .gt_table { display: table; border-collapse: collapse; line-height: normal; margin-left: auto; margin-right: auto; color: #333333; font-size: 16px; font-weight: normal; font-style: normal; background-color: #FFFFFF; width: auto; border-top-style: solid; border-top-width: 2px; border-top-color: #A8A8A8; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #A8A8A8; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; }
 #ydazulbtax .gt_caption { padding-top: 4px; padding-bottom: 4px; }
 #ydazulbtax .gt_title { color: #333333; font-size: 125%; font-weight: initial; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; border-bottom-color: #FFFFFF; border-bottom-width: 0; }
 #ydazulbtax .gt_subtitle { color: #333333; font-size: 85%; font-weight: initial; padding-top: 3px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; border-top-color: #FFFFFF; border-top-width: 0; }
 #ydazulbtax .gt_heading { background-color: #FFFFFF; text-align: center; border-bottom-color: #FFFFFF; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #ydazulbtax .gt_bottom_border { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #ydazulbtax .gt_col_headings { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #ydazulbtax .gt_col_heading { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; overflow-x: hidden; }
 #ydazulbtax .gt_column_spanner_outer { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; padding-top: 0; padding-bottom: 0; padding-left: 4px; padding-right: 4px; }
 #ydazulbtax .gt_column_spanner_outer:first-child { padding-left: 0; }
 #ydazulbtax .gt_column_spanner_outer:last-child { padding-right: 0; }
 #ydazulbtax .gt_column_spanner { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; overflow-x: hidden; display: inline-block; width: 100%; }
 #ydazulbtax .gt_spanner_row { border-bottom-style: hidden; }
 #ydazulbtax .gt_group_heading { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; text-align: left; }
 #ydazulbtax .gt_empty_group_heading { padding: 0.5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: middle; }
 #ydazulbtax .gt_from_md> :first-child { margin-top: 0; }
 #ydazulbtax .gt_from_md> :last-child { margin-bottom: 0; }
 #ydazulbtax .gt_row { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; margin: 10px; border-top-style: solid; border-top-width: 1px; border-top-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; overflow-x: hidden; }
 #ydazulbtax .gt_stub { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; }
 #ydazulbtax .gt_indent_1 { text-indent: 5px; }
 #ydazulbtax .gt_indent_2 { text-indent: calc(5px * 2); }
 #ydazulbtax .gt_indent_3 { text-indent: calc(5px * 3); }
 #ydazulbtax .gt_indent_4 { text-indent: calc(5px * 4); }
 #ydazulbtax .gt_indent_5 { text-indent: calc(5px * 5); }
 #ydazulbtax .gt_stub_row_group { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; vertical-align: top; }
 #ydazulbtax .gt_row_group_first td { border-top-width: 2px; }
 #ydazulbtax .gt_row_group_first th { border-top-width: 2px; }
 #ydazulbtax .gt_striped { color: #333333; background-color: #F4F4F4; }
 #ydazulbtax .gt_table_body { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #ydazulbtax .gt_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #ydazulbtax .gt_first_summary_row { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; }
 #ydazulbtax .gt_last_summary_row_top { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #ydazulbtax .gt_grand_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #ydazulbtax .gt_first_grand_summary_row_bottom { border-top-style: double; border-top-width: 6px; border-top-color: #D3D3D3; }
 #ydazulbtax .gt_last_grand_summary_row_top { border-bottom-style: double; border-bottom-width: 6px; border-bottom-color: #D3D3D3; }
 #ydazulbtax .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #ydazulbtax .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #ydazulbtax .gt_left { text-align: left; }
 #ydazulbtax .gt_center { text-align: center; }
 #ydazulbtax .gt_right { text-align: right; font-variant-numeric: tabular-nums; }
 #ydazulbtax .gt_font_normal { font-weight: normal; }
 #ydazulbtax .gt_font_bold { font-weight: bold; }
 #ydazulbtax .gt_font_italic { font-style: italic; }
 #ydazulbtax .gt_super { font-size: 65%; }
 #ydazulbtax .gt_footnotes { color: font-color(#FFFFFF); background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #ydazulbtax .gt_footnote { margin: 0px; font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; }
 #ydazulbtax .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #ydazulbtax .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #ydazulbtax .gt_footnote_marks { font-size: 75%; vertical-align: 0.4em; position: initial; }
 #ydazulbtax .gt_asterisk { font-size: 100%; vertical-align: 0; }
 &#10;</style>

| Committed game-state assets, by season |  |  |  |  |
|----|----|----|----|----|
| Games and plate appearances: regular season and postseason. States and buckets: regular season |  |  |  |  |
| season | games | plate_appearances | re24_states | we_buckets |
| 2015 | 2465 | 186,824 | 24 | 4986 |
| 2016 | 2463 | 187,607 | 24 | 4979 |
| 2017 | 2468 | 188,528 | 24 | 4974 |
| 2018 | 2464 | 188,155 | 24 | 4945 |
| 2019 | 2466 | 189,672 | 24 | 5004 |
| 2020 | 951 | 70,667 | 24 | 4403 |
| 2021 | 2466 | 184,939 | 24 | 4981 |
| 2022 | 2470 | 185,470 | 24 | 4925 |
| 2023 | 2471 | 187,599 | 24 | 4983 |
| 2024 | 2472 | 186,175 | 24 | 4945 |
| 2025 | 2477 | 187,029 | 24 | 4953 |
| 2026 | 2469 | 187,264 | 24 | 4970 |

&#10;</div>

Every season from the first committed year to the present is rebuilt by
the daily in-season cron. 2020’s short season is visibly thinner and its
WE buckets are correspondingly noisier — and as of 2026-09-02 that is
**carried in the data** rather than left for the reader to infer: both
state-bucket tables ship the bucket count `n` and a `thin` flag.

## How thin is thin? (the threshold is measured, not chosen)

A bucket flagged `thin` is one whose win-expectancy estimate does not
reproduce across seasons. The cut is derived by asking exactly that: for
every state bucket, how far apart are the same bucket’s WE estimates in
adjacent full seasons?

<div id="lbqxcqgjgk" style="padding-left:0px;padding-right:0px;padding-top:10px;padding-bottom:10px;overflow-x:auto;overflow-y:auto;width:auto;height:auto;">
<style>
#lbqxcqgjgk table {
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, 'Helvetica Neue', 'Fira Sans', 'Droid Sans', Arial, sans-serif;
          -webkit-font-smoothing: antialiased;
          -moz-osx-font-smoothing: grayscale;
        }
&#10;#lbqxcqgjgk thead, tbody, tfoot, tr, td, th { border-style: none; }
 tr { background-color: transparent; }
#lbqxcqgjgk p { margin: 0; padding: 0; }
 #lbqxcqgjgk .gt_table { display: table; border-collapse: collapse; line-height: normal; margin-left: auto; margin-right: auto; color: #333333; font-size: 16px; font-weight: normal; font-style: normal; background-color: #FFFFFF; width: auto; border-top-style: solid; border-top-width: 2px; border-top-color: #A8A8A8; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #A8A8A8; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; }
 #lbqxcqgjgk .gt_caption { padding-top: 4px; padding-bottom: 4px; }
 #lbqxcqgjgk .gt_title { color: #333333; font-size: 125%; font-weight: initial; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; border-bottom-color: #FFFFFF; border-bottom-width: 0; }
 #lbqxcqgjgk .gt_subtitle { color: #333333; font-size: 85%; font-weight: initial; padding-top: 3px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; border-top-color: #FFFFFF; border-top-width: 0; }
 #lbqxcqgjgk .gt_heading { background-color: #FFFFFF; text-align: center; border-bottom-color: #FFFFFF; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #lbqxcqgjgk .gt_bottom_border { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #lbqxcqgjgk .gt_col_headings { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #lbqxcqgjgk .gt_col_heading { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; overflow-x: hidden; }
 #lbqxcqgjgk .gt_column_spanner_outer { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; padding-top: 0; padding-bottom: 0; padding-left: 4px; padding-right: 4px; }
 #lbqxcqgjgk .gt_column_spanner_outer:first-child { padding-left: 0; }
 #lbqxcqgjgk .gt_column_spanner_outer:last-child { padding-right: 0; }
 #lbqxcqgjgk .gt_column_spanner { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; overflow-x: hidden; display: inline-block; width: 100%; }
 #lbqxcqgjgk .gt_spanner_row { border-bottom-style: hidden; }
 #lbqxcqgjgk .gt_group_heading { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; text-align: left; }
 #lbqxcqgjgk .gt_empty_group_heading { padding: 0.5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: middle; }
 #lbqxcqgjgk .gt_from_md> :first-child { margin-top: 0; }
 #lbqxcqgjgk .gt_from_md> :last-child { margin-bottom: 0; }
 #lbqxcqgjgk .gt_row { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; margin: 10px; border-top-style: solid; border-top-width: 1px; border-top-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; overflow-x: hidden; }
 #lbqxcqgjgk .gt_stub { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; }
 #lbqxcqgjgk .gt_indent_1 { text-indent: 5px; }
 #lbqxcqgjgk .gt_indent_2 { text-indent: calc(5px * 2); }
 #lbqxcqgjgk .gt_indent_3 { text-indent: calc(5px * 3); }
 #lbqxcqgjgk .gt_indent_4 { text-indent: calc(5px * 4); }
 #lbqxcqgjgk .gt_indent_5 { text-indent: calc(5px * 5); }
 #lbqxcqgjgk .gt_stub_row_group { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; vertical-align: top; }
 #lbqxcqgjgk .gt_row_group_first td { border-top-width: 2px; }
 #lbqxcqgjgk .gt_row_group_first th { border-top-width: 2px; }
 #lbqxcqgjgk .gt_striped { color: #333333; background-color: #F4F4F4; }
 #lbqxcqgjgk .gt_table_body { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #lbqxcqgjgk .gt_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #lbqxcqgjgk .gt_first_summary_row { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; }
 #lbqxcqgjgk .gt_last_summary_row_top { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #lbqxcqgjgk .gt_grand_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #lbqxcqgjgk .gt_first_grand_summary_row_bottom { border-top-style: double; border-top-width: 6px; border-top-color: #D3D3D3; }
 #lbqxcqgjgk .gt_last_grand_summary_row_top { border-bottom-style: double; border-bottom-width: 6px; border-bottom-color: #D3D3D3; }
 #lbqxcqgjgk .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #lbqxcqgjgk .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #lbqxcqgjgk .gt_left { text-align: left; }
 #lbqxcqgjgk .gt_center { text-align: center; }
 #lbqxcqgjgk .gt_right { text-align: right; font-variant-numeric: tabular-nums; }
 #lbqxcqgjgk .gt_font_normal { font-weight: normal; }
 #lbqxcqgjgk .gt_font_bold { font-weight: bold; }
 #lbqxcqgjgk .gt_font_italic { font-style: italic; }
 #lbqxcqgjgk .gt_super { font-size: 65%; }
 #lbqxcqgjgk .gt_footnotes { color: font-color(#FFFFFF); background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #lbqxcqgjgk .gt_footnote { margin: 0px; font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; }
 #lbqxcqgjgk .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #lbqxcqgjgk .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #lbqxcqgjgk .gt_footnote_marks { font-size: 75%; vertical-align: 0.4em; position: initial; }
 #lbqxcqgjgk .gt_asterisk { font-size: 100%; vertical-align: 0; }
 &#10;</style>

| Why the thin cut sits at n = 50 |  |  |
|----|----|----|
| same bucket, adjacent full seasons — disagreement more than doubles below n=50 |  |  |
| bucket size | buckets | mean \|dWE\| vs next season |
| \<10 | 21893 | 0.1258 |
| 10-25 | 8740 | 0.0820 |
| 25-50 | 4708 | 0.0588 |
| 50-100 | 3802 | 0.0426 |
| 100-200 | 2495 | 0.0313 |
| 200+ | 1372 | 0.0292 |

&#10;</div>

As bucket size falls through 50, a bucket’s disagreement with its own
next-season value roughly doubles off the large-bucket floor (~.03), so
50 is where the estimate stops being reusable. Applying it per season
shows how far outside the norm 2020 sits:

<div id="tazrhczjmr" style="padding-left:0px;padding-right:0px;padding-top:10px;padding-bottom:10px;overflow-x:auto;overflow-y:auto;width:auto;height:auto;">
<style>
#tazrhczjmr table {
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, 'Helvetica Neue', 'Fira Sans', 'Droid Sans', Arial, sans-serif;
          -webkit-font-smoothing: antialiased;
          -moz-osx-font-smoothing: grayscale;
        }
&#10;#tazrhczjmr thead, tbody, tfoot, tr, td, th { border-style: none; }
 tr { background-color: transparent; }
#tazrhczjmr p { margin: 0; padding: 0; }
 #tazrhczjmr .gt_table { display: table; border-collapse: collapse; line-height: normal; margin-left: auto; margin-right: auto; color: #333333; font-size: 16px; font-weight: normal; font-style: normal; background-color: #FFFFFF; width: auto; border-top-style: solid; border-top-width: 2px; border-top-color: #A8A8A8; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #A8A8A8; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; }
 #tazrhczjmr .gt_caption { padding-top: 4px; padding-bottom: 4px; }
 #tazrhczjmr .gt_title { color: #333333; font-size: 125%; font-weight: initial; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; border-bottom-color: #FFFFFF; border-bottom-width: 0; }
 #tazrhczjmr .gt_subtitle { color: #333333; font-size: 85%; font-weight: initial; padding-top: 3px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; border-top-color: #FFFFFF; border-top-width: 0; }
 #tazrhczjmr .gt_heading { background-color: #FFFFFF; text-align: center; border-bottom-color: #FFFFFF; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #tazrhczjmr .gt_bottom_border { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #tazrhczjmr .gt_col_headings { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #tazrhczjmr .gt_col_heading { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; overflow-x: hidden; }
 #tazrhczjmr .gt_column_spanner_outer { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; padding-top: 0; padding-bottom: 0; padding-left: 4px; padding-right: 4px; }
 #tazrhczjmr .gt_column_spanner_outer:first-child { padding-left: 0; }
 #tazrhczjmr .gt_column_spanner_outer:last-child { padding-right: 0; }
 #tazrhczjmr .gt_column_spanner { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; overflow-x: hidden; display: inline-block; width: 100%; }
 #tazrhczjmr .gt_spanner_row { border-bottom-style: hidden; }
 #tazrhczjmr .gt_group_heading { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; text-align: left; }
 #tazrhczjmr .gt_empty_group_heading { padding: 0.5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: middle; }
 #tazrhczjmr .gt_from_md> :first-child { margin-top: 0; }
 #tazrhczjmr .gt_from_md> :last-child { margin-bottom: 0; }
 #tazrhczjmr .gt_row { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; margin: 10px; border-top-style: solid; border-top-width: 1px; border-top-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; overflow-x: hidden; }
 #tazrhczjmr .gt_stub { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; }
 #tazrhczjmr .gt_indent_1 { text-indent: 5px; }
 #tazrhczjmr .gt_indent_2 { text-indent: calc(5px * 2); }
 #tazrhczjmr .gt_indent_3 { text-indent: calc(5px * 3); }
 #tazrhczjmr .gt_indent_4 { text-indent: calc(5px * 4); }
 #tazrhczjmr .gt_indent_5 { text-indent: calc(5px * 5); }
 #tazrhczjmr .gt_stub_row_group { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; vertical-align: top; }
 #tazrhczjmr .gt_row_group_first td { border-top-width: 2px; }
 #tazrhczjmr .gt_row_group_first th { border-top-width: 2px; }
 #tazrhczjmr .gt_striped { color: #333333; background-color: #F4F4F4; }
 #tazrhczjmr .gt_table_body { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #tazrhczjmr .gt_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #tazrhczjmr .gt_first_summary_row { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; }
 #tazrhczjmr .gt_last_summary_row_top { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #tazrhczjmr .gt_grand_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #tazrhczjmr .gt_first_grand_summary_row_bottom { border-top-style: double; border-top-width: 6px; border-top-color: #D3D3D3; }
 #tazrhczjmr .gt_last_grand_summary_row_top { border-bottom-style: double; border-bottom-width: 6px; border-bottom-color: #D3D3D3; }
 #tazrhczjmr .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #tazrhczjmr .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #tazrhczjmr .gt_left { text-align: left; }
 #tazrhczjmr .gt_center { text-align: center; }
 #tazrhczjmr .gt_right { text-align: right; font-variant-numeric: tabular-nums; }
 #tazrhczjmr .gt_font_normal { font-weight: normal; }
 #tazrhczjmr .gt_font_bold { font-weight: bold; }
 #tazrhczjmr .gt_font_italic { font-style: italic; }
 #tazrhczjmr .gt_super { font-size: 65%; }
 #tazrhczjmr .gt_footnotes { color: font-color(#FFFFFF); background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #tazrhczjmr .gt_footnote { margin: 0px; font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; }
 #tazrhczjmr .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #tazrhczjmr .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #tazrhczjmr .gt_footnote_marks { font-size: 75%; vertical-align: 0.4em; position: initial; }
 #tazrhczjmr .gt_asterisk { font-size: 100%; vertical-align: 0; }
 &#10;</style>

| Thin state buckets by season (n \< 50) |  |  |  |
|----|----|----|----|
| 2020's 60-game season is the outlier the flag exists to mark |  |  |  |
| season | buckets | median n | share thin |
| 2015 | 4986 | 11 | 82.1% |
| 2016 | 4979 | 11 | 81.7% |
| 2017 | 4974 | 12 | 81.2% |
| 2018 | 4945 | 12 | 81.3% |
| 2019 | 5004 | 12 | 81.1% |
| 2020 | 4403 | 5 | 93.1% |
| 2021 | 4981 | 11 | 81.7% |
| 2022 | 4925 | 11 | 81.6% |
| 2023 | 4983 | 12 | 81.3% |
| 2024 | 4945 | 11 | 81.6% |
| 2025 | 4953 | 11 | 81.3% |
| 2026 | 4970 | 11 | 81.1% |

&#10;</div>

2020 carries a median bucket of 5 plate appearances against 11 in a full
season, and ~93% of its buckets thin against ~82%. The flag does not
repair 2020 — nothing can, the games were not played — it makes the
difference visible to a consumer who would otherwise average the two
together.

## The RE24 surface

<img src="game_state_files/figure-commonmark/cell-6-output-1.png"
width="420" height="300"
alt="RE24 matrix, latest season — expected runs to end of inning by base-out state." />

<img src="game_state_files/figure-commonmark/cell-7-output-1.png"
width="420" height="300"
alt="Run environment over time: RE24 for three anchor states, by season." />

The matrix reproduces the canonical structure — monotone in baserunners,
decreasing in outs — and the anchor-state series tracks the league run
environment (the publish gate anchors the matrix against the Tango
run-expectancy tables at max abs diff ≤ 0.05).

<div id="mzbaundloa" style="padding-left:0px;padding-right:0px;padding-top:10px;padding-bottom:10px;overflow-x:auto;overflow-y:auto;width:auto;height:auto;">
<style>
#mzbaundloa table {
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, 'Helvetica Neue', 'Fira Sans', 'Droid Sans', Arial, sans-serif;
          -webkit-font-smoothing: antialiased;
          -moz-osx-font-smoothing: grayscale;
        }
&#10;#mzbaundloa thead, tbody, tfoot, tr, td, th { border-style: none; }
 tr { background-color: transparent; }
#mzbaundloa p { margin: 0; padding: 0; }
 #mzbaundloa .gt_table { display: table; border-collapse: collapse; line-height: normal; margin-left: auto; margin-right: auto; color: #333333; font-size: 16px; font-weight: normal; font-style: normal; background-color: #FFFFFF; width: auto; border-top-style: solid; border-top-width: 2px; border-top-color: #A8A8A8; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #A8A8A8; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; }
 #mzbaundloa .gt_caption { padding-top: 4px; padding-bottom: 4px; }
 #mzbaundloa .gt_title { color: #333333; font-size: 125%; font-weight: initial; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; border-bottom-color: #FFFFFF; border-bottom-width: 0; }
 #mzbaundloa .gt_subtitle { color: #333333; font-size: 85%; font-weight: initial; padding-top: 3px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; border-top-color: #FFFFFF; border-top-width: 0; }
 #mzbaundloa .gt_heading { background-color: #FFFFFF; text-align: center; border-bottom-color: #FFFFFF; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #mzbaundloa .gt_bottom_border { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #mzbaundloa .gt_col_headings { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #mzbaundloa .gt_col_heading { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; overflow-x: hidden; }
 #mzbaundloa .gt_column_spanner_outer { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; padding-top: 0; padding-bottom: 0; padding-left: 4px; padding-right: 4px; }
 #mzbaundloa .gt_column_spanner_outer:first-child { padding-left: 0; }
 #mzbaundloa .gt_column_spanner_outer:last-child { padding-right: 0; }
 #mzbaundloa .gt_column_spanner { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; overflow-x: hidden; display: inline-block; width: 100%; }
 #mzbaundloa .gt_spanner_row { border-bottom-style: hidden; }
 #mzbaundloa .gt_group_heading { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; text-align: left; }
 #mzbaundloa .gt_empty_group_heading { padding: 0.5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: middle; }
 #mzbaundloa .gt_from_md> :first-child { margin-top: 0; }
 #mzbaundloa .gt_from_md> :last-child { margin-bottom: 0; }
 #mzbaundloa .gt_row { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; margin: 10px; border-top-style: solid; border-top-width: 1px; border-top-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; overflow-x: hidden; }
 #mzbaundloa .gt_stub { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; }
 #mzbaundloa .gt_indent_1 { text-indent: 5px; }
 #mzbaundloa .gt_indent_2 { text-indent: calc(5px * 2); }
 #mzbaundloa .gt_indent_3 { text-indent: calc(5px * 3); }
 #mzbaundloa .gt_indent_4 { text-indent: calc(5px * 4); }
 #mzbaundloa .gt_indent_5 { text-indent: calc(5px * 5); }
 #mzbaundloa .gt_stub_row_group { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; vertical-align: top; }
 #mzbaundloa .gt_row_group_first td { border-top-width: 2px; }
 #mzbaundloa .gt_row_group_first th { border-top-width: 2px; }
 #mzbaundloa .gt_striped { color: #333333; background-color: #F4F4F4; }
 #mzbaundloa .gt_table_body { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #mzbaundloa .gt_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #mzbaundloa .gt_first_summary_row { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; }
 #mzbaundloa .gt_last_summary_row_top { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #mzbaundloa .gt_grand_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #mzbaundloa .gt_first_grand_summary_row_bottom { border-top-style: double; border-top-width: 6px; border-top-color: #D3D3D3; }
 #mzbaundloa .gt_last_grand_summary_row_top { border-bottom-style: double; border-bottom-width: 6px; border-bottom-color: #D3D3D3; }
 #mzbaundloa .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #mzbaundloa .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #mzbaundloa .gt_left { text-align: left; }
 #mzbaundloa .gt_center { text-align: center; }
 #mzbaundloa .gt_right { text-align: right; font-variant-numeric: tabular-nums; }
 #mzbaundloa .gt_font_normal { font-weight: normal; }
 #mzbaundloa .gt_font_bold { font-weight: bold; }
 #mzbaundloa .gt_font_italic { font-style: italic; }
 #mzbaundloa .gt_super { font-size: 65%; }
 #mzbaundloa .gt_footnotes { color: font-color(#FFFFFF); background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #mzbaundloa .gt_footnote { margin: 0px; font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; }
 #mzbaundloa .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #mzbaundloa .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #mzbaundloa .gt_footnote_marks { font-size: 75%; vertical-align: 0.4em; position: initial; }
 #mzbaundloa .gt_asterisk { font-size: 100%; vertical-align: 0; }
 &#10;</style>

| RE24 structural sanity, all committed seasons   |               |
|-------------------------------------------------|---------------|
| structural check                                | share passing |
| RE decreasing in outs (per base state × season) | 100.0%        |

&#10;</div>

## Win expectancy

<img src="game_state_files/figure-commonmark/cell-9-output-1.png"
width="420" height="300"
alt="Home win expectancy by inning and score differential (top of the inning, bases empty, 0 outs, latest season; thin buckets left out)." />

The surface fans out with innings exactly as it should: a one-run home
lead going into the second is worth ~60%, the same lead going into the
ninth ~87%. The publish gate validates the derived per-PA WPA against
statsapi’s own win probability at Spearman ≥ 0.95.

## Leverage index

Leverage index answers “how much is this state capable of swinging the
game?” — the expected absolute win-expectancy change over the outcomes
that actually follow this state, normalized so the league-average plate
appearance is 1.0. It ships as `mlb_leverage_index` on the WE table’s
own state-bucket key (and with the same `n` / `thin` columns), so WPA
and LI join without a second derivation.

<div id="obkbsqlfln" style="padding-left:0px;padding-right:0px;padding-top:10px;padding-bottom:10px;overflow-x:auto;overflow-y:auto;width:auto;height:auto;">
<style>
#obkbsqlfln table {
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, 'Helvetica Neue', 'Fira Sans', 'Droid Sans', Arial, sans-serif;
          -webkit-font-smoothing: antialiased;
          -moz-osx-font-smoothing: grayscale;
        }
&#10;#obkbsqlfln thead, tbody, tfoot, tr, td, th { border-style: none; }
 tr { background-color: transparent; }
#obkbsqlfln p { margin: 0; padding: 0; }
 #obkbsqlfln .gt_table { display: table; border-collapse: collapse; line-height: normal; margin-left: auto; margin-right: auto; color: #333333; font-size: 16px; font-weight: normal; font-style: normal; background-color: #FFFFFF; width: auto; border-top-style: solid; border-top-width: 2px; border-top-color: #A8A8A8; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #A8A8A8; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; }
 #obkbsqlfln .gt_caption { padding-top: 4px; padding-bottom: 4px; }
 #obkbsqlfln .gt_title { color: #333333; font-size: 125%; font-weight: initial; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; border-bottom-color: #FFFFFF; border-bottom-width: 0; }
 #obkbsqlfln .gt_subtitle { color: #333333; font-size: 85%; font-weight: initial; padding-top: 3px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; border-top-color: #FFFFFF; border-top-width: 0; }
 #obkbsqlfln .gt_heading { background-color: #FFFFFF; text-align: center; border-bottom-color: #FFFFFF; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #obkbsqlfln .gt_bottom_border { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #obkbsqlfln .gt_col_headings { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #obkbsqlfln .gt_col_heading { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; overflow-x: hidden; }
 #obkbsqlfln .gt_column_spanner_outer { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; padding-top: 0; padding-bottom: 0; padding-left: 4px; padding-right: 4px; }
 #obkbsqlfln .gt_column_spanner_outer:first-child { padding-left: 0; }
 #obkbsqlfln .gt_column_spanner_outer:last-child { padding-right: 0; }
 #obkbsqlfln .gt_column_spanner { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; overflow-x: hidden; display: inline-block; width: 100%; }
 #obkbsqlfln .gt_spanner_row { border-bottom-style: hidden; }
 #obkbsqlfln .gt_group_heading { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; text-align: left; }
 #obkbsqlfln .gt_empty_group_heading { padding: 0.5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: middle; }
 #obkbsqlfln .gt_from_md> :first-child { margin-top: 0; }
 #obkbsqlfln .gt_from_md> :last-child { margin-bottom: 0; }
 #obkbsqlfln .gt_row { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; margin: 10px; border-top-style: solid; border-top-width: 1px; border-top-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; overflow-x: hidden; }
 #obkbsqlfln .gt_stub { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; }
 #obkbsqlfln .gt_indent_1 { text-indent: 5px; }
 #obkbsqlfln .gt_indent_2 { text-indent: calc(5px * 2); }
 #obkbsqlfln .gt_indent_3 { text-indent: calc(5px * 3); }
 #obkbsqlfln .gt_indent_4 { text-indent: calc(5px * 4); }
 #obkbsqlfln .gt_indent_5 { text-indent: calc(5px * 5); }
 #obkbsqlfln .gt_stub_row_group { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; vertical-align: top; }
 #obkbsqlfln .gt_row_group_first td { border-top-width: 2px; }
 #obkbsqlfln .gt_row_group_first th { border-top-width: 2px; }
 #obkbsqlfln .gt_striped { color: #333333; background-color: #F4F4F4; }
 #obkbsqlfln .gt_table_body { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #obkbsqlfln .gt_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #obkbsqlfln .gt_first_summary_row { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; }
 #obkbsqlfln .gt_last_summary_row_top { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #obkbsqlfln .gt_grand_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #obkbsqlfln .gt_first_grand_summary_row_bottom { border-top-style: double; border-top-width: 6px; border-top-color: #D3D3D3; }
 #obkbsqlfln .gt_last_grand_summary_row_top { border-bottom-style: double; border-bottom-width: 6px; border-bottom-color: #D3D3D3; }
 #obkbsqlfln .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #obkbsqlfln .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #obkbsqlfln .gt_left { text-align: left; }
 #obkbsqlfln .gt_center { text-align: center; }
 #obkbsqlfln .gt_right { text-align: right; font-variant-numeric: tabular-nums; }
 #obkbsqlfln .gt_font_normal { font-weight: normal; }
 #obkbsqlfln .gt_font_bold { font-weight: bold; }
 #obkbsqlfln .gt_font_italic { font-style: italic; }
 #obkbsqlfln .gt_super { font-size: 65%; }
 #obkbsqlfln .gt_footnotes { color: font-color(#FFFFFF); background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #obkbsqlfln .gt_footnote { margin: 0px; font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; }
 #obkbsqlfln .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #obkbsqlfln .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #obkbsqlfln .gt_footnote_marks { font-size: 75%; vertical-align: 0.4em; position: initial; }
 #obkbsqlfln .gt_asterisk { font-size: 100%; vertical-align: 0; }
 &#10;</style>

| Leverage index sanity — 2026                                   |        |
|----------------------------------------------------------------|--------|
| non-thin buckets only (n \>= 50) for the two state comparisons |        |
| check                                                          | value  |
| PA-weighted mean LI (1.0 by construction)                      | 1.0000 |
| mean LI — late & close (inn\>=8, margin\<=1)                   | 2.1819 |
| mean LI — early & lopsided (inn\<=3, margin\>=5)               | 0.6141 |

&#10;</div>

The normalization is **PA-weighted**: the average *plate appearance* has
LI 1.0, not the average *bucket*. The unweighted mean across buckets is
far higher (~1.4 in 2024) because high-leverage states are numerous but
seldom occur — so a naive `mean(leverage_index) == 1` check looks like a
bug and is not one. Bucket-level LI is also noisier than the WE it
derives from (it is a second moment of the same counts), which is
exactly why the `thin` flag travels with it.

## Evaluation — the WPA accounting identity

WPA’s defining property is that it is a **zero-sum credit ledger**:
summed over a game, home-perspective WPA must equal ±0.5 (start at 50%,
end at 0 or 100%). A tied game ends at 50% and sums to 0: the 2016
maximum of 0.5 below is the one tie in these seasons (game 449244). This
is checked here over every committed season:

<div id="mygvudzndq" style="padding-left:0px;padding-right:0px;padding-top:10px;padding-bottom:10px;overflow-x:auto;overflow-y:auto;width:auto;height:auto;">
<style>
#mygvudzndq table {
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, 'Helvetica Neue', 'Fira Sans', 'Droid Sans', Arial, sans-serif;
          -webkit-font-smoothing: antialiased;
          -moz-osx-font-smoothing: grayscale;
        }
&#10;#mygvudzndq thead, tbody, tfoot, tr, td, th { border-style: none; }
 tr { background-color: transparent; }
#mygvudzndq p { margin: 0; padding: 0; }
 #mygvudzndq .gt_table { display: table; border-collapse: collapse; line-height: normal; margin-left: auto; margin-right: auto; color: #333333; font-size: 16px; font-weight: normal; font-style: normal; background-color: #FFFFFF; width: auto; border-top-style: solid; border-top-width: 2px; border-top-color: #A8A8A8; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #A8A8A8; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; }
 #mygvudzndq .gt_caption { padding-top: 4px; padding-bottom: 4px; }
 #mygvudzndq .gt_title { color: #333333; font-size: 125%; font-weight: initial; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; border-bottom-color: #FFFFFF; border-bottom-width: 0; }
 #mygvudzndq .gt_subtitle { color: #333333; font-size: 85%; font-weight: initial; padding-top: 3px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; border-top-color: #FFFFFF; border-top-width: 0; }
 #mygvudzndq .gt_heading { background-color: #FFFFFF; text-align: center; border-bottom-color: #FFFFFF; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #mygvudzndq .gt_bottom_border { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #mygvudzndq .gt_col_headings { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; }
 #mygvudzndq .gt_col_heading { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; padding-left: 5px; padding-right: 5px; overflow-x: hidden; }
 #mygvudzndq .gt_column_spanner_outer { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: normal; text-transform: inherit; padding-top: 0; padding-bottom: 0; padding-left: 4px; padding-right: 4px; }
 #mygvudzndq .gt_column_spanner_outer:first-child { padding-left: 0; }
 #mygvudzndq .gt_column_spanner_outer:last-child { padding-right: 0; }
 #mygvudzndq .gt_column_spanner { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: bottom; padding-top: 5px; padding-bottom: 5px; overflow-x: hidden; display: inline-block; width: 100%; }
 #mygvudzndq .gt_spanner_row { border-bottom-style: hidden; }
 #mygvudzndq .gt_group_heading { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; text-align: left; }
 #mygvudzndq .gt_empty_group_heading { padding: 0.5px; color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; vertical-align: middle; }
 #mygvudzndq .gt_from_md> :first-child { margin-top: 0; }
 #mygvudzndq .gt_from_md> :last-child { margin-bottom: 0; }
 #mygvudzndq .gt_row { padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; margin: 10px; border-top-style: solid; border-top-width: 1px; border-top-color: #D3D3D3; border-left-style: none; border-left-width: 1px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 1px; border-right-color: #D3D3D3; vertical-align: middle; overflow-x: hidden; }
 #mygvudzndq .gt_stub { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; }
 #mygvudzndq .gt_indent_1 { text-indent: 5px; }
 #mygvudzndq .gt_indent_2 { text-indent: calc(5px * 2); }
 #mygvudzndq .gt_indent_3 { text-indent: calc(5px * 3); }
 #mygvudzndq .gt_indent_4 { text-indent: calc(5px * 4); }
 #mygvudzndq .gt_indent_5 { text-indent: calc(5px * 5); }
 #mygvudzndq .gt_stub_row_group { color: #333333; background-color: #FFFFFF; font-size: 100%; font-weight: initial; text-transform: inherit; border-right-style: solid; border-right-width: 2px; border-right-color: #D3D3D3; padding-left: 5px; padding-right: 5px; vertical-align: top; }
 #mygvudzndq .gt_row_group_first td { border-top-width: 2px; }
 #mygvudzndq .gt_row_group_first th { border-top-width: 2px; }
 #mygvudzndq .gt_striped { color: #333333; background-color: #F4F4F4; }
 #mygvudzndq .gt_table_body { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #mygvudzndq .gt_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #mygvudzndq .gt_first_summary_row { border-top-style: solid; border-top-width: 2px; border-top-color: #D3D3D3; }
 #mygvudzndq .gt_last_summary_row_top { border-bottom-style: solid; border-bottom-width: 2px; border-bottom-color: #D3D3D3; }
 #mygvudzndq .gt_grand_summary_row { color: #333333; background-color: #FFFFFF; text-transform: inherit; padding-top: 8px; padding-bottom: 8px; padding-left: 5px; padding-right: 5px; }
 #mygvudzndq .gt_first_grand_summary_row_bottom { border-top-style: double; border-top-width: 6px; border-top-color: #D3D3D3; }
 #mygvudzndq .gt_last_grand_summary_row_top { border-bottom-style: double; border-bottom-width: 6px; border-bottom-color: #D3D3D3; }
 #mygvudzndq .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #mygvudzndq .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #mygvudzndq .gt_left { text-align: left; }
 #mygvudzndq .gt_center { text-align: center; }
 #mygvudzndq .gt_right { text-align: right; font-variant-numeric: tabular-nums; }
 #mygvudzndq .gt_font_normal { font-weight: normal; }
 #mygvudzndq .gt_font_bold { font-weight: bold; }
 #mygvudzndq .gt_font_italic { font-style: italic; }
 #mygvudzndq .gt_super { font-size: 65%; }
 #mygvudzndq .gt_footnotes { color: font-color(#FFFFFF); background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #mygvudzndq .gt_footnote { margin: 0px; font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; }
 #mygvudzndq .gt_sourcenotes { color: #333333; background-color: #FFFFFF; border-bottom-style: none; border-bottom-width: 2px; border-bottom-color: #D3D3D3; border-left-style: none; border-left-width: 2px; border-left-color: #D3D3D3; border-right-style: none; border-right-width: 2px; border-right-color: #D3D3D3; }
 #mygvudzndq .gt_sourcenote { font-size: 90%; padding-top: 4px; padding-bottom: 4px; padding-left: 5px; padding-right: 5px; text-align: left; }
 #mygvudzndq .gt_footnote_marks { font-size: 75%; vertical-align: 0.4em; position: initial; }
 #mygvudzndq .gt_asterisk { font-size: 100%; vertical-align: 0; }
 &#10;</style>

| Per-game WPA sum identity — \|Σ wpa\| vs 0.5 |  |  |  |
|----|----|----|----|
| exact accounting check over every committed season |  |  |  |
| season | games | identity_MAE | identity_max |
| 2015 | 2465 | 0.000000 | 0.000000 |
| 2016 | 2463 | 0.000203 | 0.500000 |
| 2017 | 2468 | 0.000000 | 0.000000 |
| 2018 | 2464 | 0.000000 | 0.000000 |
| 2019 | 2466 | 0.000000 | 0.000000 |
| 2020 | 951 | 0.000000 | 0.000000 |
| 2021 | 2466 | 0.000000 | 0.000000 |
| 2022 | 2470 | 0.000000 | 0.000000 |
| 2023 | 2471 | 0.000000 | 0.000000 |
| 2024 | 2472 | 0.000000 | 0.000000 |
| 2025 | 2477 | 0.000000 | 0.000000 |
| 2026 | 2469 | 0.000000 | 0.000000 |

&#10;</div>

<img src="game_state_files/figure-commonmark/cell-12-output-1.png"
width="420" height="300"
alt="Distribution of per-PA WPA, latest season — heavy mass near zero, long leverage tails." />

The identity shows that the ledger balances game by game, not just on
average. It does not show that each value sits on the right play: any
difference of successive win expectancies sums to the result. The files
built up to December 2026 passed it with every value one plate
appearance late. Two checks in the build (`check_wpa`) cover that: one
row per plate appearance, and no swing above half a win unless a run
scored or the play made two outs.

WPA does not read the win expectancy table above. A bucket of that table
can hold a handful of plate appearances, and the difference of two such
estimates is mostly noise. Since December 2026 the win expectancies
behind WPA come from the distribution of runs to the end of the
half-inning in each of the 24 base-out states, played out over the
innings left, for two equal teams: every game starts at 0.5. Against
Baseball Savant’s own per-play values that correlates at 0.998 (regular
seasons 2021, 2024 and 2026), and at 0.999 over the 480 postseason games
of 2015 to 2026. The long tails of the per-PA distribution are the
leverage plays — walk-offs and late-inning homers — exactly the events
WPA exists to weight.

## Provenance & reproducibility

- **Built from:** statsapi.mlb.com play-by-play (regular season, plus
  the postseason in WPA), seasons in the table above, by sdv-py’s
  `mlb_run_expectancy` / `mlb_win_expectancy`.
- **Committed at:** `mlb/game_state/parquet/` (this document reads only
  those files); published to the `mlb_game_state` release tag;
  per-publish metadata in
  [`../../mlb/game_state/mlb_game_state_card.json`](../../mlb/game_state/mlb_game_state_card.json).
- **Pipeline:** `scripts/mlb_models.sh 01` → stage
  `python/mlb_model_01_game_state.py` (`mlb_models_cron.yml`, daily
  in-season). Single home: `models/manifest.yaml`.
- **Rebuild this document:** `scripts/render_model_docs.sh` (Quarto →
  GFM; this repo’s `.venv` via `QUARTO_PYTHON`; `uv sync --group docs`).

## Avenues for improvement & open issues

- **Added (2026-12-27):** `mlb_wpa` holds the postseason games of 2015
  to 2026. They are scored apart from the regular season, whose values
  did not change. Their extra innings start with the bases empty, as
  postseason rules have it.

- **Resolved (2026-12-22):** the `mlb_wpa` files published before this
  date held each plate appearance’s value on the row after it, from win
  expectancies read in thin buckets. All 12 seasons were rebuilt and
  published that day, and the WPA figures above are drawn from the
  rebuilt files.

- **Era/park variants** — league-average tables hide park and era
  structure a consumer may want; a park-adjusted variant is cheap from
  the same substrate. Scoped but deliberately not built here: per-park
  state buckets are ~1/30th the count of these, so the `thin` discipline
  introduced below would dominate the result. It needs a park-factor
  input and a bucket-collapsing scheme (park x base-out, pooling
  inning/score) before it is publishable.

- **Resolved (2026-09-02, PR \#14):** leverage index is published as
  `mlb_leverage_index`, on the WE table’s own state-bucket key, carrying
  `n` and `thin`. On the rebuilt 2024 file the PA-weighted mean LI is
  1.0000 and the 77 late-and-close buckets average 2.13. An early
  lopsided bucket seldom reaches `n = 50` (none to four a season), so
  read that row of the table above as an example, not an estimate.

- **Resolved (2026-09-02, PR \#14):** the WE and leverage tables carry
  the bucket count `n` and a `thin` flag (`n < 50`), so 2020’s short
  season is marked in the data. The threshold is measured —
  adjacent-season WE disagreement is .0588 at n=25-50 against .0292 at
  n\>=200 — and 2020 shows 93.1% thin buckets (median n=5) against
  ~81.5% (median n=11) in a full season. Both are recomputed at render
  time above.
