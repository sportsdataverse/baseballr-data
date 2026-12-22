# mlb_officials fixtures

Two real `feed/live` bundles from `baseballr-mlb-raw` (`mlb/raw/statsapi/{season}/{gamePk}.json.gz`,
read 2026-12-22), trimmed to `gamePk`, `link`, `gameData.game`, `gameData.datetime`, the first two
plays and `boxscore.officials`. Nothing in the parts kept was changed.

| File | Game | Crew |
|---|---|---|
| `446251.json` | 2015-10-12, NLDS game 3, Cardinals at Cubs | all six; the feed's own `Umpires` note reads "HP: Mike Winters. 1B: Mark Carlson. 2B: Dana DeMuth. 3B: Brian Knight. LF: Phil Cuzzi. RF: Bill Welke." |
| `194639.json` | 1988-04-15, Yankees at Brewers, regular season | one of four listed; the note reads "3B: Tim McClelland." |
