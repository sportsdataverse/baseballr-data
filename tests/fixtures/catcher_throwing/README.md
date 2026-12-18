# Catcher throwing captures

Regular-season plays and matching pitch fields come from the five-game
`tests/fixtures/mlb_fielding/statsapi_steals_2019*` fixture in
sportsdataverse-py at 4beeb026424. Added 2019 postseason games 599337,
599338 and 599342 from baseballr-mlb-raw (`mlb/raw/statsapi/2019`)
and this repo's monthly `mlb/statcast_raw/2019` files. Only the steal
and caught-stealing events, their play context and matching plate
appearances are needed here. Pitch rows include the pitch number, game
type, game and plate appearance IDs, date, catcher, pitcher and occupant
of third. These cases distinguish the annual baseline from a playoff refit.

Game status is retained from the original feeds. The status-only test uses
both stored pregame and final StatsAPI captures of game 823543 from 2026.
The final feed is trimmed to the first play's metadata.
