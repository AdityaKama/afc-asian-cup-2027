# Catalog & Schema Documentation
## AFC Asian Cup Saudi Arabia 2027

**Catalog:** `afc_asian_cup_2027`  
**Metadata status:** 14 tables, 134 columns documented, 0 undocumented columns (based on the latest Databricks inventory provided).

## Architecture

| Layer | Schema | Responsibility |
|---|---|---|
| Bronze | `bronze` | Landing layer for source historical results and configured reference data. Preserve source context and support traceability. |
| Silver | `silver` | Clean, standardize, and conform historical match records, team names/groups, and bracket configuration. |
| Gold | `gold` | Business-ready team metrics, match probabilities, simulated standings, knockout outcomes, and dashboard summaries. |

## Table inventory

### Bronze
- `bronze.historical_results` — landed historical international match results.
- `bronze.knockout_bracket` — configured knockout fixtures, slots, and eligible groups for third-place teams.
- `bronze.teams_reference` — configured team-to-group mapping.

### Silver
- `silver.historical_matches` — standardized historical matches for modeling.
- `silver.knockout_bracket` — normalized knockout bracket configuration.
- `silver.teams` — canonical configured teams and group assignments.

### Gold
- `gold.team_strength` — historical performance aggregates.
- `gold.match_predictions` — matchup features, expected goals, and outcome probabilities.
- `gold.group_standings` — simulated group-stage record per team and simulation.
- `gold.group_qualification_summary` — aggregated qualification and group-performance probabilities.
- `gold.knockout_results` — simulated knockout fixtures and winners.
- `gold.tournament_simulation` — one champion outcome per simulation.
- `gold.champion_probabilities` — counts and probability of winning the tournament.
- `gold.team_round_probabilities` — probability of reaching each selected round.

## Downstream use
Power BI should primarily consume curated Gold tables. Bronze and Silver are useful for engineering traceability, debugging, and validation. Treat team/group and bracket configuration as versioned reference inputs.

## Important caveat
Simulation results are estimates, not official predictions. Confirm team groups, bracket structure, tie-break rules, probability formulas, and third-place allocation against authoritative competition materials and the deployed notebook code before publication. The current third-place assignment logic is described as a generic eligible-group matching routine unless the official allocation matrix has been independently verified and implemented.
