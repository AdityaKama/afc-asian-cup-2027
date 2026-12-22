# Data Lineage & Business Rules
## AFC Asian Cup Saudi Arabia 2027

## 1. Logical lineage

```text
Historical results CSV ──> bronze.historical_results
Configured teams/groups ─> bronze.teams_reference
Configured bracket ──────> bronze.knockout_bracket
          │
          v
silver.historical_matches / silver.teams / silver.knockout_bracket
          │
          v
gold.team_strength ──> gold.match_predictions
          │
          v
Group Monte Carlo simulation (10,000 trials)
          │
          ├──> gold.group_standings
          │       └──> gold.group_qualification_summary
          v
Third-place allocation + knockout simulation
          ├──> gold.knockout_results
          └──> gold.tournament_simulation
                    ├──> gold.champion_probabilities
                    └──> gold.team_round_probabilities
```

This is a logical lineage map. Verify exact notebook dependencies before treating it as automatically captured technical lineage.

## 2. Sources and transformations

Historical results source used in the project:
`https://raw.githubusercontent.com/martj42/international_results/master/results.csv`

Bronze stores landed results and configuration inputs. Silver standardizes fields/types and prepares consistent team/group references. Gold aggregates historical team performance, estimates matchup outcomes, runs tournament simulations, and publishes reporting tables.

`gold.team_strength` contains matches played, wins/draws/losses, goals for/against, goal difference, points, win rate, points per match, and average goals for/against. Confirm the exact date range, competition filters, team-name normalization, and home/away/neutral treatment in the build notebook.

## 3. Probability and simulation rules

- Simulation count: **10,000 Monte Carlo trials**.
- Match outcome probabilities should each be in [0, 1] and sum to approximately 1 per matchup.
- If the implementation uses a Poisson score model, expected goals are converted into scoreline probabilities and summed into win/draw/loss probabilities. Verify this against the actual notebook before claiming it as the implemented formula.
- Standard group points: win = 3, draw = 1, loss = 0.
- Expected `gold.group_standings` grain: one row per team per simulation; 24 teams × 10,000 trials = 240,000 rows.
- Current configured ranking summary: points, goal difference, goals scored, then team name as a deterministic final tie-break. This is a simplification, not a complete implementation of all official AFC head-to-head tie-break rules.
- Third-place assignment uses eligible-group matching/backtracking to avoid assigning a team to multiple fixtures. Do not call this the official AFC allocation matrix unless it has been verified and implemented.
- Confirm how tied knockout matches are resolved (extra time/penalties) in the simulation notebook.

## 4. Probability formulas

- `champion_probability = champion_count / total_simulations`
- `champion_probability_pct = 100 × champion_probability`
- `round_probability_pct = 100 × simulations_reaching_round / total_simulations`

Across all teams, champion probabilities should sum to approximately 1 (or 100%). Each simulation must record exactly one champion. Round-reach probabilities should be monotonic for each team: champion ≤ final ≤ semifinal ≤ quarter-final ≤ Round of 16.

Check whether qualification probability columns are stored as fractions or percentages before defining Power BI measures, to avoid multiplying by 100 twice.

## 5. Data quality rules

1. There are 24 configured teams; each team has one valid group A–F.
2. If the configured format is four teams per group, each group should contain exactly four teams.
3. Completed historical match scores are non-null and non-negative.
4. No duplicate historical matches under the chosen business key.
5. Outcome probabilities are between 0 and 1 and sum to approximately 1.
6. Each simulation has 24 group-standings rows and one row per team.
7. `points = 3 × wins + draws`, if those statistics are calculated from the same simulated matches.
8. Each simulation has exactly one champion.
9. Champion counts sum to 10,000; champion probabilities sum to approximately 1.
10. Knockout winner must equal one of the two participating teams.
11. No third-placed team is assigned to more than one Round-of-16 fixture in the same simulation.

## 6. Power BI guidance

Use Gold tables as the semantic layer. Suggested report pages:
- **Tournament Overview:** champion probability and leading contenders.
- **Qualification Analysis:** qualification, top-two, and best-third probabilities by group/team.
- **Team Strength:** points per match, win rate, goal difference, goals for/against.
- **Knockout Journey:** round-reach probabilities and simulated knockout outcomes.
- **Model & Data Quality:** simulation count, model version, validation status, assumptions.

Avoid joining match-level facts to other facts without a defined key; many-to-many joins can multiply rows. Use a dedicated team dimension and simulation dimension where appropriate. Record run timestamp, model version, random seed if supported, source snapshot, and bracket version for reproducibility.
