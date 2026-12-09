# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_catalog,
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     table_type,
# MAGIC     comment
# MAGIC FROM afc_asian_cup_2027.information_schema.tables
# MAGIC WHERE table_schema IN ('bronze', 'silver', 'gold')
# MAGIC ORDER BY table_schema, table_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_catalog,
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     ordinal_position,
# MAGIC     column_name,
# MAGIC     full_data_type,
# MAGIC     is_nullable,
# MAGIC     comment
# MAGIC FROM afc_asian_cup_2027.information_schema.columns
# MAGIC WHERE table_schema IN ('bronze', 'silver', 'gold')
# MAGIC ORDER BY
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     ordinal_position;

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.bronze.historical_results
# MAGIC IS "Bronze source table containing historical international football match results, scores, tournament names, locations, and neutral-venue indicators.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.bronze.knockout_bracket
# MAGIC IS "Bronze source table defining tournament knockout fixtures, rounds, participant slots, eligible third-place groups, and bracket notes.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.bronze.teams_reference
# MAGIC IS "Bronze reference table containing team names and their configured tournament group assignments.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.silver.historical_matches
# MAGIC IS "Standardized historical match data used as the source for team performance analysis and match prediction.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.silver.knockout_bracket
# MAGIC IS "Standardized knockout bracket definitions used to construct and simulate tournament fixtures.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.silver.teams
# MAGIC IS "Standardized reference data containing participating team names and group assignments.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.team_strength
# MAGIC IS "Analytical team performance metrics derived from historical match results, including wins, points, goal difference, and average goals.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.match_predictions
# MAGIC IS "Match-level baseline model predictions containing expected goals and estimated probabilities of a win, draw, or loss.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.group_standings
# MAGIC IS "Team standings and qualification indicators generated for each simulated group-stage tournament iteration.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.group_qualification_summary
# MAGIC IS "Aggregated team-level estimates of group qualification probability, top-two probability, best-third probability, and average group performance.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.knockout_results
# MAGIC IS "Simulated knockout match results by simulation and round, including participants, scores, and winners.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.tournament_simulation
# MAGIC IS "Tournament-level simulation output recording the champion selected in each simulation iteration.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.champion_probabilities
# MAGIC IS "Aggregated champion counts and estimated championship probabilities for teams across tournament simulations.";
# MAGIC
# MAGIC COMMENT ON TABLE afc_asian_cup_2027.gold.team_round_probabilities
# MAGIC IS "Team-level counts and estimated probabilities of reaching the Round of 16, quarter-finals, semi-finals, final, and championship.";

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.simulation_id
# MAGIC IS 'Identifier of the Monte Carlo simulation iteration.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.team_name
# MAGIC IS 'Name of the team whose group-stage performance is recorded.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.group_rank
# MAGIC IS 'Final rank of the team within its group for the specified simulation.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.points
# MAGIC IS 'Total group-stage points accumulated by the team in the specified simulation.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.goal_difference
# MAGIC IS 'Goals scored minus goals conceded by the team in the specified simulation.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.is_top_two
# MAGIC IS 'Indicates whether the team finishes in first or second place in its group.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.is_best_third
# MAGIC IS 'Indicates whether the team qualifies through the best-third-place pathway.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.qualified
# MAGIC IS 'Indicates whether the team qualifies for the knockout stage in the specified simulation.';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     COUNT(*) AS total_columns,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN comment IS NOT NULL AND TRIM(comment) <> ''
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS documented_columns,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN comment IS NULL OR TRIM(comment) = ''
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS undocumented_columns
# MAGIC FROM afc_asian_cup_2027.information_schema.columns
# MAGIC WHERE table_schema IN ('bronze', 'silver', 'gold')
# MAGIC GROUP BY table_schema, table_name
# MAGIC ORDER BY
# MAGIC     CASE table_schema
# MAGIC         WHEN 'bronze' THEN 1
# MAGIC         WHEN 'silver' THEN 2
# MAGIC         WHEN 'gold' THEN 3
# MAGIC     END,
# MAGIC     table_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =====================================================
# MAGIC -- BRONZE: HISTORICAL_RESULTS
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.date
# MAGIC IS 'Date on which the historical football match was played.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.home_team
# MAGIC IS 'Name of the home team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.away_team
# MAGIC IS 'Name of the away team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.home_score
# MAGIC IS 'Number of goals scored by the home team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.away_score
# MAGIC IS 'Number of goals scored by the away team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.tournament
# MAGIC IS 'Name of the tournament or competition.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.city
# MAGIC IS 'City where the match was played, when available.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.country
# MAGIC IS 'Country where the match was played.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.historical_results.neutral
# MAGIC IS 'Indicates whether the match was played at a neutral venue.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- BRONZE: KNOCKOUT_BRACKET
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.knockout_bracket.match_id
# MAGIC IS 'Identifier assigned to a knockout-stage fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.knockout_bracket.round
# MAGIC IS 'Tournament round associated with the fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.knockout_bracket.slot_1
# MAGIC IS 'First participant slot or winner reference for the fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.knockout_bracket.slot_2
# MAGIC IS 'Second participant slot or winner reference for the fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.knockout_bracket.eligible_third_groups
# MAGIC IS 'Group combinations eligible for the third-place participant slot, as configured in the project.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.knockout_bracket.notes
# MAGIC IS 'Additional notes about the fixture or bracket configuration.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- BRONZE: TEAMS_REFERENCE
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.teams_reference.team
# MAGIC IS 'Reference name of a participating national team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.bronze.teams_reference.group
# MAGIC IS 'Configured group assignment of the team.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- SILVER: HISTORICAL_MATCHES
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.historical_matches.match_date
# MAGIC IS 'Standardized date of the historical match.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.historical_matches.home_team
# MAGIC IS 'Standardized name of the home team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.historical_matches.away_team
# MAGIC IS 'Standardized name of the away team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.historical_matches.home_score
# MAGIC IS 'Goals scored by the home team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.historical_matches.away_score
# MAGIC IS 'Goals scored by the away team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.historical_matches.tournament
# MAGIC IS 'Standardized tournament or competition name.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- SILVER: KNOCKOUT_BRACKET
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.knockout_bracket.match_id
# MAGIC IS 'Unique fixture identifier within the configured bracket.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.knockout_bracket.round
# MAGIC IS 'Knockout round of the fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.knockout_bracket.slot_1
# MAGIC IS 'First participant slot or preceding-match winner reference.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.knockout_bracket.slot_2
# MAGIC IS 'Second participant slot or preceding-match winner reference.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.knockout_bracket.eligible_third_groups
# MAGIC IS 'Configured eligible groups for assigning a best-third-place team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.knockout_bracket.notes
# MAGIC IS 'Additional bracket configuration notes.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- SILVER: TEAMS
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.teams.team
# MAGIC IS 'Standardized national team name.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.silver.teams.group
# MAGIC IS 'Configured group assignment for the national team.';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- =====================================================
# MAGIC -- GOLD: CHAMPION_PROBABILITIES
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.champion_probabilities.champion
# MAGIC IS 'Name of the team identified as champion in the tournament simulations.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.champion_probabilities.champion_count
# MAGIC IS 'Number of simulation runs in which the team wins the tournament.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.champion_probabilities.champion_probability
# MAGIC IS 'Estimated champion probability expressed as a fraction between zero and one.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.champion_probabilities.champion_probability_pct
# MAGIC IS 'Estimated champion probability expressed as a percentage.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: GROUP_QUALIFICATION_SUMMARY
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.team_name
# MAGIC IS 'Name of the national team being evaluated.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.group
# MAGIC IS 'Configured group assignment of the team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.qualification_probability
# MAGIC IS 'Estimated probability that the team qualifies for the knockout stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.top_two_probability
# MAGIC IS 'Estimated probability that the team finishes in the top two of its group.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.best_third_probability
# MAGIC IS 'Estimated probability that the team qualifies as one of the best third-place teams.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.avg_group_points
# MAGIC IS 'Average group-stage points accumulated across simulations.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.avg_goals_for
# MAGIC IS 'Average goals scored per simulated group stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_qualification_summary.avg_goals_against
# MAGIC IS 'Average goals conceded per simulated group stage.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: GROUP_STANDINGS — REMAINING COLUMNS
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.draws
# MAGIC IS 'Number of drawn matches in the simulated group stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.goals_for
# MAGIC IS 'Total goals scored by the team in the simulated group stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.goals_against
# MAGIC IS 'Total goals conceded by the team in the simulated group stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.losses
# MAGIC IS 'Number of lost matches in the simulated group stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.played
# MAGIC IS 'Number of group-stage matches played by the team in the simulation.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.wins
# MAGIC IS 'Number of won matches in the simulated group stage.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.losses
# MAGIC IS 'Number of matches lost by the team in the simulated group stage.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: KNOCKOUT_RESULTS
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.match_id
# MAGIC IS 'Identifier of the knockout fixture in the configured bracket.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.round
# MAGIC IS 'Knockout round in which the simulated fixture takes place.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.score_a
# MAGIC IS 'Goals scored by team_a in the simulated fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.score_b
# MAGIC IS 'Goals scored by team_b in the simulated fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.simulation_id
# MAGIC IS 'Identifier of the Monte Carlo tournament simulation run.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.team_a
# MAGIC IS 'Name of the first team participating in the fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.team_b
# MAGIC IS 'Name of the second team participating in the fixture.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.knockout_results.winner
# MAGIC IS 'Team recorded as the winner of the simulated knockout fixture.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: MATCH_PREDICTIONS
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.group
# MAGIC IS 'Configured group in which the two teams are assigned.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.team_a
# MAGIC IS 'Name of the first team in the predicted matchup.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.team_b
# MAGIC IS 'Name of the second team in the predicted matchup.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.a_attack
# MAGIC IS 'Estimated attacking-strength metric for team_a.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.a_defense
# MAGIC IS 'Estimated defensive-strength metric for team_a.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.b_attack
# MAGIC IS 'Estimated attacking-strength metric for team_b.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.b_defense
# MAGIC IS 'Estimated defensive-strength metric for team_b.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.a_points_per_match
# MAGIC IS 'Historical average points per match for team_a.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.b_points_per_match
# MAGIC IS 'Historical average points per match for team_b.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.a_win_rate
# MAGIC IS 'Historical win rate for team_a.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.b_win_rate
# MAGIC IS 'Historical win rate for team_b.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.expected_goals_a
# MAGIC IS 'Expected goals estimated for team_a by the prediction model.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.expected_goals_b
# MAGIC IS 'Expected goals estimated for team_b by the prediction model.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.prob_team_a_win
# MAGIC IS 'Estimated probability that team_a wins the matchup.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.prob_draw
# MAGIC IS 'Estimated probability that the matchup ends in a draw.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.prob_team_b_win
# MAGIC IS 'Estimated probability that team_b wins the matchup.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.model_type
# MAGIC IS 'Type or family of model used to generate the match prediction.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.model_version
# MAGIC IS 'Version identifier of the prediction model.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.match_predictions.created_at
# MAGIC IS 'Timestamp when the prediction record was created.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: TEAM_ROUND_PROBABILITIES
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.team_name
# MAGIC IS 'Name of the national team being evaluated.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.group
# MAGIC IS 'Configured group assignment of the team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.round_of_16_count
# MAGIC IS 'Number of simulations in which the team reaches the round of 16.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.round_of_16_probability_pct
# MAGIC IS 'Percentage of simulations in which the team reaches the round of 16.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.quarter_final_count
# MAGIC IS 'Number of simulations in which the team reaches the quarter-finals.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.quarter_final_probability_pct
# MAGIC IS 'Percentage of simulations in which the team reaches the quarter-finals.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.semi_final_count
# MAGIC IS 'Number of simulations in which the team reaches the semi-finals.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.semi_final_probability_pct
# MAGIC IS 'Percentage of simulations in which the team reaches the semi-finals.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.final_count
# MAGIC IS 'Number of simulations in which the team reaches the final.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.final_probability_pct
# MAGIC IS 'Percentage of simulations in which the team reaches the final.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.champion_count
# MAGIC IS 'Number of simulations in which the team wins the tournament.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.champion_probability_pct
# MAGIC IS 'Percentage of simulations in which the team wins the tournament.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_round_probabilities.total_simulations
# MAGIC IS 'Total number of Monte Carlo simulations used to calculate the probabilities.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: TEAM_STRENGTH
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.team_name
# MAGIC IS 'Name of the national team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.group
# MAGIC IS 'Configured group assignment of the team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.matches_played
# MAGIC IS 'Number of historical matches included in the team statistics.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.wins
# MAGIC IS 'Number of historical wins.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.draws
# MAGIC IS 'Number of historical draws.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.losses
# MAGIC IS 'Number of historical losses.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.goals_for
# MAGIC IS 'Total goals scored across the included historical matches.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.goals_against
# MAGIC IS 'Total goals conceded across the included historical matches.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.goal_difference
# MAGIC IS 'Historical goals scored minus goals conceded.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.points
# MAGIC IS 'Total historical match points calculated using the project scoring rules.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.win_rate
# MAGIC IS 'Proportion of included historical matches won by the team.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.points_per_match
# MAGIC IS 'Average historical points earned per match.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.avg_goals_for
# MAGIC IS 'Average goals scored per included historical match.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.team_strength.avg_goals_against
# MAGIC IS 'Average goals conceded per included historical match.';
# MAGIC
# MAGIC -- =====================================================
# MAGIC -- GOLD: TOURNAMENT_SIMULATION
# MAGIC -- =====================================================
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.tournament_simulation.champion
# MAGIC IS 'Name of the team recorded as tournament champion in a simulation run.';
# MAGIC
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.tournament_simulation.simulation_id
# MAGIC IS 'Identifier of the Monte Carlo tournament simulation run.';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     column_name,
# MAGIC     ordinal_position,
# MAGIC     data_type
# MAGIC FROM afc_asian_cup_2027.information_schema.columns
# MAGIC WHERE table_schema = 'gold'
# MAGIC   AND table_name = 'group_standings'
# MAGIC   AND (comment IS NULL OR TRIM(comment) = '')
# MAGIC ORDER BY ordinal_position;

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON COLUMN afc_asian_cup_2027.gold.group_standings.group
# MAGIC IS 'Group identifier (A-F) assigned to the team in the AFC Asian Cup 2027 simulation.';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     COUNT(*) AS total_columns,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN comment IS NOT NULL AND TRIM(comment) <> ''
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS documented_columns,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN comment IS NULL OR TRIM(comment) = ''
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS undocumented_columns
# MAGIC FROM afc_asian_cup_2027.information_schema.columns
# MAGIC WHERE table_schema IN ('bronze', 'silver', 'gold')
# MAGIC GROUP BY table_schema, table_name
# MAGIC ORDER BY table_schema, table_name;