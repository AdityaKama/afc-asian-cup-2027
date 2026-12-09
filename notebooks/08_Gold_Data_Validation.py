# Databricks notebook source
# MAGIC %md
# MAGIC **Tetapkan katalog**

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG afc_asian_cup_2027;

# COMMAND ----------

# MAGIC %md
# MAGIC **Periksa daftar tabel Gold**

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN afc_asian_cup_2027.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC **Validasi jumlah baris dan simulasi**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'team_strength' AS table_name, COUNT(*) AS row_count
# MAGIC FROM gold.team_strength
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'match_predictions', COUNT(*)
# MAGIC FROM gold.match_predictions
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'group_standings', COUNT(*)
# MAGIC FROM gold.group_standings
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'group_qualification_summary', COUNT(*)
# MAGIC FROM gold.group_qualification_summary
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'knockout_results', COUNT(*)
# MAGIC FROM gold.knockout_results
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'tournament_simulation', COUNT(*)
# MAGIC FROM gold.tournament_simulation
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'champion_probabilities', COUNT(*)
# MAGIC FROM gold.champion_probabilities
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'team_round_probabilities', COUNT(*)
# MAGIC FROM gold.team_round_probabilities;

# COMMAND ----------

# MAGIC %md
# MAGIC **Periksa kelengkapan tim dan duplikasi**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT team_name) AS unique_teams,
# MAGIC     SUM(CASE WHEN team_name IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS null_team_names,
# MAGIC     SUM(CASE WHEN `group` IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS null_groups
# MAGIC FROM gold.team_round_probabilities;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     team_name,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM gold.team_round_probabilities
# MAGIC GROUP BY team_name
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC **Validasi klasemen grup pada setiap simulasi**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     COUNT(*) AS team_count,
# MAGIC     COUNT(DISTINCT team_name) AS unique_teams,
# MAGIC     COUNT(DISTINCT `group`) AS group_count
# MAGIC FROM gold.group_standings
# MAGIC GROUP BY simulation_id
# MAGIC HAVING COUNT(*) <> 24
# MAGIC     OR COUNT(DISTINCT team_name) <> 24
# MAGIC     OR COUNT(DISTINCT `group`) <> 6;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- periksa apakah setiap grup memiliki empat tim
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     `group`,
# MAGIC     COUNT(*) AS team_count,
# MAGIC     COUNT(DISTINCT group_rank) AS distinct_ranks
# MAGIC FROM gold.group_standings
# MAGIC GROUP BY simulation_id, `group`
# MAGIC HAVING COUNT(*) <> 4
# MAGIC     OR COUNT(DISTINCT group_rank) <> 4;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Terakhir, periksa konsistensi poin grup. Dalam sistem standar sepak bola, kemenangan bernilai 3 poin, seri 1 poin, dan kekalahan 0 poin.
# MAGIC
# MAGIC SELECT *
# MAGIC FROM gold.group_standings
# MAGIC WHERE points <> (wins * 3 + draws)
# MAGIC    OR played <> (wins + draws + losses)
# MAGIC    OR goal_difference <> (goals_for - goals_against);

# COMMAND ----------

# MAGIC %md
# MAGIC **Validasi hasil pertandingan knockout**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT simulation_id) AS total_simulations,
# MAGIC     COUNT(DISTINCT match_id) AS unique_match_ids,
# MAGIC     SUM(CASE WHEN winner IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_winners,
# MAGIC     SUM(CASE WHEN team_a IS NULL OR team_b IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_teams,
# MAGIC     SUM(CASE WHEN team_a = team_b THEN 1 ELSE 0 END)
# MAGIC         AS same_team_matches
# MAGIC FROM gold.knockout_results;

# COMMAND ----------

# MAGIC %sql
# MAGIC --periksa duplikasi pertandingan dalam simulasi yang sama
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     match_id,
# MAGIC     COUNT(*) AS row_count
# MAGIC FROM gold.knockout_results
# MAGIC GROUP BY simulation_id, match_id
# MAGIC HAVING COUNT(*) <> 1;

# COMMAND ----------

# MAGIC %md
# MAGIC **Validasi probabilitas lolos dan peluang juara**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM gold.group_qualification_summary
# MAGIC WHERE qualification_probability < 0
# MAGIC    OR qualification_probability > 1
# MAGIC    OR top_two_probability < 0
# MAGIC    OR top_two_probability > 1
# MAGIC    OR best_third_probability < 0
# MAGIC    OR best_third_probability > 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Periksa total peluang juara
# MAGIC
# MAGIC SELECT
# MAGIC     SUM(champion_probability) AS probability_sum,
# MAGIC     SUM(champion_probability_pct) AS probability_pct_sum,
# MAGIC     SUM(champion_count) AS total_champion_count
# MAGIC FROM gold.champion_probabilities;