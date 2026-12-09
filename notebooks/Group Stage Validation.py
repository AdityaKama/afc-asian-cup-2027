# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     match_id,
# MAGIC     round,
# MAGIC     team_a,
# MAGIC     team_b,
# MAGIC     score_a,
# MAGIC     score_b,
# MAGIC     winner
# MAGIC FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC WHERE simulation_id = 10000
# MAGIC   AND (
# MAGIC       LOWER(team_a) = 'indonesia'
# MAGIC       OR LOWER(team_b) = 'indonesia'
# MAGIC   )
# MAGIC ORDER BY match_id;
# MAGIC
# MAGIC SELECT *
# MAGIC FROM afc_asian_cup_2027.gold.team_summary
# MAGIC WHERE simulation_id = 10000
# MAGIC   AND LOWER(team_name) = 'indonesia';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     team_name,
# MAGIC     group,
# MAGIC     group_rank,
# MAGIC     group_points,
# MAGIC     group_goal_difference,
# MAGIC     group_qualified
# MAGIC FROM afc_asian_cup_2027.gold.team_summary
# MAGIC WHERE simulation_id = 10000
# MAGIC   AND LOWER(team_name) = 'indonesia';

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH indonesia_group AS (
# MAGIC     SELECT
# MAGIC         simulation_id,
# MAGIC         team_name,
# MAGIC         group_rank,
# MAGIC         group_qualified
# MAGIC     FROM afc_asian_cup_2027.gold.team_summary
# MAGIC     WHERE LOWER(team_name) = 'indonesia'
# MAGIC ),
# MAGIC indonesia_r16 AS (
# MAGIC     SELECT DISTINCT
# MAGIC         simulation_id
# MAGIC     FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC     WHERE LOWER(TRIM(team_a)) = 'indonesia'
# MAGIC        OR LOWER(TRIM(team_b)) = 'indonesia'
# MAGIC )
# MAGIC SELECT
# MAGIC     k.simulation_id,
# MAGIC     g.group_rank,
# MAGIC     g.group_qualified
# MAGIC FROM indonesia_r16 k
# MAGIC JOIN indonesia_group g
# MAGIC     ON k.simulation_id = g.simulation_id
# MAGIC ORDER BY k.simulation_id
# MAGIC LIMIT 100;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM afc_asian_cup_2027.gold.champion_probabilities
# MAGIC ORDER BY champion_probability DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     COUNT(DISTINCT team_name) AS jml_tim
# MAGIC FROM (
# MAGIC     SELECT simulation_id, team_a AS team_name
# MAGIC     FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC     WHERE round = 'Round of 16'
# MAGIC       AND team_a IN (
# MAGIC         'Iran', 'Japan', 'Uzbekistan', 'Australia', 'South Korea',
# MAGIC         'Vietnam', 'Thailand', 'Jordan', 'Oman', 'Saudi Arabia',
# MAGIC         'Tajikistan', 'Palestine', 'Syria', 'Iraq', 'Indonesia',
# MAGIC         'United Arab Emirates'
# MAGIC       )
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT simulation_id, team_b AS team_name
# MAGIC     FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC     WHERE round = 'Round of 16'
# MAGIC       AND team_b IN (
# MAGIC         'Iran', 'Japan', 'Uzbekistan', 'Australia', 'South Korea',
# MAGIC         'Vietnam', 'Thailand', 'Jordan', 'Oman', 'Saudi Arabia',
# MAGIC         'Tajikistan', 'Palestine', 'Syria', 'Iraq', 'Indonesia',
# MAGIC         'United Arab Emirates'
# MAGIC       )
# MAGIC ) t
# MAGIC GROUP BY simulation_id
# MAGIC HAVING COUNT(DISTINCT team_name) = 16
# MAGIC ORDER BY simulation_id;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from afc_asian_cup_2027.gold.group_qualification_summary

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     g.team_name,
# MAGIC     k.simulation_id AS knockout_simulation_id,
# MAGIC     k.match_id,
# MAGIC     k.round,
# MAGIC     k.team_a,
# MAGIC     k.team_b,
# MAGIC     k.score_a,
# MAGIC     k.score_b,
# MAGIC     k.winner
# MAGIC FROM afc_asian_cup_2027.gold.group_qualification_summary g
# MAGIC JOIN afc_asian_cup_2027.gold.knockout_results k
# MAGIC     ON g.team_name = k.team_a
# MAGIC     OR g.team_name = k.team_b
# MAGIC WHERE K.round = 'Round of 16' AND k.simulation_id =1
# MAGIC ORDER BY
# MAGIC     k.simulation_id,
# MAGIC     g.team_name,
# MAGIC     k.match_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     MIN(win_Rate) AS min_win_rate,
# MAGIC     MAX(win_Rate) AS max_win_rate,
# MAGIC     AVG(win_Rate) AS avg_win_rate,
# MAGIC     COUNT(*) AS total_rows
# MAGIC FROM afc_asian_cup_2027.gold.team_strength;