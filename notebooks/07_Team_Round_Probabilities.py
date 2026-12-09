# Databricks notebook source

from pyspark.sql import functions as F

GOLD = "afc_asian_cup_2027.gold"
N_SIMULATIONS = 10_000

knockout = spark.table(f"{GOLD}.knockout_results")

# Periksa nama kolom dan label babak sebelum menghitung
knockout.printSchema()

display(
    knockout.select("round")
    .distinct()
    .orderBy("round")
)



# COMMAND ----------


from pyspark.sql import functions as F

GOLD = "afc_asian_cup_2027.gold"
N_SIMULATIONS = 10_000

knockout = spark.table(f"{GOLD}.knockout_results")

# Normalisasi label babak agar konsisten
round_normalized = F.lower(
    F.regexp_replace(F.trim(F.col("round")), r"[_-]+", " ")
)

knockout = knockout.withColumn(
    "round_normalized",
    round_normalized
)

# Sesuaikan daftar alias ini jika label pada tabel Anda berbeda.
round_mapping = (
    F.when(
        F.col("round_normalized").isin(
            "round of 16", "round_of_16", "last 16", "16 besar"
        ),
        "Round of 16"
    )
    .when(
        F.col("round_normalized").isin(
            "quarter final", "quarter finals",
            "quarterfinal", "quarterfinals", "perempat final"
        ),
        "Quarter-final"
    )
    .when(
        F.col("round_normalized").isin(
            "semi final", "semi finals",
            "semifinal", "semifinals", "semifinal", "semifinal"
        ),
        "Semi-final"
    )
    .when(
        F.col("round_normalized").isin(
            "final", "grand final"
        ),
        "Final"
    )
)

knockout = knockout.withColumn("round_label", round_mapping)

# Daftar tim yang tampil di setiap babak.
# Menggunakan kedua sisi pertandingan agar tim yang kalah
# tetap dihitung telah mencapai babak tersebut.
participants = (
    knockout
    .filter(F.col("round_label").isNotNull())
    .select(
        "simulation_id",
        "round_label",
        F.col("team_a").alias("team_name")
    )
    .unionByName(
        knockout
        .filter(F.col("round_label").isNotNull())
        .select(
            "simulation_id",
            "round_label",
            F.col("team_b").alias("team_name")
        )
    )
    .filter(F.col("team_name").isNotNull())
    .dropDuplicates(["simulation_id", "round_label", "team_name"])
)

# Hitung berapa simulasi unik setiap tim mencapai tiap babak
round_counts = (
    participants
    .groupBy("team_name")
    .pivot(
        "round_label",
        ["Round of 16", "Quarter-final", "Semi-final", "Final"]
    )
    .agg(F.countDistinct("simulation_id"))
    .fillna(0)
)

# Hitung juara dari tabel hasil turnamen
tournament = spark.table(f"{GOLD}.tournament_simulation")

champion_counts = (
    tournament
    .groupBy(F.col("champion").alias("team_name"))
    .agg(F.countDistinct("simulation_id").alias("champion_count"))
)

# Buat basis 24 tim dari silver.teams agar semua tim tetap tampil
teams = (
    spark.table("afc_asian_cup_2027.silver.teams")
    .select(F.col("team").alias("team_name"), "group")
    .dropDuplicates(["team_name"])
)

result = (
    teams
    .join(round_counts, "team_name", "left")
    .join(champion_counts, "team_name", "left")
    .fillna(0)
)

# Rename kolom hasil pivot
result = (
    result
    .withColumnRenamed("Round of 16", "round_of_16_count")
    .withColumnRenamed("Quarter-final", "quarter_final_count")
    .withColumnRenamed("Semi-final", "semi_final_count")
    .withColumnRenamed("Final", "final_count")
    .fillna(0)
)

# Gunakan jumlah simulasi aktual sebagai denominator
actual_simulations = tournament.select("simulation_id").distinct().count()

result = (
    result
    .withColumn("total_simulations", F.lit(actual_simulations))
    .withColumn(
        "round_of_16_probability_pct",
        F.round(F.col("round_of_16_count") / F.col("total_simulations") * 100, 2)
    )
    .withColumn(
        "quarter_final_probability_pct",
        F.round(F.col("quarter_final_count") / F.col("total_simulations") * 100, 2)
    )
    .withColumn(
        "semi_final_probability_pct",
        F.round(F.col("semi_final_count") / F.col("total_simulations") * 100, 2)
    )
    .withColumn(
        "final_probability_pct",
        F.round(F.col("final_count") / F.col("total_simulations") * 100, 2)
    )
    .withColumn(
        "champion_probability_pct",
        F.round(F.col("champion_count") / F.col("total_simulations") * 100, 2)
    )
    .select(
        "team_name",
        "group",
        "round_of_16_count",
        "round_of_16_probability_pct",
        "quarter_final_count",
        "quarter_final_probability_pct",
        "semi_final_count",
        "semi_final_probability_pct",
        "final_count",
        "final_probability_pct",
        "champion_count",
        "champion_probability_pct",
        "total_simulations"
    )
)

(
    result.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD}.team_round_probabilities")
)

display(
    spark.table(f"{GOLD}.team_round_probabilities")
    .orderBy(F.desc("champion_probability_pct"))
)

print("Tabel tersimpan:", f"{GOLD}.team_round_probabilities")
print("Jumlah simulasi:", actual_simulations)
print("Jumlah tim:", result.count())


# COMMAND ----------


from pyspark.sql import functions as F

df = spark.table(
    "afc_asian_cup_2027.gold.team_round_probabilities"
)

# Harus ada 24 tim
print("Jumlah tim:", df.count())

# Peluang harus menurun atau tetap dari babak awal menuju babak berikutnya
display(
    df.filter(
        (F.col("round_of_16_probability_pct") <
         F.col("quarter_final_probability_pct")) |
        (F.col("quarter_final_probability_pct") <
         F.col("semi_final_probability_pct")) |
        (F.col("semi_final_probability_pct") <
         F.col("final_probability_pct")) |
        (F.col("final_probability_pct") <
         F.col("champion_probability_pct"))
    )
)

# Tim dengan peluang tertinggi mencapai setiap babak
display(
    df.orderBy(F.desc("round_of_16_probability_pct"))
)

display(
    df.orderBy(F.desc("quarter_final_probability_pct"))
)

display(
    df.orderBy(F.desc("semi_final_probability_pct"))
)

display(
    df.orderBy(F.desc("final_probability_pct"))
)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_teams,
# MAGIC     COUNT(DISTINCT team_name) AS unique_teams,
# MAGIC     SUM(CASE WHEN group IS NULL THEN 1 ELSE 0 END) AS missing_group,
# MAGIC     SUM(CASE WHEN champion_probability_pct IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_champion_probability
# MAGIC FROM afc_asian_cup_2027.gold.team_round_probabilities;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(round_of_16_probability_pct) AS total_r16_pct,
# MAGIC     SUM(quarter_final_probability_pct) AS total_qf_pct,
# MAGIC     SUM(semi_final_probability_pct) AS total_sf_pct,
# MAGIC     SUM(final_probability_pct) AS total_final_pct,
# MAGIC     SUM(champion_probability_pct) AS total_champion_pct
# MAGIC FROM afc_asian_cup_2027.gold.team_round_probabilities;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM afc_asian_cup_2027.gold.team_round_probabilities
# MAGIC WHERE quarter_final_probability_pct > round_of_16_probability_pct
# MAGIC    OR semi_final_probability_pct > quarter_final_probability_pct
# MAGIC    OR final_probability_pct > semi_final_probability_pct
# MAGIC    OR champion_probability_pct > final_probability_pct;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     team_name,
# MAGIC     group,
# MAGIC     round_of_16_probability_pct,
# MAGIC     quarter_final_probability_pct,
# MAGIC     semi_final_probability_pct,
# MAGIC     final_probability_pct,
# MAGIC     champion_probability_pct
# MAGIC FROM afc_asian_cup_2027.gold.team_round_probabilities
# MAGIC ORDER BY champion_probability_pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(champion_count) AS total_champion_count,
# MAGIC     SUM(champion_probability) AS total_probability,
# MAGIC     SUM(champion_probability_pct) AS total_probability_pct
# MAGIC FROM afc_asian_cup_2027.gold.champion_probabilities;