# Databricks notebook source

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "afc_asian_cup_2027"
SILVER_TEAMS = f"{CATALOG}.silver.teams"
SILVER_MATCHES = f"{CATALOG}.silver.historical_matches"
SILVER_BRACKET = f"{CATALOG}.silver.knockout_bracket"
GOLD_SCHEMA = f"{CATALOG}.gold"

teams = spark.table(SILVER_TEAMS)
matches = spark.table(SILVER_MATCHES)
bracket = spark.table(SILVER_BRACKET)

print("Tim:", teams.count())
print("Pertandingan historis:", f"{matches.count():,}")
print("Baris bracket:", bracket.count())


# COMMAND ----------


from pyspark.sql import functions as F

# ============================================================
# 1. LOAD SILVER TABLES
# ============================================================

matches = spark.table(
    f"{CATALOG}.silver.historical_matches"
)

teams = spark.table(
    f"{CATALOG}.silver.teams"
)

# ============================================================
# 2. STATISTIK DARI PERSPEKTIF TIM TUAN RUMAH
# ============================================================

home_stats = matches.select(
    F.col("home_team").alias("team_name"),
    F.col("home_score").alias("goals_for"),
    F.col("away_score").alias("goals_against"),
    F.when(
        F.col("home_score") > F.col("away_score"), 1
    ).otherwise(0).alias("win"),
    F.when(
        F.col("home_score") == F.col("away_score"), 1
    ).otherwise(0).alias("draw"),
    F.when(
        F.col("home_score") < F.col("away_score"), 1
    ).otherwise(0).alias("loss")
)

# ============================================================
# 3. STATISTIK DARI PERSPEKTIF TIM TANDANG
# ============================================================

away_stats = matches.select(
    F.col("away_team").alias("team_name"),
    F.col("away_score").alias("goals_for"),
    F.col("home_score").alias("goals_against"),
    F.when(
        F.col("away_score") > F.col("home_score"), 1
    ).otherwise(0).alias("win"),
    F.when(
        F.col("away_score") == F.col("home_score"), 1
    ).otherwise(0).alias("draw"),
    F.when(
        F.col("away_score") < F.col("home_score"), 1
    ).otherwise(0).alias("loss")
)

# Gabungkan statistik kandang dan tandang
team_match_stats = home_stats.unionByName(away_stats)

# ============================================================
# 4. AGREGASI STATISTIK PER TIM
# ============================================================

team_aggregates = (
    team_match_stats
    .groupBy("team_name")
    .agg(
        F.count("*").alias("matches_played"),
        F.sum("win").alias("wins"),
        F.sum("draw").alias("draws"),
        F.sum("loss").alias("losses"),
        F.sum("goals_for").alias("goals_for"),
        F.sum("goals_against").alias("goals_against")
    )
    .withColumn(
        "goal_difference",
        F.col("goals_for") - F.col("goals_against")
    )
    .withColumn(
        "points",
        F.col("wins") * 3 + F.col("draws")
    )
    .withColumn(
        "win_rate",
        F.round(
            F.col("wins") / F.col("matches_played"), 4
        )
    )
    .withColumn(
        "points_per_match",
        F.round(
            F.col("points") / F.col("matches_played"), 4
        )
    )
    .withColumn(
        "avg_goals_for",
        F.round(
            F.col("goals_for") / F.col("matches_played"), 3
        )
    )
    .withColumn(
        "avg_goals_against",
        F.round(
            F.col("goals_against") / F.col("matches_played"), 3
        )
    )
)

# ============================================================
# 5. AMBIL 24 PESERTA TURNAMEN
#    PERBAIKAN UTAMA: teams.team -> team_name
# ============================================================

tournament_teams = (
    teams
    .select(
        F.trim(F.col("team")).alias("team_name"),
        F.upper(F.trim(F.col("group"))).alias("group")
    )
    .dropDuplicates(["team_name"])
)

gold_team_strength = (
    tournament_teams
    .join(
        team_aggregates,
        on="team_name",
        how="left"
    )
    .fillna({
        "matches_played": 0,
        "wins": 0,
        "draws": 0,
        "losses": 0,
        "goals_for": 0,
        "goals_against": 0,
        "goal_difference": 0,
        "points": 0,
        "win_rate": 0.0,
        "points_per_match": 0.0,
        "avg_goals_for": 0.0,
        "avg_goals_against": 0.0
    })
)

# ============================================================
# 6. VALIDASI HASIL
# ============================================================

print("Jumlah peserta:", gold_team_strength.count())
print(
    "Jumlah tim unik:",
    gold_team_strength.select("team_name").distinct().count()
)

display(
    gold_team_strength.orderBy(
        F.desc("points_per_match"),
        F.desc("goal_difference")
    )
)

# ============================================================
# 7. SIMPAN GOLD DELTA TABLE
# ============================================================

(
    gold_team_strength
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.gold.team_strength")
)

print("Berhasil menyimpan gold.team_strength")
