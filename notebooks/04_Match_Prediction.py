# Databricks notebook source

# ============================================================
# CONFIGURATION — AFC ASIAN CUP 2027
# ============================================================

CATALOG = "afc_asian_cup_2027"

BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"
GOLD_SCHEMA = f"{CATALOG}.gold"

RAW_PATH = f"/Volumes/{CATALOG}/bronze/raw_files"
REFERENCE_PATH = f"/Volumes/{CATALOG}/bronze/reference_files"

print("CATALOG        :", CATALOG)
print("BRONZE_SCHEMA  :", BRONZE_SCHEMA)
print("SILVER_SCHEMA  :", SILVER_SCHEMA)
print("GOLD_SCHEMA    :", GOLD_SCHEMA)
print("RAW_PATH       :", RAW_PATH)
print("REFERENCE_PATH :", REFERENCE_PATH)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType
from pyspark.sql.functions import udf
import math

# ============================================================
# 1. LOAD DATA
# ============================================================

teams = spark.table(f"{CATALOG}.silver.teams")

strength = spark.table(f"{CATALOG}.gold.team_strength")

matches = spark.table(f"{CATALOG}.silver.historical_matches")

# Rata-rata gol per tim per pertandingan dari seluruh data historis
historical_average = (
    matches.agg(
        F.avg(
            (F.col("home_score") + F.col("away_score")) / 2.0
        ).alias("avg_goals")
    )
    .first()["avg_goals"]
)

# Fallback apabila data historis kosong
global_avg_goals = (
    float(historical_average)
    if historical_average is not None
    else 1.2
)

print("Rata-rata gol historis per tim:", round(global_avg_goals, 3))

# ============================================================
# 2. SIAPKAN STATISTIK TIM
# ============================================================

team_features = (
    strength
    .select(
        "team_name",
        "group",
        "matches_played",
        "avg_goals_for",
        "avg_goals_against",
        "points_per_match",
        "win_rate"
    )
    .withColumn(
        "attack_rate",
        F.when(
            F.col("matches_played") > 0,
            F.col("avg_goals_for")
        ).otherwise(F.lit(global_avg_goals))
    )
    .withColumn(
        "defense_rate",
        F.when(
            F.col("matches_played") > 0,
            F.col("avg_goals_against")
        ).otherwise(F.lit(global_avg_goals))
    )
)

# ============================================================
# 3. BENTUK 36 PASANGAN PERTANDINGAN FASE GRUP
# ============================================================

a = team_features.alias("a")
b = team_features.alias("b")

group_matchups = (
    a.join(
        b,
        (F.col("a.group") == F.col("b.group"))
        & (F.col("a.team_name") < F.col("b.team_name")),
        "inner"
    )
    .select(
        F.col("a.group").alias("group"),
        F.col("a.team_name").alias("team_a"),
        F.col("b.team_name").alias("team_b"),
        F.col("a.attack_rate").alias("a_attack"),
        F.col("a.defense_rate").alias("a_defense"),
        F.col("b.attack_rate").alias("b_attack"),
        F.col("b.defense_rate").alias("b_defense"),
        F.col("a.points_per_match").alias("a_points_per_match"),
        F.col("b.points_per_match").alias("b_points_per_match"),
        F.col("a.win_rate").alias("a_win_rate"),
        F.col("b.win_rate").alias("b_win_rate")
    )
    .withColumn(
        "expected_goals_a",
        F.greatest(
            (F.col("a_attack") + F.col("b_defense")) / 2.0,
            F.lit(0.05)
        )
    )
    .withColumn(
        "expected_goals_b",
        F.greatest(
            (F.col("b_attack") + F.col("a_defense")) / 2.0,
            F.lit(0.05)
        )
    )
)

# ============================================================
# 4. PROBABILITAS HASIL DENGAN DISTRIBUSI POISSON
# ============================================================

# Menghitung peluang menang A, seri, menang B.
# Batas skor 0-10 gol per tim; probabilitas kemudian dinormalisasi.

def poisson_outcome_probs(lambda_a, lambda_b):
    if lambda_a is None or lambda_b is None:
        return [1.0 / 3, 1.0 / 3, 1.0 / 3]

    lambda_a = max(float(lambda_a), 0.001)
    lambda_b = max(float(lambda_b), 0.001)

    max_goals = 10

    def poisson_probs(lam):
        probs = [
            math.exp(-lam) * (lam ** k) / math.factorial(k)
            for k in range(max_goals + 1)
        ]
        return probs

    probs_a = poisson_probs(lambda_a)
    probs_b = poisson_probs(lambda_b)

    p_a_win = 0.0
    p_draw = 0.0
    p_b_win = 0.0

    for score_a, prob_a in enumerate(probs_a):
        for score_b, prob_b in enumerate(probs_b):
            joint_prob = prob_a * prob_b

            if score_a > score_b:
                p_a_win += joint_prob
            elif score_a == score_b:
                p_draw += joint_prob
            else:
                p_b_win += joint_prob

    total = p_a_win + p_draw + p_b_win

    return [
        p_a_win / total,
        p_draw / total,
        p_b_win / total
    ]

poisson_probs_udf = udf(
    poisson_outcome_probs,
    ArrayType(DoubleType())
)

gold_match_predictions = (
    group_matchups
    .withColumn(
        "outcome_probabilities",
        poisson_probs_udf(
            F.col("expected_goals_a"),
            F.col("expected_goals_b")
        )
    )
    .withColumn(
        "prob_team_a_win",
        F.round(F.col("outcome_probabilities")[0], 4)
    )
    .withColumn(
        "prob_draw",
        F.round(F.col("outcome_probabilities")[1], 4)
    )
    .withColumn(
        "prob_team_b_win",
        F.round(F.col("outcome_probabilities")[2], 4)
    )
    .drop("outcome_probabilities")
    .withColumn(
        "model_type",
        F.lit("Poisson baseline")
    )
    .withColumn(
        "model_version",
        F.lit("v1")
    )
    .withColumn(
        "created_at",
        F.current_timestamp()
    )
)

# ============================================================
# 5. VALIDASI
# ============================================================

match_count = gold_match_predictions.count()

print("Jumlah pasangan pertandingan:", match_count)

assert match_count == 36, (
    f"Seharusnya terdapat 36 pasangan pertandingan grup, "
    f"tetapi ditemukan {match_count}."
)

# Probabilitas seharusnya berjumlah sekitar 1
display(
    gold_match_predictions
    .withColumn(
        "probability_sum",
        F.round(
            F.col("prob_team_a_win")
            + F.col("prob_draw")
            + F.col("prob_team_b_win"),
            4
        )
    )
    .orderBy("group", "team_a", "team_b")
)

# ============================================================
# 6. SIMPAN GOLD TABLE
# ============================================================

(
    gold_match_predictions
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.gold.match_predictions")
)

print("Berhasil menyimpan gold.match_predictions")
