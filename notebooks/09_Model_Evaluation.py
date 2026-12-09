# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG afc_asian_cup_2027;
# MAGIC --Sebelum membuat kode evaluasi, periksa terlebih dahulu struktur data historis
# MAGIC SELECT
# MAGIC     MIN(match_date) AS first_match_date,
# MAGIC     MAX(match_date) AS last_match_date,
# MAGIC     COUNT(*) AS total_matches,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN home_score IS NULL OR away_score IS NULL THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS missing_scores
# MAGIC FROM silver.historical_matches;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Periksa cakupan tahun
# MAGIC SELECT
# MAGIC     YEAR(match_date) AS match_year,
# MAGIC     COUNT(*) AS total_matches
# MAGIC FROM silver.historical_matches
# MAGIC WHERE home_score IS NOT NULL
# MAGIC   AND away_score IS NOT NULL
# MAGIC GROUP BY YEAR(match_date)
# MAGIC ORDER BY match_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM afc_asian_cup_2027.silver.historical_matches
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     MIN(match_date) AS first_match_date,
# MAGIC     MAX(match_date) AS last_match_date,
# MAGIC     COUNT(*) AS total_matches,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN home_score IS NULL OR away_score IS NULL THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS missing_scores
# MAGIC FROM afc_asian_cup_2027.silver.historical_matches;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     YEAR(match_date) AS match_year,
# MAGIC     COUNT(*) AS total_matches
# MAGIC FROM afc_asian_cup_2027.silver.historical_matches
# MAGIC WHERE home_score IS NOT NULL
# MAGIC   AND away_score IS NOT NULL
# MAGIC GROUP BY YEAR(match_date)
# MAGIC ORDER BY match_year;

# COMMAND ----------

# MAGIC %md
# MAGIC **Import library dan konfigurasi**

# COMMAND ----------

from collections import defaultdict
from math import exp, factorial

import numpy as np
import pandas as pd

from pyspark.sql import functions as F
from sklearn.metrics import accuracy_score, log_loss, confusion_matrix

CATALOG = "afc_asian_cup_2027"
SOURCE_TABLE = f"{CATALOG}.silver.historical_matches"
OUTPUT_TABLE = f"{CATALOG}.gold.match_predictions_test"

TEST_START = pd.Timestamp("2025-01-01")
TEST_END = pd.Timestamp("2026-01-01")  # Batas akhir tidak termasuk

print("Source:", SOURCE_TABLE)
print("Output:", OUTPUT_TABLE)
print("Test period:", TEST_START.date(), "to", (TEST_END - pd.Timedelta(days=1)).date())

# COMMAND ----------

# MAGIC %md
# MAGIC **Baca dan periksa data**

# COMMAND ----------

source_sdf = (
    spark.table(SOURCE_TABLE)
    .select(
        "match_date",
        "home_team",
        "away_team",
        "home_score",
        "away_score",
        "tournament"
    )
    .filter(
        F.col("match_date").isNotNull()
        & F.col("home_team").isNotNull()
        & F.col("away_team").isNotNull()
        & F.col("home_score").isNotNull()
        & F.col("away_score").isNotNull()
    )
)

matches = source_sdf.toPandas()

matches["match_date"] = pd.to_datetime(matches["match_date"])
matches["home_score"] = matches["home_score"].astype(int)
matches["away_score"] = matches["away_score"].astype(int)

matches = matches.sort_values(
    ["match_date", "home_team", "away_team"]
).reset_index(drop=True)

matches = matches[
    matches["home_team"] != matches["away_team"]
].copy()

print("Total valid matches:", len(matches))
print("First date:", matches["match_date"].min())
print("Last date:", matches["match_date"].max())

display(matches.head(10))

# COMMAND ----------

# MAGIC %md
# MAGIC **Baca dan periksa data**

# COMMAND ----------

source_sdf = (
    spark.table(SOURCE_TABLE)
    .select(
        "match_date",
        "home_team",
        "away_team",
        "home_score",
        "away_score",
        "tournament"
    )
    .filter(
        F.col("match_date").isNotNull()
        & F.col("home_team").isNotNull()
        & F.col("away_team").isNotNull()
        & F.col("home_score").isNotNull()
        & F.col("away_score").isNotNull()
    )
)

matches = source_sdf.toPandas()

matches["match_date"] = pd.to_datetime(matches["match_date"])
matches["home_score"] = matches["home_score"].astype(int)
matches["away_score"] = matches["away_score"].astype(int)

matches = matches.sort_values(
    ["match_date", "home_team", "away_team"]
).reset_index(drop=True)

matches = matches[
    matches["home_team"] != matches["away_team"]
].copy()

print("Total valid matches:", len(matches))
print("First date:", matches["match_date"].min())
print("Last date:", matches["match_date"].max())

display(matches.head(10))

# COMMAND ----------

# MAGIC %md
# MAGIC **Hitung baseline dan prediksi secara kronologis**

# COMMAND ----------

# Data pengembangan untuk menetapkan baseline awal.
train = matches[matches["match_date"] < TEST_START].copy()

test = matches[
    (matches["match_date"] >= TEST_START)
    & (matches["match_date"] < TEST_END)
].copy()

if train.empty or test.empty:
    raise ValueError(
        "Data pengembangan atau pengujian kosong. Periksa rentang tanggal."
    )

# Rata-rata gol kandang dan tandang dari data pengembangan.
baseline_home_goals = train["home_score"].mean()
baseline_away_goals = train["away_score"].mean()

# Rata-rata gol yang dicetak dan diterima per penampilan tim.
all_team_goals_for = (
    train["home_score"].sum() + train["away_score"].sum()
) / (2 * len(train))

all_team_goals_against = (
    train["away_score"].sum() + train["home_score"].sum()
) / (2 * len(train))

# Statistik kumulatif per tim.
stats = defaultdict(lambda: {
    "matches": 0,
    "goals_for": 0,
    "goals_against": 0
})

def poisson_pmf(k, lam):
    """Probabilitas Poisson untuk jumlah gol k."""
    lam = max(float(lam), 0.01)
    return exp(-lam) * (lam ** k) / factorial(k)

def outcome_probabilities(lambda_home, lambda_away, max_goals=10):
    """
    Menghitung probabilitas home win, draw, away win
    menggunakan distribusi Poisson independen.
    """
    home_probs = [
        poisson_pmf(k, lambda_home)
        for k in range(max_goals + 1)
    ]
    away_probs = [
        poisson_pmf(k, lambda_away)
        for k in range(max_goals + 1)
    ]

    p_home = 0.0
    p_draw = 0.0
    p_away = 0.0

    for h, ph in enumerate(home_probs):
        for a, pa in enumerate(away_probs):
            p = ph * pa

            if h > a:
                p_home += p
            elif h == a:
                p_draw += p
            else:
                p_away += p

    total = p_home + p_draw + p_away

    # Normalisasi untuk mengatasi sisa probabilitas
    # di luar rentang gol yang dihitung.
    return p_home / total, p_draw / total, p_away / total

results = []

# Prediksi hanya untuk pertandingan di periode pengujian.
# Statistik tetap diperbarui secara kronologis sepanjang data.
for match_date, date_matches in matches.groupby("match_date", sort=True):

    # Prediksi pertandingan 2025 sebelum memperbarui statistik tanggal ini.
    if TEST_START <= match_date < TEST_END:

        for row in date_matches.itertuples(index=False):
            home = row.home_team
            away = row.away_team

            hs = stats[home]
            aws = stats[away]

            # Shrinkage sederhana: tim dengan sedikit pertandingan
            # ditarik mendekati rata-rata global.
            prior_weight = 5.0

            home_for_avg = (
                hs["goals_for"] + prior_weight * all_team_goals_for
            ) / (hs["matches"] + prior_weight)

            home_against_avg = (
                hs["goals_against"] + prior_weight * all_team_goals_against
            ) / (hs["matches"] + prior_weight)

            away_for_avg = (
                aws["goals_for"] + prior_weight * all_team_goals_for
            ) / (aws["matches"] + prior_weight)

            away_against_avg = (
                aws["goals_against"] + prior_weight * all_team_goals_against
            ) / (aws["matches"] + prior_weight)

            # Kekuatan relatif serangan dan pertahanan.
            home_attack = home_for_avg / max(all_team_goals_for, 0.01)
            home_defense = home_against_avg / max(all_team_goals_against, 0.01)

            away_attack = away_for_avg / max(all_team_goals_for, 0.01)
            away_defense = away_against_avg / max(all_team_goals_against, 0.01)

            lambda_home = (
                baseline_home_goals * home_attack * away_defense
            )

            lambda_away = (
                baseline_away_goals * away_attack * home_defense
            )

            # Batasi estimasi ekstrem agar perhitungan stabil.
            lambda_home = float(np.clip(lambda_home, 0.05, 5.0))
            lambda_away = float(np.clip(lambda_away, 0.05, 5.0))

            p_home, p_draw, p_away = outcome_probabilities(
                lambda_home, lambda_away
            )

            actual_home = int(row.home_score)
            actual_away = int(row.away_score)

            if actual_home > actual_away:
                actual_result = "HOME_WIN"
            elif actual_home == actual_away:
                actual_result = "DRAW"
            else:
                actual_result = "AWAY_WIN"

            probabilities = {
                "HOME_WIN": p_home,
                "DRAW": p_draw,
                "AWAY_WIN": p_away
            }

            predicted_result = max(
                probabilities,
                key=probabilities.get
            )

            results.append({
                "match_date": match_date,
                "home_team": home,
                "away_team": away,
                "actual_home_score": actual_home,
                "actual_away_score": actual_away,
                "actual_result": actual_result,
                "prob_home_win": p_home,
                "prob_draw": p_draw,
                "prob_away_win": p_away,
                "predicted_result": predicted_result,
                "expected_goals_home": lambda_home,
                "expected_goals_away": lambda_away,
                "model_version": "poisson_rolling_v1"
            })

    # Setelah seluruh pertandingan pada tanggal ini diprediksi,
    # baru masukkan hasilnya ke statistik tim.
    for row in date_matches.itertuples(index=False):
        home = row.home_team
        away = row.away_team
        hs = int(row.home_score)
        aws = int(row.away_score)

        stats[home]["matches"] += 1
        stats[home]["goals_for"] += hs
        stats[home]["goals_against"] += aws

        stats[away]["matches"] += 1
        stats[away]["goals_for"] += aws
        stats[away]["goals_against"] += hs

print("Predictions generated:", len(results))

if not results:
    raise ValueError("Tidak ada prediksi yang dihasilkan untuk periode pengujian.")

predictions = pd.DataFrame(results)

display(predictions.head(10))

# COMMAND ----------

# MAGIC %md
# MAGIC **Simpan tabel pengujian ke Gold**

# COMMAND ----------

if predictions.empty:
    raise ValueError("Data prediksi kosong; tabel tidak akan dibuat.")

predictions["match_date"] = pd.to_datetime(predictions["match_date"]).dt.date

prediction_sdf = spark.createDataFrame(predictions)

(
    prediction_sdf.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(OUTPUT_TABLE)
)

print(f"Table saved: {OUTPUT_TABLE}")

# COMMAND ----------

# MAGIC %sql
# MAGIC --Verifikasi tabel
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_predictions,
# MAGIC     MIN(match_date) AS first_test_date,
# MAGIC     MAX(match_date) AS last_test_date,
# MAGIC     COUNT(DISTINCT home_team) AS unique_home_teams,
# MAGIC     COUNT(DISTINCT away_team) AS unique_away_teams
# MAGIC FROM afc_asian_cup_2027.gold.match_predictions_test;

# COMMAND ----------

# MAGIC %md
# MAGIC **Hitung metrik evaluasi**

# COMMAND ----------

from sklearn.metrics import (
    accuracy_score,
    log_loss,
    confusion_matrix
)

df_eval = predictions.copy()

class_names = ["HOME_WIN", "DRAW", "AWAY_WIN"]
prob_cols = [
    "prob_home_win",
    "prob_draw",
    "prob_away_win"
]

# Hapus baris dengan nilai yang tidak lengkap.
df_eval = df_eval.dropna(
    subset=["actual_result"] + prob_cols
).copy()

if df_eval.empty:
    raise ValueError("Tidak ada baris lengkap untuk evaluasi.")

y_true = df_eval["actual_result"].to_numpy()
probabilities = df_eval[prob_cols].to_numpy()
y_pred = np.array(class_names)[probabilities.argmax(axis=1)]

# Validasi probabilitas.
if (probabilities < 0).any() or (probabilities > 1).any():
    raise ValueError("Ditemukan probabilitas di luar rentang 0 sampai 1.")

if not np.allclose(probabilities.sum(axis=1), 1.0, atol=1e-6):
    raise ValueError("Jumlah probabilitas per pertandingan tidak sama dengan 1.")

# Multiclass Brier Score.
one_hot = np.column_stack([
    (y_true == label).astype(float)
    for label in class_names
])

brier_score = np.mean(
    np.sum((probabilities - one_hot) ** 2, axis=1)
)

metrics = {
    "model_version": "poisson_rolling_v1",
    "test_start": str(TEST_START.date()),
    "test_end_exclusive": str(TEST_END.date()),
    "n_matches": int(len(df_eval)),
    "accuracy": float(accuracy_score(y_true, y_pred)),
    "log_loss": float(
        log_loss(y_true, probabilities, labels=class_names)
    ),
    "multiclass_brier_score": float(brier_score)
}

display(pd.DataFrame([metrics]))

print("Confusion matrix; rows = actual, columns = predicted:")
display(pd.DataFrame(
    confusion_matrix(y_true, y_pred, labels=class_names),
    index=[f"actual_{c}" for c in class_names],
    columns=[f"predicted_{c}" for c in class_names]
))

# COMMAND ----------

# MAGIC %md
# MAGIC **Bandingkan dengan baseline sederhana**

# COMMAND ----------

# Distribusi hasil aktual pada data pengembangan.
def result_label(home_score, away_score):
    if home_score > away_score:
        return "HOME_WIN"
    if home_score == away_score:
        return "DRAW"
    return "AWAY_WIN"

train_results = train.apply(
    lambda row: result_label(row["home_score"], row["away_score"]),
    axis=1
)

baseline_distribution = (
    train_results.value_counts(normalize=True)
    .reindex(class_names, fill_value=0.0)
    .to_numpy()
)

baseline_probabilities = np.tile(
    baseline_distribution,
    (len(df_eval), 1)
)

baseline_predictions = np.array(class_names)[
    baseline_probabilities.argmax(axis=1)
]

baseline_one_hot = np.column_stack([
    (y_true == label).astype(float)
    for label in class_names
])

baseline_brier = np.mean(
    np.sum(
        (baseline_probabilities - baseline_one_hot) ** 2,
        axis=1
    )
)

comparison = pd.DataFrame([
    {
        "model": "Poisson Rolling",
        "accuracy": accuracy_score(y_true, y_pred),
        "log_loss": log_loss(
            y_true, probabilities, labels=class_names
        ),
        "brier_score": brier_score
    },
    {
        "model": "Historical Frequency Baseline",
        "accuracy": accuracy_score(y_true, baseline_predictions),
        "log_loss": log_loss(
            y_true, baseline_probabilities, labels=class_names
        ),
        "brier_score": baseline_brier
    }
])

display(comparison)

# COMMAND ----------

# MAGIC %md
# MAGIC **Periksa calibration probabilitas**

# COMMAND ----------

calibration_df = df_eval[
    ["actual_result", "prob_home_win"]
].copy()

calibration_df["actual_home_win"] = (
    calibration_df["actual_result"] == "HOME_WIN"
).astype(int)

calibration_df["probability_bin"] = pd.cut(
    calibration_df["prob_home_win"],
    bins=np.linspace(0, 1, 11),
    include_lowest=True
)

calibration = (
    calibration_df
    .groupby("probability_bin", observed=False)
    .agg(
        matches=("actual_home_win", "size"),
        mean_predicted_probability=("prob_home_win", "mean"),
        actual_home_win_rate=("actual_home_win", "mean")
    )
    .reset_index()
)

display(calibration)

# COMMAND ----------

# MAGIC %md
# MAGIC **Simpan ringkasan metrik**

# COMMAND ----------

metrics_sdf = spark.createDataFrame([
    {
        "model_version": metrics["model_version"],
        "test_start": metrics["test_start"],
        "test_end_exclusive": metrics["test_end_exclusive"],
        "n_matches": metrics["n_matches"],
        "accuracy": metrics["accuracy"],
        "log_loss": metrics["log_loss"],
        "multiclass_brier_score": metrics["multiclass_brier_score"]
    }
])

(
    metrics_sdf.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.gold.model_evaluation_metrics")
)

display(
    spark.table(f"{CATALOG}.gold.model_evaluation_metrics")
)