# Databricks notebook source

# ============================================================
# 05_GROUP_STAGE_SIMULATION
# AFC ASIAN CUP SAUDI ARABIA 2027
# Monte Carlo: 10,000 simulations
# ============================================================

from pyspark.sql import functions as F
import numpy as np

# ------------------------------------------------------------
# 1. CONFIGURATION
# ------------------------------------------------------------

CATALOG = "afc_asian_cup_2027"
SILVER_SCHEMA = f"{CATALOG}.silver"
GOLD_SCHEMA = f"{CATALOG}.gold"

N_SIMULATIONS = 10000
RANDOM_SEED = 2027

rng = np.random.default_rng(RANDOM_SEED)

# ------------------------------------------------------------
# 2. LOAD INPUT TABLES
# ------------------------------------------------------------

teams_df = spark.table(f"{SILVER_SCHEMA}.teams")

predictions_df = spark.table(f"{GOLD_SCHEMA}.match_predictions")

teams = [
    (row["team"], row["group"])
    for row in teams_df.select("team", "group").collect()
]

prediction_rows = predictions_df.collect()

assert len(teams) == 24, (
    f"Seharusnya 24 tim, ditemukan {len(teams)}."
)

assert len(prediction_rows) == 36, (
    f"Seharusnya 36 pasangan pertandingan, ditemukan "
    f"{len(prediction_rows)}."
)

# Kelompokkan peserta berdasarkan grup
teams_by_group = {}

for team_name, group_name in teams:
    teams_by_group.setdefault(group_name, []).append(team_name)

assert set(teams_by_group.keys()) == set("ABCDEF"), (
    f"Grup tidak sesuai: {sorted(teams_by_group.keys())}"
)

assert all(
    len(group_teams) == 4
    for group_teams in teams_by_group.values()
), "Setiap grup harus memiliki empat tim."

# Pemetaan ekspektasi gol untuk setiap pasangan
match_parameters = {}

for row in prediction_rows:
    key = (row["team_a"], row["team_b"])

    match_parameters[key] = (
        float(row["expected_goals_a"]),
        float(row["expected_goals_b"])
    )

print("Tim:", len(teams))
print("Pasangan pertandingan:", len(match_parameters))
print("Simulasi:", N_SIMULATIONS)

# ------------------------------------------------------------
# 3. MONTE CARLO GROUP STAGE
# ------------------------------------------------------------

all_standings = []

for simulation_id in range(1, N_SIMULATIONS + 1):

    simulation_group_results = {}
    third_place_candidates = []

    # Simulasikan enam grup
    for group_name in sorted(teams_by_group.keys()):

        group_teams = teams_by_group[group_name]

        stats = {
            team: {
                "played": 0,
                "wins": 0,
                "draws": 0,
                "losses": 0,
                "points": 0,
                "goals_for": 0,
                "goals_against": 0
            }
            for team in group_teams
        }

        # Setiap pasangan tim bertemu satu kali
        for i in range(len(group_teams)):
            for j in range(i + 1, len(group_teams)):

                team_a = group_teams[i]
                team_b = group_teams[j]

                # Prediksi menyimpan pasangan dalam urutan alfabetis.
                # Jika urutan berbeda, tukar parameter golnya.
                if (team_a, team_b) in match_parameters:
                    lambda_a, lambda_b = match_parameters[
                        (team_a, team_b)
                    ]
                else:
                    lambda_b, lambda_a = match_parameters[
                        (team_b, team_a)
                    ]

                score_a = int(rng.poisson(max(lambda_a, 0.01)))
                score_b = int(rng.poisson(max(lambda_b, 0.01)))

                stats[team_a]["played"] += 1
                stats[team_b]["played"] += 1

                stats[team_a]["goals_for"] += score_a
                stats[team_a]["goals_against"] += score_b

                stats[team_b]["goals_for"] += score_b
                stats[team_b]["goals_against"] += score_a

                if score_a > score_b:
                    stats[team_a]["wins"] += 1
                    stats[team_a]["points"] += 3
                    stats[team_b]["losses"] += 1

                elif score_b > score_a:
                    stats[team_b]["wins"] += 1
                    stats[team_b]["points"] += 3
                    stats[team_a]["losses"] += 1

                else:
                    stats[team_a]["draws"] += 1
                    stats[team_b]["draws"] += 1
                    stats[team_a]["points"] += 1
                    stats[team_b]["points"] += 1

        # Klasemen grup: poin, selisih gol, gol memasukkan
        # Nama tim menjadi tie-breaker deterministik terakhir.
        ranked = []

        for team_name, values in stats.items():
            values["goal_difference"] = (
                values["goals_for"] - values["goals_against"]
            )

            ranked.append({
                "team_name": team_name,
                "group": group_name,
                **values
            })

        ranked.sort(
            key=lambda x: (
                -x["points"],
                -x["goal_difference"],
                -x["goals_for"],
                x["team_name"]
            )
        )

        for rank, item in enumerate(ranked, start=1):
            item["group_rank"] = rank
            item["is_top_two"] = rank <= 2
            item["is_best_third"] = False
            item["qualified"] = rank <= 2

            if rank == 3:
                third_place_candidates.append(item)

        simulation_group_results[group_name] = ranked

    # Empat peringkat ketiga terbaik dari enam grup
    # Peringkat berdasarkan poin, selisih gol, gol memasukkan.
    third_place_candidates.sort(
        key=lambda x: (
            -x["points"],
            -x["goal_difference"],
            -x["goals_for"],
            x["team_name"]
        )
    )

    best_four_thirds = {
        item["team_name"]
        for item in third_place_candidates[:4]
    }

    # Tandai tim yang lolos dan simpan klasemen semua grup
    for group_name, ranked in simulation_group_results.items():
        for item in ranked:
            item["is_best_third"] = (
                item["group_rank"] == 3
                and item["team_name"] in best_four_thirds
            )

            item["qualified"] = (
                item["is_top_two"] or item["is_best_third"]
            )

            all_standings.append({
                "simulation_id": simulation_id,
                **item
            })

    if simulation_id % 1000 == 0:
        print(f"Selesai simulasi: {simulation_id:,}")

# ------------------------------------------------------------
# 4. CREATE SPARK DATAFRAME
# ------------------------------------------------------------

standings_df = spark.createDataFrame(all_standings)

# ------------------------------------------------------------
# 5. SAVE DETAILED GOLD TABLE
# ------------------------------------------------------------

(
    standings_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.group_standings")
)

print("Tabel gold.group_standings berhasil disimpan.")

# ------------------------------------------------------------
# 6. TEAM QUALIFICATION PROBABILITIES
# ------------------------------------------------------------


qualification_summary = (
    standings_df
    .groupBy("team_name", "group")
    .agg(
        F.avg(F.col("qualified").cast("double"))
            .alias("qualification_probability"),

        F.avg(F.col("is_top_two").cast("double"))
            .alias("top_two_probability"),

        F.avg(F.col("is_best_third").cast("double"))
            .alias("best_third_probability"),

        F.avg("group_rank")
            .alias("average_group_rank"),

        F.avg("points")
            .alias("avg_group_points"),

        F.avg("goals_for")
            .alias("avg_goals_for"),

        F.avg("goals_against")
            .alias("avg_goals_against")
    )
    .withColumn(
        "qualification_probability",
        F.round(F.col("qualification_probability"), 4)
    )
    .withColumn(
        "top_two_probability",
        F.round(F.col("top_two_probability"), 4)
    )
    .withColumn(
        "best_third_probability",
        F.round(F.col("best_third_probability"), 4)
    )
    .withColumn(
        "average_group_rank",
        F.round(F.col("average_group_rank"), 3)
    )
    .withColumn(
        "avg_group_points",
        F.round(F.col("avg_group_points"), 3)
    )
    .withColumn(
        "avg_goals_for",
        F.round(F.col("avg_goals_for"), 3)
    )
    .withColumn(
        "avg_goals_against",
        F.round(F.col("avg_goals_against"), 3)
    )
)

(
    qualification_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.group_qualification_summary")
)


# ------------------------------------------------------------
# 7. VALIDATION
# ------------------------------------------------------------

print("Jumlah baris klasemen:", standings_df.count())
print("Target baris:", N_SIMULATIONS * 24)

assert standings_df.count() == N_SIMULATIONS * 24

display(
    qualification_summary.orderBy(
        F.desc("qualification_probability"),
        F.desc("top_two_probability")
    )
)
