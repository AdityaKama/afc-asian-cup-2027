# Databricks notebook source

CATALOG = "afc_asian_cup_2027"
GOLD_SCHEMA = f"{CATALOG}.gold"
SILVER_SCHEMA = f"{CATALOG}.silver"

print("=== GROUP STANDINGS ===")
display(
    spark.table(f"{GOLD_SCHEMA}.group_standings").limit(5)
)

print("=== MATCH PREDICTIONS ===")
display(
    spark.table(f"{GOLD_SCHEMA}.match_predictions").limit(5)
)

print("=== KNOCKOUT BRACKET ===")
bracket = spark.table(f"{SILVER_SCHEMA}.knockout_bracket")
print("Kolom bracket:", bracket.columns)
display(bracket)


# COMMAND ----------


CATALOG = "afc_asian_cup_2027"

tables_to_inspect = [
    f"{CATALOG}.gold.group_standings",
    f"{CATALOG}.gold.match_predictions",
    f"{CATALOG}.silver.knockout_bracket"
]

for table_name in tables_to_inspect:
    print("\n" + "=" * 70)
    print("TABLE:", table_name)

    df = spark.table(table_name)

    print("COLUMNS:", df.columns)
    print("SCHEMA:")
    df.printSchema()

    print("SAMPLE DATA:")
    df.show(5, truncate=False)


# COMMAND ----------

# ============================================================
# 06_KNOCKOUT_SIMULATION
# AFC ASIAN CUP SAUDI ARABIA 2027
# 10,000 Monte Carlo knockout simulations
# ============================================================

from pyspark.sql import functions as F
import numpy as np
import re
from functools import lru_cache

# ------------------------------------------------------------
# 1. CONFIGURATION
# ------------------------------------------------------------

CATALOG = "afc_asian_cup_2027"
GOLD_SCHEMA = f"{CATALOG}.gold"
SILVER_SCHEMA = f"{CATALOG}.silver"

N_SIMULATIONS = 10000
RANDOM_SEED = 20271027

rng = np.random.default_rng(RANDOM_SEED)

# ------------------------------------------------------------
# 2. LOAD TABLES
# ------------------------------------------------------------

standings_df = spark.table(f"{GOLD_SCHEMA}.group_standings")
strength_df = spark.table(f"{GOLD_SCHEMA}.team_strength")
bracket_df = spark.table(f"{SILVER_SCHEMA}.knockout_bracket")

# Kumpulkan data yang diperlukan ke driver.
# 240.000 baris klasemen masih relatif kecil untuk proyek ini.
standings_rows = standings_df.collect()
strength_rows = strength_df.collect()
bracket_rows = bracket_df.collect()

# ------------------------------------------------------------
# 3. VALIDATE BRACKET STRUCTURE
# ------------------------------------------------------------

bracket_rows = sorted(bracket_rows, key=lambda r: r["match_id"])

required_rounds = {
    "Round of 16",
    "Quarter-final",
    "Semi-final",
    "Final"
}

available_rounds = {r["round"] for r in bracket_rows}

assert required_rounds.issubset(available_rounds), (
    f"Babak bracket belum lengkap: {available_rounds}"
)

round16 = [
    r for r in bracket_rows
    if r["round"] == "Round of 16"
]

quarter_finals = [
    r for r in bracket_rows
    if r["round"] == "Quarter-final"
]

semi_finals = [
    r for r in bracket_rows
    if r["round"] == "Semi-final"
]

finals = [
    r for r in bracket_rows
    if r["round"] == "Final"
]

assert len(round16) == 8, "Bracket harus memiliki 8 pertandingan 16 besar."
assert len(quarter_finals) == 4, "Harus ada 4 pertandingan perempat final."
assert len(semi_finals) == 2, "Harus ada 2 pertandingan semifinal."
assert len(finals) == 1, "Harus ada 1 pertandingan final."

match_ids = [r["match_id"] for r in bracket_rows]
assert len(match_ids) == len(set(match_ids)), "match_id duplikat ditemukan."

print("Bracket tervalidasi:")
print("16 besar:", len(round16))
print("Perempat final:", len(quarter_finals))
print("Semifinal:", len(semi_finals))
print("Final:", len(finals))

# ------------------------------------------------------------
# 4. PREPARE GROUP STANDINGS BY SIMULATION
# ------------------------------------------------------------

standings_by_sim = {}

for row in standings_rows:
    sim_id = int(row["simulation_id"])

    standings_by_sim.setdefault(sim_id, []).append({
        "team_name": row["team_name"],
        "group": row["group"],
        "group_rank": int(row["group_rank"]),
        "points": int(row["points"]),
        "goal_difference": int(row["goal_difference"]),
        "goals_for": int(row["goals_for"]),
        "qualified": bool(row["qualified"]),
        "is_top_two": bool(row["is_top_two"]),
        "is_best_third": bool(row["is_best_third"])
    })

simulation_ids = sorted(standings_by_sim.keys())

assert len(simulation_ids) >= N_SIMULATIONS, (
    f"Hanya ditemukan {len(simulation_ids)} simulasi fase grup."
)

simulation_ids = simulation_ids[:N_SIMULATIONS]

# ------------------------------------------------------------
# 5. TEAM STRENGTH LOOKUP
# ------------------------------------------------------------

team_strength = {}

for row in strength_rows:
    team_strength[row["team_name"]] = {
        "avg_goals_for": float(row["avg_goals_for"] or 0.0),
        "avg_goals_against": float(row["avg_goals_against"] or 0.0),
        "matches_played": int(row["matches_played"] or 0)
    }

def expected_goals(team_a, team_b):
    """Baseline estimasi gol untuk pertandingan netral."""

    a = team_strength.get(team_a, {})
    b = team_strength.get(team_b, {})

    a_attack = a.get("avg_goals_for", 1.2)
    a_defense = a.get("avg_goals_against", 1.2)
    b_attack = b.get("avg_goals_for", 1.2)
    b_defense = b.get("avg_goals_against", 1.2)

    # Jika tidak ada riwayat pertandingan, gunakan baseline netral.
    if a.get("matches_played", 0) == 0:
        a_attack = 1.2
        a_defense = 1.2

    if b.get("matches_played", 0) == 0:
        b_attack = 1.2
        b_defense = 1.2

    lambda_a = max((a_attack + b_defense) / 2.0, 0.05)
    lambda_b = max((b_attack + a_defense) / 2.0, 0.05)

    return lambda_a, lambda_b


# ------------------------------------------------------------
# 6. ASSIGN FOUR QUALIFIED THIRD-PLACE TEAMS
# ------------------------------------------------------------

def eligible_groups_for_slot(row, slot):
    raw = row["eligible_third_groups"]

    if raw is not None and str(raw).strip():
        groups = re.findall(r"[A-F]", str(raw).upper())
    else:
        groups = re.findall(r"[A-F]", str(slot).upper())

    return sorted(set(groups))


third_slots = []

for row in round16:
    for slot_col in ["slot_1", "slot_2"]:
        slot = str(row[slot_col]).strip()

        if slot.lower() == "3rd_best":
            eligible_groups = eligible_groups_for_slot(row, slot)

            if not eligible_groups:
                raise ValueError(
                    f"Match {row['match_id']} tidak memiliki "
                    "eligible_third_groups."
                )

            third_slots.append({
                "match_id": int(row["match_id"]),
                "slot": slot,
                "eligible_groups": eligible_groups
            })

assert len(third_slots) == 4, (
    f"Seharusnya 4 slot third_best, ditemukan {len(third_slots)}."
)

# Setiap pertandingan menjadi kunci unik.
third_slot_match_ids = [s["match_id"] for s in third_slots]

assert len(set(third_slot_match_ids)) == 4, (
    "match_id untuk slot third_best harus unik."
)


def assign_third_place_teams(third_teams):
    """
    Mengembalikan mapping:
        match_id -> nama tim peringkat ketiga

    Menjamin setiap tim dipakai satu kali dan grupnya memenuhi
    eligible_third_groups pada slot pertandingan terkait.

    Catatan: ini memenuhi batasan eligibility tabel, tetapi belum
    menggantikan matriks alokasi resmi AFC untuk kombinasi grup.
    """

    if len(third_teams) != 4:
        raise ValueError(
            f"Diperlukan 4 tim peringkat ketiga, ditemukan {len(third_teams)}."
        )

    team_names = [t["team_name"] for t in third_teams]

    if len(set(team_names)) != 4:
        raise ValueError(
            "Daftar tim peringkat ketiga mengandung nama duplikat."
        )

    # Slot dengan pilihan grup paling sedikit dikerjakan terlebih dahulu.
    slots = sorted(
        third_slots,
        key=lambda s: (
            len(s["eligible_groups"]),
            s["match_id"]
        )
    )

    candidates = sorted(
        third_teams,
        key=lambda t: (
            -t["points"],
            -t["goal_difference"],
            -t["goals_for"],
            t["group"]
        )
    )

    def backtrack(index, remaining, assignment):
        if index == len(slots):
            return assignment

        slot_info = slots[index]

        for team in remaining:
            if team["group"] not in slot_info["eligible_groups"]:
                continue

            remaining_teams = [
                t for t in remaining
                if t["team_name"] != team["team_name"]
            ]

            result = backtrack(
                index + 1,
                remaining_teams,
                {
                    **assignment,
                    slot_info["match_id"]: team["team_name"]
                }
            )

            if result is not None:
                return result

        return None

    assignment = backtrack(0, candidates, {})

    if assignment is None:
        raise ValueError(
            "Tidak ditemukan alokasi yang memenuhi eligible_third_groups. "
            "Periksa kombinasi grup dan matriks bracket."
        )

    assigned_teams = list(assignment.values())

    if len(assignment) != 4 or len(set(assigned_teams)) != 4:
        raise ValueError(
            f"Alokasi third-place tidak valid: {assignment}"
        )

    return assignment


# ------------------------------------------------------------
# 7. SLOT RESOLUTION AND MATCH SIMULATION
# ------------------------------------------------------------

def simulate_match(team_a, team_b):
    """Simulasi gol waktu normal, lalu extra time jika seri."""

    lambda_a, lambda_b = expected_goals(team_a, team_b)

    score_a = int(rng.poisson(lambda_a))
    score_b = int(rng.poisson(lambda_b))

    # Jika seri setelah 90 menit, simulasikan tambahan 30 menit
    # menggunakan sepertiga laju gol per 90 menit.
    if score_a == score_b:
        score_a += int(rng.poisson(lambda_a / 3.0))
        score_b += int(rng.poisson(lambda_b / 3.0))

    # Jika masih seri, gunakan baseline adu penalti 50:50.
    # Ini asumsi sederhana, bukan model penalti terkalibrasi.
    if score_a == score_b:
        winner = team_a if rng.random() < 0.5 else team_b
    else:
        winner = team_a if score_a > score_b else team_b

    return score_a, score_b, winner

def resolve_slot(slot, group_teams, winners, match_id=None):
    slot = str(slot).strip()

    # Juara atau runner-up grup: 1A, 2B, dan seterusnya.
    match = re.fullmatch(r"([12])([A-F])", slot)

    if match:
        rank = int(match.group(1))
        group = match.group(2)

        qualified_team = next(
            (
                t["team_name"]
                for t in group_teams
                if t["group"] == group
                and t["group_rank"] == rank
            ),
            None
        )

        if qualified_team is None:
            raise ValueError(
                f"Peserta untuk slot {slot} tidak ditemukan."
            )

        return qualified_team

    # Empat slot generik harus dibedakan berdasarkan match_id.
    if slot.lower() == "3rd_best":
        if match_id is None:
            raise ValueError(
                "match_id wajib diberikan untuk slot 3rd_best."
            )

        if match_id not in third_place_assignment:
            raise ValueError(
                f"Penempatan 3rd_best untuk match {match_id} "
                f"tidak ditemukan. Mapping: {third_place_assignment}"
            )

        return third_place_assignment[match_id]

    # Pemenang pertandingan sebelumnya: W37, W44, dst.
    winner_match = re.fullmatch(r"W(\d+)", slot, flags=re.IGNORECASE)

    if winner_match:
        previous_match_id = int(winner_match.group(1))

        if previous_match_id not in winners:
            raise ValueError(
                f"Pemenang match {previous_match_id} belum tersedia."
            )

        return winners[previous_match_id]

    raise ValueError(f"Format slot tidak dikenali: {slot}")


# ------------------------------------------------------------
# 8. RUN KNOCKOUT SIMULATIONS
# ------------------------------------------------------------

knockout_results = []
tournament_results = []

for sim_number, simulation_id in enumerate(simulation_ids, start=1):

    group_teams = standings_by_sim[simulation_id]

    qualified = [t for t in group_teams if t["qualified"]]
    third_teams = [t for t in group_teams if t["is_best_third"]]

    if len(qualified) != 16:
        raise ValueError(
            f"Simulasi {simulation_id}: seharusnya 16 tim lolos, "
            f"ditemukan {len(qualified)}."
        )

    if len(third_teams) != 4:
        raise ValueError(
            f"Simulasi {simulation_id}: seharusnya 4 tim peringkat "
            f"ketiga terbaik, ditemukan {len(third_teams)}."
        )

    third_place_assignment = assign_third_place_teams(third_teams)

    assert len(third_place_assignment) == 4
    assert len(set(third_place_assignment.values())) == 4

    winners = {}
    match_winners = {}

    for row in bracket_rows:
        match_id = int(row["match_id"])

        team_a = resolve_slot(
            row["slot_1"],
            group_teams,
            winners,
            match_id=match_id
        )

        team_b = resolve_slot(
            row["slot_2"],
            group_teams,
            winners,
            match_id=match_id
        )

        if team_a == team_b:
            raise ValueError(
                f"Simulasi {simulation_id}, match {match_id}: "
                f"tim yang sama terpasang dua kali: {team_a}."
            )

        score_a, score_b, winner = simulate_match(team_a, team_b)

        winners[match_id] = winner
        match_winners[match_id] = winner

        knockout_results.append({
            "simulation_id": int(simulation_id),
            "match_id": match_id,
            "round": row["round"],
            "team_a": team_a,
            "team_b": team_b,
            "score_a": score_a,
            "score_b": score_b,
            "winner": winner
        })

    champion = winners[int(finals[0]["match_id"])]

    tournament_results.append({
        "simulation_id": int(simulation_id),
        "champion": champion
    })

    if sim_number % 1000 == 0:
        print(f"Selesai simulasi knockout: {sim_number:,}")

# ------------------------------------------------------------
# 9. SAVE GOLD TABLES
# ------------------------------------------------------------

knockout_df = spark.createDataFrame(knockout_results)

tournament_df = spark.createDataFrame(tournament_results)

(
    knockout_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.knockout_results")
)

(
    tournament_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.tournament_simulation")
)

# ------------------------------------------------------------
# 10. BUILD TEAM SUMMARY
# ------------------------------------------------------------

# Ringkasan fase grup
standings = spark.table(f"{GOLD_SCHEMA}.group_standings")
knockout = spark.table(f"{GOLD_SCHEMA}.knockout_results")

group_summary = standings.select(
    "simulation_id",
    "team_name",
    "group",
    F.col("group_rank"),
    F.col("points").alias("group_points"),
    F.col("goal_difference").alias("group_goal_difference"),
    F.col("goals_for").alias("group_goals_for"),
    "is_top_two",
    "is_best_third",
    F.col("qualified").alias("group_qualified")
)

# Catat setiap penampilan tim dalam pertandingan knockout
team_a = knockout.select(
    "simulation_id",
    F.col("team_a").alias("team_name"),
    "round"
)

team_b = knockout.select(
    "simulation_id",
    F.col("team_b").alias("team_name"),
    "round"
)

appearances = team_a.unionByName(team_b)

round_summary = appearances.groupBy(
    "simulation_id", "team_name"
).agg(
    F.max(
        F.when(F.col("round") == "Round of 16", 1).otherwise(0)
    ).alias("reached_round_of_16"),
    F.max(
        F.when(F.col("round") == "Quarter-final", 1).otherwise(0)
    ).alias("reached_quarter_final"),
    F.max(
        F.when(F.col("round") == "Semi-final", 1).otherwise(0)
    ).alias("reached_semi_final"),
    F.max(
        F.when(F.col("round") == "Final", 1).otherwise(0)
    ).alias("reached_final")
)

# Juara pada setiap simulasi
champions = (
    spark.table(f"{GOLD_SCHEMA}.tournament_simulation")
    .select(
        "simulation_id",
        F.col("champion").alias("team_name")
    )
    .withColumn("is_champion", F.lit(1))
)

# Gabungkan klasemen grup, penampilan knockout, dan juara
team_summary = (
    group_summary
    .join(round_summary, ["simulation_id", "team_name"], "left")
    .join(champions, ["simulation_id", "team_name"], "left")
    .fillna({
        "reached_round_of_16": 0,
        "reached_quarter_final": 0,
        "reached_semi_final": 0,
        "reached_final": 0,
        "is_champion": 0
    })
    .withColumn(
        "eliminated_round",
        F.when(
            (F.col("group_qualified")) &
            (F.col("reached_round_of_16") == 0),
            "Round of 16 - missing result"
        )
        .when(
            (F.col("reached_round_of_16") == 1) &
            (F.col("reached_quarter_final") == 0),
            "Round of 16"
        )
        .when(
            (F.col("reached_quarter_final") == 1) &
            (F.col("reached_semi_final") == 0),
            "Quarter-final"
        )
        .when(
            (F.col("reached_semi_final") == 1) &
            (F.col("reached_final") == 0),
            "Semi-final"
        )
        .when(
            (F.col("reached_final") == 1) &
            (F.col("is_champion") == 0),
            "Final"
        )
        .when(F.col("is_champion") == 1, "Champion")
        .otherwise("Did not qualify")
    )
)

(
    team_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.team_summary")
)

print("gold.team_summary berhasil dibuat.")
print("Total baris team_summary:", team_summary.count())

# ------------------------------------------------------------
# 11. CHAMPION PROBABILITIES
# ------------------------------------------------------------

champion_probabilities = (
    tournament_df
    .groupBy("champion")
    .agg(
        F.count("*").alias("champion_count")
    )
    .withColumn(
        "champion_probability",
        F.round(
            F.col("champion_count") / F.lit(N_SIMULATIONS),
            4
        )
    )
    .withColumn(
        "champion_probability_pct",
        F.round(F.col("champion_probability") * 100, 2)
    )
    .orderBy(F.desc("champion_probability"))
)

(
    champion_probabilities.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.champion_probabilities")
)

# ------------------------------------------------------------
# 12. VALIDATION AND OUTPUT
# ------------------------------------------------------------

print("Total simulasi:", tournament_df.count())
print("Total hasil knockout:", knockout_df.count())

assert tournament_df.count() == N_SIMULATIONS
assert knockout_df.count() == N_SIMULATIONS * len(bracket_rows)

team_summary_count = team_summary.count()
print("Total baris team_summary:", team_summary_count)
assert team_summary_count == N_SIMULATIONS * 24

missing_round16 = team_summary.filter(
    (F.col("group_qualified") == True) &
    (F.col("reached_round_of_16") == 0)
).count()

print("Tim lolos grup tanpa hasil 16 besar:", missing_round16)
assert missing_round16 == 0

print("Top 10 kandidat juara:")
display(champion_probabilities.limit(10))

print("Contoh hasil babak gugur:")
display(
    knockout_df
    .filter(F.col("simulation_id") == simulation_ids[0])
    .orderBy("match_id")
)

print("Berhasil membuat:")
print(f"{GOLD_SCHEMA}.knockout_results")
print(f"{GOLD_SCHEMA}.tournament_simulation")
print(f"{GOLD_SCHEMA}.champion_probabilities")
print(f"{GOLD_SCHEMA}.team_summary")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT simulation_id) AS total_simulations,
# MAGIC     COUNT(DISTINCT team_name) AS distinct_teams
# MAGIC FROM afc_asian_cup_2027.gold.team_summary;
# MAGIC
# MAGIC SELECT
# MAGIC     group_qualified,
# MAGIC     reached_round_of_16,
# MAGIC     COUNT(*) AS total_rows
# MAGIC FROM afc_asian_cup_2027.gold.team_summary
# MAGIC GROUP BY
# MAGIC     group_qualified,
# MAGIC     reached_round_of_16
# MAGIC ORDER BY
# MAGIC     group_qualified,
# MAGIC     reached_round_of_16;
# MAGIC
# MAGIC     SELECT
# MAGIC     simulation_id,
# MAGIC     COUNT(*) AS total_matches,
# MAGIC     COUNT(DISTINCT match_id) AS distinct_match_ids
# MAGIC FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC GROUP BY simulation_id
# MAGIC HAVING COUNT(*) <> 15
# MAGIC     OR COUNT(DISTINCT match_id) <> 15;
# MAGIC
# MAGIC     SELECT
# MAGIC     simulation_id,
# MAGIC     COUNT(*) AS champion_rows,
# MAGIC     COUNT(DISTINCT champion) AS distinct_champions
# MAGIC FROM afc_asian_cup_2027.gold.tournament_simulation
# MAGIC GROUP BY simulation_id
# MAGIC HAVING COUNT(*) <> 1
# MAGIC     OR COUNT(DISTINCT champion) <> 1;
# MAGIC
# MAGIC     SELECT
# MAGIC     SUM(champion_count) AS total_champion_count,
# MAGIC     SUM(champion_probability) AS total_probability
# MAGIC FROM afc_asian_cup_2027.gold.champion_probabilities;

# COMMAND ----------


from pyspark.sql import functions as F

CATALOG = "afc_asian_cup_2027"
GOLD = f"{CATALOG}.gold"

# 1. Distribusi probabilitas juara
champions = spark.table(
    f"{GOLD}.champion_probabilities"
)

display(
    champions
    .orderBy(F.desc("champion_probability_pct"))
)

# 2. Jumlah simulasi per tabel
tournament = spark.table(
    f"{GOLD}.tournament_simulation"
)

knockout = spark.table(
    f"{GOLD}.knockout_results"
)

print("Jumlah simulasi:", tournament.count())
print("Jumlah hasil pertandingan:", knockout.count())
print(
    "Jumlah nama juara unik:",
    tournament.select("champion").distinct().count()
)

# 3. Validasi satu juara untuk setiap simulasi
display(
    tournament
    .groupBy("simulation_id")
    .count()
    .filter(F.col("count") != 1)
)

# 4. Validasi jumlah pertandingan per simulasi
display(
    knockout
    .groupBy("simulation_id")
    .count()
    .filter(F.col("count") != 15)
)


# COMMAND ----------


from pyspark.sql import functions as F

GOLD = "afc_asian_cup_2027.gold"

tournament = spark.table(
    f"{GOLD}.tournament_simulation"
)

knockout = spark.table(
    f"{GOLD}.knockout_results"
)

standings = spark.table(
    f"{GOLD}.group_standings"
)

# A. Setiap simulasi harus menghasilkan satu juara
print("Simulasi dengan jumlah juara tidak valid:")
display(
    tournament
    .groupBy("simulation_id")
    .agg(F.count("*").alias("jumlah_juara"))
    .filter(F.col("jumlah_juara") != 1)
)

# B. Setiap simulasi harus memiliki 15 pertandingan knockout
print("Simulasi dengan jumlah pertandingan tidak valid:")
display(
    knockout
    .groupBy("simulation_id")
    .agg(F.count("*").alias("jumlah_pertandingan"))
    .filter(F.col("jumlah_pertandingan") != 15)
)

# C. Periksa apakah juara juga menang di final
finals = (
    knockout
    .filter(F.col("round") == "Final")
    .select("simulation_id", F.col("winner").alias("final_winner"))
)

champion_check = (
    tournament
    .join(finals, "simulation_id", "left")
    .filter(F.col("champion") != F.col("final_winner"))
)

print("Ketidaksesuaian juara dengan pemenang final:")
display(champion_check)

# D. Tampilkan probabilitas juara
print("Probabilitas juara:")
display(
    spark.table(f"{GOLD}.champion_probabilities")
    .orderBy(F.desc("champion_probability_pct"))
)


# COMMAND ----------

from pyspark.sql import functions as F

GOLD = "afc_asian_cup_2027.gold"

champions = spark.table(f"{GOLD}.champion_probabilities")
tournament = spark.table(f"{GOLD}.tournament_simulation")
knockout = spark.table(f"{GOLD}.knockout_results")

# 1. Total simulasi dan jumlah juara unik
print("Total simulasi:", tournament.count())
print("Jumlah juara unik:", champions.count())

# 2. Total probabilitas harus mendekati 100%
display(
    champions.agg(
        F.sum("champion_probability_pct")
        .alias("total_probability_pct")
    )
)

# 3. Jumlah pertandingan knockout per simulasi harus 15
display(
    knockout.groupBy("simulation_id")
    .agg(F.count("*").alias("match_count"))
    .filter(F.col("match_count") != 15)
)

# 4. Setiap simulasi harus memiliki tepat satu juara
display(
    tournament.groupBy("simulation_id")
    .agg(F.count("*").alias("champion_rows"))
    .filter(F.col("champion_rows") != 1)
)

# 5. Tampilkan ranking peluang juara
display(
    champions.orderBy(
        F.desc("champion_probability_pct")
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A. Pastikan jumlah baris klasemen grup
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT simulation_id) AS total_simulations
# MAGIC FROM afc_asian_cup_2027.gold.group_standings;
# MAGIC
# MAGIC -- B. Pastikan setiap simulasi memiliki 24 tim
# MAGIC SELECT simulation_id, COUNT(*) AS team_count
# MAGIC FROM afc_asian_cup_2027.gold.group_standings
# MAGIC GROUP BY simulation_id
# MAGIC HAVING COUNT(*) <> 24;
# MAGIC
# MAGIC -- C. Periksa jumlah pertandingan knockout per babak
# MAGIC SELECT
# MAGIC     round,
# MAGIC     COUNT(*) AS total_match_rows,
# MAGIC     COUNT(DISTINCT simulation_id) AS total_simulations
# MAGIC FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC GROUP BY round
# MAGIC ORDER BY round;
# MAGIC
# MAGIC -- D. Periksa jumlah hasil knockout per simulasi
# MAGIC SELECT
# MAGIC     simulation_id,
# MAGIC     COUNT(*) AS match_count
# MAGIC FROM afc_asian_cup_2027.gold.knockout_results
# MAGIC GROUP BY simulation_id
# MAGIC HAVING COUNT(*) <> 15;