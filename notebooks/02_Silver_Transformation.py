# Databricks notebook source

# ============================================================
# AFC ASIAN CUP 2027
# STEP 1 : UNDERSTANDING BRONZE COLUMN NAME
# ============================================================

CATALOG = "afc_asian_cup_2027"

teams_raw = spark.table(f"{CATALOG}.bronze.teams_reference")
matches_raw = spark.table(f"{CATALOG}.bronze.historical_results")
bracket_raw = spark.table(f"{CATALOG}.bronze.knockout_bracket")

print("Kolom tim:", teams_raw.columns)
print("Kolom pertandingan:", matches_raw.columns)
print("Kolom bracket:", bracket_raw.columns)

matches_raw.printSchema()
display(matches_raw.limit(5))


# COMMAND ----------


from pyspark.sql import functions as F

# Bersihkan nama tim dan grup
teams_clean = (
    teams_raw
    .withColumn("team", F.trim(F.col("team")))
    .withColumn("group", F.upper(F.trim(F.col("group"))))
    .filter(
        F.col("team").isNotNull()
        & (F.col("team") != "")
        & F.col("group").isin("A", "B", "C", "D", "E", "F")
    )
)

# Periksa nama tim yang muncul lebih dari sekali
duplicate_teams = (
    teams_clean.groupBy("team")
    .count()
    .filter(F.col("count") > 1)
)

print("Jumlah baris setelah pembersihan:", teams_clean.count())
print("Jumlah tim unik:", teams_clean.select("team").distinct().count())
print("Nama tim duplikat:", duplicate_teams.count())

display(duplicate_teams)

# Tampilkan jumlah tim per grup
display(
    teams_clean.groupBy("group")
    .count()
    .orderBy("group")
)


# COMMAND ----------


(
    teams_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.teams")
)

display(spark.table(f"{CATALOG}.silver.teams"))


# COMMAND ----------


# ============================================================
# AFC ASIAN CUP 2027
# STEP 3 : CLEANSING HISTORICAL RESULTS TABLE
# Historical window: Last 5 years
# ============================================================



# 1. Read source data from Bronze
from pyspark.sql import functions as F
matches_raw = spark.table(f"{CATALOG}.bronze.historical_results")

# 2. Clean, validate, and filter historical matches
matches_silver = (
    matches_raw
    .select(
        F.to_date(F.col("date"), "yyyy-MM-dd").alias("match_date"),
        F.trim(F.col("home_team")).alias("home_team"),
        F.trim(F.col("away_team")).alias("away_team"),
        F.col("home_score").cast("int").alias("home_score"),
        F.col("away_score").cast("int").alias("away_score"),
        *(
            [F.col("tournament").alias("tournament")]
            if "tournament" in matches_raw.columns
            else []
        )
    )
    .filter(
        F.col("match_date").isNotNull()
        & F.col("home_team").isNotNull()
        & F.col("away_team").isNotNull()
        & (F.col("home_team") != "")
        & (F.col("away_team") != "")
        & (F.col("home_team") != F.col("away_team"))
        & F.col("home_score").isNotNull()
        & F.col("away_score").isNotNull()
        & (F.col("home_score") >= 0)
        & (F.col("away_score") >= 0)
        # Keep matches from the last 60 months only
        & (F.col("match_date") >= F.add_months(F.current_date(), -60))
        & (F.col("match_date") <= F.current_date())
    )
    .dropDuplicates([
        "match_date",
        "home_team",
        "away_team",
        "home_score",
        "away_score"
    ])
)

# 3. Validate row counts
bronze_count = matches_raw.count()
silver_count = matches_silver.count()

print(f"Bronze rows       : {bronze_count:,}")
print(f"Silver rows       : {silver_count:,}")
print(f"Rows excluded     : {bronze_count - silver_count:,}")

# 4. Validate date range
matches_silver.agg(
    F.count("*").alias("total_matches"),
    F.min("match_date").alias("earliest_match_date"),
    F.max("match_date").alias("latest_match_date")
).show(truncate=False)

# 5. Preview latest matches
display(matches_silver.orderBy(F.desc("match_date")).limit(20))


# COMMAND ----------


(
    matches_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.historical_matches")
)

print("Tabel Silver berhasil disimpan.")


# COMMAND ----------

# HISTORICAL VALIDATION

silver_matches = spark.table(f"{CATALOG}.silver.historical_matches")
silver_teams = spark.table(f"{CATALOG}.silver.teams")

assert silver_matches.count() > 0, "Data pertandingan Silver kosong."
assert silver_teams.count() == 24, "Jumlah tim seharusnya 24."

invalid_scores = silver_matches.filter(
    (F.col("home_score") < 0) | (F.col("away_score") < 0)
).count()

duplicate_matches = (
    silver_matches.groupBy(
        "match_date", "home_team", "away_team",
        "home_score", "away_score"
    )
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("Tim Silver:", silver_teams.count())
print("Pertandingan Silver:", f"{silver_matches.count():,}")
print("Skor negatif:", invalid_scores)
print("Grup pertandingan duplikat:", duplicate_matches)

assert invalid_scores == 0
assert duplicate_matches == 0

print("VALIDASI SILVER BERHASIL")


# COMMAND ----------

# ============================================================
# AFC ASIAN CUP 2027
# STEP 3 : CLEANSING KNOCKOUT BRACKET TABLE
# ============================================================


bracket_raw = spark.table(
    f"{CATALOG}.bronze.knockout_bracket"
)

print("Kolom bracket:", bracket_raw.columns)
bracket_raw.printSchema()
display(bracket_raw)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.types import StringType

bracket_silver = bracket_raw

for field in bracket_raw.schema.fields:
    if isinstance(field.dataType, StringType):
        bracket_silver = bracket_silver.withColumn(
            field.name,
            F.trim(F.col(field.name))
        )

# Hapus baris yang benar-benar identik
bracket_silver = bracket_silver.dropDuplicates()

print("Jumlah baris Bronze:", bracket_raw.count())
print("Jumlah baris Silver:", bracket_silver.count())

display(bracket_silver)


# COMMAND ----------


(
    bracket_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.knockout_bracket")
)

print("Tabel silver.knockout_bracket berhasil disimpan.")


# COMMAND ----------

#BRACKET VALIDATION

bracket_check = spark.table(
    f"{CATALOG}.silver.knockout_bracket"
)

assert bracket_check.count() > 0, "Bracket Silver kosong."

print("Jumlah pertandingan/slot bracket:", bracket_check.count())
print("Kolom:", bracket_check.columns)

display(bracket_check)
