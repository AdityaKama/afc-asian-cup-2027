# Databricks notebook source
# ============================================================
# AFC ASIAN CUP 2027
# STEP 1 & 2: CONFIGURATION AND SCHEMA VERIFICATION
# ============================================================

CATALOG = "afc_asian_cup_2027"

BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"
GOLD_SCHEMA = f"{CATALOG}.gold"

RAW_PATH = f"/Volumes/{CATALOG}/bronze/raw_files"
REFERENCE_PATH = f"/Volumes/{CATALOG}/bronze/reference_files"

# Pastikan seluruh schema tersedia.
for schema_name in [
    BRONZE_SCHEMA,
    SILVER_SCHEMA,
    GOLD_SCHEMA,
]:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {schema_name}"
    )

print("Configuration loaded successfully.")
print("Catalog:", CATALOG)
print("Bronze:", BRONZE_SCHEMA)
print("Silver:", SILVER_SCHEMA)
print("Gold:", GOLD_SCHEMA)

print("\n=== AVAILABLE SCHEMAS ===")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

print("\n=== RAW FILE STORAGE ===")
display(dbutils.fs.ls(RAW_PATH))

print("\n=== REFERENCE FILE STORAGE ===")
display(dbutils.fs.ls(REFERENCE_PATH))

# COMMAND ----------

# ============================================================
# AFC ASIAN CUP 2027
# STEP 3: DOWNLOAD HISTORICAL MATCH RESULTS
# ============================================================

import urllib.request
from urllib.error import HTTPError, URLError

SOURCE_URL = (
    "https://raw.githubusercontent.com/"
    "martj42/international_results/master/results.csv"
)

RAW_FILE_PATH = f"{RAW_PATH}/historical_results.csv"

try:
    request = urllib.request.Request(
        SOURCE_URL,
        headers={
            "User-Agent": "AFC-Asian-Cup-2027-Analytics/1.0"
        },
    )

    with urllib.request.urlopen(
        request, timeout=60
    ) as response:
        csv_data = response.read()

    if not csv_data:
        raise ValueError("Dataset kosong.")

    # Decode CSV dan simpan ke Unity Catalog Volume.
    csv_text = csv_data.decode("utf-8-sig")

    dbutils.fs.put(
        RAW_FILE_PATH,
        csv_text,
        overwrite=True,
    )

    print("STATUS: DOWNLOAD BERHASIL")
    print(f"File      : {RAW_FILE_PATH}")
    print(f"Ukuran    : {len(csv_data):,} bytes")

except Exception as exc:
    print("STATUS: DOWNLOAD GAGAL")
    print(f"Error: {exc}")
    raise

# COMMAND ----------

# ============================================================
# STEP 4: VERIFY RAW FILE
# ============================================================

display(dbutils.fs.ls(RAW_PATH))

# COMMAND ----------

# ============================================================
# STEP 5: READ HISTORICAL DATA WITH SPARK
# ============================================================

raw_results = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(RAW_FILE_PATH)
)

print("Jumlah baris:", f"{raw_results.count():,}")
print("Daftar kolom:", raw_results.columns)

raw_results.printSchema()

display(raw_results.limit(10))

# COMMAND ----------


# ============================================================
# STEP 6: SAVE RAW DATA TO BRONZE
# ============================================================

BRONZE_TABLE = "afc_asian_cup_2027.bronze.historical_results"

(
    raw_results.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(BRONZE_TABLE)
)

print("Bronze table saved:", BRONZE_TABLE)

display(
    spark.sql(f"""
        SELECT *
        FROM {BRONZE_TABLE}
        LIMIT 10
    """)
)



# COMMAND ----------


# ============================================================
# LOAD REFERENCE CSV FILES
# ============================================================

RAW_PATH = "/Volumes/afc_asian_cup_2027/bronze/raw_files"

teams_raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{RAW_PATH}/teams.csv")
)

bracket_raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{RAW_PATH}/knockout_bracket.csv")
)

print("Teams columns:", teams_raw.columns)
print("Bracket columns:", bracket_raw.columns)

display(teams_raw)
display(bracket_raw)


# COMMAND ----------


# ============================================================
# SAVE REFERENCE TABLES TO BRONZE
# ============================================================

(
    teams_raw.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "afc_asian_cup_2027.bronze.teams_reference"
    )
)

(
    bracket_raw.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "afc_asian_cup_2027.bronze.knockout_bracket"
    )
)

print("Bronze reference tables saved successfully.")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from afc_asian_cup_2027.bronze.teams_reference

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from afc_asian_cup_2027.bronze.knockout_bracket

# COMMAND ----------


# ============================================================
# STEP 7: BRONZE DATA VALIDATION
# ============================================================

CATALOG = "afc_asian_cup_2027"

# Periksa tabel yang sudah tersimpan
display(spark.sql(f"SHOW TABLES IN {CATALOG}.bronze"))


from pyspark.sql import functions as F

teams_df = spark.table(
    f"{CATALOG}.bronze.teams_reference"
)
bracket_df = spark.table(
    f"{CATALOG}.bronze.knockout_bracket"
)
matches_df = spark.table(
    f"{CATALOG}.bronze.historical_results"
)

print("Jumlah tim:", teams_df.count())
print("Jumlah tim unik:", teams_df.select("team").distinct().count())
print("Jumlah baris bracket:", bracket_df.count())
print("Jumlah pertandingan historis:", f"{matches_df.count():,}")

print("Distribusi tim per grup:")
display(
    teams_df.groupBy("group")
    .count()
    .orderBy("group")
)

print("Contoh pertandingan historis:")
display(matches_df.limit(10))


