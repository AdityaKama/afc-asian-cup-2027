# Databricks notebook source

# AFC Asian Cup Saudi Arabia 2027
# Project setup - Databricks notebook

from pyspark.sql import functions as F
from datetime import datetime, timezone

PROJECT_NAME = "AFC_Asian_Cup_2027"
N_SIMULATIONS = 10_000
RANDOM_SEED = 2027

print(f"Project       : {PROJECT_NAME}")
print(f"Simulations   : {N_SIMULATIONS:,}")
print(f"Random seed   : {RANDOM_SEED}")
print(f"Spark version : {spark.version}")

display(
    spark.createDataFrame(
        [
            ("Bronze", "Raw historical and reference data"),
            ("Silver", "Validated data and model features"),
            ("Gold", "Predictions, tournament results, probabilities"),
        ],
        ["layer", "purpose"],
    )
)
