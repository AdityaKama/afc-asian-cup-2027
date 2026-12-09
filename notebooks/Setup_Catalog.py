# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS afc_asian_cup_2027;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS afc_asian_cup_2027.bronze;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS afc_asian_cup_2027.silver;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS afc_asian_cup_2027.gold;
# MAGIC
# MAGIC SHOW SCHEMAS IN afc_asian_cup_2027;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC afc_asian_cup_2027.bronze.raw_files;
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC afc_asian_cup_2027.bronze.reference_files;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN afc_asian_cup_2027.bronze;

# COMMAND ----------

