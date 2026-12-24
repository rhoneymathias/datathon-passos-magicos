# Databricks notebook source
# MAGIC %md
# MAGIC **Confirmar os tipos da silver**
# MAGIC
# MAGIC Evidência de que a tipagem está correta.

# COMMAND ----------

spark.sql("DESCRIBE TABLE workspace.passos_magicos.silver_pede_nova").show(40, truncate=False)

# COMMAND ----------

