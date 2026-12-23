# Databricks notebook source
# MAGIC %md
# MAGIC Ação 6.1: três testes, sem gravar nada

# COMMAND ----------

# MAGIC %md
# MAGIC Teste A: fase por ano

# COMMAND ----------

expr_fase = """CASE WHEN upper(trim(fase)) = 'ALFA' THEN 0
     ELSE TRY_CAST(NULLIF(regexp_extract(upper(trim(fase)), '^(FASE[ ]*)?([0-9]+)', 2), '') AS INT) END"""

spark.sql(f"""
SELECT ano, fase_num, COUNT(*) AS alunos FROM (
  SELECT 2022 AS ano, {expr_fase} AS fase_num FROM workspace.passos_magicos.bronze_pede_2022
  UNION ALL SELECT 2023, {expr_fase} FROM workspace.passos_magicos.bronze_pede_2023
  UNION ALL SELECT 2024, {expr_fase} FROM workspace.passos_magicos.bronze_pede_2024)
GROUP BY ano, fase_num ORDER BY ano, fase_num
""").show(40)

# COMMAND ----------

# MAGIC %md
# MAGIC Teste B: gênero

# COMMAND ----------

expr_gen = """CASE WHEN lower(trim(genero)) IN ('menina','feminino') THEN 'F'
     WHEN lower(trim(genero)) IN ('menino','masculino') THEN 'M' END"""

spark.sql(f"""
SELECT ano, {expr_gen.replace('genero', 'g')} AS genero_padrao, COUNT(*) AS alunos FROM (
  SELECT 2022 AS ano, genero AS g FROM workspace.passos_magicos.bronze_pede_2022
  UNION ALL SELECT 2023, genero FROM workspace.passos_magicos.bronze_pede_2023
  UNION ALL SELECT 2024, genero FROM workspace.passos_magicos.bronze_pede_2024)
GROUP BY ano, genero_padrao ORDER BY ano, genero_padrao
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Teste C: a correção das datas de 2023

# COMMAND ----------

spark.sql("""
WITH d23 AS (
  SELECT ra,
    CASE
      WHEN data_de_nasc RLIKE '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
        THEN CAST(try_to_timestamp(data_de_nasc, 'M/d/yyyy') AS DATE)
      WHEN data_de_nasc RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
           AND TRY_CAST(substr(data_de_nasc, 9, 2) AS INT) <= 12
        THEN make_date(TRY_CAST(substr(data_de_nasc, 1, 4) AS INT),
                       TRY_CAST(substr(data_de_nasc, 9, 2) AS INT),
                       TRY_CAST(substr(data_de_nasc, 6, 2) AS INT))
    END AS dn_corrigida,
    CASE
      WHEN data_de_nasc RLIKE '^[0-9]{4}-' THEN TRY_CAST(substr(data_de_nasc, 1, 10) AS DATE)
      ELSE CAST(try_to_timestamp(data_de_nasc, 'M/d/yyyy') AS DATE)
    END AS dn_sem_regra
  FROM workspace.passos_magicos.bronze_pede_2023
),
d24 AS (
  SELECT ra, TRY_CAST(substr(data_de_nasc, 1, 10) AS DATE) AS dn_2024
  FROM workspace.passos_magicos.bronze_pede_2024
)
SELECT COUNT(*) AS ras_em_comum,
       SUM(CASE WHEN d23.dn_corrigida = d24.dn_2024 THEN 1 ELSE 0 END) AS batem_com_regra,
       SUM(CASE WHEN d23.dn_sem_regra = d24.dn_2024 THEN 1 ELSE 0 END) AS batem_sem_regra
FROM d23 JOIN d24 USING (ra)
""").show()