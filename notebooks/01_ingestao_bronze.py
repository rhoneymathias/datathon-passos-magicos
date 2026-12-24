# Databricks notebook source
spark.sql("SHOW CATALOGS").show()

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.passos_magicos")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.passos_magicos.raw")

# COMMAND ----------

spark.sql("SHOW VOLUMES IN workspace.passos_magicos").show()

# COMMAND ----------

caminho_antiga = "/Volumes/workspace/passos_magicos/raw/PEDE_PASSOS_DATASET_FIAP.csv"

df_antiga = (spark.read
    .option("header", True)      # primeira linha = nomes das colunas
    .option("sep", ";")          # este arquivo usa ponto e vírgula
    .option("encoding", "UTF-8")
    .csv(caminho_antiga))        # sem inferSchema: tudo entra como texto

# COMMAND ----------

print("linhas:", df_antiga.count())
print("colunas:", len(df_antiga.columns))
print(df_antiga.columns[:10])
print(df_antiga.columns[-5:])
print([c for c in df_antiga.columns if not c.isascii()])

# COMMAND ----------

# MAGIC %md
# MAGIC Ação 3.1: confira as abas

# COMMAND ----------

# MAGIC %pip install openpyxl

# COMMAND ----------

import pandas as pd

caminho_nova = "/Volumes/workspace/passos_magicos/raw/BASE DE DADOS PEDE 2024 - DATATHON.xlsx"
print(pd.ExcelFile(caminho_nova).sheet_names)

# COMMAND ----------

abas = ["PEDE2022", "PEDE2023", "PEDE2024"]
nova = {a: pd.read_excel(caminho_nova, sheet_name=a, dtype=str) for a in abas}

for a, df in nova.items():
    print(a, df.shape)
    print("  colunas repetidas (o pandas acrescenta .1):", [c for c in df.columns if c.endswith(".1")])

# COMMAND ----------

# MAGIC %md
# MAGIC Gravar as tabelas bronze
# MAGIC Ação 4.1: defina a regra e teste, sem gravar nada

# COMMAND ----------

import re, unicodedata

def limpar_nome(nome):
    s = unicodedata.normalize("NFKD", str(nome)).encode("ascii", "ignore").decode("ascii")
    s = re.sub(r"[^a-z0-9]+", "_", s.lower().strip())
    return s.strip("_")

def padronizar(colunas):
    novos, vistos = [], {}
    for c in colunas:
        base = limpar_nome(c)
        if base in vistos:
            vistos[base] += 1
            novos.append(f"{base}_{vistos[base]}")
        else:
            vistos[base] = 0
            novos.append(base)
    return novos

origens = {
    "bronze_pede_antiga": list(df_antiga.columns),
    "bronze_pede_2022": list(nova["PEDE2022"].columns),
    "bronze_pede_2023": list(nova["PEDE2023"].columns),
    "bronze_pede_2024": list(nova["PEDE2024"].columns),
}

mapa = []
for tabela, cols in origens.items():
    novos = padronizar(cols)
    assert len(set(novos)) == len(novos), f"colisão de nomes em {tabela}"
    mudou = sum(a != b for a, b in zip(cols, novos))
    print(tabela, "| colunas:", len(cols), "| nomes alterados:", mudou)
    mapa += [(tabela, a, b) for a, b in zip(cols, novos)]

print([(a, b) for t, a, b in mapa if t == "bronze_pede_2023"][:12])

# COMMAND ----------

# MAGIC %md
# MAGIC Ação 4.2: grave as tabelas

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

def pandas_para_spark(pdf, novos_nomes):
    pdf = pdf.copy()
    pdf.columns = novos_nomes
    pdf = pdf.astype(object).where(pdf.notna(), None)
    esquema = StructType([StructField(c, StringType(), True) for c in novos_nomes])
    return spark.createDataFrame(pdf.values.tolist(), esquema)

def gravar(df, tabela, fonte):
    df = (df.withColumn("_fonte", F.lit(fonte))
            .withColumn("_ingerido_em", F.current_timestamp()))
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"workspace.passos_magicos.{tabela}"))

nome_antigo = "PEDE_PASSOS_DATASET_FIAP.csv"
nome_novo = "BASE DE DADOS PEDE 2024 - DATATHON.xlsx"

gravar(df_antiga.toDF(*padronizar(origens["bronze_pede_antiga"])),
       "bronze_pede_antiga", nome_antigo)
for aba, tabela in [("PEDE2022", "bronze_pede_2022"),
                    ("PEDE2023", "bronze_pede_2023"),
                    ("PEDE2024", "bronze_pede_2024")]:
    gravar(pandas_para_spark(nova[aba], padronizar(origens[tabela])),
           tabela, f"{nome_novo} / aba {aba}")

spark.createDataFrame(mapa, ["tabela", "coluna_original", "coluna_bronze"]) \
     .write.mode("overwrite").saveAsTable("workspace.passos_magicos.bronze_mapa_colunas")

# COMMAND ----------

# MAGIC %md
# MAGIC Ação 4.3: confira

# COMMAND ----------

for t in ["bronze_pede_antiga", "bronze_pede_2022", "bronze_pede_2023", "bronze_pede_2024", "bronze_mapa_colunas"]:
    print(t, spark.table(f"workspace.passos_magicos.{t}").count())

# COMMAND ----------

# MAGIC %md
# MAGIC Ação 5.1: reconcilie o INDE por tabela

# COMMAND ----------

spark.sql("""
SELECT 'antiga_2020' AS serie, COUNT(inde_2020) AS nao_nulos,
       COUNT(TRY_CAST(inde_2020 AS DOUBLE)) AS numericos,
       ROUND(AVG(TRY_CAST(inde_2020 AS DOUBLE)), 3) AS media
FROM workspace.passos_magicos.bronze_pede_antiga
UNION ALL
SELECT 'antiga_2021', COUNT(inde_2021), COUNT(TRY_CAST(inde_2021 AS DOUBLE)),
       ROUND(AVG(TRY_CAST(inde_2021 AS DOUBLE)), 3)
FROM workspace.passos_magicos.bronze_pede_antiga
UNION ALL
SELECT 'antiga_2022', COUNT(inde_2022), COUNT(TRY_CAST(inde_2022 AS DOUBLE)),
       ROUND(AVG(TRY_CAST(inde_2022 AS DOUBLE)), 3)
FROM workspace.passos_magicos.bronze_pede_antiga
UNION ALL
SELECT 'nova_2022', COUNT(inde_22), COUNT(TRY_CAST(inde_22 AS DOUBLE)),
       ROUND(AVG(TRY_CAST(inde_22 AS DOUBLE)), 3)
FROM workspace.passos_magicos.bronze_pede_2022
UNION ALL
SELECT 'nova_2023', COUNT(inde_2023), COUNT(TRY_CAST(inde_2023 AS DOUBLE)),
       ROUND(AVG(TRY_CAST(inde_2023 AS DOUBLE)), 3)
FROM workspace.passos_magicos.bronze_pede_2023
UNION ALL
SELECT 'nova_2024', COUNT(inde_2024), COUNT(TRY_CAST(inde_2024 AS DOUBLE)),
       ROUND(AVG(TRY_CAST(inde_2024 AS DOUBLE)), 3)
FROM workspace.passos_magicos.bronze_pede_2024
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Ação 5.2: veja esses valores estranhos da base antiga

# COMMAND ----------

spark.sql("""
SELECT 'inde_2020' AS coluna, inde_2020 AS valor
FROM workspace.passos_magicos.bronze_pede_antiga
WHERE inde_2020 IS NOT NULL AND TRY_CAST(inde_2020 AS DOUBLE) IS NULL
UNION ALL
SELECT 'inde_2021', inde_2021
FROM workspace.passos_magicos.bronze_pede_antiga
WHERE inde_2021 IS NOT NULL AND TRY_CAST(inde_2021 AS DOUBLE) IS NULL
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Ação 5.3: confira o problema das datas de 2023 e os placeholders de 2024

# COMMAND ----------

spark.sql("""
SELECT
  SUM(CASE WHEN data_de_nasc RLIKE '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$' THEN 1 ELSE 0 END) AS formato_mes_dia_ano,
  SUM(CASE WHEN data_de_nasc RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN 1 ELSE 0 END) AS formato_iso,
  SUM(CASE WHEN data_de_nasc IS NULL THEN 1 ELSE 0 END) AS nulas
FROM workspace.passos_magicos.bronze_pede_2023
""").show()

spark.sql("""
SELECT COUNT(*) AS inde_incluir
FROM workspace.passos_magicos.bronze_pede_2024
WHERE inde_2024 = 'INCLUIR'
""").show()