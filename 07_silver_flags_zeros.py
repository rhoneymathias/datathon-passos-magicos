# Databricks notebook source
# MAGIC %md
# MAGIC **Célula 1: criar as colunas**

# COMMAND ----------

from pyspark.sql import functions as F

tabela = "workspace.passos_magicos.silver_aluno_ano"
df = spark.table(tabela)

# Verdadeiro quando as três notas estão vazias
sem_notas = (F.col("nota_mat").isNull() &
             F.col("nota_port").isNull() &
             F.col("nota_ing").isNull())

df = (df
  # IAA = 0 tratado como "não respondeu" (nulo não vira flag)
  .withColumn("iaa_zero", F.coalesce(F.col("iaa") == 0, F.lit(False)))
  # Cópia tratada: o iaa original continua intacto
  .withColumn("iaa_tratado", F.when(F.col("iaa") != 0, F.col("iaa")))
  .withColumn("ieg_zero", F.coalesce(F.col("ieg") == 0, F.lit(False)))
  # 2020 e 2021 não têm notas: não dá para julgar, então fica nulo
  .withColumn("ida_zero_suspeito",
      F.when(F.col("ida").isNull() | (F.col("ida") != 0), F.lit(False))
       .when(F.col("ano") <= 2021, F.lit(None).cast("boolean"))
       .otherwise(sem_notas))
  # INDE preenchido em linha com algum dos zeros marcados
  .withColumn("inde_afetado_por_zero",
      F.col("inde").isNotNull() &
      (F.col("iaa_zero") | F.col("ieg_zero") |
       F.coalesce(F.col("ida_zero_suspeito"), F.lit(False))))
)

(df.write.mode("overwrite")
   .option("overwriteSchema", "true")   # permite as colunas novas
   .saveAsTable(tabela))

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 2: validar**

# COMMAND ----------

# Esperado: 4445 linhas (nenhuma perdida ou criada)
# iaa_zero: 2020 antiga 20 | 2021 antiga 38 | 2022 nova 39 | 2023 nova 186 | 2024 nova 20
#   (2022 antiga: sem valor esperado, são só 2 linhas)
# ida_suspeito: 2022 nova 2 | 2023 nova 0 | 2024 nova 0
# inde_afetado: 2023 pelo menos 166 | 2024 pelo menos 20
t = spark.table(tabela)
print(t.count())

(t.groupBy("ano", "base_origem")
  .agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in
         ["iaa_zero", "ida_zero_suspeito", "ieg_zero", "inde_afetado_por_zero"]])
  .orderBy("ano", "base_origem")
  .show())

# COMMAND ----------

# MAGIC %md
# MAGIC **13_silver_zeros_por_fase**

# COMMAND ----------

# Quem são os zeros de IEG e IAA: têm INDE? De qual fase?
(spark.table("workspace.passos_magicos.silver_aluno_ano")
  .filter(F.col("ieg_zero") | F.col("iaa_zero"))
  .groupBy("ano", "base_origem", "fase_num",
           F.col("inde").isNotNull().alias("tem_inde"))
  .agg(F.sum(F.col("ieg_zero").cast("int")).alias("ieg_zero"),
       F.sum(F.col("iaa_zero").cast("int")).alias("iaa_zero"))
  .orderBy("ano", "base_origem", "fase_num", "tem_inde")
  .show(100))

# Se a hipótese valer: em 2024, a maioria dos ieg_zero terá tem_inde = false

# COMMAND ----------

# MAGIC %md
# MAGIC **Diagnóstico: hipótese confirmada**
# MAGIC
# MAGIC Os 109 zeros de IEG em 2024 se dividem assim:
# MAGIC
# MAGIC ![image_1798067787728.png](./image_1798067787728.png "image_1798067787728.png")
# MAGIC
# MAGIC Os 102 sem INDE são, pela minha leitura, ausência de avaliação, não engajamento zero. Isso também mostra que o handoff errava ao dizer que os 38 tinham todos os indicadores nulos.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **14_silver_ieg_tratado**

# COMMAND ----------

# IEG = 0 sem INDE é tratado como "não avaliado" (vira nulo na cópia tratada).
# A coluna ieg original não muda.
df = spark.table(tabela)
df = df.withColumn(
    "ieg_tratado",
    F.when(~((F.col("ieg") == 0) & F.col("inde").isNull()), F.col("ieg")))

(df.write.mode("overwrite")
   .option("overwriteSchema", "true")
   .saveAsTable(tabela))

# Esperado: 4445 linhas | anuladas: 2021 = 2, 2024 = 102
t = spark.table(tabela)
print(t.count())
(t.filter((F.col("ieg") == 0) & F.col("ieg_tratado").isNull())
  .groupBy("ano").count().orderBy("ano").show())

# COMMAND ----------

