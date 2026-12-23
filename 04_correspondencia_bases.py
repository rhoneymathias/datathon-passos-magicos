# Databricks notebook source
# MAGIC %md
# MAGIC **Célula 1: candidatos e classificação**

# COMMAND ----------

# =====================================================================
# CÉLULA 1— PARES CANDIDATOS COM A CONTAGEM POR LADO (versão correta)
# Para cada chave (INDE arredondado, fase) contamos quantos alunos
# antigos e quantos RAs novos a dividem. Depois fazemos o JOIN.
# =====================================================================
spark.sql("""
CREATE OR REPLACE TEMP VIEW v_chaves AS
SELECT inde_r, fase_num,
       SUM(CASE WHEN lado = 'a' THEN 1 ELSE 0 END) AS n_antigo,
       SUM(CASE WHEN lado = 'n' THEN 1 ELSE 0 END) AS n_novo
FROM (SELECT inde_r, fase_num, 'a' AS lado FROM v_antiga_2022
      UNION ALL
      SELECT inde_r, fase_num, 'n' AS lado FROM v_nova_2022)
GROUP BY inde_r, fase_num
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW v_candidatos AS
SELECT a.id_antigo, n.ra, a.inde_r, a.fase_num,
       k.n_antigo, k.n_novo,
       a.ano_ingresso AS ing_antigo, n.ano_ingresso AS ing_novo,
       a.ponto_virada AS pv_antigo,  n.ponto_virada  AS pv_novo
FROM v_antiga_2022 a
JOIN v_nova_2022 n  ON a.inde_r = n.inde_r AND a.fase_num = n.fase_num
JOIN v_chaves k     ON a.inde_r = k.inde_r AND a.fase_num = k.fase_num
""")

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 2: contagens e validação**

# COMMAND ----------

# =====================================================================
# CÉLULA 2 — CONTAGENS E VALIDAÇÃO DOS PARES
# Esperado:
#   candidatos=898 | unicos=822 | ambiguos=76 (19 grupos de 2x2)
#   ids antigos sem par = 2 | RAs novos sem par = 0
#   nos únicos: ano_ingresso igual 821 de 822; ponto_virada igual 822 de 822
# =====================================================================
spark.sql("""
SELECT COUNT(*) AS candidatos,
       SUM(CASE WHEN n_antigo = 1 AND n_novo = 1 THEN 1 ELSE 0 END) AS unicos,
       SUM(CASE WHEN NOT (n_antigo = 1 AND n_novo = 1) THEN 1 ELSE 0 END) AS ambiguos,
       COUNT(DISTINCT CASE WHEN NOT (n_antigo = 1 AND n_novo = 1)
                           THEN concat(inde_r, '-', fase_num) END) AS grupos_ambiguos
FROM v_candidatos
""").show()

spark.sql("""
SELECT
  (SELECT COUNT(*) FROM v_antiga_2022 WHERE id_antigo NOT IN (SELECT id_antigo FROM v_candidatos)) AS antigos_sem_par,
  (SELECT COUNT(*) FROM v_nova_2022   WHERE ra        NOT IN (SELECT ra        FROM v_candidatos)) AS novos_sem_par
""").show()

# Conferência com campos que NÃO entraram na chave, só nos pares únicos
spark.sql("""
SELECT COUNT(*) AS pares_unicos,
  SUM(CASE WHEN ing_antigo IS NOT NULL AND ing_novo IS NOT NULL AND ing_antigo = ing_novo THEN 1 ELSE 0 END) AS ingresso_igual,
  SUM(CASE WHEN ing_antigo IS NOT NULL AND ing_novo IS NOT NULL THEN 1 ELSE 0 END) AS ingresso_comparaveis,
  SUM(CASE WHEN pv_antigo IS NOT NULL AND pv_novo IS NOT NULL AND pv_antigo = pv_novo THEN 1 ELSE 0 END) AS pv_igual,
  SUM(CASE WHEN pv_antigo IS NOT NULL AND pv_novo IS NOT NULL THEN 1 ELSE 0 END) AS pv_comparaveis
FROM v_candidatos
WHERE n_antigo = 1 AND n_novo = 1
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 3: características dos pares ambíguos**

# COMMAND ----------

# =====================================================================
# CÉLULA 3 — CARACTERÍSTICAS DOS PARES AMBÍGUOS
# Para cada par candidato dentro de um grupo ambíguo, reunimos os campos
# que NÃO entraram na chave e que vamos comparar: ano de ingresso, ponto
# de virada, pedra de 2020 e 2021 e os seis indicadores de 2022.
# Prefixo a_ = lado antigo; n_ = lado novo (RA).
# =====================================================================
T = "workspace.passos_magicos"

# Pedra padronizada (mesma regra das silvers); usada nas pedras históricas da base nova,
# que só existem no bronze (colunas pedra_20 e pedra_21 da aba 2022).
def pedra(c):
    return (f"CASE lower(translate(trim({c}), 'ÁáÃãÂâÓóÕõÉéÍíÚúÇç', 'AaAaAaOoOoEeIiUuCc')) "
            "WHEN 'quartzo' THEN 'Quartzo' WHEN 'agata' THEN 'Ágata' "
            "WHEN 'ametista' THEN 'Ametista' WHEN 'topazio' THEN 'Topázio' END")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW v_amb AS
WITH a AS (   -- aluno antigo em 2022
  SELECT id_antigo, ano_ingresso AS ing, ponto_virada AS pv, ipv, ian, iaa, ieg, ips, ida
  FROM {T}.silver_pede_antiga WHERE ano = 2022),
a20 AS (SELECT id_antigo, pedra AS p20 FROM {T}.silver_pede_antiga WHERE ano = 2020),
a21 AS (SELECT id_antigo, pedra AS p21 FROM {T}.silver_pede_antiga WHERE ano = 2021),
n AS (        -- RA novo em 2022, com as pedras históricas vindas do bronze
  SELECT s.ra, s.ano_ingresso AS ing, s.ponto_virada AS pv, s.ipv, s.ian, s.iaa, s.ieg, s.ips, s.ida,
         {pedra('b.pedra_20')} AS p20, {pedra('b.pedra_21')} AS p21
  FROM {T}.silver_pede_nova s
  JOIN {T}.bronze_pede_2022 b ON trim(b.ra) = s.ra
  WHERE s.ano = 2022)
SELECT c.id_antigo, c.ra, c.inde_r, c.fase_num,
       a.ing AS a_ing, n.ing AS n_ing, a.pv AS a_pv, n.pv AS n_pv,
       a20.p20 AS a_p20, n.p20 AS n_p20, a21.p21 AS a_p21, n.p21 AS n_p21,
       a.ipv AS a_ipv, n.ipv AS n_ipv, a.ian AS a_ian, n.ian AS n_ian,
       a.iaa AS a_iaa, n.iaa AS n_iaa, a.ieg AS a_ieg, n.ieg AS n_ieg,
       a.ips AS a_ips, n.ips AS n_ips, a.ida AS a_ida, n.ida AS n_ida
FROM v_candidatos c
JOIN a ON a.id_antigo = c.id_antigo
JOIN n ON n.ra = c.ra
LEFT JOIN a20 ON a20.id_antigo = c.id_antigo
LEFT JOIN a21 ON a21.id_antigo = c.id_antigo
WHERE NOT (c.n_antigo = 1 AND c.n_novo = 1)   -- só os pares dos grupos ambíguos
""")

# Esperado: 76 pares, 38 ids antigos, 38 RAs
spark.sql("SELECT COUNT(*) AS pares_ambiguos, COUNT(DISTINCT id_antigo) AS ids_antigos, "
          "COUNT(DISTINCT ra) AS ras FROM v_amb").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 4: a decisão, grupo a grupo**

# COMMAND ----------

# =====================================================================
# CÉLULA 4 — DESEMPATE DOS GRUPOS (são só 76 linhas, então usamos pandas)
# Em cada grupo 2x2 existem DUAS atribuições possíveis. Pontuamos as duas
# com dois critérios independentes. Só atribuímos quando os DOIS critérios
# decidem (sem empate) e apontam a MESMA atribuição; senão, 'ambigua'.
# =====================================================================
import pandas as pd
from pyspark.sql.types import StructType, StructField, StringType

amb = spark.table("v_amb").toPandas()
DISC = ["ing", "pv", "p20", "p21"]                      # campos discretos a comparar
IND  = ["ipv", "ian", "iaa", "ieg", "ips", "ida"]       # indicadores numéricos a comparar

# Critério 1: quantos campos discretos são iguais (só onde os dois lados têm valor)
def score_disc(r):
    return sum(1 for f in DISC
               if pd.notna(r["a_"+f]) and pd.notna(r["n_"+f]) and r["a_"+f] == r["n_"+f])

# Critério 2: soma das diferenças absolutas dos indicadores (menor = mais parecido)
def dist_ind(r):
    return sum(abs(r["a_"+f] - r["n_"+f]) for f in IND
               if pd.notna(r["a_"+f]) and pd.notna(r["n_"+f]))

amb["sd"] = amb.apply(score_disc, axis=1)
amb["dd"] = amb.apply(dist_ind, axis=1)

linhas, resolvidos, ambiguos = [], 0, 0
for (inde_r, fase_num), g in amb.groupby(["inde_r", "fase_num"]):
    ids = sorted(g["id_antigo"].unique()); ras = sorted(g["ra"].unique())
    assert len(ids) == 2 and len(ras) == 2, "grupo que não é 2x2: me avise"
    par = {(r.id_antigo, r.ra): (r.sd, r.dd) for r in g.itertuples()}
    # as duas atribuições possíveis
    perms = [((ids[0], ras[0]), (ids[1], ras[1])), ((ids[0], ras[1]), (ids[1], ras[0]))]
    sd = [par[p[0]][0] + par[p[1]][0] for p in perms]    # pontos discretos (maior = melhor)
    dd = [par[p[0]][1] + par[p[1]][1] for p in perms]    # distância (menor = melhor)
    melhor_sd = 0 if sd[0] > sd[1] else (1 if sd[1] > sd[0] else None)          # None = empate
    melhor_dd = 0 if dd[0] < dd[1] - 1e-9 else (1 if dd[1] < dd[0] - 1e-9 else None)
    if melhor_sd is not None and melhor_sd == melhor_dd:
        resolvidos += 1
        for (i, r_) in perms[melhor_sd]:
            linhas.append((i, r_, "desempatada"))
    else:
        ambiguos += 1
        for i in ids:
            linhas.append((i, None, "ambigua"))          # fica fora do painel individual

print("grupos desempatados:", resolvidos, "| grupos ambíguos:", ambiguos)   # esperado: 15 e 4

esquema = StructType([StructField("id_antigo", StringType(), False),
                      StructField("ra", StringType(), True),
                      StructField("confianca", StringType(), False)])
spark.createDataFrame(linhas, esquema).createOrReplaceTempView("v_desempate")

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 5: grava a tabela de correspondência**

# COMMAND ----------

# =====================================================================
# CÉLULA 5 — TABELA FINAL: UMA LINHA POR ALUNO ANTIGO DE 2022
# confianca: 'unica' (chave única), 'desempatada' (resolvida nos grupos),
#            'ambigua' (sem atribuição segura; ra nulo) ou 'sem_par' (sem candidato).
# ATENÇÃO: esta tabela liga bases de menores de idade. Fica SÓ no Databricks:
# nunca exportar, nunca subir para o GitHub.
# =====================================================================
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.corresp_antigo_ra AS
SELECT id_antigo, ra, 'unica' AS confianca
FROM v_candidatos WHERE n_antigo = 1 AND n_novo = 1
UNION ALL
SELECT id_antigo, ra, confianca FROM v_desempate
UNION ALL
SELECT id_antigo, CAST(NULL AS STRING), 'sem_par'
FROM v_antiga_2022 WHERE id_antigo NOT IN (SELECT id_antigo FROM v_candidatos)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 6: validação**

# COMMAND ----------

# =====================================================================
# CÉLULA 6 — VALIDAÇÃO DA CORRESPONDÊNCIA
# Esperado:
#   ambigua:     8 ids,  0 com ra
#   desempatada: 30 ids, 30 com ra
#   sem_par:     2 ids,  0 com ra
#   unica:       822 ids, 822 com ra
#   Totais: 862 linhas, 862 ids distintos, 852 com ra, 852 RAs distintos
#   (RAs distintos = com ra significa que nenhum RA foi usado duas vezes)
# =====================================================================
spark.sql(f"""
SELECT confianca, COUNT(*) AS ids_antigos, COUNT(ra) AS com_ra
FROM {T}.corresp_antigo_ra GROUP BY confianca ORDER BY confianca
""").show()

spark.sql(f"""
SELECT COUNT(*) AS linhas, COUNT(DISTINCT id_antigo) AS ids_distintos,
       COUNT(ra) AS com_ra, COUNT(DISTINCT ra) AS ras_distintos
FROM {T}.corresp_antigo_ra
""").show()

# COMMAND ----------

