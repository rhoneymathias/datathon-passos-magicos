# Databricks notebook source
# MAGIC %md
# MAGIC **silver unificada (2020–2024)**
# MAGIC
# MAGIC **Aqui as duas bases viram uma tabela só: silver_aluno_ano, uma linha por aluno por ano.**

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 1: regras e esquema**

# COMMAND ----------

# =====================================================================
# CÉLULA 1 — ESQUEMA DA SILVER UNIFICADA
# Junta as duas silvers numa tabela só (uma linha por aluno por ano).
# Todas as partes precisam entregar exatamente estas colunas, nesta ordem.
# =====================================================================
T = "workspace.passos_magicos"

# Nulos tipados: no UNION ALL, cada coluna precisa ter o mesmo tipo nas duas partes
N_INT, N_STR = "CAST(NULL AS INT)", "CAST(NULL AS STRING)"
N_BOOL, N_DATE = "CAST(NULL AS BOOLEAN)", "CAST(NULL AS DATE)"

ORDEM = ["ano","id_aluno","origem_id","ra","id_antigo","base_origem","confianca_corresp",
         "fase_codigo","fase_num","fase8","turma","genero","ano_nasc","data_nasc","idade","anos_na_pm",
         "ano_ingresso","instituicao_ensino","ingressante","bolsista","indicado_bolsa",
         "fase_ideal_num","defasagem","pedra","inde","iaa","ieg","ips","ipp","ida","ipv","ian",
         "nota_mat","nota_port","nota_ing","qtd_aval","ponto_virada","sem_avaliacao"]

def selecionar(m):
    """Monta a lista 'expressão AS coluna' na ordem do esquema."""
    return ",\n       ".join(f"{m[c]} AS {c}" for c in ORDEM)

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 2: as duas partes da tabela**

# COMMAND ----------

# =====================================================================
# CÉLULA 2 — PARTE NOVA E PARTE ANTIGA
# Parte NOVA: todas as 3030 linhas da silver_pede_nova.
#   - 'c' = tabela de correspondência: traz o id antigo do aluno, quando ele foi ligado.
#   - 'a' = silver antiga SÓ para 2022: dela vêm o IPP de 2022 e a marca de bolsista,
#     que a base nova não tem. A junção só vale para linhas de 2022 (s.ano = 2022).
# Parte ANTIGA: linhas de 2020 e 2021, mais as de 2022 só dos alunos 'sem_par'
#   (para os demais, a linha oficial de 2022 é a da base nova; evita contar duas vezes).
# =====================================================================
m_nova = {
  "ano": "s.ano", "id_aluno": "s.ra", "origem_id": "'ra'", "ra": "s.ra",
  "id_antigo": "c.id_antigo", "base_origem": "'nova'", "confianca_corresp": "c.confianca",
  "fase_codigo": "s.fase_codigo", "fase_num": "s.fase_num", "fase8": "s.fase8", "turma": "s.turma",
  "genero": "s.genero", "ano_nasc": "s.ano_nasc", "data_nasc": "s.data_nasc", "idade": "s.idade",
  "anos_na_pm": N_INT, "ano_ingresso": "s.ano_ingresso", "instituicao_ensino": "s.instituicao_ensino",
  "ingressante": N_BOOL, "bolsista": "a.bolsista", "indicado_bolsa": "s.indicado_bolsa",
  "fase_ideal_num": "s.fase_ideal_num", "defasagem": "s.defasagem", "pedra": "s.pedra", "inde": "s.inde",
  "iaa": "s.iaa", "ieg": "s.ieg", "ips": "s.ips",
  "ipp": "COALESCE(s.ipp, a.ipp)",            # 2022: a nova não tem IPP; usa o da antiga
  "ida": "s.ida", "ipv": "s.ipv", "ian": "s.ian",
  "nota_mat": "s.nota_mat", "nota_port": "s.nota_port", "nota_ing": "s.nota_ing",
  "qtd_aval": "s.qtd_aval", "ponto_virada": "s.ponto_virada", "sem_avaliacao": "s.sem_avaliacao"}

sql_nova = f"""
SELECT {selecionar(m_nova)}
FROM {T}.silver_pede_nova s
LEFT JOIN {T}.corresp_antigo_ra c ON c.ra = s.ra
LEFT JOIN {T}.silver_pede_antiga a ON a.id_antigo = c.id_antigo AND a.ano = 2022 AND s.ano = 2022
"""

m_antiga = {
  "ano": "a.ano",
  # sem RA, o identificador é 'ANT-' + rótulo antigo (o prefixo evita confundir com um RA)
  "id_aluno": "COALESCE(c.ra, concat('ANT-', a.id_antigo))",
  "origem_id": "CASE WHEN c.ra IS NOT NULL THEN 'ra_via_correspondencia' ELSE 'id_antigo' END",
  "ra": "c.ra", "id_antigo": "a.id_antigo", "base_origem": "'antiga'",
  # quem não estava em 2022 não tem como ser ligado: 'fora_de_2022'
  "confianca_corresp": "COALESCE(c.confianca, 'fora_de_2022')",
  "fase_codigo": "a.fase_codigo", "fase_num": "a.fase_num", "fase8": "a.fase8", "turma": "a.turma",
  "genero": N_STR, "ano_nasc": N_INT, "data_nasc": N_DATE,     # preenchidos depois, por id_aluno
  "idade": "a.idade", "anos_na_pm": "a.anos_na_pm", "ano_ingresso": "a.ano_ingresso",
  "instituicao_ensino": "a.instituicao_ensino", "ingressante": "a.ingressante",
  "bolsista": "a.bolsista", "indicado_bolsa": "a.indicado_bolsa",
  "fase_ideal_num": "a.fase_ideal_num", "defasagem": "a.defasagem", "pedra": "a.pedra", "inde": "a.inde",
  "iaa": "a.iaa", "ieg": "a.ieg", "ips": "a.ips", "ipp": "a.ipp", "ida": "a.ida", "ipv": "a.ipv", "ian": "a.ian",
  "nota_mat": "a.nota_mat", "nota_port": "a.nota_port", "nota_ing": "a.nota_ing",
  "qtd_aval": "a.qtd_aval", "ponto_virada": "a.ponto_virada", "sem_avaliacao": "FALSE"}

sql_antiga = f"""
SELECT {selecionar(m_antiga)}
FROM {T}.silver_pede_antiga a
LEFT JOIN {T}.corresp_antigo_ra c ON c.id_antigo = a.id_antigo
WHERE a.ano IN (2020, 2021) OR (a.ano = 2022 AND c.confianca = 'sem_par')
"""

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 3: monta, preenche atributos fixos e grava**

# COMMAND ----------

# =====================================================================
# CÉLULA 3 — UNIÃO, ATRIBUTOS FIXOS DA PESSOA E GRAVAÇÃO
# 1) Empilha as duas partes.
# 2) Gênero, ano de nascimento e data de nascimento são características da PESSOA:
#    se qualquer ano do mesmo id_aluno tiver o valor, ele vale para todas as linhas dele
#    (first_value com TRUE ignora nulos; a janela cobre o aluno inteiro, ordenado por ano).
#    Efeito: as linhas antigas de alunos ligados ganham gênero e nascimento.
# 3) Grava silver_aluno_ano (CREATE OR REPLACE = notebook reexecutável).
# =====================================================================
spark.sql(f"CREATE OR REPLACE TEMP VIEW v_uni AS {sql_nova} UNION ALL {sql_antiga}")

spark.sql(f"""
CREATE OR REPLACE TABLE {T}.silver_aluno_ano AS
SELECT * EXCEPT (genero, ano_nasc, data_nasc),
  COALESCE(genero,   first_value(genero,   TRUE) OVER w) AS genero,
  COALESCE(ano_nasc, first_value(ano_nasc, TRUE) OVER w) AS ano_nasc,
  COALESCE(data_nasc, first_value(data_nasc, TRUE) OVER w) AS data_nasc
FROM v_uni
WINDOW w AS (PARTITION BY id_aluno ORDER BY ano
             ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC **Célula 4: validar**

# COMMAND ----------

# =====================================================================
# CÉLULA 4 — VALIDAÇÃO DA SILVER UNIFICADA
# Esperado:
#  A) linhas por ano e base: 2020 antiga 727 | 2021 antiga 686 | 2022 antiga 2 | 2022 nova 860
#                            2023 nova 1014 | 2024 nova 1156  (total 4445)
#  B) linhas 4445 | alunos 2149 | só base antiga (prefixo ANT-) 488 | com RA 1661 | pares aluno-ano 4445
#  C) alunos por nº de anos: 1 ano 974 | 2 anos 553 | 3 anos 308 | 4 anos 129 | 5 anos 185
#  D) # Linhas antigas por confiança (esperado): unica 757 | desempatada 25 | fora_de_2022 629 | sem_par 4
# sem_par = 2 alunos, com 2 linhas em 2022 e 2 em 2021 (o rótulo é por aluno).
# A expectativa anterior (631 / 2) contava só as linhas de 2022.
#  E) gênero nulo 633 | IPP de 2022 preenchido nas linhas da base nova: 852
# =====================================================================
spark.sql(f"""SELECT ano, base_origem, COUNT(*) AS linhas
              FROM {T}.silver_aluno_ano GROUP BY ano, base_origem ORDER BY ano, base_origem""").show()

spark.sql(f"""
SELECT COUNT(*) AS linhas, COUNT(DISTINCT id_aluno) AS alunos,
  COUNT(DISTINCT CASE WHEN id_aluno LIKE 'ANT-%' THEN id_aluno END) AS alunos_so_base_antiga,
  COUNT(DISTINCT CASE WHEN id_aluno NOT LIKE 'ANT-%' THEN id_aluno END) AS alunos_com_ra,
  COUNT(DISTINCT concat(id_aluno, '-', ano)) AS pares_aluno_ano
FROM {T}.silver_aluno_ano""").show()

spark.sql(f"""
SELECT n_anos, COUNT(*) AS alunos FROM (
  SELECT id_aluno, COUNT(DISTINCT ano) AS n_anos FROM {T}.silver_aluno_ano GROUP BY id_aluno)
GROUP BY n_anos ORDER BY n_anos""").show()

spark.sql(f"""SELECT confianca_corresp, COUNT(*) AS linhas FROM {T}.silver_aluno_ano
              WHERE base_origem = 'antiga' GROUP BY confianca_corresp ORDER BY confianca_corresp""").show()

spark.sql(f"""
SELECT SUM(CASE WHEN genero IS NULL THEN 1 ELSE 0 END) AS genero_nulo,
       SUM(CASE WHEN ano = 2022 AND base_origem = 'nova' AND ipp IS NOT NULL THEN 1 ELSE 0 END) AS ipp_2022_preenchido
FROM {T}.silver_aluno_ano""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **O que isso diz sobre a história de 5 anos**
# MAGIC
# MAGIC 185 alunos aparecem nos cinco anos. Estudos de trajetória usam os alunos presentes nos anos comparados, e cada análise informa o seu n. Trajetórias longas têm viés de sobrevivência.

# COMMAND ----------

from pyspark.sql import functions as F

t = spark.table("workspace.passos_magicos.silver_aluno_ano")

# 1) Em que anos estão as linhas sem_par?
sem_par = t.filter(F.col("confianca_corresp") == "sem_par")
(sem_par.groupBy("ano", "base_origem")
        .agg(F.count("*").alias("linhas"),
             F.countDistinct("id_aluno").alias("alunos"))
        .orderBy("ano")
        .show())

# 2) Algum aluno marcado como fora_de_2022 tem linha em 2022? (não deveria)
ids_fora = t.filter(F.col("confianca_corresp") == "fora_de_2022").select("id_aluno").distinct()
ids_2022 = t.filter(F.col("ano") == 2022).select("id_aluno").distinct()
print("fora_de_2022 com linha em 2022:", ids_fora.join(ids_2022, "id_aluno").count())

# COMMAND ----------

# Alunos distintos entre todas as linhas sem_par (esperado: 2)
print(sem_par.select("id_aluno").distinct().count())

# COMMAND ----------

# Junta, para cada aluno, o conjunto de anos em que ele aparece
anos = (spark.table("workspace.passos_magicos.silver_aluno_ano")
        .groupBy("id_aluno")
        .agg(F.collect_set("ano").alias("anos")))

# Conta quem tem TODOS os anos de cada período
for nome, periodo in [("2022-2024", [2022, 2023, 2024]),
                      ("2020-2022", [2020, 2021, 2022]),
                      ("2020-2024", [2020, 2021, 2022, 2023, 2024])]:
    filtro = F.lit(True)
    for ano in periodo:
        filtro = filtro & F.array_contains("anos", ano)
    print(nome, anos.filter(filtro).count())

# Esperado: 2022-2024 = 468 | 2020-2022 = 314 | 2020-2024 = 185

# COMMAND ----------

