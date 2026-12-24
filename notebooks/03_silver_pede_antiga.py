# Databricks notebook source
# MAGIC %md
# MAGIC **configuração e regras**

# COMMAND ----------

# =====================================================================
# CÉLULA 1 — CONFIGURAÇÃO E REGRAS DE LIMPEZA (base ANTIGA)
# Mesma ideia do notebook da base nova: cada função devolve um trecho
# de SQL. As funções num, sim_nao, fase_num e pedra são CÓPIAS das do
# notebook 02_silver_pede_nova (dívida técnica: depois vamos centralizar
# as funções num notebook único e chamar com %run).
# =====================================================================
T = "workspace.passos_magicos"

# Nulos tipados: no UNION ALL todas as consultas precisam ter o mesmo tipo
# em cada coluna; quando um ano não tem a informação, usamos um nulo do tipo certo.
N_INT, N_STR = "CAST(NULL AS INT)", "CAST(NULL AS STRING)"
N_BOOL, N_DBL = "CAST(NULL AS BOOLEAN)", "CAST(NULL AS DOUBLE)"

# texto -> decimal; se não der (ex.: 'D980', '#NULO!'), vira nulo
def num(c): return f"TRY_CAST({c} AS DOUBLE)"

# texto -> inteiro. Diferença para a base nova: aqui os inteiros vêm como
# texto decimal ('2.0', '-1.0'), então convertemos para DOUBLE e depois INT.
def inteiro(c): return f"CAST(TRY_CAST({c} AS DOUBLE) AS INT)"

# 'Sim'/'Não' -> verdadeiro/falso; qualquer outro valor (inclusive lixo) -> nulo
def sim_nao(c):
    return (f"CASE WHEN lower(trim({c})) = 'sim' THEN TRUE "
            f"WHEN lower(trim({c})) IN ('não','nao') THEN FALSE END")

# Fase como número. Entradas na base antiga: '8A' (2020, fase+turma), '2.0' (2021 e 2022).
# Regra: ALFA = 0; nos demais, pega os dígitos do começo. Sem dígito -> nulo.
def fase_num(c):
    return (f"CASE WHEN upper(trim({c})) = 'ALFA' THEN 0 "
            f"ELSE TRY_CAST(NULLIF(regexp_extract(upper(trim({c})), '^(FASE[ ]*)?([0-9]+)', 2), '') AS INT) END")

# Letra da turma, para a coluna de 2020 ('8A' -> 'A'): o que vem depois dos dígitos.
def turma_de_codigo(c):
    return f"NULLIF(regexp_extract(upper(trim({c})), '^[0-9]+(.*)$', 1), '')"

# Fase ideal a partir de 'Nível 3 (7o e 8o ano)' (2021) ou 'Fase 3 (7º e 8º ano)' (2022).
# ALFA = 0; senão, o número depois de FASE ou NÍVEL. O '.' em N.VEL aceita o acento.
def nivel_ideal_num(c):
    return (f"CASE WHEN upper(trim({c})) LIKE 'ALFA%' THEN 0 "
            f"ELSE TRY_CAST(NULLIF(regexp_extract(upper(trim({c})), '^(FASE|N.VEL)[ ]*([0-9]+)', 2), '') AS INT) END")

# Pedra padronizada; qualquer valor fora dos quatro nomes (inclusive lixo) -> nulo
def pedra(c):
    return (f"CASE lower(translate(trim({c}), 'ÁáÃãÂâÓóÕõÉéÍíÚúÇç', 'AaAaAaOoOoEeIiUuCc')) "
            "WHEN 'quartzo' THEN 'Quartzo' WHEN 'agata' THEN 'Ágata' "
            "WHEN 'ametista' THEN 'Ametista' WHEN 'topazio' THEN 'Topázio' END")

# COMMAND ----------

# MAGIC %md
# MAGIC **esquema único**

# COMMAND ----------

# =====================================================================
# CÉLULA 2 — ESQUEMA DA SILVER ANTIGA
# Lista e ordem das colunas que cada ano (2020, 2021, 2022) deve entregar.
# 'id_antigo' é o rótulo ALUNO-n da base antiga. ATENÇÃO: NÃO é o RA da base
# nova e NUNCA deve ser usado para juntar com ela (a ligação entre as bases
# será feita depois, por uma tabela de correspondência própria).
# =====================================================================
ORDEM = ["ano","id_antigo","fase_codigo","fase_num","turma","idade","anos_na_pm","ano_ingresso",
         "instituicao_ensino","ingressante","bolsista","indicado_bolsa","fase_ideal_num","defasagem",
         "pedra","inde","iaa","ieg","ips","ipp","ida","ipv","ian",
         "nota_mat","nota_port","nota_ing","qtd_aval","ponto_virada","fonte"]

# Monta o SELECT de um ano a partir de "coluna da silver -> expressão SQL"
def bloco(m):
    cols = ",\n       ".join(f"{m[c]} AS {c}" for c in ORDEM)
    return f"SELECT {cols}\nFROM {T}.bronze_pede_antiga"

# COMMAND ----------

# MAGIC %md
# MAGIC **de onde sai cada coluna, por ano**

# COMMAND ----------

# =====================================================================
# CÉLULA 3 — MAPEAMENTO POR ANO (largo -> longo)
# Cada dicionário diz, para um ano, de qual coluna do bronze sai cada
# coluna da silver. O que o ano não tem fica nulo (N_INT, N_STR, ...).
# =====================================================================
FONTE = "'PEDE_PASSOS_DATASET_FIAP'"

# ---- 2020: fase e turma vêm juntas em 'fase_turma_2020' (ex.: '8A') ----
m20 = {"ano": "2020", "id_antigo": "trim(nome)",
       "fase_codigo": "fase_turma_2020", "fase_num": fase_num("fase_turma_2020"),
       "turma": turma_de_codigo("fase_turma_2020"),
       "idade": inteiro("idade_aluno_2020"),        # só 2020 tem idade
       "anos_na_pm": inteiro("anos_pm_2020"),       # só 2020 tem tempo de casa
       "ano_ingresso": N_INT,
       "instituicao_ensino": "instituicao_ensino_aluno_2020",
       "ingressante": N_BOOL, "bolsista": N_BOOL, "indicado_bolsa": N_BOOL,
       "fase_ideal_num": N_INT, "defasagem": N_INT,  # 2020 não traz fase ideal nem defasagem
       "pedra": pedra("pedra_2020"), "inde": num("inde_2020"),
       "iaa": num("iaa_2020"), "ieg": num("ieg_2020"), "ips": num("ips_2020"),
       "ipp": num("ipp_2020"), "ida": num("ida_2020"), "ipv": num("ipv_2020"), "ian": num("ian_2020"),
       "nota_mat": N_DBL, "nota_port": N_DBL, "nota_ing": N_DBL, "qtd_aval": N_INT,
       "ponto_virada": sim_nao("ponto_virada_2020"), "fonte": FONTE}

# ---- 2021: fase e turma em colunas separadas; tem defasagem e sinalizador de ingressante ----
m21 = {"ano": "2021", "id_antigo": "trim(nome)",
       "fase_codigo": "fase_2021", "fase_num": fase_num("fase_2021"), "turma": "turma_2021",
       "idade": N_INT, "anos_na_pm": N_INT, "ano_ingresso": N_INT,
       "instituicao_ensino": "instituicao_ensino_aluno_2021",
       # 'Ingressante' = entrou em 2021 (verdadeiro); 'Veterano' = já estava (falso)
       "ingressante": ("CASE lower(trim(sinalizador_ingressante_2021)) "
                       "WHEN 'ingressante' THEN TRUE WHEN 'veterano' THEN FALSE END"),
       "bolsista": N_BOOL, "indicado_bolsa": N_BOOL,
       "fase_ideal_num": nivel_ideal_num("nivel_ideal_2021"),
       "defasagem": inteiro("defasagem_2021"),       # vem pronta nesta base
       "pedra": pedra("pedra_2021"), "inde": num("inde_2021"),
       "iaa": num("iaa_2021"), "ieg": num("ieg_2021"), "ips": num("ips_2021"),
       "ipp": num("ipp_2021"), "ida": num("ida_2021"), "ipv": num("ipv_2021"), "ian": num("ian_2021"),
       "nota_mat": N_DBL, "nota_port": N_DBL, "nota_ing": N_DBL, "qtd_aval": N_INT,
       "ponto_virada": sim_nao("ponto_virada_2021"), "fonte": FONTE}

# ---- 2022: tem notas por disciplina, bolsa e ano de ingresso; NÃO tem coluna de defasagem ----
m22 = {"ano": "2022", "id_antigo": "trim(nome)",
       "fase_codigo": "fase_2022", "fase_num": fase_num("fase_2022"), "turma": "turma_2022",
       "idade": N_INT, "anos_na_pm": N_INT,
       "ano_ingresso": inteiro("ano_ingresso_2022"),
       "instituicao_ensino": N_STR,                  # 2022 não tem instituição nesta base
       "ingressante": N_BOOL,
       "bolsista": sim_nao("bolsista_2022"), "indicado_bolsa": sim_nao("indicado_bolsa_2022"),
       "fase_ideal_num": nivel_ideal_num("nivel_ideal_2022"),
       # defasagem de 2022 = fase efetiva - fase ideal (fórmula do relatório PEDE;
       # validada: em 2021 bate 684 de 684 com a coluna da base)
       "defasagem": f"({fase_num('fase_2022')}) - ({nivel_ideal_num('nivel_ideal_2022')})",
       "pedra": pedra("pedra_2022"), "inde": num("inde_2022"),
       "iaa": num("iaa_2022"), "ieg": num("ieg_2022"), "ips": num("ips_2022"),
       "ipp": num("ipp_2022"), "ida": num("ida_2022"), "ipv": num("ipv_2022"), "ian": num("ian_2022"),
       "nota_mat": num("nota_mat_2022"), "nota_port": num("nota_port_2022"),
       "nota_ing": num("nota_ing_2022"), "qtd_aval": inteiro("qtd_aval_2022"),
       "ponto_virada": sim_nao("ponto_virada_2022"), "fonte": FONTE}

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 4: monta e grava**

# COMMAND ----------

# =====================================================================
# CÉLULA 4 — MONTAGEM E GRAVAÇÃO
# 1) Empilha os três anos (UNION ALL).
# 2) Mantém só quem ESTÁ no ano: a regra de presença é "fase válida"
#    (a base antiga tem uma coluna de fase por ano; vazia = não estava).
#    Isso também descarta a linha com 2020 corrompido (sem fase válida).
# 3) Marca 'fase8' (Fase 8 = universitários).
# 4) Grava silver_pede_antiga. O bronze NÃO é alterado.
# =====================================================================
sql_antiga = ("SELECT *, COALESCE(fase_num = 8, FALSE) AS fase8 FROM (\n"
              + "\nUNION ALL\n".join([bloco(m20), bloco(m21), bloco(m22)])
              + "\n) WHERE fase_num IS NOT NULL")

(spark.sql(sql_antiga).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{T}.silver_pede_antiga"))

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC **Célula 5**

# COMMAND ----------

# =====================================================================
# CÉLULA 5 — VALIDAÇÃO DA SILVER ANTIGA
# Consulta 1, por ano. Esperado:
#   ano  linhas ids inde_nulo pedra_nula fase8 defasagem_diverge idade_min idade_max
#   2020   727  727     0          0       24        0               7        20
#   2021   686  686     2          2        0        0              nulo     nulo
#   2022   862  862     0          0        0        0              nulo     nulo
# =====================================================================
spark.sql(f"""
SELECT ano,
  COUNT(*) AS linhas,
  COUNT(DISTINCT id_antigo) AS ids,
  SUM(CASE WHEN inde IS NULL THEN 1 ELSE 0 END) AS inde_nulo,
  SUM(CASE WHEN pedra IS NULL THEN 1 ELSE 0 END) AS pedra_nula,
  SUM(CASE WHEN fase8 THEN 1 ELSE 0 END) AS fase8,
  -- só compara quando existe defasagem e fase ideal (2020 não tem)
  SUM(CASE WHEN defasagem IS NOT NULL AND fase_num - fase_ideal_num <> defasagem THEN 1 ELSE 0 END) AS defasagem_diverge,
  MIN(idade) AS idade_min, MAX(idade) AS idade_max
FROM {T}.silver_pede_antiga GROUP BY ano ORDER BY ano
""").show()

# Consulta 2: fase por ano. Esperado (fase: alunos):
#  2020: 0:82, 1:172, 2:155, 3:122, 4:55, 5:54, 6:30, 7:33, 8:24
#  2021: 0:122, 1:136, 2:162, 3:115, 4:59, 5:50, 6:23, 7:19
#  2022: 0:190, 1:192, 2:155, 3:148, 4:76, 5:60, 6:18, 7:23
spark.sql(f"""
SELECT ano, fase_num, COUNT(*) AS alunos
FROM {T}.silver_pede_antiga GROUP BY ano, fase_num ORDER BY ano, fase_num
""").show(40)

# Consulta 3: totais e quantos anos cada aluno aparece.
# Esperado: 2275 linhas, 1348 alunos distintos, 2275 pares id-ano;
# alunos em 1 ano: 735; em 2 anos: 299; nos 3 anos: 314.
spark.sql(f"""
SELECT COUNT(*) AS linhas, COUNT(DISTINCT id_antigo) AS alunos,
       COUNT(DISTINCT concat(id_antigo, '-', ano)) AS pares_id_ano
FROM {T}.silver_pede_antiga
""").show()

spark.sql(f"""
SELECT n_anos, COUNT(*) AS alunos FROM (
  SELECT id_antigo, COUNT(DISTINCT ano) AS n_anos
  FROM {T}.silver_pede_antiga GROUP BY id_antigo)
GROUP BY n_anos ORDER BY n_anos
""").show()

# COMMAND ----------

