# Databricks notebook source
# MAGIC %md
# MAGIC Ação 7.1
# MAGIC **Célula 1: regras de limpeza (só define funções, não imprime nada)**

# COMMAND ----------

# =====================================================================
# CÉLULA 1 — CONFIGURAÇÃO E REGRAS DE LIMPEZA
# Objetivo: definir, em um só lugar, as regras que transformam texto
# "sujo" do bronze em valores limpos e tipados para a silver.
# Esta célula só cria funções e variáveis; não lê nem grava nada.
# =====================================================================

# Catálogo e esquema onde estão as tabelas bronze e onde a silver será gravada
T = "workspace.passos_magicos"

# --- Conversores de tipo ---------------------------------------------
# Cada função devolve um TRECHO DE SQL (texto) que será colado na consulta.
# TRY_CAST tenta converter; se o valor não for conversível (ex.: 'INCLUIR',
# 'D980', '#NULO!'), devolve NULO em vez de derrubar o notebook.
def num(c):     return f"TRY_CAST({c} AS DOUBLE)"   # texto -> número decimal
def inteiro(c): return f"TRY_CAST({c} AS INT)"      # texto -> número inteiro

# Converte 'Sim'/'Não' em verdadeiro/falso; qualquer outra coisa vira nulo.
# (Só o ano de 2022 tem esses campos preenchidos.)
def sim_nao(c):
    return (f"CASE WHEN lower(trim({c})) = 'sim' THEN TRUE "
            f"WHEN lower(trim({c})) IN ('não','nao') THEN FALSE END")

# --- Regra de FASE (provada no teste A) -------------------------------
# Formatos de entrada: 2022 = '3'; 2023 = 'FASE 3' ou 'ALFA'; 2024 = '7E' ou 'ALFA'.
# Regra: ALFA vale 0; nos demais, pega os dígitos do começo (ignorando 'FASE'
# e a letra da turma). Se não achar dígito, vira nulo.
def fase_num(c):
    return (f"CASE WHEN upper(trim({c})) = 'ALFA' THEN 0 "
            f"ELSE TRY_CAST(NULLIF(regexp_extract(upper(trim({c})), '^(FASE[ ]*)?([0-9]+)', 2), '') AS INT) END")

# --- Regra de FASE IDEAL ----------------------------------------------
# Formato de entrada: 'Fase 3 (7º e 8º ano)', 'ALFA (1° e 2° ano)'.
# Regra: começa com ALFA vale 0; senão, pega o número depois de 'FASE'.
def fase_ideal_num(c):
    return (f"CASE WHEN upper(trim({c})) LIKE 'ALFA%' THEN 0 "
            f"ELSE TRY_CAST(NULLIF(regexp_extract(upper(trim({c})), '^FASE[ ]*([0-9]+)', 1), '') AS INT) END")

# --- Regra de GÊNERO (provada no teste B) -----------------------------
# 2022 usa Menina/Menino; 2023 e 2024 usam Feminino/Masculino.
# Padroniza tudo para 'F' e 'M'.
def genero(c):
    return (f"CASE WHEN lower(trim({c})) IN ('menina','feminino') THEN 'F' "
            f"WHEN lower(trim({c})) IN ('menino','masculino') THEN 'M' END")

# --- Regra de PEDRA ---------------------------------------------------
# Problemas: 'Ágata' (2022) x 'Agata' (2023/2024); 'INCLUIR' (38 casos em 2024).
# translate() tira os acentos; o CASE devolve a grafia oficial. Qualquer valor
# fora dos quatro nomes (incluindo 'INCLUIR') cai no ELSE implícito e vira nulo.
# As duas listas do translate têm o mesmo tamanho (18 caracteres), letra a letra.
def pedra(c):
    return (f"CASE lower(translate(trim({c}), 'ÁáÃãÂâÓóÕõÉéÍíÚúÇç', 'AaAaAaOoOoEeIiUuCc')) "
            "WHEN 'quartzo' THEN 'Quartzo' WHEN 'agata' THEN 'Ágata' "
            "WHEN 'ametista' THEN 'Ametista' WHEN 'topazio' THEN 'Topázio' END")

# --- Regra de DATA DE NASCIMENTO de 2023 (provada no teste C) ---------
# A aba 2023 mistura dois formatos por causa do Excel:
#  (1) texto 'mês/dia/ano' (ex.: 6/17/2015)  -> ler como M/d/yyyy;
#  (2) data de verdade em formato ISO (ex.: 2015-12-03) mas com DIA E MÊS
#      TROCADOS -> reconstruir a data trocando de volta (make_date recebe
#      ano, mês, dia; passamos como "mês" o dia que veio e vice-versa).
# A troca só é possível se o "dia" que veio for <= 12 (senão não seria mês).
# O comentário abaixo está FORA do texto SQL de propósito.
DN23 = """CASE
  WHEN data_de_nasc RLIKE '^[0-9][0-9]?/[0-9][0-9]?/[0-9][0-9][0-9][0-9]$'
    THEN CAST(try_to_timestamp(data_de_nasc, 'M/d/yyyy') AS DATE)
  WHEN data_de_nasc RLIKE '^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
       AND TRY_CAST(substr(data_de_nasc, 9, 2) AS INT) <= 12
    THEN make_date(TRY_CAST(substr(data_de_nasc, 1, 4) AS INT),
                   TRY_CAST(substr(data_de_nasc, 9, 2) AS INT),
                   TRY_CAST(substr(data_de_nasc, 6, 2) AS INT))
END"""

# --- Regra de IDADE de 2023 -------------------------------------------
# Em 399 linhas o Excel guardou a idade como data '1900-01-DD' (ex.: 1900-01-08
# significa 8 anos). Se o texto tem esse formato, a idade é o número do dia (DD);
# nos demais casos, converte o texto direto para inteiro.
IDADE23 = ("CASE WHEN idade RLIKE '^1900-01-[0-9][0-9]' THEN TRY_CAST(substr(idade, 9, 2) AS INT) "
           "ELSE TRY_CAST(idade AS INT) END")

# --- Data de nascimento de 2024 ---------------------------------------
# 2024 vem correto como 'aaaa-mm-dd hh:mm:ss'; pegamos os 10 primeiros caracteres.
DN24 = "TRY_CAST(substr(data_de_nasc, 1, 10) AS DATE)"

# COMMAND ----------

# MAGIC %md
# MAGIC - Um dicionário por ano (m22, m23, m24) diz de qual coluna do bronze sai cada coluna da silver. Se a Passos mudar um nome no ano que vem, você mexe numa linha.
# MAGIC
# MAGIC - Todas as conversões usam TRY_CAST: valor que não vira número vira nulo, em vez de derrubar o notebook.
# MAGIC mode("overwrite") mantém o notebook reexecutável.
# MAGIC
# MAGIC - Nada do bronze é alterado.

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 2: esquema único da silver**

# COMMAND ----------

# =====================================================================
# CÉLULA 2 — ESQUEMA ÚNICO DA SILVER
# As três abas têm colunas parecidas, mas com nomes diferentes. Aqui
# definimos a lista (e a ORDEM) das colunas da silver: todas as abas
# precisam entregar exatamente estas colunas, nesta ordem, para que o
# UNION ALL funcione.
# =====================================================================
ORDEM = ["ano","ra","fase_codigo","fase_num","turma","genero","ano_nasc","data_nasc","idade",
         "ano_ingresso","instituicao_ensino","fase_ideal_num","defasagem","pedra","inde",
         "iaa","ieg","ips","ipp","ida","ipv","ian","nota_mat","nota_port","nota_ing",
         "qtd_aval","ponto_virada","indicado_bolsa","sem_avaliacao","fonte_aba"]

# Monta o SELECT de uma aba a partir de um dicionário "coluna da silver -> expressão SQL".
# Resultado: SELECT <expressão> AS <coluna>, ... FROM <tabela bronze>
def bloco(tabela, m):
    cols = ",\n       ".join(f"{m[c]} AS {c}" for c in ORDEM)
    return f"SELECT {cols}\nFROM {T}.{tabela}"

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 3: de onde sai cada coluna, por ano**

# COMMAND ----------

# =====================================================================
# CÉLULA 3 — MAPEAMENTO: DE ONDE SAI CADA COLUNA EM CADA ANO
# 'comum' reúne o que tem a mesma origem nas três abas. Depois, um
# dicionário por ano acrescenta o que muda (nomes de coluna diferentes,
# colunas que só existem em alguns anos).
# Se a Passos mudar um nome de coluna, só uma linha deste bloco precisa mudar.
# =====================================================================
comum = {
    "ra": "trim(ra)",                              # identificador do aluno (sem espaços nas pontas)
    "fase_codigo": "fase",                         # texto ORIGINAL da fase, guardado sem alteração
    "fase_num": fase_num("fase"),                  # fase como número (regra do teste A)
    "turma": "turma",
    "genero": genero("genero"),                    # F/M (regra do teste B)
    "ano_ingresso": inteiro("ano_ingresso"),
    "instituicao_ensino": "instituicao_de_ensino", # mantido como texto original
    "fase_ideal_num": fase_ideal_num("fase_ideal"),
    "iaa": num("iaa"), "ieg": num("ieg"), "ips": num("ips"), "ida": num("ida"),
    "ipv": num("ipv"), "ian": num("ian"),          # indicadores como número decimal
    "qtd_aval": inteiro("no_av"),                  # 'Nº Av' virou 'no_av' na padronização do bronze
    "ponto_virada": sim_nao("atingiu_pv"),         # só 2022 tem dado
    "indicado_bolsa": sim_nao("indicado"),         # só 2022 tem dado
}

# ---- 2022: nomes próprios; NÃO tem IPP nem data de nascimento completa ----
m22 = {**comum, "ano": "2022", "fonte_aba": "'PEDE2022'",
       "ano_nasc": inteiro("ano_nasc"),            # 2022 traz só o ANO de nascimento
       "data_nasc": "CAST(NULL AS DATE)",          # sem data completa: nulo
       "idade": inteiro("idade_22"),
       "defasagem": inteiro("defas"),
       "pedra": pedra("pedra_22"),
       "inde": num("inde_22"),
       # sem_avaliacao: verdadeiro quando o INDE veio como 'INCLUIR' (placeholder)
       "sem_avaliacao": "COALESCE(upper(trim(inde_22)) = 'INCLUIR', FALSE)",
       "ipp": "CAST(NULL AS DOUBLE)",              # 2022 não tem IPP: nulo
       "nota_mat": num("matem"), "nota_port": num("portug"), "nota_ing": num("ingles")}

# ---- 2023: aplica as correções de data e de idade ----
m23 = {**comum, "ano": "2023", "fonte_aba": "'PEDE2023'",
       "ano_nasc": f"year({DN23})",                # ano extraído da data JÁ corrigida
       "data_nasc": DN23,
       "idade": IDADE23,
       "defasagem": inteiro("defasagem"),
       "pedra": pedra("pedra_2023"),
       "inde": num("inde_2023"),
       "sem_avaliacao": "COALESCE(upper(trim(inde_2023)) = 'INCLUIR', FALSE)",
       "ipp": num("ipp"),
       "nota_mat": num("mat"), "nota_port": num("por"), "nota_ing": num("ing")}

# ---- 2024: datas corretas; tem os 38 'INCLUIR' (viram sem_avaliacao = verdadeiro) ----
m24 = {**comum, "ano": "2024", "fonte_aba": "'PEDE2024'",
       "ano_nasc": f"year({DN24})",
       "data_nasc": DN24,
       "idade": inteiro("idade"),
       "defasagem": inteiro("defasagem"),
       "pedra": pedra("pedra_2024"),
       "inde": num("inde_2024"),
       "sem_avaliacao": "COALESCE(upper(trim(inde_2024)) = 'INCLUIR', FALSE)",
       "ipp": num("ipp"),
       "nota_mat": num("mat"), "nota_port": num("por"), "nota_ing": num("ing")}

# COMMAND ----------

# MAGIC %md
# MAGIC **Célula 4: monta e grava a tabela (única célula que escreve no catálogo)**

# COMMAND ----------

# =====================================================================
# CÉLULA 4 — MONTAGEM E GRAVAÇÃO DA SILVER
# 1) Gera um SELECT por ano e empilha os três com UNION ALL
#    (resultado: uma linha por aluno por ano = 3030 linhas).
# 2) Acrescenta 'fase8': verdadeiro para alunos da Fase 8 (universitários),
#    que têm fórmula de INDE própria e, na base, não têm INDE nem Pedra.
# 3) Grava a tabela silver_pede_nova.
# =====================================================================
sql_silver = ("SELECT *, COALESCE(fase_num = 8, FALSE) AS fase8 FROM (\n"
              + "\nUNION ALL\n".join([bloco("bronze_pede_2022", m22),
                                       bloco("bronze_pede_2023", m23),
                                       bloco("bronze_pede_2024", m24)])
              + "\n)")

# overwrite = apaga e recria a tabela a cada execução (notebook reexecutável);
# overwriteSchema = permite que o esquema mude entre execuções sem erro.
# O bronze NÃO é alterado em nenhum momento.
(spark.sql(sql_silver).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{T}.silver_pede_nova"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Ação 7.2: validação**
# MAGIC
# MAGIC **Célula 5: confere a silver contra os números esperados**

# COMMAND ----------

# =====================================================================
# CÉLULA 5 — VALIDAÇÃO DA SILVER (evidência de qualidade)
# Consulta 1: por ano, confere volume, nulos e coerência das regras.
# Valores esperados (vindos da análise preliminar):
#   ano  linhas ras  inde_nulo pedra_nula sem_aval fase8 def_diverge idade_incoer idade_min idade_max
#   2022   860  860      0          0         0       0       0           0          7        21
#   2023  1014 1014     83         83         0      63       0           0          7        26
#   2024  1156 1156    102        102        38      64       2           0          7        27
# =====================================================================
spark.sql(f"""
SELECT ano,
  COUNT(*) AS linhas,                                                  -- linhas por ano
  COUNT(DISTINCT ra) AS ras,                                           -- deve igualar linhas (RA único por ano)
  SUM(CASE WHEN inde IS NULL THEN 1 ELSE 0 END) AS inde_nulo,         -- sem INDE (inclui os 'INCLUIR' e a Fase 8)
  SUM(CASE WHEN pedra IS NULL THEN 1 ELSE 0 END) AS pedra_nula,       -- sem pedra
  SUM(CASE WHEN sem_avaliacao THEN 1 ELSE 0 END) AS sem_avaliacao,    -- os 38 'INCLUIR' de 2024
  SUM(CASE WHEN fase8 THEN 1 ELSE 0 END) AS fase8,                    -- alunos da Fase 8
  -- testa a fórmula oficial: defasagem = fase efetiva - fase ideal
  SUM(CASE WHEN fase_num - fase_ideal_num <> defasagem THEN 1 ELSE 0 END) AS defasagem_diverge,
  -- testa a idade: deve ficar a no máximo 1 ano de (ano - ano de nascimento)
  SUM(CASE WHEN abs((ano - ano_nasc) - idade) > 1 THEN 1 ELSE 0 END) AS idade_incoerente,
  MIN(idade) AS idade_min, MAX(idade) AS idade_max                    -- faixa de idade plausível
FROM {T}.silver_pede_nova GROUP BY ano ORDER BY ano
""").show()

# Consulta 2: totais gerais e unicidade da chave (ra, ano).
# Esperado: 3030 linhas, 1661 RAs distintos, 3030 pares RA-ano
# (se pares_ra_ano < linhas, há linhas duplicadas).
spark.sql(f"""
SELECT COUNT(*) AS linhas,
       COUNT(DISTINCT ra) AS ras_distintos,
       COUNT(DISTINCT concat(ra, '-', ano)) AS pares_ra_ano
FROM {T}.silver_pede_nova
""").show()