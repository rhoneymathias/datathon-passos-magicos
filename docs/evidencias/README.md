# Evidências de validação

Prints das validações executadas no Databricks (esquema `workspace.passos_magicos`).
Os prints devem conter apenas contagens e nomes de colunas, sem dados individuais de alunos.

| Arquivo | O que comprova |
|---|---|
| [03_silver_antiga_validacao.png](03_silver_antiga_validacao.png) | Contagens de validação da `silver_pede_antiga` |
| [04_correspondencia_candidatos.png](04_correspondencia_candidatos.png) | Pares candidatos entre a base antiga e a nova (chave: INDE 2022 + fase) |
| [05_silver_tipos.png](05_silver_tipos.png) | Tipos das colunas da `silver_pede_nova` |
| [06_correspondencia_final.png](06_correspondencia_final.png) | Correspondência final: 822 únicos, 30 desempatados, 8 ambíguos, 2 sem par |
| [07_correspondencia_ambiguos.png](07_correspondencia_ambiguos.png) | Antes do desempate: 76 pares ambíguos, envolvendo 38 alunos antigos e 38 RAs |
| [08_silver_aluno_ano_validacao.png](08_silver_aluno_ano_validacao.png) | `silver_aluno_ano`: 4445 linhas, 2149 alunos, um registro por aluno e ano |
| [09_silver_confianca_diagnostico.png](09_silver_confianca_diagnostico.png) | Linhas `sem_par` por ano e nenhum `fora_de_2022` com registro em 2022 |
| [10_silver_sem_par_fechamento.png](10_silver_sem_par_fechamento.png) | As 4 linhas `sem_par` pertencem a 2 alunos |
| [11_silver_trajetorias.png](11_silver_trajetorias.png) | Alunos presentes em 2022-2024 (468), 2020-2022 (314) e 2020-2024 (185) |
| [12_silver_flags_zeros.png](12_silver_flags_zeros.png) | Sinalizadores de zero por ano e base |
| [13_silver_zeros_por_fase.png](13_silver_zeros_por_fase.png) | Zeros de IEG e IAA por fase e presença de INDE |
| [14_silver_ieg_tratado.png](14_silver_ieg_tratado.png) | `ieg_tratado`: 104 valores anulados (2 em 2021, 102 em 2024) |

## Como ler os resultados

- **Correspondência entre as bases:** é inferida a partir dos indicadores, não é oficial. As contagens validadas não garantem que cada par esteja correto.
- **`sem_par`:** o rótulo é por aluno, por isso aparece também em linhas de anos anteriores a 2022.
- **IAA = 0:** tratado como "não respondeu" (`iaa_tratado`). É uma premissa a confirmar com a Passos Mágicos.
- **IEG = 0 sem INDE:** tratado como "não avaliado" (`ieg_tratado`). Também é uma premissa.
- **`inde_afetado_por_zero`:** indica linha com INDE e algum zero sinalizado. Não comprova que o zero entrou no cálculo.
- Os valores originais dos indicadores não foram alterados.

## Pendências

- As tabelas bronze e a `silver_pede_nova` ainda não têm print de contagem de linhas.
