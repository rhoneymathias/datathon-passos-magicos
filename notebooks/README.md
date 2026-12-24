# Notebooks

Exportados do Databricks. Esquema: `workspace.passos_magicos`.

## Ordem de execução (02_pipeline)

1. `01_ingestao_bronze`: carrega os arquivos originais
2. `02_silver_pede_nova`: trata 2022 a 2024
3. `03_silver_pede_antiga`: trata 2020 a 2022
4. `04_correspondencia_bases`: liga as duas bases (começar pela Célula 0)
5. `06_silver_unificada`: cria a `silver_aluno_ano`
6. `07_silver_flags_zeros`: sinaliza zeros (rodar sempre depois do 06)

A execução completa do zero ainda não foi testada.
Os arquivos de dados não estão no repositório.
