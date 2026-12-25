# torre-entregas
Atraso de entrega por etapa, em Databricks. Base pública Delivery Center (Kaggle), jan–abr/2021. Nada de dado, código, marca ou layout de empregador ou cliente aqui.

- Ordem: `pipeline/enviar.py` (baixa e sobe os CSVs) → `databricks bundle deploy` e `bundle run torre` (em `databricks/`) → `testes/conferir.py` e `--sabotar`.
- Perfil da CLI: `entregas` (login em `~/.databrickscfg`, fora do repositório). Free Edition: só serverless, um warehouse 2X-Small, saída de internet restrita, uso não comercial.
- Régua: P90 por cidade × segmento × faixa de hora, mínimo de 200 pedidos. Fim do ciclo = hora da entrega; sem ela, a finalização.
- `databricks/src/torre.lvdash.json` é gerado por `databricks/gerar_painel.py`: edite o gerador, não o JSON.
- Filtro do painel só alcança os conjuntos listados nele: gráfico com conjunto novo entra na lista do `filtro(...)`.
- O painel publicado guarda resultado em cache: depois do job, clique em atualizar antes de conferir a tela.
- Formato de número do painel pede `"abbreviation": "none"`, senão sai "369 mil"; barra de 100% é `percent-stack`.
- Filtros ficam na página de filtros globais (`PAGE_TYPE_GLOBAL_FILTERS`); a faixa de hora não alcança Lojas e Régua, que já vêm somadas.
- Número escrito em texto do painel ou do README entra em `conferir_textos`. A lista `HUBS` do gerador segue a ordem do gráfico ao lado.
- Loja se identifica por `id_loja`: o nome repete até dentro do mesmo hub.
- Empate entre etapas: o excesso é inteiro (meios-segundos); em ponto flutuante, Spark e DuckDB escolhiam etapas diferentes.
- Chave de recurso no bundle é única entre tipos: job `torre`, painel `painel`.

## Stack
Databricks (PySpark na prata, SQL no ouro, Asset Bundles) porque o volume, o job e o painel ficam num lugar só, como código, e o plano grátis cobre. DuckDB só na conferência, para ser um caminho independente. Descartados: Power BI (já é o projeto 1) e pipeline declarativo (três tarefas simples não precisam).
