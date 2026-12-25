# Torre de controle da entrega

Onde a entrega atrasa: na cozinha, na espera ou na rua? Pipeline e painel no Databricks sobre 368.999 pedidos de delivery em Curitiba, Porto Alegre, Rio de Janeiro e São Paulo, de janeiro a abril de 2021.

![Torre](docs/img/torre.png)

## O que os dados mostram
- **Etapa:** nos restaurantes, 56% dos atrasos nascem na rua, 34% na cozinha e 10% na espera pelo entregador. No varejo, 59% nascem na separação do pedido, 22% na espera e 19% na rua.
- **Hub:** o Elixir, em São Paulo, atrasa 28,7% dos pedidos, contra cerca de 10% da rede. No pedido feito ao meio-dia são 87%.
- **Veículo:** a bicicleta atrasa menos que a moto até 1 km (5,8% contra 7,5%) e mais de 2 a 3 km (13,6% contra 9,2%).
- **Cancelamento:** no varejo, 22,5% dos pedidos feitos em marketplace são cancelados; no canal próprio, 4,8%.
- **Custo:** a entrega custa em média R$ 7,58 e o cliente paga R$ 6,27 (346.020 pedidos finalizados com os dois valores).

## Como o atraso é medido
A base não traz o prazo prometido. Atrasado é o pedido que passou do tempo em que 90% dos parecidos terminam: mesma cidade, mesmo segmento e mesma faixa de hora. Por isso a taxa geral fica perto de 10% por construção; o painel mostra onde e em qual etapa o atraso se concentra.

A etapa do atraso é a que mais passou do tempo típico (mediana) do grupo:

| Etapa | De | Até |
|---|---|---|
| Cozinha | pedido criado | pedido pronto |
| Espera | pedido pronto | entregador sai |
| Rua | entregador sai | pedido entregue |

Entram na medida 332.800 pedidos. Ficam de fora 16.979 cancelados, 18.850 com etapa sem registro e 370 com etapas fora de ordem.

## Como funciona
```
CSV (Kaggle) → volume → bronze → prata (PySpark) → ouro (SQL) → conferência → painel
```
- `databricks/databricks.yml`: esquema, volume, job e painel como código (Databricks Asset Bundles).
- `databricks/src/01_bronze_prata.py`: carga e uma linha por pedido, com as etapas em minutos.
- `databricks/src/02_ouro.sql`: régua, pedido avaliado e loja.
- `databricks/src/03_conferencia.sql`: trava do job; regra quebrada derruba a execução.
- `testes/conferir.py`: refaz as contas no CSV com DuckDB e compara com o Databricks por cidade, segmento e faixa de hora, por hub, por canal e por distância. Confere também os números escritos nos textos. `--sabotar` estraga a conta e exige que o erro seja pego.

## Rodar
Precisa de Python com `duckdb`, da CLI do Databricks e de uma conta no Free Edition.
```
databricks auth login --profile entregas
cd databricks
databricks bundle deploy
cd ..
python -X utf8 pipeline/enviar.py
cd databricks
databricks bundle run torre
cd ..
python -X utf8 testes/conferir.py
```

![Distância e hora](docs/img/distancia.png)
![Lojas](docs/img/lojas.png)
![Cancelamento e custo](docs/img/custo.png)

## Limites
- O fuso não é informado. Os picos às 15h e às 22h indicam UTC; o painel converte para o horário de Brasília.
- Só 19 mil pedidos trazem a hora da entrega. Nos outros, o fim é a hora em que o pedido foi finalizado.
- Distância acima de 50 km é tratada como sem registro: a base traz valores de milhares de km.
- Os nomes das lojas e dos hubs já vêm trocados na base. Lojas diferentes repetem o nome, por isso o painel mostra também o hub e o código.

Dados: [Brazilian Delivery Center](https://www.kaggle.com/datasets/nosbielcs/brazilian-delivery-center), no Kaggle. O repositório baixa os arquivos e não os redistribui. O código está sob licença MIT.
