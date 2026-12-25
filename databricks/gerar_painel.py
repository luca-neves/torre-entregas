"""Gera src/torre.lvdash.json, o painel do Databricks. Rode depois de mudar uma tela: python -X utf8 databricks/gerar_painel.py"""
import json
from datetime import date, timedelta
from pathlib import Path

SAIDA = Path(__file__).resolve().parent / "src" / "torre.lvdash.json"
ETAPAS = {"Cozinha": "#B9402F", "Espera": "#BD8416", "Rua": "#3873BC"}
# semanas da base, de 28/12/2020 a 26/04/2021: "dd/MM" em texto não se ordena sozinho
SEMANAS = [(date(2020, 12, 28) + timedelta(weeks=n)).strftime("%d/%m") for n in range(18)]
AZUL = "#3873BC"

VERMELHO, CINZA = "#B9402F", "#8A949B"
# mesma ordem do gráfico de hubs ao lado, para ler os dois na mesma linha; testes/conferir.py avisa se a ordem mudar
HUBS = ["Elixir", "Purple", "Wolf", "River", "Python", "Green", "Ruby", "Pagode", "Fortran", "Color", "Php", "Beach", "Subway", "People", "Coffee", "Rap", "React", "Black", "Hip Hop", "Star", "Sql", "Hotmilk", "Golden", "Small", "Avenue", "Sampa"]
DISTANCIAS = ["Até 1 km", "1 a 2 km", "2 a 3 km", "3 a 5 km", "Mais de 5 km"]
HUB = "initcap(replace(hub, ' SHOPPING', ''))"

datasets = [
    {"name": "pedido", "displayName": "Pedidos", "queryLines": [
        f"select id_pedido, cidade, segmento, faixa_horaria, {HUB} as hub, lpad(hora, 2, '0') || 'h' as hora_local, tipo_canal, segmento || ', ' || lower(tipo_canal) as segmento_canal,\n",
        "       date_format(date_trunc('week', criado_em), 'dd/MM') as semana, situacao_tempo, min_ciclo, min_cozinha, min_espera, min_rua,\n",
        "       if(situacao = 'Cancelado', 1, 0) as cancelado, if(situacao = 'Cancelado', valor, 0) as valor_cancelado,\n",
        "       if(atrasado is null, null, if(atrasado, 1, 0)) as atrasado_num, atraso_alem\n",
        "from workspace.entregas.ouro_pedido"]},
    {"name": "hub", "displayName": "Hubs com 2.000 ou mais pedidos avaliados", "queryLines": [
        f"select cidade, segmento, faixa_horaria, {HUB} as hub, lpad(hora, 2, '0') || 'h' as hora_local, hora, if(atrasado, 1, 0) as atrasado_num, atraso_alem\n",
        "from workspace.entregas.ouro_pedido where atrasado is not null and hub in (select hub from workspace.entregas.ouro_pedido where atrasado is not null group by hub having count(*) >= 2000)"]},
    {"name": "hub_hora", "displayName": "Hub por hora, das 11h às 21h", "queryLines": [
        f"select cidade, segmento, faixa_horaria, {HUB} as hub, lpad(hora, 2, '0') || 'h' as hora_local, if(atrasado, 1, 0) as atrasado_num\n",
        "from workspace.entregas.ouro_pedido where atrasado is not null and hora between 11 and 21\n",
        "  and hub in (select hub from workspace.entregas.ouro_pedido where atrasado is not null group by hub having count(*) >= 2000)"]},
    {"name": "etapa_hora", "displayName": "Minutos por etapa", "queryLines": [
        "select cidade, segmento, faixa_horaria, lpad(hora, 2, '0') || 'h' as hora_local, stack(3, 'Cozinha', min_cozinha, 'Espera', min_espera, 'Rua', min_rua) as (etapa_atraso, minutos)\n",
        "from workspace.entregas.ouro_pedido where situacao_tempo = 'Válido' and hora between 10 and 23"]},
    {"name": "atraso", "displayName": "Pedidos atrasados", "queryLines": [
        "select cidade, segmento, faixa_horaria, lpad(hora, 2, '0') || 'h' as hora_local, etapa_atraso, id_pedido\n",
        "from workspace.entregas.ouro_pedido where atrasado and hora between 9 and 23"]},
    {"name": "distancia", "displayName": "Pedidos com distância e veículo", "queryLines": [
        "select cidade, segmento, faixa_horaria, faixa_distancia, veiculo, min_rua, if(atrasado, 1, 0) as atrasado_num, id_pedido\n",
        "from workspace.entregas.ouro_pedido where atrasado is not null and veiculo is not null and faixa_distancia <> 'Sem registro'"]},
    {"name": "custo", "displayName": "Taxa e custo da entrega", "queryLines": [
        "select cidade, segmento, faixa_horaria, faixa_distancia, custo_entrega - taxa_entrega as diferenca, stack(2, 'Taxa paga pelo cliente', taxa_entrega, 'Custo da entrega', custo_entrega) as (parcela, valor)\n",
        "from workspace.entregas.ouro_pedido where situacao = 'Finalizado' and custo_entrega is not null and taxa_entrega is not null"]},
    {"name": "custo_distancia", "displayName": "Taxa e custo com distância de até 50 km", "queryLines": [
        "select cidade, segmento, faixa_horaria, faixa_distancia, stack(2, 'Taxa paga pelo cliente', taxa_entrega, 'Custo da entrega', custo_entrega) as (parcela, valor)\n",
        "from workspace.entregas.ouro_pedido where situacao = 'Finalizado' and custo_entrega is not null and taxa_entrega is not null and faixa_distancia <> 'Sem registro'"]},
    {"name": "loja", "displayName": "Lojas", "queryLines": [
        f"select * except (loja, hub), initcap(trim(loja)) as loja, {HUB} as hub, atrasados / nullif(avaliados, 0) as taxa_atraso, cancelados / pedidos as taxa_cancelamento,\n",
        "       case greatest(atraso_cozinha, atraso_espera, atraso_rua) when 0 then null when atraso_cozinha then 'Cozinha' when atraso_rua then 'Rua' else 'Espera' end as etapa_principal\n",
        "from workspace.entregas.ouro_loja where avaliados >= 200 order by atrasos_alem_do_esperado desc"]},
    {"name": "loja_etapa", "displayName": "Lojas por etapa", "queryLines": [
        f"select cidade, segmento, initcap(trim(loja)) || ' · ' || {HUB} || ' · ' || id_loja as loja, stack(3, 'Cozinha', atraso_cozinha, 'Espera', atraso_espera, 'Rua', atraso_rua) as (etapa_atraso, atrasos)\n",
        "from workspace.entregas.ouro_loja where avaliados >= 200 and atrasos_alem_do_esperado >= 60"]},
    {"name": "regua", "displayName": "Régua", "queryLines": ["select * from workspace.entregas.ouro_regua order by segmento, cidade, faixa_horaria"]},
]


def campo(nome, expressao):
    return {"name": nome, "expression": expressao}


def quadro(titulo=None, descricao=None):
    q = {"showTitle": bool(titulo), "showDescription": bool(descricao)}
    if titulo:
        q["title"] = titulo
    if descricao:
        q["description"] = descricao
    return q


def item(nome, pos, dataset, campos, spec, solto=False):
    x, y, w, h = pos
    return {"widget": {"name": nome, "queries": [{"name": "main_query", "query": {"datasetName": dataset, "fields": campos, "disaggregated": solto}}], "spec": spec},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def texto(nome, pos, linhas):
    x, y, w, h = pos
    return {"widget": {"name": nome, "multilineTextboxSpec": {"lines": linhas}}, "position": {"x": x, "y": y, "width": w, "height": h}}


def filtro(nome, pos, conjuntos, coluna, titulo):
    # uma consulta por conjunto de dados: gráfico de conjunto fora da lista ignora o filtro sem avisar
    x, y, w, h = pos
    consultas = [{"name": f"q_{c}", "query": {"datasetName": c, "disaggregated": False, "fields": [
        campo(coluna, f"`{coluna}`"), campo(f"{coluna}_associativity", "COUNT_IF(`associative_filter_predicate_group`)")]}} for c in conjuntos]
    spec = {"version": 2, "widgetType": "filter-multi-select", "frame": quadro(titulo),
            "encodings": {"fields": [{"fieldName": coluna, "displayName": titulo, "queryName": f"q_{c}"} for c in conjuntos]}}
    return {"widget": {"name": nome, "queries": consultas, "spec": spec}, "position": {"x": x, "y": y, "width": w, "height": h}}


def numero(casas=0, tipo="number-plain", **extra):
    return {"type": tipo, "abbreviation": "none", "hideGroupSeparator": False, "decimalPlaces": {"type": "exact", "places": casas}, **extra}


def contador(nome, x, titulo, expressao, formato, descricao=None, y=2, dataset="pedido"):
    return item(nome, (x, y, 1, 3), dataset, [campo(nome, expressao)],
                {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": nome, "format": formato, "displayName": titulo}}, "frame": quadro(titulo, descricao)})


def eixo(nome, titulo, tipo="categorical", **extra):
    return {"fieldName": nome, "scale": {"type": tipo, **extra}, "displayName": titulo}


COR_ETAPA = {"fieldName": "etapa_atraso", "displayName": "Etapa", "scale": {"type": "categorical", "mappings": [{"value": k, "color": v} for k, v in ETAPAS.items()]}}

PERCENTUAL, PERCENTUAL_1 = numero(0, "number-percent"), numero(1, "number-percent")
POR_VALOR = {"by": "x-reversed"}


def grafico(nome, tipo, pos, dataset, campos, encodings, titulo, descricao, **marca):
    return item(nome, pos, dataset, campos, {"version": 3, "widgetType": tipo, "encodings": encodings, **({"mark": marca} if marca else {}), "frame": quadro(titulo, descricao)})


def por_semana(nome, pos, expressao, titulo, eixo_y, descricao, cor):
    return grafico(nome, "line", pos, "pedido", [campo("semana", "`semana`"), campo("taxa", expressao)],
                   {"x": eixo("semana", "Semana (segunda-feira)", sort={"by": "custom-order", "orderedValues": SEMANAS}), "y": {**eixo("taxa", eixo_y, "quantitative", domain={"min": 0}), "format": PERCENTUAL}},
                   titulo, descricao, colors=[cor])


COM_FAIXA = ("pedido", "hub", "hub_hora", "etapa_hora", "atraso", "distancia", "custo", "custo_distancia")
filtros = [
    filtro("f_cidade", (0, 0, 1, 2), (*COM_FAIXA, "loja", "loja_etapa", "regua"), "cidade", "Cidade"),
    filtro("f_segmento", (0, 2, 1, 2), (*COM_FAIXA, "loja", "loja_etapa", "regua"), "segmento", "Segmento"),
    filtro("f_faixa", (0, 4, 1, 2), COM_FAIXA, "faixa_horaria", "Faixa de hora (menos em Lojas e Régua)"),
]

# os números destes textos são conferidos por testes/conferir.py
torre = [
    texto("titulo", (0, 0, 6, 2), ["## Onde a entrega atrasa: na cozinha, na espera ou na rua?\n",
          "Nos restaurantes, **56% dos atrasos nascem na rua**; no varejo, **59% na separação do pedido**. O hub Elixir, em São Paulo, atrasa **28,7%** dos pedidos, contra cerca de 10% da rede. No pedido feito ao meio-dia são **87%**, e **77%** dos atrasos do hub nascem na separação."]),
    contador("pedidos", 0, "Pedidos", "COUNT(`id_pedido`)", numero(), "Janeiro a abril de 2021"),
    contador("taxa_atraso", 1, "Atrasados", "AVG(`atrasado_num`)", PERCENTUAL_1, "Dos pedidos avaliados"),
    contador("ciclo", 2, "Ciclo mediano (min)", "MEDIAN(`min_ciclo`)", numero(1), "Criado até entregue"),
    contador("cozinha", 3, "Cozinha (min)", "MEDIAN(`min_cozinha`)", numero(1), "Criado até pronto"),
    contador("espera", 4, "Espera (min)", "MEDIAN(`min_espera`)", numero(1), "Pronto até sair"),
    contador("rua", 5, "Rua (min)", "MEDIAN(`min_rua`)", numero(1), "Saída até entregue"),
    grafico("hub_alem", "bar", (0, 5, 2, 13), "hub", [campo("hub", "`hub`"), campo("alem", "SUM(`atraso_alem`)"), campo("lado", "IF(SUM(`atraso_alem`) > 0, 'Atrasa mais', 'Atrasa menos')")],
            {"y": {**eixo("hub", "Hub"), "scale": {"type": "categorical", "sort": POR_VALOR}}, "x": {**eixo("alem", "Pedidos atrasados além do esperado", "quantitative"), "format": numero()}, "label": {"show": True},
             "color": {"fieldName": "lado", "displayName": "Contra o esperado", "legend": {"position": "bottom"}, "scale": {"type": "categorical", "mappings": [{"value": "Atrasa mais", "color": VERMELHO}, {"value": "Atrasa menos", "color": CINZA}]}}},
            "Em qual hub agir primeiro", "Atrasados menos 10% dos avaliados, em pedidos", layout="stack"),
    grafico("hub_hora", "heatmap", (2, 5, 4, 13), "hub_hora", [campo("hora_local", "`hora_local`"), campo("hub", "`hub`"), campo("taxa", "IF(COUNT(`atrasado_num`) >= 50, AVG(`atrasado_num`), NULL)")],
            {"x": eixo("hora_local", "Hora do pedido"), "y": eixo("hub", "Hub", sort={"by": "custom-order", "orderedValues": HUBS}),
             "color": {"fieldName": "taxa", "displayName": "Pedidos atrasados", "format": PERCENTUAL, "scale": {"type": "quantitative", "colorRamp": {"mode": "custom-sequential", "colors": {"start": "#F6EDEA", "end": VERMELHO}}}}, "label": {"show": True}},
            "Em que hora cada hub atrasa", "Parte dos pedidos avaliados que passou do limite, das 11h às 21h. Sem cor: menos de 50 pedidos avaliados"),
    grafico("hora_etapa", "bar", (0, 18, 4, 7), "atraso", [campo("hora_local", "`hora_local`"), campo("etapa_atraso", "`etapa_atraso`"), campo("atrasos", "COUNT(`id_pedido`)")],
            {"x": eixo("hora_local", "Hora do pedido"), "y": eixo("atrasos", "Pedidos atrasados", "quantitative"), "color": COR_ETAPA},
            "Pedidos atrasados por hora e etapa", "Etapa do atraso: a que mais passou do tempo típico do grupo. Das 9h às 23h, horário de Brasília"),
    grafico("etapa_total", "bar", (4, 18, 2, 7), "atraso", [campo("segmento", "`segmento`"), campo("etapa_atraso", "`etapa_atraso`"), campo("atrasos", "COUNT(`id_pedido`)")],
            {"x": eixo("segmento", "Segmento"), "y": eixo("atrasos", "Pedidos atrasados", "quantitative"), "color": COR_ETAPA, "label": {"show": True}},
            "Etapa do atraso por segmento", "Parte dos atrasados. No varejo, cozinha é a separação", layout="percent-stack"),
    por_semana("semana_taxa", (0, 25, 6, 6), "AVG(`atrasado_num`)", "Taxa de atraso por semana", "Pedidos atrasados",
               "A régua é uma só para os quatro meses. A primeira e a última semana estão incompletas", AZUL),
]

COR_VEICULO = {"fieldName": "veiculo", "displayName": "Veículo", "scale": {"type": "categorical", "mappings": [{"value": "Bicicleta", "color": "#BD8416"}, {"value": "Moto", "color": AZUL}]}}
EIXO_DISTANCIA = eixo("faixa_distancia", "Distância da entrega", sort={"by": "custom-order", "orderedValues": DISTANCIAS})
rua = [
    texto("titulo_rua", (0, 0, 6, 2), ["## Distância, veículo e hora\n",
          "A bicicleta atrasa menos que a moto **até 1 km (5,8% contra 7,5%)** e mais **de 2 a 3 km (13,6% contra 9,2%)**. Acima de 5 km, a moto atrasa **18,0%**."]),
    grafico("distancia_taxa", "bar", (0, 2, 3, 8), "distancia", [campo("faixa_distancia", "`faixa_distancia`"), campo("veiculo", "`veiculo`"), campo("taxa", "IF(COUNT(`id_pedido`) >= 300, AVG(`atrasado_num`), NULL)")],
            {"x": EIXO_DISTANCIA, "y": {**eixo("taxa", "Pedidos atrasados", "quantitative"), "format": PERCENTUAL_1}, "color": COR_VEICULO, "label": {"show": True}},
            "Taxa de atraso por distância e veículo", "Atrasados ÷ avaliados. Sem barra: menos de 300 pedidos", layout="group"),
    grafico("distancia_rua", "bar", (3, 2, 3, 8), "distancia", [campo("faixa_distancia", "`faixa_distancia`"), campo("veiculo", "`veiculo`"), campo("minutos", "IF(COUNT(`id_pedido`) >= 300, MEDIAN(`min_rua`), NULL)")],
            {"x": EIXO_DISTANCIA, "y": {**eixo("minutos", "Minutos na rua", "quantitative"), "format": numero(1)}, "color": COR_VEICULO, "label": {"show": True}},
            "Tempo na rua por distância e veículo", "Mediana em minutos, da saída até a entrega. Sem barra: menos de 300 pedidos", layout="group"),
    grafico("distancia_pedidos", "bar", (0, 10, 3, 7), "distancia", [campo("faixa_distancia", "`faixa_distancia`"), campo("veiculo", "`veiculo`"), campo("pedidos", "COUNT(`id_pedido`)")],
            {"x": EIXO_DISTANCIA, "y": {**eixo("pedidos", "Pedidos avaliados", "quantitative"), "format": numero()}, "color": COR_VEICULO, "label": {"show": True}},
            "Pedidos avaliados por distância e veículo", "Só pedidos com veículo e distância de até 50 km", layout="group"),
    grafico("etapa_hora", "line", (3, 10, 3, 7), "etapa_hora", [campo("hora_local", "`hora_local`"), campo("etapa_atraso", "`etapa_atraso`"), campo("minutos", "MEDIAN(`minutos`)")],
            {"x": eixo("hora_local", "Hora do pedido"), "y": {**eixo("minutos", "Minutos", "quantitative", domain={"min": 0}), "format": numero(0)}, "color": COR_ETAPA},
            "Tempo de cada etapa ao longo do dia", "Mediana em minutos, das 10h às 23h"),
]

COLUNAS_LOJA = [("loja", "Loja", None), ("hub", "Hub", None), ("cidade", "Cidade", None), ("segmento", "Segmento", None), ("pedidos", "Pedidos", numero()), ("avaliados", "Avaliados", numero()), ("atrasados", "Atrasados", numero()),
                ("taxa_atraso", "Taxa de atraso", PERCENTUAL_1), ("atrasos_alem_do_esperado", "Além dos 10%", numero()), ("etapa_principal", "Etapa principal", None), ("taxa_cancelamento", "Cancelamento", PERCENTUAL_1)]


def tabela(nome, pos, dataset, colunas, titulo, descricao):
    return item(nome, pos, dataset, [campo(c, f"`{c}`") for c, _, _ in colunas],
                {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": c, "displayName": t, **({"format": f} if f else {})} for c, t, f in colunas]}, "frame": quadro(titulo, descricao)}, solto=True)


lojas = [
    grafico("loja_etapa_bar", "bar", (0, 0, 6, 10), "loja_etapa", [campo("loja", "`loja`"), campo("etapa_atraso", "`etapa_atraso`"), campo("atrasos", "SUM(`atrasos`)")],
            {"y": {**eixo("loja", "Loja"), "scale": {"type": "categorical", "sort": POR_VALOR}}, "x": eixo("atrasos", "Pedidos atrasados", "quantitative"), "color": COR_ETAPA},
            "Lojas com 60 ou mais atrasos além do esperado", "Loja · hub · código, pelo total de atrasos. Além do esperado: o que passa de 10% dos pedidos avaliados"),
    tabela("tabela_lojas", (0, 10, 6, 11), "loja", COLUNAS_LOJA, "Todas as lojas com 200 ou mais pedidos avaliados", "Da que tem mais atrasos além do esperado para a que tem menos. Clique no cabeçalho para ordenar"),
]

COR_PARCELA = {"fieldName": "parcela", "displayName": "Parcela", "scale": {"type": "categorical", "mappings": [{"value": "Taxa paga pelo cliente", "color": CINZA}, {"value": "Custo da entrega", "color": AZUL}]}}


def taxa_custo(nome, pos, x, titulo, conjunto="custo"):
    return grafico(nome, "bar", pos, conjunto, [campo(x["fieldName"], f"`{x['fieldName']}`"), campo("parcela", "`parcela`"), campo("media", "AVG(`valor`)")],
                   {"x": x, "y": {**eixo("media", "R$ por pedido", "quantitative"), "format": numero(2)}, "label": {"show": True}, "color": COR_PARCELA},
                   titulo, "Média em R$ por pedido finalizado com os dois valores registrados", layout="group")


dinheiro = [
    texto("titulo_dinheiro", (0, 0, 6, 2), ["## Cancelamento e custo da entrega\n",
          "No varejo, o pedido feito em marketplace é cancelado **22,5%** das vezes; no canal próprio, **4,8%**. A entrega custa em média **R$ 7,58** e o cliente paga **R$ 6,27**."]),
    contador("cancelados", 0, "Cancelados", "SUM(`cancelado`)", numero()),
    contador("taxa_cancelados", 1, "Parte cancelada", "AVG(`cancelado`)", PERCENTUAL_1),
    contador("valor_cancelado", 2, "Valor cancelado (R$)", "SUM(`valor_cancelado`)", numero()),
    contador("custo_medio", 3, "Custo da entrega (R$)", "AVG(IF(`parcela` = 'Custo da entrega', `valor`, NULL))", numero(2), dataset="custo"),
    contador("taxa_media", 4, "Taxa do cliente (R$)", "AVG(IF(`parcela` = 'Taxa paga pelo cliente', `valor`, NULL))", numero(2), dataset="custo"),
    contador("diferenca", 5, "Custo menos taxa (R$)", "AVG(`diferenca`)", numero(2), dataset="custo"),
    grafico("cancel_canal", "bar", (0, 5, 3, 6), "pedido", [campo("segmento_canal", "`segmento_canal`"), campo("taxa", "AVG(`cancelado`)")],
            {"y": {**eixo("segmento_canal", "Segmento e canal"), "scale": {"type": "categorical", "sort": POR_VALOR}}, "x": {**eixo("taxa", "Pedidos cancelados", "quantitative"), "format": PERCENTUAL_1}, "label": {"show": True}},
            "Cancelamento por segmento e canal", "Cancelados ÷ pedidos", colors=[VERMELHO]),
    por_semana("semana_cancel", (3, 5, 3, 6), "AVG(`cancelado`)", "Cancelamento por semana", "Pedidos cancelados", "Cancelados ÷ pedidos. A primeira e a última semana estão incompletas", VERMELHO),
    taxa_custo("custo_distancia", (0, 11, 3, 7), EIXO_DISTANCIA, "Taxa e custo por distância", "custo_distancia"),
    taxa_custo("custo_cidade", (3, 11, 3, 7), eixo("cidade", "Cidade"), "Taxa e custo por cidade"),
]

COLUNAS_REGUA = [("cidade", "Cidade", None), ("segmento", "Segmento", None), ("faixa_horaria", "Faixa de hora", None), ("pedidos", "Pedidos", numero()), ("limite_min", "Limite (min)", numero(1)), ("tipico_ciclo", "Ciclo típico", numero(1)),
                 ("tipico_cozinha", "Cozinha", numero(1)), ("tipico_espera", "Espera", numero(1)), ("tipico_rua", "Rua", numero(1))]
regua = [
    texto("titulo_regua", (0, 0, 6, 3), ["## Como o atraso é medido\n",
          "A base não traz o prazo prometido ao cliente. O limite é o tempo em que 90% dos pedidos da mesma cidade, segmento e faixa de hora terminam; grupo com menos de 200 pedidos fica sem régua. ",
          "Por isso a taxa geral é de cerca de 10%: o painel mostra **onde** e **em qual etapa** o atraso se concentra.\n",
          "\nCozinha = criado até pronto. Espera = pronto até sair. Rua = saída até entregue. O horário original parece estar em UTC e foi convertido para Brasília."]),
    tabela("tabela_regua", (0, 3, 4, 12), "regua", COLUNAS_REGUA, "Limite por grupo", "Medianas em minutos"),
    grafico("situacao", "bar", (4, 3, 2, 12), "pedido", [campo("situacao_tempo", "`situacao_tempo`"), campo("pedidos", "COUNT(`id_pedido`)")],
            {"y": eixo("situacao_tempo", "Situação", sort=POR_VALOR), "x": {**eixo("pedidos", "Pedidos", "quantitative"), "format": numero()}, "label": {"show": True}},
            "Pedidos que entram na medida de tempo", "Só os válidos têm as três etapas registradas e em ordem", colors=[AZUL]),
]


def pagina(nome, titulo, itens, tipo="PAGE_TYPE_CANVAS"):
    return {"name": nome, "displayName": titulo, "pageType": tipo, "layout": itens}


painel = {"datasets": datasets,
          "pages": [pagina("filtros", "Filtros", filtros, "PAGE_TYPE_GLOBAL_FILTERS"), pagina("torre", "Torre", torre), pagina("rua", "Distância e hora", rua),
                    pagina("lojas", "Lojas", lojas), pagina("dinheiro", "Cancelamento e custo", dinheiro), pagina("regua", "Régua", regua)],
          "uiSettings": {"theme": {"canvasBackgroundColor": {"light": "#F3F4F4", "dark": "#14191C"}, "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#1D2428"},
                                   "widgetBorderColor": {"light": "#DADEDF", "dark": "#313A3F"}, "fontColor": {"light": "#1B2226", "dark": "#E8ECEE"},
                                   "selectionColor": {"light": "#1F5C99", "dark": "#8AB6E3"}, "visualizationColors": [AZUL, "#BD8416", VERMELHO, CINZA], "widgetHeaderAlignment": "LEFT"}}}
SAIDA.write_bytes((json.dumps(painel, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))

print(f"{SAIDA.name} gerado")
