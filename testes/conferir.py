"""Confere o ouro do Databricks por um caminho independente: refaz as contas no CSV original com DuckDB, sem o código do job.

Confere também os recortes de hub, distância e canal, e os números escritos à mão nos textos do painel e no README.

Uso: python -X utf8 testes/conferir.py             confere (saída 0 = tudo igual)
     python -X utf8 testes/conferir.py --sabotar   estraga a conta local e exige que cada erro seja pego
"""
import argparse
import json
import subprocess
import sys
from pathlib import Path

import duckdb

RAIZ = Path(__file__).resolve().parent.parent
BRUTO = (RAIZ / "dados" / "bruto").as_posix()
CONSULTA_OURO = """select cidade, segmento, faixa_horaria, count(*) pedidos, count_if(situacao = 'Cancelado') cancelados,
    count_if(situacao_tempo = 'Válido') validos, count_if(atrasado) atrasados, count_if(etapa_atraso = 'Cozinha') cozinha,
    count_if(etapa_atraso = 'Espera') espera, count_if(etapa_atraso = 'Rua') rua, round(max(limite_min), 4) limite,
    round(sum(custo_entrega), 2) custo,
    round(sum(taxa_entrega) filter (where situacao = 'Finalizado' and custo_entrega is not null), 2) taxa from workspace.entregas.ouro_pedido group by all"""
CONSULTA_RECORTES = """select recorte, chave, count(*) pedidos, count_if(situacao = 'Cancelado') cancelados, count_if(atrasado is not null) avaliados, count_if(atrasado) atrasados,
    count_if(etapa_atraso = 'Cozinha') cozinha, count_if(etapa_atraso = 'Espera') espera, count_if(etapa_atraso = 'Rua') rua
    from (select *, explode(map('hub', hub, 'canal', segmento || '|' || tipo_canal, 'distancia', segmento || '|' || faixa_distancia || '|' || coalesce(veiculo, '-'), 'segmento', segmento)) as (recorte, chave)
          from workspace.entregas.ouro_pedido) group by all"""
COLUNAS_RECORTES = ("pedidos", "cancelados", "avaliados", "atrasados", "cozinha", "espera", "rua")
COLUNAS = ("pedidos", "cancelados", "validos", "atrasados", "cozinha", "espera", "rua", "limite", "custo", "taxa")


def consultar_databricks(sql: str, perfil: str) -> list[list]:
    def api(metodo, caminho, corpo=None):
        comando = ["databricks", "api", metodo, caminho, "-p", perfil]
        if corpo:
            comando += ["--json", json.dumps(corpo)]
        return json.loads(subprocess.run(comando, check=True, capture_output=True, encoding="utf-8").stdout)
    armazem = api("get", "/api/2.0/sql/warehouses")["warehouses"][0]["id"]
    resposta = api("post", "/api/2.0/sql/statements", {"warehouse_id": armazem, "statement": sql, "wait_timeout": "50s"})
    while resposta["status"]["state"] in ("PENDING", "RUNNING"):
        resposta = api("get", f"/api/2.0/sql/statements/{resposta['statement_id']}")
    if resposta["status"]["state"] != "SUCCEEDED":
        sys.exit(f"Consulta falhou: {resposta['status']}")
    return resposta["result"]["data_array"]


def avaliar(quantil: float = 0.9, fuso: int = 3, minimo: int = 200, fim: str = "order_moment_delivered", primeira_viagem: bool = False) -> duckdb.DuckDBPyConnection:
    """Monta a tabela `a`, uma linha por pedido, com a régua e a etapa do atraso."""
    con = duckdb.connect()
    ler = lambda nome: f"read_csv('{BRUTO}/{nome}.csv', header=true, all_varchar=true, encoding='latin-1')"
    data = lambda coluna: f"epoch(strptime({coluna}, '%-m/%-d/%Y %-I:%M:%S %p')) / 60.0"
    con.sql(f"""
        create table a as with viagem as (
            select delivery_order_id, delivery_distance_meters::bigint metros, driver_modal from {ler('deliveries')} left join {ler('drivers')} using (driver_id)
            qualify row_number() over (partition by delivery_order_id order by delivery_id::bigint {'asc' if primeira_viagem else 'desc'}) = 1
        ), p as (
            select hub_name, hub_city, store_segment, channel_type, metros, driver_modal, order_status, order_delivery_cost::decimal(12, 2) custo, order_delivery_fee::decimal(12, 2) taxa,
                   ({data('order_moment_created')}) c, ({data('order_moment_ready')}) r, ({data('order_moment_delivering')}) s, coalesce({data(fim)}, {data('order_moment_finished')}) f,
                   (hour(strptime(order_moment_created, '%-m/%-d/%Y %-I:%M:%S %p')) + 24 - {fuso}) % 24 h
            from {ler('orders')} join {ler('stores')} using (store_id) join {ler('hubs')} using (hub_id) join {ler('channels')} using (channel_id) left join viagem using (delivery_order_id)
        ), m as (
            select *, case when h between 5 and 10 then 'Manhã' when h between 11 and 14 then 'Almoço' when h between 15 and 17 then 'Tarde' else 'Jantar' end faixa,
                   coalesce(order_status = 'FINISHED' and r >= c and s >= r and f >= s, false) valido
            from p
        ), g as (
            select hub_city, store_segment, faixa, quantile_cont(f - c, {quantil}) limite, median(r - c) mc, median(s - r) me, median(f - s) mr
            from m where valido group by all having count(*) >= {minimo}
        ), d as (
            select m.*, limite, valido and f - c > limite tarde, round((r - c - mc) * 120) ec, round((s - r - me) * 120) ee, round((f - s - mr) * 120) er
            from m left join g on valido and m.hub_city = g.hub_city and m.store_segment = g.store_segment and m.faixa = g.faixa
        )
        select *, if(store_segment = 'FOOD', 'Restaurante', 'Varejo') segmento, limite is not null avaliado, tarde and ec >= ee and ec >= er na_cozinha, tarde and ee > ec and ee >= er na_espera,
               tarde and er > ec and er > ee na_rua from d""")
    return con


def por_grupo(con: duckdb.DuckDBPyConnection) -> dict:
    linhas = con.sql("""select hub_city, segmento, faixa, count(*), count(*) filter (order_status = 'CANCELED'), count(*) filter (valido), count(*) filter (tarde), count(*) filter (na_cozinha),
        count(*) filter (na_espera), count(*) filter (na_rua), round(max(limite), 4), round(sum(custo), 2), round(sum(taxa) filter (order_status = 'FINISHED' and custo is not null), 2)
        from a group by all""").fetchall()
    return {(cidade.lower(), segmento, faixa): valores for cidade, segmento, faixa, *valores in linhas}


def por_recorte(con: duckdb.DuckDBPyConnection) -> dict:
    chaves = {
        "hub": "hub_name", "segmento": "segmento", "canal": "segmento || '|' || if(channel_type = 'MARKETPLACE', 'Marketplace', 'Canal próprio')",
        "distancia": """segmento || '|' || case when metros is null or metros > 50000 then 'Sem registro' when metros < 1000 then 'Até 1 km' when metros < 2000 then '1 a 2 km'
            when metros < 3000 then '2 a 3 km' when metros < 5000 then '3 a 5 km' else 'Mais de 5 km' end || '|' || case driver_modal when 'MOTOBOY' then 'Moto' when 'BIKER' then 'Bicicleta' else '-' end"""}
    return {(recorte, chave): valores for recorte, expressao in chaves.items() for chave, *valores in con.sql(f"""select {expressao}, count(*), count(*) filter (order_status = 'CANCELED'),
        count(*) filter (avaliado), count(*) filter (tarde), count(*) filter (na_cozinha), count(*) filter (na_espera), count(*) filter (na_rua) from a group by 1""").fetchall()}


def conferir_textos(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Os números escritos nos textos têm de sair da base, e os hubs têm de estar na ordem do gráfico."""
    r = por_recorte(con)
    parte = lambda recorte, chave, coluna, base, casas=1: f"{r[recorte, chave][COLUNAS_RECORTES.index(coluna)] / r[recorte, chave][COLUNAS_RECORTES.index(base)] * 100:.{casas}f}%".replace(".", ",")
    def veiculo(faixa: str, nome: str) -> str:
        soma = lambda coluna: sum(r.get(("distancia", f"{s}|{faixa}|{nome}"), [0] * 7)[COLUNAS_RECORTES.index(coluna)] for s in ("Restaurante", "Varejo"))
        return f"{soma('atrasados') / soma('avaliados') * 100:.1f}%".replace(".", ",")
    custo, taxa = (f"R$ {v:.2f}".replace(".", ",") for v in con.sql("select avg(custo), avg(taxa) from a where order_status = 'FINISHED' and custo is not null and taxa is not null").fetchone())
    painel = (RAIZ / "databricks" / "gerar_painel.py").read_text(encoding="utf-8")
    leia = (RAIZ / "README.md").read_text(encoding="utf-8")
    rua, separacao = parte("segmento", "Restaurante", "rua", "atrasados", 0), parte("segmento", "Varejo", "cozinha", "atrasados", 0)
    esperado = {
        "etapa": f"**{rua} dos atrasos nascem na rua**; no varejo, **{separacao} na separação do pedido**",
        "hub": f"O hub Elixir, em São Paulo, atrasa **{parte('hub', 'ELIXIR SHOPPING', 'atrasados', 'avaliados')}**",
        "hub ao meio-dia": f"ao meio-dia são **{con.sql("select round(avg(tarde::int) * 100) from a where avaliado and h = 12 and hub_name = 'ELIXIR SHOPPING'").fetchone()[0]:.0f}%**",
        "etapa do hub": f"**{parte('hub', 'ELIXIR SHOPPING', 'cozinha', 'atrasados', 0)}** dos atrasos do hub",
        "até 1 km": f"({veiculo('Até 1 km', 'Bicicleta')} contra {veiculo('Até 1 km', 'Moto')})",
        "2 a 3 km": f"({veiculo('2 a 3 km', 'Bicicleta')} contra {veiculo('2 a 3 km', 'Moto')})",
        "mais de 5 km": f"a moto atrasa **{veiculo('Mais de 5 km', 'Moto')}**",
        "cancelamento": f"**{parte('canal', 'Varejo|Marketplace', 'cancelados', 'pedidos')}** das vezes; no canal próprio, **{parte('canal', 'Varejo|Canal próprio', 'cancelados', 'pedidos')}**",
        "custo": f"**{custo}** e o cliente paga **{taxa}**"}
    erros = [f"texto do painel, {nome}: esperava \"{trecho}\"" for nome, trecho in esperado.items() if trecho not in painel]
    erros += [f"README: faltou {n}" for n in (rua, separacao, custo, taxa, parte("hub", "ELIXIR SHOPPING", "atrasados", "avaliados"), parte("canal", "Varejo|Marketplace", "cancelados", "pedidos")) if n not in leia]
    hubs = [n for (rec, n), v in sorted(r.items(), key=lambda i: -(i[1][3] - 0.1 * i[1][2])) if rec == "hub" and v[2] >= 2000]
    if [h.replace(" SHOPPING", "").title() for h in hubs] != json.loads("[" + painel.split("HUBS = [")[1].split("]")[0] + "]"):
        erros.append(f"ordem dos hubs mudou: {hubs}")
    return erros


def comparar(ouro: dict, local: dict, colunas: tuple = COLUNAS) -> list[str]:
    erros = [f"grupo só de um lado: {g}" for g in set(ouro) ^ set(local)]
    for grupo in sorted(set(ouro) & set(local)):
        for coluna, a, b in zip(colunas, ouro[grupo], local[grupo]):
            if abs(float(a or 0) - float(b or 0)) > (0.01 if coluna in ("limite", "custo", "taxa") else 0):
                erros.append(f"{' · '.join(grupo)} · {coluna}: Databricks {a}, CSV {b}")
    return erros


def main() -> int:
    argumentos = argparse.ArgumentParser(description=__doc__)
    argumentos.add_argument("--sabotar", action="store_true")
    argumentos.add_argument("--perfil", default="entregas")
    opcoes = argumentos.parse_args()
    ouro = {(c.lower(), s, f): v for c, s, f, *v in consultar_databricks(CONSULTA_OURO, opcoes.perfil)}
    recortes = {(r, c): v for r, c, *v in consultar_databricks(CONSULTA_RECORTES, opcoes.perfil)}
    diferencas = lambda con: comparar(ouro, por_grupo(con)) + comparar(recortes, por_recorte(con), COLUNAS_RECORTES)
    certo = avaliar()
    erros = diferencas(certo) + conferir_textos(certo)
    print("\n".join(erros[:20]) or f"{len(ouro)} grupos × {len(COLUNAS)} contas e {len(recortes)} recortes × {len(COLUNAS_RECORTES)}: Databricks e CSV iguais. Textos certos.")
    if not opcoes.sabotar:
        return 1 if erros else 0
    passou = not erros
    for nome, estrago in {"régua de 85%": {"quantil": 0.85}, "sem converter o fuso": {"fuso": 0}, "sem mínimo de pedidos": {"minimo": 1}, "fim na finalização": {"fim": "order_moment_finished"},
                          "primeira viagem no lugar da última": {"primeira_viagem": True}}.items():
        pego = bool(diferencas(avaliar(**estrago)))
        passou &= pego
        print("pego   " if pego else "ESCAPOU", nome)
    pego = bool(conferir_textos(avaliar(quantil=0.85)))
    print("pego   " if pego else "ESCAPOU", "texto com número de outra régua")
    return 0 if passou and pego else 1


if __name__ == "__main__":
    sys.exit(main())
