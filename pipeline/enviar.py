"""Baixa a base Delivery Center do Kaggle (pública, sem login) e envia os CSVs para o volume do Databricks.

Uso: python -X utf8 pipeline/enviar.py              baixa, confere e envia
     python -X utf8 pipeline/enviar.py --so-baixar  só deixa os CSVs em dados/bruto
"""
import argparse
import subprocess
import sys
import urllib.request
import zipfile
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
BRUTO = RAIZ / "dados" / "bruto"
URL = "https://www.kaggle.com/api/v1/datasets/download/nosbielcs/brazilian-delivery-center"
VOLUME = "dbfs:/Volumes/workspace/entregas/bruto"
PEDIDOS_ESPERADOS = 368_999
ARQUIVOS = ("orders", "deliveries", "drivers", "stores", "hubs", "channels")


def baixar() -> None:
    BRUTO.mkdir(parents=True, exist_ok=True)
    pacote = BRUTO / "delivery-center.zip"
    if not pacote.exists():
        parcial = pacote.with_suffix(".parcial")
        urllib.request.urlretrieve(URL, parcial)
        parcial.replace(pacote)
    with zipfile.ZipFile(pacote) as aberto:
        aberto.extractall(BRUTO)
    faltando = [nome for nome in ARQUIVOS if not (BRUTO / f"{nome}.csv").exists()]
    if faltando:
        sys.exit(f"Faltam arquivos no pacote: {', '.join(faltando)}")
    with (BRUTO / "orders.csv").open(encoding="latin-1") as pedidos:
        total = sum(1 for _ in pedidos) - 1
    if total != PEDIDOS_ESPERADOS:
        sys.exit(f"orders.csv tem {total} pedidos e deveria ter {PEDIDOS_ESPERADOS}: a base mudou, confira antes de seguir.")


def enviar(perfil: str) -> None:
    for nome in ARQUIVOS:
        subprocess.run(["databricks", "fs", "cp", str(BRUTO / f"{nome}.csv"), f"{VOLUME}/{nome}.csv", "--overwrite", "-p", perfil], check=True)


if __name__ == "__main__":
    argumentos = argparse.ArgumentParser(description=__doc__)
    argumentos.add_argument("--so-baixar", action="store_true")
    argumentos.add_argument("--perfil", default="entregas")
    opcoes = argumentos.parse_args()
    baixar()
    if not opcoes.so_baixar:
        enviar(opcoes.perfil)
