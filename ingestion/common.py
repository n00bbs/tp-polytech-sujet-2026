"""
Utilitaires partagés par les scripts d'ingestion :
  - get_connection : connexion à l'entrepôt DuckDB local ;
  - fetch_csv : téléchargement d'un fichier source vers bronze/ (une seule fois), puis relecture
    depuis le disque.
"""
import os
import urllib.request
from datetime import date

import duckdb
import pandas as pd

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_DIR = os.path.join(BASE_DIR, "bronze")
DB_PATH = os.path.join(BASE_DIR, "warehouse.duckdb")
RAW_BASE = "https://raw.githubusercontent.com/kevinl75/tp-polytech-dataset/main"

# Date de référence du snapshot init/ : l'état de la source la veille du 1er septembre.
INIT_DATE = date(2025, 8, 31)


def fetch_csv(subdir: str, filename: str) -> pd.DataFrame:
    """Renvoie le contenu de <subdir>/<filename> sous forme de DataFrame pandas.

    Le fichier est téléchargé tel quel (octets bruts, sans transformation) vers
    bronze/<subdir>/<filename> s'il n'y est pas déjà, puis toujours relu depuis le disque.
    """
    local_dir = os.path.join(BRONZE_DIR, subdir)
    local_path = os.path.join(local_dir, filename)

    if not os.path.exists(local_path):
        os.makedirs(local_dir, exist_ok=True)
        url = f"{RAW_BASE}/{subdir}/{filename}"

        with urllib.request.urlopen(url) as response:
            raw_bytes = response.read()

        # Écriture dans un fichier temporaire puis renommage : un téléchargement interrompu ne
        # laisse jamais un fichier tronqué que l'on prendrait ensuite pour un fichier complet.
        tmp_path = local_path + ".part"
        with open(tmp_path, "wb") as f:
            f.write(raw_bytes)
        os.replace(tmp_path, local_path)

    return pd.read_csv(local_path)


def get_connection() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(DB_PATH)

