"""
Utilitaires partagés par les scripts d'ingestion :
  - get_connection : connexion à l'entrepôt DuckDB local ;
  - fetch_csv : téléchargement d'un fichier source vers bronze/ (une seule fois), puis relecture
    depuis le disque ;
  - apply_scd2 : historisation SCD2 d'une dimension (bonus), utilisée par les vols et passagers.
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


def apply_scd2(con, table: str, key: str, cols: list, snapshot: str, snapshot_date: date):
    """Historise en SCD2 le snapshot complet `snapshot` (vue DuckDB) dans la table `table`.

    Une ligne de `table` = une version d'une entité, valable de `valid_from` à `valid_to`
    (bornes incluses, `valid_to` NULL pour la version courante, `is_current` à true).
    `version_id` = "<clé>@<valid_from>" identifie une version.

    Pour le jour `snapshot_date` :
      - une clé nouvelle ouvre une première version ;
      - une clé dont au moins une colonne de `cols` a changé voit sa version courante fermée
        (valid_to = veille) et une nouvelle version ouverte ;
      - une clé absente du snapshot voit sa version courante fermée, sans nouvelle version
        (l'entité a disparu de la source) ; si elle réapparaît, une nouvelle version s'ouvre.

    Idempotence : avant d'appliquer le jour J, on ramène l'historique à son état de la veille
    (suppression des versions ouvertes à partir de J, réouverture de celles fermées par J ou
    après). Rejouer un jour, ou tout le mois sur un entrepôt existant, redonne donc exactement le
    même historique, sans version en double.
    """
    day = snapshot_date.isoformat()
    changed = " OR ".join(f"h.{c} IS DISTINCT FROM s.{c}" for c in cols)
    col_list = ", ".join(cols)

    # 1. Retour à l'état de la veille : on défait ce qu'avaient produit J et les jours suivants.
    con.execute(f"DELETE FROM {table} WHERE valid_from >= DATE '{day}'")
    con.execute(f"""
        UPDATE {table}
        SET valid_to = NULL, is_current = true, update_timestamp = now()
        WHERE valid_to >= DATE '{day}' - INTERVAL 1 DAY
    """)

    # 2. Fermeture des versions courantes modifiées ou disparues du snapshot.
    con.execute(f"""
        UPDATE {table} h
        SET valid_to = DATE '{day}' - INTERVAL 1 DAY, is_current = false, update_timestamp = now()
        WHERE h.is_current AND (
            h.{key} NOT IN (SELECT {key} FROM {snapshot})
            OR EXISTS (SELECT 1 FROM {snapshot} s WHERE s.{key} = h.{key} AND ({changed}))
        )
    """)

    # 3. Ouverture d'une version pour chaque clé du snapshot sans version courante (clé nouvelle,
    #    modifiée à l'étape 2, ou réapparue après une disparition).
    con.execute(f"""
        INSERT INTO {table} (
            version_id, {key}, {col_list}, valid_from, valid_to, is_current,
            insert_timestamp, update_timestamp
        )
        SELECT
            s.{key} || '@' || '{day}', s.{key}, {", ".join(f"s.{c}" for c in cols)},
            DATE '{day}', NULL, true, now(), now()
        FROM {snapshot} s
        WHERE NOT EXISTS (SELECT 1 FROM {table} h WHERE h.{key} = s.{key} AND h.is_current)
    """)
