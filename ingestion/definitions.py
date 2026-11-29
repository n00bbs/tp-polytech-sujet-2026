"""
Bonus : orchestration du pipeline avec Dagster.

Chaque fonction ingest_bronze / ingest_silver / ingest_gold des 4 scripts devient un asset Dagster,
partitionné par jour. La partition 2025-08-31 correspond au snapshot init/ (INIT_DATE), les
partitions 2025-09-01 à 2025-09-30 aux fichiers journaliers. Un backfill de toutes les partitions
depuis l'interface remplace run_month.py.

Lancement (depuis le dossier ingestion/) :
    $env:DAGSTER_HOME = (Resolve-Path ..\\dagster_home)    # export DAGSTER_HOME=$(pwd)/../dagster_home
    dagster dev -f definitions.py

Contraintes prises en compte :
  - les snapshots aéroports, vols et passagers sont des extraits complets chargés en upsert, avec
    désactivation et historisation SCD2 : le jour J doit passer après le jour J-1. Chaque asset
    silver de ces entités dépend donc de sa propre partition de la veille ;
  - DuckDB n'accepte qu'un seul écrivain à la fois sur warehouse.duckdb : les étapes d'un run
    s'exécutent dans un seul processus (in_process_executor) et dagster_home/dagster.yaml limite
    l'instance à un run à la fois.
"""
import os
import sys
from datetime import date

import dagster as dg

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ingest_airports  # noqa: E402
import ingest_bookings  # noqa: E402
import ingest_flights  # noqa: E402
import ingest_passengers  # noqa: E402
from common import BASE_DIR, INIT_DATE, get_connection  # noqa: E402

daily = dg.DailyPartitionsDefinition(start_date=INIT_DATE.isoformat(), end_date="2025-10-01")

# Dépendance d'une partition vers la partition de la veille du même asset.
previous_day = dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1)


def _day_args(context: dg.AssetExecutionContext) -> dict:
    """Traduit la partition en arguments des fonctions d'ingestion (init=True pour 2025-08-31)."""
    day = date.fromisoformat(context.partition_key)
    return {"init": True} if day == INIT_DATE else {"day": day}


def _row_counts(*tables: str) -> dict:
    con = get_connection()
    counts = {f"{t}_rows": con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables}
    con.close()
    return counts


# --- Référentiel fourni -------------------------------------------------------------------------

@dg.asset(partitions_def=daily, group_name="init")
def dim_currency(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Table de taux de change fournie (sql/init/dim_currency.sql), idempotente."""
    sql_path = os.path.join(BASE_DIR, "sql", "init", "dim_currency.sql")
    con = get_connection()
    with open(sql_path, encoding="utf-8") as f:
        con.execute(f.read())
    con.close()
    return dg.MaterializeResult(metadata=_row_counts("dim_currency"))


# --- Bronze -------------------------------------------------------------------------------------

def _bronze_asset(name: str, module):
    @dg.asset(name=f"bronze_{name}", partitions_def=daily, group_name="bronze")
    def _asset(context: dg.AssetExecutionContext) -> None:
        module.ingest_bronze(**_day_args(context))

    _asset.__doc__ = f"Fichier(s) source {name} du jour, téléchargés tels quels dans bronze/."
    return _asset


bronze_assets = [
    _bronze_asset("airports", ingest_airports),
    _bronze_asset("flights", ingest_flights),
    _bronze_asset("passengers", ingest_passengers),
    _bronze_asset("bookings", ingest_bookings),
]


# --- Silver -------------------------------------------------------------------------------------

def _silver_snapshot_asset(name: str, module, tables: list):
    """Silver d'une entité chargée par extrait complet : dépend de son bronze et de la veille."""
    asset_name = f"silver_{name}"

    @dg.asset(
        name=asset_name,
        partitions_def=daily,
        group_name="silver",
        deps=[
            dg.AssetDep(f"bronze_{name}"),
            dg.AssetDep(asset_name, partition_mapping=previous_day),
        ],
    )
    def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        module.ingest_silver(**_day_args(context))
        return dg.MaterializeResult(metadata=_row_counts(*tables))

    _asset.__doc__ = f"Upsert du snapshot {name} du jour, désactivation des lignes disparues."
    return _asset


silver_airports = _silver_snapshot_asset("airports", ingest_airports, ["silver_airports"])
silver_flights = _silver_snapshot_asset(
    "flights", ingest_flights, ["silver_flights", "silver_flights_history"]
)
silver_passengers = _silver_snapshot_asset(
    "passengers", ingest_passengers, ["silver_passengers", "silver_passengers_history"]
)


@dg.asset(
    partitions_def=daily,
    group_name="silver",
    deps=["bronze_bookings", "silver_airports", "silver_flights", "silver_passengers", "dim_currency"],
)
def silver_bookings(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Insert des réservations du jour. Passe après les dimensions silver du même jour, pour que
    les contrôles de cohérence (passager, vol, aéroport, devise connus) portent sur le bon état."""
    ingest_bookings.ingest_silver(**_day_args(context))
    return dg.MaterializeResult(metadata=_row_counts("silver_bookings"))


# --- Gold ---------------------------------------------------------------------------------------
# ingest_gold reconstruit le gold à partir de l'état courant du silver : il ne prend pas de date.
# Les assets gold restent partitionnés pour suivre le silver jour après jour, comme run_month.py.

@dg.asset(partitions_def=daily, group_name="gold", deps=["silver_airports"])
def dim_airport(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Dimension aéroports."""
    ingest_airports.ingest_gold()
    return dg.MaterializeResult(metadata=_row_counts("dim_airport"))


@dg.asset(partitions_def=daily, group_name="gold", deps=["silver_flights"])
def dim_flight(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Dimension vols (état courant et historique SCD2) avec la durée de vol."""
    ingest_flights.ingest_gold()
    return dg.MaterializeResult(metadata=_row_counts("dim_flight", "dim_flight_history"))


@dg.asset(partitions_def=daily, group_name="gold", deps=["silver_passengers"])
def dim_passenger(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Dimension passagers (état courant et historique SCD2) avec l'âge et la tranche d'âge."""
    ingest_passengers.ingest_gold()
    return dg.MaterializeResult(metadata=_row_counts("dim_passenger", "dim_passenger_history"))


@dg.asset(
    partitions_def=daily,
    group_name="gold",
    deps=["silver_bookings", "dim_flight", "dim_passenger", "dim_airport", "dim_currency"],
)
def fact_booking(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Fait réservations, dim_date et agrégat CA par jour et par compagnie."""
    ingest_bookings.ingest_gold()
    return dg.MaterializeResult(
        metadata=_row_counts("fact_booking", "dim_date", "agg_daily_revenue_airline")
    )


all_assets = [
    dim_currency,
    *bronze_assets,
    silver_airports,
    silver_flights,
    silver_passengers,
    silver_bookings,
    dim_airport,
    dim_flight,
    dim_passenger,
    fact_booking,
]

defs = dg.Definitions(
    assets=all_assets,
    jobs=[
        dg.define_asset_job(
            "daily_pipeline",
            selection=dg.AssetSelection.all(),
            partitions_def=daily,
        )
    ],
    executor=dg.in_process_executor,
)
