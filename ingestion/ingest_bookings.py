"""
Ingestion de l'entité `bookings`, découpée en 3 fonctions bronze/silver/gold (même structure que
`ingest_airports.py`).

Observation de la source : contrairement aux 3 autres entités, chaque fichier journalier ne
contient QUE les réservations du jour (pas de cumul), avec un booking_id jamais réutilisé. Une
réservation est un évènement immuable : c'est la table de fait. Chargement en INSERT simple,
rendu idempotent par la clé primaire (ON CONFLICT DO NOTHING) : rejouer un jour n'ajoute rien.
Pas de désactivation : une réservation absente du fichier du jour n'est pas "supprimée", elle
appartient simplement à un autre jour.
"""
from datetime import date

from common import fetch_csv, get_connection


def _snapshot_file(day: date = None, init: bool = False):
    if init:
        return "init", "bookings.csv"
    assert day is not None
    return "2025-09", f"bookings_{day.isoformat()}.csv"


def ingest_bronze(day: date = None, init: bool = False):
    """Télécharge le fichier bookings du jour (ou de init/) vers bronze/."""
    subdir, filename = _snapshot_file(day, init)
    fetch_csv(subdir, filename)


def create_silver_table(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS silver_bookings (
            booking_id VARCHAR PRIMARY KEY,
            passenger_id VARCHAR,
            flight_id VARCHAR,
            airport_id VARCHAR,
            seat_class VARCHAR,
            amount DECIMAL(12, 2),
            currency VARCHAR,
            booking_date DATE,
            booking_channel VARCHAR,
            insert_timestamp TIMESTAMP,
            update_timestamp TIMESTAMP
        )
    """)


def ingest_silver(day: date = None, init: bool = False):
    """Relit le fichier du jour depuis bronze/ et insère les nouvelles réservations."""
    subdir, filename = _snapshot_file(day, init)
    df = fetch_csv(subdir, filename)

    con = get_connection()
    create_silver_table(con)
    con.register("raw_bookings", df)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW new_bookings AS
        SELECT
            trim(booking_id) AS booking_id,
            trim(passenger_id) AS passenger_id,
            trim(flight_id) AS flight_id,
            trim(airport_id) AS airport_id,
            trim(seat_class) AS seat_class,
            CAST(amount AS DECIMAL(12, 2)) AS amount,
            upper(trim(currency)) AS currency,
            CAST(booking_date AS DATE) AS booking_date,
            trim(booking_channel) AS booking_channel
        FROM raw_bookings
    """)

    # Contrôles de qualité (non bloquants) : références vers les dimensions silver déjà
    # chargées pour ce jour (run_month.py passe le silver des vols/passagers/aéroports avant
    # celui des réservations) et devise connue de dim_currency.
    checks = {
        "passager inconnu": "passenger_id NOT IN (SELECT passenger_id FROM silver_passengers)",
        "vol inconnu": "flight_id NOT IN (SELECT flight_id FROM silver_flights)",
        "aéroport inconnu": "airport_id NOT IN (SELECT airport_id FROM silver_airports)",
        "devise inconnue": "currency NOT IN (SELECT currency FROM dim_currency)",
    }
    for label, condition in checks.items():
        try:
            n = con.execute(f"SELECT count(*) FROM new_bookings WHERE {condition}").fetchone()[0]
        except Exception:  # table de référence pas (encore) créée : contrôle ignoré
            continue
        if n:
            print(f"[bookings {filename}] attention : {n} réservation(s) avec {label}")

    # Insert simple : une réservation déjà connue n'est jamais modifiée.
    con.execute("""
        INSERT INTO silver_bookings
        SELECT *, now(), now() FROM new_bookings
        ON CONFLICT (booking_id) DO NOTHING
    """)

    con.execute("DROP VIEW new_bookings")
    con.unregister("raw_bookings")
    con.close()


def ingest_gold():
    # TODO : reconstruire la/les table(s) de gold avec les données booking à partir de silver_bookings. 
    raise NotImplementedError


def init():
    ingest_bronze(init=True)
    ingest_silver(init=True)
    ingest_gold()
    print("Réservations (init) ingérés.")


if __name__ == "__main__":
    init()
