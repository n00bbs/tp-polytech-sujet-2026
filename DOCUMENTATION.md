# Documentation : choix de modélisation et de chargement

Pipeline d'ingestion en médaillon (bronze, silver, gold) pour les données d'une compagnie aérienne,
en Python et DuckDB. Toute la logique de chaque couche est dans `ingestion/`, un script par entité,
avec trois fonctions `ingest_bronze`, `ingest_silver` et `ingest_gold`.

## Lancer le pipeline

```bash
python -m venv venv
.\venv\Scripts\activate        # source venv/bin/activate sous Linux / macOS
pip install -r requirements.txt
cd ingestion
python run_month.py            # init puis les 30 jours de septembre
```

`bronze/` et `warehouse.duckdb` sont recréés par ce script à partir d'un clone propre.

Avec Dagster (bonus, voir la section 4), à la place de `run_month.py` :

```bash
cd ingestion
$env:DAGSTER_HOME = (Resolve-Path ..\dagster_home).Path    # export DAGSTER_HOME=$(pwd)/../dagster_home
dagster dev -f definitions.py
```

Puis, dans l'interface (http://localhost:3000) : **Jobs**, `daily_pipeline`, onglet
**Partitions**, **Materialize…**, **All**, **Launch backfill**.

Versions : `duckdb==1.1.3` et `pandas<3`. Sur une de nos machines, Windows bloquait la DLL de
duckdb 2.x, et duckdb 1.1.3 ne reconnaît pas le type `str` introduit par pandas 3.

## 1. Ce que l'exploration nous a appris

Nous avons comparé chaque fichier du jour J avec celui de J-1, sur `init/` et les 30 jours de septembre.

| Fichier | Clé unique | Contenu du fichier du jour | Changements observés sur le mois | Nature |
|---|---|---|---|---|
| `airports` | `airport_id` | Extrait complet | 1 ajout, 1 nom corrigé, 0 disparition | Dimension quasi figée |
| `flights` | `flight_id` | Extrait complet | 294 ajouts, 21 modifications (horaire, date, avion), 18 disparitions | Dimension qui évolue souvent |
| `passengers_en` | `passenger_id` | Extrait complet | 224 ajouts, 6 emails corrigés, 5 disparitions | Dimension en croissance |
| `passengers_fr` | `id_passager` | Extrait complet | 197 ajouts, 5 corrections (nom, nationalité), 2 disparitions | Dimension en croissance |
| `bookings` | `booking_id` | Uniquement les réservations du jour | Aucune modification, `booking_id` jamais réutilisé | Événement immuable, donc fait |

Autres constats qui ont guidé le code :

- Aucune clé disparue n'est réapparue, mais le code gère quand même ce cas (réactivation).
- Les deux fichiers passagers décrivent la même entité avec deux schémas différents : noms de
  colonnes (français ou anglais), genre (`Male`/`Female` ou `Homme`/`Femme`), dates (`YYYY-MM-DD` ou
  `DD/MM/YYYY`). Leurs identifiants ne se chevauchent pas (séquence globale).
- `bookings.airport_id` est toujours l'aéroport de départ du vol réservé, et `booking_date` n'est
  jamais postérieure à la date du vol.
- 189 vols sur 696 ont une heure d'arrivée inférieure à l'heure de départ : ce sont des vols qui
  arrivent le lendemain.
- Les vols sont programmés jusqu'au 12/10/2025, donc au-delà du mois chargé.

## 2. Modèle de données

### Faits et dimensions

- **Fait : `fact_booking`**, une ligne par réservation. Une réservation est un événement daté qui
  ne change plus, et c'est elle qui porte les mesures (`amount`, `amount_eur`).
- **Dimensions** : `dim_flight`, `dim_passenger`, `dim_airport`, `dim_currency`, `dim_date`. Ce
  sont des référentiels qui décrivent le contexte d'une réservation et qui évoluent dans le temps.
- **Historique (bonus SCD2)** : `dim_flight_history` et `dim_passenger_history`, une ligne par
  version d'un vol ou d'un passager.
- **Agrégat : `agg_daily_revenue_airline`**, chiffre d'affaires en euros par jour de réservation et
  par compagnie, avec le nombre de réservations et le panier moyen.

```mermaid
erDiagram
    fact_booking }o--|| dim_passenger : passenger_id
    fact_booking }o--|| dim_flight : flight_id
    fact_booking }o--|| dim_airport : airport_id
    fact_booking }o--|| dim_currency : currency
    fact_booking }o--|| dim_date : booking_date
    fact_booking }o--o| dim_flight_history : flight_version_id
    fact_booking }o--o| dim_passenger_history : passenger_version_id
    dim_flight }o--|| dim_airport : "origin / destination"
    dim_flight ||--|{ dim_flight_history : flight_id
    dim_passenger ||--|{ dim_passenger_history : passenger_id

    fact_booking {
        varchar booking_id PK
        varchar passenger_id FK
        varchar flight_id FK
        varchar airport_id FK
        date booking_date FK
        varchar flight_version_id FK
        varchar passenger_version_id FK
        varchar seat_class
        varchar booking_channel
        varchar currency FK
        decimal amount
        decimal amount_eur
    }
    dim_flight {
        varchar flight_id PK
        varchar flight_number
        varchar airline
        varchar origin_airport_id FK
        varchar destination_airport_id FK
        date flight_date
        time departure_time
        time arrival_time
        varchar aircraft_type
        int duration_minutes
        boolean is_active
        date deleted_date
    }
    dim_flight_history {
        varchar version_id PK
        varchar flight_id
        varchar aircraft_type
        time departure_time
        int duration_minutes
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_passenger {
        varchar passenger_id PK
        varchar first_name
        varchar last_name
        varchar gender
        varchar nationality
        varchar email
        date birth_date
        date signup_date
        varchar source_system
        int age
        varchar age_band
        boolean is_active
        date deleted_date
    }
    dim_passenger_history {
        varchar version_id PK
        varchar passenger_id
        varchar email
        varchar nationality
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_airport {
        varchar airport_id PK
        varchar iata_code
        varchar airport_name
        varchar city
        varchar country
        boolean is_active
        date deleted_date
    }
    dim_currency {
        varchar currency PK
        double rate_to_eur
    }
    dim_date {
        date date_day PK
        int year
        int month
        varchar year_month
        int day_of_week
        varchar day_name
        boolean is_weekend
    }
    agg_daily_revenue_airline {
        date booking_date
        varchar airline
        int nb_bookings
        decimal revenue_eur
        decimal avg_basket_eur
    }
```

Les tables d'historique sont simplifiées dans le diagramme : elles reprennent toutes les colonnes
de la dimension correspondante, plus `version_id`, `valid_from`, `valid_to` et `is_current`. Toutes
les tables silver et gold ont aussi `insert_timestamp` et `update_timestamp`.

### Attributs calculés en gold

- **`dim_flight.duration_minutes`** : écart en minutes entre `departure_time` et `arrival_time`.
  Quand l'arrivée est inférieure ou égale au départ, le vol arrive le lendemain et on ajoute
  24 h. Sur le mois, les durées vont de 60 à 780 minutes.
- **`dim_passenger.age` et `age_band`** : âge calculé à la date du dernier snapshot chargé (la
  date de version la plus récente de l'historique passagers, le 30/09/2025 ici), et non à la date
  du jour. Le gold reste ainsi reproductible quel que soit le jour où on relance le
  pipeline. Tranches : 0-17, 18-24, 25-34, 35-44, 45-54, 55-64, 65+.
- **`fact_booking.amount_eur`** : `amount * dim_currency.rate_to_eur`, arrondi au centime.
- **`dim_date`** : calendrier du 01/08/2025 au 12/10/2025, de la première réservation au dernier
  vol programmé, pour analyser aussi bien par date de réservation que par date de vol.

## 3. Stratégies de chargement

### Bronze

`fetch_csv` télécharge chaque fichier tel quel (octets bruts) dans `bronze/<init|2025-09>/`, une
seule fois : s'il est déjà présent, il n'est pas retéléchargé. L'écriture passe par un fichier
temporaire renommé à la fin, pour qu'un téléchargement interrompu ne laisse pas un fichier tronqué.
Le bronze suffit pour tout rejouer depuis zéro.

### Silver

- **Aéroports, vols, passagers : upsert** sur la clé (`INSERT ... ON CONFLICT DO UPDATE`), parce
  que la source envoie un extrait complet où une même clé peut changer de valeurs. On ne garde
  dans ces tables que l'état courant.
  - `update_timestamp` n'est modifié que si une valeur change vraiment (clause `WHERE ... IS DISTINCT
    FROM`). Sinon il bougerait tous les jours pour toutes les lignes et ne servirait plus à repérer
    les vraies modifications.
  - `insert_timestamp` n'est jamais modifié après la première insertion.
- **Passagers : consolidation avant l'upsert.** Les fichiers EN et FR sont renommés selon un schéma
  unique (noms anglais), le genre est normalisé en `Male`/`Female`, les dates françaises sont
  converties, les emails sont mis en minuscules, et une colonne `source_system` (`EN` ou `FR`) garde
  l'origine. Le chargement s'arrête si un même `passenger_id` apparaît dans les deux fichiers.
- **Réservations : insert simple**, parce qu'une réservation ne change plus. `ON CONFLICT DO
  NOTHING` sur `booking_id` rend le chargement idempotent : rejouer un jour n'ajoute rien. Des
  contrôles non bloquants signalent les passagers, vols, aéroports ou devises inconnus (aucun sur
  le jeu de données).

### Suppressions : désactivation, jamais de suppression physique

Quand une clé disparaît de l'extrait complet, la ligne reste dans la table avec `is_active = false`
et `deleted_date` égale au jour où la disparition est constatée. Supprimer la ligne casserait les
réservations déjà faites. Sur le mois, 774 réservations portent sur un vol supprimé depuis et 64 sur
un passager supprimé : elles retrouvent toutes leur vol et leur passager. Si une clé réapparaît,
l'upsert la réactive (`is_active = true`, `deleted_date = NULL`).

Pas de désactivation pour les réservations : une réservation absente du fichier du jour n'est pas
supprimée, elle appartient à un autre jour.

### Gold

Le gold est entièrement reconstruit à partir de l'état courant du silver (`CREATE OR REPLACE
TABLE`). Il ne dépend pas d'une date et peut être relancé autant de fois que nécessaire.

L'agrégat et `dim_date` sont construits dans `ingest_bookings.ingest_gold`. Les réservations sont
la dernière entité traitée par `run_month.py`, et l'agrégat a besoin de `dim_flight` (pour la
compagnie), qui est donc déjà à jour pour le jour traité.

### Bonus SCD2 sur les vols et les passagers

`apply_scd2` (dans `common.py`) tient une table d'historique à côté de chaque table d'état courant :

- une clé nouvelle ouvre une première version (`valid_from` = jour du snapshot, `valid_to` vide,
  `is_current = true`) ;
- une clé modifiée voit sa version courante fermée la veille et une nouvelle version ouverte ;
- une clé disparue voit sa version courante fermée, sans nouvelle version.

Exemple : le vol F0003 passe de 8h55 à 9h55 le 19/09. Il a une version valable du 31/08 au 18/09
et une version courante depuis le 19/09.

`fact_booking` relie chaque réservation à la version du vol et du passager en vigueur le jour de la
réservation (`ASOF JOIN` sur `valid_from`). On peut donc savoir quel avion ou quel horaire était
prévu au moment où le client a réservé : 779 réservations pointent vers une version du vol qui a
changé depuis. `flight_id` et `passenger_id` restent dans le fait pour les analyses sur l'état
courant.

### Idempotence

- **Bronze** : un fichier déjà présent n'est pas retéléchargé.
- **Silver d'état courant** : l'upsert sur la clé ne crée jamais de doublon.
- **Réservations** : `ON CONFLICT DO NOTHING`.
- **Historique SCD2** : avant d'appliquer le jour J, `apply_scd2` ramène l'historique à son état de
  la veille. Il supprime les versions ouvertes à partir de J et rouvre celles qui avaient été
  fermées par J ou après.

Nous l'avons vérifié en relançant `run_month.py` une seconde fois sur l'entrepôt déjà rempli : les
tables silver et gold sont identiques au premier passage, colonnes techniques mises à part.

## 4. Bonus : orchestration avec Dagster

`ingestion/definitions.py` enveloppe chaque fonction d'ingestion dans un asset Dagster, sans
modifier les scripts : une fonction correspond à un asset.

| Couche | Assets | Fonction appelée |
|---|---|---|
| Référentiel | `dim_currency` | exécution de `sql/init/dim_currency.sql` |
| Bronze | `bronze_airports`, `bronze_flights`, `bronze_passengers`, `bronze_bookings` | `ingest_bronze` |
| Silver | `silver_airports`, `silver_flights`, `silver_passengers`, `silver_bookings` | `ingest_silver` |
| Gold | `dim_airport`, `dim_flight`, `dim_passenger`, `fact_booking` | `ingest_gold` |

**Partitions quotidiennes.** Tous les assets partagent une partition par jour, du 31/08/2025 au
30/09/2025. La partition du 31/08 correspond au snapshot `init/` (`INIT_DATE`), les 30 autres aux
fichiers journaliers. La date de la partition est passée à `ingest_bronze` et `ingest_silver`.

**Dépendances.** Elles reprennent l'ordre de `run_month.py`, mais au niveau de chaque asset plutôt
que de chaque couche :

- chaque asset silver dépend de son bronze ;
- `silver_bookings` dépend des trois dimensions silver et de `dim_currency` du même jour, pour que
  ses contrôles de cohérence portent sur le bon état ;
- `fact_booking` dépend de `dim_flight` et `dim_passenger` (compagnie de l'agrégat, versions SCD2) ;
- `silver_airports`, `silver_flights` et `silver_passengers` dépendent **de leur propre partition de
  la veille**. Ces entités arrivent en extraits complets et l'historique SCD2 se construit jour après
  jour : traiter le 15 avant le 14 donnerait un état faux. Grâce à cette dépendance, un backfill
  traite les jours dans l'ordre.

**Accès concurrent à DuckDB.** `warehouse.duckdb` n'accepte qu'un seul processus écrivain. Les
étapes d'un run s'exécutent donc dans un seul processus (`in_process_executor`), et
`dagster_home/dagster.yaml` limite l'instance à un run à la fois (`max_concurrent_runs: 1`).

**Backfill.** Le backfill des 31 partitions depuis l'interface remplace `run_month.py`. Nous avons
vérifié qu'il produit exactement les mêmes tables silver et gold que `run_month.py` (même nombre de
lignes, même contenu, colonnes techniques mises à part).

## 5. Limites connues

- **Rejouer un jour isolé dans le passé** (par exemple le 15 alors que le 30 est déjà chargé) remet
  les tables d'état courant et l'historique dans leur état du 15. Il faut ensuite rejouer les jours
  suivants pour revenir à l'état final. C'est le comportement attendu d'un chargement par extraits
  complets, mais il impose de rejouer dans l'ordre.
- **Durée de vol** : les heures n'ont pas de fuseau horaire et le calcul suppose un vol de moins de
  24 h. Un vol qui change de fuseau ou qui dure plus d'une journée aurait une durée fausse.
- **Taux de change fixes** : `dim_currency` applique le même taux tout le mois. Le chiffre
  d'affaires en euros est une approximation, pas une valeur comptable.
- **Réservations d'août** : le premier snapshot connu date du 31/08. Les 480 réservations d'août
  sont rattachées à cette première version des vols et des passagers, faute d'historique plus ancien.
- **Âge** : calculé à la date du dernier snapshot. La tranche d'âge d'un passager au moment de sa
  réservation peut être différente.
- **Pas de clés techniques (surrogate keys)** : les dimensions courantes utilisent les clés de la
  source. Cela suffit ici parce que ces clés sont stables et jamais réutilisées, mais un changement
  de clé côté source casserait les jointures.
- **Pas de détection de doublons de personnes** : un même client inscrit dans les deux CRM avec
  deux identifiants différents compterait comme deux passagers.
- **Contraintes d'intégrité non déclarées** : les liens entre le fait et les dimensions ne sont
  pas des `FOREIGN KEY` DuckDB. Ils sont vérifiés par les contrôles du chargement silver des
  réservations, qui n'arrêtent pas le pipeline.
- **Orchestration** : avec Dagster, le gold est reconstruit à chaque partition alors qu'il ne
  dépend que de l'état courant du silver. C'est le même fonctionnement que `run_month.py`, simple
  mais redondant sur un backfill. Et comme un seul run tourne à la fois, un backfill n'est pas
  parallélisé : c'est la contrepartie d'un entrepôt DuckDB en fichier local.
