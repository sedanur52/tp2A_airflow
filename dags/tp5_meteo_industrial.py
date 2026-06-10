from __future__ import annotations
from datetime import datetime, timedelta
from airflow.models.param import Param
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.operators.python import BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Importation de nos modules Python
from api_client import fetch_and_archive_raw_data
from transform import transform_archive_data
from quality import run_quality_check

# Configuration de Robustesse Industrielle (TP 5)
default_args = {
    'owner': 'sedanur',
    'depends_on_past': False,
    'retries': 2,                             # Relance automatique sur plantage technique de l'API
    'retry_delay': timedelta(minutes=1),      # Attend 1 minute avant de retenter
}

DEFAULT_CITIES = [
    {"city": "Paris",     "latitude": 48.8566, "longitude": 2.3522},
    {"city": "Lyon",      "latitude": 45.7640, "longitude": 4.8357},
    {"city": "Marseille", "latitude": 43.2965, "longitude": 5.3698},
]


@dag(
    dag_id="tp5_meteo_industrial_pipeline",
    default_args=default_args,
    schedule=None,                            # Déclenchement manuel
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["tp5", "industrialisation", "idempotence", "qualite"],
    params={
        "cities": Param(
            DEFAULT_CITIES,
            type="array",
            description="Villes configurables pour le pipeline",
        )
    },
)
def tp5_meteo_industrial_pipeline():

    # ================================================================
    # 1. EXTRACTION & ARCHIVAGE
    # ================================================================
    @task
    def extract_and_archive() -> str:
        """Collecte les données Open-Meteo et les archive en JSON brut."""
        context = get_current_context()
        cities = context["params"]["cities"]
        return fetch_and_archive_raw_data(cities, context["run_id"])

    # ================================================================
    # 2. TRANSFORMATION
    # ================================================================
    @task
    def transform_data(file_path: str) -> list:
        """Transforme l'archive brute en lignes prêtes au chargement."""
        context = get_current_context()
        return transform_archive_data(file_path, context["run_id"])

    # ================================================================
    # 3. CONTRÔLE QUALITÉ — branche conditionnelle
    # ================================================================
    def _evaluate_quality_gate(ti):
        """
        Récupère les lignes transformées via XCom, lance le contrôle
        qualité et oriente le flux vers le chemin nominal ou d'alerte.
        """
        prepared_rows = ti.xcom_pull(task_ids="transform_data")
        report = run_quality_check(prepared_rows)

        # Sauvegarde du rapport pour les tâches aval
        ti.xcom_push(key="quality_report", value=report)

        if report["is_valid"]:
            return "load_postgresql"   # → Chemin Nominal
        else:
            return "log_quality_alert" # → Chemin d'Alerte

    quality_gate = BranchPythonOperator(
        task_id="quality_gate",
        python_callable=_evaluate_quality_gate,
    )

    # ================================================================
    # 4a. CHARGEMENT IDEMPOTENT — Chemin Nominal
    #
    # trigger_rule="none_failed_min_one_success" : s'exécute uniquement
    # si quality_gate l'a sélectionné (les autres tâches skippées sont
    # ignorées).
    # ================================================================
    @task(trigger_rule="none_failed_min_one_success")
    def load_postgresql() -> int:
        """Charge les données dans PostgreSQL via UPSERT (idempotence)."""
        context = get_current_context()
        ti = context["ti"]

        # Lecture des lignes depuis XCom (évite la résolution de
        # dépendance de données qui contourne le skip du branch)
        prepared_rows: list = ti.xcom_pull(task_ids="transform_data")

        pg_hook = PostgresHook(postgres_conn_id="postgres_weather")

        upsert_sql = """
            INSERT INTO weather_observations (
                city, source,
                requested_latitude, requested_longitude,
                observed_at,
                temperature_c, relative_humidity_pct,
                wind_speed_kmh, weather_code, run_id
            ) VALUES (
                %(city)s, %(source)s,
                %(requested_latitude)s, %(requested_longitude)s,
                %(observed_at)s,
                %(temperature_c)s, %(relative_humidity_pct)s,
                %(wind_speed_kmh)s, %(weather_code)s, %(run_id)s
            )
            ON CONFLICT (city, observed_at)
            DO UPDATE SET
                temperature_c         = EXCLUDED.temperature_c,
                relative_humidity_pct = EXCLUDED.relative_humidity_pct,
                wind_speed_kmh        = EXCLUDED.wind_speed_kmh,
                ingested_at           = NOW();
        """
        for row in prepared_rows:
            pg_hook.run(upsert_sql, parameters=row)

        return len(prepared_rows)

    # ================================================================
    # 5a. TRAÇABILITÉ DU SUCCÈS — Chemin Nominal
    # ================================================================
    @task(trigger_rule="none_failed_min_one_success")
    def log_success_tracking() -> None:
        """Enregistre une ligne SUCCESS dans la table ingestion_runs."""
        context = get_current_context()
        ti = context["ti"]

        row_count: int = ti.xcom_pull(task_ids="load_postgresql")

        pg_hook = PostgresHook(postgres_conn_id="postgres_weather")
        insert_sql = """
            INSERT INTO ingestion_runs
                (run_id, dag_id, city_count, row_count, status, execution_date)
            VALUES (%s, %s, %s, %s, 'SUCCESS', %s);
        """
        pg_hook.run(
            insert_sql,
            parameters=(
                context["run_id"],
                context["dag"].dag_id,
                len(context["params"]["cities"]),
                row_count,
                context["dag_run"].execution_date.replace(tzinfo=None),
            ),
        )

    # ================================================================
    # 4b. TRAÇABILITÉ DE L'ANOMALIE QUALITÉ — Chemin d'Alerte
    # ================================================================
    @task(trigger_rule="none_failed_min_one_success")
    def log_quality_alert() -> None:
        """Enregistre l'anomalie détectée dans la table quality_alerts."""
        context = get_current_context()
        ti = context["ti"]

        report = ti.xcom_pull(task_ids="quality_gate", key="quality_report")

        pg_hook = PostgresHook(postgres_conn_id="postgres_weather")
        insert_sql = """
            INSERT INTO quality_alerts
                (run_id, execution_date, faulty_city, error_message)
            VALUES (%s, %s, %s, %s);
        """
        pg_hook.run(
            insert_sql,
            parameters=(
                context["run_id"],
                context["dag_run"].execution_date.replace(tzinfo=None),
                report["city"],
                report["message"],
            ),
        )

    # ================================================================
    # ARCHITECTURE DU WORKFLOW
    # ================================================================
    archive_path = extract_and_archive()
    clean_rows   = transform_data(archive_path)

    load    = load_postgresql()
    success = log_success_tracking()
    alert   = log_quality_alert()

    # clean_rows alimente quality_gate via XCom (pull interne)
    clean_rows >> quality_gate

    # Branchement : quality_gate choisit l'un des deux chemins
    quality_gate >> [load, alert]

    # Sur le chemin nominal, on enchaîne chargement → traçabilité
    load >> success


tp5_meteo_industrial_pipeline()