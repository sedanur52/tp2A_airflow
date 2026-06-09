from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import requests
import json
import os

# Configuration par défaut


DAG_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CITY_FILE = os.path.join(DAG_DIR, "city.json")

def transform_weather_data(raw_data):
    """
    Conserve uniquement les champs utiles pour la table cible.
    Parcourt l'ensemble des plages horaires retournées par l'API.
    """
    transformed = []

    for ville in raw_data.get("villes", []):
        # On boucle sur l'ensemble des heures renvoyées pour insérer toutes les mesures
        for i in range(len(ville["time"])):
            transformed.append({
                "ville": ville["ville"],
                "date_mesure": ville["time"][i],
                "temperature": ville["temperature"][i],
                "humidite": ville["humidity"][i],
                "vitesse_vent": ville["wind_speed"][i]
            })

    return transformed


def extract_api(**context):
    """
    Extrait les données de l'API Open-Meteo.
    Rend le fichier source paramétrable via la configuration du Run.
    """
    dag_conf = context.get("dag_run").conf if context.get("dag_run") else {}
    city_file_path = dag_conf.get("city_file_path", DEFAULT_CITY_FILE)

    if not os.path.exists(city_file_path):
        raise FileNotFoundError(f"Le fichier de configuration des villes est introuvable : {city_file_path}")

    with open(city_file_path, "r") as f:
        cities = json.load(f)

    results = {
        "date_ingestion": datetime.utcnow().isoformat(),
        "villes": []
    }

    for c in cities:
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={c['lat']}"
            f"&longitude={c['lon']}"
            "&hourly=temperature_2m,relativehumidity_2m,windspeed_10m"
        )

        response = requests.get(url)
        response.raise_for_status()
        data = response.json()

        results["villes"].append({
            "ville": c["city"],
            "time": data["hourly"]["time"],
            "temperature": data["hourly"]["temperature_2m"],
            "humidity": data["hourly"]["relativehumidity_2m"],
            "wind_speed": data["hourly"]["windspeed_10m"]
        })

    context["ti"].xcom_push(key="weather_json", value=results)


def transform_data(**context):
    """Récupère les données brutes d'XCom et applique la transformation."""
    raw_data = context["ti"].xcom_pull(task_ids="extract_api", key="weather_json")
    
    transformed = transform_weather_data(raw_data)

    context["ti"].xcom_push(key="weather_prepared", value=transformed)


def load_postgresql(**context):
    """Charge les données préparées dans la table PostgreSQL 'weather_metrics'."""
    data = context["ti"].xcom_pull(task_ids="transform_data", key="weather_prepared")
    
    # Utilisation du Hook Postgres natif (Connexion configurée dans Airflow UI)
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    
    insert_query = """
        INSERT INTO weather_metrics (ville, date_mesure, temperature, humidite, vitesse_vent)
        VALUES (%s, %s, %s, %s, %s);
    """
    
    connection = pg_hook.get_conn()
    cursor = connection.cursor()
    
    for row in data:
        cursor.execute(insert_query, (
            row["ville"],
            row["date_mesure"],
            row["temperature"],
            row["humidite"],
            row["vitesse_vent"]
        ))
        
    connection.commit()
    cursor.close()
    connection.close()


def log_ingestion_tracking(**context):
    """Écrit une ligne de suivi dans la table de traçabilité 'ingestion_logs'."""
    raw_data = context["ti"].xcom_pull(task_ids="extract_api", key="weather_json")
    nb_villes = len(raw_data.get("villes", []))
    
    dag_run_id = context["dag_run"].run_id
    execution_date = context["dag_run"].execution_date
    
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    
    log_query = """
        INSERT INTO ingestion_logs (dag_run_id, execution_date, villes_ingerees, statut, commentaire)
        VALUES (%s, %s, %s, %s, %s);
    """
    
    pg_hook.run(log_query, parameters=(
        dag_run_id,
        execution_date,
        nb_villes,
        "SUCCESS",
        "Pipeline exécuté proprement. Données insérées en base."
    ))


# Déclaration du DAG pour le TP 2B
with DAG(
    dag_id="tp2B_meteo_api_postgres",
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args={
        "owner": "sedanur",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }
) as dag:

    extract_task = PythonOperator(
        task_id="extract_api",
        python_callable=extract_api
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    load_task = PythonOperator(
        task_id="load_postgresql",
        python_callable=load_postgresql
    )

    track_task = PythonOperator(
        task_id="log_ingestion_tracking",
        python_callable=log_ingestion_tracking
    )

    # Enchaînement des tâches du pipeline de données
    extract_task >> transform_task >> load_task >> track_task