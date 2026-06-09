from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json


def transform_weather_data(raw_data):
    """
    Conserve uniquement les champs utiles
    pour la future table cible.
    """

    transformed = []

    for ville in raw_data["villes"]:
        transformed.append({
            "ville": ville["ville"],
            "date_mesure": ville["time"][0],
            "temperature": ville["temperature"][0],
            "humidite": ville["humidity"][0],
            "vitesse_vent": ville["wind_speed"][0]
        })

    return transformed


def extract_api(**context):

    with open("/opt/airflow/include/city.json") as f:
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

    context["ti"].xcom_push(
        key="weather_json",
        value=results
    )


def transform_data(**context):

    raw_data = context["ti"].xcom_pull(
        task_ids="extract_api",
        key="weather_json"
    )

    transformed = transform_weather_data(raw_data)

    context["ti"].xcom_push(
        key="weather_prepared",
        value=transformed
    )


def save_json(**context):

    data = context["ti"].xcom_pull(
        task_ids="transform_data",
        key="weather_prepared"
    )

    with open("/opt/airflow/output/preview.json", "w") as f:
        json.dump(data, f, indent=4)


with DAG(
    dag_id="tp2A_meteo_api",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id="extract_api",
        python_callable=extract_api
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    save_task = PythonOperator(
        task_id="save_json",
        python_callable=save_json
    )

    extract_task >> transform_task >> save_task