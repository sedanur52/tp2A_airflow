from __future__ import annotations

import ast
import json
import logging
import os

import requests

logger = logging.getLogger(__name__)


def fetch_and_archive_raw_data(cities, run_id: str) -> str:
    """
    Récupère les données météo Open-Meteo pour chaque ville,
    puis archive le résultat brut dans un fichier JSON horodaté par run_id.

    Retourne le chemin absolu du fichier archivé.
    """

    # --- Normalisation de l'entrée ---
    # Airflow peut sérialiser les params en chaîne ; on s'assure d'avoir une liste.
    if isinstance(cities, str):
        try:
            cities = json.loads(cities)
        except (json.JSONDecodeError, ValueError):
            cities = ast.literal_eval(cities)

    results: dict = {}

    for city_info in cities:
        # Chaque élément peut lui aussi arriver sérialisé en chaîne.
        if isinstance(city_info, str):
            try:
                city_info = json.loads(city_info)
            except (json.JSONDecodeError, ValueError):
                city_info = ast.literal_eval(city_info)

        city_name: str = city_info["city"]
        logger.info(f"Extraction API Open-Meteo pour la ville : {city_name}")

        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude":  city_info["latitude"],
            "longitude": city_info["longitude"],
            "current": [
                "temperature_2m",
                "relative_humidity_2m",
                "wind_speed_10m",
                "weather_code",
            ],
            "timezone": "auto",
        }

        # Robustesse : timeout de 10 s pour éviter les blocages infinis.
        # raise_for_status() lève une exception sur HTTP 4xx/5xx
        # → déclenche le mécanisme de retry du DAG.
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()

        results[city_name] = {
            "requested_latitude":  city_info["latitude"],
            "requested_longitude": city_info["longitude"],
            "payload": response.json(),
        }

    # --- Archivage local de la donnée brute ---
    archive_dir = "/opt/airflow/dags/archive_raw"
    os.makedirs(archive_dir, exist_ok=True)
    file_path = os.path.join(archive_dir, f"raw_meteo_{run_id}.json")

    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=4, ensure_ascii=False)

    logger.info(f"Données brutes archivées avec succès dans : {file_path}")
    return file_path