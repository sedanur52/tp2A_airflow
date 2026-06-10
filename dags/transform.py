from __future__ import annotations

import json
import logging

logger = logging.getLogger("airflow.task")


def transform_archive_data(file_path: str, run_id: str) -> list:
    """
    Lit le fichier JSON archivé et le transforme en lignes plates
    prêtes à être insérées dans PostgreSQL.

    Retourne une liste de dictionnaires (une entrée par ville).
    """
    with open(file_path, "r", encoding="utf-8") as f:
        raw_data = json.load(f)

    if not raw_data:
        logger.warning("Le fichier archivé est vide — aucune donnée à transformer.")
        return []

    transformed_rows = []

    for city, item in raw_data.items():
        payload = item.get("payload", {})
        current = payload.get("current", {})

        # Vérifie que le bloc "current" est bien présent dans la réponse API
        if not current:
            logger.warning(f"Bloc 'current' absent pour la ville '{city}' — ligne ignorée.")
            continue

        transformed_rows.append({
            "city":                   city,
            "source":                 "open-meteo",
            "requested_latitude":     item.get("requested_latitude"),
            "requested_longitude":    item.get("requested_longitude"),
            "observed_at":            current.get("time"),
            "temperature_c":          current.get("temperature_2m"),
            "relative_humidity_pct":  current.get("relative_humidity_2m"),
            "wind_speed_kmh":         current.get("wind_speed_10m"),
            "weather_code":           current.get("weather_code"),
            "run_id":                 run_id,
        })

    logger.info(f"Transformation terminée : {len(transformed_rows)} ville(s) structurée(s).")
    return transformed_rows