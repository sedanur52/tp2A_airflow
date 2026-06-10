import json
import logging

logger = logging.getLogger("airflow.task")

def transform_archive_data(file_path: str, run_id: str) -> list:
    """Lit le fichier JSON archivé et le transforme en dictionnaire plat pour PostgreSQL."""
    with open(file_path, "r") as f:
        raw_data = json.load(f)
        
    transformed_rows = []
    for city, item in raw_data.items():
        current = item["payload"].get("current", {})
        transformed_rows.append({
            "city": city,
            "source": "open-meteo",
            "requested_latitude": item["requested_latitude"],
            "requested_longitude": item["requested_longitude"],
            "observed_at": current.get("time"),
            "temperature_c": current.get("temperature_2m"),
            "relative_humidity_pct": current.get("relative_humidity_2m"),
            "wind_speed_kmh": current.get("wind_speed_10m"),
            "weather_code": current.get("weather_code"),
            "run_id": run_id
        })
        
    logger.info(f"Transformation terminée : {len(transformed_rows)} villes structurées.")
    return transformed_rows