import json
import os
import requests
import logging


logger = logging.getLogger(__name__)

def fetch_and_archive_raw_data(cities, run_id):
    import json
    
    # Étape A : Si "cities" arrive sous forme de chaîne de caractères globale, on décode
    if isinstance(cities, str):
        try:
            cities = json.loads(cities)
        except Exception:
            # Sécurité si les guillemets de l'interface Airflow perturbent json.loads
            import ast
            cities = ast.literal_eval(cities)
            
    results = {}

    for city_info in cities:
        # Étape B : Si un élément de la liste est encore une chaîne, on le convertit proprement
        if isinstance(city_info, str):
            try:
                city_info = json.loads(city_info)
            except Exception:
                import ast
                city_info = ast.literal_eval(city_info)
                
        # Ici city_info est obligatoirement un vrai dictionnaire Python valide !
        logger.info(f"Extraction API Open-Meteo pour la ville : {city_info['city']}")
  
    
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": city_info["latitude"],
            "longitude": city_info["longitude"],
            "current": ["temperature_2m", "relative_humidity_2m", "wind_speed_10m", "weather_code"],
            "timezone": "auto"
        }
        
        # Robustesse : Un timeout de 10s évite les blocages infinis
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()  # Lève une exception si HTTP 500 ou 404 (Erreur technique -> Déclenche le retry)
        
        results[city_info["city"]] = {
            "requested_latitude": city_info["latitude"],
            "requested_longitude": city_info["longitude"],
            "payload": response.json()
        }

    # --- ARCHIVAGE LOCAL DE LA DONNÉE BRUTE ---
    archive_dir = "/opt/airflow/dags/archive_raw"
    os.makedirs(archive_dir, exist_ok=True)
    file_path = os.path.join(archive_dir, f"raw_meteo_{run_id}.json")
    
    with open(file_path, "w") as f:
        json.dump(results, f, indent=4)
        
    logger.info(f"Données brutes archivées avec succès dans : {file_path}")
    return file_path