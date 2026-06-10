from __future__ import annotations

import logging

logger = logging.getLogger("airflow.task")


def run_quality_check(prepared_rows: list) -> dict:
    """
    Applique les contrôles qualité sur les données transformées.

    Retourne un dict avec :
      - is_valid (bool)  : True si toutes les règles sont respectées
      - city     (str)   : ville fautive, None si tout est valide
      - message  (str)   : description du résultat ou de l'anomalie
    """

    # Règle 0 : Liste non vide
    if not prepared_rows:
        logger.error("Contrôle Qualité échoué : aucune donnée après transformation.")
        return {
            "is_valid": False,
            "city":     "Inconnue",
            "message":  "Aucune donnée générée après transformation.",
        }

    for row in prepared_rows:

        city = row.get("city") or "Inconnue"

        # Règle 1 : Présence des champs obligatoires
        # Correction : row["city"] lève KeyError si la clé est absente ;
        # on utilise .get() pour les deux champs.
        if not row.get("city") or not row.get("observed_at"):
            logger.error(f"Contrôle Qualité échoué pour '{city}' : champ obligatoire manquant.")
            return {
                "is_valid": False,
                "city":     city,
                "message":  "Date d'observation ou nom de ville manquant.",
            }

        # Règle 2 : Bornes de température physiquement plausibles
        temperature = row.get("temperature_c")
    
        if temperature is None or not (-50 <= temperature <= 60):
            logger.error(f"Contrôle Qualité échoué pour '{city}' : température aberrante ({temperature}°C).")
            return {
                "is_valid": False,
                "city":     city,
                "message":  f"Température aberrante ou nulle détectée : {temperature}°C",
            }

        # Règle 3 : Humidité relative dans les bornes [0 %, 100 %]
        humidity = row.get("relative_humidity_pct")
        if humidity is None or not (0 <= humidity <= 100):
            logger.error(f"Contrôle Qualité échoué pour '{city}' : humidité aberrante ({humidity}%).")
            return {
                "is_valid": False,
                "city":     city,
                "message":  f"Humidité relative aberrante ou nulle détectée : {humidity}%",
            }

        # Règle 4 : Vitesse du vent non négative
        wind = row.get("wind_speed_kmh")
        if wind is None or wind < 0:
            logger.error(f"Contrôle Qualité échoué pour '{city}' : vitesse du vent invalide ({wind} km/h).")
            return {
                "is_valid": False,
                "city":     city,
                "message":  f"Vitesse du vent invalide : {wind} km/h",
            }

    logger.info(f"Contrôle Qualité validé avec succès pour {len(prepared_rows)} ville(s).")
    return {
        "is_valid": True,
        "city":     None,
        "message":  "Données conformes.",
    }