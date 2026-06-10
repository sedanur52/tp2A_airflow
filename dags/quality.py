import logging

logger = logging.getLogger("airflow.task")

def run_quality_check(prepared_rows: list) -> dict:
    """Applique les contrôles qualité sur les données transformées (Règles du TP 1)."""
    if not prepared_rows:
        return {"is_valid": False, "city": "Inconnue", "message": "Aucune donnée générée après transformation."}
        
    for row in prepared_rows:
        # Règle 1 : Présence des champs obligatoires (Métadonnées)
        if not row["city"] or not row["observed_at"]:
            return {"is_valid": False, "city": row.get("city", "Inconnue"), "message": "Date d'observation ou nom de ville manquant."}
            
        # Règle 2 : Bornes de température (Détection d'anomalies de capteurs/API)
        if row["temperature_c"] is None or not (-50 <= row["temperature_c"] <= 60):
            return {"is_valid": False, "city": row["city"], "message": f"Température aberrante ou nulle détectée : {row['temperature_c']}°C"}
            
    logger.info("Contrôle Qualité validé avec succès pour toutes les données.")
    return {"is_valid": True, "city": None, "message": "Données conformes."}