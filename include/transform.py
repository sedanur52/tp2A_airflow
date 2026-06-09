def transform_weather_data(raw_data):
    """
    Conserve uniquement les champs utiles pour la table cible PostgreSQL.
    Parcourt l'ensemble des plages horaires retournées par l'API.
    """
    transformed = []

    for ville in raw_data.get("villes", []):
        # On boucle sur toutes les heures renvoyées pour extraire l'historique complet
        for i in range(len(ville["time"])):
            transformed.append({
                "ville": ville["ville"],
                "date_mesure": ville["time"][i],
                "temperature": ville["temperature"][i],
                "humidite": ville["humidity"][i],
                "vitesse_vent": ville["wind_speed"][i]
            })

    return transformed