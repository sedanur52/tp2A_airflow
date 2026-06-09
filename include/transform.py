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