# TP2A - Ingestion API Météo avec Airflow

## Objectif

Récupérer des données météorologiques depuis l'API Open-Meteo pour plusieurs villes, transformer les données utiles puis générer un aperçu exploitable.

## Architecture du projet

```text
TP2A_AIRFLOW/
│
├── dags/
│   └── meteo_api_dag.py
│
├── include/
│   ├── city.json
│   └── transform.py
│
├── output/
│   └── preview.json
│
├── logs/
├── plugins/
├── docker-compose.yaml
└── README.md
```

## Données sources

Le fichier `city.json` contient la liste des villes à interroger :

```json
[
  { "city": "Paris", "lat": 48.8566, "lon": 2.3522 },
  { "city": "Lyon", "lat": 45.7640, "lon": 4.8357 },
  { "city": "Marseille", "lat": 43.2965, "lon": 5.3698 }
]
```

## Fonctionnement du DAG

Le DAG est composé de trois étapes :

### 1. extract_api

- Lecture du fichier `city.json`
- Appel de l'API Open-Meteo pour chaque ville
- Récupération des données météo

### 2. transform_data

Transformation des données brutes pour ne conserver que les champs utiles :

- ville
- date_mesure
- temperature
- humidite
- vitesse_vent

### 3. save_json

Sauvegarde des données préparées dans :

```text
output/preview.json
```
j'ai eu un problem à cette étape
## DAG

```text
extract_api
      ↓
transform_data
      ↓
save_json
```

## Champs retenus

| Champ | Description |
|---------|---------|
| ville | Nom de la ville |
| date_mesure | Date de la mesure |
| temperature | Température en °C |
| humidite | Humidité relative (%) |
| vitesse_vent | Vitesse du vent |

## Exécution

Démarrer Airflow :

```bash
docker compose up -d
```

Accéder à l'interface :

```text
http://localhost:8080
```

Activer puis lancer le DAG :

```text
tp2A_meteo_api
```

## Exemple de résultat

```json
[
  {
    "ville": "Paris",
    "date_mesure": "2025-06-16T00:00",
    "temperature": 18.7,
    "humidite": 75,
    "vitesse_vent": 10.2
  },
  {
    "ville": "Lyon",
    "date_mesure": "2025-06-16T00:00",
    "temperature": 20.1,
    "humidite": 68,
    "vitesse_vent": 8.4
  },
  {
    "ville": "Marseille",
    "date_mesure": "2025-06-16T00:00",
    "temperature": 23.5,
    "humidite": 60,
    "vitesse_vent": 15.8
  }
]
```

## Livrables

- DAG Airflow
- Fichier de configuration des villes
- Module de transformation
- Aperçu des données préparées
- Documentation du projet