# TP5


## Architecture du projet


│
├── dags/
│   └── tp5_meteo_industrial.py
    └── api_client.py
    └── transform.py
    └── quality.py

├── script_sql/
│   └──init_db.sql
│
│
├── include/
│   └── __init__.py
│
├── logs/
├── plugins/
├── docker-compose.yaml
└── README.md
```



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
tp5tp5_meteo_industrial_pipeline
``
`

## utiliser la commande : 
Get-Content scripts_sql/init_db.sql | docker compose exec -T postgres_weather psql -U weather_user -d weather_db


resultat :

time="2026-06-10T10:59:01+02:00" level=warning msg="The \"AIRFLOW_UID\" variable is not set. Defaulting to a blank string."
time="2026-06-10T10:59:01+02:00" level=warning msg="The \"AIRFLOW_UID\" variable is not set. Defaulting to a blank string."
time="2026-06-10T10:59:01+02:00" level=warning msg="C:\\Users\\sedan\\tp2A_airflow\\docker-compose.yaml: the attribute `version` is obsolete, it will be ignored, please remove it to avoid potential confusion"
CREATE TABLE
CREATE TABLE
CREATE TABLE
