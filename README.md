# TP 5 — Industrialisation d'un pipeline Airflow Open-Meteo

**Auteur :** Sedanur  
**DAG ID :** `tp5_meteo_industrial_pipeline`  
**Version Airflow :** 2.7.0  
**Base de données métier :** PostgreSQL 16 (`weather_db`, port 5433)

---

## Description du pipeline

Ce pipeline Airflow récupère des données météo en temps réel depuis l'API publique
[Open-Meteo](https://open-meteo.com/) pour plusieurs villes configurables, les archive
localement, les transforme, les soumet à un contrôle qualité, puis les charge dans
PostgreSQL ou trace l'anomalie détectée selon le résultat du contrôle.

L'ensemble du pipeline est conçu pour être **robuste**, **idempotent**, **observable**
et **relançable sans incohérence**.

---

## Schéma du workflow

```
┌─────────────────────┐
│  extract_and_archive │  Appel API Open-Meteo + archivage JSON brut
└──────────┬──────────┘
           │
┌──────────▼──────────┐
│    transform_data    │  Mise à plat des données pour PostgreSQL
└──────────┬──────────┘
           │
┌──────────▼──────────┐
│    quality_gate      │  Contrôle qualité + branchement conditionnel
└────┬────────────┬───┘
     │            │
     │ is_valid   │ not valid
     │            │
┌────▼────┐  ┌────▼──────────────┐
│  load_  │  │  log_quality_     │
│postgres │  │  alert            │
└────┬────┘  └───────────────────┘
     │
┌────▼────────────────┐
│ log_success_tracking │  Traçabilité du succès dans ingestion_runs
└─────────────────────┘
```

---

## Structure du projet

```
tp2A_airflow/
├── dags/
│   ├── tp5_meteo_industrial.py   # DAG principal
│   ├── api_client.py             # Module extraction & archivage
│   ├── transform.py              # Module transformation
│   ├── quality.py                # Module contrôle qualité
│   └── archive_raw/              # Fichiers JSON bruts archivés (auto-créé)
├── scripts_sql/
│   └── init_db.sql               # Initialisation des tables PostgreSQL
├── docker-compose.yaml
└── README.md
```

---

## Connexions Airflow utilisées

| Conn ID            | Type       | Host              | Port | Login        | Password     | Schema     |
|--------------------|------------|-------------------|------|--------------|--------------|------------|
| `postgres_weather` | PostgreSQL | `postgres_weather`| 5432 | `weather_user` | `weather_pass` | `weather_db` |

> ⚠️ Le port à renseigner dans Airflow est `5432` (port interne Docker), et non `5433`
> (port exposé sur l'hôte).

---

## Variables Airflow utilisées

Aucune variable Airflow globale n'est utilisée. La configuration des villes est
passée directement via le paramètre `params` du DAG, configurable à chaque
déclenchement manuel.

---

## Description des tâches du DAG

| Tâche | Type | Description |
|---|---|---|
| `extract_and_archive` | `@task` | Appelle l'API Open-Meteo pour chaque ville, archive la réponse brute en JSON dans `/opt/airflow/dags/archive_raw/raw_meteo_{run_id}.json` |
| `transform_data` | `@task` | Lit le fichier archivé et produit une liste de dictionnaires plats prêts à l'insertion PostgreSQL |
| `quality_gate` | `BranchPythonOperator` | Exécute les règles de contrôle qualité et oriente le flux vers `load_postgresql` ou `log_quality_alert` |
| `load_postgresql` | `@task` | Charge les données dans `weather_observations` via UPSERT idempotent |
| `log_success_tracking` | `@task` | Enregistre une ligne SUCCESS dans `ingestion_runs` |
| `log_quality_alert` | `@task` | Enregistre l'anomalie détectée dans `quality_alerts` |

---

## Stratégie de robustesse

- **Retries :** 2 tentatives automatiques en cas d'échec technique (erreur réseau, timeout API)
- **Retry delay :** 1 minute entre chaque tentative
- **Timeout HTTP :** 10 secondes sur chaque appel Open-Meteo (`requests.get(..., timeout=10)`)
- **`raise_for_status()`** : toute réponse HTTP 4xx/5xx lève une exception et déclenche le retry
- **Défense en profondeur :** les contraintes `CHECK` de PostgreSQL rejettent les valeurs aberrantes même si le contrôle qualité applicatif est contourné

---

## Stratégie d'idempotence

L'idempotence est garantie à deux niveaux :

**Au niveau SQL**, la table `weather_observations` possède une contrainte `UNIQUE (city, observed_at)`.
Le chargement utilise un `INSERT ... ON CONFLICT DO UPDATE` (UPSERT) : relancer le même
run met à jour les valeurs existantes au lieu de créer des doublons.

**Au niveau de l'archivage**, le fichier JSON brut est nommé `raw_meteo_{run_id}.json`.
Un même `run_id` écrase le fichier précédent sans en créer un nouveau.

---

## Contrôles qualité mis en place

Les règles sont appliquées dans `quality.py` par la fonction `run_quality_check()` :

| Règle | Description |
|---|---|
| Règle 0 | La liste de données transformées ne doit pas être vide |
| Règle 1 | Les champs `city` et `observed_at` doivent être présents et non nuls |
| Règle 2 | La température doit être comprise entre -50 °C et +60 °C |
| Règle 3 | L'humidité relative doit être comprise entre 0 % et 100 % |
| Règle 4 | La vitesse du vent doit être ≥ 0 km/h |

---

## Règle de branchement conditionnel

Le `BranchPythonOperator` (`quality_gate`) évalue le rapport retourné par
`run_quality_check()` :

- Si `report["is_valid"] == True` → branche vers **`load_postgresql`** (chemin nominal)
- Si `report["is_valid"] == False` → branche vers **`log_quality_alert`** (chemin d'alerte)

Les tâches du chemin non sélectionné sont automatiquement marquées **skipped** par Airflow.
Le `trigger_rule="none_failed_min_one_success"` appliqué sur chaque tâche terminale
permet à chaque chemin de s'exécuter indépendamment sans être bloqué par les skips.

---

## Description des logs produits

Chaque module Python utilise `logging` pour produire des logs visibles dans
l'interface Airflow (onglet **Logs** de chaque tâche) :

| Module | Niveau | Message type |
|---|---|---|
| `api_client.py` | INFO | `Extraction API Open-Meteo pour la ville : Paris` |
| `api_client.py` | INFO | `Données brutes archivées avec succès dans : /opt/airflow/dags/archive_raw/raw_meteo_{run_id}.json` |
| `transform.py` | WARNING | `Bloc 'current' absent pour la ville '{city}' — ligne ignorée.` |
| `transform.py` | INFO | `Transformation terminée : 3 ville(s) structurée(s).` |
| `quality.py` | ERROR | `Contrôle Qualité échoué pour '{city}' : température aberrante (X°C).` |
| `quality.py` | INFO | `Contrôle Qualité validé avec succès pour 3 ville(s).` |

---

## Description des tables PostgreSQL

### `weather_observations`
Stocke les observations météo validées et chargées.

| Colonne | Type | Description |
|---|---|---|
| `id` | SERIAL | Clé primaire auto-incrémentée |
| `city` | VARCHAR(100) | Nom de la ville |
| `source` | VARCHAR(50) | Source de la donnée (`open-meteo`) |
| `requested_latitude` | NUMERIC(8,4) | Latitude demandée |
| `requested_longitude` | NUMERIC(8,4) | Longitude demandée |
| `observed_at` | TIMESTAMP | Horodatage de l'observation (clé d'idempotence) |
| `temperature_c` | NUMERIC(5,2) | Température en °C |
| `relative_humidity_pct` | SMALLINT | Humidité relative en % |
| `wind_speed_kmh` | NUMERIC(6,2) | Vitesse du vent en km/h |
| `weather_code` | SMALLINT | Code météo WMO |
| `run_id` | VARCHAR(200) | Identifiant du run Airflow |
| `ingested_at` | TIMESTAMP | Horodatage d'ingestion (DEFAULT NOW()) |

Contrainte d'idempotence : `UNIQUE (city, observed_at)`

---

### `ingestion_runs`
Trace chaque exécution ayant atteint le chargement avec succès.

| Colonne | Type | Description |
|---|---|---|
| `run_id` | VARCHAR(200) | Identifiant unique du run (PK) |
| `dag_id` | VARCHAR(200) | Identifiant du DAG |
| `city_count` | SMALLINT | Nombre de villes traitées |
| `row_count` | SMALLINT | Nombre de lignes chargées |
| `status` | VARCHAR(30) | Statut (`SUCCESS`) |
| `execution_date` | TIMESTAMP | Date d'exécution du DAG |
| `inserted_at` | TIMESTAMP | Date d'insertion du log |

---

### `quality_alerts`
Trace chaque anomalie détectée par le contrôle qualité.

| Colonne | Type | Description |
|---|---|---|
| `id` | SERIAL | Clé primaire auto-incrémentée |
| `run_id` | VARCHAR(200) | Identifiant du run fautif |
| `execution_date` | TIMESTAMP | Date d'exécution du DAG |
| `faulty_city` | VARCHAR(100) | Ville ayant déclenché l'anomalie |
| `error_message` | TEXT | Description de l'anomalie |
| `detected_at` | TIMESTAMP | Horodatage de détection |

Contrainte d'idempotence : `UNIQUE (run_id, faulty_city)`

---

## Preuves d'exécution

### Cas nominal
Le DAG `tp5_meteo_industrial_pipeline` a été déclenché manuellement via l'interface
Airflow. Les tâches se sont enchaînées dans l'ordre suivant :

```
extract_and_archive → transform_data → quality_gate → load_postgresql → log_success_tracking
```

> 📷 *(Ajouter ici screenshot de la grille Airflow avec toutes les tâches en vert)*

> 📷 *(Ajouter ici screenshot du contenu de la table `weather_observations`)*

> 📷 *(Ajouter ici screenshot du contenu de la table `ingestion_runs`)*

---

### Cas d'anomalie qualité
Pour simuler une anomalie, la règle de température dans `quality.py` a été modifiée
temporairement pour rejeter toutes les températures supérieures à 0 °C.

Le pipeline a détecté l'anomalie, skippé `load_postgresql` et exécuté `log_quality_alert`.

> 📷 *(Ajouter ici screenshot de la grille Airflow avec le chemin d'alerte)*

> 📷 *(Ajouter ici screenshot du contenu de la table `quality_alerts`)*

---

### Cas de relance (idempotence)
Le même DAG a été relancé une seconde fois avec le même `run_id` ou les mêmes
horodatages d'observation. Aucun doublon n'a été créé dans `weather_observations`
grâce au UPSERT sur `(city, observed_at)`.

> 📷 *(Ajouter ici screenshot montrant le même nombre de lignes avant et après la relance)*

---

## Limites du travail rendu

- Le pipeline traite les villes séquentiellement (une par une dans la boucle `api_client.py`). Une parallélisation via le `Dynamic Task Mapping` d'Airflow serait plus performante pour un grand nombre de villes.
- Le contrôle qualité s'arrête à la première anomalie détectée. Une version plus complète collecterait toutes les anomalies avant de décider du branchement.
- L'archivage local (`/opt/airflow/dags/archive_raw/`) n'est pas externalisé (pas de S3, GCS ou stockage distant). En production, un stockage objet serait préférable.
- Le `run_id` utilisé comme clé dans `ingestion_runs` suppose qu'un run ne sera tracé qu'une seule fois. En cas de retry du DAG entier avec le même `run_id`, l'INSERT échouerait (contrainte PRIMARY KEY).