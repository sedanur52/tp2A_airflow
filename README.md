# TP 2B - Pipeline d'Ingestion Météo avec Apache Airflow & PostgreSQL

Ce projet met en place un pipeline de données automatisé (DAG) avec **Apache Airflow** orchestré sous **Docker**. Il extrait les prévisions météo de plusieurs villes via l'API Open-Meteo, transforme les données et les stocke dans une base de données **PostgreSQL**.

---

##  Architecture du Projet

* **`dags/meteo_api_dag.py`** : Le code Python définissant le DAG Airflow et l'enchaînement des tâches.
* **`dags/city.json`** : Fichier de configuration contenant la liste des villes à requêter (Paris, Lyon, Marseille) avec leurs coordonnées géographiques.
* **`scripts_sql/init_db.sql`** : Script d'initialisation créant les tables cibles dans PostgreSQL (`weather_metrics` et `ingestion_logs`).

---

## 🔄 Les Étapes du Pipeline (DAG)

Le DAG `tp2B_meteo_api_postgres` s'exécute quotidiennement (`@daily`) et enchaîne 4 tâches :

1. **`extract_api`** : Lit le fichier `city.json`, appelle l'API Open-Meteo pour chaque ville et pousse les données brutes dans XCom.
2. **`transform_data`** : Récupère les données brutes, extrait les historiques horaires (température, humidité, vent) et les formate.
3. **`load_postgresql`** : Insère les données nettoyées dans la table SQL `weather_metrics`.
4. **`log_ingestion_tracking`** : Écrit une ligne de log dans la table `ingestion_logs` pour assurer la traçabilité du run (statut, nombre de villes).

---


### 1. Démarrer les conteneurs Docker
Ouvrez votre terminal PowerShell à la racine du projet et lancez Airflow et PostgreSQL :
```powershell
docker compose up -d
### la sortie de mes 
docker exec -it tp2a_airflow-postgres-1 psql -U airflow -d airflow -c "SELECT * FROM weather_metrics LIMIT 10;"