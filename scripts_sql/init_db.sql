-- ============================================================================
-- SCRIPT D'INITIALISATION DES TABLES - TP 5 INDUSTRIALISATION
-- À exécuter sur la base métier : weather_db (Port 5433)
-- ============================================================================

-- 1. Table des observations météo nettoyées et validées
CREATE TABLE IF NOT EXISTS weather_observations (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    source VARCHAR(50) NOT NULL,
    requested_latitude NUMERIC(8,4) NOT NULL,
    requested_longitude NUMERIC(8,4) NOT NULL,
    observed_at TIMESTAMP NOT NULL,
    temperature_c NUMERIC(5,2),
    relative_humidity_pct INT,
    wind_speed_kmh NUMERIC(5,2),
    weather_code INT,
    ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    run_id VARCHAR(150) NOT NULL,
    
    -- CONTRAINTE CLÉ POUR L'IDEMPOTENCE :
    -- Empêche la création de doublons si on relance le même run ou les mêmes heures.
    CONSTRAINT unique_city_observation UNIQUE (city, observed_at)
);

-- 2. Table de traçabilité des exécutions réussies (Chemin Nominal - TP 4 / TP 5)
CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id VARCHAR(150) PRIMARY KEY,
    dag_id VARCHAR(150) NOT NULL,
    city_count INT NOT NULL,
    row_count INT NOT NULL,
    status VARCHAR(30) NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    inserted_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- 3. Table de traçabilité des anomalies de qualité (Chemin d'Alerte - Exigence TP 5 / TP 1)
CREATE TABLE IF NOT EXISTS quality_alerts (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(150) NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    faulty_city VARCHAR(100),
    error_message TEXT NOT NULL,
    detected_at TIMESTAMP NOT NULL DEFAULT NOW()
);