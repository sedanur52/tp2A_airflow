-- ============================================================================
-- SCRIPT D'INITIALISATION DES TABLES - TP 5 INDUSTRIALISATION
-- Base métier : weather_db (Port 5433)
-- Idempotent : peut être rejoué sans erreur grâce aux IF NOT EXISTS
-- ============================================================================

-- ============================================================================
-- 1. OBSERVATIONS MÉTÉO
--    Stocke les données nettoyées et validées par le pipeline.
--    Contrainte UNIQUE (city, observed_at) : garantit l'idempotence des
--    chargements — un UPSERT sur ce couple ne crée jamais de doublon.
-- ============================================================================
CREATE TABLE IF NOT EXISTS weather_observations (
    id                    SERIAL          PRIMARY KEY,
    city                  VARCHAR(100)    NOT NULL,
    source                VARCHAR(50)     NOT NULL,
    requested_latitude    NUMERIC(8, 4)   NOT NULL,
    requested_longitude   NUMERIC(8, 4)   NOT NULL,
    observed_at           TIMESTAMP       NOT NULL,
    temperature_c         NUMERIC(5, 2),
    relative_humidity_pct SMALLINT        CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    wind_speed_kmh        NUMERIC(6, 2)   CHECK (wind_speed_kmh >= 0),
    weather_code          SMALLINT,
    run_id                VARCHAR(200)    NOT NULL,
    ingested_at           TIMESTAMP       NOT NULL DEFAULT NOW(),

    -- Clé métier pour l'idempotence : une ville ne peut avoir qu'une seule
    -- observation par horodatage. Le UPSERT du DAG s'appuie sur cette contrainte.
    CONSTRAINT uq_weather_city_observed_at UNIQUE (city, observed_at)
);

-- Index sur run_id : accélère les requêtes de traçabilité par exécution
CREATE INDEX IF NOT EXISTS idx_weather_run_id
    ON weather_observations (run_id);

-- Index sur observed_at : accélère les requêtes temporelles
CREATE INDEX IF NOT EXISTS idx_weather_observed_at
    ON weather_observations (observed_at DESC);

-- ============================================================================
-- 2. TRAÇABILITÉ DES EXÉCUTIONS RÉUSSIES (Chemin Nominal)
--    Une ligne par run_id ayant atteint le chargement avec succès.
--    run_id est la clé primaire : un run ne peut être tracé qu'une seule fois.
-- ============================================================================
CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id         VARCHAR(200)   PRIMARY KEY,
    dag_id         VARCHAR(200)   NOT NULL,
    city_count     SMALLINT       NOT NULL CHECK (city_count > 0),
    row_count      SMALLINT       NOT NULL CHECK (row_count >= 0),
    status         VARCHAR(30)    NOT NULL DEFAULT 'SUCCESS',
    execution_date TIMESTAMP      NOT NULL,
    inserted_at    TIMESTAMP      NOT NULL DEFAULT NOW()
);

-- ============================================================================
-- 3. TRAÇABILITÉ DES ANOMALIES QUALITÉ (Chemin d'Alerte)
--    Une ligne par run_id ayant déclenché le contrôle qualité négatif.
--    Plusieurs anomalies peuvent exister pour un même run (une par ville).
-- ============================================================================
CREATE TABLE IF NOT EXISTS quality_alerts (
    id             SERIAL          PRIMARY KEY,
    run_id         VARCHAR(200)    NOT NULL,
    execution_date TIMESTAMP       NOT NULL,
    faulty_city    VARCHAR(100),
    error_message  TEXT            NOT NULL,
    detected_at    TIMESTAMP       NOT NULL DEFAULT NOW(),

    -- Contrainte : on ne trace pas deux fois la même anomalie pour le même run
    CONSTRAINT uq_alert_run_city UNIQUE (run_id, faulty_city)
);

-- Index sur run_id : facilite la jointure avec ingestion_runs pour le diagnostic
CREATE INDEX IF NOT EXISTS idx_alerts_run_id
    ON quality_alerts (run_id);