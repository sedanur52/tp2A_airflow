-- =============================================================================
-- 1. TABLE CIBLE : Stockage des données météorologiques transformées
-- =============================================================================
CREATE TABLE IF NOT EXISTS weather_metrics (
    id SERIAL PRIMARY KEY,
    ville VARCHAR(100) NOT NULL,
    date_mesure TIMESTAMP NOT NULL,
    temperature FLOAT,
    humidite FLOAT,
    vitesse_vent FLOAT,
    inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- 2. TABLE DE TRAÇABILITÉ : Suivi des exécutions (logs d'ingestion)
-- =============================================================================
CREATE TABLE IF NOT EXISTS ingestion_logs (
    id SERIAL PRIMARY KEY,
    dag_run_id VARCHAR(255) NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    villes_ingerees INT DEFAULT 0,
    statut VARCHAR(50) NOT NULL, -- 'SUCCESS' ou 'FAILED'
    commentaire TEXT,
    logged_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);