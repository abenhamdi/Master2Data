-- Script d'initialisation TimescaleDB
-- Crée les tables et hypertables pour stocker les événements IoT

-- Extension TimescaleDB
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Table pour les événements enrichis
CREATE TABLE IF NOT EXISTS iot_enriched_events (
    event_id UUID PRIMARY KEY,
    sensor_id VARCHAR(100) NOT NULL,
    sensor_type VARCHAR(50) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    processing_timestamp TIMESTAMPTZ NOT NULL,
    
    -- Location
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    district VARCHAR(100),
    
    -- Measurements
    pm25 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    noise_level DOUBLE PRECISION,
    vehicle_count INTEGER,
    energy_consumption DOUBLE PRECISION,
    
    -- Status
    status VARCHAR(20),
    battery_level INTEGER,
    
    -- Anomaly Detection
    is_anomaly BOOLEAN DEFAULT FALSE,
    anomaly_type VARCHAR(50),
    anomaly_score DOUBLE PRECISION,
    confidence DOUBLE PRECISION,
    
    -- Alert
    alert_level VARCHAR(20) DEFAULT 'none',
    
    -- LLM Enrichment
    llm_recommendation TEXT,
    llm_model VARCHAR(50),
    llm_tokens_consumed INTEGER,
    llm_latency_ms BIGINT,
    llm_cache_hit BOOLEAN,
    
    -- Processing Metadata
    correlation_id VARCHAR(100),
    flink_job_id VARCHAR(100),
    processing_time_ms BIGINT,
    
    -- Indexes
    CONSTRAINT valid_alert_level CHECK (alert_level IN ('none', 'info', 'warning', 'critical'))
);

-- Créer une hypertable (partitionnement automatique par temps)
SELECT create_hypertable('iot_enriched_events', 'timestamp', if_not_exists => TRUE);

-- Créer des index pour les requêtes fréquentes
CREATE INDEX IF NOT EXISTS idx_sensor_id ON iot_enriched_events (sensor_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_sensor_type ON iot_enriched_events (sensor_type, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_district ON iot_enriched_events (district, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_anomaly ON iot_enriched_events (is_anomaly, timestamp DESC) WHERE is_anomaly = TRUE;
CREATE INDEX IF NOT EXISTS idx_alert_level ON iot_enriched_events (alert_level, timestamp DESC) WHERE alert_level != 'none';

-- Table pour les alertes
CREATE TABLE IF NOT EXISTS iot_alerts (
    alert_id UUID PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    sensor_id VARCHAR(100) NOT NULL,
    sensor_type VARCHAR(50) NOT NULL,
    
    -- Location
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    district VARCHAR(100),
    
    -- Alert Details
    alert_level VARCHAR(20) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,
    description TEXT,
    recommendation TEXT,
    
    -- Acknowledgement
    acknowledged BOOLEAN DEFAULT FALSE,
    acknowledged_by VARCHAR(100),
    acknowledged_at TIMESTAMPTZ,
    
    -- Metadata
    correlation_id VARCHAR(100),
    
    CONSTRAINT valid_alert_level_alerts CHECK (alert_level IN ('warning', 'critical'))
);

-- Créer une hypertable pour les alertes
SELECT create_hypertable('iot_alerts', 'timestamp', if_not_exists => TRUE);

-- Index pour les alertes
CREATE INDEX IF NOT EXISTS idx_alerts_sensor ON iot_alerts (sensor_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_level ON iot_alerts (alert_level, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_acknowledged ON iot_alerts (acknowledged, timestamp DESC) WHERE acknowledged = FALSE;

-- Politique de rétention automatique (optionnel)
-- Supprimer les événements enrichis après 90 jours
SELECT add_retention_policy('iot_enriched_events', INTERVAL '90 days', if_not_exists => TRUE);

-- Garder les alertes pendant 1 an
SELECT add_retention_policy('iot_alerts', INTERVAL '365 days', if_not_exists => TRUE);

-- Compression automatique des chunks anciens (> 7 jours)
ALTER TABLE iot_enriched_events SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'sensor_id',
    timescaledb.compress_orderby = 'timestamp DESC'
);

SELECT add_compression_policy('iot_enriched_events', INTERVAL '7 days', if_not_exists => TRUE);

-- Vue matérialisée pour les statistiques par capteur (refresh toutes les heures)
CREATE MATERIALIZED VIEW IF NOT EXISTS sensor_statistics AS
SELECT
    sensor_id,
    sensor_type,
    district,
    time_bucket('1 hour', timestamp) AS hour,
    COUNT(*) AS event_count,
    COUNT(*) FILTER (WHERE is_anomaly = TRUE) AS anomaly_count,
    AVG(pm25) AS avg_pm25,
    MAX(pm25) AS max_pm25,
    AVG(temperature) AS avg_temperature,
    AVG(battery_level) AS avg_battery_level
FROM iot_enriched_events
GROUP BY sensor_id, sensor_type, district, hour;

-- Index sur la vue matérialisée
CREATE INDEX IF NOT EXISTS idx_sensor_stats ON sensor_statistics (sensor_id, hour DESC);

-- Fonction pour rafraîchir la vue matérialisée (appelée par un cron job)
CREATE OR REPLACE FUNCTION refresh_sensor_statistics()
RETURNS void AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY sensor_statistics;
END;
$$ LANGUAGE plpgsql;

-- Afficher les informations sur les hypertables
SELECT * FROM timescaledb_information.hypertables;

-- Message de confirmation
DO $$
BEGIN
    RAISE NOTICE 'TimescaleDB initialisé avec succès !';
    RAISE NOTICE 'Tables créées: iot_enriched_events, iot_alerts';
    RAISE NOTICE 'Hypertables configurées avec compression et rétention automatique';
END $$;

