-- ============================================================================
-- WATER QUALITY MONITORING - DATA WAREHOUSE SCHEMA
-- ============================================================================

-- Tabla RAW: Datos sin procesar de los sensores
CREATE TABLE IF NOT EXISTS raw_water_data (
    id SERIAL PRIMARY KEY,
    station_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    latitude DECIMAL(10, 7),
    longitude DECIMAL(10, 7),
    ph DECIMAL(4, 2),
    dissolved_oxygen DECIMAL(6, 2),
    turbidity DECIMAL(8, 2),
    temperature DECIMAL(5, 2),
    conductivity DECIMAL(8, 2),
    nitrate DECIMAL(6, 3),
    phosphate DECIMAL(6, 3),
    heavy_metals DECIMAL(6, 4),
    battery_level DECIMAL(5, 2),
    signal_strength INT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    file_source VARCHAR(255)
);

CREATE INDEX idx_raw_station_time ON raw_water_data(station_id, timestamp);
CREATE INDEX idx_raw_timestamp ON raw_water_data(timestamp);

-- Tabla CLEAN: Datos validados y normalizados
CREATE TABLE IF NOT EXISTS clean_water_data (
    id SERIAL PRIMARY KEY,
    station_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    latitude DECIMAL(10, 7),
    longitude DECIMAL(10, 7),
    ph DECIMAL(4, 2),
    dissolved_oxygen DECIMAL(6, 2),
    turbidity DECIMAL(8, 2),
    temperature DECIMAL(5, 2),
    conductivity DECIMAL(8, 2),
    nitrate DECIMAL(6, 3),
    phosphate DECIMAL(6, 3),
    heavy_metals DECIMAL(6, 4),
    water_quality_index DECIMAL(5, 2),  -- Índice calculado
    quality_category VARCHAR(20),        -- Excelente/Bueno/Aceptable/Malo/Muy Malo
    is_anomaly BOOLEAN DEFAULT FALSE,
    anomaly_reason TEXT,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_clean_station_time ON clean_water_data(station_id, timestamp);
CREATE INDEX idx_clean_quality ON clean_water_data(quality_category);
CREATE INDEX idx_clean_anomaly ON clean_water_data(is_anomaly);

-- Tabla de agregaciones diarias
CREATE TABLE IF NOT EXISTS daily_water_stats (
    id SERIAL PRIMARY KEY,
    date DATE NOT NULL,
    station_id VARCHAR(50) NOT NULL,
    total_readings INT,
    avg_ph DECIMAL(4, 2),
    avg_dissolved_oxygen DECIMAL(6, 2),
    avg_turbidity DECIMAL(8, 2),
    avg_temperature DECIMAL(5, 2),
    avg_conductivity DECIMAL(8, 2),
    avg_nitrate DECIMAL(6, 3),
    avg_phosphate DECIMAL(6, 3),
    avg_heavy_metals DECIMAL(6, 4),
    avg_wqi DECIMAL(5, 2),
    anomaly_count INT,
    excellent_readings INT,
    good_readings INT,
    acceptable_readings INT,
    poor_readings INT,
    very_poor_readings INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date, station_id)
);

CREATE INDEX idx_daily_date_station ON daily_water_stats(date, station_id);

-- Tabla de alertas de calidad
CREATE TABLE IF NOT EXISTS quality_alerts (
    id SERIAL PRIMARY KEY,
    station_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    alert_type VARCHAR(50),  -- critical_ph, low_oxygen, high_turbidity, etc.
    parameter_name VARCHAR(50),
    measured_value DECIMAL(10, 4),
    threshold_value DECIMAL(10, 4),
    severity VARCHAR(20),    -- low, medium, high, critical
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_alerts_station ON quality_alerts(station_id);
CREATE INDEX idx_alerts_timestamp ON quality_alerts(timestamp);
CREATE INDEX idx_alerts_severity ON quality_alerts(severity);

-- Tabla de metadatos de estaciones
CREATE TABLE IF NOT EXISTS station_metadata (
    station_id VARCHAR(50) PRIMARY KEY,
    station_name VARCHAR(255),
    latitude DECIMAL(10, 7),
    longitude DECIMAL(10, 7),
    watershed VARCHAR(100),
    elevation_meters INT,
    installation_date DATE,
    sensor_type VARCHAR(100),
    is_active BOOLEAN DEFAULT TRUE,
    last_maintenance DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Data Mart: Vista consolidada para análisis
CREATE TABLE IF NOT EXISTS water_quality_mart (
    id SERIAL PRIMARY KEY,
    date DATE NOT NULL,
    station_id VARCHAR(50) NOT NULL,
    station_name VARCHAR(255),
    watershed VARCHAR(100),
    latitude DECIMAL(10, 7),
    longitude DECIMAL(10, 7),
    total_readings INT,
    avg_wqi DECIMAL(5, 2),
    quality_category VARCHAR(20),
    avg_ph DECIMAL(4, 2),
    avg_dissolved_oxygen DECIMAL(6, 2),
    avg_turbidity DECIMAL(8, 2),
    avg_temperature DECIMAL(5, 2),
    anomaly_count INT,
    alert_count INT,
    compliance_rate DECIMAL(5, 2),  -- % de lecturas dentro de normas
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date, station_id)
);

CREATE INDEX idx_mart_date ON water_quality_mart(date);
CREATE INDEX idx_mart_station ON water_quality_mart(station_id);
CREATE INDEX idx_mart_quality ON water_quality_mart(quality_category);

-- Log de ejecuciones del pipeline
CREATE TABLE IF NOT EXISTS pipeline_execution_log (
    id SERIAL PRIMARY KEY,
    execution_date TIMESTAMP NOT NULL,
    dag_id VARCHAR(100),
    task_id VARCHAR(100),
    status VARCHAR(20),  -- success, failed, running
    records_processed INT,
    records_failed INT,
    execution_time_seconds INT,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_log_execution_date ON pipeline_execution_log(execution_date);
CREATE INDEX idx_log_status ON pipeline_execution_log(status);

-- Vista para análisis de tendencias
CREATE OR REPLACE VIEW water_quality_trends AS
SELECT 
    date,
    station_id,
    avg_wqi,
    quality_category,
    AVG(avg_wqi) OVER (
        PARTITION BY station_id 
        ORDER BY date 
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS wqi_7day_avg,
    anomaly_count,
    compliance_rate
FROM water_quality_mart
ORDER BY date DESC, station_id;

-- Vista de alertas activas
CREATE OR REPLACE VIEW active_alerts AS
SELECT 
    qa.*,
    sm.station_name,
    sm.watershed
FROM quality_alerts qa
LEFT JOIN station_metadata sm ON qa.station_id = sm.station_id
WHERE qa.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
ORDER BY qa.severity DESC, qa.timestamp DESC;