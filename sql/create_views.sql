-- ============================================================================
-- WATER QUALITY MONITORING - ANALYTICAL VIEWS
-- ============================================================================

-- Vista: Tendencias de calidad del agua
CREATE OR REPLACE VIEW water_quality_trends AS
SELECT 
    date,
    station_id,
    station_name,
    watershed,
    avg_wqi,
    quality_category,
    -- Media móvil de 7 días
    AVG(avg_wqi) OVER (
        PARTITION BY station_id 
        ORDER BY date 
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS wqi_7day_avg,
    -- Media móvil de 30 días
    AVG(avg_wqi) OVER (
        PARTITION BY station_id 
        ORDER BY date 
        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ) AS wqi_30day_avg,
    anomaly_count,
    alert_count,
    compliance_rate,
    -- Tendencia (diferencia vs día anterior)
    avg_wqi - LAG(avg_wqi) OVER (
        PARTITION BY station_id 
        ORDER BY date
    ) AS wqi_daily_change
FROM water_quality_mart
ORDER BY date DESC, station_id;

-- Vista: Alertas activas (últimas 24 horas)
CREATE OR REPLACE VIEW active_alerts AS
SELECT 
    qa.id,
    qa.station_id,
    sm.station_name,
    sm.watershed,
    qa.timestamp,
    qa.alert_type,
    qa.parameter_name,
    qa.measured_value,
    qa.threshold_value,
    qa.severity,
    qa.description,
    qa.created_at,
    -- Tiempo transcurrido desde la alerta
    EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - qa.timestamp))/3600 AS hours_since_alert
FROM quality_alerts qa
LEFT JOIN station_metadata sm ON qa.station_id = sm.station_id
WHERE qa.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
ORDER BY 
    CASE qa.severity
        WHEN 'critical' THEN 1
        WHEN 'high' THEN 2
        WHEN 'medium' THEN 3
        ELSE 4
    END,
    qa.timestamp DESC;

-- Vista: Resumen por cuenca hidrográfica
CREATE OR REPLACE VIEW watershed_summary AS
SELECT 
    watershed,
    COUNT(DISTINCT station_id) AS total_stations,
    COUNT(*) AS total_measurements,
    ROUND(AVG(avg_wqi), 2) AS avg_water_quality,
    ROUND(AVG(compliance_rate), 2) AS avg_compliance_rate,
    SUM(anomaly_count) AS total_anomalies,
    SUM(alert_count) AS total_alerts,
    -- Distribución de categorías
    SUM(CASE WHEN quality_category = 'Excelente' THEN 1 ELSE 0 END) AS excellent_days,
    SUM(CASE WHEN quality_category = 'Buena' THEN 1 ELSE 0 END) AS good_days,
    SUM(CASE WHEN quality_category = 'Aceptable' THEN 1 ELSE 0 END) AS acceptable_days,
    SUM(CASE WHEN quality_category = 'Mala' THEN 1 ELSE 0 END) AS poor_days,
    SUM(CASE WHEN quality_category = 'Muy Mala' THEN 1 ELSE 0 END) AS very_poor_days,
    MIN(date) AS earliest_date,
    MAX(date) AS latest_date
FROM water_quality_mart
GROUP BY watershed
ORDER BY avg_water_quality DESC;

-- Vista: Estaciones con peor rendimiento
CREATE OR REPLACE VIEW worst_performing_stations AS
SELECT 
    station_id,
    station_name,
    watershed,
    COUNT(*) AS days_monitored,
    ROUND(AVG(avg_wqi), 2) AS avg_wqi,
    ROUND(AVG(compliance_rate), 2) AS avg_compliance,
    SUM(anomaly_count) AS total_anomalies,
    SUM(alert_count) AS total_alerts,
    -- Porcentaje de días malos o muy malos
    ROUND(
        100.0 * SUM(CASE WHEN quality_category IN ('Mala', 'Muy Mala') THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS pct_poor_days,
    MAX(date) AS last_measurement_date
FROM water_quality_mart
GROUP BY station_id, station_name, watershed
HAVING AVG(avg_wqi) < 70 OR 
       SUM(CASE WHEN quality_category IN ('Mala', 'Muy Mala') THEN 1 ELSE 0 END) > 5
ORDER BY avg_wqi ASC, total_alerts DESC
LIMIT 20;

-- Vista: Estaciones con mejor rendimiento
CREATE OR REPLACE VIEW best_performing_stations AS
SELECT 
    station_id,
    station_name,
    watershed,
    COUNT(*) AS days_monitored,
    ROUND(AVG(avg_wqi), 2) AS avg_wqi,
    ROUND(AVG(compliance_rate), 2) AS avg_compliance,
    SUM(anomaly_count) AS total_anomalies,
    SUM(alert_count) AS total_alerts,
    -- Porcentaje de días excelentes o buenos
    ROUND(
        100.0 * SUM(CASE WHEN quality_category IN ('Excelente', 'Buena') THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS pct_good_days,
    MAX(date) AS last_measurement_date
FROM water_quality_mart
GROUP BY station_id, station_name, watershed
HAVING AVG(avg_wqi) >= 80
ORDER BY avg_wqi DESC, pct_good_days DESC
LIMIT 20;

-- Vista: Resumen diario consolidado
CREATE OR REPLACE VIEW daily_consolidated_report AS
SELECT 
    date,
    COUNT(DISTINCT station_id) AS stations_reporting,
    COUNT(*) AS total_measurements,
    ROUND(AVG(avg_wqi), 2) AS overall_wqi,
    ROUND(AVG(avg_ph), 2) AS overall_avg_ph,
    ROUND(AVG(avg_dissolved_oxygen), 2) AS overall_avg_do,
    ROUND(AVG(avg_turbidity), 2) AS overall_avg_turbidity,
    ROUND(AVG(avg_temperature), 2) AS overall_avg_temp,
    SUM(anomaly_count) AS total_anomalies,
    SUM(alert_count) AS total_alerts,
    ROUND(AVG(compliance_rate), 2) AS avg_compliance_rate,
    -- Distribución de calidad
    SUM(CASE WHEN quality_category = 'Excelente' THEN 1 ELSE 0 END) AS excellent_count,
    SUM(CASE WHEN quality_category = 'Buena' THEN 1 ELSE 0 END) AS good_count,
    SUM(CASE WHEN quality_category = 'Aceptable' THEN 1 ELSE 0 END) AS acceptable_count,
    SUM(CASE WHEN quality_category = 'Mala' THEN 1 ELSE 0 END) AS poor_count,
    SUM(CASE WHEN quality_category = 'Muy Mala' THEN 1 ELSE 0 END) AS very_poor_count
FROM water_quality_mart
GROUP BY date
ORDER BY date DESC;

-- Vista: Parámetros críticos por estación (último día)
CREATE OR REPLACE VIEW latest_critical_parameters AS
WITH latest_data AS (
    SELECT 
        station_id,
        station_name,
        watershed,
        date,
        avg_ph,
        avg_dissolved_oxygen,
        avg_turbidity,
        avg_nitrate,
        avg_phosphate,
        avg_heavy_metals,
        avg_wqi,
        quality_category,
        ROW_NUMBER() OVER (PARTITION BY station_id ORDER BY date DESC) AS rn
    FROM water_quality_mart
)
SELECT 
    station_id,
    station_name,
    watershed,
    date AS measurement_date,
    avg_wqi,
    quality_category,
    -- Flags para parámetros fuera de rango
    CASE WHEN avg_ph < 6.5 OR avg_ph > 8.5 THEN '⚠️ Anormal' ELSE '✅ Normal' END AS ph_status,
    CASE WHEN avg_dissolved_oxygen < 5.0 THEN '⚠️ Bajo' ELSE '✅ Normal' END AS oxygen_status,
    CASE WHEN avg_turbidity > 50 THEN '⚠️ Alta' ELSE '✅ Normal' END AS turbidity_status,
    CASE WHEN avg_nitrate > 10 THEN '⚠️ Alto' ELSE '✅ Normal' END AS nitrate_status,
    CASE WHEN avg_phosphate > 0.5 THEN '⚠️ Alto' ELSE '✅ Normal' END AS phosphate_status,
    CASE WHEN avg_heavy_metals > 0.05 THEN '⚠️ Alto' ELSE '✅ Normal' END AS metals_status,
    avg_ph,
    avg_dissolved_oxygen,
    avg_turbidity,
    avg_nitrate,
    avg_phosphate,
    avg_heavy_metals
FROM latest_data
WHERE rn = 1
ORDER BY avg_wqi ASC;

-- Vista: Histórico de ejecuciones del pipeline
CREATE OR REPLACE VIEW pipeline_execution_history AS
SELECT 
    execution_date,
    dag_id,
    task_id,
    status,
    records_processed,
    records_failed,
    execution_time_seconds,
    ROUND(execution_time_seconds::NUMERIC / 60, 2) AS execution_time_minutes,
    CASE 
        WHEN records_processed > 0 THEN ROUND(records_processed::NUMERIC / execution_time_seconds, 2)
        ELSE 0 
    END AS records_per_second,
    error_message,
    created_at
FROM pipeline_execution_log
ORDER BY execution_date DESC, created_at DESC;

-- Vista: Estadísticas de calidad del agua por mes
CREATE OR REPLACE VIEW monthly_water_quality_stats AS
SELECT 
    DATE_TRUNC('month', date) AS month,
    watershed,
    COUNT(DISTINCT station_id) AS active_stations,
    COUNT(*) AS total_days,
    ROUND(AVG(avg_wqi), 2) AS avg_monthly_wqi,
    ROUND(AVG(compliance_rate), 2) AS avg_compliance,
    SUM(anomaly_count) AS total_anomalies,
    SUM(alert_count) AS total_alerts,
    -- Mejor y peor día
    MAX(avg_wqi) AS best_wqi,
    MIN(avg_wqi) AS worst_wqi,
    -- Distribución de categorías
    ROUND(100.0 * SUM(CASE WHEN quality_category IN ('Excelente', 'Buena') THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_good_quality
FROM water_quality_mart
GROUP BY DATE_TRUNC('month', date), watershed
ORDER BY month DESC, watershed;

COMMENT ON VIEW water_quality_trends IS 'Tendencias de calidad del agua con medias móviles';
COMMENT ON VIEW active_alerts IS 'Alertas activas de las últimas 24 horas';
COMMENT ON VIEW watershed_summary IS 'Resumen por cuenca hidrográfica';
COMMENT ON VIEW worst_performing_stations IS 'Top 20 estaciones con peor rendimiento';
COMMENT ON VIEW best_performing_stations IS 'Top 20 estaciones con mejor rendimiento';
COMMENT ON VIEW daily_consolidated_report IS 'Reporte consolidado diario';
COMMENT ON VIEW latest_critical_parameters IS 'Parámetros críticos del último día por estación';
COMMENT ON VIEW pipeline_execution_history IS 'Histórico de ejecuciones del pipeline';
COMMENT ON VIEW monthly_water_quality_stats IS 'Estadísticas mensuales de calidad del agua';