"""
Pipeline Configuration - Parámetros centralizados del pipeline
"""

from datetime import timedelta

# ============================================================================
# CONFIGURACIÓN GENERAL
# ============================================================================

PIPELINE_NAME = 'water_quality_elt_pipeline'
PIPELINE_VERSION = '1.0.0'
PIPELINE_OWNER = 'data-engineering-team'

# ============================================================================
# CONFIGURACIÓN DE DATOS
# ============================================================================

# Generación de datos sintéticos
SYNTHETIC_DATA_CONFIG = {
    'num_stations': 50,
    'measurements_per_day': 24,  # Una por hora
    'anomaly_rate': 0.03,  # 3% de anomalías
    'sensor_failure_rate': 0.02,  # 2% de fallos de sensor
}

# Parámetros de calidad del agua (rangos válidos)
WATER_QUALITY_RANGES = {
    'ph': (4.0, 10.0),
    'dissolved_oxygen': (0.0, 20.0),
    'turbidity': (0.0, 200.0),
    'temperature': (0.0, 40.0),
    'conductivity': (0.0, 3000.0),
    'nitrate': (0.0, 50.0),
    'phosphate': (0.0, 5.0),
    'heavy_metals': (0.0, 1.0),
}

# ============================================================================
# CONFIGURACIÓN DE AIRFLOW DAG
# ============================================================================

DAG_DEFAULT_ARGS = {
    'owner': PIPELINE_OWNER,
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),
}

DAG_SCHEDULE = '@daily'  # Ejecutar diariamente a medianoche

# ============================================================================
# CONFIGURACIÓN DE BASE DE DATOS
# ============================================================================

# Nombres de tablas
TABLES = {
    'raw': 'raw_water_data',
    'clean': 'clean_water_data',
    'daily_stats': 'daily_water_stats',
    'alerts': 'quality_alerts',
    'mart': 'water_quality_mart',
    'metadata': 'station_metadata',
    'log': 'pipeline_execution_log'
}

# ============================================================================
# CONFIGURACIÓN DE VALIDACIÓN
# ============================================================================

QUALITY_CHECK_CONFIG = {
    'required_columns': [
        'station_id', 'timestamp', 'latitude', 'longitude',
        'ph', 'dissolved_oxygen', 'turbidity', 'temperature',
        'conductivity', 'nitrate', 'phosphate', 'heavy_metals'
    ],
    'max_null_pct': 5.0,
    'duplicate_subset': ['station_id', 'timestamp'],
    'min_records': 100,
    'min_stations': 40,
}

# ============================================================================
# CONFIGURACIÓN DE ALERTAS
# ============================================================================

ALERT_THRESHOLDS = {
    'critical_ph_low': {'parameter': 'ph', 'threshold': 5.5, 'operator': '<'},
    'critical_ph_high': {'parameter': 'ph', 'threshold': 9.0, 'operator': '>'},
    'critical_oxygen': {'parameter': 'dissolved_oxygen', 'threshold': 3.0, 'operator': '<'},
    'high_turbidity': {'parameter': 'turbidity', 'threshold': 100, 'operator': '>'},
    'high_nitrate': {'parameter': 'nitrate', 'threshold': 10, 'operator': '>'},
    'high_phosphate': {'parameter': 'phosphate', 'threshold': 0.5, 'operator': '>'},
    'high_metals': {'parameter': 'heavy_metals', 'threshold': 0.05, 'operator': '>'},
}

# Niveles de severidad
SEVERITY_LEVELS = ['low', 'medium', 'high', 'critical']

# ============================================================================
# CONFIGURACIÓN DE ARCHIVOS
# ============================================================================

DATA_PATHS = {
    'raw': '/opt/airflow/data/raw',
    'processed': '/opt/airflow/data/processed',
    'stations': '/opt/airflow/data/stations',
}

FILE_PATTERNS = {
    'water_quality': 'water_quality_{date}.csv',
    'station_metadata': 'station_metadata.json',
}

# ============================================================================
# CONFIGURACIÓN DE LOGGING
# ============================================================================

LOG_CONFIG = {
    'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    'level': 'INFO',
}

# ============================================================================
# CLASIFICACIÓN DE CALIDAD DEL AGUA
# ============================================================================

WQI_CATEGORIES = {
    'Excelente': (90, 100),
    'Buena': (70, 90),
    'Aceptable': (50, 70),
    'Mala': (25, 50),
    'Muy Mala': (0, 25),
}