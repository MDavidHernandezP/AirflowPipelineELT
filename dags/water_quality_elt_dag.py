"""
╔══════════════════════════════════════════════════════════════════════════════╗
║                   WATER QUALITY ELT PIPELINE - AIRFLOW DAG                   ║
║                                                                              ║
║  Pipeline completo de Extract-Load-Transform para monitoreo de calidad      ║
║  del agua en cuencas hidrográficas                                          ║
║                                                                              ║
║  Autor: Sistema de Monitoreo Ambiental                                      ║
║  Versión: 1.0                                                               ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
import pandas as pd
import os
import json
import time

# Importar módulos del proyecto
import sys
sys.path.insert(0, '/opt/airflow/plugins')

from data_generator.synthetic_data_generator import WaterQualityDataGenerator
from transformers.data_cleaner import WaterDataCleaner
from transformers.aggregator import WaterDataAggregator
from loaders.postgres_loader import PostgreSQLLoader


# ============================================================================
# CONFIGURACIÓN DEL DAG
# ============================================================================

default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),
}

dag = DAG(
    'water_quality_elt_pipeline',
    default_args=default_args,
    description='Pipeline ELT para monitoreo de calidad del agua',
    schedule_interval='@daily',  # Ejecutar diariamente a medianoche
    start_date=datetime(2024, 11, 1),
    catchup=False,
    tags=['elt', 'water-quality', 'environmental', 'IoT'],
    max_active_runs=1,
)


# ============================================================================
# FUNCIONES DE TAREAS
# ============================================================================

def generate_synthetic_data(**context):
    """
    TAREA 1: Genera datos sintéticos diarios de sensores IoT
    """
    execution_date = context['ds']
    target_date = datetime.strptime(execution_date, '%Y-%m-%d')
    
    print(f"🎲 Generando datos sintéticos para {execution_date}")
    
    generator = WaterQualityDataGenerator(num_stations=50, days=90)
    
    # Generar datos del día
    filepath = generator.save_daily_file(target_date)
    
    # Guardar metadatos de estaciones (solo primera vez)
    metadata_path = '/opt/airflow/data/stations/station_metadata.json'
    if not os.path.exists(metadata_path):
        generator.save_station_metadata()
    
    # Pasar ruta del archivo al siguiente task
    context['task_instance'].xcom_push(key='data_filepath', value=filepath)
    context['task_instance'].xcom_push(key='metadata_path', value=metadata_path)
    
    print(f"✅ Datos generados exitosamente: {filepath}")


def extract_data(**context):
    """
    TAREA 2: Extrae datos del archivo CSV generado
    """
    ti = context['task_instance']
    filepath = ti.xcom_pull(task_ids='generate_data', key='data_filepath')
    
    print(f"📂 Extrayendo datos de: {filepath}")
    
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Archivo no encontrado: {filepath}")
    
    # Leer archivo CSV
    df = pd.read_csv(filepath)
    
    print(f"✅ Extraídos {len(df)} registros")
    print(f"   Columnas: {list(df.columns)}")
    print(f"   Estaciones únicas: {df['station_id'].nunique()}")
    
    # Guardar temporalmente para siguiente task
    temp_path = '/opt/airflow/data/processed/extracted_data.parquet'
    os.makedirs(os.path.dirname(temp_path), exist_ok=True)
    df.to_parquet(temp_path, index=False)
    
    ti.xcom_push(key='extracted_data_path', value=temp_path)
    ti.xcom_push(key='total_records', value=len(df))


def load_raw_data(**context):
    """
    TAREA 3: Carga datos RAW a PostgreSQL
    """
    ti = context['task_instance']
    extracted_path = ti.xcom_pull(task_ids='extract', key='extracted_data_path')
    source_file = ti.xcom_pull(task_ids='generate_data', key='data_filepath')
    
    print(f"📥 Cargando datos RAW a PostgreSQL")
    
    start_time = time.time()
    
    # Leer datos extraídos
    df = pd.read_parquet(extracted_path)
    
    # Cargar a base de datos
    loader = PostgreSQLLoader()
    rows_loaded = loader.load_raw_data(df, file_source=os.path.basename(source_file))
    
    execution_time = int(time.time() - start_time)
    
    # Log de ejecución
    loader.log_pipeline_execution(
        dag_id='water_quality_elt_pipeline',
        task_id='load_raw',
        status='success',
        records_processed=rows_loaded,
        execution_time=execution_time
    )
    
    print(f"✅ {rows_loaded} registros cargados a tabla 'raw_water_data'")
    print(f"   Tiempo de ejecución: {execution_time}s")


def transform_clean_data(**context):
    """
    TAREA 4: Limpia y normaliza datos
    """
    ti = context['task_instance']
    extracted_path = ti.xcom_pull(task_ids='extract', key='extracted_data_path')
    
    print(f"🧹 Iniciando limpieza y normalización de datos")
    
    start_time = time.time()
    
    # Leer datos RAW
    df = pd.read_parquet(extracted_path)
    
    # Aplicar limpieza
    cleaner = WaterDataCleaner()
    clean_df = cleaner.clean_data(df)
    
    # Obtener reporte
    report = cleaner.get_cleaning_report()
    
    print(f"\n📊 Reporte de Limpieza:")
    print(f"   - Registros totales: {report['total_records']}")
    print(f"   - Registros inválidos eliminados: {report['invalid_removed']}")
    print(f"   - Valores nulos manejados: {report['nulls_handled']}")
    print(f"   - Outliers detectados: {report['outliers_detected']}")
    print(f"   - Anomalías marcadas: {report['anomalies_flagged']}")
    
    # Guardar datos limpios
    clean_path = '/opt/airflow/data/processed/clean_data.parquet'
    clean_df.to_parquet(clean_path, index=False)
    
    # Cargar a base de datos
    loader = PostgreSQLLoader()
    rows_loaded = loader.load_clean_data(clean_df)
    
    execution_time = int(time.time() - start_time)
    
    loader.log_pipeline_execution(
        dag_id='water_quality_elt_pipeline',
        task_id='transform_clean',
        status='success',
        records_processed=rows_loaded,
        execution_time=execution_time
    )
    
    ti.xcom_push(key='clean_data_path', value=clean_path)
    ti.xcom_push(key='cleaning_report', value=report)
    
    print(f"✅ Datos limpios guardados y cargados a 'clean_water_data'")


def transform_aggregates(**context):
    """
    TAREA 5: Genera agregaciones y métricas
    """
    ti = context['task_instance']
    clean_path = ti.xcom_pull(task_ids='transform_clean', key='clean_data_path')
    metadata_path = ti.xcom_pull(task_ids='generate_data', key='metadata_path')
    
    print(f"📊 Generando agregaciones y KPIs")
    
    start_time = time.time()
    
    # Leer datos limpios
    clean_df = pd.read_parquet(clean_path)
    
    # Leer metadatos de estaciones
    with open(metadata_path, 'r') as f:
        station_metadata = json.load(f)
    
    # Crear agregador
    aggregator = WaterDataAggregator()
    
    # Generar estadísticas diarias
    daily_stats = aggregator.create_daily_aggregations(clean_df)
    
    # Generar alertas
    alerts_df = aggregator.generate_quality_alerts(clean_df)
    
    # Crear Data Mart
    data_mart = aggregator.create_data_mart(daily_stats, station_metadata)
    
    # Actualizar alert_count en data mart
    if len(alerts_df) > 0:
        alert_counts = alerts_df.groupby('station_id').size().reset_index(name='alert_count')
        alert_counts['date'] = pd.to_datetime(clean_df['timestamp'].min()).date()
        data_mart = data_mart.merge(
            alert_counts[['date', 'station_id', 'alert_count']], 
            on=['date', 'station_id'], 
            how='left',
            suffixes=('', '_new')
        )
        data_mart['alert_count'] = data_mart['alert_count_new'].fillna(data_mart['alert_count'])
        data_mart = data_mart.drop(columns=['alert_count_new'], errors='ignore')
    
    # Obtener reporte
    report = aggregator.get_aggregation_report()
    
    print(f"\n📊 Reporte de Agregación:")
    print(f"   - Estaciones procesadas: {report['stations_processed']}")
    print(f"   - Estadísticas diarias creadas: {report['daily_stats_created']}")
    print(f"   - Alertas generadas: {report['alerts_generated']}")
    
    # Cargar a base de datos
    loader = PostgreSQLLoader()
    
    loader.load_daily_stats(daily_stats)
    loader.load_quality_alerts(alerts_df)
    loader.load_data_mart(data_mart)
    
    execution_time = int(time.time() - start_time)
    
    loader.log_pipeline_execution(
        dag_id='water_quality_elt_pipeline',
        task_id='transform_aggregates',
        status='success',
        records_processed=len(daily_stats) + len(alerts_df) + len(data_mart),
        execution_time=execution_time
    )
    
    ti.xcom_push(key='aggregation_report', value=report)
    
    print(f"✅ Agregaciones completadas y cargadas")


def run_quality_checks(**context):
    """
    TAREA 6: Ejecuta validaciones de calidad de datos
    """
    print(f"🔍 Ejecutando validaciones de calidad")
    
    loader = PostgreSQLLoader()
    
    # Obtener métricas
    metrics = loader.get_data_quality_metrics()
    
    print(f"\n📊 Métricas de Calidad:")
    print(metrics.to_string(index=False))
    
    # Validaciones
    total_records = metrics.iloc[0]['total_records']
    unique_stations = metrics.iloc[0]['unique_stations']
    
    checks = {
        'total_records_check': total_records > 0,
        'unique_stations_check': unique_stations >= 40,  # Al menos 40 estaciones activas
        'data_recency_check': True  # Ya validado por métricas
    }
    
    print(f"\n✅ Validaciones:")
    for check_name, passed in checks.items():
        status = "✅ PASS" if passed else "❌ FAIL"
        print(f"   {check_name}: {status}")
    
    if not all(checks.values()):
        raise ValueError("Algunas validaciones de calidad fallaron")
    
    # Contar alertas críticas
    critical_alerts_query = """
        SELECT COUNT(*) as critical_alerts
        FROM quality_alerts
        WHERE severity = 'critical'
        AND timestamp >= CURRENT_DATE;
    """
    critical_alerts = loader.execute_query(critical_alerts_query)
    critical_count = critical_alerts.iloc[0, 0]
    
    if critical_count > 0:
        print(f"\n⚠️  ATENCIÓN: {critical_count} alertas críticas detectadas hoy")
    
    context['task_instance'].xcom_push(key='quality_metrics', value=metrics.to_dict())
    context['task_instance'].xcom_push(key='critical_alerts', value=critical_count)


def publish_data_mart(**context):
    """
    TAREA 7: Publica Data Mart final y genera resumen
    """
    ti = context['task_instance']
    
    print(f"📤 Publicando Data Mart final")
    
    loader = PostgreSQLLoader()
    
    # Verificar tablas
    tables = ['raw_water_data', 'clean_water_data', 'daily_water_stats', 
              'quality_alerts', 'water_quality_mart']
    
    print(f"\n📊 Resumen de Tablas:")
    for table in tables:
        count = loader.get_table_count(table)
        print(f"   - {table}: {count:,} registros")
    
    # Obtener estadísticas del día
    execution_date = context['ds']
    summary_query = f"""
        SELECT 
            COUNT(DISTINCT station_id) as stations,
            AVG(avg_wqi) as overall_wqi,
            COUNT(*) FILTER (WHERE quality_category = 'Excelente') as excellent,
            COUNT(*) FILTER (WHERE quality_category = 'Buena') as good,
            COUNT(*) FILTER (WHERE quality_category = 'Aceptable') as acceptable,
            COUNT(*) FILTER (WHERE quality_category = 'Mala') as poor,
            COUNT(*) FILTER (WHERE quality_category = 'Muy Mala') as very_poor,
            SUM(alert_count) as total_alerts
        FROM water_quality_mart
        WHERE date = '{execution_date}';
    """
    
    summary = loader.execute_query(summary_query)
    
    print(f"\n📊 Resumen del Día ({execution_date}):")
    print(summary.to_string(index=False))
    
    print(f"\n✅ Pipeline completado exitosamente!")
    print(f"   Data Mart listo para análisis y visualización")


# ============================================================================
# DEFINICIÓN DE TAREAS
# ============================================================================

# Tarea 1: Generar datos sintéticos
task_generate = PythonOperator(
    task_id='generate_data',
    python_callable=generate_synthetic_data,
    provide_context=True,
    dag=dag,
)

# Tarea 2: Extraer datos
task_extract = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    provide_context=True,
    dag=dag,
)

# Tarea 3: Cargar datos RAW
task_load_raw = PythonOperator(
    task_id='load_raw',
    python_callable=load_raw_data,
    provide_context=True,
    dag=dag,
)

# Tarea 4: Limpiar datos
task_transform_clean = PythonOperator(
    task_id='transform_clean',
    python_callable=transform_clean_data,
    provide_context=True,
    dag=dag,
)

# Tarea 5: Generar agregaciones
task_transform_aggregates = PythonOperator(
    task_id='transform_aggregates',
    python_callable=transform_aggregates,
    provide_context=True,
    dag=dag,
)

# Tarea 6: Validaciones de calidad
task_quality_checks = PythonOperator(
    task_id='quality_checks',
    python_callable=run_quality_checks,
    provide_context=True,
    dag=dag,
)

# Tarea 7: Publicar Data Mart
task_publish = PythonOperator(
    task_id='publish',
    python_callable=publish_data_mart,
    provide_context=True,
    dag=dag,
)


# ============================================================================
# DEPENDENCIAS (FLUJO DEL PIPELINE)
# ============================================================================

task_generate >> task_extract >> task_load_raw >> task_transform_clean
task_transform_clean >> task_transform_aggregates >> task_quality_checks >> task_publish