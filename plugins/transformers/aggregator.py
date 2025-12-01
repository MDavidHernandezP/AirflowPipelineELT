"""
Aggregator - Genera métricas, KPIs y agregaciones para análisis
"""

import pandas as pd
import numpy as np
from datetime import datetime


class WaterDataAggregator:
    """
    Calcula agregaciones diarias y métricas clave de calidad del agua
    """
    
    def __init__(self):
        self.aggregation_report = {
            'stations_processed': 0,
            'daily_stats_created': 0,
            'alerts_generated': 0
        }
    
    def create_daily_aggregations(self, df):
        """
        Crea estadísticas diarias por estación
        """
        df['date'] = pd.to_datetime(df['timestamp']).dt.date
        
        # Agregaciones numéricas
        daily_agg = df.groupby(['date', 'station_id']).agg({
            'ph': 'mean',
            'dissolved_oxygen': 'mean',
            'turbidity': 'mean',
            'temperature': 'mean',
            'conductivity': 'mean',
            'nitrate': 'mean',
            'phosphate': 'mean',
            'heavy_metals': 'mean',
            'water_quality_index': 'mean',
            'is_anomaly': 'sum',
            'timestamp': 'count'  # Total de lecturas
        }).reset_index()
        
        # Renombrar columnas
        daily_agg.columns = [
            'date', 'station_id', 'avg_ph', 'avg_dissolved_oxygen',
            'avg_turbidity', 'avg_temperature', 'avg_conductivity',
            'avg_nitrate', 'avg_phosphate', 'avg_heavy_metals',
            'avg_wqi', 'anomaly_count', 'total_readings'
        ]
        
        # Contar lecturas por categoría de calidad
        quality_counts = df.groupby(['date', 'station_id', 'quality_category']).size().unstack(fill_value=0)
        quality_counts.columns = [f'{col.lower().replace(" ", "_")}_readings' for col in quality_counts.columns]
        quality_counts = quality_counts.reset_index()
        
        # Combinar
        daily_stats = daily_agg.merge(quality_counts, on=['date', 'station_id'], how='left')
        
        # Rellenar columnas faltantes con 0
        for category in ['excelente', 'buena', 'aceptable', 'mala', 'muy_mala']:
            col_name = f'{category}_readings'
            if col_name not in daily_stats.columns:
                daily_stats[col_name] = 0
        
        daily_stats['created_at'] = datetime.now()
        
        self.aggregation_report['stations_processed'] = daily_stats['station_id'].nunique()
        self.aggregation_report['daily_stats_created'] = len(daily_stats)
        
        return daily_stats
    
    def generate_quality_alerts(self, df):
        """
        Genera alertas basadas en umbrales críticos
        """
        alerts = []
        
        # Definir umbrales críticos
        alert_conditions = [
            {
                'type': 'critical_ph_low',
                'condition': df['ph'] < 5.5,
                'parameter': 'ph',
                'threshold': 5.5,
                'severity': 'critical',
                'description': 'pH críticamente bajo - posible contaminación ácida'
            },
            {
                'type': 'critical_ph_high',
                'condition': df['ph'] > 9.0,
                'parameter': 'ph',
                'threshold': 9.0,
                'severity': 'critical',
                'description': 'pH críticamente alto - posible contaminación alcalina'
            },
            {
                'type': 'critical_oxygen',
                'condition': df['dissolved_oxygen'] < 3.0,
                'parameter': 'dissolved_oxygen',
                'threshold': 3.0,
                'severity': 'critical',
                'description': 'Oxígeno disuelto crítico - riesgo para vida acuática'
            },
            {
                'type': 'high_turbidity',
                'condition': df['turbidity'] > 100,
                'parameter': 'turbidity',
                'threshold': 100,
                'severity': 'high',
                'description': 'Turbiedad muy alta - posible descarga de sedimentos'
            },
            {
                'type': 'high_nitrate',
                'condition': df['nitrate'] > 10,
                'parameter': 'nitrate',
                'threshold': 10,
                'severity': 'medium',
                'description': 'Nitratos elevados - posible contaminación agrícola'
            },
            {
                'type': 'high_phosphate',
                'condition': df['phosphate'] > 0.5,
                'parameter': 'phosphate',
                'threshold': 0.5,
                'severity': 'medium',
                'description': 'Fosfatos elevados - riesgo de eutrofización'
            },
            {
                'type': 'high_metals',
                'condition': df['heavy_metals'] > 0.05,
                'parameter': 'heavy_metals',
                'threshold': 0.05,
                'severity': 'critical',
                'description': 'Metales pesados elevados - riesgo para salud'
            },
            {
                'type': 'extreme_temperature',
                'condition': (df['temperature'] < 10) | (df['temperature'] > 32),
                'parameter': 'temperature',
                'threshold': 32,
                'severity': 'medium',
                'description': 'Temperatura extrema - estrés térmico'
            }
        ]
        
        for alert_config in alert_conditions:
            triggered = df[alert_config['condition']]
            
            if len(triggered) > 0:
                for _, row in triggered.iterrows():
                    alert = {
                        'station_id': row['station_id'],
                        'timestamp': row['timestamp'],
                        'alert_type': alert_config['type'],
                        'parameter_name': alert_config['parameter'],
                        'measured_value': row[alert_config['parameter']],
                        'threshold_value': alert_config['threshold'],
                        'severity': alert_config['severity'],
                        'description': alert_config['description'],
                        'created_at': datetime.now()
                    }
                    alerts.append(alert)
        
        alerts_df = pd.DataFrame(alerts) if alerts else pd.DataFrame()
        self.aggregation_report['alerts_generated'] = len(alerts_df)
        
        return alerts_df
    
    def create_data_mart(self, daily_stats, station_metadata):
        """
        Crea la tabla final del Data Mart combinando métricas con metadatos
        """
        # Convertir station_metadata (lista de dicts) a DataFrame
        if isinstance(station_metadata, list):
            stations_df = pd.DataFrame(station_metadata)
        else:
            stations_df = station_metadata
        
        # Seleccionar columnas relevantes
        stations_df = stations_df[['station_id', 'station_name', 'watershed', 'latitude', 'longitude']]
        
        # Combinar con estadísticas diarias
        mart = daily_stats.merge(stations_df, on='station_id', how='left')
        
        # Calcular compliance rate (% de lecturas dentro de normas)
        mart['compliance_rate'] = (
            (mart['excelente_readings'] + mart['buena_readings']) / 
            mart['total_readings'] * 100
        ).round(2)
        
        # Determinar categoría predominante del día
        quality_cols = ['excelente_readings', 'buena_readings', 'aceptable_readings', 
                       'mala_readings', 'muy_mala_readings']
        mart['quality_category'] = mart[quality_cols].idxmax(axis=1).str.replace('_readings', '').str.capitalize()
        
        # Placeholder para alert_count (será llenado después)
        mart['alert_count'] = 0
        
        # Reordenar columnas
        column_order = [
            'date', 'station_id', 'station_name', 'watershed', 'latitude', 'longitude',
            'total_readings', 'avg_wqi', 'quality_category', 'avg_ph', 'avg_dissolved_oxygen',
            'avg_turbidity', 'avg_temperature', 'anomaly_count', 'alert_count',
            'compliance_rate', 'created_at'
        ]
        
        mart = mart[column_order]
        
        return mart
    
    def get_aggregation_report(self):
        """Retorna reporte de agregación"""
        return self.aggregation_report