"""
Data Cleaner - Limpieza y Normalización de Datos de Calidad del Agua
"""

import pandas as pd
import numpy as np
from datetime import datetime


class WaterDataCleaner:
    """
    Limpia, valida y normaliza datos de calidad del agua
    """
    
    # Rangos válidos para cada parámetro (según normativas internacionales)
    VALID_RANGES = {
        'ph': (4.0, 10.0),
        'dissolved_oxygen': (0.0, 20.0),
        'turbidity': (0.0, 200.0),
        'temperature': (0.0, 40.0),
        'conductivity': (0.0, 3000.0),
        'nitrate': (0.0, 50.0),
        'phosphate': (0.0, 5.0),
        'heavy_metals': (0.0, 1.0),
    }
    
    # Umbrales para clasificación de calidad
    QUALITY_THRESHOLDS = {
        'excellent': {'ph': (7.0, 7.5), 'do': (8.0, float('inf')), 'turbidity': (0, 5)},
        'good': {'ph': (6.5, 8.0), 'do': (6.0, 8.0), 'turbidity': (5, 20)},
        'acceptable': {'ph': (6.0, 8.5), 'do': (5.0, 6.0), 'turbidity': (20, 50)},
        'poor': {'ph': (5.5, 9.0), 'do': (4.0, 5.0), 'turbidity': (50, 100)},
    }
    
    def __init__(self):
        self.cleaning_report = {
            'total_records': 0,
            'invalid_removed': 0,
            'nulls_handled': 0,
            'outliers_detected': 0,
            'anomalies_flagged': 0
        }
    
    def clean_data(self, df):
        """
        Pipeline completo de limpieza
        """
        self.cleaning_report['total_records'] = len(df)
        
        df = self._remove_invalid_values(df)
        df = self._handle_missing_values(df)
        df = self._detect_outliers(df)
        df = self._calculate_wqi(df)
        df = self._classify_quality(df)
        df = self._flag_anomalies(df)
        
        df['processed_at'] = datetime.now()
        
        return df
    
    def _remove_invalid_values(self, df):
        """Elimina registros con valores claramente inválidos"""
        initial_count = len(df)
        
        for param, (min_val, max_val) in self.VALID_RANGES.items():
            if param in df.columns:
                # Marcar valores fuera de rango como NaN
                df.loc[df[param] < min_val, param] = np.nan
                df.loc[df[param] > max_val, param] = np.nan
                
                # Marcar valores de error (-999)
                df.loc[df[param] == -999.0, param] = np.nan
        
        # Eliminar filas donde TODOS los parámetros críticos son nulos
        critical_params = ['ph', 'dissolved_oxygen', 'temperature']
        df = df.dropna(subset=critical_params, how='all')
        
        self.cleaning_report['invalid_removed'] = initial_count - len(df)
        return df
    
    def _handle_missing_values(self, df):
        """Maneja valores faltantes mediante interpolación temporal"""
        initial_nulls = df.isnull().sum().sum()
        
        # Ordenar por estación y tiempo
        df = df.sort_values(['station_id', 'timestamp'])
        
        # Interpolación lineal por estación
        for param in self.VALID_RANGES.keys():
            if param in df.columns:
                df[param] = df.groupby('station_id')[param].transform(
                    lambda x: x.interpolate(method='linear', limit=3)
                )
        
        # Si aún hay nulos, llenar con mediana de la estación
        for param in self.VALID_RANGES.keys():
            if param in df.columns:
                df[param] = df.groupby('station_id')[param].transform(
                    lambda x: x.fillna(x.median())
                )
        
        final_nulls = df.isnull().sum().sum()
        self.cleaning_report['nulls_handled'] = initial_nulls - final_nulls
        
        return df
    
    def _detect_outliers(self, df):
        """Detecta outliers usando IQR (Interquartile Range)"""
        outlier_count = 0
        
        for param in self.VALID_RANGES.keys():
            if param in df.columns:
                Q1 = df[param].quantile(0.25)
                Q3 = df[param].quantile(0.75)
                IQR = Q3 - Q1
                
                lower_bound = Q1 - 3 * IQR
                upper_bound = Q3 + 3 * IQR
                
                outliers = (df[param] < lower_bound) | (df[param] > upper_bound)
                outlier_count += outliers.sum()
        
        self.cleaning_report['outliers_detected'] = outlier_count
        return df
    
    def _calculate_wqi(self, df):
        """
        Calcula Water Quality Index (WQI) - Índice de Calidad del Agua
        Basado en metodología simplificada NSF-WQI
        """
        # Pesos para cada parámetro
        weights = {
            'dissolved_oxygen': 0.20,
            'ph': 0.15,
            'turbidity': 0.15,
            'temperature': 0.10,
            'nitrate': 0.15,
            'phosphate': 0.10,
            'heavy_metals': 0.15
        }
        
        # Normalizar cada parámetro a escala 0-100
        def normalize_do(val):
            """Oxígeno disuelto: óptimo en 8-12 mg/L"""
            if 8 <= val <= 12:
                return 100
            elif val > 12:
                return max(0, 100 - (val - 12) * 5)
            else:
                return max(0, val * 12.5)
        
        def normalize_ph(val):
            """pH: óptimo entre 7.0-7.5"""
            if 7.0 <= val <= 7.5:
                return 100
            else:
                deviation = min(abs(val - 7.0), abs(val - 7.5))
                return max(0, 100 - deviation * 20)
        
        def normalize_turbidity(val):
            """Turbiedad: menor es mejor"""
            return max(0, 100 - val * 2)
        
        def normalize_nitrate(val):
            """Nitratos: < 2 mg/L es excelente"""
            if val < 2:
                return 100
            elif val < 5:
                return 80
            elif val < 10:
                return 50
            else:
                return max(0, 50 - (val - 10) * 5)
        
        def normalize_phosphate(val):
            """Fosfatos: < 0.1 mg/L es excelente"""
            if val < 0.1:
                return 100
            elif val < 0.3:
                return 70
            else:
                return max(0, 70 - (val - 0.3) * 50)
        
        def normalize_metals(val):
            """Metales pesados: < 0.01 mg/L es excelente"""
            if val < 0.01:
                return 100
            elif val < 0.03:
                return 70
            else:
                return max(0, 70 - (val - 0.03) * 100)
        
        def normalize_temp(val):
            """Temperatura: 15-25°C es óptimo"""
            if 15 <= val <= 25:
                return 100
            else:
                deviation = min(abs(val - 15), abs(val - 25))
                return max(0, 100 - deviation * 3)
        
        # Aplicar normalizaciones
        scores = pd.DataFrame()
        scores['do_score'] = df['dissolved_oxygen'].apply(normalize_do)
        scores['ph_score'] = df['ph'].apply(normalize_ph)
        scores['turb_score'] = df['turbidity'].apply(normalize_turbidity)
        scores['temp_score'] = df['temperature'].apply(normalize_temp)
        scores['nitrate_score'] = df['nitrate'].apply(normalize_nitrate)
        scores['phosphate_score'] = df['phosphate'].apply(normalize_phosphate)
        scores['metals_score'] = df['heavy_metals'].apply(normalize_metals)
        
        # Calcular WQI ponderado
        wqi = (
            scores['do_score'] * weights['dissolved_oxygen'] +
            scores['ph_score'] * weights['ph'] +
            scores['turb_score'] * weights['turbidity'] +
            scores['temp_score'] * weights['temperature'] +
            scores['nitrate_score'] * weights['nitrate'] +
            scores['phosphate_score'] * weights['phosphate'] +
            scores['metals_score'] * weights['heavy_metals']
        )
        
        df['water_quality_index'] = wqi.round(2)
        return df
    
    def _classify_quality(self, df):
        """
        Clasifica la calidad del agua según WQI
        """
        conditions = [
            (df['water_quality_index'] >= 90),
            (df['water_quality_index'] >= 70) & (df['water_quality_index'] < 90),
            (df['water_quality_index'] >= 50) & (df['water_quality_index'] < 70),
            (df['water_quality_index'] >= 25) & (df['water_quality_index'] < 50),
            (df['water_quality_index'] < 25)
        ]
        
        categories = ['Excelente', 'Buena', 'Aceptable', 'Mala', 'Muy Mala']
        
        df['quality_category'] = np.select(conditions, categories, default='Desconocida')
        return df
    
    def _flag_anomalies(self, df):
        """
        Marca registros anómalos y documenta la razón
        """
        df['is_anomaly'] = False
        df['anomaly_reason'] = None
        
        # Anomalía: pH extremo
        extreme_ph = (df['ph'] < 6.0) | (df['ph'] > 9.0)
        df.loc[extreme_ph, 'is_anomaly'] = True
        df.loc[extreme_ph, 'anomaly_reason'] = 'pH extremo'
        
        # Anomalía: Oxígeno muy bajo
        low_oxygen = df['dissolved_oxygen'] < 4.0
        df.loc[low_oxygen, 'is_anomaly'] = True
        df.loc[low_oxygen, 'anomaly_reason'] = df.loc[low_oxygen, 'anomaly_reason'].fillna('') + ' Oxígeno bajo'
        
        # Anomalía: Alta turbiedad
        high_turbidity = df['turbidity'] > 80
        df.loc[high_turbidity, 'is_anomaly'] = True
        df.loc[high_turbidity, 'anomaly_reason'] = df.loc[high_turbidity, 'anomaly_reason'].fillna('') + ' Turbiedad alta'
        
        # Anomalía: Metales elevados
        high_metals = df['heavy_metals'] > 0.05
        df.loc[high_metals, 'is_anomaly'] = True
        df.loc[high_metals, 'anomaly_reason'] = df.loc[high_metals, 'anomaly_reason'].fillna('') + ' Metales elevados'
        
        # Limpiar espacios
        df['anomaly_reason'] = df['anomaly_reason'].str.strip()
        
        self.cleaning_report['anomalies_flagged'] = df['is_anomaly'].sum()
        return df
    
    def get_cleaning_report(self):
        """Retorna reporte de limpieza"""
        return self.cleaning_report