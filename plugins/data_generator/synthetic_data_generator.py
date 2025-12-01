"""
Generador de Datos Sintéticos de Calidad del Agua
Simula sensores IoT distribuidos en una cuenca hidrográfica
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from faker import Faker
import os
import json

fake = Faker('es_MX')
Faker.seed(42)
np.random.seed(42)


class WaterQualityDataGenerator:
    """
    Genera datos sintéticos realistas de calidad del agua
    con variabilidad temporal, ruido y anomalías
    """
    
    def __init__(self, num_stations=50, start_date=None, days=90):
        self.num_stations = num_stations
        self.days = days
        self.start_date = start_date or datetime.now() - timedelta(days=days)
        self.stations = self._generate_station_metadata()
        
        # Parámetros de calidad del agua (valores normales)
        self.parameters = {
            'ph': {'mean': 7.2, 'std': 0.5, 'min': 6.0, 'max': 9.0},
            'dissolved_oxygen': {'mean': 8.5, 'std': 1.5, 'min': 4.0, 'max': 14.0},
            'turbidity': {'mean': 15.0, 'std': 8.0, 'min': 0.0, 'max': 100.0},
            'temperature': {'mean': 20.0, 'std': 4.0, 'min': 10.0, 'max': 32.0},
            'conductivity': {'mean': 400.0, 'std': 200.0, 'min': 50.0, 'max': 2000.0},
            'nitrate': {'mean': 2.5, 'std': 1.5, 'min': 0.0, 'max': 15.0},
            'phosphate': {'mean': 0.15, 'std': 0.1, 'min': 0.0, 'max': 1.0},
            'heavy_metals': {'mean': 0.01, 'std': 0.008, 'min': 0.0, 'max': 0.1},
        }
    
    def _generate_station_metadata(self):
        """Genera metadatos de estaciones de monitoreo"""
        stations = []
        watersheds = ['Río Bravo', 'Río Pánuco', 'Río Grijalva', 'Río Usumacinta', 'Río Lerma']
        
        # Coordenadas aproximadas para México (diferentes cuencas)
        lat_ranges = [(25.5, 32.5), (20.0, 24.0), (16.0, 18.5), (16.5, 18.0), (19.0, 21.5)]
        lon_ranges = [(-106.0, -97.0), (-100.0, -97.0), (-94.0, -91.0), (-92.5, -90.5), (-103.0, -99.0)]
        
        for i in range(self.num_stations):
            watershed_idx = i % len(watersheds)
            watershed = watersheds[watershed_idx]
            lat_range = lat_ranges[watershed_idx]
            lon_range = lon_ranges[watershed_idx]
            
            station = {
                'station_id': f'WQ-{str(i+1).zfill(3)}',
                'station_name': f'Estación {fake.city()} {i+1}',
                'latitude': round(np.random.uniform(*lat_range), 7),
                'longitude': round(np.random.uniform(*lon_range), 7),
                'watershed': watershed,
                'elevation_meters': int(np.random.uniform(0, 2500)),
                'installation_date': fake.date_between(start_date='-3y', end_date='-1y'),
                'sensor_type': np.random.choice(['MultiProbe-2000', 'AquaSensor-Pro', 'HydroMonitor-X']),
                'is_active': np.random.choice([True, False], p=[0.95, 0.05])
            }
            stations.append(station)
        
        return stations
    
    def _add_temporal_patterns(self, base_value, hour, day_of_year):
        """Añade patrones temporales (ciclo diario y estacional)"""
        # Ciclo diario (temperatura sube en el día, oxígeno baja)
        daily_factor = 0.1 * np.sin(2 * np.pi * hour / 24)
        
        # Ciclo estacional (variación anual)
        seasonal_factor = 0.15 * np.sin(2 * np.pi * day_of_year / 365)
        
        return base_value * (1 + daily_factor + seasonal_factor)
    
    def _inject_anomalies(self, df, anomaly_rate=0.03):
        """Inyecta anomalías realistas en los datos"""
        num_anomalies = int(len(df) * anomaly_rate)
        anomaly_indices = np.random.choice(df.index, num_anomalies, replace=False)
        
        for idx in anomaly_indices:
            anomaly_type = np.random.choice([
                'high_turbidity',    # Contaminación por sedimentos
                'low_oxygen',        # Contaminación orgánica
                'extreme_ph',        # Descarga industrial
                'high_metals',       # Contaminación por metales
                'high_nutrients'     # Eutrofización
            ])
            
            if anomaly_type == 'high_turbidity':
                df.at[idx, 'turbidity'] = np.random.uniform(80, 150)
                df.at[idx, 'dissolved_oxygen'] *= 0.6  # El oxígeno baja
            
            elif anomaly_type == 'low_oxygen':
                df.at[idx, 'dissolved_oxygen'] = np.random.uniform(2, 4)
                df.at[idx, 'turbidity'] *= 1.5
            
            elif anomaly_type == 'extreme_ph':
                df.at[idx, 'ph'] = np.random.choice([
                    np.random.uniform(4.5, 5.5),  # Ácido
                    np.random.uniform(9.5, 10.5)  # Alcalino
                ])
            
            elif anomaly_type == 'high_metals':
                df.at[idx, 'heavy_metals'] = np.random.uniform(0.08, 0.15)
                df.at[idx, 'conductivity'] *= 1.4
            
            elif anomaly_type == 'high_nutrients':
                df.at[idx, 'nitrate'] = np.random.uniform(12, 20)
                df.at[idx, 'phosphate'] = np.random.uniform(0.8, 1.5)
        
        return df
    
    def _add_sensor_issues(self, df, failure_rate=0.02):
        """Simula problemas con sensores (valores nulos, fuera de rango)"""
        num_failures = int(len(df) * failure_rate)
        failure_indices = np.random.choice(df.index, num_failures, replace=False)
        
        for idx in failure_indices:
            failure_type = np.random.choice(['null_reading', 'stuck_value', 'out_of_range'])
            param = np.random.choice(list(self.parameters.keys()))
            
            if failure_type == 'null_reading':
                df.at[idx, param] = np.nan
            elif failure_type == 'stuck_value':
                # Sensor atascado repite el mismo valor
                if idx > 0:
                    df.at[idx, param] = df.at[idx-1, param]
            else:  # out_of_range
                df.at[idx, param] = -999.0  # Valor claramente erróneo
        
        return df
    
    def generate_hourly_data(self, target_date):
        """
        Genera datos horarios para todas las estaciones en una fecha específica
        """
        records = []
        
        for station in self.stations:
            if not station['is_active']:
                continue  # Estación inactiva
            
            for hour in range(24):
                timestamp = target_date.replace(hour=hour, minute=0, second=0, microsecond=0)
                day_of_year = timestamp.timetuple().tm_yday
                
                # Generar valores base con distribución normal
                record = {
                    'station_id': station['station_id'],
                    'timestamp': timestamp,
                    'latitude': station['latitude'],
                    'longitude': station['longitude'],
                }
                
                # Generar cada parámetro
                for param, config in self.parameters.items():
                    base_value = np.random.normal(config['mean'], config['std'])
                    
                    # Añadir patrones temporales
                    value = self._add_temporal_patterns(base_value, hour, day_of_year)
                    
                    # Añadir ruido
                    value += np.random.normal(0, config['std'] * 0.1)
                    
                    # Limitar a rangos realistas
                    value = np.clip(value, config['min'], config['max'])
                    
                    record[param] = round(value, 4)
                
                # Añadir metadata del sensor
                record['battery_level'] = round(np.random.uniform(75, 100), 2)
                record['signal_strength'] = int(np.random.uniform(60, 100))
                
                records.append(record)
        
        df = pd.DataFrame(records)
        
        # Inyectar anomalías y problemas de sensores
        df = self._inject_anomalies(df, anomaly_rate=0.03)
        df = self._add_sensor_issues(df, failure_rate=0.02)
        
        return df
    
    def save_daily_file(self, target_date, output_dir='/opt/airflow/data/raw'):
        """Guarda archivo CSV con datos del día"""
        os.makedirs(output_dir, exist_ok=True)
        
        df = self.generate_hourly_data(target_date)
        
        filename = f"water_quality_{target_date.strftime('%Y%m%d')}.csv"
        filepath = os.path.join(output_dir, filename)
        
        df.to_csv(filepath, index=False)
        
        print(f"✅ Generados {len(df)} registros para {target_date.date()}")
        print(f"   Archivo: {filepath}")
        
        return filepath
    
    def save_station_metadata(self, output_dir='/opt/airflow/data/stations'):
        """Guarda metadatos de estaciones"""
        os.makedirs(output_dir, exist_ok=True)
        
        filepath = os.path.join(output_dir, 'station_metadata.json')
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(self.stations, f, indent=2, ensure_ascii=False, default=str)
        
        print(f"✅ Metadatos de {len(self.stations)} estaciones guardados")
        return filepath


# Script ejecutable
if __name__ == "__main__":
    import sys
    
    generator = WaterQualityDataGenerator(num_stations=50, days=90)
    
    # Si se pasa una fecha como argumento
    if len(sys.argv) > 1:
        target_date = datetime.strptime(sys.argv[1], '%Y-%m-%d')
    else:
        target_date = datetime.now()
    
    # Generar datos
    generator.save_daily_file(target_date)
    generator.save_station_metadata()
    
    print("\n📊 Estadísticas del dataset generado:")
    print(f"   - Estaciones activas: {sum(1 for s in generator.stations if s['is_active'])}")
    print(f"   - Registros esperados por día: ~{sum(1 for s in generator.stations if s['is_active']) * 24}")
    print(f"   - Cuencas hidrográficas: {len(set(s['watershed'] for s in generator.stations))}")