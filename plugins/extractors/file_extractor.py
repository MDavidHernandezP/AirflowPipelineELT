"""
File Extractor - Maneja extracción de datos desde archivos CSV
"""

import pandas as pd
import os
from typing import Optional, List
import glob


class FileExtractor:
    """
    Extrae y valida archivos de datos de sensores
    """
    
    def __init__(self, base_path: str = '/opt/airflow/data/raw'):
        self.base_path = base_path
        
    def extract_csv(self, filepath: str) -> pd.DataFrame:
        """
        Extrae datos de un archivo CSV
        
        Args:
            filepath: ruta completa al archivo CSV
            
        Returns:
            DataFrame con los datos extraídos
        """
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Archivo no encontrado: {filepath}")
        
        try:
            df = pd.read_csv(filepath)
            print(f"✅ Extraídos {len(df)} registros de {os.path.basename(filepath)}")
            return df
        except Exception as e:
            raise ValueError(f"Error al leer CSV: {str(e)}")
    
    def extract_latest_file(self, pattern: str = 'water_quality_*.csv') -> pd.DataFrame:
        """
        Extrae el archivo más reciente que coincida con el patrón
        
        Args:
            pattern: patrón de búsqueda de archivos
            
        Returns:
            DataFrame con los datos del archivo más reciente
        """
        search_pattern = os.path.join(self.base_path, pattern)
        files = glob.glob(search_pattern)
        
        if not files:
            raise FileNotFoundError(f"No se encontraron archivos con patrón: {pattern}")
        
        # Obtener el archivo más reciente
        latest_file = max(files, key=os.path.getctime)
        return self.extract_csv(latest_file)
    
    def extract_date_range(self, start_date: str, end_date: str) -> pd.DataFrame:
        """
        Extrae todos los archivos en un rango de fechas
        
        Args:
            start_date: fecha inicio (formato YYYY-MM-DD)
            end_date: fecha fin (formato YYYY-MM-DD)
            
        Returns:
            DataFrame concatenado con todos los datos del período
        """
        all_files = glob.glob(os.path.join(self.base_path, 'water_quality_*.csv'))
        
        # Filtrar por rango de fechas
        date_files = []
        for file in all_files:
            basename = os.path.basename(file)
            # Extraer fecha del nombre: water_quality_YYYYMMDD.csv
            file_date = basename.replace('water_quality_', '').replace('.csv', '')
            if start_date.replace('-', '') <= file_date <= end_date.replace('-', ''):
                date_files.append(file)
        
        if not date_files:
            raise FileNotFoundError(f"No hay archivos en el rango {start_date} - {end_date}")
        
        # Concatenar todos los DataFrames
        dfs = [pd.read_csv(f) for f in sorted(date_files)]
        combined_df = pd.concat(dfs, ignore_index=True)
        
        print(f"✅ Extraídos {len(combined_df)} registros de {len(date_files)} archivos")
        return combined_df
    
    def validate_schema(self, df: pd.DataFrame, required_columns: Optional[List[str]] = None) -> bool:
        """
        Valida que el DataFrame tenga las columnas requeridas
        
        Args:
            df: DataFrame a validar
            required_columns: lista de columnas requeridas
            
        Returns:
            True si es válido, False en caso contrario
        """
        if required_columns is None:
            required_columns = [
                'station_id', 'timestamp', 'latitude', 'longitude',
                'ph', 'dissolved_oxygen', 'turbidity', 'temperature',
                'conductivity', 'nitrate', 'phosphate', 'heavy_metals'
            ]
        
        missing_columns = set(required_columns) - set(df.columns)
        
        if missing_columns:
            print(f"❌ Columnas faltantes: {missing_columns}")
            return False
        
        print(f"✅ Schema válido - todas las columnas presentes")
        return True
    
    def get_file_info(self, filepath: str) -> dict:
        """
        Obtiene información sobre un archivo
        
        Args:
            filepath: ruta al archivo
            
        Returns:
            Diccionario con metadata del archivo
        """
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Archivo no encontrado: {filepath}")
        
        stats = os.stat(filepath)
        
        return {
            'filename': os.path.basename(filepath),
            'filepath': filepath,
            'size_bytes': stats.st_size,
            'size_mb': round(stats.st_size / (1024 * 1024), 2),
            'created': stats.st_ctime,
            'modified': stats.st_mtime
        }