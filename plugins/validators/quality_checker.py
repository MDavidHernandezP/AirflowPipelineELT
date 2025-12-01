"""
Quality Checker - Validaciones de calidad de datos
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Tuple


class QualityChecker:
    """
    Ejecuta validaciones de calidad sobre los datos procesados
    """
    
    def __init__(self):
        self.validation_results = {}
        self.failed_checks = []
        
    def check_completeness(self, df: pd.DataFrame, required_columns: List[str]) -> Tuple[bool, str]:
        """
        Verifica que todas las columnas requeridas estén presentes
        """
        missing_cols = set(required_columns) - set(df.columns)
        
        if missing_cols:
            message = f"Columnas faltantes: {missing_cols}"
            self.failed_checks.append(('completeness', message))
            return False, message
        
        return True, "Todas las columnas requeridas presentes"
    
    def check_nulls(self, df: pd.DataFrame, max_null_pct: float = 5.0) -> Tuple[bool, str]:
        """
        Verifica que el porcentaje de nulos no exceda el umbral
        """
        null_pct = (df.isnull().sum() / len(df) * 100).max()
        
        if null_pct > max_null_pct:
            message = f"Porcentaje de nulos ({null_pct:.2f}%) excede límite ({max_null_pct}%)"
            self.failed_checks.append(('nulls', message))
            return False, message
        
        return True, f"Porcentaje de nulos aceptable ({null_pct:.2f}%)"
    
    def check_duplicates(self, df: pd.DataFrame, subset: List[str]) -> Tuple[bool, str]:
        """
        Verifica que no haya duplicados en las columnas clave
        """
        duplicates = df.duplicated(subset=subset).sum()
        
        if duplicates > 0:
            message = f"Se encontraron {duplicates} registros duplicados"
            self.failed_checks.append(('duplicates', message))
            return False, message
        
        return True, "No se encontraron duplicados"
    
    def check_record_count(self, df: pd.DataFrame, min_records: int) -> Tuple[bool, str]:
        """
        Verifica que haya un número mínimo de registros
        """
        record_count = len(df)
        
        if record_count < min_records:
            message = f"Registros insuficientes: {record_count} < {min_records}"
            self.failed_checks.append(('record_count', message))
            return False, message
        
        return True, f"Número de registros adecuado: {record_count}"
    
    def check_date_range(self, df: pd.DataFrame, date_column: str, 
                        expected_date: datetime) -> Tuple[bool, str]:
        """
        Verifica que los datos correspondan a la fecha esperada
        """
        df[date_column] = pd.to_datetime(df[date_column])
        unique_dates = df[date_column].dt.date.unique()
        
        expected_date_only = expected_date.date()
        
        if expected_date_only not in unique_dates:
            message = f"Fecha esperada {expected_date_only} no encontrada en los datos"
            self.failed_checks.append(('date_range', message))
            return False, message
        
        return True, f"Datos corresponden a la fecha esperada: {expected_date_only}"
    
    def check_value_ranges(self, df: pd.DataFrame, 
                          ranges: Dict[str, Tuple[float, float]]) -> Tuple[bool, str]:
        """
        Verifica que los valores estén dentro de rangos aceptables
        """
        violations = []
        
        for column, (min_val, max_val) in ranges.items():
            if column in df.columns:
                out_of_range = df[(df[column] < min_val) | (df[column] > max_val)][column].count()
                
                if out_of_range > 0:
                    pct = (out_of_range / len(df)) * 100
                    violations.append(f"{column}: {out_of_range} ({pct:.1f}%) fuera de rango")
        
        if violations:
            message = "; ".join(violations)
            self.failed_checks.append(('value_ranges', message))
            return False, message
        
        return True, "Todos los valores dentro de rangos aceptables"
    
    def check_data_freshness(self, df: pd.DataFrame, timestamp_column: str, 
                           max_age_hours: int = 48) -> Tuple[bool, str]:
        """
        Verifica que los datos no sean muy antiguos
        """
        df[timestamp_column] = pd.to_datetime(df[timestamp_column])
        latest_timestamp = df[timestamp_column].max()
        now = datetime.now()
        age_hours = (now - latest_timestamp).total_seconds() / 3600
        
        if age_hours > max_age_hours:
            message = f"Datos antiguos: última lectura hace {age_hours:.1f} horas"
            self.failed_checks.append(('freshness', message))
            return False, message
        
        return True, f"Datos recientes: última lectura hace {age_hours:.1f} horas"
    
    def check_station_coverage(self, df: pd.DataFrame, 
                              min_stations: int = 40) -> Tuple[bool, str]:
        """
        Verifica que haya suficientes estaciones reportando
        """
        unique_stations = df['station_id'].nunique()
        
        if unique_stations < min_stations:
            message = f"Estaciones insuficientes: {unique_stations} < {min_stations}"
            self.failed_checks.append(('station_coverage', message))
            return False, message
        
        return True, f"Cobertura de estaciones adecuada: {unique_stations}"
    
    def run_all_checks(self, df: pd.DataFrame, config: dict = None) -> Dict[str, bool]:
        """
        Ejecuta todas las validaciones configuradas
        
        Args:
            df: DataFrame a validar
            config: configuración de validaciones (opcional)
            
        Returns:
            Diccionario con resultados de todas las validaciones
        """
        if config is None:
            config = {
                'required_columns': ['station_id', 'timestamp', 'ph', 'dissolved_oxygen'],
                'max_null_pct': 5.0,
                'duplicate_subset': ['station_id', 'timestamp'],
                'min_records': 100,
                'min_stations': 40
            }
        
        results = {}
        
        # Ejecutar cada validación
        checks = [
            ('completeness', lambda: self.check_completeness(df, config['required_columns'])),
            ('nulls', lambda: self.check_nulls(df, config['max_null_pct'])),
            ('duplicates', lambda: self.check_duplicates(df, config['duplicate_subset'])),
            ('record_count', lambda: self.check_record_count(df, config['min_records'])),
            ('station_coverage', lambda: self.check_station_coverage(df, config['min_stations']))
        ]
        
        for check_name, check_func in checks:
            try:
                passed, message = check_func()
                results[check_name] = {
                    'passed': passed,
                    'message': message
                }
            except Exception as e:
                results[check_name] = {
                    'passed': False,
                    'message': f"Error en validación: {str(e)}"
                }
                self.failed_checks.append((check_name, str(e)))
        
        self.validation_results = results
        return results
    
    def get_summary(self) -> dict:
        """
        Retorna un resumen de las validaciones
        """
        if not self.validation_results:
            return {'status': 'No se han ejecutado validaciones'}
        
        total_checks = len(self.validation_results)
        passed_checks = sum(1 for r in self.validation_results.values() if r['passed'])
        failed_checks = total_checks - passed_checks
        
        return {
            'total_checks': total_checks,
            'passed': passed_checks,
            'failed': failed_checks,
            'success_rate': round((passed_checks / total_checks) * 100, 2),
            'all_passed': failed_checks == 0,
            'failed_check_details': self.failed_checks
        }
    
    def print_report(self):
        """
        Imprime un reporte legible de las validaciones
        """
        print("\n" + "="*70)
        print("📊 REPORTE DE VALIDACIÓN DE CALIDAD DE DATOS")
        print("="*70)
        
        if not self.validation_results:
            print("⚠️  No se han ejecutado validaciones")
            return
        
        for check_name, result in self.validation_results.items():
            status = "✅ PASS" if result['passed'] else "❌ FAIL"
            print(f"\n{status} - {check_name.upper()}")
            print(f"   {result['message']}")
        
        print("\n" + "-"*70)
        summary = self.get_summary()
        print(f"📈 RESUMEN:")
        print(f"   Total de validaciones: {summary['total_checks']}")
        print(f"   Pasadas: {summary['passed']}")
        print(f"   Fallidas: {summary['failed']}")
        print(f"   Tasa de éxito: {summary['success_rate']}%")
        print("="*70 + "\n")