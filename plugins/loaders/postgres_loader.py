"""
PostgreSQL Loader - Carga datos en el Data Warehouse
"""

import pandas as pd
import psycopg2
from sqlalchemy import create_engine
from contextlib import contextmanager
import os


class PostgreSQLLoader:
    """
    Gestiona conexiones y carga de datos a PostgreSQL
    """
    
    def __init__(self):
        self.host = os.getenv('DWH_HOST', 'postgres-dwh')
        self.port = os.getenv('DWH_PORT', '5432')
        self.database = os.getenv('DWH_DATABASE', 'water_quality_dwh')
        self.user = os.getenv('DWH_USER', 'dwh_user')
        self.password = os.getenv('DWH_PASSWORD', 'dwh_password')
        
        self.connection_string = (
            f"postgresql://{self.user}:{self.password}@"
            f"{self.host}:{self.port}/{self.database}"
        )
    
    @contextmanager
    def get_connection(self):
        """Context manager para conexiones"""
        conn = psycopg2.connect(
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.user,
            password=self.password
        )
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()
    
    def get_engine(self):
        """Retorna SQLAlchemy engine para pandas"""
        return create_engine(self.connection_string)
    
    def load_dataframe(self, df, table_name, if_exists='append', index=False):
        """
        Carga un DataFrame a PostgreSQL usando pandas.to_sql
        
        Args:
            df: DataFrame a cargar
            table_name: nombre de la tabla destino
            if_exists: 'fail', 'replace', 'append'
            index: incluir índice del DataFrame
        
        Returns:
            número de filas cargadas
        """
        engine = self.get_engine()
        
        try:
            rows_affected = df.to_sql(
                name=table_name,
                con=engine,
                if_exists=if_exists,
                index=index,
                method='multi',
                chunksize=1000
            )
            
            print(f"✅ Cargadas {len(df)} filas a tabla '{table_name}'")
            return len(df)
            
        except Exception as e:
            print(f"❌ Error al cargar datos a '{table_name}': {str(e)}")
            raise e
        finally:
            engine.dispose()
    
    def execute_query(self, query, params=None):
        """Ejecuta query SQL y retorna resultados"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(query, params)
            
            if cursor.description:  # Si hay resultados
                columns = [desc[0] for desc in cursor.description]
                results = cursor.fetchall()
                return pd.DataFrame(results, columns=columns)
            else:
                return None
    
    def execute_script(self, sql_script):
        """Ejecuta un script SQL completo"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(sql_script)
            print(f"✅ Script SQL ejecutado correctamente")
    
    def truncate_table(self, table_name):
        """Trunca una tabla (elimina todos los registros)"""
        query = f"TRUNCATE TABLE {table_name} CASCADE;"
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(query)
            print(f"✅ Tabla '{table_name}' truncada")
    
    def get_table_count(self, table_name):
        """Retorna el número de filas en una tabla"""
        query = f"SELECT COUNT(*) FROM {table_name};"
        result = self.execute_query(query)
        return result.iloc[0, 0] if result is not None else 0
    
    def table_exists(self, table_name):
        """Verifica si una tabla existe"""
        query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_name = %s
            );
        """
        result = self.execute_query(query, (table_name,))
        return result.iloc[0, 0] if result is not None else False
    
    def load_raw_data(self, df, file_source):
        """Carga datos RAW con metadatos de origen"""
        df['file_source'] = file_source
        df['loaded_at'] = pd.Timestamp.now()
        
        return self.load_dataframe(
            df=df,
            table_name='raw_water_data',
            if_exists='append'
        )
    
    def load_clean_data(self, df):
        """Carga datos limpios y transformados"""
        return self.load_dataframe(
            df=df,
            table_name='clean_water_data',
            if_exists='append'
        )
    
    def load_daily_stats(self, df):
        """Carga estadísticas diarias (upsert)"""
        # Eliminar registros del día si existen
        if 'date' in df.columns:
            dates = df['date'].unique()
            for date in dates:
                delete_query = f"""
                    DELETE FROM daily_water_stats 
                    WHERE date = '{date}';
                """
                self.execute_query(delete_query)
        
        return self.load_dataframe(
            df=df,
            table_name='daily_water_stats',
            if_exists='append'
        )
    
    def load_quality_alerts(self, df):
        """Carga alertas de calidad"""
        if len(df) > 0:
            return self.load_dataframe(
                df=df,
                table_name='quality_alerts',
                if_exists='append'
            )
        else:
            print("ℹ️  No hay alertas para cargar")
            return 0
    
    def load_data_mart(self, df):
        """Carga Data Mart final (upsert)"""
        # Eliminar registros del día si existen
        if 'date' in df.columns:
            dates = df['date'].unique()
            for date in dates:
                delete_query = f"""
                    DELETE FROM water_quality_mart 
                    WHERE date = '{date}';
                """
                self.execute_query(delete_query)
        
        return self.load_dataframe(
            df=df,
            table_name='water_quality_mart',
            if_exists='append'
        )
    
    def log_pipeline_execution(self, dag_id, task_id, status, 
                               records_processed=0, records_failed=0, 
                               execution_time=0, error_message=None):
        """Registra ejecución del pipeline"""
        log_entry = pd.DataFrame([{
            'execution_date': pd.Timestamp.now(),
            'dag_id': dag_id,
            'task_id': task_id,
            'status': status,
            'records_processed': records_processed,
            'records_failed': records_failed,
            'execution_time_seconds': execution_time,
            'error_message': error_message
        }])
        
        return self.load_dataframe(
            df=log_entry,
            table_name='pipeline_execution_log',
            if_exists='append'
        )
    
    def get_latest_data_date(self, table_name='raw_water_data'):
        """Obtiene la fecha más reciente en una tabla"""
        query = f"""
            SELECT MAX(timestamp::date) as latest_date 
            FROM {table_name};
        """
        result = self.execute_query(query)
        return result.iloc[0, 0] if result is not None else None
    
    def get_data_quality_metrics(self):
        """Obtiene métricas de calidad de datos"""
        query = """
            SELECT 
                COUNT(*) as total_records,
                COUNT(DISTINCT station_id) as unique_stations,
                COUNT(*) FILTER (WHERE is_anomaly = true) as anomalies,
                AVG(water_quality_index) as avg_wqi,
                MIN(timestamp) as earliest_record,
                MAX(timestamp) as latest_record
            FROM clean_water_data;
        """
        return self.execute_query(query)