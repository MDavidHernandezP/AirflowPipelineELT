# 🚀 Guía de Inicio Rápido - Water Quality ELT Pipeline

Esta guía te llevará desde cero hasta tener el pipeline corriendo en menos de 10 minutos.

---

## ✅ Checklist Pre-instalación

Antes de comenzar, asegúrate de tener:

- [ ] Docker Desktop instalado y corriendo
- [ ] Docker Compose instalado (v2.0+)
- [ ] 4GB RAM disponible
- [ ] 10GB espacio en disco
- [ ] Conexión a internet (para descargar imágenes)

---

## 📦 Paso 1: Obtener el Código

### Opción A: Clonar desde GitHub

```bash
git clone https://github.com/tu-usuario/water-quality-elt-pipeline.git
cd water-quality-elt-pipeline
```

### Opción B: Crear desde cero

```bash
mkdir water-quality-elt-pipeline
cd water-quality-elt-pipeline

# Crear estructura de directorios
mkdir -p dags plugins/data_generator plugins/loaders plugins/transformers
mkdir -p sql data/raw data/processed data/stations logs
```

Luego, copia los archivos proporcionados en este proyecto a sus respectivas ubicaciones.

---

## ⚙️ Paso 2: Configuración Inicial

### 2.1 Variables de Entorno

```bash
# Crear archivo .env
cat > .env << 'EOF'
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
DWH_HOST=postgres-dwh
DWH_PORT=5432
DWH_DATABASE=water_quality_dwh
DWH_USER=dwh_user
DWH_PASSWORD=dwh_password
_PIP_ADDITIONAL_REQUIREMENTS=faker pandas numpy psycopg2-binary sqlalchemy pyarrow
EOF
```

### 2.2 Crear archivos `__init__.py`

```bash
touch dags/__init__.py
touch plugins/__init__.py
touch plugins/data_generator/__init__.py
touch plugins/loaders/__init__.py
touch plugins/transformers/__init__.py
```

### 2.3 Ajustar Permisos (Linux/Mac)

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
chmod -R 777 logs data
```

---

## 🐳 Paso 3: Levantar Servicios Docker

### 3.1 Inicializar Airflow

```bash
# Primera vez: inicializar base de datos y crear usuario admin
docker-compose up airflow-init

# Esperar hasta ver: "airflow-init exited with code 0"
```

### 3.2 Levantar todos los servicios

```bash
docker-compose up -d
```

### 3.3 Verificar estado

```bash
docker-compose ps
```

**Salida esperada:**

```
NAME                    STATUS              PORTS
postgres-airflow        Up (healthy)        0.0.0.0:5433->5432/tcp
postgres-dwh            Up (healthy)        0.0.0.0:5434->5432/tcp
airflow-webserver       Up (healthy)        0.0.0.0:8080->8080/tcp
airflow-scheduler       Up (healthy)        
```

### 3.4 Ver logs (opcional)

```bash
# Ver logs de todos los servicios
docker-compose logs -f

# Ver logs solo del scheduler
docker-compose logs -f airflow-scheduler

# Para salir: Ctrl + C
```

---

## 🌐 Paso 4: Acceder a Airflow

### 4.1 Abrir Airflow UI

1. Abrir navegador en: **http://localhost:8080**
2. Usar credenciales:
   - **Usuario**: `airflow`
   - **Contraseña**: `airflow`

### 4.2 Verificar DAG

En la página principal deberías ver:
- DAG: **`water_quality_elt_pipeline`**
- Estado: **Pausado** (toggle en OFF)

---

## ▶️ Paso 5: Ejecutar el Pipeline

### Opción 1: Ejecución Manual (Recomendado para primera vez)

1. Click en el nombre del DAG: `water_quality_elt_pipeline`
2. En la esquina superior derecha, click en **▶️ (Play)** → "Trigger DAG"
3. En el modal:
   - Dejar la fecha sugerida (hoy)
   - Click en **"Trigger"**

### Opción 2: Activar Ejecución Programada

1. En la lista de DAGs, activar el **toggle** (switch) del DAG
2. El DAG se ejecutará automáticamente cada día a medianoche

### 5.1 Monitorear Ejecución

**Vista de Grafo:**
1. Click en el DAG
2. Tab **"Graph"**
3. Verás las 7 tareas conectadas
4. Colores:
   - 🟢 Verde: Exitosa
   - 🟡 Amarillo: En ejecución
   - 🔴 Rojo: Error
   - ⚪ Blanco: No ejecutada

**Ver Logs:**
1. Click en cualquier tarea (cuadro)
2. Click en **"Log"**
3. Verás la salida detallada de la tarea

---

## 🗃️ Paso 6: Verificar Datos en PostgreSQL

### 6.1 Conexión vía CLI

```bash
# Conectar al Data Warehouse
docker exec -it postgres-dwh psql -U dwh_user -d water_quality_dwh
```

### 6.2 Consultas de Verificación

```sql
-- Ver tablas creadas
\dt

-- Contar registros en tabla RAW
SELECT COUNT(*) FROM raw_water_data;

-- Ver últimas 5 mediciones
SELECT station_id, timestamp, ph, dissolved_oxygen, water_quality_index 
FROM clean_water_data 
ORDER BY timestamp DESC 
LIMIT 5;

-- Ver resumen del Data Mart
SELECT * FROM water_quality_mart ORDER BY date DESC LIMIT 5;

-- Ver alertas críticas
SELECT * FROM quality_alerts WHERE severity = 'critical';

-- Salir de psql
\q
```

### 6.3 Conexión con Cliente SQL (Opcional)

Usa cualquier cliente PostgreSQL (DBeaver, pgAdmin, TablePlus):

- **Host**: `localhost`
- **Port**: `5434`
- **Database**: `water_quality_dwh`
- **User**: `dwh_user`
- **Password**: `dwh_password`

---

## 📊 Paso 7: Explorar Resultados

### Ver Estadísticas del Pipeline

```sql
SELECT 
    execution_date,
    task_id,
    status,
    records_processed,
    execution_time_seconds
FROM pipeline_execution_log
ORDER BY execution_date DESC
LIMIT 10;
```

### Dashboard Básico - Top KPIs

```sql
-- Calidad promedio por cuenca
SELECT 
    watershed,
    ROUND(AVG(avg_wqi), 2) as promedio_calidad,
    COUNT(DISTINCT station_id) as num_estaciones,
    SUM(alert_count) as total_alertas
FROM water_quality_mart
GROUP BY watershed
ORDER BY promedio_calidad DESC;

-- Estaciones con más anomalías
SELECT 
    station_name,
    watershed,
    SUM(anomaly_count) as total_anomalias,
    ROUND(AVG(avg_wqi), 2) as calidad_promedio
FROM water_quality_mart
GROUP BY station_name, watershed
ORDER BY total_anomalias DESC
LIMIT 10;
```

---

## 🧪 Paso 8: Probar Generador de Datos (Opcional)

Puedes generar datos adicionales manualmente:

```bash
# Generar datos para una fecha específica
docker exec -it airflow-scheduler python /opt/airflow/plugins/data_generator/synthetic_data_generator.py 2024-12-01

# Verificar archivo generado
docker exec -it airflow-scheduler ls -lh /opt/airflow/data/raw/
```

---

## 🔄 Comandos Útiles

### Gestión de Servicios

```bash
# Detener todos los servicios
docker-compose down

# Detener y eliminar volúmenes (CUIDADO: borra datos)
docker-compose down -v

# Reiniciar solo un servicio
docker-compose restart airflow-scheduler

# Ver uso de recursos
docker stats
```

### Mantenimiento de Airflow

```bash
# Listar DAGs
docker exec -it airflow-scheduler airflow dags list

# Verificar errores en un DAG
docker exec -it airflow-scheduler airflow dags test water_quality_elt_pipeline 2024-11-30

# Limpiar ejecuciones antiguas (más de 30 días)
docker exec -it airflow-scheduler airflow db clean --clean-before-timestamp "2024-10-01" -y
```

### Limpieza de Datos

```bash
# Conectar a PostgreSQL
docker exec -it postgres-dwh psql -U dwh_user -d water_quality_dwh

# Truncar todas las tablas (CUIDADO: borra todo)
TRUNCATE TABLE raw_water_data, clean_water_data, daily_water_stats, quality_alerts, water_quality_mart, pipeline_execution_log CASCADE;
```

---

## 🐛 Solución de Problemas Comunes

### Problema: "Port already in use"

**Causa**: Los puertos 5433, 5434 u 8080 están ocupados

**Solución**:
```bash
# Identificar proceso usando el puerto
lsof -i :8080
# o en Windows
netstat -ano | findstr :8080

# Matar el proceso o cambiar puerto en docker-compose.yml
```

### Problema: DAG no aparece en UI

**Solución**:
```bash
# 1. Verificar sintaxis del DAG
docker exec -it airflow-scheduler python -m py_compile /opt/airflow/dags/water_quality_elt_dag.py

# 2. Refrescar DAGs manualmente
docker exec -it airflow-scheduler airflow dags reserialize

# 3. Revisar logs del scheduler
docker-compose logs airflow-scheduler | grep ERROR
```

### Problema: Tareas fallan con error de módulo no encontrado

**Solución**:
```bash
# Verificar instalación de dependencias
docker exec -it airflow-scheduler pip list | grep -E "pandas|faker|psycopg2"

# Reinstalar si es necesario
docker-compose down
docker-compose up -d
```

### Problema: Base de datos no inicializa

**Solución**:
```bash
# Eliminar volúmenes y reiniciar
docker-compose down -v
docker volume prune -f
docker-compose up airflow-init
docker-compose up -d
```

---

## 📚 Siguientes Pasos

Una vez que el pipeline esté corriendo exitosamente:

1. **Explora los datos**: Ejecuta las consultas SQL de ejemplo
2. **Personaliza el DAG**: Cambia frecuencia, parámetros, etc.
3. **Agrega visualizaciones**: Conecta Metabase o Grafana
4. **Crea alertas**: Configura notificaciones por email
5. **Escala el sistema**: Aumenta número de estaciones o frecuencia

---

## 🎯 Checklist de Verificación Final

Después de completar todos los pasos:

- [ ] Airflow UI accesible en localhost:8080
- [ ] DAG `water_quality_elt_pipeline` visible
- [ ] Ejecución manual del DAG exitosa
- [ ] Las 7 tareas completadas en verde
- [ ] PostgreSQL contiene datos en las tablas
- [ ] Consultas SQL retornan resultados
- [ ] No hay errores en logs de Docker

---

## 📞 ¿Necesitas Ayuda?

Si encuentras problemas:

1. Revisa la sección de Troubleshooting arriba
2. Consulta los logs: `docker-compose logs -f`
3. Verifica el README principal para más detalles
4. Abre un issue en GitHub con:
   - Descripción del problema
   - Logs de error
   - Pasos para reproducir

---

**¡Felicidades! 🎉 Tu pipeline ELT de monitoreo de calidad del agua está operativo.**

Ahora puedes explorar, modificar y expandir el sistema según tus necesidades.