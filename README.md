# 🌊 Water Quality ELT Pipeline

<div align="center">

![Version](https://img.shields.io/badge/version-1.0.0-blue)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Airflow](https://img.shields.io/badge/airflow-2.7.3-orange)
![PostgreSQL](https://img.shields.io/badge/postgresql-15-blue)
![License](https://img.shields.io/badge/license-MIT-green)

**Pipeline completo de Extract-Load-Transform para monitoreo de calidad del agua en cuencas hidrográficas**

</div>

---

## 📋 Tabla de Contenidos

- [Descripción del Proyecto](#-descripción-del-proyecto)
- [Caso Socioambiental](#-caso-socioambiental)
- [Arquitectura](#-arquitectura)
- [Dataset Sintético](#-dataset-sintético)
- [Instalación](#-instalación)
- [Uso](#-uso)
- [Pipeline ELT](#-pipeline-elt)
- [Estructura del Proyecto](#-estructura-del-proyecto)
- [Monitoreo y Análisis](#-monitoreo-y-análisis)
- [Futuras Mejoras](#-futuras-mejoras)
- [Contribuciones](#-contribuciones)

---

## 🎯 Descripción del Proyecto

Este proyecto implementa un **pipeline ELT (Extract-Load-Transform) completo** para el monitoreo continuo de la calidad del agua en cuencas hidrográficas mediante sensores IoT simulados. Utiliza Apache Airflow para orquestación, PostgreSQL como Data Warehouse, y Python para procesamiento de datos.

### Tecnologías Principales

- **Apache Airflow 2.7.3**: Orquestación de pipelines
- **PostgreSQL 15**: Data Warehouse
- **Docker & Docker Compose**: Containerización
- **Python 3.11**: Procesamiento de datos
- **Pandas, NumPy**: Análisis de datos
- **Faker**: Generación de datos sintéticos

---

## 🌍 Caso Socioambiental

### El Problema

El acceso a agua limpia es un derecho fundamental. En América Latina:
- **70%+** de los cuerpos de agua están contaminados
- Las causas principales son actividades industriales, agrícolas y urbanas
- La falta de monitoreo continuo impide la detección temprana de problemas
- Las decisiones de gestión carecen de datos actualizados

### La Solución

Este sistema simula una **red de 50 estaciones de monitoreo IoT** distribuidas en 5 cuencas hidrográficas principales de México:
- Río Bravo
- Río Pánuco
- Río Grijalva
- Río Usumacinta
- Río Lerma

Cada estación genera **mediciones horarias (24/7)** de múltiples parámetros físico-químicos del agua.

### Impacto Potencial

✅ **Detección temprana**: Alertas automáticas ante contaminación  
✅ **Toma de decisiones**: Datos en tiempo real para autoridades  
✅ **Prevención**: Identificación de patrones antes de crisis  
✅ **Transparencia**: Datos públicos accesibles para ciudadanía  
✅ **Investigación**: Base de datos histórica para estudios científicos

---

## 🏗️ Arquitectura

```
┌─────────────────────────────────────────────────────────────────┐
│                     ARQUITECTURA ELT PIPELINE                    │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┐
│  IoT Sensors     │
│  (Simulados)     │
│  50 Stations     │
│  Hourly Data     │
└────────┬─────────┘
         │
         │ CSV Files
         ▼
┌──────────────────────────────────────────────────────────────────┐
│                      APACHE AIRFLOW                               │
│  ┌────────────┐  ┌─────────────┐  ┌──────────────┐              │
│  │ Generate   │─▶│  Extract    │─▶│  Load Raw    │              │
│  │    Data    │  │    Files    │  │  PostgreSQL  │              │
│  └────────────┘  └─────────────┘  └──────┬───────┘              │
│                                           │                       │
│  ┌─────────────────────────────────────┐ │                       │
│  │      TRANSFORMATION LAYER           │ │                       │
│  │  ┌──────────────┐  ┌──────────────┐│ │                       │
│  │  │   Clean &    │  │  Aggregate & ││ │                       │
│  │  │  Normalize   │─▶│  Calculate   ││◀┘                       │
│  │  │              │  │     KPIs     ││                         │
│  │  └──────────────┘  └──────┬───────┘│                         │
│  └───────────────────────────┼────────┘                         │
│                               │                                   │
│  ┌────────────┐  ┌───────────▼────┐  ┌──────────────┐          │
│  │  Quality   │─▶│   Publish to   │─▶│  Data Mart   │          │
│  │   Checks   │  │   Final Table  │  │  (Analytics) │          │
│  └────────────┘  └────────────────┘  └──────────────┘          │
└──────────────────────────────────────────────────────────────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │   PostgreSQL DWH    │
                    │  ┌───────────────┐  │
                    │  │ raw_water_data│  │
                    │  ├───────────────┤  │
                    │  │ clean_data    │  │
                    │  ├───────────────┤  │
                    │  │ daily_stats   │  │
                    │  ├───────────────┤  │
                    │  │ quality_alerts│  │
                    │  ├───────────────┤  │
                    │  │ water_mart    │  │
                    │  └───────────────┘  │
                    └─────────────────────┘
```

### Componentes del Sistema

1. **Generador de Datos Sintéticos**: Simula sensores IoT con patrones realistas
2. **Apache Airflow**: Orquesta el pipeline diario
3. **PostgreSQL (x2)**: 
   - Base de datos de metadata de Airflow
   - Data Warehouse para datos de agua
4. **Pipeline ELT**: 7 tareas coordinadas
5. **Data Mart**: Tabla consolidada para análisis

---

## 📊 Dataset Sintético

### Características

- **50 estaciones** de monitoreo distribuidas geográficamente
- **Mediciones horarias** (24 por día)
- **~108,000 registros** por ciclo de 90 días
- **Variabilidad realista**: patrones diarios y estacionales
- **Anomalías simuladas** (3% de los datos)
- **Problemas de sensores** (2% de los datos)

### Parámetros Monitoreados

| Parámetro | Descripción | Rango Normal | Unidad |
|-----------|-------------|--------------|--------|
| **pH** | Acidez/Alcalinidad | 6.5 - 8.5 | pH |
| **dissolved_oxygen** | Oxígeno disuelto | 5.0 - 14.0 | mg/L |
| **turbidity** | Turbiedad | 0 - 50 | NTU |
| **temperature** | Temperatura del agua | 10 - 30 | °C |
| **conductivity** | Conductividad eléctrica | 50 - 1500 | μS/cm |
| **nitrate** | Nitratos | 0 - 10 | mg/L |
| **phosphate** | Fosfatos | 0 - 0.5 | mg/L |
| **heavy_metals** | Metales pesados | 0 - 0.05 | mg/L |

### Índice de Calidad del Agua (WQI)

El sistema calcula un **Water Quality Index (WQI)** de 0-100 que consolida todos los parámetros:

- **90-100**: Excelente 🟢
- **70-89**: Buena 🟡
- **50-69**: Aceptable 🟠
- **25-49**: Mala 🔴
- **0-24**: Muy Mala ⚫

### Ejemplo de Registro

```json
{
  "station_id": "WQ-023",
  "timestamp": "2024-11-30 14:00:00",
  "latitude": 19.4326,
  "longitude": -99.1332,
  "ph": 7.2,
  "dissolved_oxygen": 8.5,
  "turbidity": 12.3,
  "temperature": 22.1,
  "conductivity": 425.0,
  "nitrate": 2.1,
  "phosphate": 0.12,
  "heavy_metals": 0.008,
  "water_quality_index": 87.5,
  "quality_category": "Buena"
}
```

---

## 🚀 Instalación

### Requisitos Previos

- Docker Desktop (20.10+)
- Docker Compose (2.0+)
- 4GB RAM mínimo recomendado
- 10GB espacio en disco

### Pasos de Instalación

1. **Clonar el repositorio**

```bash
git clone https://github.com/tu-usuario/water-quality-elt-pipeline.git
cd water-quality-elt-pipeline
```

2. **Configurar variables de entorno**

```bash
cp .env.example .env
# Editar .env si es necesario (valores por defecto funcionan)
```

3. **Crear directorios necesarios**

```bash
mkdir -p logs data/raw data/processed data/stations dags plugins sql
```

4. **Ajustar permisos (Linux/Mac)**

```bash
echo -e "AIRFLOW_UID=$(id -u)" > .env
```

5. **Levantar servicios**

```bash
docker-compose up -d
```

6. **Verificar estado de contenedores**

```bash
docker-compose ps
```

Deberías ver 4 contenedores corriendo:
- `postgres-airflow` (puerto 5433)
- `postgres-dwh` (puerto 5434)
- `airflow-webserver` (puerto 8080)
- `airflow-scheduler`

---

## 💻 Uso

### Acceder a Airflow UI

1. Abrir navegador en: `http://localhost:8080`
2. Usuario: `airflow`
3. Contraseña: `airflow`

### Ejecutar el Pipeline

#### Opción 1: Ejecución Manual

1. En Airflow UI, buscar el DAG `water_quality_elt_pipeline`
2. Activar el toggle (switch) del DAG
3. Click en "▶️ Trigger DAG"
4. Seleccionar fecha de ejecución

#### Opción 2: Programación Automática

El DAG está configurado para ejecutarse **diariamente a medianoche** (`@daily`).

### Monitorear Ejecución

En Airflow UI puedes ver:
- **Graph View**: Flujo visual de tareas
- **Tree View**: Histórico de ejecuciones
- **Gantt View**: Tiempo de ejecución por tarea
- **Logs**: Logs detallados de cada tarea

### Consultar Datos

#### Opción 1: Línea de Comandos

```bash
# Conectar al Data Warehouse
docker exec -it postgres-dwh psql -U dwh_user -d water_quality_dwh

# Consultas de ejemplo
SELECT COUNT(*) FROM raw_water_data;
SELECT * FROM water_quality_mart ORDER BY date DESC LIMIT 10;
SELECT * FROM quality_alerts WHERE severity = 'critical' ORDER BY timestamp DESC;
```

#### Opción 2: Cliente SQL

Conectar con cualquier cliente PostgreSQL:
- **Host**: localhost
- **Port**: 5434
- **Database**: water_quality_dwh
- **User**: dwh_user
- **Password**: dwh_password

---

## 🔄 Pipeline ELT

### Flujo Completo

El pipeline ejecuta 7 tareas secuenciales:

```
generate_data → extract → load_raw → transform_clean → 
transform_aggregates → quality_checks → publish
```

### Descripción de Tareas

#### 1️⃣ **generate_data** (Generación de Datos)
- Genera datos sintéticos para el día de ejecución
- Simula 50 estaciones con mediciones horarias
- Inyecta anomalías y problemas de sensores
- Salida: CSV con ~1,200 registros

#### 2️⃣ **extract** (Extracción)
- Lee archivo CSV generado
- Valida estructura de datos
- Convierte a formato Parquet para eficiencia
- Pasa datos a siguiente tarea vía XCom

#### 3️⃣ **load_raw** (Carga RAW)
- Carga datos sin procesar a PostgreSQL
- Tabla: `raw_water_data`
- Registra metadata (archivo origen, timestamp)
- Log de ejecución

#### 4️⃣ **transform_clean** (Limpieza)
- Elimina valores inválidos y fuera de rango
- Maneja valores nulos mediante interpolación
- Detecta outliers usando IQR
- Calcula Water Quality Index (WQI)
- Clasifica calidad del agua
- Marca anomalías con razones
- Carga a: `clean_water_data`

**Métricas generadas:**
- Registros inválidos eliminados
- Valores nulos manejados
- Outliers detectados
- Anomalías marcadas

#### 5️⃣ **transform_aggregates** (Agregaciones)
- Crea estadísticas diarias por estación
- Genera alertas de calidad del agua
- Construye Data Mart consolidado
- Combina con metadatos de estaciones

**Tablas actualizadas:**
- `daily_water_stats`: Promedios diarios, conteos por categoría
- `quality_alerts`: Alertas críticas (pH extremo, oxígeno bajo, etc.)
- `water_quality_mart`: Tabla final para análisis

#### 6️⃣ **quality_checks** (Validaciones)
- Verifica integridad de datos
- Cuenta registros procesados
- Valida estaciones activas
- Genera métricas de calidad
- Identifica alertas críticas

**Validaciones:**
- Total de registros > 0
- Estaciones activas >= 40
- Datos recientes

#### 7️⃣ **publish** (Publicación)
- Consolida Data Mart final
- Genera resumen ejecutivo
- Muestra estadísticas del día
- Prepara datos para consumo

### Tiempo de Ejecución Estimado

- **Generación**: ~30 segundos
- **Extracción**: ~5 segundos
- **Carga RAW**: ~10 segundos
- **Limpieza**: ~20 segundos
- **Agregaciones**: ~15 segundos
- **Validaciones**: ~10 segundos
- **Publicación**: ~5 segundos

**Total**: ~1.5 minutos por ejecución

---

## 📁 Estructura del Proyecto

```
water-quality-elt-pipeline/
│
├── README.md                          # Este archivo
├── docker-compose.yml                 # Configuración Docker
├── .env.example                       # Variables de entorno
├── requirements.txt                   # Dependencias Python
│
├── dags/
│   ├── __init__.py
│   └── water_quality_elt_dag.py       # DAG principal de Airflow
│
├── plugins/
│   ├── __init__.py
│   ├── data_generator/
│   │   ├── __init__.py
│   │   └── synthetic_data_generator.py  # Generador de datos
│   │
│   ├── extractors/
│   │   ├── __init__.py
│   │   └── file_extractor.py          # Extractor de archivos
│   │
│   ├── loaders/
│   │   ├── __init__.py
│   │   └── postgres_loader.py         # Conexión PostgreSQL
│   │
│   ├── transformers/
│   │   ├── __init__.py
│   │   ├── data_cleaner.py            # Limpieza de datos
│   │   └── aggregator.py              # Agregaciones y KPIs
│   │
│   └── validators/
│       ├── __init__.py
│       └── quality_checker.py         # Validaciones de calidad
│
├── sql/
│   ├── create_tables.sql              # Schema del DWH
│   └── create_views.sql               # Vistas analíticas
│
├── data/
│   ├── raw/                           # Datos brutos (CSV)
│   ├── processed/                     # Datos procesados (Parquet)
│   └── stations/                      # Metadatos de estaciones
│
├── logs/                              # Logs de Airflow
│
└── notebooks/
    └── data_exploration.ipynb         # Análisis exploratorio
```

---

## 📈 Monitoreo y Análisis

### Consultas SQL Útiles

#### Ver últimas métricas

```sql
SELECT * FROM water_quality_mart 
ORDER BY date DESC, avg_wqi DESC 
LIMIT 20;
```

#### Estaciones con peor calidad

```sql
SELECT 
    station_name,
    watershed,
    AVG(avg_wqi) as avg_quality,
    COUNT(*) FILTER (WHERE quality_category IN ('Mala', 'Muy Mala')) as bad_days
FROM water_quality_mart
WHERE date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY station_name, watershed
ORDER BY avg_quality ASC
LIMIT 10;
```

#### Alertas críticas recientes

```sql
SELECT 
    qa.station_id,
    sm.station_name,
    qa.timestamp,
    qa.alert_type,
    qa.parameter_name,
    qa.measured_value,
    qa.severity,
    qa.description
FROM quality_alerts qa
LEFT JOIN station_metadata sm ON qa.station_id = sm.station_id
WHERE qa.timestamp >= CURRENT_DATE - INTERVAL '7 days'
    AND qa.severity = 'critical'
ORDER BY qa.timestamp DESC;
```

#### Tendencias de calidad por cuenca

```sql
SELECT 
    watershed,
    DATE_TRUNC('week', date) as week,
    AVG(avg_wqi) as weekly_avg_wqi,
    SUM(anomaly_count) as total_anomalies
FROM water_quality_mart
WHERE date >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY watershed, week
ORDER BY watershed, week DESC;
```

### Dashboard Recomendado

Se recomienda conectar herramientas de visualización como:
- **Metabase** (open-source, fácil instalación)
- **Grafana** (excelente para time-series)
- **Apache Superset** (potente y personalizable)
- **Power BI / Tableau** (empresarial)

---

## 🔮 Futuras Mejoras

### Corto Plazo

- [ ] **Notificaciones**: Envío de emails/Slack ante alertas críticas
- [ ] **Dashboard integrado**: Visualización en tiempo real
- [ ] **API REST**: Exposición de datos vía FastAPI
- [ ] **Tests unitarios**: Cobertura >80%
- [ ] **CI/CD**: GitHub Actions para deploy automático

### Mediano Plazo

- [ ] **Streaming**: Migración a Apache Kafka + Spark Streaming
- [ ] **Machine Learning**: Predicción de eventos de contaminación
- [ ] **Detección de anomalías**: Algoritmos avanzados (Isolation Forest)
- [ ] **Geolocalización**: Mapas interactivos con Folium/Leaflet
- [ ] **Data Lakehouse**: Integración con Delta Lake

### Largo Plazo

- [ ] **Escalabilidad**: Kubernetes para orquestación
- [ ] **Datos reales**: Integración con APIs de sensores reales
- [ ] **Multi-región**: Monitoreo de múltiples países
- [ ] **Blockchain**: Trazabilidad inmutable de mediciones
- [ ] **Modelo predictivo**: ML para forecasting de calidad

---

## 🛠️ Troubleshooting

### Problema: Contenedores no inician

**Solución:**
```bash
docker-compose down -v
docker-compose up -d
```

### Problema: Airflow UI no carga

**Verificar logs:**
```bash
docker-compose logs airflow-webserver
```

**Reiniciar webserver:**
```bash
docker-compose restart airflow-webserver
```

### Problema: Error de permisos en Linux

**Solución:**
```bash
sudo chown -R $(id -u):$(id -g) logs data dags plugins
```

### Problema: DAG no aparece en UI

**Verificar sintaxis:**
```bash
docker exec -it airflow-scheduler airflow dags list
docker exec -it airflow-scheduler airflow dags test water_quality_elt_pipeline 2024-11-30
```

### Problema: Error de conexión a PostgreSQL

**Verificar conectividad:**
```bash
docker exec -it airflow-scheduler python -c "from plugins.loaders.postgres_loader import PostgreSQLLoader; loader = PostgreSQLLoader(); print('Conexión OK')"
```

---

## 📄 Licencia

Este proyecto está bajo la licencia **MIT**. Consulta el archivo `LICENSE` para más detalles.

---

## 🤝 Contribuciones

¡Las contribuciones son bienvenidas! Por favor:

1. Fork el proyecto
2. Crea una rama para tu feature (`git checkout -b feature/AmazingFeature`)
3. Commit tus cambios (`git commit -m 'Add: AmazingFeature'`)
4. Push a la rama (`git push origin feature/AmazingFeature`)
5. Abre un Pull Request

---

## 👥 Autores

- **Data Engineering Team** - *Desarrollo inicial*

---

## 📞 Contacto

- **Email**: data-team@ejemplo.com
- **GitHub**: [@tu-usuario](https://github.com/tu-usuario)

---

## 🙏 Agradecimientos

- Comunidad de Apache Airflow
- Documentación de PostgreSQL
- Proyectos open-source de monitoreo ambiental
- Organizaciones ambientales que inspiran este trabajo

---

<div align="center">

**⭐ Si este proyecto te resulta útil, considera darle una estrella ⭐**

Hecho con ❤️ para el monitoreo ambiental

</div>