#!/bin/bash

# ============================================================================
# Water Quality ELT Pipeline - Setup Script
# ============================================================================

set -e  # Detener en caso de error

echo "🌊 Water Quality ELT Pipeline - Setup"
echo "======================================"
echo ""

# Colores para output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Verificar requisitos
echo "📋 Verificando requisitos..."

if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker no está instalado${NC}"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}❌ Docker Compose no está instalado${NC}"
    exit 1
fi

echo -e "${GREEN}✅ Docker y Docker Compose encontrados${NC}"
echo ""

# Crear estructura de directorios
echo "📁 Creando estructura de directorios..."

mkdir -p dags/config
mkdir -p plugins/data_generator
mkdir -p plugins/extractors
mkdir -p plugins/loaders
mkdir -p plugins/transformers
mkdir -p plugins/validators
mkdir -p sql
mkdir -p data/raw
mkdir -p data/processed
mkdir -p data/stations
mkdir -p logs
mkdir -p notebooks

echo -e "${GREEN}✅ Directorios creados${NC}"
echo ""

# Crear archivos __init__.py
echo "🐍 Creando archivos __init__.py..."

touch dags/__init__.py
touch plugins/__init__.py
touch plugins/data_generator/__init__.py
touch plugins/extractors/__init__.py
touch plugins/loaders/__init__.py
touch plugins/transformers/__init__.py
touch plugins/validators/__init__.py

echo -e "${GREEN}✅ Archivos __init__.py creados${NC}"
echo ""

# Crear archivo .env si no existe
if [ ! -f .env ]; then
    echo "⚙️  Creando archivo .env..."
    
    cat > .env << EOF
# Airflow Configuration
AIRFLOW_UID=$(id -u)
AIRFLOW_GID=0
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow

# Data Warehouse PostgreSQL
DWH_HOST=postgres-dwh
DWH_PORT=5432
DWH_DATABASE=water_quality_dwh
DWH_USER=dwh_user
DWH_PASSWORD=dwh_password

# Airflow Metadata PostgreSQL
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow

# Python Dependencies
_PIP_ADDITIONAL_REQUIREMENTS=faker pandas numpy psycopg2-binary sqlalchemy pyarrow
EOF
    
    echo -e "${GREEN}✅ Archivo .env creado${NC}"
else
    echo -e "${YELLOW}⚠️  Archivo .env ya existe, no se sobrescribirá${NC}"
fi
echo ""

# Ajustar permisos (importante en Linux)
echo "🔐 Ajustando permisos..."

chmod -R 777 logs data 2>/dev/null || {
    echo -e "${YELLOW}⚠️  No se pudieron ajustar permisos (puede requerir sudo)${NC}"
}

echo ""

# Inicializar Airflow
echo "🚀 ¿Deseas inicializar Airflow ahora? (s/n)"
read -r response

if [[ "$response" =~ ^([sS][iI]|[sS])$ ]]; then
    echo ""
    echo "Inicializando Airflow..."
    docker-compose up airflow-init
    
    echo ""
    echo "Levantando servicios..."
    docker-compose up -d
    
    echo ""
    echo -e "${GREEN}✅ Servicios iniciados${NC}"
    echo ""
    echo "📊 Verificando estado de contenedores..."
    docker-compose ps
    
    echo ""
    echo -e "${GREEN}🎉 ¡Setup completado!${NC}"
    echo ""
    echo "Puedes acceder a:"
    echo "  • Airflow UI: http://localhost:8080"
    echo "    Usuario: airflow"
    echo "    Password: airflow"
    echo ""
    echo "  • PostgreSQL DWH: localhost:5434"
    echo "    Usuario: dwh_user"
    echo "    Password: dwh_password"
    echo ""
else
    echo ""
    echo -e "${GREEN}✅ Setup de directorios completado${NC}"
    echo ""
    echo "Para iniciar los servicios manualmente, ejecuta:"
    echo "  docker-compose up airflow-init"
    echo "  docker-compose up -d"
    echo ""
fi

echo "📚 Consulta README.md para más información"
echo ""