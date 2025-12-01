# ============================================================================
# Water Quality ELT Pipeline - Makefile
# ============================================================================

.PHONY: help setup init up down restart logs status clean test db-connect

# Variables
COMPOSE := docker-compose
AIRFLOW_CONTAINER := airflow-scheduler
DWH_CONTAINER := postgres-dwh

help: ## Mostrar ayuda
	@echo "🌊 Water Quality ELT Pipeline - Comandos Disponibles"
	@echo "====================================================="
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

setup: ## Ejecutar setup inicial
	@echo "📦 Ejecutando setup inicial..."
	@bash setup.sh

init: ## Inicializar Airflow
	@echo "🚀 Inicializando Airflow..."
	$(COMPOSE) up airflow-init

up: ## Levantar todos los servicios
	@echo "▶️  Levantando servicios..."
	$(COMPOSE) up -d
	@echo "✅ Servicios iniciados"
	@echo ""
	@make status

down: ## Detener todos los servicios
	@echo "⏹️  Deteniendo servicios..."
	$(COMPOSE) down
	@echo "✅ Servicios detenidos"

down-volumes: ## Detener servicios y eliminar volúmenes (CUIDADO: borra datos)
	@echo "⚠️  ¡ADVERTENCIA! Esto eliminará todos los datos"
	@echo "Presiona Ctrl+C para cancelar, Enter para continuar..."
	@read dummy
	$(COMPOSE) down -v
	@echo "✅ Servicios y volúmenes eliminados"

restart: ## Reiniciar todos los servicios
	@echo "🔄 Reiniciando servicios..."
	$(COMPOSE) restart
	@echo "✅ Servicios reiniciados"

restart-scheduler: ## Reiniciar solo el scheduler
	@echo "🔄 Reiniciando Airflow scheduler..."
	$(COMPOSE) restart airflow-scheduler
	@echo "✅ Scheduler reiniciado"

restart-webserver: ## Reiniciar solo el webserver
	@echo "🔄 Reiniciando Airflow webserver..."
	$(COMPOSE) restart airflow-webserver
	@echo "✅ Webserver reiniciado"

logs: ## Ver logs de todos los servicios
	$(COMPOSE) logs -f

logs-scheduler: ## Ver logs del scheduler
	$(COMPOSE) logs -f airflow-scheduler

logs-webserver: ## Ver logs del webserver
	$(COMPOSE) logs -f airflow-webserver

logs-dwh: ## Ver logs del Data Warehouse
	$(COMPOSE) logs -f postgres-dwh

status: ## Ver estado de contenedores
	@echo "📊 Estado de contenedores:"
	@$(COMPOSE) ps

clean: ## Limpiar archivos temporales
	@echo "🧹 Limpiando archivos temporales..."
	@find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	@find . -type f -name "*.pyc" -delete 2>/dev/null || true
	@find . -type f -name "*.pyo" -delete 2>/dev/null || true
	@echo "✅ Archivos temporales eliminados"

db-connect: ## Conectar a PostgreSQL DWH
	@echo "🔌 Conectando a PostgreSQL Data Warehouse..."
	@echo "Para salir: \q"
	@docker exec -it $(DWH_CONTAINER) psql -U dwh_user -d water_quality_dwh

db-query: ## Ejecutar query SQL en DWH
	@echo "📊 Consultas rápidas disponibles:"
	@echo "1. Contar registros en raw_water_data"
	@echo "2. Ver últimos datos del Data Mart"
	@echo "3. Ver alertas críticas"
	@echo "4. Ver resumen por cuenca"
	@read -p "Selecciona (1-4): " choice; \
	case $$choice in \
		1) docker exec -it $(DWH_CONTAINER) psql -U dwh_user -d water_quality_dwh -c "SELECT COUNT(*) FROM raw_water_data;" ;; \
		2) docker exec -it $(DWH_CONTAINER) psql -U dwh_user -d water_quality_dwh -c "SELECT * FROM water_quality_mart ORDER BY date DESC LIMIT 5;" ;; \
		3) docker exec -it $(DWH_CONTAINER) psql -U dwh_user -d water_quality_dwh -c "SELECT * FROM quality_alerts WHERE severity='critical' ORDER BY timestamp DESC LIMIT 10;" ;; \
		4) docker exec -it $(DWH_CONTAINER) psql -U dwh_user -d water_quality_dwh -c "SELECT * FROM watershed_summary;" ;; \
		*) echo "Opción inválida" ;; \
	esac

test-dag: ## Verificar sintaxis del DAG
	@echo "🧪 Verificando sintaxis del DAG..."
	@docker exec -it $(AIRFLOW_CONTAINER) python -m py_compile /opt/airflow/dags/water_quality_elt_dag.py
	@echo "✅ Sintaxis del DAG correcta"

list-dags: ## Listar DAGs disponibles
	@echo "📋 DAGs disponibles:"
	@docker exec -it $(AIRFLOW_CONTAINER) airflow dags list

trigger-dag: ## Ejecutar DAG manualmente
	@read -p "Fecha de ejecución (YYYY-MM-DD) o 'today': " date; \
	if [ "$$date" = "today" ]; then \
		docker exec -it $(AIRFLOW_CONTAINER) airflow dags trigger water_quality_elt_pipeline; \
	else \
		docker exec -it $(AIRFLOW_CONTAINER) airflow dags trigger water_quality_elt_pipeline --exec-date $$date; \
	fi

generate-data: ## Generar datos sintéticos manualmente
	@read -p "Fecha para generar datos (YYYY-MM-DD): " date; \
	docker exec -it $(AIRFLOW_CONTAINER) python /opt/airflow/plugins/data_generator/synthetic_data_generator.py $$date

stats: ## Ver estadísticas del sistema
	@echo "📊 Estadísticas del Sistema"
	@echo "=========================="
	@echo ""
	@echo "📦 Docker:"
	@docker stats --no-stream
	@echo ""
	@echo "📊 Uso de volúmenes:"
	@docker system df -v | grep water-quality

install-dev: ## Instalar dependencias de desarrollo
	@echo "📦 Instalando dependencias de desarrollo..."
	pip install -r requirements.txt
	@echo "✅ Dependencias instaladas"

backup-db: ## Backup del Data Warehouse
	@echo "💾 Creando backup de la base de datos..."
	@mkdir -p backups
	@docker exec $(DWH_CONTAINER) pg_dump -U dwh_user water_quality_dwh > backups/dwh_backup_$$(date +%Y%m%d_%H%M%S).sql
	@echo "✅ Backup creado en carpeta 'backups/'"

open-airflow: ## Abrir Airflow UI en el navegador
	@echo "🌐 Abriendo Airflow UI..."
	@python -m webbrowser http://localhost:8080 2>/dev/null || \
	xdg-open http://localhost:8080 2>/dev/null || \
	open http://localhost:8080 2>/dev/null || \
	echo "Por favor abre manualmente: http://localhost:8080"

quick-start: init up ## Quick start: inicializar y levantar servicios
	@echo ""
	@echo "🎉 ¡Sistema listo!"
	@echo ""
	@echo "Accede a Airflow UI: http://localhost:8080"
	@echo "Usuario: airflow | Password: airflow"