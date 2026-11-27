# TelcoBol — Makefile
# Uso: make <comando>

.PHONY: help up down restart logs status pipeline clean

help:
	@echo ""
	@echo "  TelcoBol — Stack Open Source Local"
	@echo "  ════════════════════════════════════"
	@echo "  make up         → Levanta todos los servicios"
	@echo "  make down       → Detiene todos los servicios"
	@echo "  make restart    → Reinicia el stack"
	@echo "  make logs       → Ver logs en tiempo real"
	@echo "  make status     → Estado de los contenedores"
	@echo "  make pipeline   → Ejecuta el pipeline Bronze→Silver→Gold"
	@echo "  make clean      → Elimina volúmenes y datos"
	@echo ""
	@echo "  URLs:"
	@echo "  MinIO Console → http://localhost:9001  (credenciales en .env)"
	@echo "  Dagster UI    → http://localhost:3000"
	@echo "  Superset      → http://localhost:8088  (usuario admin; contraseña en .env)"
	@echo "  Grafana       → http://localhost:3001  (usuario admin; contraseña en .env)"
	@echo ""

up:
	@echo "🚀 Levantando TelcoBol Stack..."
	docker compose up -d --build
	@echo ""
	@echo "✅ Servicios levantados. Esperando inicialización (~60s)..."
	@echo "   MinIO Console → http://localhost:9001"
	@echo "   Dagster UI    → http://localhost:3000"
	@echo "   Superset      → http://localhost:8088"
	@echo "   Grafana       → http://localhost:3001"

down:
	docker compose down

restart:
	docker compose down
	docker compose up -d --build

logs:
	docker compose logs -f

logs-dagster:
	docker compose logs -f dagster

logs-superset:
	docker compose logs -f superset

status:
	docker compose ps

pipeline:
	@echo "▶  Ejecutando pipeline completo en Dagster..."
	docker compose exec dagster \
	  dagster job execute \
	  -f telcobol/definitions.py \
	  -j pipeline_telcobol_completo
	@echo "✅ Pipeline ejecutado. Revisa gold.* en PostgreSQL."

psql:
	@echo "💬 Conectando a PostgreSQL..."
	docker compose exec postgres psql -U telcobol -d telcobol

minio-shell:
	docker compose exec minio sh

clean:
	@echo "⚠️  Eliminando volúmenes y datos..."
	docker compose down -v
	@echo "✅ Limpieza completa."
