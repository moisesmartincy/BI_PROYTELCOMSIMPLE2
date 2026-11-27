#!/bin/bash
# Inicializa Superset: DB, admin user, arranque
set -e

echo "⏳ Inicializando Superset..."

# Inicializar base de datos de Superset
superset db upgrade

# Crear usuario admin (silencia error si ya existe)
superset fab create-admin \
  --username admin \
  --firstname Admin \
  --lastname TelcoBol \
  --email admin@telcobol.local \
  --password "$SUPERSET_ADMIN_PASSWORD" 2>/dev/null || true

# Inicializar roles y permisos
superset init

echo "✅ Superset listo — arrancando servidor..."
exec gunicorn \
  --bind "0.0.0.0:8088" \
  --workers 2 \
  --timeout 120 \
  "superset.app:create_app()"
