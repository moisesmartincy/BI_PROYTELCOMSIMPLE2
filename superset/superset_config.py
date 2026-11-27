import os

# ── Superset Config — TelcoBol ────────────────────────────
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadata DB (PostgreSQL)
SQLALCHEMY_DATABASE_URI = os.environ["DATABASE_URL"]

# Cache simple en memoria
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache"}

# Habilitar carga de CSV en la UI
CSV_EXTENSIONS = {"csv", "tsv"}
ALLOWED_EXTENSIONS = {"csv", "tsv"}

# Configuraciones de seguridad relajadas para desarrollo local
WTF_CSRF_ENABLED = False
TALISMAN_ENABLED = False

# Feature flags útiles
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "ALERT_REPORTS": False,
}

# Logging
ENABLE_TIME_ROTATE = False
ROW_LIMIT = 50000
