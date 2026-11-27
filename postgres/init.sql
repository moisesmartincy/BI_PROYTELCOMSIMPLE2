-- TelcoBol — Inicialización PostgreSQL
-- Crea esquemas para Dagster, Superset y datos Gold

-- Esquema para los datos Gold (Dagster los llena)
CREATE SCHEMA IF NOT EXISTS gold;

-- Base de datos adicional para Superset metadata
-- (Superset usará la DB "telcobol" con esquema public por defecto)

-- Extensiones útiles
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Tabla de log de ejecuciones de pipeline (control)
CREATE TABLE IF NOT EXISTS public.pipeline_log (
    id          SERIAL PRIMARY KEY,
    run_at      TIMESTAMP DEFAULT NOW(),
    etapa       VARCHAR(20),
    tabla       VARCHAR(100),
    filas       INTEGER,
    estado      VARCHAR(20),
    mensaje     TEXT
);

-- Vista ejecutiva (se actualizará cuando Gold esté cargado)
CREATE OR REPLACE VIEW public.v_resumen_red AS
SELECT
    'Pendiente — ejecutar pipeline' AS estado,
    NOW() AS actualizado;

COMMENT ON SCHEMA gold IS 'Capa Gold: Data Marts calculados por Dagster+DuckDB';
