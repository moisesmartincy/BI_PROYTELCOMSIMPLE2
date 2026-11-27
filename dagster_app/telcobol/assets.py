"""
TelcoBol — Pipeline de Datos
Bronze → Silver → Gold con Dagster + DuckDB + MinIO + PostgreSQL
"""
import io
import os
import duckdb
import pandas as pd
import boto3
import psycopg2
from dagster import asset, AssetExecutionContext, Output, MetadataValue

# ── Configuración desde variables de entorno ──────────────
MINIO_ENDPOINT  = os.getenv("MINIO_ENDPOINT",    "http://minio:9000")
MINIO_ACCESS    = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET    = os.environ["MINIO_SECRET_KEY"]
PG_HOST         = os.getenv("POSTGRES_HOST",     "postgres")
PG_USER         = os.getenv("POSTGRES_USER",     "telcobol")
PG_PASS         = os.environ["POSTGRES_PASSWORD"]
PG_DB           = os.getenv("POSTGRES_DB",       "telcobol")
DATA_DIR        = os.getenv("DATA_DIR",          "/opt/dagster/data/csv")

# Archivos CSV del proyecto
CSV_FILES = [
    "antenas_celdas", "cdr_llamadas", "clientes",
    "eventos_red", "incidencias_red", "kpi_red",
    "logs_dispositivos", "planes", "recargas", "suscripciones",
]

BUCKETS = ["bronze", "silver", "gold"]


# ─────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────
def get_s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        region_name="us-east-1",
    )


def ensure_buckets(s3):
    for bucket in BUCKETS:
        try:
            s3.create_bucket(Bucket=bucket)
        except Exception:
            pass  # ya existe


def df_to_minio(s3, df: pd.DataFrame, bucket: str, key: str):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def df_from_minio(s3, bucket: str, key: str) -> pd.DataFrame:
    obj = s3.get_object(Bucket=bucket, Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def get_pg():
    return psycopg2.connect(
        host=PG_HOST, user=PG_USER,
        password=PG_PASS, dbname=PG_DB
    )


# ─────────────────────────────────────────────────────────
# CAPA BRONZE — Subir CSVs a MinIO raw
# ─────────────────────────────────────────────────────────
@asset(
    group_name="bronze",
    description="Carga los CSV originales al bucket bronze de MinIO sin transformación",
)
def bronze_ingest_csvs(context: AssetExecutionContext):
    s3 = get_s3()
    ensure_buckets(s3)

    loaded = {}
    for name in CSV_FILES:
        path = os.path.join(DATA_DIR, f"{name}.csv")
        if not os.path.exists(path):
            context.log.warning(f"No encontrado: {path}")
            continue
        df = pd.read_csv(path)
        # Guardar como CSV en bronze (raw — sin modificar)
        buf = io.BytesIO()
        df.to_csv(buf, index=False)
        buf.seek(0)
        s3.put_object(Bucket="bronze", Key=f"{name}.csv", Body=buf.getvalue())
        loaded[name] = len(df)
        context.log.info(f"[bronze] {name}: {len(df)} filas → MinIO bronze/{name}.csv")

    return Output(
        value=loaded,
        metadata={
            "tablas_cargadas": MetadataValue.int(len(loaded)),
            "total_filas":     MetadataValue.int(sum(loaded.values())),
            "archivos":        MetadataValue.text(", ".join(loaded.keys())),
        },
    )


# ─────────────────────────────────────────────────────────
# CAPA SILVER — Limpieza y enriquecimiento con DuckDB
# ─────────────────────────────────────────────────────────
@asset(
    group_name="silver",
    deps=[bronze_ingest_csvs],
    description="Limpia y enriquece los datos Bronze con DuckDB, guarda Parquet en silver",
)
def silver_transform(context: AssetExecutionContext):
    s3  = get_s3()
    con = duckdb.connect()

    # Cargar todos los CSVs desde bronze a DuckDB
    for name in CSV_FILES:
        try:
            obj = s3.get_object(Bucket="bronze", Key=f"{name}.csv")
            df  = pd.read_csv(io.BytesIO(obj["Body"].read()))
            con.register(f"raw_{name}", df)
            context.log.info(f"[silver] Registrado raw_{name} ({len(df)} filas)")
        except Exception as e:
            context.log.warning(f"No se pudo cargar {name}: {e}")

    # Transformaciones Silver — limpieza y columnas calculadas
    transforms = {
        "clientes": """
            SELECT *,
                UPPER(ciudad)       AS ciudad_norm,
                UPPER(departamento) AS depto_norm,
                CASE tipo_cliente
                    WHEN 'empresa'   THEN 'B2B'
                    WHEN 'residencial' THEN 'B2C'
                    ELSE 'OTRO'
                END AS segmento
            FROM raw_clientes
            WHERE estado IS NOT NULL
        """,

        "kpi_red": """
            SELECT *,
                CASE
                    WHEN disponibilidad < 95  THEN 'CRITICO'
                    WHEN disponibilidad < 98  THEN 'DEGRADADO'
                    ELSE 'NORMAL'
                END AS estado_disponibilidad,
                CASE
                    WHEN tasa_caida_pct > 5   THEN 'ALTA'
                    WHEN tasa_caida_pct > 2   THEN 'MEDIA'
                    ELSE 'BAJA'
                END AS nivel_caida,
                CASE
                    WHEN congestion_pct > 80  THEN 'CONGESTIONADO'
                    WHEN congestion_pct > 50  THEN 'MODERADO'
                    ELSE 'LIBRE'
                END AS estado_congestion
            FROM raw_kpi_red
        """,

        "cdr_llamadas": """
            SELECT *,
                CASE codigo_resultado
                    WHEN 0 THEN 'exitoso'
                    WHEN 1 THEN 'ocupado'
                    WHEN 2 THEN 'sin_cobertura'
                    ELSE 'fallido'
                END AS resultado_desc,
                CASE
                    WHEN duracion_seg > 600 THEN 'larga'
                    WHEN duracion_seg > 120 THEN 'media'
                    ELSE 'corta'
                END AS categoria_duracion
            FROM raw_cdr_llamadas
            WHERE costo_bs >= 0
        """,

        "incidencias_red": """
            SELECT *,
                CASE severidad
                    WHEN 'alta'  THEN 3
                    WHEN 'media' THEN 2
                    ELSE 1
                END AS nivel_severidad,
                CASE estado
                    WHEN 'abierto' THEN 'PENDIENTE'
                    ELSE 'RESUELTO'
                END AS estado_desc
            FROM raw_incidencias_red
        """,

        "logs_dispositivos": """
            SELECT *,
                CASE
                    WHEN temperatura > 70  THEN 'SOBRECALENTAMIENTO'
                    WHEN temperatura > 55  THEN 'TEMPERATURA_ALTA'
                    WHEN energia < 20      THEN 'BATERIA_CRITICA'
                    WHEN energia < 40      THEN 'BATERIA_BAJA'
                    ELSE 'NORMAL'
                END AS tipo_alerta,
                CAST(alarma AS VARCHAR) AS alarma_str
            FROM raw_logs_dispositivos
        """,

        "suscripciones": """
            SELECT *,
                CASE estado_pago
                    WHEN 'pagado'  THEN 1
                    WHEN 'fallido' THEN 0
                    ELSE 0
                END AS pago_exitoso
            FROM raw_suscripciones
        """,

        "recargas": """
            SELECT *,
                CASE
                    WHEN monto_bs >= 100 THEN 'alto'
                    WHEN monto_bs >= 50  THEN 'medio'
                    ELSE 'bajo'
                END AS segmento_monto
            FROM raw_recargas
            WHERE monto_bs > 0
        """,

        "eventos_red": """
            SELECT *,
                CASE
                    WHEN score_riesgo > 0.7 THEN 'ALTO'
                    WHEN score_riesgo > 0.4 THEN 'MEDIO'
                    ELSE 'BAJO'
                END AS nivel_riesgo
            FROM raw_eventos_red
        """,

        "antenas_celdas": "SELECT * FROM raw_antenas_celdas",
        "planes":          "SELECT * FROM raw_planes",
    }

    saved = {}
    for name, sql in transforms.items():
        try:
            df = con.execute(sql).df()
            df_to_minio(s3, df, "silver", f"{name}.parquet")
            saved[name] = len(df)
            context.log.info(f"[silver] {name}: {len(df)} filas → Parquet")
        except Exception as e:
            context.log.error(f"[silver] ERROR en {name}: {e}")

    con.close()
    return Output(
        value=saved,
        metadata={
            "tablas_procesadas": MetadataValue.int(len(saved)),
            "total_filas":       MetadataValue.int(sum(saved.values())),
        },
    )


# ─────────────────────────────────────────────────────────
# CAPA GOLD — Agregaciones → PostgreSQL
# ─────────────────────────────────────────────────────────
@asset(
    group_name="gold",
    deps=[silver_transform],
    description="Calcula KPIs y data marts con DuckDB, carga en PostgreSQL gold schema",
)
def gold_load_postgres(context: AssetExecutionContext):
    s3  = get_s3()
    con = duckdb.connect()

    # Cargar Parquet Silver en DuckDB
    for name in CSV_FILES:
        try:
            df = df_from_minio(s3, "silver", f"{name}.parquet")
            con.register(name, df)
        except Exception:
            # Fallback CSV directo
            path = os.path.join(DATA_DIR, f"{name}.csv")
            if os.path.exists(path):
                df = pd.read_csv(path)
                con.register(name, df)

    # ── Data Marts Gold ──────────────────────────────────
    gold_queries = {

        # KPI de red consolidado por celda
        "kpi_celda": """
            SELECT
                celda_id,
                ROUND(AVG(disponibilidad),    2) AS disponibilidad_avg,
                ROUND(AVG(tasa_caida_pct),    2) AS tasa_caida_avg,
                ROUND(AVG(congestion_pct),    2) AS congestion_avg,
                ROUND(AVG(trafico_gbh),       2) AS trafico_avg_gbh,
                ROUND(AVG(throughput_dl),     2) AS throughput_avg,
                ROUND(AVG(rsrp_dbm),          2) AS rsrp_avg,
                ROUND(AVG(sinr_db),           2) AS sinr_avg,
                COUNT(*)                           AS total_mediciones,
                SUM(CASE WHEN disponibilidad < 95 THEN 1 ELSE 0 END) AS mediciones_criticas
            FROM kpi_red
            GROUP BY celda_id
        """,

        # Tráfico y facturación por ciudad y tecnología
        "trafico_ciudad": """
            SELECT
                ciudad,
                tecnologia,
                tipo_llamada,
                COUNT(*)                        AS total_eventos,
                ROUND(SUM(datos_mb),       2)   AS total_datos_mb,
                ROUND(SUM(duracion_seg)/60,2)   AS total_minutos,
                ROUND(AVG(costo_bs),       2)   AS costo_promedio,
                ROUND(SUM(costo_bs),       2)   AS ingreso_total,
                SUM(CASE WHEN codigo_resultado = 0 THEN 1 ELSE 0 END) AS llamadas_exitosas,
                SUM(CASE WHEN codigo_resultado != 0 THEN 1 ELSE 0 END) AS llamadas_fallidas
            FROM cdr_llamadas
            GROUP BY ciudad, tecnologia, tipo_llamada
        """,

        # ARPU y clientes por plan
        "arpu_plan": """
            SELECT
                p.nombre_plan,
                p.tecnologia,
                p.tipo_plan,
                p.precio_bs,
                COUNT(DISTINCT s.cliente_id)    AS total_clientes,
                ROUND(SUM(s.monto_pagado),  2)  AS ingresos_total,
                ROUND(AVG(s.monto_pagado),  2)  AS arpu,
                SUM(s.pago_exitoso)              AS pagos_exitosos,
                COUNT(*) - SUM(s.pago_exitoso)  AS pagos_fallidos
            FROM suscripciones s
            JOIN planes p ON s.plan_id = p.plan_id
            GROUP BY p.nombre_plan, p.tecnologia, p.tipo_plan, p.precio_bs
        """,

        # Recargas por canal y mes
        "recargas_canal": """
            SELECT
                canal,
                segmento_monto,
                COUNT(*)                      AS total_recargas,
                ROUND(SUM(monto_bs),   2)     AS monto_total,
                ROUND(AVG(monto_bs),   2)     AS monto_promedio,
                STRFTIME(CAST(fecha_recarga AS TIMESTAMP), '%Y-%m') AS mes
            FROM recargas
            GROUP BY canal, segmento_monto,
                     STRFTIME(CAST(fecha_recarga AS TIMESTAMP), '%Y-%m')
            ORDER BY mes, canal
        """,

        # Resumen incidencias por celda
        "incidencias_resumen": """
            SELECT
                i.celda_id,
                a.ciudad,
                a.tecnologia,
                i.severidad,
                COUNT(*)                                          AS total,
                SUM(CASE WHEN i.estado='abierto'  THEN 1 ELSE 0 END) AS abiertas,
                SUM(CASE WHEN i.estado='cerrado'  THEN 1 ELSE 0 END) AS cerradas
            FROM incidencias_red i
            LEFT JOIN antenas_celdas a ON i.celda_id = a.celda_id
            GROUP BY i.celda_id, a.ciudad, a.tecnologia, i.severidad
        """,

        # Estado de dispositivos (para Grafana)
        "dispositivos_estado": """
            SELECT
                estado,
                tipo_alerta,
                COUNT(*)                            AS total_dispositivos,
                ROUND(AVG(temperatura), 2)          AS temp_promedio,
                ROUND(AVG(energia),     2)          AS energia_promedio,
                ROUND(AVG(trafico_gb),  2)          AS trafico_promedio,
                SUM(CASE WHEN alarma_str='True' THEN 1 ELSE 0 END) AS con_alarma
            FROM logs_dispositivos
            GROUP BY estado, tipo_alerta
        """,

        # Clientes por departamento y segmento
        "clientes_geo": """
            SELECT
                c.departamento,
                c.tipo_cliente,
                c.segmento,
                c.estado,
                COUNT(DISTINCT c.cliente_id)     AS total_clientes,
                ROUND(SUM(r.monto_bs), 2)        AS total_recargado,
                COUNT(r.recarga_id)               AS num_recargas,
                ROUND(AVG(r.monto_bs), 2)         AS recarga_promedio
            FROM clientes c
            LEFT JOIN recargas r ON c.cliente_id = r.cliente_id
            GROUP BY c.departamento, c.tipo_cliente, c.segmento, c.estado
        """,

        # Eventos de riesgo
        "eventos_riesgo": """
            SELECT
                tipo_evento,
                nivel_riesgo,
                COUNT(*)                              AS total_eventos,
                ROUND(AVG(score_riesgo),        3)   AS riesgo_promedio,
                ROUND(AVG(monto_afectado_bs),   2)   AS monto_promedio,
                ROUND(SUM(monto_afectado_bs),   2)   AS monto_total,
                ROUND(AVG(porcentaje_uso_pct),  2)   AS uso_promedio_pct
            FROM eventos_red
            GROUP BY tipo_evento, nivel_riesgo
            ORDER BY monto_total DESC
        """,

        # Resumen ejecutivo general
        "resumen_ejecutivo": """
            SELECT
                COUNT(DISTINCT c.cliente_id)    AS total_clientes,
                COUNT(DISTINCT CASE WHEN c.estado='activo' THEN c.cliente_id END) AS clientes_activos,
                ROUND(SUM(r.monto_bs), 2)       AS total_ingresos_recargas,
                COUNT(DISTINCT r.recarga_id)    AS total_recargas,
                COUNT(DISTINCT s.suscripcion_id) AS total_suscripciones
            FROM clientes c
            LEFT JOIN recargas r     ON c.cliente_id = r.cliente_id
            LEFT JOIN suscripciones s ON c.cliente_id = s.cliente_id
        """,
    }

    # ── Cargar en PostgreSQL ─────────────────────────────
    pg_conn = get_pg()
    pg_conn.autocommit = True
    cur = pg_conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS gold;")

    dtype_pg = {
        "int64":   "BIGINT",   "int32":    "INTEGER",
        "float64": "FLOAT8",   "float32":  "FLOAT4",
        "object":  "TEXT",     "bool":     "BOOLEAN",
        "datetime64[ns]": "TIMESTAMP",
    }

    loaded = {}
    for tname, sql in gold_queries.items():
        try:
            df = con.execute(sql).df()
            cur.execute(f"DROP TABLE IF EXISTS gold.{tname};")

            cols_def = ", ".join(
                f'"{c}" {dtype_pg.get(str(df[c].dtype), "TEXT")}'
                for c in df.columns
            )
            cur.execute(f"CREATE TABLE gold.{tname} ({cols_def});")

            if len(df) > 0:
                cols_str  = ", ".join(f'"{c}"' for c in df.columns)
                vals_ph   = ", ".join(["%s"] * len(df.columns))
                rows = [
                    tuple(None if pd.isna(v) else v for v in row)
                    for row in df.itertuples(index=False, name=None)
                ]
                cur.executemany(
                    f"INSERT INTO gold.{tname} ({cols_str}) VALUES ({vals_ph})",
                    rows,
                )
            loaded[tname] = len(df)
            context.log.info(f"[gold] {tname}: {len(df)} filas → PostgreSQL")
        except Exception as e:
            context.log.error(f"[gold] ERROR en {tname}: {e}")

    cur.close()
    pg_conn.close()
    con.close()

    return Output(
        value=loaded,
        metadata={
            "tablas_gold":   MetadataValue.int(len(loaded)),
            "total_filas":   MetadataValue.int(sum(loaded.values())),
            "tablas":        MetadataValue.text(", ".join(loaded.keys())),
        },
    )


# ─────────────────────────────────────────────────────────
# CAPA GOLD ML — Inteligencia Artificial (Predicción de Churn)
# ─────────────────────────────────────────────────────────
@asset(
    group_name="gold",
    deps=[silver_transform],
    description="Entrena un modelo Random Forest para predecir el Churn y carga en PostgreSQL",
)
def gold_ml_predict_churn(context: AssetExecutionContext):
    import numpy as np
    from sklearn.ensemble import RandomForestClassifier
    
    s3  = get_s3()
    con = duckdb.connect()

    # Cargar Parquet Silver en DuckDB
    for name in ["clientes", "recargas", "suscripciones"]:
        try:
            df = df_from_minio(s3, "silver", f"{name}.parquet")
            con.register(name, df)
        except Exception as e:
            context.log.warning(f"No se pudo cargar {name} de silver: {e}")

    # Extraer features básicos consolidando uso
    sql = """
        SELECT 
            c.cliente_id,
            CASE WHEN c.estado = 'baja' THEN 1 ELSE 0 END as churn_historico,
            COUNT(r.recarga_id) as total_recargas,
            SUM(COALESCE(r.monto_bs, 0)) as monto_recargado,
            COUNT(s.suscripcion_id) as total_suscripciones,
            CASE WHEN c.tipo_cliente = 'postpago' THEN 1 ELSE 0 END as es_postpago
        FROM clientes c
        LEFT JOIN recargas r ON c.cliente_id = r.cliente_id
        LEFT JOIN suscripciones s ON c.cliente_id = s.cliente_id
        GROUP BY c.cliente_id, c.estado, c.tipo_cliente
    """
    try:
        df_features = con.execute(sql).df()
    except Exception as e:
        context.log.error(f"Error generando features: {e}")
        con.close()
        return Output(value=0)
        
    con.close()

    # Rellenar nulos
    df_features.fillna(0, inplace=True)
    
    # Preparar datos
    X = df_features[['total_recargas', 'monto_recargado', 'total_suscripciones', 'es_postpago']]
    y = df_features['churn_historico']
    
    if len(df_features) < 10:
        context.log.warning("Pocos datos para entrenar modelo.")
        return Output(value=0)

    # Entrenar modelo (simple Random Forest)
    clf = RandomForestClassifier(n_estimators=50, random_state=42)
    clf.fit(X, y)
    
    # Predecir sobre la base para asignar score de riesgo
    df_features['probabilidad_churn'] = clf.predict_proba(X)[:, 1]
    
    # Quedarnos con predicciones y clasificar riesgo
    df_predicciones = df_features[['cliente_id', 'probabilidad_churn']].copy()
    df_predicciones['nivel_riesgo'] = np.where(df_predicciones['probabilidad_churn'] > 0.7, 'ALTO', 
                                      np.where(df_predicciones['probabilidad_churn'] > 0.4, 'MEDIO', 'BAJO'))

    # Cargar en PostgreSQL
    pg_conn = get_pg()
    pg_conn.autocommit = True
    cur = pg_conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS gold;")
    cur.execute("DROP TABLE IF EXISTS gold.predicciones_churn;")
    cur.execute('''
        CREATE TABLE gold.predicciones_churn (
            cliente_id BIGINT,
            probabilidad_churn FLOAT8,
            nivel_riesgo TEXT
        );
    ''')
    
    if len(df_predicciones) > 0:
        cols_str = "cliente_id, probabilidad_churn, nivel_riesgo"
        vals_ph  = "%s, %s, %s"
        rows = [tuple(x) for x in df_predicciones.itertuples(index=False, name=None)]
        cur.executemany(f"INSERT INTO gold.predicciones_churn ({cols_str}) VALUES ({vals_ph})", rows)
        
    cur.close()
    pg_conn.close()
    
    context.log.info(f"[gold_ml] {len(df_predicciones)} predicciones guardadas en PostgreSQL")
    
    return Output(
        value=len(df_predicciones),
        metadata={
            "modelo": MetadataValue.text("RandomForestClassifier"),
            "clientes_evaluados": MetadataValue.int(len(df_predicciones)),
        }
    )
