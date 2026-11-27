# TelcoBol — Data Lake Open Source Local
**Autor: Moises Martin Condori Yujra**

### Big Data & Business Intelligence · Informática e IA

Stack 100% open source que corre en tu laptop con Docker:
**Dagster + MinIO + DuckDB + PostgreSQL + Superset + Grafana**

---

## 🗺️ Arquitectura

```
CSV Files (Data)
     │
     ▼
 ┌─────────────────────────────────────────────────────┐
 │  DAGSTER (Orquestación — localhost:3000)            │
 │                                                     │
 │  Bronze Asset    Silver Asset     Gold Asset        │
 │  ─────────────  ─────────────   ──────────────      │
 │  CSV → MinIO    MinIO → DuckDB  DuckDB → PostgreSQL │
 │  bucket/bronze  ETL + Parquet   Data Marts          │
 │                 bucket/silver                       │
 └─────────────────────────────────────────────────────┘
          │                              │
          ▼                              ▼
   ┌────────────┐                ┌──────────────┐
   │   MinIO    │                │  PostgreSQL  │
   │ (Data Lake)│                │ schema: gold │
   │ localhost  │                │ localhost    │
   │   :9001    │                │   :5432      │
   └────────────┘                └──────────────┘
                                        │
                      ┌─────────────────┤
                      ▼                 ▼
              ┌──────────────┐  ┌──────────────┐
              │   Superset   │  │   Grafana    │
              │  Dashboards  │  │  Monitoreo   │
              │  BI Análisis │  │  Tiempo Real │
              │  :8088       │  │  :3001       │
              └──────────────┘  └──────────────┘
```

---

## 📁 Estructura del Proyecto

```
telcobol/
├── docker-compose.yml       ← Levanta todo el stack
├── .env.example             ← Plantilla de variables de entorno
├── Makefile                 ← Comandos útiles
├── data/
│   └── csv/                 ← ⭐ TUS CSVs VAN AQUÍ
│       ├── clientes.csv
│       ├── planes.csv
│       ├── suscripciones.csv
│       ├── recargas.csv
│       ├── cdr_llamadas.csv
│       ├── antenas_celdas.csv
│       ├── kpi_red.csv
│       ├── eventos_red.csv
│       ├── incidencias_red.csv
│       └── logs_dispositivos.csv
├── dagster_app/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── dagster.yaml
│   ├── workspace.yaml
│   └── telcobol/
│       ├── assets.py        ← Pipeline Bronze→Silver→Gold
│       └── definitions.py   ← Job + Schedule diario
├── postgres/
│   └── init.sql
├── superset/
│   ├── Dockerfile
│   ├── superset_config.py
│   └── init_superset.sh
└── grafana/
    ├── provisioning/        ← Auto-configura datasource
    └── dashboards/          ← Dashboard pre-cargado
```

---

## 🚀 Cómo arrancar

### Requisitos
- Docker Desktop instalado y corriendo
- 8 GB RAM disponibles (recomendado)
- Puertos libres: 3000, 3001, 5432, 8088, 9000, 9001

### Paso 1 — Configurar el entorno y preparar los CSV

Si todavía no tienes un archivo `.env`, copia `.env.example` a `.env` y completa `MINIO_PASS`, `PG_PASS`, `SUPERSET_KEY` y `GRAFANA_PASS`. Define `SUPERSET_ADMIN_PASS` para usar una contraseña distinta a la de Grafana. Para PostgreSQL, usa una contraseña apta para una URI, como una cadena hexadecimal generada al azar.

Los CSV se guardan localmente. Crea el directorio `data/csv/` y coloca allí tus archivos.
Asegúrate que los CSV estén en `data/csv/`:
```bash
ls data/csv/
```

### Paso 2 — Levantar el stack
```bash
make up
# ó directamente:
docker compose up -d --build
```

Espera ~90 segundos para que todo inicialice.

### Paso 3 — Verificar servicios
```bash
make status
# docker compose ps
```

### Paso 4 — Ejecutar el Pipeline
**Opción A — Desde la UI de Dagster:**
1. Abre http://localhost:3000
2. Click en **"Assets"** en el menú izquierdo
3. Click **"Materialize all"** (botón azul arriba a la derecha)
4. Observa los logs en tiempo real

**Opción B — Desde terminal:**
```bash
make pipeline
```

El pipeline corre en orden automático:
1. `bronze_ingest_csvs` → Sube CSVs a MinIO
2. `silver_transform` → DuckDB limpia y transforma → Parquet en MinIO
3. `gold_load_postgres` → DuckDB agrega → 8 tablas en PostgreSQL

---

## 🌐 URLs de acceso

| Servicio | URL | Usuario | Contraseña |
|----------|-----|---------|------------|
| **Dagster UI** | http://localhost:3000 | — | — |
| **MinIO Console** | http://localhost:9001 | `MINIO_USER` | `MINIO_PASS` |
| **Superset** | http://localhost:8088 | admin | `SUPERSET_ADMIN_PASS` o `GRAFANA_PASS` |
| **Grafana** | http://localhost:3001 | admin | `GRAFANA_PASS` |
| **PostgreSQL** | localhost:5432 | `PG_USER` | `PG_PASS` |

---

## 📊 Tablas Gold en PostgreSQL

Después de ejecutar el pipeline, estas tablas estarán disponibles en el schema `gold`:

| Tabla | Descripción |
|-------|-------------|
| `gold.kpi_celda` | KPIs de red consolidados por celda |
| `gold.trafico_ciudad` | Tráfico y facturación por ciudad/tecnología |
| `gold.arpu_plan` | ARPU y clientes por plan de servicio |
| `gold.recargas_canal` | Recargas por canal de pago y mes |
| `gold.incidencias_resumen` | Resumen de incidencias por celda y severidad |
| `gold.dispositivos_estado` | Estado y alertas de dispositivos de red |
| `gold.clientes_geo` | Clientes por departamento y segmento |
| `gold.eventos_riesgo` | Eventos de riesgo por tipo y nivel |
| `gold.resumen_ejecutivo` | Métricas globales del negocio |

---

## 📊 Configurar Superset (primera vez)

1. Abre http://localhost:8088 → usuario `admin` y contraseña configurada en `.env`
2. Ve a **Settings → Database Connections → + Database**
3. Selecciona **PostgreSQL**
4. URI de conexión:
   ```
   postgresql://<PG_USER>:<PG_PASS>@postgres:5432/<PG_DB>
   ```
5. Clic **Test Connection** → **Connect**
6. Ya puedes crear charts con las tablas `gold.*`

---

## 🔍 Grafana — Monitoreo

1. Abre http://localhost:3001 → usuario `admin` y contraseña configurada en `.env`
2. El datasource PostgreSQL ya está pre-configurado
3. Dashboard **"TelcoBol — Monitoreo de Red"** ya está cargado
4. Si no aparece: ve a **Dashboards → Browse → TelcoBol**

> **Nota:** El dashboard requiere que el pipeline haya corrido al menos una vez para mostrar datos.

---

## 🛠️ Comandos útiles

```bash
make up              # Levantar stack
make down            # Detener stack
make pipeline        # Ejecutar pipeline
make logs            # Ver logs
make psql            # Conectar a PostgreSQL
make clean           # Borrar todo (incluyendo datos)
```

### Consultar datos en PostgreSQL:
```sql
-- Conectar
docker compose exec postgres psql -U telcobol -d telcobol

-- Ver tablas gold
\dt gold.*

-- KPIs de red
SELECT * FROM gold.kpi_celda ORDER BY disponibilidad_avg ASC;

-- Ingresos por plan
SELECT nombre_plan, total_clientes, arpu, ingresos_total
FROM gold.arpu_plan ORDER BY arpu DESC;

-- Incidencias críticas
SELECT * FROM gold.incidencias_resumen
WHERE severidad = 'alta' AND abiertas > 0;
```

---

## ⚠️ Solución de problemas

**Dagster no arranca:**
```bash
docker compose logs dagster
# Espera 30s más, depende del tiempo de build
```

**Superset tarda mucho:**
```bash
docker compose logs superset
# La primera vez tarda 60-90s en inicializar la DB
```

**Pipeline falla con "bucket not found":**
```bash
# Reinicia MinIO y vuelve a ejecutar
docker compose restart minio
make pipeline
```

**Gold tables no aparecen en Superset:**
- Asegúrate que el pipeline terminó exitosamente en Dagster
- En Superset: Settings → Database Connections → Sync Tables

---

## 🔄 Próximos pasos (mejoras)

1. **Agregar Kafka** para streaming real (reemplazar carga batch de CSVs)
2. **Apache Spark** en lugar de DuckDB para datasets > 10GB
3. **dbt** para transformaciones SQL versionadas
4. **Alertas Grafana** vía email/Telegram cuando KPIs degraden
5. **CI/CD** con GitHub Actions para tests del pipeline
