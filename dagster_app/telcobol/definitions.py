from dagster import (
    Definitions,
    load_assets_from_modules,
    define_asset_job,
    ScheduleDefinition,
)
from telcobol import assets

# Cargar todos los assets
all_assets = load_assets_from_modules([assets])

# Job que corre el pipeline completo Bronze → Silver → Gold
pipeline_job = define_asset_job(
    name="pipeline_telcobol_completo",
    selection="*",
    description="Pipeline completo: Bronze (ingest) → Silver (transform) → Gold (PostgreSQL)",
)

# Schedule diario a las 6am
daily_schedule = ScheduleDefinition(
    job=pipeline_job,
    cron_schedule="0 6 * * *",
    name="schedule_diario_6am",
)

defs = Definitions(
    assets=all_assets,
    jobs=[pipeline_job],
    schedules=[daily_schedule],
)
