import duckdb
from pathlib import Path

connect = duckdb.connect()

DAY_US = 24 * 60 * 60 * 1000 * 1000

# 6 часов, потому что все опорные просмотры в предоставленных запросах 
# произошли за последние шесть часов перед сбором данных
ANCHOR_WINDOW_US = 6 * 60 * 60 * 1000 * 1000  

# время последнего, наблюдаемого события
validation_end_us = connect.sql("""
    SELECT MAX(event_time_offset_us) AS max_event_time
    FROM read_parquet('public_dataset/history.parquet')
""").fetchone()[0]
print(f"Validation end time (us): {validation_end_us}")

#начало окна валидации (последнее событие - 24 часа)
validation_start_us = validation_end_us - DAY_US
print(f"Validation start time (us): {validation_start_us}")

# начало окна опорных просмотров (начало окна валидации - 6 часов)
anchor_start_us = validation_start_us - ANCHOR_WINDOW_US
print(f"Anchor start time (us): {anchor_start_us}")

# посчитаем количество событий - просмотров в history.parquet, которые попадают в шестичасовое окно перед окномвалидации
connect.sql(f"""
    SELECT 
    COUNT(*) AS anchor_view_events, 
    COUNT(DISTINCT user_id) AS anchor_view_users
    FROM read_parquet('public_dataset/history.parquet')
    WHERE event_type = 'view' 
    AND event_time_offset_us > {anchor_start_us}
    AND event_time_offset_us <= {validation_start_us}
""").show()

# Создадим оконною функцию, которая посчитает последние просмотры объявлений 
# пользователя в каждой из пары "микрокатегория — регион" в шестичасовом окне перед окном валидации
connect.sql(f"""
    SELECT
        user_id,
        item_id,
        microcat_id,
        region_id,
        event_time_offset_us,
        ROW_NUMBER() OVER (
            PARTITION BY user_id, microcat_id, region_id
            ORDER BY event_time_offset_us DESC, item_id ASC
        ) AS view_rank
    FROM read_parquet('public_dataset/history.parquet')
    WHERE event_type = 'view'
    AND event_time_offset_us > {anchor_start_us}
    AND event_time_offset_us <= {validation_start_us}
    AND region_id IS NOT NULL
    ORDER BY user_id, microcat_id, region_id, view_rank
    LIMIT 20
""").show()

print(f"Проверяем окно: ({anchor_start_us}, {validation_start_us}]")

connect.sql(f"""
    WITH ranked_views AS (
        SELECT
            user_id,
            region_id,
            ROW_NUMBER() OVER (
                PARTITION BY user_id, microcat_id, region_id
                ORDER BY event_time_offset_us DESC, item_id ASC
            ) AS view_rank
        FROM read_parquet('public_dataset/history.parquet')
        WHERE event_type = 'view'
          AND event_time_offset_us > {anchor_start_us}
          AND event_time_offset_us <= {validation_start_us}
    )
    SELECT
        COUNT(*) AS all_views,

        COUNT(DISTINCT user_id) AS all_users,

        COUNT(*) - COUNT(region_id) AS missing_region_views,

        COUNT(region_id) AS views_with_region,

        COUNT(DISTINCT user_id) FILTER (
            WHERE region_id IS NOT NULL
        ) AS users_with_region,

        COUNT(*) FILTER (
            WHERE region_id IS NOT NULL
              AND view_rank = 1
        ) AS local_requests

    FROM ranked_views
""").show()

Path("artifacts").mkdir(exist_ok=True)
# Создадим таблицу с последними просмотрами объявлений пользователя в каждой из пары "микрокатегория — регион" в шестичасовом окне перед окном валидации
validation_requests = connect.sql(f"""
    WITH ranked_views AS (
        SELECT
            user_id,
            item_id,
            c.microcat_id,
            c.region_id,
            event_time_offset_us,
            ROW_NUMBER() OVER (
                PARTITION BY user_id, c.microcat_id, c.region_id
                ORDER BY event_time_offset_us DESC, item_id ASC
            ) AS view_rank
        FROM read_parquet('public_dataset/history.parquet') h
        JOIN read_parquet('public_dataset/catalog.parquet') c USING (item_id)
        WHERE event_type = 'view'
          AND event_time_offset_us > {anchor_start_us}
          AND event_time_offset_us <= {validation_start_us}
          AND c.region_id IS NOT NULL
    )
    SELECT 
        CONCAT(
            'val_', user_id, '_', microcat_id, '_', region_id
        ) AS request_id,
        user_id,
        item_id AS anchor_item_id,
        event_time_offset_us AS anchor_view_offset_us,
        microcat_id,
        region_id
    FROM ranked_views
    WHERE view_rank = 1
    ORDER BY user_id, microcat_id, region_id
""")

# Записываем результат запроса в файл
validation_requests.write_parquet(
    "artifacts/validation_requests.parquet"
)

connect.sql("""
    SELECT
        COUNT(*) AS total_requests,
        COUNT(DISTINCT request_id) AS unique_request_ids,
        COUNT(DISTINCT user_id) AS unique_users
    FROM read_parquet('artifacts/validation_requests.parquet')
""").show()

connect.sql("""
    SELECT *
    FROM read_parquet('artifacts/validation_requests.parquet')
    ORDER BY user_id, microcat_id, region_id
    LIMIT 5
""").show()