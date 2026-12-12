import duckdb

connect = duckdb.connect()

connect.sql("""
    DESCRIBE 
    SELECT * FROM read_parquet('public_dataset/history.parquet')
""").show()

connect.sql("""
    SELECT * FROM read_parquet('public_dataset/history.parquet')
    LIMIT 5
""").show()

# Общее количество событий в history.parquet:
connect.sql("""
    SELECT COUNT(*) AS total_events 
    FROM read_parquet('public_dataset/history.parquet')
""").show()

# Количество событий event каждого типа в history.parquet:
connect.sql("""
    SELECT event_type, COUNT(*) AS event_count 
    FROM read_parquet('public_dataset/history.parquet')
    GROUP BY event_type
    ORDER BY event_count DESC
""").show()

# Типы идентификаторов в history.parquet:
connect.sql("""
    SELECT MAX(user_id) AS max_user_id,
           MIN(user_id) AS min_user_id,
    FROM read_parquet('public_dataset/history.parquet')
""").show()

# Минимальное и максимальное время действий history.parquet:
connect.sql("""
    SELECT MAX(event_time_offset_us) AS max_event_time,
           MIN(event_time_offset_us) AS min_event_time,
           (MAX(event_time_offset_us) - MIN(event_time_offset_us))
    / 86400000000.0 AS history_span_days
    FROM read_parquet('public_dataset/history.parquet')
""").show()

# Пропуски в основных полях в history.parquet:
connect.sql("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(*) - COUNT(user_id) AS missing_user_id,
        COUNT(*) - COUNT(item_id) AS missing_item_id,
        COUNT(*) - COUNT(event_type) AS missing_event_type,
        COUNT(*) - COUNT(event_time_offset_us) AS missing_time,
        COUNT(*) - COUNT(microcat_id) AS missing_microcat_id,
        COUNT(*) - COUNT(location_id) AS missing_location_id,
        COUNT(*) - COUNT(region_id) AS missing_region_id
    FROM read_parquet('public_dataset/history.parquet')
""").show()

# Минимальное и максимальное время действий history.parquet:


connect.sql("""
    DESCRIBE 
    SELECT * FROM read_parquet('public_dataset/catalog.parquet')
""").show()
# Общее количество событий в catalog.parquet:
connect.sql("""
    SELECT COUNT(*) AS total_items 
    FROM read_parquet('public_dataset/catalog.parquet')
""").show()
# Уникальность catalog.item_id в catalog.parquet:
connect.sql("""
    SELECT COUNT(DISTINCT item_id) AS unique_items
    FROM read_parquet('public_dataset/catalog.parquet')
""").show()
# Пропуски в основных полях в catalog.parquet:
connect.sql("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(*) - COUNT(item_id) AS missing_item_id,
        COUNT(*) - COUNT(microcat_id) AS missing_microcat_id,
        COUNT(*) - COUNT(location_id) AS missing_location_id,
        COUNT(*) - COUNT(region_id) AS missing_region_id
    FROM read_parquet('public_dataset/catalog.parquet')
""").show()

connect.sql("""
    DESCRIBE 
    SELECT * FROM read_parquet('public_dataset/requests.parquet')
""").show()
# Общее количество запросов на рекомендации в requests.parquet:
connect.sql("""
    SELECT COUNT(*) AS total_requests 
    FROM read_parquet('public_dataset/requests.parquet')
""").show()
# Уникальность requests.request_id в requests.parquet:
connect.sql("""
    SELECT COUNT(DISTINCT request_id) AS unique_requests
    FROM read_parquet('public_dataset/requests.parquet')
""").show()
# Пропуски в основных полях в requests.parquet:
connect.sql("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(*) - COUNT(request_id) AS missing_request_id,
        COUNT(*) - COUNT(user_id) AS missing_user_id,
        COUNT(*) - COUNT(anchor_item_id) AS missing_anchor_item_id,
        COUNT(*) - COUNT(anchor_view_offset_us) AS missing_anchor_view_offset_us
    FROM read_parquet('public_dataset/requests.parquet')
""").show()

connect.sql("""
    DESCRIBE 
    SELECT * FROM read_parquet('public_dataset/requests_extra.parquet')
""").show()
# Общее количество событий в requests_extra.parquet:
connect.sql("""
    SELECT COUNT(*) AS total_events 
    FROM read_parquet('public_dataset/requests_extra.parquet')
""").show()
# Пропуски в основных полях в requests_extra.parquet:
connect.sql("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(*) - COUNT(request_id) AS missing_request_id,
        COUNT(*) - COUNT(user_id) AS missing_user_id,
        COUNT(*) - COUNT(anchor_item_id) AS missing_anchor_item_id,
        COUNT(*) - COUNT(anchor_view_offset_us) AS missing_anchor_view_offset_us
    FROM read_parquet('public_dataset/requests_extra.parquet')
""").show()
# Уникальность request_id в requests_extra.
connect.sql("""
    SELECT
        COUNT(*) AS total_requests,
        COUNT(DISTINCT request_id) AS unique_request_ids
    FROM read_parquet('public_dataset/requests_extra.parquet')
""").show()
# есть ли каждый request_id из requests в requests_extra.
connect.sql("""
    SELECT COUNT(*) AS requests_missing_in_extra
    FROM read_parquet('public_dataset/requests.parquet') AS r
    WHERE NOT EXISTS (
        SELECT 1
        FROM read_parquet('public_dataset/requests_extra.parquet') AS e
        WHERE e.request_id = r.request_id
    )
""").show()
# совпадение всех полей запроса
connect.sql("""
    SELECT COUNT(*) AS requests_without_identical_row
    FROM read_parquet('public_dataset/requests.parquet') AS r
    WHERE NOT EXISTS (
        SELECT 1
        FROM read_parquet('public_dataset/requests_extra.parquet') AS e
        WHERE e.request_id = r.request_id
          AND e.user_id = r.user_id
          AND e.anchor_item_id = r.anchor_item_id
          AND e.anchor_view_offset_us = r.anchor_view_offset_us
    )
""").show()
# Выполняем одинаковые проверки для обоих файлов запросов.
for table_name in ("requests", "requests_extra"):
    print(f"\nПроверка опорных объявлений: {table_name}")

    # Если объявления нет в каталоге, поля c будут равны NULL.
    connect.sql(f"""
        SELECT
            COUNT(*) AS total_requests,
            COUNT(c.item_id) AS requests_with_anchor_in_catalog,
            COUNT(*) - COUNT(c.item_id) AS requests_without_anchor,
            COUNT(c.item_id) - COUNT(c.region_id)
                AS requests_with_anchor_but_missing_region
        FROM read_parquet(
            'public_dataset/{table_name}.parquet'
        ) AS r
        LEFT JOIN read_parquet(
            'public_dataset/catalog.parquet'
        ) AS c
            ON r.anchor_item_id = c.item_id
    """).show()

    print(f"\nВремя просмотров опорных объявлений: {table_name}")

    connect.sql(f"""
        SELECT
            MIN(anchor_view_offset_us) AS min_anchor_view_time,
            MAX(anchor_view_offset_us) AS max_anchor_view_time,
            (
                MAX(anchor_view_offset_us)
                - MIN(anchor_view_offset_us)
            ) / 86400000000.0 AS anchor_view_span_days
        FROM read_parquet(
            'public_dataset/{table_name}.parquet'
        )
    """).show()