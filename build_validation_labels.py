# правильные ответы для уже сохраненных запросов.

import json
from pathlib import Path
import duckdb

DAY_US = 24 * 60 * 60 * 1000 * 1000
ANCHOR_WINDOW_US = 6 * 60 * 60 * 1000 * 1000  

def sql_path(path):
    return "'" + str(path).replace("'", "''") + "'"

def build_validation_labels(project_dir=None):
    project_dir = Path(project_dir or Path(__file__).resolve().parent)
    data_dir = project_dir / "public_dataset"
    artifacts_dir = project_dir / "artifacts"
    requests_path = artifacts_dir / "validation_requests.parquet"
    for path in (
        data_dir / "history.parquet",
        data_dir / "catalog.parquet",
        requests_path,
    ):
        if not path.is_file():
            raise FileNotFoundError(f"Не найден файл: {path}")
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    with duckdb.connect() as connect:
      
        connect.execute(f"""
            CREATE OR REPLACE TEMP VIEW history AS
            SELECT * FROM read_parquet({sql_path(data_dir / 'history.parquet')})
        """)
        connect.execute(f"""
            CREATE OR REPLACE TEMP VIEW catalog_snapshot AS
            SELECT item_id, microcat_id, region_id
            FROM read_parquet({sql_path(data_dir / 'catalog.parquet')})
        """)
        connect.execute(f"""
            CREATE OR REPLACE TEMP TABLE validation_requests AS
            SELECT * FROM read_parquet({sql_path(requests_path)})
        """)

        history_start_us, validation_end_us = connect.execute("""
            SELECT MIN(event_time_offset_us), MAX(event_time_offset_us)
            FROM history
        """).fetchone()

        if history_start_us is None or validation_end_us - history_start_us < DAY_US:
            raise ValueError("В истории нет полного 24-часового диапазона.")
        cutoff_us = validation_end_us - DAY_US
        anchor_start_us = cutoff_us - ANCHOR_WINDOW_US
        print(f"Опорные просмотры: ({anchor_start_us}, {cutoff_us}]")
        print(f"Правильные ответы: ({cutoff_us}, {validation_end_us}]")

        n_requests, n_request_ids, n_users = connect.execute("""
            SELECT COUNT(*), COUNT(DISTINCT request_id), COUNT(DISTINCT user_id)
            FROM validation_requests
        """).fetchone()
        if n_requests == 0 or n_requests != n_request_ids:
            raise ValueError("Запросы пусты либо request_id не уникален/пропущен.")
        bad_requests = connect.execute(f"""
            SELECT COUNT(*) FROM validation_requests
            WHERE user_id IS NULL OR anchor_item_id IS NULL
               OR microcat_id IS NULL OR region_id IS NULL
               OR anchor_view_offset_us IS NULL
               OR anchor_view_offset_us <= {anchor_start_us}
               OR anchor_view_offset_us > {cutoff_us}
        """).fetchone()[0]
        duplicate_groups = connect.execute("""
            SELECT COUNT(*) FROM (
                SELECT user_id, microcat_id, region_id
                FROM validation_requests
                GROUP BY user_id, microcat_id, region_id
                HAVING COUNT(*) > 1
            )
        """).fetchone()[0]
        if bad_requests or duplicate_groups:
            raise ValueError("Проверь границы, пропуски и группы локальных запросов.")

        # Разделяем историю на тренировочную и целевую части.
        connect.execute(f"""
            CREATE OR REPLACE TEMP VIEW train_history AS
            SELECT * FROM history WHERE event_time_offset_us <= {cutoff_us}
        """)
        connect.execute(f"""
            CREATE OR REPLACE TEMP VIEW future_history AS
            SELECT * FROM history
            WHERE event_time_offset_us > {cutoff_us}
              AND event_time_offset_us <= {validation_end_us}
        """)

        # Предыдущие сообщения: такие объявления нельзя рекомендовать
        connect.execute("""
            CREATE OR REPLACE TEMP TABLE past_messages AS
            SELECT DISTINCT user_id, item_id
            FROM train_history
            WHERE event_type = 'first_text_message'
        """)

        # Будущие сообщения: такие объявления могут быть правильными ответами
        connect.execute("""
            CREATE OR REPLACE TEMP TABLE future_messages AS
            SELECT user_id, item_id, MIN(event_time_offset_us) AS message_time_us
            FROM future_history
            WHERE event_type = 'first_text_message'
            GROUP BY user_id, item_id
        """)

        # Статистика будущих сообщений: сколько пар user/item вообще есть, сколько из них не в каталоге, сколько в каталоге, но без microcat/region.
        n_future, n_future_missing_catalog, n_future_missing_metadata = connect.execute("""
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE c.item_id IS NULL),
                COUNT(*) FILTER (
                    WHERE c.item_id IS NOT NULL
                      AND (c.microcat_id IS NULL OR c.region_id IS NULL)
                )
            FROM future_messages AS f
            LEFT JOIN catalog_snapshot AS c ON c.item_id = f.item_id
        """).fetchone()

        # Создаем таблицу eligible_future_messages, которая содержит только те пары user/item, которые есть в каталоге и не были в прошлых сообщениях.
        connect.execute("""
            CREATE OR REPLACE TEMP TABLE eligible_future_messages AS
            SELECT
                f.user_id, f.item_id, f.message_time_us,
                c.microcat_id, c.region_id
            FROM future_messages AS f
            JOIN catalog_snapshot AS c ON c.item_id = f.item_id
            WHERE c.microcat_id IS NOT NULL AND c.region_id IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM past_messages AS p
                  WHERE p.user_id = f.user_id AND p.item_id = f.item_id
              )
        """)

        # Создаем таблицу validation_labels, которая содержит правильные ответы для каждого запроса. Правильный ответ — это объявление, которое пользователь получил в будущем, которое находится в той же микрокатегории и регионе, что и запрос, и не является опорным объявлением.
        connect.execute("""
            CREATE OR REPLACE TEMP TABLE validation_labels AS
            SELECT DISTINCT
                q.request_id,
                f.item_id AS relevant_item_id
            FROM validation_requests AS q
            JOIN eligible_future_messages AS f
                ON f.user_id = q.user_id
               AND f.microcat_id = q.microcat_id
               AND f.region_id = q.region_id
            WHERE f.item_id <> q.anchor_item_id
        """)

        # Создаем таблицу validation_query_stats, которая содержит количество правильных ответов для каждого запроса.
        connect.execute("""
            CREATE OR REPLACE TEMP TABLE validation_query_stats AS
            SELECT q.request_id, COUNT(l.relevant_item_id) AS n_relevant
            FROM validation_requests AS q
            LEFT JOIN validation_labels AS l ON l.request_id = q.request_id
            GROUP BY q.request_id
        """)

        # Проверяем, что все запросы учтены в статистике.
        checks = {
            "unknown_request_id": """
                SELECT COUNT(*) FROM validation_labels AS l
                WHERE NOT EXISTS (
                    SELECT 1 FROM validation_requests AS q
                    WHERE q.request_id = l.request_id
                )
            """,
            "duplicate_label_pairs": """
                SELECT COUNT(*) FROM (
                    SELECT request_id, relevant_item_id
                    FROM validation_labels
                    GROUP BY request_id, relevant_item_id
                    HAVING COUNT(*) > 1
                )
            """,
            "anchor_in_labels": """
                SELECT COUNT(*) FROM validation_labels AS l
                JOIN validation_requests AS q USING (request_id)
                WHERE l.relevant_item_id = q.anchor_item_id
            """,
            "previous_contact_in_labels": """
                SELECT COUNT(*) FROM validation_labels AS l
                JOIN validation_requests AS q USING (request_id)
                JOIN past_messages AS p
                    ON p.user_id = q.user_id AND p.item_id = l.relevant_item_id
            """,
            "wrong_group_or_missing_catalog": """
                SELECT COUNT(*) FROM validation_labels AS l
                JOIN validation_requests AS q USING (request_id)
                LEFT JOIN catalog_snapshot AS c ON c.item_id = l.relevant_item_id
                WHERE c.item_id IS NULL
                   OR c.microcat_id IS DISTINCT FROM q.microcat_id
                   OR c.region_id IS DISTINCT FROM q.region_id
            """,
            "no_future_message": f"""
                SELECT COUNT(*) FROM validation_labels AS l
                JOIN validation_requests AS q USING (request_id)
                WHERE NOT EXISTS (
                    SELECT 1 FROM future_messages AS f
                    WHERE f.user_id = q.user_id AND f.item_id = l.relevant_item_id
                      AND f.message_time_us > {cutoff_us}
                      AND f.message_time_us <= {validation_end_us}
                )
            """,
        }
        for name, query in checks.items():
            violations = connect.execute(query).fetchone()[0]
            print(f"Проверка {name}: {violations}")
            if violations:
                raise ValueError(f"Нарушена проверка {name}: {violations}")

        n_positive, n_empty, n_labels = connect.execute("""
            SELECT
                COUNT(*) FILTER (WHERE n_relevant > 0),
                COUNT(*) FILTER (WHERE n_relevant = 0),
                COALESCE(SUM(n_relevant), 0)::BIGINT
            FROM validation_query_stats
        """).fetchone()
        if n_positive + n_empty != n_requests:
            raise ValueError("Не все запросы учтены в статистике.")

        # Экспортируем результаты в артефакты.
        exports = {
            "validation_labels.parquet": """
                SELECT * FROM validation_labels
                ORDER BY request_id, relevant_item_id
            """,
            "validation_query_stats.parquet": """
                SELECT * FROM validation_query_stats ORDER BY request_id
            """,
            "validation_past_messages.parquet": """
                SELECT * FROM past_messages ORDER BY user_id, item_id
            """,
        }
        for filename, query in exports.items():
            connect.sql(query).write_parquet(str(artifacts_dir / filename))

        config = {
            "cutoff_us": cutoff_us,
            "validation_end_us": validation_end_us,
            "anchor_start_us": anchor_start_us,
            "train_interval": "time <= cutoff_us",
            "target_interval": "cutoff_us < time <= validation_end_us",
            "catalog_policy": "final_snapshot_proxy_for_historical_availability",
            "empty_target_policy": "exclude_from_metric_mean_and_report_coverage",
        }
        report = {
            "n_requests": n_requests,
            "n_users": n_users,
            "n_requests_with_labels": n_positive,
            "n_requests_without_labels": n_empty,
            "share_requests_with_labels": n_positive / n_requests,
            "n_label_pairs": n_labels,
            "n_future_message_pairs_all_users": n_future,
            "n_future_pairs_missing_catalog": n_future_missing_catalog,
            "n_future_pairs_missing_catalog_metadata": n_future_missing_metadata,
        }
        for filename, value in (
            ("validation_config.json", config),
            ("validation_report.json", report),
        ):
            (artifacts_dir / filename).write_text(
                json.dumps(value, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )

        print("\nИтоги подготовки валидации:")
        print(json.dumps(report, ensure_ascii=False, indent=2))
        print("\nПример правильных ответов:")
        connect.sql("""
            SELECT q.user_id, q.anchor_item_id, l.relevant_item_id,
                   q.microcat_id, q.region_id
            FROM validation_labels AS l
            JOIN validation_requests AS q USING (request_id)
            ORDER BY l.request_id, l.relevant_item_id
            LIMIT 10
        """).show()
        if n_positive == 0:
            print("Правильных ответов нет: до оценки модели проверь разбиение и каталог.")
        return report


if __name__ == "__main__":
    build_validation_labels()
