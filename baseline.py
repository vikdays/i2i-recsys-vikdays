import csv
import json
from collections import defaultdict
from pathlib import Path

import duckdb

from metrics import evaluate_requests


DAY_US = 24 * 60 * 60 * 1_000_000
POPULARITY_WINDOW_DAYS = 7
BATCH_SIZE = 10_000

# читаем результат батчами, чтобы не держать в памяти весь результат сразу
def query_rows(connect, query):
    result = connect.execute(query)
    while True:
        batch = result.fetchmany(BATCH_SIZE)
        if not batch:
            break
        for row in batch:
            yield row


def recommend(
    user_id,
    anchor_item_id,
    microcat_id,
    region_id,
    items_by_group,
    past_messages_by_user,
):
    group = (microcat_id, region_id)
    blocked_items = past_messages_by_user.get(user_id, set())
    candidates = []

    for item_id in items_by_group.get(group, []):
        if item_id == anchor_item_id or item_id in blocked_items:
            continue
        candidates.append(item_id)
        if len(candidates) == 100:
            break

    return candidates, candidates[:10]


def main():
    artifacts_dir = Path("artifacts")
    config = json.loads(
        (artifacts_dir / "validation_config.json").read_text(encoding="utf-8")
    )
    cutoff_us = config["cutoff_us"]
    popularity_start_us = cutoff_us - POPULARITY_WINDOW_DAYS * DAY_US

    with duckdb.connect() as connect:
        # Создадим таблицу item_popularity, которая содержит количество уникальных пользователей, просмотревших каждое объявление в окне популярности.
        connect.execute(f"""
            CREATE OR REPLACE TEMP TABLE item_popularity AS
            SELECT item_id, COUNT(DISTINCT user_id) AS unique_viewers
            FROM read_parquet('public_dataset/history.parquet')
            WHERE event_type = 'view'
              AND event_time_offset_us > {popularity_start_us}
              AND event_time_offset_us <= {cutoff_us}
            GROUP BY item_id
        """)

        items_by_group = defaultdict(list)
        for microcat_id, region_id, item_id in query_rows(connect, """
            WITH requested_groups AS (
                SELECT DISTINCT microcat_id, region_id
                FROM read_parquet('artifacts/validation_requests.parquet')
            )
            SELECT c.microcat_id, c.region_id, c.item_id
            FROM read_parquet('public_dataset/catalog.parquet') AS c
            JOIN requested_groups AS g
                ON g.microcat_id = c.microcat_id AND g.region_id = c.region_id
            LEFT JOIN item_popularity AS p ON p.item_id = c.item_id
            WHERE c.microcat_id IS NOT NULL AND c.region_id IS NOT NULL
            ORDER BY
                c.microcat_id, c.region_id,
                COALESCE(p.unique_viewers, 0) DESC, c.item_id ASC
        """):
            items_by_group[(microcat_id, region_id)].append(item_id)

        past_messages_by_user = defaultdict(set)
        # Исключаем только сообщения до T; будущие сообщения сюда не попадают
        for user_id, item_id in query_rows(connect, """
            WITH requested_users AS (
                SELECT DISTINCT user_id
                FROM read_parquet('artifacts/validation_requests.parquet')
            )
            SELECT p.user_id, p.item_id
            FROM read_parquet('artifacts/validation_past_messages.parquet') AS p
            JOIN requested_users AS u ON u.user_id = p.user_id
        """):
            past_messages_by_user[user_id].add(item_id)

        relevant_by_request = defaultdict(set)
        # Правильные ответы нужны только для оценки
        for request_id, item_id in query_rows(connect, """
            SELECT request_id, relevant_item_id
            FROM read_parquet('artifacts/validation_labels.parquet')
        """):
            relevant_by_request[request_id].add(item_id)

        prediction_stats = {
            "n_empty_recommendations": 0,
            "n_recommendations_shorter_than_10": 0,
            "n_candidate_lists_shorter_than_100": 0,
        }

        def rows_for_evaluation(writer):
            processed = 0
            for request_id, user_id, anchor_id, microcat_id, region_id in query_rows(
                connect,
                """
                    SELECT request_id, user_id, anchor_item_id, microcat_id, region_id
                    FROM read_parquet('artifacts/validation_requests.parquet')
                    ORDER BY request_id
                """,
            ):
                candidates, recommendations = recommend(
                    user_id, anchor_id, microcat_id, region_id,
                    items_by_group, past_messages_by_user,
                )

                blocked_items = past_messages_by_user.get(user_id, set())
                assert len(candidates) <= 100
                assert len(recommendations) <= 10
                assert anchor_id not in candidates
                assert not (set(candidates) & blocked_items)

                writer.writerow([
                    request_id,
                    " ".join(str(item_id) for item_id in recommendations),
                ])

                prediction_stats["n_empty_recommendations"] += int(not recommendations)
                prediction_stats["n_recommendations_shorter_than_10"] += int(
                    len(recommendations) < 10
                )
                prediction_stats["n_candidate_lists_shorter_than_100"] += int(
                    len(candidates) < 100
                )

                processed += 1
                if processed % 50_000 == 0:
                    print(f"Обработано запросов: {processed}")
                relevant = relevant_by_request.get(request_id, set())
                yield relevant, candidates, recommendations

        predictions_path = artifacts_dir / "baseline_validation_predictions.csv"
        with predictions_path.open("w", encoding="utf-8", newline="") as output_file:
            writer = csv.writer(output_file)
            writer.writerow(["request_id", "item_ids"])
            report = evaluate_requests(rows_for_evaluation(writer))

        validation_report = json.loads(
            (artifacts_dir / "validation_report.json").read_text(encoding="utf-8")
        )
        assert report["n_requests"] == validation_report["n_requests"]
        assert (
            report["n_requests_with_labels"]
            == validation_report["n_requests_with_labels"]
        )

        report.update(prediction_stats)
        report.update({
            "method": "popularity_by_unique_viewers",
            "cutoff_us": cutoff_us,
            "popularity_start_us": popularity_start_us,
            "popularity_window_days": POPULARITY_WINDOW_DAYS,
        })
        (artifacts_dir / "baseline_metrics.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        connect.sql("""
            SELECT * FROM item_popularity ORDER BY item_id
        """).write_parquet(str(artifacts_dir / "baseline_item_popularity.parquet"))

    print("\nРезультаты baseline:")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
