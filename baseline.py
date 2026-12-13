import csv
import json
from collections import defaultdict
from pathlib import Path

import duckdb

from metrics import evaluate_requests


DAY_US = 24 * 60 * 60 * 1_000_000
POPULARITY_WINDOW_DAYS = 7
BATCH_SIZE = 10_000


def open_database():
    temp_dir = Path("artifacts/duckdb_tmp")
    temp_dir.mkdir(parents=True, exist_ok=True)

    return duckdb.connect(config={
        "threads": 4,
        "memory_limit": "8GB",
        "temp_directory": str(temp_dir),
    })


def query_rows(db, query):
    result = db.execute(query)

    while True:
        batch = result.fetchmany(BATCH_SIZE)

        if not batch:
            break

        yield from batch


def recommend(
    user_id,
    anchor_item_id,
    microcat_id,
    region_id,
    items_by_group,
    past_messages_by_user,
):
    blocked = past_messages_by_user.get(user_id, set())
    candidates = []

    for item in items_by_group.get((microcat_id, region_id), ()):
        if item == anchor_item_id or item in blocked:
            continue

        candidates.append(item)

        if len(candidates) == 100:
            break

    return candidates, candidates[:10]


def main(
    recommender=None,
    output_prefix="baseline",
    method="popularity_by_unique_viewers",
    model_info=None,
):
    recommender = recommender or recommend
    artifacts = Path("artifacts")

    config = json.loads(
        (artifacts / "validation_config.json").read_text(
            encoding="utf-8"
        )
    )

    cutoff = config["cutoff_us"]
    start = cutoff - POPULARITY_WINDOW_DAYS * DAY_US

    with open_database() as db:
        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE item_popularity AS
            SELECT
                item_id,
                COUNT(DISTINCT user_id) AS unique_viewers
            FROM read_parquet('public_dataset/history.parquet')
            WHERE event_type = 'view'
              AND event_time_offset_us > {start}
              AND event_time_offset_us <= {cutoff}
            GROUP BY item_id
        """)

        popular = defaultdict(list)

        for category, region, item in query_rows(db, """
            WITH groups_needed AS (
                SELECT DISTINCT microcat_id, region_id
                FROM read_parquet(
                    'artifacts/validation_requests.parquet'
                )
            )
            SELECT c.microcat_id, c.region_id, c.item_id
            FROM read_parquet(
                'public_dataset/catalog.parquet'
            ) AS c
            JOIN groups_needed AS g
                ON g.microcat_id = c.microcat_id
               AND g.region_id = c.region_id
            LEFT JOIN item_popularity AS p
                ON p.item_id = c.item_id
            WHERE c.microcat_id IS NOT NULL
              AND c.region_id IS NOT NULL
            ORDER BY
                c.microcat_id,
                c.region_id,
                COALESCE(p.unique_viewers, 0) DESC,
                c.item_id ASC
        """):
            popular[(category, region)].append(item)

        past = defaultdict(set)

        for user, item in query_rows(db, """
            WITH users_needed AS (
                SELECT DISTINCT user_id
                FROM read_parquet(
                    'artifacts/validation_requests.parquet'
                )
            )
            SELECT p.user_id, p.item_id
            FROM read_parquet(
                'artifacts/validation_past_messages.parquet'
            ) AS p
            JOIN users_needed AS u
                ON u.user_id = p.user_id
        """):
            past[user].add(item)

        relevant = defaultdict(set)

        for request, item in query_rows(db, """
            SELECT request_id, relevant_item_id
            FROM read_parquet(
                'artifacts/validation_labels.parquet'
            )
        """):
            relevant[request].add(item)

        stats = {
            "n_empty_recommendations": 0,
            "n_recommendations_shorter_than_10": 0,
            "n_candidate_lists_shorter_than_100": 0,
        }

        def evaluation_rows(writer):
            requests = query_rows(db, """
                SELECT
                    request_id,
                    user_id,
                    anchor_item_id,
                    microcat_id,
                    region_id
                FROM read_parquet(
                    'artifacts/validation_requests.parquet'
                )
                ORDER BY request_id
            """)

            for index, row in enumerate(requests, start=1):
                request, user, anchor, category, region = row

                candidates, recommendations = recommender(
                    user, anchor, category, region, popular, past
                )

                assert len(candidates) <= 100
                assert len(recommendations) <= 10
                assert anchor not in candidates
                assert not (
                    set(candidates) & past.get(user, set())
                )

                writer.writerow([
                    request,
                    " ".join(map(str, recommendations)),
                ])

                stats["n_empty_recommendations"] += int(
                    not recommendations
                )
                stats["n_recommendations_shorter_than_10"] += int(
                    len(recommendations) < 10
                )
                stats["n_candidate_lists_shorter_than_100"] += int(
                    len(candidates) < 100
                )

                if index % 50_000 == 0:
                    print(f"Обработано запросов: {index}")

                # Правильные ответы передаются только в метрики.
                yield (
                    relevant.get(request, set()),
                    candidates,
                    recommendations,
                )

        path = (
            artifacts
            / f"{output_prefix}_validation_predictions.csv"
        )

        with path.open(
            "w", encoding="utf-8", newline=""
        ) as output:
            writer = csv.writer(output)
            writer.writerow(["request_id", "item_ids"])
            report = evaluate_requests(evaluation_rows(writer))

        expected = json.loads(
            (artifacts / "validation_report.json").read_text(
                encoding="utf-8"
            )
        )

        assert report["n_requests"] == expected["n_requests"]
        assert (
            report["n_requests_with_labels"]
            == expected["n_requests_with_labels"]
        )

        report.update(stats)
        report.update({
            "method": method,
            "cutoff_us": cutoff,
            "popularity_start_us": start,
            "popularity_window_days": POPULARITY_WINDOW_DAYS,
        })

        if model_info is not None:
            report["i2i"] = model_info

        (artifacts / f"{output_prefix}_metrics.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2)
            + "\n",
            encoding="utf-8",
        )

        if output_prefix == "baseline":
            db.sql("""
                SELECT *
                FROM item_popularity
                ORDER BY item_id
            """).write_parquet(
                str(
                    artifacts
                    / "baseline_item_popularity.parquet"
                )
            )

    print(f"\nРезультаты {output_prefix}:")
    print(json.dumps(report, ensure_ascii=False, indent=2))

    return report


if __name__ == "__main__":
    main()