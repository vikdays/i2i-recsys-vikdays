import csv
import json
from collections import defaultdict
from pathlib import Path

from baseline import (
    DAY_US,
    POPULARITY_WINDOW_DAYS,
    open_database,
    query_rows,
)
from build_i2i import train_i2i
from i2i import PERSONAL_PARAMS, load_personal_history, recommend_i2i
from math import exp


def main():
    artifacts = Path("artifacts")
    requests_path = artifacts / "final_requests.parquet"
    neighbors_path = artifacts / "final_i2i_neighbors.parquet"

    with open_database() as db:
        cutoff = db.execute("""
            SELECT MAX(event_time_offset_us)
            FROM read_parquet('public_dataset/history.parquet')
        """).fetchone()[0]

        if cutoff is None:
            raise ValueError("История пуста.")

        db.execute("""
            CREATE OR REPLACE TEMP TABLE final_requests AS
            SELECT r.*, c.microcat_id, c.region_id
            FROM read_parquet(
                'public_dataset/requests_extra.parquet'
            ) AS r
            LEFT JOIN read_parquet(
                'public_dataset/catalog.parquet'
            ) AS c
                ON c.item_id = r.anchor_item_id
        """)

        input_count = db.execute("""
            SELECT COUNT(*)
            FROM read_parquet(
                'public_dataset/requests_extra.parquet'
            )
        """).fetchone()[0]

        count, unique_count, bad = db.execute(f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT request_id),
                COUNT(*) FILTER (
                    WHERE user_id IS NULL
                       OR anchor_item_id IS NULL
                       OR microcat_id IS NULL
                       OR region_id IS NULL
                       OR anchor_view_offset_us IS NULL
                       OR anchor_view_offset_us > {cutoff}
                )
            FROM final_requests
        """).fetchone()

        if (
            count == 0
            or count != input_count
            or count != unique_count
            or bad
        ):
            raise ValueError(
                "Проверь уникальность запросов, anchor и время."
            )

        main_count, main_unique = db.execute("""
            SELECT COUNT(*), COUNT(DISTINCT request_id)
            FROM read_parquet(
                'public_dataset/requests.parquet'
            )
        """).fetchone()

        mismatches = db.execute("""
            SELECT COUNT(*)
            FROM read_parquet(
                'public_dataset/requests.parquet'
            ) AS r
            WHERE NOT EXISTS (
                SELECT 1
                FROM final_requests AS q
                WHERE q.request_id = r.request_id
                  AND q.user_id = r.user_id
                  AND q.anchor_item_id = r.anchor_item_id
                  AND q.anchor_view_offset_us = r.anchor_view_offset_us
            )
        """).fetchone()[0]

        if main_count != main_unique or mismatches:
            raise ValueError(
                "requests должен быть уникальным "
                "подмножеством requests_extra."
            )

        db.sql("""
            SELECT *
            FROM final_requests
            ORDER BY request_id
        """).write_parquet(str(requests_path))

    print(
        f"Финальное отсечение: {cutoff}. "
        f"Запросов: {count}."
    )

    settings = train_i2i(
        requests_path,
        cutoff,
        neighbors_path,
    )

    settings["personal_params"] = PERSONAL_PARAMS

    (artifacts / "final_i2i_config.json").write_text(
        json.dumps(settings, ensure_ascii=False, indent=2)
        + "\n",
        encoding="utf-8",
    )

    with open_database() as db:
        db.execute("""
            CREATE OR REPLACE TEMP VIEW final_requests AS
            SELECT *
            FROM read_parquet(
                'artifacts/final_requests.parquet'
            )
        """)

        start = cutoff - POPULARITY_WINDOW_DAYS * DAY_US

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
                FROM final_requests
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
            ORDER BY
                c.microcat_id,
                c.region_id,
                COALESCE(p.unique_viewers, 0) DESC,
                c.item_id ASC
        """):
            popular[(category, region)].append(item)

        past = defaultdict(set)
        for user, item in query_rows(db, f"""
            WITH users_needed AS (
                SELECT DISTINCT user_id
                FROM final_requests
            )
            SELECT DISTINCT h.user_id, h.item_id
            FROM read_parquet(
                'public_dataset/history.parquet'
            ) AS h
            JOIN users_needed AS u
                ON u.user_id = h.user_id
            WHERE h.event_type = 'first_text_message'
              AND h.event_time_offset_us <= {cutoff}
        """):
            past[user].add(item)

        personal = load_personal_history(db, requests_path, cutoff)
        neighbors = defaultdict(list)

        for anchor, category, region, item, last_activity in query_rows(db, """
            SELECT
                anchor_item_id,
                microcat_id,
                region_id,
                neighbor_item_id, a.last_activity
            FROM read_parquet(
                'artifacts/final_i2i_neighbors.parquet'
            ) n JOIN item_activity a ON a.item_id = n.neighbor_item_id
            ORDER BY
                anchor_item_id,
                microcat_id,
                region_id,
                neighbor_rank
        """):
            neighbors[(anchor, category, region)].append((
                item, exp(-(cutoff - last_activity) / 3_600_000_000 / PERSONAL_PARAMS[5])
            ))

        main_ids = {
            row[0]
            for row in query_rows(db, """
                SELECT request_id
                FROM read_parquet(
                    'public_dataset/requests.parquet'
                )
            """)
        }

        n_extra = 0
        n_main = 0
        n_empty = 0
        n_short = 0

        with (
            Path("answer_extra.csv").open(
                "w", encoding="utf-8", newline=""
            ) as extra_file,
            Path("answer.csv").open(
                "w", encoding="utf-8", newline=""
            ) as main_file,
        ):
            extra_writer = csv.writer(extra_file)
            main_writer = csv.writer(main_file)

            extra_writer.writerow(["request_id", "item_ids"])
            main_writer.writerow(["request_id", "item_ids"])

            for (
                request,
                user,
                anchor,
                category,
                region,
            ) in query_rows(db, """
                SELECT
                    request_id,
                    user_id,
                    anchor_item_id,
                    microcat_id,
                    region_id
                FROM final_requests
                ORDER BY request_id
            """):
                _, recommendations = recommend_i2i(
                    user,
                    anchor,
                    category,
                    region,
                    popular,
                    past,
                    neighbors,
                    personal_by_user_group=personal,
                )

                assert len(recommendations) <= 10
                assert len(recommendations) == len(
                    set(recommendations)
                )
                assert anchor not in recommendations
                assert not (
                    set(recommendations)
                    & past.get(user, set())
                )

                row = [
                    request,
                    " ".join(map(str, recommendations)),
                ]

                extra_writer.writerow(row)

                if request in main_ids:
                    main_writer.writerow(row)
                    n_main += 1

                n_extra += 1
                n_empty += int(not recommendations)
                n_short += int(len(recommendations) < 10)

                if n_extra % 50_000 == 0:
                    print(
                        f"Подготовлено ответов: {n_extra}"
                    )

    if n_extra != count or n_main != main_count:
        raise ValueError(
            "Число строк ответа не совпадает "
            "с числом запросов."
        )

    size = Path("answer.csv").stat().st_size

    if size > 5_000_000:
        raise ValueError("answer.csv превышает 5 МБ.")

    report = {
        "cutoff_us": cutoff,
        "answer_rows": n_main,
        "answer_extra_rows": n_extra,
        "answer_bytes": size,
        "empty_extra_answers": n_empty,
        "extra_answers_shorter_than_10": n_short,
    }

    (artifacts / "final_prediction_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2)
        + "\n",
        encoding="utf-8",
    )

    print("\nФинальные файлы готовы:")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()