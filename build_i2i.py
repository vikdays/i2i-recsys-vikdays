import json
from pathlib import Path

from baseline import DAY_US, open_database


HISTORY_DAYS = 21
MAX_ITEMS_PER_GROUP = 20
MIN_COMMON_USERS = 1
MAX_NEIGHBORS = 80
# Уменьшает доверие к связям с небольшим числом общих покупателей.
SIMILARITY_ALPHA = 10


def train_i2i(requests_path, cutoff, output_path):
    requests_sql = str(requests_path).replace("'", "''")
    start = cutoff - HISTORY_DAYS * DAY_US

    with open_database() as db:
        print("Подготовка просмотров...")

        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE user_item_views AS
            SELECT
                user_id,
                item_id,
                MAX(event_time_offset_us) AS last_view_time_us
            FROM read_parquet('public_dataset/history.parquet')
            WHERE event_type IN ('view', 'favorite')
              AND event_time_offset_us > {start}
              AND event_time_offset_us <= {cutoff}
            GROUP BY user_id, item_id
        """)

        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE i2i_views AS
            WITH groups_needed AS (
                SELECT DISTINCT microcat_id, region_id
                FROM read_parquet('{requests_sql}')
            ),
            ranked AS (
                SELECT
                    v.user_id,
                    v.item_id,
                    c.microcat_id,
                    c.region_id,
                    ROW_NUMBER() OVER (
                        PARTITION BY
                            v.user_id,
                            c.microcat_id,
                            c.region_id
                        ORDER BY
                            v.last_view_time_us DESC,
                            v.item_id ASC
                    ) AS rn
                FROM user_item_views AS v
                JOIN read_parquet(
                    'public_dataset/catalog.parquet'
                ) AS c
                    ON c.item_id = v.item_id
                JOIN groups_needed AS g
                    ON g.microcat_id = c.microcat_id
                   AND g.region_id = c.region_id
            )
            SELECT user_id, item_id, microcat_id, region_id
            FROM ranked
            WHERE rn <= {MAX_ITEMS_PER_GROUP}
        """)

        print("Подсчёт связей...")

        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE item_pairs AS
            SELECT
                a.microcat_id,
                a.region_id,
                a.item_id AS item_a,
                b.item_id AS item_b,
                COUNT(DISTINCT a.user_id) AS common_users
            FROM i2i_views AS a
            JOIN i2i_views AS b
                ON a.user_id = b.user_id
               AND a.microcat_id = b.microcat_id
               AND a.region_id = b.region_id
               AND a.item_id < b.item_id
            GROUP BY
                a.microcat_id,
                a.region_id,
                a.item_id,
                b.item_id
            HAVING COUNT(DISTINCT a.user_id)
                >= {MIN_COMMON_USERS}
        """)

        # Зрителей считаем по просмотрам, а не по отобранным парам.
        db.execute("""
            CREATE OR REPLACE TEMP TABLE item_users AS
            SELECT
                microcat_id,
                region_id,
                item_id,
                COUNT(DISTINCT user_id) AS users
            FROM i2i_views
            GROUP BY microcat_id, region_id, item_id
        """)

        print("Выбор соседей...")

        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE i2i_neighbors AS
            WITH scored AS (
                SELECT
                    p.*,
                    p.common_users / SQRT(
                        CAST(a.users AS DOUBLE)
                        * CAST(b.users AS DOUBLE)
                    ) * p.common_users / (p.common_users + {SIMILARITY_ALPHA}) AS score
                FROM item_pairs AS p
                JOIN item_users AS a
                    ON a.item_id = p.item_a
                   AND a.microcat_id = p.microcat_id
                   AND a.region_id = p.region_id
                JOIN item_users AS b
                    ON b.item_id = p.item_b
                   AND b.microcat_id = p.microcat_id
                   AND b.region_id = p.region_id
            ),
            directed AS (
                SELECT
                    item_a AS anchor_item_id,
                    item_b AS neighbor_item_id,
                    microcat_id,
                    region_id,
                    common_users,
                    score
                FROM scored

                UNION ALL

                SELECT
                    item_b,
                    item_a,
                    microcat_id,
                    region_id,
                    common_users,
                    score
                FROM scored
            ),
            anchors AS (
                SELECT DISTINCT
                    anchor_item_id,
                    microcat_id,
                    region_id
                FROM read_parquet('{requests_sql}')
            ),
            ranked AS (
                SELECT
                    d.*,
                    ROW_NUMBER() OVER (
                        PARTITION BY
                            d.anchor_item_id,
                            d.microcat_id,
                            d.region_id
                        ORDER BY
                            d.score DESC,
                            d.common_users DESC,
                            d.neighbor_item_id ASC
                    ) AS neighbor_rank
                FROM directed AS d
                JOIN anchors AS q
                    ON q.anchor_item_id = d.anchor_item_id
                   AND q.microcat_id = d.microcat_id
                   AND q.region_id = d.region_id
            )
            SELECT *
            FROM ranked
            WHERE neighbor_rank <= {MAX_NEIGHBORS}
        """)

        bad = db.execute("""
            SELECT COUNT(*)
            FROM i2i_neighbors
            WHERE anchor_item_id = neighbor_item_id
               OR score IS NULL
               OR score <= 0
               OR score > 1.000000000001
        """).fetchone()[0]

        if bad:
            raise ValueError("Ошибка в таблице соседей.")

        db.sql("""
            SELECT *
            FROM i2i_neighbors
            ORDER BY
                anchor_item_id,
                microcat_id,
                region_id,
                neighbor_rank
        """).write_parquet(str(output_path))

        count = db.execute("""
            SELECT COUNT(*) FROM i2i_neighbors
        """).fetchone()[0]

    print(f"Сохранено соседей: {count}")

    return {
        "cutoff_us": cutoff,
        "history_window_days": HISTORY_DAYS,
        "max_items_per_group": MAX_ITEMS_PER_GROUP,
        "min_common_users": MIN_COMMON_USERS,
        "max_neighbors": MAX_NEIGHBORS,
        "similarity_alpha": SIMILARITY_ALPHA,
    }


def main():
    artifacts = Path("artifacts")

    config = json.loads(
        (artifacts / "validation_config.json").read_text(
            encoding="utf-8"
        )
    )

    settings = train_i2i(
        artifacts / "validation_requests.parquet",
        config["cutoff_us"],
        artifacts / "i2i_neighbors.parquet",
    )

    (artifacts / "i2i_config.json").write_text(
        json.dumps(settings, ensure_ascii=False, indent=2)
        + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()