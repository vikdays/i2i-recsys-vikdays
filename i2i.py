import json
from math import exp, log1p
from collections import defaultdict
from itertools import chain
from pathlib import Path

from baseline import (
    main as evaluate_model,
    open_database,
    query_rows,
)
PERSONAL_PARAMS = (1.9143, 75.3333, 572.8368, 10.9161, 15.6904, 13.2573, 480.8977)


def load_personal_history(db, requests_path, cutoff):
    """Только события до общего отсечения; используется и в проверке, и в предикте."""
    path = str(requests_path).replace("'", "''")
    db.execute(f"""
        CREATE OR REPLACE TEMP TABLE item_activity AS
        SELECT item_id, MAX(event_time_offset_us) AS last_activity
        FROM read_parquet('public_dataset/history.parquet')
        WHERE event_time_offset_us <= {cutoff}
        GROUP BY item_id
    """)
    personal = defaultdict(list)
    fav_weight, view_hours, fav_hours, _, _, _, item_hours = PERSONAL_PARAMS
    for user, item, category, region, views, favorites, view_time, fav_time, last_activity in query_rows(db, f"""
        WITH groups_needed AS (
            SELECT DISTINCT user_id, microcat_id, region_id FROM read_parquet('{path}')
        ), interactions AS (
            SELECT h.user_id, h.item_id,
                COUNT(*) FILTER (WHERE event_type = 'view') AS views,
                COUNT(*) FILTER (WHERE event_type = 'favorite') AS favorites,
                COUNT(*) FILTER (WHERE event_type = 'first_text_message') AS messages,
                MAX(event_time_offset_us) FILTER (WHERE event_type = 'view') AS view_time,
                MAX(event_time_offset_us) FILTER (WHERE event_type = 'favorite') AS fav_time
            FROM read_parquet('public_dataset/history.parquet') h
            WHERE event_time_offset_us <= {cutoff}
              AND user_id IN (SELECT user_id FROM groups_needed)
            GROUP BY h.user_id, h.item_id
        )
        SELECT i.user_id, i.item_id, c.microcat_id, c.region_id,
            i.views, i.favorites, i.view_time, i.fav_time, a.last_activity
        FROM interactions i JOIN read_parquet('public_dataset/catalog.parquet') c USING(item_id)
        JOIN groups_needed g USING(user_id, microcat_id, region_id)
        JOIN item_activity a ON a.item_id = i.item_id
        WHERE i.messages = 0 AND (i.views > 0 OR i.favorites > 0)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id, microcat_id, region_id
            ORDER BY GREATEST(COALESCE(view_time, -9999999999999),
                COALESCE(fav_time + 172800000000, -9999999999999)) DESC, item_id) <= 101
    """):
        view_age = (cutoff - view_time) / 3_600_000_000 if view_time is not None else 9999
        fav_age = (cutoff - fav_time) / 3_600_000_000 if fav_time is not None else 9999
        score = log1p(views) * exp(-view_age / view_hours)
        score += fav_weight * log1p(favorites) * exp(-fav_age / fav_hours)
        score *= exp(-(cutoff - last_activity) / 3_600_000_000 / item_hours)
        personal[(user, category, region)].append((item, score))
    return personal


def recommend_i2i(
    user_id,
    anchor_item_id,
    microcat_id,
    region_id,
    items_by_group,
    past_messages_by_user,
    neighbors_by_anchor,
    coverage_stats=None,
    personal_by_user_group=None,
):
    group = (microcat_id, region_id)
    blocked = past_messages_by_user.get(user_id, set())

    _, _, _, weight, offset, _, _ = PERSONAL_PARAMS
    scores = {}
    for rank, (item, freshness) in enumerate(neighbors_by_anchor.get(
        (anchor_item_id, *group), ()), start=1):
        if item != anchor_item_id and item not in blocked:
            scores[item] = weight * freshness / (rank + offset)
    neighbors = list(scores)
    for item, score in (personal_by_user_group or {}).get((user_id, *group), ()):
        if item != anchor_item_id and item not in blocked:
            scores[item] = scores.get(item, 0) + score
    ranked = sorted(scores, key=lambda item: (-scores[item], item))

    if coverage_stats is not None:
        key = (
            "n_requests_with_i2i_candidates"
            if neighbors
            else "n_requests_without_i2i_candidates"
        )
        coverage_stats[key] += 1

    candidates = []
    seen = set()

    for item in chain(
        ranked,
        items_by_group.get(group, ()),
    ):
        if (
            item == anchor_item_id
            or item in blocked
            or item in seen
        ):
            continue

        seen.add(item)
        candidates.append(item)

        if len(candidates) == 100:
            break

    return candidates, candidates[:10]


def main():
    artifacts = Path("artifacts")

    settings = json.loads(
        (artifacts / "i2i_config.json").read_text(
            encoding="utf-8"
        )
    )
    validation = json.loads(
        (artifacts / "validation_config.json").read_text(
            encoding="utf-8"
        )
    )

    if settings["cutoff_us"] != validation["cutoff_us"]:
        raise ValueError(
            "Изменилось отсечение: "
            "запусти build_i2i.py заново."
        )

    neighbors = defaultdict(list)

    with open_database() as db:
        personal = load_personal_history(db, artifacts / "validation_requests.parquet", validation["cutoff_us"])
        for anchor, category, region, item, last_activity in query_rows(
            db,
            f"""
                SELECT
                    n.anchor_item_id,
                    n.microcat_id,
                    n.region_id,
                    n.neighbor_item_id, a.last_activity
                FROM read_parquet(
                    'artifacts/i2i_neighbors.parquet'
                ) AS n
                JOIN read_parquet(
                    'public_dataset/catalog.parquet'
                ) AS c
                    ON c.item_id = n.neighbor_item_id
                   AND c.microcat_id = n.microcat_id
                   AND c.region_id = n.region_id
                JOIN item_activity a ON a.item_id = n.neighbor_item_id
                ORDER BY
                    n.anchor_item_id,
                    n.microcat_id,
                    n.region_id,
                    n.neighbor_rank
            """,
        ):
            neighbors[(anchor, category, region)].append((
                item, exp(-(validation["cutoff_us"] - last_activity) / 3_600_000_000 / PERSONAL_PARAMS[5])
            ))

    coverage = {
        "n_requests_with_i2i_candidates": 0,
        "n_requests_without_i2i_candidates": 0,
    }

    def strategy(
        user, anchor, category, region, popular, past
    ):
        return recommend_i2i(
            user,
            anchor,
            category,
            region,
            popular,
            past,
            neighbors,
            coverage,
            personal_by_user_group=personal,
        )

    report = evaluate_model(
        recommender=strategy,
        output_prefix="i2i",
        method="i2i_with_personal_history",
        model_info={
            **settings,
            "personal_params": PERSONAL_PARAMS,
            "coverage": coverage,
        },
    )

    baseline = json.loads(
        (artifacts / "baseline_metrics.json").read_text(
            encoding="utf-8"
        )
    )

    for key in (
        "cutoff_us",
        "popularity_start_us",
        "n_requests",
        "n_requests_with_labels",
    ):
        if baseline[key] != report[key]:
            raise ValueError(
                f"Разные условия проверки: {key}."
            )

    comparison = {}

    print("\nСравнение с baseline:")

    for metric in ("recall_at_100", "ndcg_at_10"):
        old = baseline[metric]
        new = report[metric]

        delta = (
            new - old
            if old is not None and new is not None
            else None
        )

        comparison[metric] = {
            "baseline": old,
            "i2i": new,
            "delta": delta,
        }

        print(
            f"{metric}: baseline={old}; "
            f"i2i={new}; разница={delta}"
        )

    (artifacts / "i2i_comparison.json").write_text(
        json.dumps(
            comparison,
            ensure_ascii=False,
            indent=2,
        ) + "\n",
        encoding="utf-8",
    )

    return report


if __name__ == "__main__":
    main()