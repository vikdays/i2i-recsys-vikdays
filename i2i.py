import json
from collections import defaultdict
from itertools import chain
from pathlib import Path

from baseline import (
    main as evaluate_model,
    open_database,
    query_rows,
)

def recommend_i2i(
    user_id,
    anchor_item_id,
    microcat_id,
    region_id,
    items_by_group,
    past_messages_by_user,
    neighbors_by_anchor,
    coverage_stats=None,
):
    group = (microcat_id, region_id)
    blocked = past_messages_by_user.get(user_id, set())

    neighbors = [
        item
        for item in neighbors_by_anchor.get(
            (anchor_item_id, *group), ()
        )
        if item != anchor_item_id and item not in blocked
    ]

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
        neighbors,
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
        for anchor, category, region, item in query_rows(
            db,
            """
                SELECT
                    n.anchor_item_id,
                    n.microcat_id,
                    n.region_id,
                    n.neighbor_item_id
                FROM read_parquet(
                    'artifacts/i2i_neighbors.parquet'
                ) AS n
                JOIN read_parquet(
                    'public_dataset/catalog.parquet'
                ) AS c
                    ON c.item_id = n.neighbor_item_id
                   AND c.microcat_id = n.microcat_id
                   AND c.region_id = n.region_id
                ORDER BY
                    n.anchor_item_id,
                    n.microcat_id,
                    n.region_id,
                    n.neighbor_rank
            """,
        ):
            neighbors[(anchor, category, region)].append(item)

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
        )

    report = evaluate_model(
        recommender=strategy,
        output_prefix="i2i",
        method="i2i_cosine_with_popularity",
        model_info={
            **settings,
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