# Recall@k и NDCG@k для одного запроса

from math import log2


def _validate_recommendations(recommended, k):
    if k <= 0:
        raise ValueError("k должен быть положительным")
    if len(recommended) != len(set(recommended)):
        raise ValueError("Рекомендованные item_id должны быть уникальными")


def recall_at_k(recommended, relevant, k=100):
    """Доля правильных объявлений, найденных в первых k рекомендациях."""
    _validate_recommendations(recommended, k)
    relevant = set(relevant)
    if not relevant:
        return None
    found = sum(item_id in relevant for item_id in recommended[:k])
    return found / len(relevant)


def ndcg_at_k(recommended, relevant, k=10):
    """Бинарный NDCG: позиции с 1; ideal считается по всему правильному ответу."""
    _validate_recommendations(recommended, k)
    relevant = set(relevant)
    if not relevant:
        return None
    dcg = sum(
        1 / log2(position + 1)
        for position, item_id in enumerate(recommended[:k], start=1)
        if item_id in relevant
    )
    ideal_dcg = sum(
        1 / log2(position + 1)
        for position in range(1, min(k, len(relevant)) + 1)
    )
    return dcg / ideal_dcg


def evaluate_requests(rows):
    """Усреднение по запросам, а не по пользователям или объявлениям.

    rows содержит тройки: (правильные item_id, кандидаты, итоговая выдача).
    Передавай все запросы проверки, включая пустой target и пустую выдачу.
    Кандидаты используются для Recall@100, итоговая выдача — для NDCG@10.
    """
    n_requests = 0
    n_positive = 0
    recall_sum = 0.0
    ndcg_sum = 0.0
    for relevant, candidates, recommendations in rows:
        n_requests += 1
        relevant = set(relevant)
        recall = recall_at_k(candidates, relevant, k=100)
        ndcg = ndcg_at_k(recommendations, relevant, k=10)
        if relevant:
            n_positive += 1
            recall_sum += recall
            ndcg_sum += ndcg
    return {
        "n_requests": n_requests,
        "n_requests_with_labels": n_positive,
        "share_requests_with_labels": n_positive / n_requests if n_requests else None,
        "recall_at_100": recall_sum / n_positive if n_positive else None,
        "ndcg_at_10": ndcg_sum / n_positive if n_positive else None,
    }
