import numpy as np

from jobs.orchestrate import in_order, load_pipeline
from src.decisions import best_thresholds, decide, total_cost
from src.screening import best_match, build_index
from src.simulate import make_transfers

COSTS = {"review_cost": 3, "wrong_block_cost": 15, "review_catch_rate": 0.9, "max_review_share": 0.5}


def test_every_step_runs_after_what_it_needs():
    seen = set()
    for s in in_order(load_pipeline()["steps"]):
        assert set(s["needs"]) <= seen
        seen.add(s["id"])


def test_screening_allows_a_typing_mistake():
    index = build_index(["PETROVSKY, Alexander", "HADDAD, Karim"])
    assert best_match("Alexander Petrovsky", index)[0] == 1.0
    assert best_match("Alexandr Petrovsky", index)[0] > 0.9
    assert best_match("Emma Wilson", index)[0] < 0.88


def test_review_capacity_takes_the_most_money_first():
    actions = decide([0.5, 0.5, 0.5, 0.99], [10, 1000, 100, 50], 0.3, 0.9, max_reviews=2)
    assert list(actions) == ["approve", "review", "review", "block"]


def test_cost_counts_missed_fraud_reviews_and_wrong_blocks():
    actions = np.array(["approve", "review", "block"], dtype=object)
    assert total_cost(actions, [1, 1, 0], [100, 200, 5], COSTS) == 100 + 20 + 3 + 15


def test_thresholds_catch_obvious_fraud():
    scores = np.array([0.01] * 95 + [0.97] * 5)
    labels = np.array([0] * 95 + [1] * 5)
    review_at, block_at = best_thresholds(scores, labels, np.full(100, 500), COSTS)
    actions = decide(scores, np.full(100, 500), review_at, block_at, 50)
    assert total_cost(actions, labels, np.full(100, 500), COSTS) < 50


def test_transfers_are_repeatable_and_labelled():
    args = ("2026-01-01", 3, 50, 40, ["SMITH, Zed Quorin"], 1)
    rows = make_transfers(*args)
    assert rows == make_transfers(*args)
    assert sum(r["is_fraud"] for r in rows) > 0
    assert sum(r["is_planted"] for r in rows) == 1
    assert len({r["txn_id"] for r in rows}) == len(rows)
