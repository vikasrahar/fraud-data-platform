"""Trains three models on the earliest data, picks one, then tests it once on the latest data."""
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_score, recall_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.decisions import best_thresholds, decide, total_cost


def build_models():
    return {
        "logistic_regression": make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000)),
        "random_forest": RandomForestClassifier(n_estimators=100, min_samples_leaf=3,
                                                n_jobs=-1, random_state=1),
        "gradient_boosting": HistGradientBoostingClassifier(max_iter=150, learning_rate=0.05,
                                                            min_samples_leaf=50, l2_regularization=1.0,
                                                            early_stopping=False, random_state=1),
    }


def train_and_decide(data, features, settings):
    """data is a pandas table with event_time, txn_id, amount_gbp, is_fraud and the features."""
    data = data.sort_values(["event_time", "txn_id"]).reset_index(drop=True)
    first = int(len(data) * settings["model"]["train_share"])
    second = int(len(data) * (settings["model"]["train_share"] + settings["model"]["validation_share"]))
    train, valid, test = data.iloc[:first], data.iloc[first:second], data.iloc[second:].copy()
    for part, name in [(train, "training"), (valid, "validation"), (test, "test")]:
        if part["is_fraud"].nunique() < 2:
            raise ValueError(f"The {name} period needs both fraud and honest payments")

    results, fitted = [], {}
    for name, model in build_models().items():
        model.fit(train[features].fillna(-1), train["is_fraud"])
        valid_scores = model.predict_proba(valid[features].fillna(-1))[:, 1]
        test_scores = model.predict_proba(test[features].fillna(-1))[:, 1]
        fitted[name] = (model, valid_scores, test_scores)
        results.append({"model": name,
                        "validation_pr_auc": float(average_precision_score(valid["is_fraud"], valid_scores)),
                        "test_pr_auc": float(average_precision_score(test["is_fraud"], test_scores))})

    # The winner is chosen on validation data only
    winner = max(results, key=lambda row: row["validation_pr_auc"])["model"]
    model, valid_scores, test_scores = fitted[winner]
    costs = settings["decisions"]
    review_at, block_at = best_thresholds(valid_scores, valid["is_fraud"], valid["amount_gbp"], costs)
    max_reviews = int(len(test) * costs["max_review_share"])
    actions = decide(test_scores, test["amount_gbp"], review_at, block_at, max_reviews)

    flagged = (actions != "approve").astype(int)
    for row in results:
        row["chosen"] = int(row["model"] == winner)
    test["score"] = test_scores
    test["action"] = actions
    labels, amounts = test["is_fraud"].to_numpy(), test["amount_gbp"].to_numpy()
    nothing = np.full(len(test), "approve", dtype=object)
    summary = {
        "model": winner,
        "test_payments": float(len(test)),
        "test_fraud": float(labels.sum()),
        "pr_auc": float(average_precision_score(labels, test_scores)),
        "precision_pct": float(100 * precision_score(labels, flagged, zero_division=0)),
        "recall_pct": float(100 * recall_score(labels, flagged, zero_division=0)),
        "blocked": float((actions == "block").sum()),
        "reviewed": float((actions == "review").sum()),
        "fraud_value_flagged_gbp": float(amounts[(flagged == 1) & (labels == 1)].sum()),
        "fraud_value_missed_gbp": float(amounts[(flagged == 0) & (labels == 1)].sum()),
        "cost_with_model_gbp": total_cost(actions, labels, amounts, costs),
        "cost_without_model_gbp": total_cost(nothing, labels, amounts, costs),
    }
    return results, summary, test, model
