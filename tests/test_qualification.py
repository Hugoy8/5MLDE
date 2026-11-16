"""Politique de qualification : cas accepté, refus motivés, vocabulaire (fonction pure, sans MLflow)."""

import pytest

from src.config import PROJECT_ROOT
from src.qualification import decide, load_policy

CORPUS = "7759f9328893d6642f075c82eb28c1012ede11443d02c17c05a61fde81a79f20"


@pytest.fixture(scope="module")
def policy():
    return load_policy(PROJECT_ROOT / "policies" / "qualification-v1.json")


def evidence(**overrides) -> dict:
    """Résultats de test contrôlés, distincts des métriques réelles MLflow."""
    payload = {
        "task": "regression",
        "provenance": {"origin": "uci-replay", "synthetic": False},
        "validation_corpus": {"fingerprint": CORPUS, "rows": 1460},
        "metrics": {
            "validation": {
                "mae": 40.0,
                "rmse": 60.0,
                "r2": 0.85,
                "mae_par_meteo": {
                    "degage": {"n": 822, "mae": 36.0},
                    "brume": {"n": 541, "mae": 36.0},
                    "pluie_legere": {"n": 97, "mae": 55.0},
                },
            }
        },
        "baseline": {
            "mae": 78.0,
            "mae_par_meteo": {
                "degage": {"n": 822, "mae": 85.0},
                "brume": {"n": 541, "mae": 67.0},
                "pluie_legere": {"n": 97, "mae": 91.0},
            },
        },
        "reload_check": {"success": True, "max_abs_delta": 0.0, "checked_rows": 200},
    }
    payload.update(overrides)
    return payload


def reasons(decision) -> str:
    return " | ".join(decision.reasons)


def test_compliant_candidate_is_production_ready(policy):
    decision = decide(evidence(), policy)
    assert decision.tag == "production-ready", decision.reasons
    assert all(control["ok"] for control in decision.controls)


def test_better_than_baseline_but_insufficient_is_rejected(policy):
    payload = evidence()
    payload["metrics"]["validation"]["mae"] = 70.0  # mieux que la baseline (78) mais au-dessus du seuil 65
    decision = decide(payload, policy)
    assert decision.tag == "rejected" and "seuil.mae" in reasons(decision)


def test_gain_below_policy_minimum_is_rejected(policy):
    payload = evidence(baseline={**evidence()["baseline"], "mae": 45.0})  # gain ≈ 11 % < 20 %
    decision = decide(payload, policy)
    assert decision.tag == "rejected" and "baseline.gain" in reasons(decision)


def test_primary_improved_but_frequent_segment_degraded_is_rejected(policy):
    payload = evidence()
    payload["metrics"]["validation"]["mae_par_meteo"]["pluie_legere"] = {"n": 97, "mae": 95.0}
    decision = decide(payload, policy)
    assert decision.tag == "rejected" and "segments" in reasons(decision)


def test_rare_segment_is_ignored(policy):
    payload = evidence()
    payload["metrics"]["validation"]["mae_par_meteo"]["intemperies"] = {"n": 1, "mae": 500.0}
    payload["baseline"]["mae_par_meteo"]["intemperies"] = {"n": 1, "mae": 10.0}
    assert decide(payload, policy).tag == "production-ready"


def test_missing_or_infinite_metric_stays_pending(policy):
    payload = evidence()
    payload["metrics"]["validation"]["r2"] = float("inf")
    decision = decide(payload, policy)
    assert decision.tag == "pending" and "finite_metrics" in reasons(decision)


def test_incompatible_corpus_stays_pending(policy):
    decision = decide(evidence(validation_corpus={"fingerprint": "autre-corpus"}), policy)
    assert decision.tag == "pending" and "corpus_compatible" in reasons(decision)


@pytest.mark.parametrize(
    "reload_check",
    [
        {"success": True, "max_abs_delta": 1e-3, "checked_rows": 200},
        {"success": None, "max_abs_delta": None, "checked_rows": 0},
    ],
)
def test_good_score_but_wrong_reload_is_rejected(policy, reload_check):
    decision = decide(evidence(reload_check=reload_check), policy)
    assert decision.tag == "rejected" and "reload" in reasons(decision)


def test_synthetic_data_is_demo_only(policy):
    decision = decide(evidence(provenance={"origin": "simulateur", "synthetic": True}), policy)
    assert decision.tag == "demo-only" and not decision.qualified
