import math

import pytest

from bikeshare.config import PROJECT_ROOT
from bikeshare.registry import decide, load_policy

POLICY = load_policy(PROJECT_ROOT / "policies" / "promotion-v1.yaml")
GOOD = {"mae": 40.0, "r2": 0.85, "baseline_mae": 70.0}


def test_first_qualified_version_becomes_champion():
    decision = decide(GOOD, 0.0, None, POLICY)
    assert decision.tag == "production-ready" and decision.promote
    assert decision.reasons == []


@pytest.mark.parametrize(
    ("metrics", "delta", "failed"),
    [
        ({**GOOD, "mae": 80.0, "baseline_mae": 120.0}, 0.0, "seuil.mae"),
        ({**GOOD, "r2": 0.5}, 0.0, "seuil.r2"),
        ({**GOOD, "baseline_mae": 45.0}, 0.0, "gain.baseline"),
        (GOOD, 1e-3, "rechargement"),
        ({**GOOD, "mae": math.nan}, 0.0, "metriques.finies"),
    ],
)
def test_each_rule_can_reject_a_version(metrics, delta, failed):
    decision = decide(metrics, delta, None, POLICY)
    assert decision.tag == "rejected" and not decision.promote
    assert any(reason.startswith(failed) for reason in decision.reasons)


def test_champion_is_replaced_only_by_a_clear_improvement():
    assert decide(GOOD, 0.0, champion_mae=41.0, policy=POLICY).promote  # +2,4 %
    kept = decide(GOOD, 0.0, champion_mae=40.2, policy=POLICY)  # +0,5 % < 1 %
    assert kept.tag == "production-ready" and not kept.promote
