"""Politique de qualification : fonction de décision pure, testable, sans réentraînement."""

from __future__ import annotations

import hashlib
import json
import math
import pathlib
from dataclasses import dataclass, field
from typing import Any

REQUIRED_CONTROLS = ("reload", "finite_metrics", "corpus_compatible", "provenance")


@dataclass
class Decision:
    tag: str
    reasons: list[str]
    controls: list[dict[str, Any]]
    policy_id: str
    policy_version: str
    task: str
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def qualified(self) -> bool:
        return self.tag == "production-ready"

    def as_dict(self) -> dict[str, Any]:
        return {
            "tag": self.tag,
            "qualified": self.qualified,
            "reasons": self.reasons,
            "controls": self.controls,
            "policy_id": self.policy_id,
            "policy_version": self.policy_version,
            "task": self.task,
            "metrics": self.metrics,
        }


def load_policy(path: str | pathlib.Path) -> dict[str, Any]:
    policy = json.loads(pathlib.Path(path).read_text(encoding="utf-8"))
    for key in ("policy_id", "version", "tasks"):
        if key not in policy:
            raise ValueError(f"Politique incomplète : clé {key!r} absente de {path}")
    return policy


def policy_fingerprint(policy: dict[str, Any]) -> str:
    """Empreinte de la politique : versionnée avec le code et citée dans les rapports."""
    canonical = json.dumps(policy, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _finite(value: Any) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number)


def decide(evidence: dict[str, Any], policy: dict[str, Any]) -> Decision:
    """Rendre un verdict motivé à partir des preuves d'un run et de la politique courante."""
    task = evidence.get("task")
    if task not in policy["tasks"]:
        raise ValueError(f"Tâche {task!r} absente de la politique")
    rules = policy["tasks"][task]

    controls: list[dict[str, Any]] = []
    reasons: list[str] = []

    def record(name: str, ok: bool, detail: str) -> None:
        controls.append({"controle": name, "ok": bool(ok), "detail": detail})
        if not ok:
            reasons.append(f"{name}: {detail}")

    # 1. Provenance : un modèle synthétique n'est jamais qualifié sur des données réelles.
    provenance = evidence.get("provenance", {})
    synthetic = bool(provenance.get("synthetic", False))
    record(
        "provenance",
        bool(provenance.get("origin")) and not synthetic,
        "données synthétiques" if synthetic else f"origine {provenance.get('origin', 'inconnue')}",
    )
    if synthetic:
        return Decision(
            "demo-only",
            ["provenance: entraîné sur des données synthétiques"],
            controls,
            policy["policy_id"],
            policy["version"],
            task,
        )

    metrics = evidence.get("metrics", {})
    validation = metrics.get("validation", {}) or {}

    # 2. Métriques présentes et finies.
    primary = rules["primary_metric"]
    required = {primary, *rules.get("required_metrics", [])}
    missing = [name for name in sorted(required) if not _finite(validation.get(name))]
    record(
        "finite_metrics",
        not missing,
        "métriques absentes ou non finies : " + ", ".join(missing) if missing else "métriques finies",
    )
    if missing:
        return Decision(
            "pending", reasons, controls, policy["policy_id"], policy["version"], task, validation
        )

    # 3. Corpus de comparaison compatible (même empreinte que celui admis par la politique).
    corpus = evidence.get("validation_corpus", {})
    admitted = policy.get("admitted_corpus", {}).get(task)
    corpus_ok = bool(corpus.get("fingerprint")) and (
        admitted is None or corpus.get("fingerprint") == admitted
    )
    record(
        "corpus_compatible",
        corpus_ok,
        f"empreinte {corpus.get('fingerprint', 'absente')[:12]}…"
        if corpus.get("fingerprint")
        else "aucune empreinte de corpus",
    )
    if not corpus_ok:
        return Decision(
            "pending", reasons, controls, policy["policy_id"], policy["version"], task, validation
        )

    # 4. Rechargement vérifié dans un nouveau processus.
    reload_check = evidence.get("reload_check", {})
    tolerance = float(rules.get("reload_tolerance", 1e-6))
    delta = reload_check.get("max_abs_delta")
    reload_ok = (
        reload_check.get("success") is True
        and _finite(delta)
        and 0 <= float(delta) <= tolerance
        and reload_check.get("checked_rows", 0) > 0
    )
    record(
        "reload",
        reload_ok,
        f"delta max {reload_check.get('max_abs_delta')}" if reload_check else "rechargement non vérifié",
    )
    if not reload_ok:
        return Decision(
            "rejected", reasons, controls, policy["policy_id"], policy["version"], task, validation
        )

    # 5. Seuils absolus et exigence de gain par rapport à la baseline.
    thresholds = rules.get("thresholds", {})
    for name, threshold in thresholds.items():
        value = validation.get(name)
        ok = _finite(value) and (
            value <= threshold if rules.get("direction", {}).get(name) == "minimize" else value >= threshold
        )
        record(f"seuil.{name}", ok, f"observé {value} / exigé {threshold}")
        if not ok and name == primary:
            reasons.append(f"seuil.{name}: insuffisant pour l'usage proposé")

    baseline = evidence.get("baseline", {})
    min_gain = float(rules.get("baseline", {}).get("min_gain_pct", 0.0))
    base_value = baseline.get(primary)
    if min_gain > 0:
        if not _finite(base_value):
            record("baseline.gain", False, "baseline absente")
        else:
            gain = (
                (base_value - validation[primary]) / base_value * 100
                if rules.get("direction", {}).get(primary) == "minimize"
                else (validation[primary] - base_value) / max(base_value, 1e-12) * 100
            )
            record("baseline.gain", gain >= min_gain, f"gain {gain:.2f}% (exigé {min_gain}%)")
            if gain < min_gain:
                reasons.append("baseline.gain: mieux que la baseline mais insuffisant")

    # 6. Aucune dégradation forte sur un segment ou une classe fréquente.
    segment_rules = rules.get("segments")
    if segment_rules:
        segments = validation.get(segment_rules["metric"], {})
        record("segments.present", bool(segments), "détail des segments requis")
        baseline_segments = baseline.get(segment_rules["metric"], {})
        worst = {"nom": None, "degradation": 0.0}
        floor = float(segment_rules.get("min_support", 0))
        for name, payload in segments.items():
            support = payload.get("n", payload.get("support", 0)) or 0
            if support < floor:
                continue
            base_segment = (baseline_segments.get(name) or {}).get(segment_rules["value_key"])
            value = payload.get(segment_rules["value_key"])
            if not _finite(base_segment) or not _finite(value) or base_segment <= 0:
                continue
            degradation = (value - base_segment) / base_segment
            if degradation > worst["degradation"]:
                worst = {"nom": name, "degradation": degradation}
        limit = float(segment_rules.get("max_relative_degradation", 1.0))
        record(
            f"segments.{segment_rules['metric']}",
            worst["degradation"] <= limit,
            f"pire segment {worst['nom']} : {worst['degradation'] * 100:.1f}% (limite {limit * 100:.0f}%)",
        )

    tag = "production-ready" if all(control["ok"] for control in controls) else "rejected"
    return Decision(tag, reasons, controls, policy["policy_id"], policy["version"], task, validation)
