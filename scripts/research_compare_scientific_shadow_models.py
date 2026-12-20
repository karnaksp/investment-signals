#!/usr/bin/env python3
"""Compare models over a sealed H1-H17/C1-C4 shadow dataset."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src"
if str(SOURCE) not in sys.path:
    sys.path.insert(0, str(SOURCE))

from tinvest_signal_engine.adapters.scientific_model_shadow import (  # noqa: E402
    ImmutableJsonShadowArtifactAdapter,
    ImmutableJsonShadowDatasetSource,
    SklearnShadowEstimatorFactory,
)
from tinvest_signal_engine.application.scientific_model_shadow import (  # noqa: E402
    RunScientificModelShadowComparison,
    ShadowComparisonPolicy,
)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="research-compare-scientific-shadow-models",
        description=(
            "Reproducibly compare the scientific rule, a smoothed probability, "
            "regularized logistic regression and shallow gradient boosting on "
            "sealed portfolio results. No network access."
        ),
    )
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("var/research/runs/scientific-model-shadow"),
    )
    parser.add_argument("--minimum-train-examples", type=int, default=100)
    parser.add_argument("--minimum-validation-examples", type=int, default=50)
    parser.add_argument("--minimum-holdout-examples", type=int, default=50)
    parser.add_argument("--minimum-trading-days", type=int, default=30)
    parser.add_argument("--action-probability", type=float, default=0.60)
    parser.add_argument("--minimum-coverage", type=float, default=0.10)
    parser.add_argument(
        "--minimum-complexity-improvement",
        type=float,
        default=0.02,
    )
    return parser.parse_args(argv)


def _candidate_thresholds(minimum: float) -> tuple[float, ...]:
    values = {minimum}
    values.update(
        value / 100.0 for value in range(60, 91, 5) if value / 100.0 >= minimum
    )
    return tuple(sorted(values))


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    execution = RunScientificModelShadowComparison(
        source=ImmutableJsonShadowDatasetSource(args.input_dir),
        estimators=SklearnShadowEstimatorFactory(),
        artifacts=ImmutableJsonShadowArtifactAdapter(args.output_dir),
        policy=ShadowComparisonPolicy(
            minimum_train_examples=args.minimum_train_examples,
            minimum_validation_examples=args.minimum_validation_examples,
            minimum_holdout_examples=args.minimum_holdout_examples,
            minimum_total_trading_days=args.minimum_trading_days,
            action_probability_threshold=args.action_probability,
            candidate_action_thresholds=_candidate_thresholds(args.action_probability),
            minimum_model_coverage=args.minimum_coverage,
            minimum_complexity_useful_rate_improvement=(
                args.minimum_complexity_improvement
            ),
        ),
    ).execute()
    payload: dict[str, object] = {
        "status": "reused" if execution.reused else "completed",
        "run_id": execution.run_id,
        "artifact_uri": execution.artifact_uri,
        "network_used": False,
        "causal_evidence_gate_unchanged": True,
        "claim_allowed": False,
    }
    if execution.result is not None:
        payload["state"] = execution.result.state.value
        payload["missing_study_ids"] = execution.result.missing_study_ids
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
