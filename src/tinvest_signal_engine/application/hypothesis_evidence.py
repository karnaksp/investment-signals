"""Use cases that build controls and assess scientific hypothesis evidence."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import date, timedelta
from hashlib import sha256
import json

from tinvest_signal_engine.domain.hypothesis_evidence import (
    ConfidenceInterval,
    ChronologicalSplit,
    ControlReuseStatistics,
    DatasetPartition,
    EvidenceBundle,
    EvidenceDecision,
    EvidenceDiagnosticsV2,
    EvidenceReasonCount,
    InstrumentConcentration,
    MatchedControlGroup,
    MatchedControlsResult,
    StabilityAssessment,
    StudyPoint,
    benjamini_hochberg,
    chronological_split_60_20_20,
    control_cluster_bootstrap_interval,
    control_dependency_clusters,
    day_block_bootstrap_interval,
    five_block_stability,
    one_sided_sign_test_p_value,
    wilson_interval,
)
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


class BuildChronologicalSplit:
    def execute(self, trading_days: Sequence[date]) -> ChronologicalSplit:
        return chronological_split_60_20_20(trading_days)


class BuildMatchedControls:
    """Select deterministic matched controls without leakage.

    Reuse remains disabled by default. Research policies that explicitly
    account for the induced dependence may opt into a small, auditable cap.
    """

    def __init__(
        self,
        *,
        controls_per_event: int = 5,
        scenario_exclusion_window: timedelta = timedelta(minutes=5),
        maximum_control_reuse: int = 1,
        selection_policy_version: str = (
            "unique-control-rarity-first-exact-strata-exclusion-5m-v2"
        ),
    ) -> None:
        if controls_per_event <= 0:
            raise ValueError("controls_per_event must be positive")
        if scenario_exclusion_window < timedelta(0):
            raise ValueError("scenario_exclusion_window must not be negative")
        if maximum_control_reuse <= 0:
            raise ValueError("maximum_control_reuse must be positive")
        if not selection_policy_version.strip():
            raise ValueError("selection_policy_version must not be empty")
        self._controls_per_event = controls_per_event
        self._scenario_exclusion_window = scenario_exclusion_window
        self._maximum_control_reuse = maximum_control_reuse
        self._selection_policy_version = selection_policy_version

    def execute(
        self,
        events: Sequence[StudyPoint],
        candidates: Sequence[StudyPoint],
    ) -> MatchedControlsResult:
        event_ids = {event.point_id for event in events}
        if len(event_ids) != len(events):
            raise ValueError("event point_ids must be unique")
        candidate_ids = {candidate.point_id for candidate in candidates}
        if len(candidate_ids) != len(candidates):
            raise ValueError("candidate point_ids must be unique")

        candidates_by_key: defaultdict[tuple[object, ...], list[StudyPoint]] = (
            defaultdict(list)
        )
        for candidate in candidates:
            candidates_by_key[candidate.matching_key].append(candidate)
        control_reuse: Counter[str] = Counter()
        groups: list[MatchedControlGroup] = []
        unmatched: list[str] = []
        ordered_events = sorted(
            events,
            key=lambda event: (
                sum(
                    candidate.point_id not in event_ids
                    and candidate.cost_model_version == event.cost_model_version
                    and not self._scenario_overlap(event, candidate)
                    for candidate in candidates_by_key[event.matching_key]
                ),
                event.occurred_at,
                event.point_id,
            ),
        )
        for event in ordered_events:
            eligible = [
                candidate
                for candidate in candidates_by_key[event.matching_key]
                if candidate.point_id not in event_ids
                and control_reuse[candidate.point_id] < self._maximum_control_reuse
                and candidate.cost_model_version == event.cost_model_version
                and not self._scenario_overlap(event, candidate)
            ]
            eligible.sort(
                key=lambda candidate: (
                    control_reuse[candidate.point_id],
                    abs((candidate.occurred_at - event.occurred_at).total_seconds()),
                    _stable_tie_break(event.point_id, candidate.point_id),
                    candidate.point_id,
                )
            )
            selected = tuple(eligible[: self._controls_per_event])
            if len(selected) != self._controls_per_event:
                unmatched.append(event.point_id)
                continue
            control_reuse.update(control.point_id for control in selected)
            groups.append(MatchedControlGroup(event=event, controls=selected))
        return MatchedControlsResult(
            groups=tuple(groups),
            unmatched_event_ids=tuple(unmatched),
            controls_per_event=self._controls_per_event,
            maximum_control_reuse=self._maximum_control_reuse,
            selection_policy_version=self._selection_policy_version,
        )

    def _scenario_overlap(self, event: StudyPoint, candidate: StudyPoint) -> bool:
        if event.scenario_id is None:
            return False
        if event.scenario_id in candidate.nearby_scenario_ids:
            return True
        return (
            candidate.scenario_id == event.scenario_id
            and abs(candidate.occurred_at - event.occurred_at)
            <= self._scenario_exclusion_window
        )


@dataclass(frozen=True)
class EvidenceRequest:
    hypothesis_id: str
    hypothesis_version: str
    dataset_fingerprint: str
    groups: tuple[MatchedControlGroup, ...]
    expected_eligible_events: int
    unmatched_event_ids: tuple[str, ...] = ()
    total_available_observations: int | None = None
    diagnostics_input: EvidenceDiagnosticsInput | None = None
    control_reuse_statistics: ControlReuseStatistics | None = None
    control_selection_policy_version: str | None = None
    maximum_control_reuse: int = 1
    minimum_independent_control_clusters: int = 1
    minimum_eligible_events_override: int | None = None
    maximum_instrument_share_override: float | None = None

    def __post_init__(self) -> None:
        if not self.hypothesis_id.strip() or not self.hypothesis_version.strip():
            raise ValueError("hypothesis identity must not be empty")
        if not self.dataset_fingerprint.strip():
            raise ValueError("dataset_fingerprint must not be empty")
        if self.expected_eligible_events < 0:
            raise ValueError("expected_eligible_events must not be negative")
        if (
            self.total_available_observations is not None
            and self.total_available_observations <= 0
        ):
            raise ValueError("total_available_observations must be positive")
        if (
            self.total_available_observations is not None
            and self.expected_eligible_events > self.total_available_observations
        ):
            raise ValueError("eligible events cannot exceed available observations")
        event_ids = tuple(group.event.point_id for group in self.groups)
        if len(event_ids) != len(set(event_ids)):
            raise ValueError("matched event ids must be unique")
        if set(event_ids) & set(self.unmatched_event_ids):
            raise ValueError("an event cannot be both matched and unmatched")
        if len(self.groups) + len(self.unmatched_event_ids) != (
            self.expected_eligible_events
        ):
            raise ValueError(
                "matched and unmatched events must account for every eligible event"
            )
        if (
            self.diagnostics_input is not None
            and len(self.groups) > self.diagnostics_input.eligible_event_count
        ):
            raise ValueError("diagnostic eligible events cannot be fewer than groups")
        if self.minimum_independent_control_clusters <= 0:
            raise ValueError("minimum_independent_control_clusters must be positive")
        if self.maximum_control_reuse <= 0:
            raise ValueError("maximum_control_reuse must be positive")
        if (
            self.minimum_eligible_events_override is not None
            and self.minimum_eligible_events_override <= 0
        ):
            raise ValueError("minimum eligible events override must be positive")
        if (
            self.maximum_instrument_share_override is not None
            and not 0.0 < self.maximum_instrument_share_override <= 1.0
        ):
            raise ValueError("maximum instrument share override must be in (0, 1]")
        if (
            self.control_selection_policy_version is not None
            and not self.control_selection_policy_version.strip()
        ):
            raise ValueError("control_selection_policy_version must not be empty")
        actual_reuse = _control_reuse_statistics(self.groups)
        if actual_reuse.maximum_reuse > self.maximum_control_reuse:
            raise ValueError("control reuse exceeds the configured request limit")
        if actual_reuse.maximum_reuse > 1 and self.control_reuse_statistics is None:
            raise ValueError("reused controls require auditable statistics")
        if (
            self.control_reuse_statistics is not None
            and self.control_reuse_statistics != actual_reuse
        ):
            raise ValueError("control reuse statistics do not match groups")
        if (
            self.control_reuse_statistics is not None
            and self.control_selection_policy_version is None
        ):
            raise ValueError("control reuse statistics require a policy version")

    @property
    def test_id(self) -> str:
        return f"{self.hypothesis_id}@{self.hypothesis_version}"


@dataclass(frozen=True)
class EvidenceDiagnosticsInput:
    """Observed data funnel supplied without changing the promotion contract."""

    total_observation_count: int
    available_observation_count: int
    eligible_event_count: int
    reasons_histogram: tuple[EvidenceReasonCount, ...] = ()

    def __post_init__(self) -> None:
        counts = (
            self.total_observation_count,
            self.available_observation_count,
            self.eligible_event_count,
        )
        if any(value < 0 for value in counts):
            raise ValueError("evidence diagnostic input counts must be non-negative")
        if self.available_observation_count > self.total_observation_count:
            raise ValueError("available observations cannot exceed total observations")
        if self.eligible_event_count > self.available_observation_count:
            raise ValueError("eligible events cannot exceed available observations")
        reason_codes = tuple(item.reason_code for item in self.reasons_histogram)
        if len(reason_codes) != len(set(reason_codes)):
            raise ValueError("evidence diagnostic input reasons must be unique")


@dataclass(frozen=True)
class EvidenceGatePolicy:
    minimum_trading_days: int = 30
    minimum_eligible_events: int = 300
    controls_per_event: int = 5
    bootstrap_samples: int = 2_000
    bootstrap_seed: int = 17
    false_discovery_rate: float = 0.05
    required_positive_stability_blocks: int = 4
    maximum_instrument_share: float = 0.50
    # Minimum share of triggered events that remains on common support after
    # every event has received the full matched-control set.  Signal prevalence
    # is reported separately and must not invalidate a scientifically sound
    # rare-event study.
    minimum_common_support_coverage: float = 0.10

    def __post_init__(self) -> None:
        if self.minimum_trading_days <= 0 or self.minimum_eligible_events <= 0:
            raise ValueError("minimum sample gates must be positive")
        if self.controls_per_event <= 0 or self.bootstrap_samples <= 0:
            raise ValueError("control and bootstrap counts must be positive")
        if not 0.0 < self.false_discovery_rate < 1.0:
            raise ValueError("false_discovery_rate must be between zero and one")
        if not 0.0 < self.maximum_instrument_share < 1.0:
            raise ValueError("maximum_instrument_share must be between zero and one")
        if not 0.0 < self.minimum_common_support_coverage <= 1.0:
            raise ValueError(
                "minimum_common_support_coverage must be in (0, 1]"
            )


class AssessEvidencePortfolio:
    """Assess a multiple-testing family and retain every result, including failures."""

    def __init__(self, policy: EvidenceGatePolicy | None = None) -> None:
        self._policy = EvidenceGatePolicy() if policy is None else policy

    def execute(
        self, requests: Sequence[EvidenceRequest]
    ) -> tuple[EvidenceBundle, ...]:
        if len({request.test_id for request in requests}) != len(requests):
            raise ValueError(
                "hypothesis id/version pairs must be unique in a portfolio"
            )
        preliminary = [self._calculate(request) for request in requests]
        p_values = {
            request.test_id: bundle.raw_p_value
            for request, bundle in zip(requests, preliminary, strict=True)
            if bundle.raw_p_value is not None
        }
        adjusted = {
            item.test_id: item
            for item in benjamini_hochberg(
                p_values,
                false_discovery_rate=self._policy.false_discovery_rate,
            )
        }
        completed: list[EvidenceBundle] = []
        for request, bundle in zip(requests, preliminary, strict=True):
            test = adjusted.get(request.test_id)
            if test is None:
                completed.append(bundle)
                continue
            with_fdr = replace(
                bundle,
                adjusted_q_value=test.q_value,
                fdr_significant=test.significant,
            )
            completed.append(self._decide(with_fdr))
        return tuple(completed)

    def _calculate(self, request: EvidenceRequest) -> EvidenceBundle:
        groups = request.groups
        matched_event_count = len(groups)
        trading_days = {group.event.trading_day for group in groups}
        cost_versions = {group.event.cost_model_version for group in groups}
        bad_control_count = any(
            len(group.controls) != self._policy.controls_per_event for group in groups
        )
        reasons: list[str] = []
        minimum_eligible_events = (
            request.minimum_eligible_events_override
            or self._policy.minimum_eligible_events
        )
        if matched_event_count < minimum_eligible_events:
            reasons.append("minimum_eligible_events_not_met")
        if (
            request.expected_eligible_events
            and matched_event_count / request.expected_eligible_events
            < self._policy.minimum_common_support_coverage
        ):
            reasons.append("minimum_coverage_not_met")
        if len(trading_days) < self._policy.minimum_trading_days:
            reasons.append("minimum_trading_days_not_met")
        if bad_control_count:
            reasons.append("controls_per_event_not_met")
        if len(cost_versions) != 1 or not all(cost_versions):
            reasons.append("versioned_cost_model_required")
        if any(
            point.partition is not DatasetPartition.HOLDOUT
            for group in groups
            for point in (group.event, *group.controls)
        ):
            reasons.append("independent_holdout_required")
        reuse_statistics = (
            request.control_reuse_statistics
            or _control_reuse_statistics(groups)
        )
        if (
            reuse_statistics.independent_clusters
            < request.minimum_independent_control_clusters
        ):
            reasons.append("minimum_independent_control_clusters_not_met")

        empty_stability = StabilityAssessment(
            blocks=(),
            required_positive_blocks=self._policy.required_positive_stability_blocks,
            positive_blocks=0,
            assessed=False,
            stable=False,
        )
        concentrations = _instrument_concentrations(groups)
        maximum_share = max((item.share for item in concentrations), default=None)
        maximum_instrument_share = (
            request.maximum_instrument_share_override
            or self._policy.maximum_instrument_share
        )
        if (
            maximum_share is not None
            and maximum_share > maximum_instrument_share
        ):
            reasons.append("single_instrument_concentration_exceeded")

        primary = _calculate_descriptive_primary_effect(
            request,
            groups,
            policy=self._policy,
            empty_stability=empty_stability,
        )
        blocked = bool(reasons or not groups)
        reason_codes = tuple(
            dict.fromkeys(reasons or (["no_matched_events"] if not groups else []))
        )
        diagnostics = _evidence_diagnostics_v2(
            request,
            matched_event_count=matched_event_count,
            reason_codes=reason_codes,
            primary=primary,
            descriptive_only=blocked,
        )

        if blocked:
            return EvidenceBundle(
                evidence_id=_evidence_id(request),
                hypothesis_id=request.hypothesis_id,
                hypothesis_version=request.hypothesis_version,
                dataset_fingerprint=request.dataset_fingerprint,
                decision=EvidenceDecision.BLOCKED_BY_DATA,
                reason_codes=reason_codes,
                trading_days=len(trading_days),
                eligible_events=request.expected_eligible_events,
                matched_events=len(groups),
                matched_controls=sum(len(group.controls) for group in groups),
                cost_model_version=next(iter(cost_versions), None),
                event_mean_net_bps=None,
                control_mean_net_bps=None,
                mean_lift_bps=None,
                lift_interval=None,
                positive_rate_interval=None,
                raw_p_value=None,
                adjusted_q_value=None,
                fdr_significant=False,
                stability=empty_stability,
                instrument_concentration=concentrations,
                maximum_instrument_share=maximum_share,
                diagnostics_v2=diagnostics,
            )

        if primary is None:  # pragma: no cover - complete groups guarantee statistics
            raise RuntimeError("promotion-eligible evidence lacks primary statistics")
        return EvidenceBundle(
            evidence_id=_evidence_id(request),
            hypothesis_id=request.hypothesis_id,
            hypothesis_version=request.hypothesis_version,
            dataset_fingerprint=request.dataset_fingerprint,
            decision=EvidenceDecision.INCONCLUSIVE,
            reason_codes=(),
            trading_days=len(trading_days),
            eligible_events=request.expected_eligible_events,
            matched_events=len(groups),
            matched_controls=sum(len(group.controls) for group in groups),
            cost_model_version=next(iter(cost_versions)),
            event_mean_net_bps=primary.event_mean_net_bps,
            control_mean_net_bps=primary.control_mean_net_bps,
            mean_lift_bps=primary.mean_lift,
            lift_interval=primary.lift_interval,
            positive_rate_interval=primary.positive_rate_interval,
            raw_p_value=primary.p_value,
            adjusted_q_value=None,
            fdr_significant=False,
            stability=primary.stability,
            instrument_concentration=concentrations,
            maximum_instrument_share=maximum_share,
            diagnostics_v2=diagnostics,
        )

    @staticmethod
    def _decide(bundle: EvidenceBundle) -> EvidenceBundle:
        interval = bundle.lift_interval
        if interval is None:
            return bundle
        if interval.upper <= 0.0 or (
            bundle.stability.assessed and bundle.stability.positive_blocks <= 1
        ):
            return _with_decision(
                bundle,
                EvidenceDecision.REJECTED,
                ("effect_rejected_on_holdout",),
            )
        reasons: list[str] = []
        if interval.lower <= 0.0:
            reasons.append("positive_lower_confidence_bound_not_met")
        if not bundle.fdr_significant:
            reasons.append("multiple_testing_gate_not_met")
        if not bundle.stability.assessed or not bundle.stability.stable:
            reasons.append("five_block_stability_not_met")
        if reasons:
            return _with_decision(
                bundle,
                EvidenceDecision.INCONCLUSIVE,
                tuple(reasons),
            )
        return _with_decision(bundle, EvidenceDecision.PASSED, ())


@dataclass(frozen=True)
class _DescriptivePrimaryEffect:
    event_mean_net_bps: float
    control_mean_net_bps: float
    mean_lift: float
    lift_interval: ConfidenceInterval
    positive_rate_interval: ConfidenceInterval
    p_value: float
    stability: StabilityAssessment


def _calculate_descriptive_primary_effect(
    request: EvidenceRequest,
    groups: Sequence[MatchedControlGroup],
    *,
    policy: EvidenceGatePolicy,
    empty_stability: StabilityAssessment,
) -> _DescriptivePrimaryEffect | None:
    analyzable = tuple(group for group in groups if group.controls)
    if not analyzable:
        return None
    lifts_by_day: dict[date, list[float]] = defaultdict(list)
    for group in analyzable:
        lifts_by_day[group.event.trading_day].append(group.lift_bps)
    lifts = tuple(group.lift_bps for group in analyzable)
    seed = policy.bootstrap_seed + int(
        sha256(request.test_id.encode("utf-8")).hexdigest()[:8], 16
    )
    if (
        request.control_reuse_statistics is not None
        and request.control_reuse_statistics.maximum_reuse > 1
    ):
        dependency_clusters = control_dependency_clusters(analyzable)
        lifts_by_cluster = {
            f"cluster-{index:06d}": tuple(group.lift_bps for group in cluster)
            for index, cluster in enumerate(dependency_clusters)
        }
        lift_interval = control_cluster_bootstrap_interval(
            lifts_by_cluster,
            samples=policy.bootstrap_samples,
            seed=seed,
        )
        independent_lifts = tuple(
            sum(values) / len(values) for values in lifts_by_cluster.values()
        )
    else:
        lift_interval = day_block_bootstrap_interval(
            lifts_by_day,
            samples=policy.bootstrap_samples,
            seed=seed,
        )
        independent_lifts = lifts
    positives = sum(value > 0.0 for value in independent_lifts)
    stability = (
        five_block_stability(
            lifts_by_day,
            required_positive_blocks=policy.required_positive_stability_blocks,
        )
        if lifts_by_day
        else empty_stability
    )
    return _DescriptivePrimaryEffect(
        event_mean_net_bps=sum(group.event.net_effect_bps for group in analyzable)
        / len(analyzable),
        control_mean_net_bps=sum(group.control_mean_bps for group in analyzable)
        / len(analyzable),
        mean_lift=sum(lifts) / len(lifts),
        lift_interval=lift_interval,
        positive_rate_interval=wilson_interval(
            positives,
            len(independent_lifts),
        ),
        p_value=one_sided_sign_test_p_value(
            positives,
            len(independent_lifts),
        ),
        stability=stability,
    )


def _evidence_diagnostics_v2(
    request: EvidenceRequest,
    *,
    matched_event_count: int,
    reason_codes: Sequence[str],
    primary: _DescriptivePrimaryEffect | None,
    descriptive_only: bool,
) -> EvidenceDiagnosticsV2:
    supplied = request.diagnostics_input
    eligible = (
        supplied.eligible_event_count
        if supplied is not None
        else request.expected_eligible_events
    )
    available = (
        supplied.available_observation_count
        if supplied is not None
        else request.total_available_observations
    )
    total = supplied.total_observation_count if supplied is not None else None
    histogram = Counter()
    if supplied is not None:
        histogram.update(
            {item.reason_code: item.count for item in supplied.reasons_histogram}
        )
    if request.unmatched_event_ids:
        histogram["matched_controls_unavailable"] += len(request.unmatched_event_ids)
    histogram.update(reason_codes)
    return EvidenceDiagnosticsV2(
        version="evidence-diagnostics-v2",
        event_prevalence=_ratio(eligible, available),
        eligible_event_count=eligible,
        matched_event_count=matched_event_count,
        match_coverage=_ratio(matched_event_count, eligible),
        data_coverage=_ratio(available, total),
        reasons_histogram=tuple(
            EvidenceReasonCount(reason_code=reason_code, count=count)
            for reason_code, count in sorted(histogram.items())
            if count > 0
        ),
        primary_effect_estimate=(primary.mean_lift if primary is not None else None),
        primary_effect_interval=(
            primary.lift_interval if primary is not None else None
        ),
        primary_p_value=(primary.p_value if primary is not None else None),
        descriptive_only=descriptive_only,
    )


def _ratio(numerator: int | None, denominator: int | None) -> float | None:
    if numerator is None or denominator is None or denominator == 0:
        return None
    return numerator / denominator


def _with_decision(
    bundle: EvidenceBundle,
    decision: EvidenceDecision,
    reason_codes: tuple[str, ...],
) -> EvidenceBundle:
    diagnostics = bundle.diagnostics_v2
    if diagnostics is not None and reason_codes:
        histogram = Counter(
            {item.reason_code: item.count for item in diagnostics.reasons_histogram}
        )
        histogram.update(reason_codes)
        diagnostics = replace(
            diagnostics,
            reasons_histogram=tuple(
                EvidenceReasonCount(reason_code=reason_code, count=count)
                for reason_code, count in sorted(histogram.items())
            ),
        )
    return replace(
        bundle,
        decision=decision,
        reason_codes=reason_codes,
        diagnostics_v2=diagnostics,
    )


def _stable_tie_break(event_id: str, candidate_id: str) -> str:
    return sha256(f"{event_id}\0{candidate_id}".encode()).hexdigest()


def _instrument_concentrations(
    groups: Sequence[MatchedControlGroup],
) -> tuple[InstrumentConcentration, ...]:
    counts = Counter(group.event.instrument_id for group in groups)
    total = sum(counts.values())
    if total == 0:
        return ()
    return tuple(
        InstrumentConcentration(
            instrument_id=instrument_id,
            event_count=count,
            share=count / total,
        )
        for instrument_id, count in sorted(counts.items())
    )


def _control_reuse_statistics(
    groups: Sequence[MatchedControlGroup],
) -> ControlReuseStatistics:
    reuse_counts = Counter(
        control.point_id for group in groups for control in group.controls
    )
    assignments = sum(reuse_counts.values())
    return ControlReuseStatistics(
        distinct_controls=len(reuse_counts),
        maximum_reuse=max(reuse_counts.values(), default=0),
        mean_reuse=(assignments / len(reuse_counts) if reuse_counts else 0.0),
        independent_clusters=len(control_dependency_clusters(groups)),
    )


def _evidence_id(request: EvidenceRequest) -> str:
    payload = {
        "hypothesis_id": request.hypothesis_id,
        "hypothesis_version": request.hypothesis_version,
        "dataset_fingerprint": request.dataset_fingerprint,
        "event_ids": tuple(group.event.point_id for group in request.groups),
        "control_ids": tuple(
            tuple(control.point_id for control in group.controls)
            for group in request.groups
        ),
        "control_selection_policy_version": (request.control_selection_policy_version),
        "maximum_control_reuse": request.maximum_control_reuse,
        "minimum_eligible_events_override": (
            request.minimum_eligible_events_override
        ),
        "maximum_instrument_share_override": (
            request.maximum_instrument_share_override
        ),
        "control_reuse_statistics": (
            {
                "distinct_controls": (
                    request.control_reuse_statistics.distinct_controls
                ),
                "maximum_reuse": (request.control_reuse_statistics.maximum_reuse),
                "mean_reuse": request.control_reuse_statistics.mean_reuse,
                "independent_clusters": (
                    request.control_reuse_statistics.independent_clusters
                ),
            }
            if request.control_reuse_statistics is not None
            else None
        ),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return f"sha256:{sha256(encoded).hexdigest()}"
