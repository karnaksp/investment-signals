from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

from tinvest_signal_engine.adapters.delivery_recovery import (
    QueuedDeliveryRecoveryAdapter,
)
from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.legacy_detection import LegacyDetectionAdapter
from tinvest_signal_engine.adapters.tinvest_bond_convergence import (
    estimate_weekday_sessions,
)
from tinvest_signal_engine.application.bond_convergence import ScanBondConvergence
from tinvest_signal_engine.application.delivery_recovery import DeliveryRecoveryGuard
from tinvest_signal_engine.config import DetectorSettings, RuntimeSettings
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.domain.bond_convergence import (
    BOND_CONVERGENCE_EVENT_TYPE,
    BOND_CONVERGENCE_SIGNAL_TYPE,
    BondConvergenceSnapshot,
    bond_convergence_freshness,
    evaluate_bond_convergence,
)
from tinvest_signal_engine.domain.delivery_recovery import DeliveryFreshnessPolicy
from tinvest_signal_engine.domain.reliable_processing import DeliveryTask
from tinvest_signal_engine.models import NormalizedEvent
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery
from tinvest_signal_engine.signal_locale import build_telegram_html
from tinvest_signal_engine.signal_quality import compute_signal_quality
from tinvest_signal_engine.sinks import _should_attach_signal_keyboard
from tinvest_signal_engine.terminal_links import t_invest_instrument_url


def _snapshot(**overrides: object) -> BondConvergenceSnapshot:
    values: dict[str, object] = {
        "instrument_id": "bond-uid",
        "ticker": "RU000A",
        "class_code": "TQOB",
        "alias": "Тестовая облигация",
        "figi": "BBGTEST",
        "uid": "bond-uid",
        "lot": 1,
        "source_time": datetime(2026, 7, 17, tzinfo=UTC),
        "maturity_date": date(2026, 10, 15),
        "clean_price": Decimal("96.5"),
        "sessions_to_maturity": 60,
        "currency": "rub",
        "country_of_risk": "RU",
        "risk_level": "moderate",
        "amortization": False,
        "subordinated": False,
        "perpetual": False,
        "api_trade_available": True,
        "buy_available": True,
        "sell_available": True,
    }
    values.update(overrides)
    return BondConvergenceSnapshot(**values)  # type: ignore[arg-type]


def test_domain_selects_direction_towards_par() -> None:
    below = evaluate_bond_convergence(_snapshot(clean_price=Decimal("96.5")))
    above = evaluate_bond_convergence(_snapshot(clean_price=Decimal("103.5")))

    assert below.eligible
    assert below.direction == "up"
    assert above.eligible
    assert above.direction == "down"
    assert below.expected_net_distance_bps > 0


def test_future_session_estimate_skips_weekends() -> None:
    assert estimate_weekday_sessions(
        after_date=date(2026, 7, 17),
        maturity_date=date(2026, 7, 20),
    ) == 1


def test_domain_rejects_noncomparable_bond() -> None:
    decision = evaluate_bond_convergence(_snapshot(amortization=True))

    assert not decision.eligible
    assert decision.reason == "amortizing_bond"


def test_application_publishes_only_eligible_snapshots() -> None:
    accepted = _snapshot()
    rejected = _snapshot(uid="other", instrument_id="other", risk_level="high")

    class Source:
        def load_snapshots(self):
            return (accepted, rejected)

    class Publisher:
        def __init__(self) -> None:
            self.published: list[BondConvergenceSnapshot] = []

        def publish(self, snapshot: BondConvergenceSnapshot) -> None:
            self.published.append(snapshot)

    publisher = Publisher()
    receipt = ScanBondConvergence(source=Source(), publisher=publisher).execute()

    assert receipt.inspected == 2
    assert receipt.published == 1
    assert publisher.published == [accepted]


def test_detector_builds_explainable_signal_with_historical_evidence() -> None:
    snapshot = _snapshot()
    detector = SignalDetector(
        DetectorSettings(alert_cooldown_seconds=0),
        expectation_catalog_version="1.0.0",
        detector_config_version="detector-v1",
        delivery_config_version="delivery-v1",
        cost_model_version="cost-v1",
    )
    event = NormalizedEvent(
        event_id="7d2f64cc-e6e2-5d9d-8867-f50e6f00c001",
        event_type="bond_convergence_observation",
        instrument_id=snapshot.instrument_id,
        ticker=snapshot.ticker,
        class_code=snapshot.class_code,
        alias=snapshot.alias,
        figi=snapshot.figi,
        uid=snapshot.uid,
        lot=snapshot.lot,
        source_time=snapshot.source_time,
        received_at=snapshot.source_time,
        payload={
            "maturity_date": snapshot.maturity_date.isoformat(),
            "clean_price": float(snapshot.clean_price),
            "sessions_to_maturity": snapshot.sessions_to_maturity,
            "currency": snapshot.currency,
            "country_of_risk": snapshot.country_of_risk,
            "risk_level": snapshot.risk_level,
            "amortization": snapshot.amortization,
            "subordinated": snapshot.subordinated,
            "perpetual": snapshot.perpetual,
            "api_trade_available": snapshot.api_trade_available,
            "buy_available": snapshot.buy_available,
            "sell_available": snapshot.sell_available,
        },
    )

    signal = detector.process(event)[0]

    assert signal.signal_type == "bond_maturity_convergence"
    assert signal.payload["price_direction"] == "up"
    assert signal.payload["historical_success_rate"] > 0.93
    assert signal.payload["outcome_schedule"] == "maturity_only"
    assert signal.provenance_status == "complete"

    quality = compute_signal_quality(signal)
    assert quality["quality_score"] >= 90
    assert quality["quality_tier"] == "high"
    assert quality["quality_factors"]["method"] == (
        "historical_wilson_lower_bound_v1"
    )


def test_bond_convergence_freshness_policy() -> None:
    candle_ts = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
    detected_ts = datetime(2026, 12, 28, 8, 18, tzinfo=UTC)

    fresh = bond_convergence_freshness(
        source_event_at=candle_ts,
        detected_at=detected_ts,
        evaluated_at=detected_ts + timedelta(minutes=5),
    )
    assert fresh.allow_external_delivery is True
    assert fresh.reason_code == "bond_convergence_fresh"

    stale_detected = bond_convergence_freshness(
        source_event_at=candle_ts,
        detected_at=detected_ts,
        evaluated_at=detected_ts + timedelta(hours=7),
    )
    assert stale_detected.allow_external_delivery is False
    assert stale_detected.reason_code == "bond_convergence_stale_or_invalid"

    prev_day_detected = bond_convergence_freshness(
        source_event_at=candle_ts,
        detected_at=datetime(2026, 12, 27, 20, 50, tzinfo=UTC),
        evaluated_at=datetime(2026, 12, 27, 21, 5, tzinfo=UTC),
    )
    assert prev_day_detected.allow_external_delivery is False

    old_candle = bond_convergence_freshness(
        source_event_at=datetime(2026, 12, 10, 0, 0, tzinfo=UTC),
        detected_at=detected_ts,
        evaluated_at=detected_ts + timedelta(minutes=1),
    )
    assert old_candle.allow_external_delivery is False

    future_ts = bond_convergence_freshness(
        source_event_at=candle_ts,
        detected_at=detected_ts + timedelta(minutes=5),
        evaluated_at=detected_ts,
    )
    assert future_ts.allow_external_delivery is False


def test_legacy_detection_adapter_emits_and_delivers_daily_bond_outside_intraday_hours(
    monkeypatch,
) -> None:
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "123456")
    monkeypatch.setenv("MARKET_SIGNAL_START", "07:15")
    monkeypatch.setenv("MARKET_SIGNAL_END", "22:45")
    monkeypatch.setenv("SIGNAL_DELIVERY_MAX_EVENT_AGE_SECONDS", "120")

    settings = RuntimeSettings.from_env()
    now_utc = datetime(2026, 12, 28, 8, 18, tzinfo=UTC)

    class Metrics:
        def __init__(self) -> None:
            self.suppressed: list[tuple[str, str]] = []

        def stale_delivery_suppressed(self, *, reason_code: str, signal_type: str) -> None:
            self.suppressed.append((reason_code, signal_type))

    guard = DeliveryRecoveryGuard(
        policy=DeliveryFreshnessPolicy(maximum_event_age_seconds=120),
        metrics=Metrics(),
        clock=lambda: now_utc,
    )
    adapter = LegacyDetectionAdapter(
        settings,
        delivered_count_since=lambda **_kw: 0,
        delivery_recovery_guard=guard,
    )
    event = {
        "event_id": "7d2f64cc-e6e2-5d9d-8867-f50e6f00c999",
        "event_type": BOND_CONVERGENCE_EVENT_TYPE,
        "instrument_id": "bond-uid-aero",
        "ticker": "RU000A10B3S8",
        "class_code": "TQCB",
        "alias": "Аэрофьюэлз-002Р-04",
        "figi": "BBGAERO",
        "uid": "bond-uid-aero",
        "lot": 1,
        "source_time": "2026-12-27T00:00:00+00:00",
        "received_at": "2026-12-28T08:18:15+00:00",
        "payload": {
            "maturity_date": "2027-03-19",
            "clean_price": 100.6,
            "sessions_to_maturity": 60,
            "session_count_basis": "weekday_estimate",
            "source_event_version": "2",
            "currency": "rub",
            "country_of_risk": "RU",
            "risk_level": "moderate",
            "amortization": False,
            "subordinated": False,
            "perpetual": False,
            "api_trade_available": True,
            "buy_available": True,
            "sell_available": True,
        },
    }
    monkeypatch.setattr(
        "tinvest_signal_engine.detector_core.utc_now",
        lambda: now_utc,
    )
    batch = adapter.detect_batch(event)

    assert len(batch.signals) == 1
    prepared = batch.signals[0]
    assert prepared.signal.signal_type == BOND_CONVERGENCE_SIGNAL_TYPE
    assert prepared.signal.payload["delivery_status"] == "delivered"
    assert prepared.signal.payload["delivery_reason"] == "validated_bond_convergence"
    assert len(prepared.delivery_targets) >= 1


def test_queued_delivery_recovery_allows_fresh_bond_and_rejects_stale() -> None:
    now_utc = datetime(2026, 12, 28, 8, 20, tzinfo=UTC)

    class Metrics:
        def stale_delivery_suppressed(self, *, reason_code: str, signal_type: str) -> None:
            pass

    guard = DeliveryRecoveryGuard(
        policy=DeliveryFreshnessPolicy(maximum_event_age_seconds=120),
        metrics=Metrics(),
        clock=lambda: now_utc,
    )
    adapter = QueuedDeliveryRecoveryAdapter(guard, clock=lambda: now_utc)
    fresh_task = DeliveryTask(
        outbox_id=1,
        signal_id="sig-1",
        destination_type="telegram",
        payload={
            "signal_type": BOND_CONVERGENCE_SIGNAL_TYPE,
            "source_event_at": "2026-12-27T00:00:00+00:00",
            "detected_at": "2026-12-28T08:18:15+00:00",
        },
        attempt_count=1,
    )
    ok = adapter.evaluate(fresh_task)
    assert ok.allow_external_delivery is True
    assert ok.reason_code == "bond_convergence_fresh"

    stale_task = DeliveryTask(
        outbox_id=2,
        signal_id="sig-2",
        destination_type="telegram",
        payload={
            "signal_type": BOND_CONVERGENCE_SIGNAL_TYPE,
            "source_event_at": "2026-12-27T00:00:00+00:00",
            "detected_at": "2026-12-28T01:00:00+00:00",
        },
        attempt_count=1,
    )
    bad = adapter.evaluate(stale_task)
    assert bad.allow_external_delivery is False
    assert bad.reason_code == "bond_convergence_stale_or_invalid"


def test_bond_urls_keyboard_and_telegram_html() -> None:
    assert (
        t_invest_instrument_url(ticker="RU000A10B3S8", class_code="TQCB")
        == "https://www.tbank.ru/invest/bonds/RU000A10B3S8/"
    )
    assert (
        t_invest_instrument_url(ticker="SU26238RMFS4", class_code="TQOB")
        == "https://www.tbank.ru/invest/bonds/SU26238RMFS4/"
    )

    detector = SignalDetector(
        DetectorSettings(alert_cooldown_seconds=0),
        expectation_catalog_version="1.0.0",
        detector_config_version="detector-v1",
        delivery_config_version="delivery-v1",
        cost_model_version="cost-v1",
    )
    event = NormalizedEvent(
        event_id="7d2f64cc-e6e2-5d9d-8867-f50e6f00c002",
        event_type=BOND_CONVERGENCE_EVENT_TYPE,
        instrument_id="bond-uid-aero",
        ticker="RU000A10B3S8",
        class_code="TQCB",
        alias="Аэрофьюэлз-002Р-04",
        figi="BBGAERO",
        uid="bond-uid-aero",
        lot=1,
        source_time=datetime(2026, 12, 27, 0, 0, tzinfo=UTC),
        received_at=datetime(2026, 12, 28, 8, 18, tzinfo=UTC),
        payload={
            "maturity_date": "2027-03-19",
            "clean_price": 100.6,
            "sessions_to_maturity": 60,
            "currency": "rub",
            "country_of_risk": "RU",
            "risk_level": "moderate",
            "amortization": False,
            "subordinated": False,
            "perpetual": False,
            "api_trade_available": True,
            "buy_available": True,
            "sell_available": True,
        },
    )
    raw_signal = detector.process(event)[0]
    assert _should_attach_signal_keyboard(raw_signal, attach_enabled=True) is False

    enriched = enrich_signal_for_delivery(raw_signal, llm_service=False)
    html_text = enriched.payload["telegram_html"]
    assert "Аэрофьюэлз-002Р-04" in html_text
    assert "RU000A10B3S8" in html_text
    assert "/invest/bonds/RU000A10B3S8/" in html_text
    assert "Винрейт" in html_text
    assert "100.60%" in html_text
    assert "2027-03-19" in html_text
    assert "60 торг. сессий" in html_text

    # Also test direct build_telegram_html for up direction
    up_html = build_telegram_html(
        raw_signal.__class__(
            **{
                **raw_signal.__dict__,
                "payload": {
                    **raw_signal.payload,
                    "price_direction": "up",
                    "clean_price": 98.45,
                    "expected_net_distance_bps": 137.4,
                },
            }
        ),
        compute_signal_quality(raw_signal),
        ticker_terminal_url="https://www.tbank.ru/terminal/",
        instrument_page_url="https://www.tbank.ru/invest/bonds/RU000A10B3S8/",
    )
    assert "ЛОНГ К НОМИНАЛУ" in up_html
    assert "98.45%" in up_html


def test_delivery_sender_routes_bond_to_swing_thread_without_notional_block(
    monkeypatch,
) -> None:
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "123456")
    monkeypatch.setenv("TELEGRAM_MESSAGE_THREAD_ID", "100")
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "777")
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("GEMINI_ENABLED", "false")

    settings = RuntimeSettings.from_env()
    now_utc = datetime(2026, 12, 28, 8, 20, tzinfo=UTC)
    sender = ConfiguredDeliverySender(settings, clock=lambda: now_utc)
    fake_sink = MagicMock()
    fake_sink.enabled = True
    fake_sink.chat_id = "123456"
    fake_sink.message_thread_id = 777
    captured_kwargs: dict[str, object] = {}

    def _capture_sink(*, session_alert: bool = False, swing: bool = False):
        captured_kwargs["session_alert"] = session_alert
        captured_kwargs["swing"] = swing
        return fake_sink

    monkeypatch.setattr(sender, "_current_telegram_sink", _capture_sink)
    monkeypatch.setattr(sender, "_is_detector_muted_in_cockpit", lambda _st: False)
    monkeypatch.setattr(
        sender,
        "_check_pre_entry_alignment",
        lambda _s: (_ for _ in ()).throw(AssertionError("should skip alignment for bonds")),
    )
    task = DeliveryTask(
        outbox_id=10,
        signal_id="sig-bond-10",
        destination_type="telegram",
        payload={
            "signal_id": "sig-bond-10",
            "detected_at": "2026-12-28T08:18:15+00:00",
            "instrument_id": "bond-uid-aero",
            "ticker": "RU000A10B3S8",
            "class_code": "TQCB",
            "alias": "Аэрофьюэлз-002Р-04",
            "source_event_type": BOND_CONVERGENCE_EVENT_TYPE,
            "signal_type": BOND_CONVERGENCE_SIGNAL_TYPE,
            "severity": 2,
            "metric_value": 39.6,
            "baseline_value": 81.2,
            "z_score": 0.0,
            "window_seconds": 0,
            "summary": "bond",
            "payload": {
                "maturity_date": "2027-03-19",
                "clean_price": 100.6,
                "sessions_to_maturity": 60,
                "price_direction": "down",
                "expected_net_distance_bps": 39.6,
                "historical_success_rate": 0.9365,
                "historical_wilson_lower_bound": 0.8923,
                "historical_eligible_observations": 189,
                "window_notional": 0.0,
                "risk_level": "moderate",
            },
        },
        attempt_count=1,
    )
    sender.send(task)
    assert captured_kwargs == {"session_alert": False, "swing": True}
    assert fake_sink.send.called
    assert sender._resolve_swing_message_thread_id() == 777
