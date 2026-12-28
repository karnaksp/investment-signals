"""Загрузка YAML и настроек окружения.

Содержит типы для списка инструментов, порогов детектора и единый
:class:`RuntimeSettings`, собираемый из переменных среды для всех сервисов.
"""

from __future__ import annotations

import logging
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.quiet_hours import (
    DEFAULT_QUIET_HOURS_END_MSK,
    DEFAULT_QUIET_HOURS_MIN_BREAKING_IMPACT,
    DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST,
    DEFAULT_QUIET_HOURS_START_MSK,
    QuietHoursPolicy,
    parse_quiet_hours_allowlist,
)
from tinvest_signal_engine.domain.session_open import (
    DEFAULT_KEY_SESSION_IDS,
    SESSION_ALERT_MODES,
    normalize_session_alert_mode,
    parse_key_session_ids,
)

from .domain.detector_overrides_control import (
    DetectorRotationConfig,
    parse_quiet_hour,
    parse_signal_type_csv,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

logger = logging.getLogger(__name__)


_SERVICE_SECRET_NAMES: dict[str, frozenset[str]] = {
    "api": frozenset(
        {
            "ADMIN_API_TOKEN",
            "CLICKHOUSE_PASSWORD",
            "GEMINI_API_KEY",
            "POSTGRES_PASSWORD",
            "REDIS_URL",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID",
            "TELEGRAM_MESSAGE_THREAD_ID",
            "TINVEST_TOKEN",
        }
    ),
    "bond_convergence_emitter": frozenset({"TINVEST_TOKEN"}),
    "candle_cache": frozenset({"TINVEST_TOKEN"}),
    "dagster": frozenset({
        "CLICKHOUSE_PASSWORD",
        "POSTGRES_PASSWORD",
        "TELEGRAM_CHAT_ID",
        "TELEGRAM_MESSAGE_THREAD_ID",
        "TINVEST_TOKEN",
    }),
    "detector": frozenset(
        {
            "ALERT_WEBHOOK_URL",
            "GEMINI_API_KEY",
            "POSTGRES_PASSWORD",
            "REDIS_URL",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID",
            "TELEGRAM_MESSAGE_THREAD_ID",
            "SWING_TELEGRAM_BOT_TOKEN",
            "SWING_TELEGRAM_CHAT_ID",
            "SWING_TELEGRAM_MESSAGE_THREAD_ID",
        }
    ),
    "channel_performance": frozenset(
        {
            "CLICKHOUSE_PASSWORD",
            "POSTGRES_PASSWORD",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID",
            "TELEGRAM_MESSAGE_THREAD_ID",
        }
    ),
    "premarket_briefing": frozenset(
        {
            "GEMINI_API_KEY",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID",
            "TELEGRAM_MESSAGE_THREAD_ID",
        }
    ),
    "delivery_worker": frozenset(
        {
            "ALERT_WEBHOOK_URL",
            "CLICKHOUSE_PASSWORD",
            "SESSION_ALERT_TELEGRAM_BOT_TOKEN",
            "SESSION_ALERT_TELEGRAM_CHAT_ID",
            "SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID",
            "SWING_TELEGRAM_BOT_TOKEN",
            "SWING_TELEGRAM_CHAT_ID",
            "SWING_TELEGRAM_MESSAGE_THREAD_ID",
            "TELEGRAM_COMMAND_MESSAGE_THREAD_ID",
            "GEMINI_API_KEY",
            "POSTGRES_PASSWORD",
            "REDIS_URL",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID",
            "TELEGRAM_MESSAGE_THREAD_ID",
        }
    ),
    "ingestor": frozenset({"TINVEST_TOKEN"}),
    "historical_candle_import": frozenset({"CLICKHOUSE_PASSWORD"}),
    "local_notifier": frozenset(),
    "market_unary_emitter": frozenset({"TINVEST_TOKEN"}),
    "migration": frozenset({"CLICKHOUSE_PASSWORD", "POSTGRES_PASSWORD"}),
    "observation_worker": frozenset({"CLICKHOUSE_PASSWORD", "POSTGRES_PASSWORD"}),
    "reference_tick_writer": frozenset({"CLICKHOUSE_PASSWORD"}),
    "session_open_worker": frozenset({
        "POSTGRES_PASSWORD", "TELEGRAM_CHAT_ID", "TELEGRAM_MESSAGE_THREAD_ID",
        "SESSION_ALERT_TELEGRAM_CHAT_ID", "SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID",
    }),
    "scientific_candle_writer": frozenset({"CLICKHOUSE_PASSWORD"}),
    "signal_outcome_worker": frozenset({"CLICKHOUSE_PASSWORD", "POSTGRES_PASSWORD"}),
    "threshold_cron": frozenset({"TINVEST_TOKEN"}),
}


def load_secret(
    name: str,
    *,
    default: str | None = None,
    service_name: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> str | None:
    """Load one secret from ``NAME`` or Docker-style ``NAME_FILE``.

    When ``service_name`` is supplied, secrets outside that service's explicit
    allowlist are ignored. This keeps one service from accidentally consuming
    credentials intended for another service.
    """
    env = os.environ if environ is None else environ
    if service_name is not None:
        allowed = _SERVICE_SECRET_NAMES.get(service_name)
        if allowed is None:
            raise ValueError(f"Unknown service name: {service_name!r}")
        if name not in allowed:
            return default

    direct = env.get(name)
    file_value = env.get(f"{name}_FILE")
    if direct and file_value:
        raise ValueError(f"Set only one of {name} and {name}_FILE")
    if file_value:
        path = Path(file_value).expanduser()
        value = path.read_text(encoding="utf-8").rstrip("\r\n")
        if "\x00" in value:
            raise ValueError(f"Secret file for {name} contains a NUL byte")
        return value
    if direct is not None:
        return direct
    return default


def _read_yaml(path: Path) -> dict[str, Any]:
    import yaml

    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping in {path}")
    return data


def load_detector_rotation_config() -> DetectorRotationConfig:
    """Read non-secret detector rotation and quiet-hours env flags without loading secrets."""
    return DetectorRotationConfig(
        force_shadow_types=parse_signal_type_csv(
            os.getenv("SIGNAL_DELIVERY_FORCE_SHADOW_TYPES", "")
        ),
        promote_shadow_types=parse_signal_type_csv(
            os.getenv("SIGNAL_DELIVERY_PROMOTE_SHADOW_TYPES", "")
        ),
        quiet_hours_blocked_types=parse_signal_type_csv(
            os.getenv("SIGNAL_DELIVERY_QUIET_HOURS_BLOCKED_TYPES", "")
        ),
        quiet_hours_msk_start=parse_quiet_hour(
            os.getenv("SIGNAL_DELIVERY_QUIET_HOURS_MSK_START"),
            0,
        ),
        quiet_hours_msk_end=parse_quiet_hour(
            os.getenv("SIGNAL_DELIVERY_QUIET_HOURS_MSK_END"),
            7,
        ),
    )


def _env_bool(name: str, *, default: bool = False) -> bool:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    return raw_value.strip().lower() in {"1", "true", "yes", "y", "on"}


def is_signal_feedback_buttons_enabled(*, default: bool = False) -> bool:
    """Return True when the 1-tap signal feedback button row (H-002) is enabled."""
    return _env_bool("SIGNAL_FEEDBACK_BUTTONS_ENABLED", default=default)


def _parse_quiet_hours_int(
    env: Mapping[str, str],
    name: str,
    default: int,
) -> int:
    raw = (env.get(name) or "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning(
            "Invalid integer for %s=%r; falling back to default %d",
            name,
            raw,
            default,
        )
        return default


def load_quiet_hours_policy_from_env(
    environ: Mapping[str, str] | None = None,
) -> QuietHoursPolicy:
    """Load night quiet-hours notification settings from environment variables."""
    env = os.environ if environ is None else environ
    raw_enabled = env.get("QUIET_HOURS_ENABLED")
    enabled = (
        raw_enabled.strip().lower() in {"1", "true", "yes", "y", "on"}
        if raw_enabled is not None
        else False
    )
    start_hour = _parse_quiet_hours_int(
        env, "QUIET_HOURS_START_MSK", DEFAULT_QUIET_HOURS_START_MSK
    )
    end_hour = _parse_quiet_hours_int(
        env, "QUIET_HOURS_END_MSK", DEFAULT_QUIET_HOURS_END_MSK
    )
    min_impact = _parse_quiet_hours_int(
        env,
        "QUIET_HOURS_MIN_BREAKING_IMPACT",
        DEFAULT_QUIET_HOURS_MIN_BREAKING_IMPACT,
    )
    allowlist = parse_quiet_hours_allowlist(env.get("QUIET_HOURS_SOUND_ALLOWLIST"))
    return QuietHoursPolicy(
        enabled=enabled,
        start_hour_msk=start_hour,
        end_hour_msk=end_hour,
        sound_allowlist=allowlist,
        min_breaking_impact_for_sound=min_impact,
    )


def _env_optional_int(name: str) -> int | None:
    raw_value = os.getenv(name)
    if raw_value is None:
        return None
    value = raw_value.strip()
    return int(value) if value else None


def _env_optional_path(name: str) -> Path | None:
    value = (os.getenv(name) or "").strip()
    return Path(value).expanduser() if value else None


def _secret_optional_int(name: str, *, service_name: str | None = None) -> int | None:
    raw_value = load_secret(name, service_name=service_name)
    if raw_value is None:
        return None
    value = raw_value.strip()
    return int(value) if value else None


def _parse_admin_ip_allowlist(raw: str) -> frozenset[str] | None:
    parts = tuple(p.strip() for p in (raw or "").split(",") if p.strip())
    return frozenset(parts) if parts else None


def _runtime_proto_dir() -> Path:
    env = (os.getenv("PROTO_DIR") or "").strip()
    if env:
        return Path(env).expanduser().resolve()
    return (Path(__file__).resolve().parent.parent.parent / "proto").resolve()


@dataclass(frozen=True)
class InstrumentSubscriptionConfig:
    ticker: str
    class_code: str
    alias: str
    trades: bool = True
    last_price: bool = True
    info: bool = True
    order_book_depth: int | None = 10
    candles: bool = False
    candle_interval: str = "1m"

    @property
    def instrument_id(self) -> str:
        return f"{self.ticker}_{self.class_code}"


@dataclass(frozen=True)
class LoadedDetectorConfig:
    """Базовые настройки детектора и переопределения по instrument_id."""

    default: DetectorSettings
    per_instrument: dict[str, DetectorSettings]
    lead_lag_pairs: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class DetectorSettings:
    sample_every_seconds: int = 5
    min_baseline_points: int = 12
    baseline_points: int = 120
    trade_window_seconds: int = 60
    price_window_seconds: int = 90
    orderbook_window_seconds: int = 120
    baseline_volatility_window_seconds: int = 180
    alert_cooldown_seconds: int = 120
    volume_zscore_threshold: float = 4.0
    trade_count_zscore_threshold: float = 4.0
    price_return_zscore_threshold: float = 3.5
    spread_zscore_threshold: float = 3.0
    imbalance_zscore_threshold: float = 3.0
    imbalance_absolute_threshold: float = 0.65
    price_move_absolute_threshold_bps: float = 0.0
    combo_enabled: bool = False
    combo_freshness_seconds: int = 15
    combo_min_score: int = 6
    combo_alert_cooldown_seconds: int = 180
    combo_spread_points: int = 1
    combo_imbalance_points: int = 1
    combo_tick_rate_points: int = 2
    combo_delta_points: int = 2
    combo_imbalance_long_threshold: float = 0.80
    combo_imbalance_short_threshold: float = 0.20
    combo_delta_min_abs_qty: float = 1.0
    spoofing_enabled: bool = False
    spoofing_wall_ratio: float = 2.5
    spoofing_qty_drop_ratio: float = 0.55
    spoofing_max_mid_move_bps: float = 3.0
    spoofing_max_gap_seconds: float = 2.0
    spoofing_min_wall_qty: float = 500.0
    spoofing_lookback_seconds: float = 5.0
    order_book_depth_levels: int = 5
    obi_dynamics_enabled: bool = False
    obi_delta_absolute_threshold: float = 0.12
    obi_delta_zscore_threshold: float = 2.5
    trade_burst_enabled: bool = False
    trade_burst_window_ms: int = 100
    trade_burst_min_trades: int = 50
    trade_burst_min_abs_qty: float = 5.0
    confirmed_impulse_enabled: bool = False
    confirmed_impulse_freshness_seconds: int = 60
    confirmed_impulse_min_move_bps: float = 10.0
    confirmed_impulse_min_abs_delta_qty: float = 1.0
    liquidity_vacuum_enabled: bool = False
    liquidity_vacuum_lookback_seconds: int = 60
    liquidity_vacuum_min_depth_drop_ratio: float = 0.45
    liquidity_vacuum_min_spread_zscore: float = 2.5
    liquidity_vacuum_min_reference_qty: float = 1.0
    lead_lag_enabled: bool = False
    lead_lag_window_seconds: int = 30
    lead_lag_leader_move_bps: float = 8.0
    lead_lag_follower_max_bps: float = 2.0
    # Дополнительно к z-score: |metric−baseline|/|baseline|, если |baseline|≥1e-9.
    # 0 = выключено. Снижает ложные срабатывания при «крошечном» std вокруг плоской базы.
    min_relative_metric_excursion: float = 0.0
    # Расстояние mid до ближайшего limit_up/limit_down (bps); 0 = не сигналить.
    limit_band_warning_bps: float = 0.0
    # Сигнал при is_consistent=false в снимке стакана из стрима.
    signal_orderbook_inconsistent: bool = False
    # z-score по истории открытого интереса (событие open_interest); 0 = выключено.
    open_interest_zscore_threshold: float = 0.0
    open_interest_min_price_move_bps: float = 5.0
    # z-score по диапазону свечи (high−low)/open в bps; 0 = выключено.
    candle_range_zscore_threshold: float = 0.0
    # Сигналить смену limit_order_available / market_order_available в trading_status.
    track_market_access_flags: bool = True
    # Добавлять в payload сигнала последний unary-снимок (market_values / tech_analysis), если есть.
    attach_unary_context_to_signals: bool = True
    # Паттерн 5m накопление -> ложный пробой вверх -> резкий слив вниз (шорт).
    bull_trap_enabled: bool = False
    bull_trap_allowed_classes: tuple[str, ...] = ("SPBFUT",)
    bull_trap_bar_seconds: int = 300
    bull_trap_cooldown_seconds: int = 1800
    bull_trap_min_consolidation_bars: int = 12
    bull_trap_max_consolidation_bars: int = 28
    bull_trap_max_breakout_bars: int = 5
    bull_trap_min_bar_trades: int = 1
    bull_trap_max_box_atr_multiple: float = 5.5
    bull_trap_max_efficiency_ratio: float = 0.36
    bull_trap_min_breakout_bps: float = 6.0
    bull_trap_min_flush_drop_bps: float = 18.0
    bull_trap_min_flush_atr_multiple: float = 1.8
    bull_trap_max_flush_atr_multiple: float = 5.2
    bull_trap_min_reentry_box_fraction: float = 0.25
    bull_trap_min_flush_volume_ratio: float = 1.35
    # Пакет из 5 дополнительных 5m-паттернов микроструктуры и прайс-экшена (SPBFUT).
    bear_trap_enabled: bool = False
    absorption_pinbar_enabled: bool = False
    absorption_pinbar_min_stretch_bps: float = 30.0
    absorption_pinbar_min_volume_ratio: float = 2.0
    absorption_pinbar_min_wick_ratio: float = 0.50
    ib_sweep_enabled: bool = False
    ib_sweep_min_ib_bars: int = 8
    ib_sweep_cooldown_seconds: int = 3600
    impulse_shelf_enabled: bool = False
    impulse_shelf_min_impulse_bps: float = 28.0
    oi_squeeze_breakout_enabled: bool = False
    oi_squeeze_min_volume_ratio: float = 1.75
    oi_squeeze_min_abs_delta_share: float = 0.18
    # Волна 2: межрыночный поводырь, Judas Swing США, PDH/PDL, запертый агрессор, FVG-ретест.
    cross_metal_lead_lag_enabled: bool = False
    cross_metal_min_leader_move_bps: float = 20.0
    cross_metal_min_divergence_bps: float = 22.0
    us_judas_swing_enabled: bool = False
    us_judas_min_pre_us_bars: int = 8
    pdh_pdl_sweep_enabled: bool = False
    trapped_aggressor_enabled: bool = False
    fvg_retest_enabled: bool = False
    fvg_min_displacement_body_atr: float = 1.8


@dataclass(frozen=True)
class RuntimeSettings:
    tinvest_token: str
    tinvest_use_sandbox: bool
    tinvest_app_name: str
    kafka_bootstrap_servers: str
    kafka_host_bootstrap_servers: str
    kafka_raw_topic: str
    # Отдельный топик для unary-эмиттера (иначе None → тот же kafka_raw_topic).
    kafka_raw_unary_topic: str | None
    kafka_signal_topic: str
    kafka_consumer_group: str
    kafka_auto_offset_reset: str
    kafka_first_boot_warmup_age_seconds: int
    local_notifier_consumer_group: str
    local_notification_duration_seconds: int
    postgres_host: str
    postgres_port: int
    postgres_database: str
    postgres_username: str
    postgres_password: str
    postgres_table: str
    postgres_startup_timeout_seconds: int
    postgres_startup_check_interval_seconds: int
    api_host: str
    api_port: int
    api_reload: bool
    alert_webhook_url: str | None
    telegram_bot_token: str | None
    telegram_chat_id: str | None
    telegram_message_thread_id: int | None
    log_level: str
    instruments_path: Path
    detector_path: Path
    detector_overrides_path: Path
    config_reload_interval_seconds: int
    ingestor_orderbook_min_interval_ms: int
    ingestor_health_snapshot_path: Path
    ingestor_health_stale_after_seconds: int
    detector_health_snapshot_path: Path | None
    delivery_health_snapshot_path: Path | None
    ingestor_recovery_lookback_minutes: int
    ingestor_candle_recovery_interval_seconds: int
    ingestor_candle_recovery_overlap_minutes: int
    market_schedule_timezone: str
    market_collection_start: str
    market_collection_end: str
    market_signal_start: str
    market_signal_end: str
    threshold_recalc_interval_hours: int
    threshold_lookback_days: int
    threshold_hourly_deviation_multiplier: float
    metrics_listen_port: int | None
    kafka_linger_ms: int
    kafka_batch_bytes: int
    kafka_compression_codec: str
    redis_url: str | None
    redis_alert_flush_interval_seconds: int
    proto_dir: Path
    kafka_raw_value_format: str
    kafka_signal_value_format: str
    schema_registry_url: str | None
    kafka_protobuf_schema_id_raw: int | None
    kafka_protobuf_schema_id_signal: int | None
    admin_api_token: str | None
    signal_accuracy_json_path: Path
    clickhouse_http_url: str | None
    clickhouse_http_username: str | None
    clickhouse_http_password: str | None
    # Не публиковать сигналы с quality_score ниже порога (после enrich). None = выключено.
    signal_min_quality_score: int | None
    # Delivery policy: storage always keeps signals, these fields gate only outbound alerts.
    signal_delivery_enabled: bool
    signal_delivery_min_quality: int
    signal_delivery_min_quality_raw: str | None
    signal_delivery_max_per_hour: int
    signal_delivery_instrument_cooldown_seconds: int
    signal_delivery_type_rules_json: str
    # Minimum rolling turnover required for external delivery. Per-type
    # overrides are hot-reloaded from the runtime policy file.
    signal_delivery_default_min_notional_rub: float
    signal_delivery_notional_policy_path: Path
    # Replayed events remain local evidence but never become realtime alerts
    # after this wall-clock age.
    signal_delivery_max_event_age_seconds: int
    signal_delivery_five_minute_max_event_age_seconds: int
    # Периодический unary-эмиттер → Kafka raw (см. tinvest-market-unary-emitter). 0 = выключено.
    market_unary_poll_seconds: int
    # Один цикл опроса и выход (Dagster / ручной прогон); иначе бесконечный цикл как сервис.
    market_unary_single_shot: bool
    # Режимы через запятую: market_values, tech_analysis (регистр не важен).
    market_unary_modes_csv: str
    market_unary_market_value_types_csv: str
    market_unary_tech_indicator: str
    market_unary_tech_interval: str
    market_unary_tech_type_of_price: str
    market_unary_tech_length: int
    market_unary_tech_window_minutes: int
    market_unary_tech_sleep_ms: int
    market_unary_max_backoff_seconds: int
    market_unary_metrics_listen_port: int | None
    admin_api_rate_limit_per_minute: int
    admin_api_allowed_ips: frozenset[str] | None
    expectation_catalog_version: str | None
    detector_config_version: str | None
    delivery_config_version: str | None
    cost_model_version: str | None
    kafka_raw_dlq_topic: str
    delivery_worker_poll_seconds: float
    delivery_worker_claim_lease_seconds: int
    delivery_worker_max_attempts: int
    delivery_worker_retry_base_seconds: int
    delivery_worker_retry_max_seconds: int
    delivery_worker_metrics_listen_port: int | None
    observation_worker_poll_seconds: float
    observation_worker_claim_lease_seconds: int
    observation_worker_batch_size: int
    observation_worker_clickhouse_timeout_seconds: float
    observation_worker_max_attempts: int
    observation_worker_retry_base_seconds: int
    observation_worker_retry_max_seconds: int
    observation_worker_metrics_listen_port: int | None
    observation_retention_hours: int
    observation_purge_batch_size: int
    processed_event_retention_days: int
    processed_event_purge_interval_seconds: int
    processed_event_purge_batch_size: int
    gemini_api_key: str | None = None
    gemini_enabled: bool = True
    gemini_analyzer_model: str = "gemini-pro-latest"
    gemini_gatekeeper_model: str = "gemini-3.8-flash"
    gemini_timeout_seconds: float = 35.0
    gemini_cooldown_seconds: int = 180
    gemini_min_quality_score: float = 0.65
    gemini_news_rss_urls: str | None = None
    telegram_command_listener_enabled: bool = True
    signal_feedback_buttons_enabled: bool = False
    session_alert_telegram_enabled: bool = False
    session_alert_telegram_bot_token: str | None = None
    session_alert_telegram_chat_id: str | None = None
    session_alert_telegram_message_thread_id: int | None = None
    session_alert_mode: str = "all"
    session_alert_key_sessions: frozenset[str] = DEFAULT_KEY_SESSION_IDS
    signal_delivery_force_shadow_types: frozenset[str] = frozenset()
    signal_delivery_promote_shadow_types: frozenset[str] = frozenset()
    signal_delivery_quiet_hours_blocked_types: frozenset[str] = frozenset()
    signal_delivery_quiet_hours_msk_start: int = 0
    signal_delivery_quiet_hours_msk_end: int = 7
    quiet_hours_enabled: bool = False
    quiet_hours_start_msk: int = DEFAULT_QUIET_HOURS_START_MSK
    quiet_hours_end_msk: int = DEFAULT_QUIET_HOURS_END_MSK
    quiet_hours_sound_allowlist: frozenset[str] = DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST
    quiet_hours_min_breaking_impact: int = DEFAULT_QUIET_HOURS_MIN_BREAKING_IMPACT
    detector_max_lag_fast_forward_seconds: int = 90

    @property
    def quiet_hours_policy(self) -> QuietHoursPolicy:
        return QuietHoursPolicy(
            enabled=self.quiet_hours_enabled,
            start_hour_msk=self.quiet_hours_start_msk,
            end_hour_msk=self.quiet_hours_end_msk,
            sound_allowlist=self.quiet_hours_sound_allowlist,
            min_breaking_impact_for_sound=self.quiet_hours_min_breaking_impact,
        )

    @classmethod
    def from_env(cls, *, service_name: str | None = None) -> RuntimeSettings:
        quiet_hours = load_quiet_hours_policy_from_env()
        instruments_path = Path(
            os.getenv("INSTRUMENTS_CONFIG", "conf/instruments.yaml")
        )
        detector_path = Path(os.getenv("DETECTORS_CONFIG", "conf/detectors.yaml"))
        detector_overrides_path = Path(
            os.getenv("DETECTORS_OVERRIDES_CONFIG", "conf/detectors.overrides.yaml")
        )
        return cls(
            tinvest_token=load_secret(
                "TINVEST_TOKEN", default="", service_name=service_name
            )
            or "",
            tinvest_use_sandbox=_env_bool("TINVEST_USE_SANDBOX", default=False),
            tinvest_app_name=os.getenv("TINVEST_APP_NAME", "tinvest-signal-engine"),
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"
            ),
            kafka_host_bootstrap_servers=os.getenv(
                "KAFKA_HOST_BOOTSTRAP_SERVERS", "localhost:19092"
            ),
            kafka_raw_topic=os.getenv("KAFKA_RAW_TOPIC", "marketdata.raw"),
            kafka_raw_unary_topic=(
                (os.getenv("KAFKA_RAW_UNARY_TOPIC") or "").strip() or None
            ),
            kafka_signal_topic=os.getenv("KAFKA_SIGNAL_TOPIC", "marketdata.signals"),
            kafka_consumer_group=os.getenv("KAFKA_CONSUMER_GROUP", "signal-detector"),
            kafka_auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest"),
            kafka_first_boot_warmup_age_seconds=max(
                0,
                int(os.getenv("KAFKA_FIRST_BOOT_WARMUP_AGE_SECONDS", "900")),
            ),
            local_notifier_consumer_group=os.getenv(
                "LOCAL_NOTIFIER_CONSUMER_GROUP", "local-notifier"
            ),
            local_notification_duration_seconds=int(
                os.getenv("LOCAL_NOTIFICATION_DURATION_SECONDS", "5")
            ),
            postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_database=os.getenv("POSTGRES_DATABASE", "signal_engine"),
            postgres_username=os.getenv("POSTGRES_USERNAME", "signal_engine"),
            postgres_password=load_secret(
                "POSTGRES_PASSWORD",
                default="signal_engine",
                service_name=service_name,
            )
            or "",
            postgres_table=os.getenv("POSTGRES_TABLE", "market_signals"),
            postgres_startup_timeout_seconds=int(
                os.getenv("POSTGRES_STARTUP_TIMEOUT_SECONDS", "90")
            ),
            postgres_startup_check_interval_seconds=int(
                os.getenv("POSTGRES_STARTUP_CHECK_INTERVAL_SECONDS", "2")
            ),
            api_host=os.getenv("API_HOST", "0.0.0.0"),
            api_port=int(os.getenv("API_PORT", "8000")),
            api_reload=_env_bool("TINVEST_API_RELOAD", default=False),
            alert_webhook_url=load_secret(
                "ALERT_WEBHOOK_URL", service_name=service_name
            )
            or None,
            telegram_bot_token=load_secret(
                "TELEGRAM_BOT_TOKEN", service_name=service_name
            )
            or None,
            telegram_chat_id=load_secret("TELEGRAM_CHAT_ID", service_name=service_name)
            or None,
            telegram_message_thread_id=_secret_optional_int(
                "TELEGRAM_MESSAGE_THREAD_ID", service_name=service_name
            ),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            instruments_path=instruments_path,
            detector_path=detector_path,
            detector_overrides_path=detector_overrides_path,
            config_reload_interval_seconds=int(
                os.getenv("CONFIG_RELOAD_INTERVAL_SECONDS", "10")
            ),
            ingestor_orderbook_min_interval_ms=max(
                0, int(os.getenv("INGESTOR_ORDERBOOK_MIN_INTERVAL_MS", "0"))
            ),
            ingestor_health_snapshot_path=Path(
                os.getenv("INGESTOR_HEALTH_SNAPSHOT_PATH")
                or (
                    Path(tempfile.gettempdir())
                    / "investment-signals"
                    / "ingestor-health.json"
                )
            ),
            ingestor_health_stale_after_seconds=max(
                1,
                int(
                    os.getenv(
                        "INGESTOR_HEALTH_STALE_AFTER_SECONDS",
                        "180",
                    )
                ),
            ),
            detector_health_snapshot_path=_env_optional_path(
                "DETECTOR_HEALTH_SNAPSHOT_PATH"
            ),
            delivery_health_snapshot_path=_env_optional_path(
                "DELIVERY_HEALTH_SNAPSHOT_PATH"
            ),
            ingestor_recovery_lookback_minutes=max(
                0,
                int(
                    os.getenv(
                        "INGESTOR_RECOVERY_LOOKBACK_MINUTES",
                        "240",
                    )
                ),
            ),
            ingestor_candle_recovery_interval_seconds=max(
                0,
                int(
                    os.getenv(
                        "INGESTOR_CANDLE_RECOVERY_INTERVAL_SECONDS",
                        "300",
                    )
                ),
            ),
            ingestor_candle_recovery_overlap_minutes=max(
                1,
                int(
                    os.getenv(
                        "INGESTOR_CANDLE_RECOVERY_OVERLAP_MINUTES",
                        "15",
                    )
                ),
            ),
            market_schedule_timezone=(
                os.getenv("MARKET_SCHEDULE_TIMEZONE", "Europe/Moscow").strip()
                or "Europe/Moscow"
            ),
            market_collection_start=(
                os.getenv("MARKET_COLLECTION_START", "07:00").strip() or "07:00"
            ),
            market_collection_end=(
                os.getenv("MARKET_COLLECTION_END", "23:00").strip() or "23:00"
            ),
            market_signal_start=(
                os.getenv("MARKET_SIGNAL_START", "07:15").strip() or "07:15"
            ),
            market_signal_end=(
                os.getenv("MARKET_SIGNAL_END", "22:45").strip() or "22:45"
            ),
            threshold_recalc_interval_hours=int(
                os.getenv("THRESHOLD_RECALC_INTERVAL_HOURS", "24")
            ),
            threshold_lookback_days=int(os.getenv("THRESHOLD_LOOKBACK_DAYS", "7")),
            threshold_hourly_deviation_multiplier=float(
                os.getenv("THRESHOLD_HOURLY_DEVIATION_MULTIPLIER", "1.0")
            ),
            metrics_listen_port=_env_optional_int("METRICS_LISTEN_PORT"),
            kafka_linger_ms=int(os.getenv("KAFKA_LINGER_MS", "5")),
            kafka_batch_bytes=int(os.getenv("KAFKA_BATCH_BYTES", "32768")),
            kafka_compression_codec=(
                os.getenv("KAFKA_COMPRESSION_CODEC", "lz4").strip().lower() or "lz4"
            ),
            redis_url=(
                load_secret("REDIS_URL", service_name=service_name) or ""
            ).strip()
            or None,
            redis_alert_flush_interval_seconds=int(
                os.getenv("REDIS_ALERT_FLUSH_INTERVAL_SECONDS", "30")
            ),
            proto_dir=_runtime_proto_dir(),
            kafka_raw_value_format=(
                os.getenv("KAFKA_RAW_VALUE_FORMAT", "json").strip().lower() or "json"
            ),
            kafka_signal_value_format=(
                os.getenv("KAFKA_SIGNAL_VALUE_FORMAT", "json").strip().lower() or "json"
            ),
            schema_registry_url=(
                (os.getenv("SCHEMA_REGISTRY_URL") or "").strip() or None
            ),
            kafka_protobuf_schema_id_raw=_env_optional_int(
                "KAFKA_PROTOBUF_SCHEMA_ID_RAW"
            ),
            kafka_protobuf_schema_id_signal=_env_optional_int(
                "KAFKA_PROTOBUF_SCHEMA_ID_SIGNAL"
            ),
            admin_api_token=(
                load_secret("ADMIN_API_TOKEN", service_name=service_name) or ""
            ).strip()
            or None,
            signal_accuracy_json_path=Path(
                os.getenv(
                    "SIGNAL_ACCURACY_JSON_PATH",
                    "var/accuracy/signal_accuracy.json",
                )
            ).expanduser(),
            clickhouse_http_url=(
                (os.getenv("CLICKHOUSE_HTTP_URL") or "").strip() or None
            ),
            clickhouse_http_username=(
                (os.getenv("CLICKHOUSE_USERNAME") or "").strip() or None
            ),
            clickhouse_http_password=(
                load_secret("CLICKHOUSE_PASSWORD", service_name=service_name) or ""
            ).strip()
            or None,
            signal_min_quality_score=_env_optional_int("SIGNAL_MIN_QUALITY_SCORE"),
            signal_delivery_enabled=_env_bool("SIGNAL_DELIVERY_ENABLED", default=True),
            signal_delivery_min_quality=int(
                os.getenv("SIGNAL_DELIVERY_MIN_QUALITY", "80")
            ),
            signal_delivery_min_quality_raw=os.getenv("SIGNAL_DELIVERY_MIN_QUALITY"),
            signal_delivery_max_per_hour=int(
                os.getenv("SIGNAL_DELIVERY_MAX_PER_HOUR", "6")
            ),
            signal_delivery_instrument_cooldown_seconds=int(
                os.getenv("SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS", "900")
            ),
            signal_delivery_type_rules_json=(
                os.getenv("SIGNAL_DELIVERY_TYPE_RULES_JSON", "").strip()
            ),
            signal_delivery_default_min_notional_rub=float(
                os.getenv("SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB", "100000000")
            ),
            signal_delivery_notional_policy_path=Path(
                os.getenv(
                    "SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE",
                    "/var/lib/investment-signals-pro/signalctl/runtime-secrets/"
                    "detector/delivery-notional-policy.json",
                )
            ).expanduser(),
            signal_delivery_max_event_age_seconds=int(
                os.getenv("SIGNAL_DELIVERY_MAX_EVENT_AGE_SECONDS", "90")
            ),
            signal_delivery_five_minute_max_event_age_seconds=int(
                os.getenv("SIGNAL_DELIVERY_FIVE_MINUTE_MAX_EVENT_AGE_SECONDS", "390")
            ),
            market_unary_poll_seconds=int(os.getenv("MARKET_UNARY_POLL_SECONDS", "0")),
            market_unary_single_shot=_env_bool(
                "MARKET_UNARY_SINGLE_SHOT", default=False
            ),
            market_unary_modes_csv=(
                os.getenv("MARKET_UNARY_MODES", "market_values").strip()
                or "market_values"
            ),
            market_unary_market_value_types_csv=(
                os.getenv(
                    "MARKET_UNARY_MARKET_VALUE_TYPES",
                    "last_price,open_interest,close_price",
                ).strip()
                or "last_price,open_interest,close_price"
            ),
            market_unary_tech_indicator=(
                os.getenv("MARKET_UNARY_TECH_INDICATOR", "rsi").strip() or "rsi"
            ),
            market_unary_tech_interval=(
                os.getenv("MARKET_UNARY_TECH_INTERVAL", "1h").strip() or "1h"
            ),
            market_unary_tech_type_of_price=(
                os.getenv("MARKET_UNARY_TECH_TYPE_OF_PRICE", "close").strip() or "close"
            ),
            market_unary_tech_length=int(os.getenv("MARKET_UNARY_TECH_LENGTH", "14")),
            market_unary_tech_window_minutes=int(
                os.getenv("MARKET_UNARY_TECH_WINDOW_MINUTES", "1440")
            ),
            market_unary_tech_sleep_ms=int(
                os.getenv("MARKET_UNARY_TECH_SLEEP_MS", "250")
            ),
            market_unary_max_backoff_seconds=int(
                os.getenv("MARKET_UNARY_MAX_BACKOFF_SECONDS", "900")
            ),
            market_unary_metrics_listen_port=_env_optional_int(
                "MARKET_UNARY_METRICS_LISTEN_PORT"
            ),
            admin_api_rate_limit_per_minute=int(
                os.getenv("ADMIN_API_RATE_LIMIT_PER_MINUTE", "120")
            ),
            admin_api_allowed_ips=_parse_admin_ip_allowlist(
                os.getenv("ADMIN_API_ALLOWED_IPS", "")
            ),
            expectation_catalog_version=(
                (os.getenv("EXPECTATION_CATALOG_VERSION") or "").strip() or None
            ),
            detector_config_version=(
                (os.getenv("DETECTOR_CONFIG_VERSION") or "").strip() or None
            ),
            delivery_config_version=(
                (os.getenv("DELIVERY_CONFIG_VERSION") or "").strip() or None
            ),
            cost_model_version=(
                (os.getenv("COST_MODEL_VERSION") or "").strip() or None
            ),
            kafka_raw_dlq_topic=(
                os.getenv("KAFKA_RAW_DLQ_TOPIC", "marketdata.raw.dlq").strip()
                or "marketdata.raw.dlq"
            ),
            delivery_worker_poll_seconds=max(
                0.05,
                float(os.getenv("DELIVERY_WORKER_POLL_SECONDS", "1")),
            ),
            delivery_worker_claim_lease_seconds=int(
                os.getenv("DELIVERY_WORKER_CLAIM_LEASE_SECONDS", "60")
            ),
            delivery_worker_max_attempts=int(
                os.getenv("DELIVERY_WORKER_MAX_ATTEMPTS", "8")
            ),
            delivery_worker_retry_base_seconds=int(
                os.getenv("DELIVERY_WORKER_RETRY_BASE_SECONDS", "5")
            ),
            delivery_worker_retry_max_seconds=int(
                os.getenv("DELIVERY_WORKER_RETRY_MAX_SECONDS", "900")
            ),
            delivery_worker_metrics_listen_port=_env_optional_int(
                "DELIVERY_WORKER_METRICS_LISTEN_PORT"
            ),
            observation_worker_poll_seconds=max(
                0.05,
                float(os.getenv("OBSERVATION_WORKER_POLL_SECONDS", "1")),
            ),
            observation_worker_claim_lease_seconds=int(
                os.getenv("OBSERVATION_WORKER_CLAIM_LEASE_SECONDS", "60")
            ),
            observation_worker_batch_size=int(
                os.getenv("OBSERVATION_WORKER_BATCH_SIZE", "250")
            ),
            observation_worker_clickhouse_timeout_seconds=float(
                os.getenv("OBSERVATION_WORKER_CLICKHOUSE_TIMEOUT_SECONDS", "15")
            ),
            observation_worker_max_attempts=int(
                os.getenv("OBSERVATION_WORKER_MAX_ATTEMPTS", "8")
            ),
            observation_worker_retry_base_seconds=int(
                os.getenv("OBSERVATION_WORKER_RETRY_BASE_SECONDS", "5")
            ),
            observation_worker_retry_max_seconds=int(
                os.getenv("OBSERVATION_WORKER_RETRY_MAX_SECONDS", "900")
            ),
            observation_worker_metrics_listen_port=_env_optional_int(
                "OBSERVATION_WORKER_METRICS_LISTEN_PORT"
            ),
            observation_retention_hours=max(
                24,
                int(os.getenv("OBSERVATION_RETENTION_HOURS", "24")),
            ),
            observation_purge_batch_size=min(
                100_000,
                max(
                    1,
                    int(os.getenv("OBSERVATION_PURGE_BATCH_SIZE", "50000")),
                ),
            ),
            processed_event_retention_days=max(
                1,
                int(os.getenv("PROCESSED_EVENT_RETENTION_DAYS", "3")),
            ),
            processed_event_purge_interval_seconds=max(
                60,
                int(
                    os.getenv(
                        "PROCESSED_EVENT_PURGE_INTERVAL_SECONDS",
                        "900",
                    )
                ),
            ),
            processed_event_purge_batch_size=min(
                100_000,
                max(
                    1,
                    int(os.getenv("PROCESSED_EVENT_PURGE_BATCH_SIZE", "100000")),
                ),
            ),
            gemini_api_key=load_secret(
                "GEMINI_API_KEY", service_name=service_name
            )
            or None,
            gemini_enabled=_env_bool("GEMINI_ENABLED", default=True),
            telegram_command_listener_enabled=_env_bool(
                "TELEGRAM_COMMAND_LISTENER_ENABLED", default=True
            ),
            signal_feedback_buttons_enabled=is_signal_feedback_buttons_enabled(
                default=False
            ),
            session_alert_telegram_enabled=_env_bool(
                "SESSION_ALERT_TELEGRAM_ENABLED", default=False
            ),
            session_alert_telegram_bot_token=load_secret(
                "SESSION_ALERT_TELEGRAM_BOT_TOKEN", service_name=service_name
            ) or None,
            session_alert_telegram_chat_id=load_secret(
                "SESSION_ALERT_TELEGRAM_CHAT_ID", service_name=service_name
            ) or None,
            session_alert_telegram_message_thread_id=_secret_optional_int(
                "SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID", service_name=service_name
            ),
            session_alert_mode=_parse_session_alert_mode(
                os.getenv("SESSION_ALERT_MODE")
            ),
            session_alert_key_sessions=parse_key_session_ids(
                os.getenv("SESSION_ALERT_KEY_SESSIONS")
            ),
            quiet_hours_enabled=quiet_hours.enabled,
            quiet_hours_start_msk=quiet_hours.start_hour_msk,
            quiet_hours_end_msk=quiet_hours.end_hour_msk,
            quiet_hours_sound_allowlist=quiet_hours.sound_allowlist,
            quiet_hours_min_breaking_impact=quiet_hours.min_breaking_impact_for_sound,
            detector_max_lag_fast_forward_seconds=max(
                0,
                int(os.getenv("DETECTOR_MAX_LAG_FAST_FORWARD_SECONDS", "90")),
            ),
            gemini_analyzer_model=(
                os.getenv("GEMINI_ANALYZER_MODEL", "gemini-pro-latest").strip()
                or "gemini-pro-latest"
            ),
            gemini_gatekeeper_model=(
                os.getenv("GEMINI_GATEKEEPER_MODEL", "gemini-3.8-flash").strip()
                or "gemini-3.8-flash"
            ),
            gemini_timeout_seconds=float(
                os.getenv("GEMINI_TIMEOUT_SECONDS", "35.0")
            ),
            gemini_cooldown_seconds=int(
                os.getenv("GEMINI_COOLDOWN_SECONDS", "180")
            ),
            gemini_min_quality_score=float(
                os.getenv("GEMINI_MIN_QUALITY_SCORE", "0.65")
            ),
            gemini_news_rss_urls=(
                (os.getenv("GEMINI_NEWS_RSS_URLS") or "").strip() or None
            ),
            signal_delivery_force_shadow_types=load_detector_rotation_config().force_shadow_types,
            signal_delivery_promote_shadow_types=load_detector_rotation_config().promote_shadow_types,
            signal_delivery_quiet_hours_blocked_types=load_detector_rotation_config().quiet_hours_blocked_types,
            signal_delivery_quiet_hours_msk_start=load_detector_rotation_config().quiet_hours_msk_start,
            signal_delivery_quiet_hours_msk_end=load_detector_rotation_config().quiet_hours_msk_end,
        )


def _parse_session_alert_mode(raw: str | None) -> str:
    stripped = (raw or "").strip()
    mode = normalize_session_alert_mode(stripped)
    if stripped and stripped.lower() not in SESSION_ALERT_MODES:
        logger.warning(
            "Unknown SESSION_ALERT_MODE=%r; falling back to 'all'",
            stripped,
        )
    return mode


def _parse_class_tuple(raw: Any, default: tuple[str, ...] = ("SPBFUT",)) -> tuple[str, ...]:
    if raw is None:
        return default
    if isinstance(raw, str):
        items = tuple(p.strip().upper() for p in raw.split(",") if p.strip())
        return items or default
    if isinstance(raw, (list, tuple, set, frozenset)):
        items = tuple(str(p).strip().upper() for p in raw if str(p).strip())
        return items or default
    return default


def _detector_settings_from_mapping(
    detector: dict[str, Any],
) -> DetectorSettings:
    return DetectorSettings(
        sample_every_seconds=int(detector.get("sample_every_seconds", 5)),
        min_baseline_points=int(detector.get("min_baseline_points", 12)),
        baseline_points=int(detector.get("baseline_points", 120)),
        trade_window_seconds=int(detector.get("trade_window_seconds", 60)),
        price_window_seconds=int(detector.get("price_window_seconds", 90)),
        orderbook_window_seconds=int(detector.get("orderbook_window_seconds", 120)),
        baseline_volatility_window_seconds=int(
            detector.get("baseline_volatility_window_seconds", 180)
        ),
        alert_cooldown_seconds=int(detector.get("alert_cooldown_seconds", 120)),
        volume_zscore_threshold=float(detector.get("volume_zscore_threshold", 4.0)),
        trade_count_zscore_threshold=float(
            detector.get("trade_count_zscore_threshold", 4.0)
        ),
        price_return_zscore_threshold=float(
            detector.get("price_return_zscore_threshold", 3.5)
        ),
        spread_zscore_threshold=float(detector.get("spread_zscore_threshold", 3.0)),
        imbalance_zscore_threshold=float(
            detector.get("imbalance_zscore_threshold", 3.0)
        ),
        imbalance_absolute_threshold=float(
            detector.get("imbalance_absolute_threshold", 0.65)
        ),
        price_move_absolute_threshold_bps=float(
            detector.get("price_move_absolute_threshold_bps", 0.0)
        ),
        combo_enabled=bool(detector.get("combo_enabled", False)),
        combo_freshness_seconds=int(detector.get("combo_freshness_seconds", 15)),
        combo_min_score=int(detector.get("combo_min_score", 6)),
        combo_alert_cooldown_seconds=int(
            detector.get("combo_alert_cooldown_seconds", 180)
        ),
        combo_spread_points=int(detector.get("combo_spread_points", 1)),
        combo_imbalance_points=int(detector.get("combo_imbalance_points", 1)),
        combo_tick_rate_points=int(detector.get("combo_tick_rate_points", 2)),
        combo_delta_points=int(detector.get("combo_delta_points", 2)),
        combo_imbalance_long_threshold=float(
            detector.get("combo_imbalance_long_threshold", 0.80)
        ),
        combo_imbalance_short_threshold=float(
            detector.get("combo_imbalance_short_threshold", 0.20)
        ),
        combo_delta_min_abs_qty=float(detector.get("combo_delta_min_abs_qty", 1.0)),
        spoofing_enabled=bool(detector.get("spoofing_enabled", False)),
        spoofing_wall_ratio=float(detector.get("spoofing_wall_ratio", 2.5)),
        spoofing_qty_drop_ratio=float(detector.get("spoofing_qty_drop_ratio", 0.55)),
        spoofing_max_mid_move_bps=float(detector.get("spoofing_max_mid_move_bps", 3.0)),
        spoofing_max_gap_seconds=float(detector.get("spoofing_max_gap_seconds", 2.0)),
        spoofing_min_wall_qty=float(detector.get("spoofing_min_wall_qty", 500.0)),
        spoofing_lookback_seconds=float(detector.get("spoofing_lookback_seconds", 5.0)),
        order_book_depth_levels=int(detector.get("order_book_depth_levels", 5)),
        obi_dynamics_enabled=bool(detector.get("obi_dynamics_enabled", False)),
        obi_delta_absolute_threshold=float(
            detector.get("obi_delta_absolute_threshold", 0.12)
        ),
        obi_delta_zscore_threshold=float(
            detector.get("obi_delta_zscore_threshold", 2.5)
        ),
        trade_burst_enabled=bool(detector.get("trade_burst_enabled", False)),
        trade_burst_window_ms=int(detector.get("trade_burst_window_ms", 100)),
        trade_burst_min_trades=int(detector.get("trade_burst_min_trades", 50)),
        trade_burst_min_abs_qty=float(detector.get("trade_burst_min_abs_qty", 5.0)),
        confirmed_impulse_enabled=bool(
            detector.get("confirmed_impulse_enabled", False)
        ),
        confirmed_impulse_freshness_seconds=int(
            detector.get("confirmed_impulse_freshness_seconds", 60)
        ),
        confirmed_impulse_min_move_bps=float(
            detector.get("confirmed_impulse_min_move_bps", 10.0)
        ),
        confirmed_impulse_min_abs_delta_qty=float(
            detector.get("confirmed_impulse_min_abs_delta_qty", 1.0)
        ),
        liquidity_vacuum_enabled=bool(detector.get("liquidity_vacuum_enabled", False)),
        liquidity_vacuum_lookback_seconds=int(
            detector.get("liquidity_vacuum_lookback_seconds", 60)
        ),
        liquidity_vacuum_min_depth_drop_ratio=float(
            detector.get("liquidity_vacuum_min_depth_drop_ratio", 0.45)
        ),
        liquidity_vacuum_min_spread_zscore=float(
            detector.get("liquidity_vacuum_min_spread_zscore", 2.5)
        ),
        liquidity_vacuum_min_reference_qty=float(
            detector.get("liquidity_vacuum_min_reference_qty", 1.0)
        ),
        lead_lag_enabled=bool(detector.get("lead_lag_enabled", False)),
        lead_lag_window_seconds=int(detector.get("lead_lag_window_seconds", 30)),
        lead_lag_leader_move_bps=float(detector.get("lead_lag_leader_move_bps", 8.0)),
        lead_lag_follower_max_bps=float(detector.get("lead_lag_follower_max_bps", 2.0)),
        min_relative_metric_excursion=float(
            detector.get("min_relative_metric_excursion", 0.0)
        ),
        limit_band_warning_bps=float(detector.get("limit_band_warning_bps", 0.0)),
        signal_orderbook_inconsistent=bool(
            detector.get("signal_orderbook_inconsistent", False)
        ),
        open_interest_zscore_threshold=float(
            detector.get("open_interest_zscore_threshold", 0.0)
        ),
        open_interest_min_price_move_bps=float(
            detector.get("open_interest_min_price_move_bps", 5.0)
        ),
        candle_range_zscore_threshold=float(
            detector.get("candle_range_zscore_threshold", 0.0)
        ),
        track_market_access_flags=bool(detector.get("track_market_access_flags", True)),
        attach_unary_context_to_signals=bool(
            detector.get("attach_unary_context_to_signals", True)
        ),
        bull_trap_enabled=bool(detector.get("bull_trap_enabled", False)),
        bull_trap_allowed_classes=_parse_class_tuple(
            detector.get("bull_trap_allowed_classes"), ("SPBFUT",)
        ),
        bull_trap_bar_seconds=int(detector.get("bull_trap_bar_seconds", 300)),
        bull_trap_cooldown_seconds=int(
            detector.get("bull_trap_cooldown_seconds", 1800)
        ),
        bull_trap_min_consolidation_bars=int(
            detector.get("bull_trap_min_consolidation_bars", 12)
        ),
        bull_trap_max_consolidation_bars=int(
            detector.get("bull_trap_max_consolidation_bars", 28)
        ),
        bull_trap_max_breakout_bars=int(
            detector.get("bull_trap_max_breakout_bars", 5)
        ),
        bull_trap_min_bar_trades=int(detector.get("bull_trap_min_bar_trades", 1)),
        bull_trap_max_box_atr_multiple=float(
            detector.get("bull_trap_max_box_atr_multiple", 5.5)
        ),
        bull_trap_max_efficiency_ratio=float(
            detector.get("bull_trap_max_efficiency_ratio", 0.36)
        ),
        bull_trap_min_breakout_bps=float(
            detector.get("bull_trap_min_breakout_bps", 6.0)
        ),
        bull_trap_min_flush_drop_bps=float(
            detector.get("bull_trap_min_flush_drop_bps", 18.0)
        ),
        bull_trap_min_flush_atr_multiple=float(
            detector.get("bull_trap_min_flush_atr_multiple", 1.8)
        ),
        bull_trap_max_flush_atr_multiple=float(
            detector.get("bull_trap_max_flush_atr_multiple", 5.2)
        ),
        bull_trap_min_reentry_box_fraction=float(
            detector.get("bull_trap_min_reentry_box_fraction", 0.25)
        ),
        bull_trap_min_flush_volume_ratio=float(
            detector.get("bull_trap_min_flush_volume_ratio", 1.35)
        ),
        bear_trap_enabled=bool(detector.get("bear_trap_enabled", False)),
        absorption_pinbar_enabled=bool(
            detector.get("absorption_pinbar_enabled", False)
        ),
        absorption_pinbar_min_stretch_bps=float(
            detector.get("absorption_pinbar_min_stretch_bps", 30.0)
        ),
        absorption_pinbar_min_volume_ratio=float(
            detector.get("absorption_pinbar_min_volume_ratio", 2.0)
        ),
        absorption_pinbar_min_wick_ratio=float(
            detector.get("absorption_pinbar_min_wick_ratio", 0.50)
        ),
        ib_sweep_enabled=bool(detector.get("ib_sweep_enabled", False)),
        ib_sweep_min_ib_bars=int(detector.get("ib_sweep_min_ib_bars", 8)),
        ib_sweep_cooldown_seconds=int(
            detector.get("ib_sweep_cooldown_seconds", 3600)
        ),
        impulse_shelf_enabled=bool(detector.get("impulse_shelf_enabled", False)),
        impulse_shelf_min_impulse_bps=float(
            detector.get("impulse_shelf_min_impulse_bps", 28.0)
        ),
        oi_squeeze_breakout_enabled=bool(
            detector.get("oi_squeeze_breakout_enabled", False)
        ),
        oi_squeeze_min_volume_ratio=float(
            detector.get("oi_squeeze_min_volume_ratio", 1.75)
        ),
        oi_squeeze_min_abs_delta_share=float(
            detector.get("oi_squeeze_min_abs_delta_share", 0.18)
        ),
        cross_metal_lead_lag_enabled=bool(
            detector.get("cross_metal_lead_lag_enabled", False)
        ),
        cross_metal_min_leader_move_bps=float(
            detector.get("cross_metal_min_leader_move_bps", 20.0)
        ),
        cross_metal_min_divergence_bps=float(
            detector.get("cross_metal_min_divergence_bps", 22.0)
        ),
        us_judas_swing_enabled=bool(detector.get("us_judas_swing_enabled", False)),
        us_judas_min_pre_us_bars=int(detector.get("us_judas_min_pre_us_bars", 8)),
        pdh_pdl_sweep_enabled=bool(detector.get("pdh_pdl_sweep_enabled", False)),
        trapped_aggressor_enabled=bool(
            detector.get("trapped_aggressor_enabled", False)
        ),
        fvg_retest_enabled=bool(detector.get("fvg_retest_enabled", False)),
        fvg_min_displacement_body_atr=float(
            detector.get("fvg_min_displacement_body_atr", 1.8)
        ),
    )


def load_instrument_configs(path: Path) -> list[InstrumentSubscriptionConfig]:
    raw = _read_yaml(path)
    instruments = raw.get("instruments", [])
    if not isinstance(instruments, list):
        raise ValueError(f"'instruments' in {path} must be a list")

    result: list[InstrumentSubscriptionConfig] = []
    for item in instruments:
        if not isinstance(item, dict):
            raise ValueError(f"Instrument config items in {path} must be mappings")
        subscriptions = item.get("subscriptions", {}) or {}
        if not isinstance(subscriptions, dict):
            raise ValueError(
                f"'subscriptions' for {item!r} in {path} must be a mapping"
            )
        ticker_raw = str(item["ticker"]).strip()
        class_code = str(item["class_code"]).strip().upper()
        # SPBFUT/SPBDMFUT: тикер регистрозависим (напр. SiM6, BTCUSDperpA); иначе GetInstrumentBy → 50002.
        ticker = ticker_raw if class_code in {"SPBFUT", "SPBDMFUT"} else ticker_raw.upper()
        result.append(
            InstrumentSubscriptionConfig(
                ticker=ticker,
                class_code=class_code,
                alias=str(item.get("alias", ticker)).strip().lower(),
                trades=bool(subscriptions.get("trades", True)),
                last_price=bool(subscriptions.get("last_price", True)),
                info=bool(subscriptions.get("info", True)),
                order_book_depth=(
                    int(subscriptions["order_book_depth"])
                    if subscriptions.get("order_book_depth") is not None
                    else None
                ),
                candles=bool(subscriptions.get("candles", False)),
                candle_interval=str(subscriptions.get("candle_interval", "1m")),
            )
        )
    return result


def load_detector_config(
    path: Path, overrides_path: Path | None = None
) -> LoadedDetectorConfig:
    raw = _read_yaml(path)
    detector_block = raw.get("detector", {}) or {}
    if not isinstance(detector_block, dict):
        raise ValueError(f"'detector' in {path} must be a mapping")

    per_raw = raw.get("per_instrument") or {}
    if overrides_path is not None and overrides_path.exists():
        override_raw = _read_yaml(overrides_path)
        override_detector = override_raw.get("detector") or {}
        if override_detector and not isinstance(override_detector, dict):
            raise ValueError(f"'detector' in {overrides_path} must be a mapping")
        detector_block = {**detector_block, **override_detector}
        override_per_raw = override_raw.get("per_instrument") or {}
        if override_per_raw and not isinstance(override_per_raw, dict):
            raise ValueError(f"'per_instrument' in {overrides_path} must be a mapping")
        per_raw = {**per_raw, **override_per_raw}
    base_settings = _detector_settings_from_mapping(detector_block)
    if per_raw and not isinstance(per_raw, dict):
        raise ValueError(f"'per_instrument' in {path} must be a mapping")
    per_instrument: dict[str, DetectorSettings] = {}
    for raw_key, overrides in per_raw.items():
        key = str(raw_key).strip()
        if not key:
            continue
        if not isinstance(overrides, dict):
            raise ValueError(f"per_instrument['{key}'] in {path} must be a mapping")
        merged = {**detector_block, **overrides}
        per_instrument[key] = _detector_settings_from_mapping(merged)

    lead_block = raw.get("lead_lag") or {}
    pairs_raw = lead_block.get("pairs") if isinstance(lead_block, dict) else []
    lead_lag_pairs: list[tuple[str, str]] = []
    if isinstance(pairs_raw, list):
        for item in pairs_raw:
            if not isinstance(item, dict):
                continue
            leader = str(item.get("leader", "")).strip()
            follower = str(item.get("follower", "")).strip()
            if leader and follower:
                lead_lag_pairs.append((leader, follower))

    return LoadedDetectorConfig(
        default=base_settings,
        per_instrument=per_instrument,
        lead_lag_pairs=tuple(lead_lag_pairs),
    )


def load_detector_settings(path: Path) -> DetectorSettings:
    """Backward-compatible: returns global detector defaults only."""
    return load_detector_config(path).default
