"""Single source of truth for Train+OOS calibrated Shadow Lab detector parameters."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo

_MSK = ZoneInfo("Europe/Moscow")

SHADOW_AUDIT_WINDOW_DAYS = 21
SHADOW_EVAL_HORIZONS_MINUTES: tuple[int, ...] = (30, 60, 120)


@dataclass(frozen=True, slots=True)
class CatchupCalibration:
    """Parameters shared between Shadow Lab audit and live evaluator."""

    lookback_minutes: int
    min_leader_move_bps: float
    min_lag_bps: float
    min_volume_ratio: float
    main_session_only: bool = True
    max_entry_spread_bps: float = 15.0
    cooldown_minutes: int = 60

    @property
    def lookback_bars_5m(self) -> int:
        return max(1, self.lookback_minutes // 5)

    @property
    def cooldown_bars_5m(self) -> int:
        return max(1, self.cooldown_minutes // 5)


@dataclass(frozen=True, slots=True)
class EveningDislocationCalibration:
    min_dislocation_bps: float = 60.0
    equities_only: bool = True
    max_entry_spread_bps: float = 15.0
    one_per_instrument_per_evening: bool = True
    window_start_msk: time = time(19, 10)
    window_end_msk: time = time(23, 0)


@dataclass(frozen=True, slots=True)
class MorningGapCalibration:
    min_gap_bps: float = 60.0
    min_reversal_fraction: float = 0.25
    max_entry_spread_bps: float = 15.0
    one_per_instrument_per_morning: bool = True


@dataclass(frozen=True, slots=True)
class ClearingCalibration:
    min_sweep_bps: float = 35.0
    min_move_bps: float = 75.0
    max_entry_spread_bps: float = 15.0
    one_per_instrument_per_window: bool = True


@dataclass(frozen=True, slots=True)
class BarTrapCalibration:
    futures_only: bool
    main_session_only: bool = True
    max_entry_spread_bps: float = 12.0
    min_bar_range_bps: float = 30.0
    min_volume_ratio: float = 1.5
    cooldown_minutes: int = 60
    lookback_bars: int = 12

    @property
    def cooldown_bars_5m(self) -> int:
        return max(1, self.cooldown_minutes // 5)


@dataclass(frozen=True, slots=True)
class PrevDayOpenRevCalibration:
    min_pump_bps: float = 150.0
    min_dump_bps: float = 100.0
    max_entry_spread_bps: float = 15.0


@dataclass(frozen=True, slots=True)
class MultidayDumpBounceCalibration:
    min_dump_bps: float = 200.0
    max_entry_spread_bps: float = 15.0


@dataclass(frozen=True, slots=True)
class VwapPullbackShortCalibration:
    min_prior_below_vwap_bps: float = 60.0
    max_touch_band_bps: float = 15.0
    max_entry_spread_bps: float = 15.0


@dataclass(frozen=True, slots=True)
class OiSqueezeFadeCalibration:
    min_price_move_bps: float = 40.0
    max_oi_drop_pct: float = -0.4
    max_entry_spread_bps: float = 15.0
    cooldown_minutes: int = 60

    @property
    def cooldown_bars_5m(self) -> int:
        return max(1, self.cooldown_minutes // 5)


@dataclass(frozen=True, slots=True)
class OrbTrendDownCalibration:
    min_orb_bps: float = 25.0
    max_orb_bps: float = 250.0
    min_volume_ratio: float = 1.5
    max_entry_spread_bps: float = 12.0
    market_trend_down_bps: float = -30.0


GOLD_MINER_CATCHUP_CAL = CatchupCalibration(
    lookback_minutes=60,
    min_leader_move_bps=60.0,
    min_lag_bps=45.0,
    min_volume_ratio=1.5,
    main_session_only=True,
    max_entry_spread_bps=15.0,
    cooldown_minutes=60,
)

ENERGY_FX_CATCHUP_CAL = CatchupCalibration(
    lookback_minutes=30,
    min_leader_move_bps=100.0,
    min_lag_bps=75.0,
    min_volume_ratio=1.5,
    main_session_only=True,
    max_entry_spread_bps=15.0,
    cooldown_minutes=60,
)

SECTOR_LEAD_LAG_CAL = CatchupCalibration(
    lookback_minutes=60,
    min_leader_move_bps=60.0,
    min_lag_bps=45.0,
    min_volume_ratio=1.5,
    main_session_only=True,
    max_entry_spread_bps=15.0,
    cooldown_minutes=60,
)

EVENING_DISLOCATION_CAL = EveningDislocationCalibration()
MORNING_GAP_CAL = MorningGapCalibration()
CLEARING_CAL = ClearingCalibration()
FUTURES_BULL_TRAP_CAL = BarTrapCalibration(futures_only=True)
TQBR_TRAP_CAL = BarTrapCalibration(futures_only=False)
PREV_DAY_OPEN_REV_CAL = PrevDayOpenRevCalibration()
MULTIDAY_DUMP_BOUNCE_CAL = MultidayDumpBounceCalibration()
VWAP_PULLBACK_SHORT_CAL = VwapPullbackShortCalibration()
OI_SQUEEZE_FADE_CAL = OiSqueezeFadeCalibration()
ORB_TREND_DOWN_CAL = OrbTrendDownCalibration()


def is_main_session_msk(dt_utc: datetime) -> bool:
    """Return True during MOEX main weekday session (10:00-18:30 MSK)."""
    local = dt_utc.astimezone(_MSK)
    return local.weekday() < 5 and time(10, 0) <= local.time() <= time(18, 30)
