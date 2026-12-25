"""Batch 235 checks: semantic severity coloring on /weekdays & /hours weakest KPIs."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _MUTED,
    _RED_DARK,
    _weak_bucket_style,
    render_hourly_stats_png,
    render_weekday_stats_png,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_weak_bucket_style_uses_amber_when_strong_and_red_when_weak_or_negative() -> None:
    assert _weak_bucket_style(
        None,
        default_label="Слабый день (осторожно)",
        mild_label="Сдержанный день",
    ) == ("Слабый день (осторожно)", _MUTED)

    assert _weak_bucket_style(
        SimpleNamespace(win_rate_pct=68.0, avg_return_pct=0.52),
        default_label="Слабый день (осторожно)",
        mild_label="Сдержанный день",
    ) == ("Сдержанный день", (252, 211, 77, 255))

    assert _weak_bucket_style(
        SimpleNamespace(win_rate_pct=60.0, avg_return_pct=-0.14),
        default_label="Шумный час (осторожно)",
        mild_label="Сдержанный час",
    ) == ("Шумный час (осторожно)", (*_RED_DARK, 255))

    assert _weak_bucket_style(
        SimpleNamespace(win_rate_pct=48.0, avg_return_pct=0.10),
        default_label="Слабый день (осторожно)",
        mild_label="Сдержанный день",
    ) == ("Слабый день (осторожно)", (*_RED_DARK, 255))


def test_weekday_and_hourly_pngs_render_cleanly_with_mild_and_weak_buckets() -> None:
    best_wd = SimpleNamespace(
        isodow=2,
        label_ru="Вт",
        full_name_ru="Вторник",
        count=36,
        win_rate_pct=86.0,
        avg_return_pct=0.87,
    )
    mild_wd = SimpleNamespace(
        isodow=5,
        label_ru="Пт",
        full_name_ru="Пятница",
        count=28,
        win_rate_pct=68.0,
        avg_return_pct=0.52,
    )
    wd_data = SimpleNamespace(
        days=14,
        total_signals=64,
        session_label="MOEX",
        updated_label="07:50 МСК",
        buckets=(best_wd, mild_wd),
        best_day=best_wd,
        weakest_day=mild_wd,
    )
    wd_png = render_weekday_stats_png(wd_data)
    assert wd_png.startswith(b"\x89PNG\r\n\x1a\n")

    best_hr = SimpleNamespace(
        hour_msk=15,
        count=11,
        win_rate_pct=91.0,
        avg_return_pct=1.77,
    )
    weak_hr = SimpleNamespace(
        hour_msk=9,
        count=5,
        win_rate_pct=60.0,
        avg_return_pct=-0.14,
    )
    hr_data = SimpleNamespace(
        days=14,
        total_signals=16,
        session_label="MOEX",
        updated_label="07:50 МСК",
        buckets=(weak_hr, best_hr),
        best_hour=best_hr,
        noisiest_hour=weak_hr,
    )
    hr_png = render_hourly_stats_png(hr_data)
    assert hr_png.startswith(b"\x89PNG\r\n\x1a\n")


def test_no_unintended_temp_files_in_repo_root() -> None:
    stray = [
        p.name
        for p in _REPO_ROOT.iterdir()
        if p.is_file()
        and (
            (p.name.startswith("b2") and (p.name.endswith(".tar") or p.name.endswith("_files.txt")))
            or p.name.endswith(".png")
        )
    ]
    assert not stray, f"Stray temp files in repo root: {stray}"
