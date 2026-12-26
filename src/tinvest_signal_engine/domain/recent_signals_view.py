"""Pure domain models and HTML formatter for recent delivered signals feed (/signals)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

_SIGNAL_TYPE_RU: dict[str, str] = {
    "volume_spike": "Всплеск объёма",
    "price_jump": "Сильное движение цены",
    "spread_widening": "Расширение спреда",
    "trade_rate_spike": "Всплеск частоты сделок",
    "obi_dynamics": "Скачок дисбаланса стакана (OBI)",
    "aggressive_trade_burst": "Агрессивные сделки в ленте",
    "orderbook_imbalance": "Дисбаланс стакана",
    "orderbook_imbalance_surge": "Резкий дисбаланс стакана",
    "microstructure_combo": "Комбо-сигнал микроструктуры",
    "microstructure_combo_long": "Комбо микроструктуры (лонг)",
    "microstructure_combo_short": "Комбо микроструктуры (шорт)",
    "absorption_pinbar_short": "Пин-бар поглощения (шорт)",
    "absorption_pinbar_long": "Пин-бар поглощения (лонг)",
    "pdh_sweep_short": "Снятие максимума дня PDH (шорт)",
    "pdh_sweep_long": "Пробой максимума дня PDH (лонг)",
    "pdl_sweep_long": "Снятие минимума дня PDL (лонг)",
    "pdl_sweep_short": "Пробой минимума дня PDL (шорт)",
    "ib_sweep_short": "Снятие границы первого часа (шорт)",
    "ib_sweep_long": "Снятие границы первого часа (лонг)",
    "cross_metal_lead_lag_long": "Лаг металлов Global → MOEX (лонг)",
    "cross_metal_lead_lag_short": "Лаг металлов Global → MOEX (шорт)",
    "oi_squeeze_breakout_long": "Пробой со сжатием ОИ (лонг)",
    "oi_squeeze_breakout_short": "Пробой со сжатием ОИ (шорт)",
    "confirmed_impulse_long": "Подтверждённый импульс вверх",
    "confirmed_impulse_short": "Подтверждённый импульс вниз",
    "bear_trap_long": "Медвежья ловушка (лонг)",
    "bull_trap_short": "Бычья ловушка (шорт)",
    "trapped_aggressor_long": "Запертый продавец (лонг)",
    "trapped_aggressor_short": "Запертый покупатель (шорт)",
    "us_judas_long": "Ложный вынос на США (лонг)",
    "us_judas_short": "Ложный вынос на США (шорт)",
    "impulse_shelf_long": "Пробой полки вверх",
    "impulse_shelf_short": "Пробой полки вниз",
    "fvg_retest_long": "Ре-тест имбаланса (лонг)",
    "fvg_retest_short": "Ре-тест имбаланса (шорт)",
    "sweep_high": "Снятие стопов сверху",
    "sweep_low": "Снятие стопов снизу",
    "clearing_trap_rebound_long": "Ловушка у клиринга (лонг)",
    "clearing_trap_rebound_short": "Ловушка у клиринга (шорт)",
    "clearing_momentum_long": "Импульс после клиринга (лонг)",
    "clearing_momentum_short": "Импульс после клиринга (шорт)",
    "morning_open_gap_play_long": "Отыгрыш утреннего гэпа (лонг)",
    "morning_open_gap_play_short": "Отыгрыш утреннего гэпа (шорт)",
    "morning_gap_continuation_long": "Продолжение утреннего гэпа (лонг)",
    "morning_gap_continuation_short": "Продолжение утреннего гэпа (шорт)",
    "evening_thin_dislocation_long": "Перекос на вечерней сессии (лонг)",
    "evening_thin_dislocation_short": "Перекос на вечерней сессии (шорт)",
    "gold_miner_catchup_long": "Догон золотодобытчиков (лонг)",
    "gold_miner_catchup_short": "Догон золотодобытчиков (шорт)",
    "energy_fx_exporter_catchup_long": "Догон экспортёров (нефть/FX, лонг)",
    "energy_fx_exporter_catchup_short": "Догон экспортёров (нефть/FX, шорт)",
    "prev_day_dump_open_bounce_long": "Отскок на открытии после пролива (лонг)",
    "prev_day_pump_open_fade_short": "Откат на открытии после роста (шорт)",
    "vwap_trend_pullback_short": "Откат к VWAP в нисходящем тренде (шорт)",
    "oi_short_squeeze_fade_short": "Выдыхание шорт-сквиза на падении ОИ (шорт)",
    "ml_vwap_momentum_long": "ML: накопление над VWAP (лонг, архив)",
    "ml_meta_vwap_fade_short": "ML: выдыхание роста над VWAP (шорт, архив)",
    "ml_vwap_res_flow_long": "ML: VWAP-пробой + Kalman-резидуал и поток (лонг, архив)",
    "ml_vwap_res_flow_short": "ML: VWAP-пробой + Kalman-резидуал и поток (шорт, архив)",
    "ml_vwap_regime_rsj_long": "ML: пробой VWAP (1ч) + KER/сжатие/RSJ (лонг)",
    "ml_vwap_regime_rsj_short": "ML: пробой VWAP (1ч) + KER/сжатие/RSJ (шорт)",
    "ml_cusum_regime_rsj_long": "ML: CUSUM-импульс + режим/RSJ (лонг)",
    "ml_cusum_regime_rsj_short": "ML: CUSUM-импульс + режим/RSJ (шорт)",
    "ml_zkf_sb_rsj_long": "ML: возврат Kalman-резидуала + семибеты BPQ (лонг, архив)",
    "ml_zkf_sb_rsj_short": "ML: возврат Kalman-резидуала + семибеты BPQ (шорт)",
    "vwap_pm_rsj_pullback_long": "Пробой VWAP + откат по RSJ 15:30–16:30 (лонг)",
    "vwap_pm_rsj_pullback_short": "Пробой VWAP + откат по RSJ 15:30–16:30 (шорт)",
    "gap_sbn_fade_long": "Фейд утреннего гэпа вниз × BPQ β_N × LPS 10:45 (лонг)",
    "gap_sbn_fade_short": "Фейд утреннего гэпа вверх × BPQ β_N × LPS 10:45 (шорт)",
    "gap_id_ov10_fade_short": "Фейд утреннего гэпа вверх × LPS 10д 11:30 (шорт)",
    "eve_cont_morn_fade_long": "Продолжение вечера против утреннего отката 10:10 (лонг)",
    "eve_cont_morn_fade_short": "Продолжение вечера против утреннего отскока 10:10 (шорт)",
    "mx_eve_cont_morn_fade_long": "MX 10:10 МСК: продолжение вечера против утра 09–10 (лонг)",
    "mx_eve_cont_morn_fade_short": "MX 10:10 МСК: продолжение вечера против утра 09–10 (шорт)",
    "mx_ri_fri_1730_mom_long": "MX/RI пятница 17:30 МСК: импульс к закрытию (лонг)",
    "mx_ri_fri_1730_mom_short": "MX/RI пятница 17:30 МСК: импульс к закрытию (шорт)",
    "mx_ri_monthend_1700_mom_long": "MX/RI конец месяца 17:00 МСК: импульс ребалансировки (лонг)",
    "mx_ri_monthend_1700_mom_short": "MX/RI конец месяца 17:00 МСК: импульс ребалансировки (шорт)",
    "empire_0830et_pre30_fade_long": "Empire State Mfg 08:30 ET: откат предрелизного падения (лонг)",
    "empire_0830et_pre30_fade_short": "Empire State Mfg 08:30 ET: откат предрелизного роста (шорт)",
    "nfp_gdsv_1700_mom_long": "NFP США GD/SV 17:00 МСК: пост-релизный импульс (лонг)",
    "nfp_gdsv_1700_mom_short": "NFP США GD/SV 17:00 МСК: пост-релизный импульс (шорт)",
    "boc_1010et_pre40_fade_long": "Ставка Банка Канады 10:10 ET: откат перед пресс-конф. (лонг)",
    "boc_1010et_pre40_fade_short": "Ставка Банка Канады 10:10 ET: откат перед пресс-конф. (шорт)",
    "eom_2831_0830et_pre60_mom_short": "Конец месяца 28–31, 08:30 ET: импульс продаж (шорт)",
    "eom_2831_nomet4_0830et_pre30_mom_long": "Конец месяца 28–31, 08:30 ET MX/RI/Si/CR: импульс (лонг)",
    "ppi_gdsv_0840et_pre20_fade_long": "PPI США GD/SV 08:40 ET: отскок после релиза (лонг)",
    "ppi_gdsv_0840et_pre20_fade_short": "PPI США GD/SV 08:40 ET: откат после релиза (шорт)",
    "us_retail_0850et_pre20_fade_long": "Retail Sales США 08:50 ET: отскок после релиза (лонг)",
    "us_retail_0850et_pre20_fade_short": "Retail Sales США 08:50 ET: откат после релиза (шорт)",
    "eom_2831_mxri_1000et_pre30_mom_short": "Конец месяца 28–31, 10:00 ET MX/RI: импульс продаж (шорт)",
    "qexp_wk_1400_mom_long": "Неделя кв. экспирации FORTS 14:00 МСК: импульс (лонг)",
    "qexp_wk_1400_mom_short": "Неделя кв. экспирации FORTS 14:00 МСК: импульс (шорт)",
    "mexp_tf_mxri_0930et_mom_long": "Не-кв. 3-й чт/пт (OPEX) 09:30 ET MX/RI: импульс (лонг)",
    "mexp_tf_mxri_0930et_mom_short": "Не-кв. 3-й чт/пт (OPEX) 09:30 ET MX/RI: импульс (шорт)",
    "mon_gdsv_1030_dip_long": "Понедельник 10:30 МСК GD/SV: выкуп утреннего пролива (лонг)",
    "wed_gdsv_1700_rally_fade_short": "Среда 17:00 МСК GD/SV: откат дневного роста (шорт)",
    "ecb_accounts_1340cet_pre40_fade_long": "Протоколы ЕЦБ 13:40 CET: отскок после публикации (лонг)",
    "ecb_accounts_1340cet_pre40_fade_short": "Протоколы ЕЦБ 13:40 CET: откат после публикации (шорт)",
    "opex_fri_1030_nomet4_fade_long": "Пятница после OPEX 10:30 МСК MX/RI/Si/CR: отскок (лонг)",
    "opex_fri_1030_nomet4_fade_short": "Пятница после OPEX 10:30 МСК MX/RI/Si/CR: откат (шорт)",
    "bpv_j25_1100_nofx4_fade_long": "BPV jump-режим 11:00 МСК GD/MX/RI/SV: отскок часа (лонг)",
    "bpv_j25_1100_nofx4_fade_short": "BPV jump-режим 11:00 МСК GD/MX/RI/SV: откат часа (шорт)",
    "rsj_pos20_gdsv_1600_fade_long": "RSJ+ режим 16:00 МСК GD/SV: отскок часа (лонг)",
    "rsj_pos20_gdsv_1600_fade_short": "RSJ+ режим 16:00 МСК GD/SV: откат часа (шорт)",
    "rsj_pos20_sicr_1100_fade_short": "RSJ+ режим 11:00 МСК Si/CR: откат роста (шорт)",
    "rk1_lo35_gdsv_1600_fade_short": "Низкий RK режим 16:00 МСК GD/SV: откат роста (шорт)",
    "rsj5_neg12_nofx4_1100_fade_short": "RSJ-5д режим 11:00 МСК GD/MX/RI/SV: откат роста (шорт)",
    "rqa5_pos35_mxri_1600_cont_long": "RQA-5д режим 16:00 МСК MX/RI: продолжение роста (лонг)",
    "rkshk_hi150_nofx4_1130_fade_short": "RK-шок режим 11:30 МСК GD/MX/RI/SV: откат роста (шорт)",
    "drsj_pos25_mxri_1600_cont_long": "Сдвиг RSJ 16:00 МСК MX/RI: продолжение роста (лонг)",
    "wide7_mxri_1405_cont_long": "Широкий день wide7 14:05 МСК MX/RI: продолжение роста (лонг)",
    "wide7_mxri_1405_cont_short": "Широкий день wide7 14:05 МСК MX/RI: продолжение снижения (шорт)",
    "wide150_nofx4_1405_cont_short": "Широкое утро wide150 14:05 МСК GD/MX/RI/SV: продолжение снижения (шорт)",
    "prev_r_gt150_mxri_1130_fade_long": "Расширенный пред. день ≥1.5x 11:30 МСК MX/RI: отскок (лонг)",
    "prev_r_gt150_mxri_1130_fade_short": "Расширенный пред. день ≥1.5x 11:30 МСК MX/RI: откат (шорт)",
    "nr4_mxri_1630_cont_long": "Сжатие NR4 16:30 МСК MX/RI: продолжение роста (лонг)",
    "nr4_mxri_1630_cont_short": "Сжатие NR4 16:30 МСК MX/RI: продолжение снижения (шорт)",
    "ml_gap_fade_core3_short": "ML GAP-fade CORE-25 10:45 МСК: откат (шорт)",
    "bpv_j_lo05_gdsv_1600_fade_short": "Гладкий день BNS J≤0.05 16:00 МСК GD/SV: откат (шорт)",
    "rk35_rsjneg_mxri_1630_cont_long": "Тонкий RK≤3.5 × RSJ<0 16:30 МСК MX/RI: импульс (лонг)",
    "w135_rk50_sicr_1630_cont_long": "Широкий RK≥5.0 16:30 МСК Si/CR: импульс вверх (лонг)",
    "w135_rk50_sicr_1630_cont_short": "Широкий RK≥5.0 16:30 МСК Si/CR: импульс вниз (шорт)",
    "mon_eq_1500_cont_long": "Понедельник 15:00 МСК CORE-25: импульс дня (лонг)",
    "rsj2_neg_mxri_1500_cont_long": "2-дн. RSJ≤-0.10 15:00 МСК MX/RI: импульс вверх (лонг)",
    "rsj2_neg_mxri_1500_cont_short": "2-дн. RSJ≤-0.10 15:00 МСК MX/RI: импульс вниз (шорт)",
    "morn_rv45_mxri_1600_cont_long": "Утренняя RV≥45% 16:00 МСК MX/RI: импульс вверх (лонг)",
    "morn_rv45_mxri_1600_cont_short": "Утренняя RV≥45% 16:00 МСК MX/RI: импульс вниз (шорт)",
    "idio_pid150_eq_1500_cont_long": "Идиосинкрат. импульс 15:00 МСК CORE-25 (лонг)",
    "er1d_hi28_nofx4_1630_cont_short": "Трендовый ER≥0.28 16:30 МСК NOFX4: пробой вниз (шорт)",
    "beta_pidiom100_eq_1500_cont_long": "Бета-резидуал отскок 15:00 МСК CORE-25 (лонг)",
    "er_am12_lo15_gdsv_1600_fade_short": "Утренний флэт ER≤0.15 16:00 МСК GD/SV: возврат (шорт)",
    "idio_rngcl135_eq_1600_fade_short": "Идиосинкрат. вынос (rng≥1.35x) 16:00 МСК CORE-25 (шорт)",
    "mxri_am13_clv80_1600_cont_long": "Утреннее накопление CLV≥0.80 16:00 МСК MX/RI (лонг)",
    "idio_rngcl135_eq_1500_cont_long": "Идиосинкрат. пробой (rng≥1.35x) 15:00 МСК CORE-25 (лонг)",
    "idio_rv130_eq_1700_fade_short": "Идиосинкрат. вынос (RV≥1.30x) 17:00 МСК CORE-25 (шорт)",
    "rv3_130_nofx4_1430_fade_long": "RV3/RV20≥1.30 пост-клиринг 14:30 МСК NOFX4 (лонг)",
    "rv3_130_nofx4_1430_fade_short": "RV3/RV20≥1.30 пост-клиринг 14:30 МСК NOFX4 (шорт)",
    "rv5_120_sicr_1030_fade_short": "FX RV5/RV20≥1.20 утро 10:30 МСК Si/CR (шорт)",
    "idio_rvrk80_eq_1600_fade_long": "Идиосинкрат. пролив (RV-rank≥0.80) 16:00 МСК CORE-25 (лонг)",
    "rv3_110_mxri_1230_fade_short": "RV3/RV20≥1.10 полуденный откат 12:30 МСК MX/RI (шорт)",
    "brbm_wed_1620_fade_long": "BR/BM среда 16:20 МСК: выкуп пролива пред-EIA (лонг)",
    "rv3_110_rvacc130_mxri_1130_fade_long": "RV3/RV20≥1.10 и RV-ускорение 11:30 МСК MX/RI (лонг)",
    "rv3_110_rvacc130_mxri_1130_fade_short": "RV3/RV20≥1.10 и RV-ускорение 11:30 МСК MX/RI (шорт)",
    "rsjam_n45_all6_1500_fade_short": "RSJ_am≤-0.45 откат отскока 15:00 МСК ALL6 (шорт)",
    "brbm_rvrk75_1700_fade_long": "BR/BM RV-rank≥0.75 выкуп пролива 17:00 МСК (лонг)",
    "er_am16_lo15_sicr_1600_cont_short": "Si/CR 16:00 пила-утро ER≤0.15 пробой вниз (шорт)",
    "idio_rvrk80_disp125_eq_1500_cont_long": "CORE-25 15:00 RV-ранг≥0.80 & дисп≥1.25 идио-импульс (лонг)",
    "brbm_exwed_1520_prsj20_cont_short": "BR/BM вне ср 15:20 пред. RSJ≥+0.20 пробой вниз (шорт)",
    "brbm_exwed_1030et_rsjn40_fade_long": "BR/BM вне ср 10:30 ET RSJ_am≤-0.40 отскок (лонг)",
    "gap_dn50_morn_dn160_eq_1200_fade_long": "CORE-25 12:00 двойной пролив гэп≤-50 & утро≤-160 (лонг)",
    "er_am13_hi75_idio_eq_1300_fade_long": "CORE-25 13:00 ER≥0.75 откат идио-пролива (лонг)",
    "er_am13_hi75_idio_eq_1300_fade_short": "CORE-25 13:00 ER≥0.75 откат идио-ралли (шорт)",
    "rv3_115_eq_1100_fade_long": "CORE-25 11:00 RV3/RV20≥1.15 выкуп утреннего пролива (лонг)",
    "disp85_eq_1100_fade_short": "CORE-25 11:00 тихая дисперсия≤0.85 откат роста (шорт)",
    "rv3_115_rsjn20_nofx4_1700_fade_long": "NOFX4 17:00 RV3≥1.15 & RSJ_am≤-0.20 возврат снижения (лонг)",
    "rv3_115_rsjn20_nofx4_1700_fade_short": "NOFX4 17:00 RV3≥1.15 & RSJ_am≤-0.20 возврат роста (шорт)",
    "rv5_115_mxri_1700_fade_long": "MX/RI 17:00 RV5/RV20≥1.15 выкуп снижения (лонг)",
    "rv5_120_all6_1000_fade_short": "ALL6 10:00 RV5/RV20≥1.20 откат утреннего роста (шорт)",
    "disp85_idio120_eq_1400_fade_long": "CORE-25 14:00 тихая дисперсия≤0.85 откат идио-пролива (лонг)",
    "disp85_idio120_eq_1400_fade_short": "CORE-25 14:00 тихая дисперсия≤0.85 откат идио-роста (шорт)",
    "rvrk70_brbm_1110_fade_short": "BR/BM вне ср 11:10 RV-rank≥0.70 откат 10:30→11:00 (шорт)",
    "disp80_gdsv_1400_fade_long": "GD/SV 14:05 тихая дисперсия≤0.80 откат 13:30→14:00 (лонг)",
    "disp80_gdsv_1400_fade_short": "GD/SV 14:05 тихая дисперсия≤0.80 откат 13:30→14:00 (шорт)",
    "er_am11_hi50_sicr_1100_fade_long": "Si/CR 11:00 ER≥0.50 откат снижения 10:30→11:00 (лонг)",
    "er_am11_hi50_sicr_1100_fade_short": "Si/CR 11:00 ER≥0.50 откат роста 10:30→11:00 (шорт)",
    "rv5_115_sicr_1330_fade_long": "Si/CR 13:30 RV5/RV20≥1.15 выкуп пролива 11:30→13:30 (лонг)",
    "pclv80_idio140_eq_1800_fade_short": "CORE-25 18:00 prev-CLV≥0.80 откат идио-ралли 14→18 (шорт)",
    "rvrk70_idio120_eq_1700_fade_short": "CORE-25 17:00 RV-rank20≥0.70 откат идио-ралли 14→17 (шорт)",
    "rsk60_brbm_1600_fade_long": "BR/BM 16:00 контр-асимметрия (rsk×sgn≤-0.60) выкуп 15→16 (лонг)",
    "rsk60_brbm_1600_fade_short": "BR/BM 16:00 контр-асимметрия (rsk×sgn≤-0.60) откат 15→16 (шорт)",
    "rngc45_mxri_1330_fade_long": "MX/RI 13:30 сжатый диапазон≤0.45 выкуп 11:30→13:30 (лонг)",
    "rngc45_mxri_1330_fade_short": "MX/RI 13:30 сжатый диапазон≤0.45 откат 11:30→13:30 (шорт)",
    "per18_idio120_eq_1600_fade_short": "CORE-25 16:00 prev-ER≤0.18 откат идио-ралли 14→16 (шорт)",
    "brbm_1800_prng75_mom_long": "BR/BM 18:00 узкий пред. день≤0.75 импульс 16→18 (лонг)",
    "pclv20_idio150_eq_1700_fade_long": "CORE-25 17:00 prev-CLV≤0.20 выкуп идио-пролива 12→17 (лонг)",
    "amih130_idio150_eq_1800_fade_long": "CORE-25 18:00 Amihud≥1.30x выкуп идио-пролива 16→18 (лонг)",
    "r3d100_gdsv_1500_mom_long": "GD/SV 15:00 пред. 3д≥+100бп импульс 14:30→15:00 (лонг)",
    "r3d100_gdsv_1500_mom_short": "GD/SV 15:00 пред. 3д≥+100бп импульс 14:30→15:00 (шорт)",
    "fxxd100_gdsv_1330_fade_long": "GD/SV 13:30 USD-спред к Si≤-100бп выкуп 13:00→13:30 (лонг)",
    "fxxd100_gdsv_1330_fade_short": "GD/SV 13:30 USD-спред к Si≥+100бп откат 13:00→13:30 (шорт)",
    "crxd100_brbm_1620_fade_long": "BR/BM 16:20 USD-спред к CR≤-100бп выкуп 15:50→16:20 (лонг)",
    "crxd100_brbm_1620_fade_short": "BR/BM 16:20 USD-спред к CR≥+100бп откат 15:50→16:20 (шорт)",
    "mxri_1030_pclv20_fade_long": "MX/RI 10:30 prev_CLV≤0.20 выкуп 09:30→10:30 (лонг)",
    "mxri_1030_pclv20_fade_short": "MX/RI 10:30 prev_CLV≤0.20 откат 09:30→10:30 (шорт)",
    "mxri_1130_rvrk70_prng120_fade_long": "MX/RI 11:30 rv_rk20≥0.70&rng≥1.20 выкуп 11:00→11:30 (лонг)",
    "mxri_1130_rvrk70_prng120_fade_short": "MX/RI 11:30 rv_rk20≥0.70&rng≥1.20 откат 11:00→11:30 (шорт)",
    "cr_lag100_mxri_1630_mom_long": "MX/RI 16:30 отставание от CR 5д≤-100бп импульс (лонг)",
    "br_xd150_sicr_1630_mom_long": "Si/CR 16:30 USD-спред к BR≥+150бп импульс (лонг)",
    "br_xd150_sicr_1630_mom_short": "Si/CR 16:30 USD-спред к BR≤-150бп импульс (шорт)",
    "pclv75_gapdn40_eq_1200_fade_long": "Акции 12:00 prev_CLV≥0.75 & гэп≤-40бп выкуп (лонг)",
    "ri_lag150_brbm_1630_fade_long": "BR/BM 16:30 отставание от RI 5д≤-150бп выкуп (лонг)",
    "ri_lag150_brbm_1030_mom_short": "BR/BM 10:30 отставание от RI 5д≤-150бп импульс (шорт)",
    "prng125_pclv75_eq_1300_fade_long": "Акции 13:00 rng≥1.25 & prev_CLV≥0.75 выкуп (лонг)",
    "cr_lag100_brbm_1100_mom_short": "BR/BM 11:00 отставание от CR 3д≤-100бп импульс (шорт)",
    "r1d100_gapdn40_eq_1500_fade_long": "Акции 15:00 r1d≤-100бп & гэп≤-40бп выкуп (лонг)",
    "cs_rsj_iqr_lo80_eq_1200_fade_long": "Акции 12:00 сжатие дисперсии RSJ≤0.80 выкуп (лонг)",
    "cs_rsk_iqr_lo80_eq_1500_fade_long": "Акции 15:00 сжатие дисперсии RSK≤0.80 idio выкуп (лонг)",
    "eq_rsj_iqr_lo80_mxri_1600_cont_long": "MX/RI 16:00 сжатие EQ RSJ≤0.80 импульс (лонг)",
    "f_rsj_med_n10_mxri_1130_fade_short": "MX/RI 11:30 медиана FORTS RSJ≤-0.10 возврат (шорт)",
    "all8_br75_brbm_1530_cont_long": "BR/BM 15:30 широта FORTS ALL8≥75% импульс (лонг)",
    "air_lobeta_sysup_eq_1100_fade_short": "Акции 11:00 AIR низкая бета≤0.85 возврат (шорт)",
    "air_hibeta_sysup_pr1ddn_eq_1500_cont_long": "Акции 15:00 AIR высокая бета≥1.15 импульс (лонг)",
    "fair6_ew_mxri_1100_resdn80_fade_long": "MX/RI 11:00 FORTS ALL6 AIR остаток≤-80бп выкуп (лонг)",
    "fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short": "NOFX4 15:30 ALL6 RSJ≤-0.10 AIR≤-80бп импульс (шорт)",
    "eq_air_hibeta_sysup_frsjlo10_1600_cont_long": "Акции 16:00 ALL6 RSJ≤-0.10 AIR бета≥1.15 импульс (лонг)",
    "fair6_rvrk70_mxri_1300_resup45_fade_short": "MX/RI 13:00 RV_rank≥0.70 ALL6 AIR≥+45бп возврат (шорт)",
    "fair6_sysup_mxri_1500_resup80_cont_long": "MX/RI 15:00 ALL6 EW>15 AIR≥+80бп импульс (лонг)",
    "eq_air_lobeta_rvrk70_1100_fade_long": "Акции 11:00 бета≤0.85 RV_rank≥0.70 AIR≤-100бп выкуп (лонг)",
    "fair6_rvr125_nofx4_1500_resup80_cont_long": "NOFX4 15:00 RV_ratio≥1.25 ALL6 AIR≥+80бп импульс (лонг)",
    "eq_air_hibeta_sysup_mktrv40_1600_cont_long": "Акции 16:00 спокойный рынок mktRV≤0.40 бета≥1.15 AIR импульс (лонг)",
    "eq_air_allb_sysup_mktrv65_1300_fade_short": "Акции 13:00 волат. рынок mktRV≥0.65 AIR≥+100бп возврат (шорт)",
    "fair6_mktrvr115_mxri_1100_resdn45to80_fade_long": "MX/RI 11:00 MKTRVR≥1.15 ALL6 AIR∈(-80,-45]бп выкуп (лонг)",
    "eq_mktrv40_nofx4_1600_resup45to80_fade_short": "NOFX4 16:00 спокойные акции mktRV≤0.40 AIR∈[+45,+80)бп откат (шорт)",
    "eq_prewew50_gdsv_1600_resup45_fade_short": "GD/SV 16:00 после падения акций≤-50бп AIR≥+45бп откат (шорт)",
    "forts_prewew50_sicr_1530_resdn45_cont_short": "Si/CR 15:30 после роста ALL6≥+50бп AIR≤-45бп импульс (шорт)",
    "eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long": "Акции 17:00 MKTRVR≥1.15 бета≥1.15 AIR∈(-100,-60]бп выкуп (лонг)",
    "fpew50_all6_1030_resup45_fade_short": "ALL6 10:30 после падения ALL6≤-50бп AIR≥+45бп откат (шорт)",
    "fpew50_mxri_1400_resdn45_cont_short": "MX/RI 14:00 после падения ALL6≤-50бп AIR≤-45бп импульс (шорт)",
    "fpew50_sysdn_eq_1800_resup100_fade_short": "Акции 18:00 после падения ALL6≤-50бп EW≤-20 AIR≥+100бп откат (шорт)",
    "fprsj_lo10_nofx4_1730_resdn80_cont_short": "NOFX4 17:30 после ALL6 RSJ_med≤-0.10 AIR≤-80бп импульс (шорт)",
    "ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short": "Акции 18:00 спред гэпа E−MXRI≤-25бп бета≥1.15 AIR откат (шорт)",
    "ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long": "Акции 12:00 дисперсия E−F≤-0.25 EW≤-20 бета≥1.15 AIR выкуп (лонг)",
    "ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short": "Акции 18:00 safe-haven спред гэпа≤-50 RES≥+120 откат (шорт)",
    "e_or60_clv65_gdsv_1630_resup45_fade_short": "GD/SV 16:30 CLV открытия акций≥0.65 AIR≥+45 откат (шорт)",
    "cs_skew_chg50_hb115_eq_1400_resup100_fade_short": "Акции 14:00 скачок асимметрии≥+0.50 бета≥1.15 AIR откат (шорт)",
    "fm9_br34_sysup_eq_1600_resup60to100_cont_long": "Акции 16:00 утр. широта FORTS≤0.34 AIR∈[+60,+100) импульс (лонг)",
    "e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short": "Si/CR 16:00 сдвиг CLV открытия акций≤-0.20 AIR≥+45 откат (шорт)",
    "e_or60_clv_chg_up20_all6_1630_resdn80_cont_short": "ALL6 16:30 сдвиг CLV открытия акций≥+0.20 AIR≤-80 импульс (шорт)",
    "ecoh65_hb115_sysup_eq_1500_resup60to100_cont_long": "Акции 15:00 синхронность≥0.65 бета≥1.15 AIR∈[+60,+100) импульс (лонг)",
    "ecurv_hi08_gdsv_1600_resdn45to80_cont_short": "GD/SV 16:00 выпуклость пути акций≥+0.08 AIR∈(-80,-45] импульс (шорт)",
    "eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short": "Акции 18:00 ниже IB≤-0.25 перекос med−mean≤-10 AIR∈[+60,+100) откат (шорт)",
    "eib_up25_mm_lo10_allb_sysup_eq_1600_resup60to100_cont_long": "Акции 16:00 выше IB≥+0.25 перекос med−mean≤-10 AIR∈[+60,+100) импульс (лонг)",
    "fewer_lo30_hb115_sysup_eq_1500_resup60to100_cont_long": "Акции 15:00 вязкий FORTS EW ER≤0.30 бета≥1.15 AIR∈[+60,+100) импульс (лонг)",
    "ewick_lo20_hb115_eq_1800_resup100_fade_short": "Акции 18:00 асимметрия теней≤-0.20 бета≥1.15 AIR≥+100 откат (шорт)",
    "fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short": "Акции 14:00 F_ib≥+0.25 EF_coh≥+0.15 бета≥1.15 AIR≤-100 импульс (шорт)",
    "efwk_lo20_nofx4_1130_resup45to80_fade_short": "NOFX4 11:30 расхождение теней E−F≤-0.20 AIR∈[+45,+80) откат (шорт)",
    "fib_dn25_efcurv_lo08_eq_1800_resup100_fade_short": "Акции 18:00 F_ib≤-0.25 EF_curve≤-0.08 AIR≥+100 откат (шорт)",
    "fgdsi_hi20_mxri_1410_resup80_fade_short": "MX/RI 14:10 площадь Леви GD→Si≥+0.20 AIR≥+80 откат (шорт)",
    "fmxri_hi25_lb85_eq_1800_resup100_fade_short": "Акции 18:00 бета≤0.85 площадь Леви MX→RI≥+0.25 AIR≥+100 откат (шорт)",
    "fmetfx_n30_mxri_1700_resdn45_fade_long": "MX/RI 17:00 нормир. клин металлы−FX≥+0.30 AIR≤-45 откат (лонг)",
    "fsicr30_all6_1730_rawdn80_cont_short": "ALL6 17:30 спред Si−CR≥+30 б.п. RAW≤-80 импульс (шорт)",
    "fhmxri10_hb115_sysdn_eq_1700_resup60to100_fade_short": "Акции 17:00 потенциал Ходжа MX−RI≥+0.10 бета≥1.15 AIR∈[+60,+100) откат (шорт)",
    "hsicr12_gdsv_1740_rawdn80_cont_short": "GD/SV 17:40 потенциал Ходжа Si−CR≤-0.12 RAW≤-80 импульс (шорт)",
    "hgmetfx30_eq_1300_resup100_fade_short": "Акции 13:00 разрыв Ходж−клин металлы−FX≥+0.30 AIR≥+100 откат (шорт)",
    "hgsicr25_nomx5_1330_resdn45_fade_long": "NOMX5 13:30 разрыв Ходж−клин Si−CR≤-0.25 AIR≤-45 откат (лонг)",
    "efposd28_hb115_eq_1600_resup60to100_cont_long": "Акции 16:00 E↔F позиция в диапазоне≥+0.28 бета≥1.15 AIR∈[+60,+100) импульс (лонг)",
    "fhgeqfxc2_20_nofx4_1630_resdn80_cont_short": "NOFX4 16:30 сдвиг 2ч Ходж−клин EQ−FX≥+0.20 AIR≤-80 импульс (шорт)",
    "eoildom25_sysdn_eq_1800_resdn100_fade_long": "Акции 18:00 E_OIL−E_DOM≤-0.25 рынок≤-20 AIR≤-100 откат (лонг)",
    "emetgdsvc1_20_mxri_1400_rawdn45_cont_short": "MX/RI 14:00 сдвиг 1ч E_MET−GD/SV≤-0.20 RAW≤-45 импульс (шорт)",
    "edommxri25_gdsv_1600_rawup45_fade_short": "GD/SV 16:00 E_DOM−MX/RI≤-0.25 RAW≥+45 откат (шорт)",
    "ebnkmet30_lb85_eq_1200_resdn100_fade_long": "Акции 12:00 бета≤0.85 E_BANK−E_MET≤-0.30 AIR≤-100 откат (лонг)",
    "fmfp_c1_hi30_sup_eq_1800_resup100_fade_short": "Акции 18:00 сдвиг 1ч F_MET−F_FX pos≥+0.30 рынок≥+20 AIR≥+100 откат (шорт)",
    "emoil25_hb115_sup_eq_1800_resup100_fade_short": "Акции 18:00 бета≥1.15 E_MET−E_OIL≥+0.25 рынок≥+20 AIR≥+100 откат (шорт)",
    "fhv25p30_nofx4_1100_resdn45_fade_long": "NOFX4 11:00 F_hv25−F_lv25 pos≥+0.30 AIR≤-45 откат (лонг)",
    "ehv60c2_n20_sysdn_eq_1600_resup60to100_fade_short": "Акции 16:00 сдвиг 2ч E_hv60−E_lv60≤-0.20 рынок≤-20 AIR∈[+60,+100) откат (шорт)",
    "ehv60p30_sysdn_eq_1300_resdn100_fade_long": "Акции 13:00 E_hv60−E_lv60 pos≤-0.30 рынок≤-20 AIR≤-100 откат (лонг)",
    "emethvc1_20_lb85_eq_1200_resdn100_fade_long": "Акции 12:00 бета≤0.85 сдвиг 1ч E_MET HV60−LV60≥+0.20 AIR≤-100 откат (лонг)",
    "efoilflv25p30_hb115_sup_eq_1500_resup60to100_cont_long": "Акции 15:00 бета≥1.15 E_OIL−F_lv25 pos≥+0.30 рынок≥+20 AIR∈[+60,+100) (лонг)",
    "fhv25c2_20_all6_1300_resdn80_fade_long": "ALL6 13:00 сдвиг 2ч F_hv25−F_lv25≥+0.20 AIR≤-80 откат (лонг)",
    "fhv25ffxc2_20_nofx4_1700_airdn45_fade_long": "NOFX4 17:00 сдвиг 2ч F_hv25−F_fx≥+0.20 AIR≤-45 откат (лонг)",
    "efhv60fmetc1_20_hb115_eq_1600_resup60to100_cont_long": "Акции 16:00 бета≥1.15 сдвиг 1ч E_hv60−F_met≥+0.20 AIR∈[+60,+100) (лонг)",
    "eoilhvfhvc2_n20_all6_1500_airup80_cont_long": "ALL6 15:00 сдвиг 2ч E_OIL_hv60−F_hv25≤-0.20 AIR≥+80 (лонг)",
    "flv25fmedc1_n20_nofx4_1410_rawdn45_cont_short": "NOFX4 14:10 сдвиг 1ч F_lv25−F_med≤-0.20 RAW≤-45 (шорт)",
    "emethvfsv_c1_p20_all6_1500_airup80_cont_long": "ALL6 15:00 сдвиг 1ч E_MET_hv60−F_SV≥+0.20 AIR≥+80 (лонг)",
    "emethvfrip30_sup_eq_1400_resup100_fade_short": "Акции 14:00 E_MET_hv60−F_RI pos≤-0.30 рынок≥+20 AIR≥+100 откат (шорт)",
    "fhv25frip_c1_p25_nofx4_1530_rawdn80_cont_short": "NOFX4 15:30 сдвиг 1ч F_hv25−F_RI pos≥+0.25 RAW≤-80 (шорт)",
    "eoilfgdc1_n20_eq_1400_resup100_fade_short": "Акции 14:00 сдвиг 1ч E_OIL−F_GD≤-0.20 AIR≥+100 откат (шорт)",
    "efoilhvfhvc2_p20_lb85_eq_1400_resdn100_cont_short": "Акции 14:00 бета≤0.85 сдвиг 2ч E_OIL_hv60−F_hv25≥+0.20 AIR≤-100 (шорт)",
    "fmxrimetval30_hb115_eq_1700_resup100_cont_long": "Акции 17:00 бета≥1.15 TPO F_MXRI−F_MET≥+0.30 AIR≥+100 (лонг)",
    "fsicr_sc25_mxri_1700_rawdn45_cont_short": "MX/RI 17:00 семиковариация SI/CR≥+0.25 RAW≤-45 (шорт)",
    "flvfcroa30_mxri_1700_airdn45_fade_long": "MX/RI 17:00 асимметрия F_lv25−F_CR≥+0.30 AIR≤-45 откат (лонг)",
    "pdfgdmed_rsj25_nofx4_1200_p1830_airdn80_cont_short": "FORTS 12:00 prev_day RSJ F_GD−med≥+0.25 AIR≤-80 (шорт)",
    "r2emetdom_oa30_gdsv_1700_airup45_fade_short": "GD/SV 17:00 2д асимметрия E_MET−E_DOM≥+0.30 AIR≥+45 откат (шорт)",
    "pdfmxrimet_oa30_lb85_sdn_eq_1700_resdn100_fade_long": "Акции 17:00 бета≤0.85 SDN prev_day F_MXRI−F_MET≤-0.30 откат (лонг)",
    "pdbanksicvv_n30_nofx4_1500_airup80_cont_long": "FORTS 15:00 prev_day CVV E_BANK−F_SI≤-0.30 AIR≥+80 (лонг)",
    "r2ehvlv_rsj30_all6_1600_airdn45_fade_long": "FORTS 16:00 2д RSJ E_hv60−lv60≤-0.30 AIR≤-45 откат (лонг)",
    "pdmetfsi_oa30_hb115_sup_eq_1600_resup100_cont_long": "Акции 16:00 бета≥1.15 SUP prev_day E_MET−F_SI≤-0.30 AIR≥+100 (лонг)",
    "pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short": "Акции 15:00 SDN prev_day RSJ F_hv25−lv25≤-0.30 AIR≤-100 (шорт)",
    "r2efmetfri_pvp40_hb115_eq_1800_resdn100_fade_long": "Акции 18:00 бета≥1.15 2д PVP E_MET−F_RI≥+0.40 AIR≤-100 откат (лонг)",
    "pdflv25fri_udvr50_nofx4_1600_airdn80_cont_short": "FORTS 16:00 prev_day UDVR F_lv25−F_RI≥+0.50 AIR≤-80 (шорт)",
    "pdfcr_cvv30_mxri_1300_airup45_fade_short": "MX/RI 13:00 prev_day CVV F_CR−med≤-0.30 AIR≥+45 откат (шорт)",
    "pdoilgd_udvr50_nofx4_1100_airdn45_fade_long": "FORTS 11:00 prev_day UDVR E_OIL−F_GD≤-0.50 AIR≤-45 откат (лонг)",
    "pdoilsv_rngc30_lb85_sdn_eq_1200_resdn100_fade_long": "Акции 12:00 бета≤0.85 SDN prev_day RNGC E_OIL−F_SV≥+0.30 откат (лонг)",
    "pdfgdmed_pdd35_all6_1400_airup45_cont_long": "FORTS 14:00 prev_day PDD F_GD−med≤-0.35 AIR≥+45 (лонг)",
    "r2ehvlv_ptim35_allb_sdn_eq_1500_resup100_fade_short": "Акции 15:00 SDN 2д PTIM E_hv60−lv60≥+0.35 AIR≥+100 откат (шорт)",
    "r2efmetfcr_udvr50_allb_eq_1500_resup100_cont_long": "Акции 15:00 2д UDVR E_MET−F_CR≥+0.50 AIR≥+100 (лонг)",
    "pdflv25fcr_ulca30_nofx4_1410_airdn45_cont_short": "FORTS 14:10 prev_day ULCA F_lv25−F_CR≥+0.30 AIR≤-45 (шорт)",
    "r2fhv25fri_pdd35_allb_eq_1300_resup100_fade_short": "Акции 13:00 2д PDD F_hv25−F_RI≤-0.35 AIR≥+100 откат (шорт)",
    "r2fhv25fri_ulca30_lb85_eq_1400_resdn100_cont_short": "Акции 14:00 бета≤0.85 2д ULCA F_hv25−F_RI≤-0.30 AIR≤-100 (шорт)",
    "pdoilfsv_ulca30_lb85_sdn_eq_1100_resdn100_cont_long": "Акции 11:00 бета≤0.85 SDN prev_day ULCA E_OIL−F_SV≤-0.30 AIR≤-100 (лонг)",
    "pdoilfgd_omga30_lb85_sdn_eq_1700_resdn100_cont_long": "Акции 17:00 бета≤0.85 SDN prev_day OMGA E_OIL−F_GD≤-0.30 AIR≤-100 (лонг)",
    "r2emetdom_rlva30_allb_eq_1700_resdn100_cont_long": "Акции 17:00 2д RLVA E_MET−E_DOM≥+0.30 AIR≤-100 (лонг)",
    "r2efdom_fcr_qcur30_allb_eq_1700_resdn100_cont_long": "Акции 17:00 2д QCUR E_DOM−F_CR≥+0.30 AIR≤-100 (лонг)",
    "pdflv25_fcr_mbal20_allb_eq_1700_resup100_fade_short": "Акции 17:00 prev_day MBAL F_lv25−F_CR≤-0.20 AIR≥+100 откат (шорт)",
    "r2efbnk_fmx_rlva30_allb_eq_1600_resup100_cont_long": "Акции 16:00 2д RLVA E_BANK−F_MX≥+0.30 AIR≥+100 (лонг)",
    "r2emetdom_qcur30_all6_1740_airdn45_cont_short": "FORTS 17:40 ALL6 2д QCUR E_MET−E_DOM≤-0.30 AIR≤-45 (шорт)",
    "pdfhv25_fri_qcur30_allb_eq_1500_resup100_cont_long": "Акции 15:00 prev_day QCUR F_hv25−F_RI≤-0.30 AIR≥+100 (лонг)",
    "pdoilfcr_ctvr15_hb115_sup_eq_1700_resup100_fade_short": "Акции 17:00 HB115 SUP prev_day CTVR E_OIL−F_CR≥+0.15 AIR≥+100 откат (шорт)",
    "pdflv25fcr_mlva20_allb_eq_1300_resdn100_fade_short": "Акции 13:00 prev_day MLVA F_lv25−F_CR≥+0.20 AIR≤-100 откат (шорт)",
    "pdoilfcr_qcur30_all6_1030_airup45_fade_short": "FORTS 10:30 ALL6 prev_day QCUR E_OIL−F_CR≤-0.30 AIR≥+45 откат (шорт)",
    "r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short": "FORTS 16:30 NOFX4 2д L4SD E_OIL−E_MET≤-0.25 AIR≥+45 откат (шорт)",
    "r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short": "FORTS 16:30 NOFX4 2д SLVA F_lv25−F_CR≤-0.20 AIR≤-45 (шорт)",
    "pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short": "FORTS 15:30 ALL6 prev_day DRTM E_DOM−F_CR≥+0.25 AIR≤-45 (шорт)",
    "pdebnkmet_cos425_nofx4_1740_airdn45_cont_short": "FORTS 17:40 NOFX4 prev_day COS4 E_BANK−E_MET≥+0.25 AIR≤-45 (шорт, 60м)",
    "r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short": "FORTS 15:30 ALL6 2д EX4T F_lv25−F_SI≤-0.25 AIR≤-45 (шорт)",
    "r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short": "FORTS 18:00 NOFX4 2д EX3T E_BANK−F_MX≥+0.25 AIR≥+45 откат (шорт, 30м)",
    "pdeoilmet_qcur30_nofx4_1530_airup45_cont_long": "FORTS 15:30 NOFX4 prev_day QCUR E_OIL−E_MET≥+0.30 AIR≥+45 (лонг)",
    "r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long": "Акции 12:00 LB85 SDN 2д EXLV hv60−lv60≥+0.20 AIR≤-100 откат (лонг)",
    "pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long": "Акции 16:00 prev_day SIN6 F_hv25−F_RI≤-0.25 AIR≥+100 (лонг)",
    "pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short": "Акции 13:00 HB115 SUP prev_day CHRA E_BANK−F_SI≤-0.25 AIR≥+100 откат (шорт)",
    "r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long": "FORTS 15:00 NOFX4 2д L4SD E_OIL−E_MET≥+0.25 AIR≥+45 (лонг)",
    "pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long": "Акции 16:00 prev_day DDS3 F_lv25−F_SI≥+0.25 AIR≥+100 (лонг)",
    "r2emetdom_brs425_all6_1430_airdn45_fade_long": "FORTS 14:30 ALL6 2д BRS4 E_MET−E_DOM≥+0.25 AIR≤-45 откат (лонг, 60м)",
    "pdefdom_fri_lga225_nofx4_1530_airup45_cont_long": "FORTS 15:30 NOFX4 prev_day LGA2 E_DOM−F_RI≤-0.25 AIR≥+45 (лонг)",
    "pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short": "FORTS 15:30 NOFX4 prev_day LGT3 E_OIL−F_CR≥+0.25 AIR≤-45 (шорт)",
    "pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short": "FORTS 16:30 NOFX4 prev_day COS6 E_BANK−F_MX≥+0.15 AIR≥+45 откат (шорт)",
    "pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short": "Акции 17:00 prev_day CRRS E_MET−F_MX≥+0.25 AIR≥+100 откат (шорт, 100м)",
    "pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long": "Акции 12:00 LB85 SDN prev_day ENAC E_BANK−F_SI≤-0.25 AIR≤-100 откат (лонг)",
    "r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short": "FORTS 16:30 ALL6 2д EXL4 E_BANK−F_MX≥+0.25 AIR≤-45 (шорт)",
    "r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long": "Акции 17:00 2д COS6 E_BANK−F_CR≥+0.15 AIR≤-100 откат (лонг, 100м)",
    "r2efdid_cvm125_allb_eq_1800_resdn100_fade_long": "Акции 18:00 2д CVM1 EF DiD≤-0.25 AIR≤-100 откат (лонг, 40м)",
    "pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long": "Акции 17:00 prev_day L1AC3 F_MX−med≤-0.25 AIR≤-100 откат (лонг, 100м)",
    "pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long": "FORTS 15:30 NOFX4 prev_day QTLC2 E_MET−F_RI≤-0.25 AIR≥+45 (лонг)",
    "r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short": "FORTS 17:00 NOFX4 2д ECA2S E_OIL−E_MET≥+0.25 AIR≥+45 откат (шорт, 100м)",
    "r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long": "Акции 15:00 2д DDAC3 E_OIL−F_RI≤-0.25 AIR≥+100 (лонг, 120м)",
    "pdflv25_fgd_trc225_nofx4_1530_airdn45_cont_short": "FORTS 15:30 NOFX4 prev_day TRC2 F_LV25−F_GD≤-0.25 AIR≤-45 (шорт, 120м)",
    "pdefoil_fgd_ruac225_hb115_sup_eq_1800_resup100_fade_short": "Акции 18:00 HB115 SUP prev_day RUAC2 E_OIL−F_GD≥+0.25 AIR≥+100 откат (шорт, 40м)",
    "r2flv25_fsi_exls420_allb_eq_1600_resup100_cont_long": "Акции 16:00 2д EXLS4 F_LV25−F_SI≥+0.20 AIR≥+100 (лонг, 120м)",
    "pdefbnk_fcr_rc3sq20_nofx4_1530_airdn45_cont_short": "FORTS 15:30 NOFX4 prev_day RC3SQ E_BANK−F_CR≥+0.20 AIR≤-45 (шорт, 120м)",
    "pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short": "FORTS 12:00 NOFX4 prev_day RMS2S F_LV25−F_GD≤-0.20 AIR≤-45 (шорт, 120м)",
    "pdeoilmet_p2em10_nofx4_1130_airup45_fade_short": "FORTS 11:30 NOFX4 prev_day P2EM E_OIL−E_MET≤-0.10 AIR≥+45 откат (шорт, 120м)",
    "r2efmet_fsv_p2eab15_allb_eq_1400_resdn100_cont_short": "Акции 14:00 2д P2EAB E_MET−F_SV≤-0.15 AIR≤-100 (шорт, 120м)",
    "r2fcr_med_hjcrc150_allb_eq_1200_resup100_cont_long": "Акции 12:00 2д HJCRC F_CR−med≥+1.50 AIR≥+100 (лонг, 120м)",
    "pdfhv25_fgd_qdcms25_hb115_eq_1400_resup100_fade_short": "Акции 14:00 HB115 prev_day QDCMS F_HV25−F_GD≤-0.25 AIR≥+100 откат (шорт, 120м)",
    "ng_thu_1730_mom_long": "NG четверг 17:30 МСК: импульс EIA/NYMEX (лонг)",
    "ng_thu_1730_mom_short": "NG четверг 17:30 МСК: импульс EIA/NYMEX (шорт)",
    "mx_thu_1630_mom_long": "MX четверг 16:30 МСК: импульс пред-США (лонг)",
    "mx_thu_1630_mom_short": "MX четверг 16:30 МСК: импульс пред-США (шорт)",
    "cbr_presser_1600_mom_long": "Пресс-конференция ЦБ РФ 16:00 МСК: импульс (лонг)",
    "cbr_presser_1600_mom_short": "Пресс-конференция ЦБ РФ 16:00 МСК: импульс (шорт)",
    "cpi_0830et_pre60_fade_long": "CPI США 08:30 ET: откат предрелиза 60м (лонг)",
    "cpi_0830et_pre60_fade_short": "CPI США 08:30 ET: откат предрелиза 60м (шорт)",
    "uk_cpi_0700uk_pre30_fade_long": "CPI Великобритании 07:00 UK: откат предрелиза 30м (лонг)",
    "uk_cpi_0700uk_pre30_fade_short": "CPI Великобритании 07:00 UK: откат предрелиза 30м (шорт)",
    "okx_moex_basis_z_mr_long": "Кросс-биржа OKX↔MOEX: дисконт базиса Z≤-2.5 (лонг)",
    "okx_moex_basis_z_mr_short": "Кросс-биржа OKX↔MOEX: премия базиса Z≥+2.5 (шорт)",
    "okx_moex_fast_basis_rsj_long": "OKX↔MOEX быстрый базис 12ч × RSJ≤0 (лонг)",
    "okx_moex_fast_basis_rsj_short": "OKX↔MOEX быстрый базис 12ч × RSJ≤0 (шорт)",
    "okx_moex_basis_jump_mr_long": "OKX↔MOEX скачок базиса 10м от нормы (лонг)",
    "okx_moex_basis_jump_mr_short": "OKX↔MOEX скачок базиса 10м от нормы (шорт)",
    "okx_moex_multicoin_basis_mr_long": "OKX↔MOEX синхронный базис ≥2 монет (лонг)",
    "okx_moex_multicoin_basis_mr_short": "OKX↔MOEX синхронный базис ≥2 монет (шорт)",
    "global_crypto_lead_lag_long": "Крипто OKX → MOEX/Neo: догон вверх (лонг)",
    "global_crypto_lead_lag_short": "Крипто OKX → MOEX/Neo: догон вниз (шорт)",
    "us_close_anchor_reversion_long": "Возврат Neo к якорю США (лонг)",
    "us_close_anchor_reversion_short": "Возврат Neo к якорю США (шорт)",
    "global_metal_anchor_divergence_long": "Расхождение металла Global → MOEX (лонг)",
    "global_metal_anchor_divergence_short": "Расхождение металла Global → MOEX (шорт)",
    "neo_basis_zscore_reversion_long": "Отклонение базиса Neo ниже нормы Z-score (лонг)",
    "neo_basis_zscore_reversion_short": "Отклонение базиса Neo выше нормы Z-score (шорт)",
    "local_crypto_venue_spread_long": "Тройной спред OKX/Neo/MOEX крипто (лонг)",
    "local_crypto_venue_spread_short": "Тройной спред OKX/Neo/MOEX крипто (шорт)",
    "okx_funding_crowding_fade_long": "Разгрузка шортов OKX по фандингу (лонг)",
    "okx_funding_crowding_fade_short": "Разгрузка лонгов OKX по фандингу (шорт)",
    "synthetic_rub_metal_parity_long": "Синтетика рублёвого золота/серебра ниже паритета (лонг)",
    "synthetic_rub_metal_parity_short": "Синтетика рублёвого золота/серебра выше паритета (шорт)",
    "us_premarket_neo_lead_lag_long": "Премаркет США → Neo: догон вверх (лонг)",
    "us_premarket_neo_lead_lag_short": "Премаркет США → Neo: догон вниз (шорт)",
    "us_cash_open_convergence_long": "Открытие США: сведение к VWAP/кэшу (лонг)",
    "us_cash_open_convergence_short": "Открытие США: сведение к VWAP/кэшу (шорт)",
    "asia_eu_handover_long": "Эстафета Азия/ЕС → MOEX (лонг)",
    "asia_eu_handover_short": "Эстафета Азия/ЕС → MOEX (шорт)",
    "post_clearing_us_catchup_long": "После клиринга: догон за миром (лонг)",
    "post_clearing_us_catchup_short": "После клиринга: догон за миром (шорт)",
    "weekend_neo_anchor_fade_long": "Выходной дрейф Neo ниже якоря США (лонг)",
    "weekend_neo_anchor_fade_short": "Выходной дрейф Neo выше якоря США (шорт)",
    "contour_premium_dislocation_long": "Перекос контура РФ (лонг)",
    "contour_premium_dislocation_short": "Перекос контура РФ (шорт)",
    "global_commodity_lead_moex_lag_long": "Лаг сырья Global → MOEX (лонг)",
    "global_commodity_lead_moex_lag_short": "Лаг сырья Global → MOEX (шорт)",
    "spot_perp_basis_dislocation_long": "Перекос базиса вечного фьюча (лонг)",
    "spot_perp_basis_dislocation_short": "Перекос базиса вечного фьюча (шорт)",
    "perpetual_funding_extreme_long": "Экстремум фандинга (лонг)",
    "perpetual_funding_extreme_short": "Экстремум фандинга (шорт)",
    "sector_leader_follower_lag_long": "Секторный догон лидера (лонг)",
    "sector_leader_follower_lag_short": "Секторный догон лидера (шорт)",
    "cross_asset_catchup_long": "Кросс-активный догон (лонг)",
    "cross_asset_catchup_short": "Кросс-активный догон (шорт)",
    "price_volume_range_combo_long": "Импульс цены и объёма (лонг)",
    "price_volume_range_combo_short": "Импульс цены и объёма (шорт)",
    "candle_range_spike": "Расширение диапазона свечи",
    "orderbook_spoofing_ask_pull": "Снятие крупного оффера",
    "orderbook_spoofing_bid_pull": "Снятие крупного бида",
    "price_near_limit_band": "Цена у планки биржи",
    "futures_basis_momentum": "Импульс базиса фьючерса",
    "futures_curve_kink": "Излом кривой фьючерсов",
    "calendar_spread_dislocation": "Перекос календарного спреда",
    "lead_lag_divergence": "Дивергенция лидер–ведомый",
    "roll_migration_anomaly": "Аномалия перекладки ОИ",
    "term_premium_shock": "Шок срочной премии",
    "bond_maturity_convergence": "Сближение ОФЗ к погашению",
    "stop_sweep_above": "Снятие стопов сверху",
    "stop_sweep_below": "Снятие стопов снизу",
    "liquidity_vacuum": "Вакуум ликвидности",
    "mean_reversion_stretch": "Перерастяжение к среднему",
    "opening_drive": "Утренний импульс",
    "momentum_burst": "Импульсный разгон",
    "absorption": "Поглощение объёма",
    "tape_aggression": "Агрессия в ленте",
    "spoofing_fade": "Ложная плотность",
    "futures_positioning": "Позиционирование фьючерсов",
    "daily_futures_position_report": "Отчёт позиций FORTS",
    "market_session_open": "Открытие сессии",
    "market_session_close": "Закрытие сессии",
    "market_session_break_start": "Начало клиринга",
    "market_session_break_end": "Окончание клиринга",
}

INFORMATIONAL_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "market_session_open",
        "market_session_close",
        "market_session_break_start",
        "market_session_break_end",
        "daily_futures_position_report",
        "premarket_briefing",
        "morning_plan",
    }
)


def signal_type_label_ru(signal_type: str) -> str:
    raw = (signal_type or "").strip()
    if not raw:
        return "Сигнал"
    mapped = _SIGNAL_TYPE_RU.get(raw.lower())
    if mapped:
        return mapped
    if any("\u0400" <= ch <= "\u04ff" for ch in raw):
        return raw
    return raw.replace("_", " ").capitalize()


def infer_signal_direction(
    signal_type: str,
    *,
    explicit_direction: str = "",
    delta_obi: float | None = None,
    summary_ru: str = "",
) -> str:
    """Infer 'long', 'short', or '' from explicit direction, signal type, OBI delta, or summary."""
    exp = (explicit_direction or "").strip().lower()
    if exp in {"long", "up", "buy", "вверх", "покупка"}:
        return "long"
    if exp in {"short", "down", "sell", "вниз", "продажа"}:
        return "short"

    st = (signal_type or "").strip().lower()
    if st.endswith("_long") or "bear_trap" in st or "stop_sweep_below" in st:
        return "long"
    if st.endswith("_short") or "bull_trap" in st or "stop_sweep_above" in st:
        return "short"

    if delta_obi is not None:
        if delta_obi > 0.05:
            return "long"
        if delta_obi < -0.05:
            return "short"

    low = (summary_ru or "").lower()
    if any(cue in low for cue in ("выросла", "покупател", "вверх", "рост ", "лонги")):
        return "long"
    if any(cue in low for cue in ("снизилась", "упала", "продавц", "вниз", "шорты")):
        return "short"
    return ""


@dataclass(frozen=True, slots=True)
class RecentDeliveredSignal:
    ticker: str
    signal_type: str
    direction: str  # "long" | "short" | ""
    delivered_at_msk: str
    best_return_pct: float | None = None
    summary: str = ""


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_recent_signals_html(
    items: Sequence[RecentDeliveredSignal],
    *,
    limit: int = 5,
    ticker_filter: str = "",
) -> str:
    cap = max(1, min(10, int(limit)))
    shown = list(items)[:cap]
    tf = (ticker_filter or "").upper().strip()
    if not shown:
        if tf:
            return (
                f"<b>📡 Последние сигналы · {html.escape(tf)}</b>\n"
                f"• По тикеру <code>{html.escape(tf)}</code> доставленных сигналов пока нет."
            )
        return (
            "<b>📡 Последние доставленные сигналы</b>\n"
            "• В базе пока нет доставленных сигналов."
        )
    header = (
        f"<b>📡 Последние сигналы · {html.escape(tf)} ({len(shown)})</b>"
        if tf
        else f"<b>📡 Последние сигналы ({len(shown)})</b>"
    )
    lines = [header]
    for item in shown:
        d = (item.direction or "").lower()
        dot = "🟢" if d in {"long", "up", "buy", "вверх"} else ("🔴" if d in {"short", "down", "sell", "вниз"} else "⚪")
        lbl = html.escape(signal_type_label_ru(item.signal_type))
        ts = html.escape(item.delivered_at_msk or "")
        if item.best_return_pct is None:
            ret_txt = "<i>в оценке</i>"
        else:
            pct_s = _fmt_pct_2(item.best_return_pct)
            ret_txt = f"<b>{pct_s}</b>" if item.best_return_pct >= -0.005 else pct_s
        lines.append(f"{dot} <b>{html.escape(item.ticker)}</b> · {lbl}\n   <code>{ts}</code> · результат: {ret_txt}")
    return "\n".join(lines)
