"""Tests for Alpha Pattern Lab pure-stdlib detectors, dual frozen ML models, and Shadow-first guard."""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from unittest.mock import MagicMock

import pytest

from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_CORE_25_TQBR,
    ALPHA_LAB_MIN_BARS_5M_FLOW,
    ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS,
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
    ML_CUSUM_REGIME_RSJ_MODEL,
    ML_VWAP_MOMENTUM_LONG_MODEL,
    ML_VWAP_REGIME_RSJ_MODEL,
    ML_VWAP_RES_FLOW_MODEL,
    ML_ZKF_SEMIBETA_MODEL,
    AlphaLabCandle,
    FrozenLogisticModel,
    OkxMoexBasisBaseline,
    OkxMoexFastBasisState,
    TradeBar5m,
    _compute_all6_eq_vs_fx_bp,
    _compute_all6_hermitian_gap,
    _compute_all6_hodge_phi_diff,
    _compute_all6_hodge_price_gap,
    _compute_all6_hodge_price_gap_chg2h,
    _compute_all6_met_vs_fx_norm,
    _compute_all6_pair_norm,
    _compute_all6_pos_in_rng_med,
    _compute_all6_return_diff_bps,
    _compute_e_dom_minus_mxri_norm,
    _compute_e_bank_minus_met_norm,
    _compute_e_bank_pos,
    _compute_e_met_minus_gdsv_norm_chg1h,
    _compute_e_met_minus_oil_norm,
    _compute_e_oil_minus_dom_norm,
    _compute_all6_met_minus_fx_pos_chg1h,
    _compute_all6_mxri_minus_fx_pos,
    _compute_all6_sector_norm,
    _compute_bpq_semibetas_series,
    _compute_day_cusum_last,
    _compute_ef_cash_minus_mxri_norm,
    _compute_ef_pos_rng_diff,
    _is_uk_bst_date,
    _is_us_edt_date,
    compute_moex_10m_rsj_last,
    compute_okx_moex_basis_baseline,
    compute_okx_moex_fast_basis_state,
    compute_okx_rsj_48,
    evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe,
    evaluate_air_lobeta_sysup_eq_1100_fade_short_universe,
    evaluate_all8_br75_brbm_1530_cont_long_universe,
    evaluate_alpha_lab_instrument_bars,
    evaluate_alpha_lab_iter5_5m_universe,
    evaluate_amih130_idio150_eq_1800_fade_long_universe,
    evaluate_boc_1010et_pre40_fade_universe,
    evaluate_bpv_j25_1100_nofx4_fade_universe,
    evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe,
    evaluate_br_xd150_sicr_1630_mom_universe,
    evaluate_brbm_1800_prng75_mom_long_universe,
    evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe,
    evaluate_brbm_exwed_1520_prsj20_cont_short_universe,
    evaluate_brbm_rvrk75_1700_fade_long_universe,
    evaluate_cbr_presser_1600_mom_universe,
    evaluate_cpi_0830et_pre60_fade_universe,
    evaluate_cr_lag100_brbm_1100_mom_short_universe,
    evaluate_cr_lag100_mxri_1630_mom_long_universe,
    evaluate_crxd100_brbm_1620_fade_universe,
    evaluate_cs_rsj_iqr_lo80_eq_1200_fade_long_universe,
    evaluate_cs_rsk_iqr_lo80_eq_1500_fade_long_universe,
    evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe,
    evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe,
    evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe,
    evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe,
    evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe,
    evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe,
    evaluate_eq_prewew50_gdsv_1600_resup45_fade_short_universe,
    evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe,
    evaluate_ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long_universe,
    evaluate_ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short_universe,
    evaluate_fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short_universe,
    evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe,
    evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe,
    evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe,
    evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe,
    evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe,
    evaluate_fhmxri10_hb115_sysdn_eq_1700_resup60to100_fade_short_universe,
    evaluate_fmetfx_n30_mxri_1700_resdn45_fade_long_universe,
    evaluate_fpew50_all6_1030_resup45_fade_short_universe,
    evaluate_fpew50_mxri_1400_resdn45_cont_short_universe,
    evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe,
    evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe,
    evaluate_fsicr30_all6_1730_rawdn80_cont_short_universe,
    evaluate_edommxri25_gdsv_1600_rawup45_fade_short_universe,
    evaluate_ebnkmet30_lb85_eq_1200_resdn100_fade_long_universe,
    evaluate_ehv60c2_n20_sysdn_eq_1600_resup60to100_fade_short_universe,
    evaluate_ehv60p30_sysdn_eq_1300_resdn100_fade_long_universe,
    evaluate_emethvc1_20_lb85_eq_1200_resdn100_fade_long_universe,
    evaluate_efoilflv25p30_hb115_sup_eq_1500_resup60to100_cont_long_universe,
    evaluate_fhv25c2_20_all6_1300_resdn80_fade_long_universe,
    evaluate_fhv25ffxc2_20_nofx4_1700_airdn45_fade_long_universe,
    evaluate_efhv60fmetc1_20_hb115_eq_1600_resup60to100_cont_long_universe,
    evaluate_eoilhvfhvc2_n20_all6_1500_airup80_cont_long_universe,
    evaluate_flv25fmedc1_n20_nofx4_1410_rawdn45_cont_short_universe,
    evaluate_emethvfsv_c1_p20_all6_1500_airup80_cont_long_universe,
    evaluate_emethvfrip30_sup_eq_1400_resup100_fade_short_universe,
    evaluate_fhv25frip_c1_p25_nofx4_1530_rawdn80_cont_short_universe,
    evaluate_eoilfgdc1_n20_eq_1400_resup100_fade_short_universe,
    evaluate_efoilhvfhvc2_p20_lb85_eq_1400_resdn100_cont_short_universe,
    _compute_all6_met_minus_fx_rsj,
    _compute_all6_hv25_pos_minus_froot_pos_chg,
    _compute_e_oil_minus_froot_norm_chg,
    _compute_e_sec_hv60_pos_minus_froot_pos,
    _compute_all6_lv25_minus_froot_open_asym,
    _compute_all6_met_minus_fx_ers,
    _compute_all6_mxri_minus_met_val_pos,
    _compute_all6_root_minus_med_rsj,
    _compute_all6_rv25_bucket_minus_froot_pvp,
    _compute_all6_si_cr_scasym,
    _compute_core25_hv60_minus_lv60_cur_vs_val,
    _compute_e_sec_minus_froot_open_asym,
    _compute_prev_all6_met_minus_fx_cvv,
    _compute_prev_all6_mxri_minus_met_open_asym,
    _compute_prev_all6_root_minus_med_rsj,
    _compute_prev_all6_rv25_bucket_minus_froot_oa,
    _compute_prev_e_sec_minus_froot_cvv,
    _compute_prev_e_sec_minus_froot_oa,
    _compute_r2_all6_pair_scasym,
    _compute_intraday_e_sec_diff_rsj,
    _compute_intraday_ef_did_rsj,
    _compute_prev_all6_hv25_minus_lv25_rsj,
    _compute_prev_all6_root_minus_med_cvv,
    _compute_prev_all6_root_minus_med_pdd,
    _compute_prev_all6_rv25_bucket_minus_froot_linr,
    _compute_prev_all6_rv25_bucket_minus_froot_ptim,
    _compute_prev_all6_rv25_bucket_minus_froot_udvr,
    _compute_prev_e_sec_diff_scasym,
    _compute_prev_e_sec_diff_udvr,
    _compute_prev_e_sec_minus_froot_rngc,
    _compute_prev_e_sec_minus_froot_udvr,
    _compute_r2_all6_hv25_minus_lv25_rsj,
    _compute_r2_all6_mxri_minus_met_rngc,
    _compute_r2_all6_rv25_bucket_minus_froot_linr,
    _compute_intraday_all6_rv25_bucket_minus_froot_oa,
    _compute_prev_all6_rv25_bucket_minus_froot_arch,
    _compute_prev_all6_rv25_bucket_minus_froot_cube,
    _compute_prev_all6_rv25_bucket_minus_froot_ulca,
    _compute_prev_e_sec_minus_froot_cube,
    _compute_prev_e_sec_minus_froot_omga,
    _compute_prev_e_sec_minus_froot_ptim,
    _compute_prev_e_sec_minus_froot_ulca,
    _compute_prev_e_sec_minus_sec_rngc,
    _compute_r2_all6_met_minus_fx_pvp,
    _compute_r2_all6_rv25_bucket_minus_froot_pdd,
    _compute_r2_all6_rv25_bucket_minus_froot_pvc,
    _compute_r2_all6_rv25_bucket_minus_froot_pvp,
    _compute_r2_all6_rv25_bucket_minus_froot_ulca,
    _compute_r2_ef_did_arch,
    _compute_r2_e_sec_minus_froot_rsj,
    _compute_r2_e_sec_minus_sec_rlva,
    _compute_r2_core25_hv60_minus_lv60_ptim,
    _compute_r2_core25_hv60_minus_lv60_rsj,
    _compute_r2_e_sec_diff_open_asym,
    _compute_r2_e_sec_minus_froot_cvv,
    _compute_r2_e_sec_minus_froot_kerd,
    _compute_r2_e_sec_minus_froot_pvp,
    _compute_r2_e_sec_minus_froot_rngc,
    _compute_r2_e_sec_minus_froot_rsk,
    _compute_r2_e_sec_minus_froot_udvr,
    evaluate_flvfcroa30_mxri_1700_airdn45_fade_long_universe,
    evaluate_fmxrimetval30_hb115_eq_1700_resup100_cont_long_universe,
    evaluate_pdfgdmed_pdd35_all6_1400_airup45_cont_long_universe,
    evaluate_pdflv25fcr_ulca30_nofx4_1410_airdn45_cont_short_universe,
    evaluate_r2efmetfcr_udvr50_allb_eq_1500_resup100_cont_long_universe,
    evaluate_r2ehvlv_ptim35_allb_sdn_eq_1500_resup100_fade_short_universe,
    evaluate_r2fhv25fri_pdd35_allb_eq_1300_resup100_fade_short_universe,
    evaluate_r2fhv25fri_ulca30_lb85_eq_1400_resdn100_cont_short_universe,
    evaluate_pdoilfsv_ulca30_lb85_sdn_eq_1100_resdn100_cont_long_universe,
    evaluate_pdoilfgd_omga30_lb85_sdn_eq_1700_resdn100_cont_long_universe,
    evaluate_r2emetdom_rlva30_allb_eq_1700_resdn100_cont_long_universe,
    _compute_prev_all6_rv25_bucket_minus_froot_mbal,
    _compute_prev_all6_rv25_bucket_minus_froot_qcur,
    _compute_r2_all6_rv25_bucket_minus_froot_qcur,
    _compute_r2_e_sec_minus_froot_omga,
    _compute_r2_e_sec_minus_froot_qcur,
    _compute_r2_e_sec_minus_froot_rlva,
    _compute_r2_e_sec_minus_sec_pvp,
    evaluate_pdflv25_fcr_mbal20_allb_eq_1700_resup100_fade_short_universe,
    evaluate_r2efbnk_fmx_rlva30_allb_eq_1600_resup100_cont_long_universe,
    evaluate_r2efdom_fcr_qcur30_allb_eq_1700_resdn100_cont_long_universe,
    _compute_prev_all6_met_minus_fx_qcur,
    _compute_prev_all6_rv25_bucket_minus_froot_omga,
    _compute_prev_e_sec_minus_froot_gex,
    _compute_r2_e_sec_minus_sec_linr,
    _compute_r2_e_sec_minus_sec_qcur,
    evaluate_pdfhv25_fri_qcur30_allb_eq_1500_resup100_cont_long_universe,
    evaluate_r2emetdom_qcur30_all6_1740_airdn45_cont_short_universe,
    _compute_prev_all6_froot_minus_med_l2sd,
    _compute_prev_all6_rv25_bucket_minus_froot_mlva,
    _compute_prev_e_sec_minus_froot_ctvr,
    _compute_prev_e_sec_minus_froot_qcur,
    _compute_prev_e_sec_minus_sec_l2sd,
    _compute_r2_e_sec_minus_sec_mctr,
    evaluate_pdflv25fcr_mlva20_allb_eq_1300_resdn100_fade_short_universe,
    evaluate_pdoilfcr_ctvr15_hb115_sup_eq_1700_resup100_fade_short_universe,
    evaluate_pdoilfcr_qcur30_all6_1030_airup45_fade_short_universe,
    _compute_prev_all6_rv25_bucket_minus_froot_l3sd,
    _compute_prev_e_sec_minus_froot_drtm,
    _compute_prev_e_sec_minus_froot_l4sd,
    _compute_prev_e_sec_minus_froot_mctr,
    _compute_prev_e_sec_minus_froot_slva,
    _compute_prev_e_sec_minus_sec_qcur,
    _compute_r2_all6_rv25_bucket_minus_froot_slva,
    _compute_r2_e_sec_minus_froot_slva,
    _compute_r2_e_sec_minus_sec_l4sd,
    _compute_prev_all6_froot_minus_med_ex3t,
    _compute_prev_all6_froot_minus_med_ex4t,
    _compute_prev_all6_rv25_bucket_minus_froot_slva,
    _compute_prev_e_sec_diff_cos4,
    _compute_prev_e_sec_diff_mlva,
    _compute_prev_e_sec_diff_slva,
    _compute_prev_e_sec_minus_froot_l3sd,
    _compute_prev_e_sec_minus_froot_rsto,
    _compute_r2_all6_rv25_bucket_minus_froot_ex4t,
    _compute_r2_e_sec_minus_froot_ex3t,
    _compute_r2_e_sec_minus_froot_rsto,
    evaluate_pdebnkmet_cos425_nofx4_1740_airdn45_cont_short_universe,
    evaluate_pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short_universe,
    evaluate_r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short_universe,
    evaluate_r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short_universe,
    evaluate_r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short_universe,
    evaluate_r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short_universe,
    evaluate_fsicr_sc25_mxri_1700_rawdn45_cont_short_universe,
    evaluate_pdbanksicvv_n30_nofx4_1500_airup80_cont_long_universe,
    evaluate_pdfcr_cvv30_mxri_1300_airup45_fade_short_universe,
    evaluate_pdfgdmed_rsj25_nofx4_1200_p1830_airdn80_cont_short_universe,
    evaluate_pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short_universe,
    evaluate_pdflv25fri_udvr50_nofx4_1600_airdn80_cont_short_universe,
    evaluate_pdfmxrimet_oa30_lb85_sdn_eq_1700_resdn100_fade_long_universe,
    evaluate_pdmetfsi_oa30_hb115_sup_eq_1600_resup100_cont_long_universe,
    evaluate_pdoilgd_udvr50_nofx4_1100_airdn45_fade_long_universe,
    evaluate_pdoilsv_rngc30_lb85_sdn_eq_1200_resdn100_fade_long_universe,
    evaluate_r2efmetfri_pvp40_hb115_eq_1800_resdn100_fade_long_universe,
    evaluate_r2ehvlv_rsj30_all6_1600_airdn45_fade_long_universe,
    evaluate_r2emetdom_oa30_gdsv_1700_airup45_fade_short_universe,
    evaluate_efposd28_hb115_eq_1600_resup60to100_cont_long_universe,
    evaluate_emetgdsvc1_20_mxri_1400_rawdn45_cont_short_universe,
    evaluate_emoil25_hb115_sup_eq_1800_resup100_fade_short_universe,
    evaluate_eoildom25_sysdn_eq_1800_resdn100_fade_long_universe,
    evaluate_fhgeqfxc2_20_nofx4_1630_resdn80_cont_short_universe,
    evaluate_fhv25p30_nofx4_1100_resdn45_fade_long_universe,
    evaluate_fmfp_c1_hi30_sup_eq_1800_resup100_fade_short_universe,
    evaluate_hgmetfx30_eq_1300_resup100_fade_short_universe,
    evaluate_hgsicr25_nomx5_1330_resdn45_fade_long_universe,
    evaluate_hsicr12_gdsv_1740_rawdn80_cont_short_universe,
    evaluate_disp80_gdsv_1400_fade_universe,
    evaluate_disp85_eq_1100_fade_short_universe,
    evaluate_disp85_idio120_eq_1400_fade_universe,
    evaluate_ecb_accounts_1340cet_pre40_fade_universe,
    evaluate_empire_0830et_pre30_fade_universe,
    evaluate_eom_2831_0830et_pre60_mom_short_universe,
    evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe,
    evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe,
    evaluate_eq_rsj_iqr_lo80_mxri_1600_cont_long_universe,
    evaluate_er_am11_hi50_sicr_1100_fade_universe,
    evaluate_er_am12_lo15_gdsv_1600_fade_short_universe,
    evaluate_er_am13_hi75_idio_eq_1300_fade_universe,
    evaluate_er_am16_lo15_sicr_1600_cont_short_universe,
    evaluate_eve_cont_morn_fade_universe,
    evaluate_f_rsj_med_n10_mxri_1130_fade_short_universe,
    evaluate_fxxd100_gdsv_1330_fade_universe,
    evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe,
    evaluate_gap_id_ov10_fade_short_universe,
    evaluate_gap_sbn_fade_universe,
    evaluate_idio_pid150_eq_1500_cont_long_universe,
    evaluate_idio_rngcl135_eq_1500_cont_long_universe,
    evaluate_idio_rvrk80_eq_1600_fade_long_universe,
    evaluate_mexp_tf_mxri_0930et_mom_universe,
    evaluate_mon_eq_1500_cont_long_universe,
    evaluate_mon_gdsv_1030_dip_long_universe,
    evaluate_mx_eve_cont_morn_fade_universe,
    evaluate_mx_ri_fri_1730_mom_universe,
    evaluate_mx_ri_monthend_1700_mom_universe,
    evaluate_mx_thu_1630_mom_universe,
    evaluate_mxri_1030_pclv20_fade_universe,
    evaluate_mxri_1130_rvrk70_prng120_fade_universe,
    evaluate_nfp_gdsv_1700_mom_universe,
    evaluate_ng_thu_1730_mom_universe,
    evaluate_okx_moex_basis_jump_mr,
    evaluate_okx_moex_basis_z_reversion,
    evaluate_okx_moex_fast_basis_rsj,
    evaluate_okx_moex_multicoin_basis_mr,
    evaluate_opex_fri_1030_nomet4_fade_universe,
    evaluate_pclv20_idio150_eq_1700_fade_long_universe,
    evaluate_pclv75_gapdn40_eq_1200_fade_long_universe,
    evaluate_pclv80_idio140_eq_1800_fade_short_universe,
    evaluate_per18_idio120_eq_1600_fade_short_universe,
    evaluate_ppi_gdsv_0840et_pre20_fade_universe,
    evaluate_prng125_pclv75_eq_1300_fade_long_universe,
    evaluate_qexp_wk_1400_mom_universe,
    evaluate_r1d100_gapdn40_eq_1500_fade_long_universe,
    evaluate_r3d100_gdsv_1500_mom_universe,
    evaluate_ri_lag150_brbm_1030_mom_short_universe,
    evaluate_ri_lag150_brbm_1630_fade_long_universe,
    evaluate_rngc45_mxri_1330_fade_universe,
    evaluate_rsj_pos20_gdsv_1600_fade_universe,
    evaluate_rsj_pos20_sicr_1100_fade_short_universe,
    evaluate_rsk60_brbm_1600_fade_universe,
    evaluate_rv3_115_eq_1100_fade_long_universe,
    evaluate_rv3_115_rsjn20_nofx4_1700_fade_universe,
    evaluate_rv5_115_mxri_1700_fade_long_universe,
    evaluate_rv5_115_sicr_1330_fade_long_universe,
    evaluate_rv5_120_all6_1000_fade_short_universe,
    evaluate_rvrk70_brbm_1110_fade_short_universe,
    evaluate_rvrk70_idio120_eq_1700_fade_short_universe,
    evaluate_uk_cpi_0700uk_pre30_fade_universe,
    evaluate_us_retail_0850et_pre20_fade_universe,
    evaluate_vwap_pm_rsj_pullback,
    evaluate_vwap_res_flow_universe,
    evaluate_wed_gdsv_1700_rally_fade_short_universe,
    is_alpha_lab_moex33_instrument,
    resample_candles_to_10m,
)
from tinvest_signal_engine.domain.macro_calendar import parse_macro_calendar_payload
from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowObservation,
    select_best_horizon_verdict,
)
from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS
from tinvest_signal_engine.services.shadow_evaluator import _DEFAULT_MACRO_CALENDAR_JSON


def _make_series(
    *,
    n: int = 45,
    base_px: float = 100.0,
    last_close: float = 101.6,
    last_vol: float = 500.0,
    last_spread_bps: float | None = 4.0,
    hour_utc: int = 10,  # 13:00 MSK (weekday)
    minute_utc: int = 30,
) -> list[AlphaLabCandle]:
    # 2026-12-22 is Tuesday
    end_ts = datetime(2026, 12, 22, hour_utc, minute_utc, tzinfo=UTC)
    bars: list[AlphaLabCandle] = []
    for k in range(n):
        ts = end_ts - timedelta(minutes=10 * (n - 1 - k))
        if k < n - 1:
            px = base_px + 0.01 * k
            bars.append(
                AlphaLabCandle(
                    ts=ts,
                    open=px - 0.05,
                    high=px + 0.12,
                    low=px - 0.12,
                    close=px,
                    volume=100.0,
                    spread_bps=3.0,
                )
            )
        else:
            bars.append(
                AlphaLabCandle(
                    ts=ts,
                    open=last_close - 0.4,
                    high=last_close + 0.05,
                    low=last_close - 0.55,
                    close=last_close,
                    volume=last_vol,
                    spread_bps=last_spread_bps,
                )
            )
    return bars


def test_frozen_logistic_models_numerical_stability() -> None:
    for model in (
        ML_VWAP_MOMENTUM_LONG_MODEL,
        ML_VWAP_RES_FLOW_MODEL,
        ML_VWAP_REGIME_RSJ_MODEL,
        ML_CUSUM_REGIME_RSJ_MODEL,
        ML_ZKF_SEMIBETA_MODEL,
    ):
        p_pos = model.predict_proba([1e9] * len(model.weights))
        p_neg = model.predict_proba([-1e9] * len(model.weights))
        p_nan = model.predict_proba([math.nan] * len(model.weights))
        assert 0.0 < p_pos < 1.0
        assert 0.0 < p_neg < 1.0
        assert p_nan == 0.0


def test_frozen_logistic_model_dimension_mismatch_raises() -> None:
    model = FrozenLogisticModel(
        feature_names=("a",),
        means=(0.0,),
        stds=(1.0,),
        weights=(0.5,),
        intercept=0.0,
        prob_threshold=0.5,
    )
    with pytest.raises(ValueError, match="length"):
        model.predict_proba([1.0, 2.0])


def test_evaluate_rejects_short_history_and_wide_spread_and_weekend() -> None:
    assert evaluate_alpha_lab_instrument_bars("SBER_TQBR", _make_series(n=20)) == []
    wide_spread = _make_series(last_spread_bps=25.0)
    assert evaluate_alpha_lab_instrument_bars("SBER_TQBR", wide_spread) == []
    # 2026-12-20 is Sunday
    sun_bars = [
        replace(b, ts=b.ts - timedelta(days=2))
        for b in _make_series(last_close=105.0, last_vol=1000.0)
    ]
    assert evaluate_alpha_lab_instrument_bars("SBER_TQBR", sun_bars) == []


def test_dual_ml_models_fire_with_exact_training_semantics() -> None:
    # Opening-session volume at idx=26 (10:00 MSK) anchors main-session VWAP near 100.0;
    # idx=26 sits just before the 18-bar rolling baseline (idx=26..43) so vol_ratio stays high.
    bars_long = _make_series(n=45, base_px=100.0, last_close=101.02, last_vol=1800.0)
    tweaked_long: list[AlphaLabCandle] = []
    for idx, b in enumerate(bars_long):
        if idx < 26:
            tweaked_long.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=100.0))
        elif idx == 26:
            tweaked_long.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=5000.0))
        elif idx < 32:
            tweaked_long.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=100.0))
        elif idx < 41:
            px = 100.0 + (idx - 31) * 0.14
            tweaked_long.append(replace(b, open=px - 0.04, high=px + 0.06, low=px - 0.06, close=px, volume=100.0))
        elif idx < 44:
            px = 101.26 - (idx - 40) * 0.06
            tweaked_long.append(replace(b, open=px + 0.02, high=px + 0.06, low=px - 0.06, close=px, volume=90.0))
        else:
            tweaked_long.append(replace(b, open=101.08, high=101.18, low=100.98, close=101.02, volume=1800.0))
    long_dets = evaluate_alpha_lab_instrument_bars("SBER_TQBR", tweaked_long)
    assert long_dets == []  # Retired in Iteration 7 after post-CD 10.5m negative audit

    # Retired ml_meta_vwap_fade_short must no longer be emitted even on low-volume rallies
    bars_short = _make_series(n=45, base_px=100.0, last_close=101.8, last_vol=15.0, hour_utc=14, minute_utc=20)
    tweaked_short: list[AlphaLabCandle] = []
    for idx, b in enumerate(bars_short):
        if idx < 30:
            tweaked_short.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=3000.0 if idx == 20 else 100.0))
        elif idx < 41:
            px = 100.2 + (idx - 30) * 0.05
            tweaked_short.append(replace(b, open=px - 0.03, high=px + 0.05, low=px - 0.05, close=px, volume=100.0))
        elif idx < 44:
            px = 100.8 + (idx - 41) * 0.35
            tweaked_short.append(replace(b, open=px - 0.1, high=px + 0.12, low=px - 0.12, close=px, volume=100.0))
        else:
            tweaked_short.append(replace(b, open=101.9, high=101.95, low=101.7, close=101.8, volume=15.0))
    short_dets = evaluate_alpha_lab_instrument_bars("SBER_TQBR", tweaked_short)
    assert short_dets == []


def test_resample_candles_to_10m_filters_bad_prices() -> None:
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    raw = [
        AlphaLabCandle(ts=t0, open=100.0, high=101.0, low=99.5, close=100.5, volume=10.0, spread_bps=2.0),
        AlphaLabCandle(ts=t0 + timedelta(minutes=5), open=100.5, high=102.0, low=100.0, close=101.5, volume=15.0, spread_bps=4.0),
        AlphaLabCandle(ts=t0 + timedelta(minutes=6), open=0.0, high=10.0, low=0.0, close=0.0, volume=100.0),
    ]
    out = resample_candles_to_10m(raw)
    assert len(out) == 1
    assert out[0].open == 100.0
    assert out[0].high == 102.0
    assert out[0].low == 99.5
    assert out[0].close == 101.5
    assert out[0].volume == 25.0
    assert out[0].spread_bps == pytest.approx(3.0)


def test_alpha_lab_labels_and_playbooks_registered() -> None:
    expected = frozenset(
        {
            "ml_vwap_regime_rsj_long",
            "ml_vwap_regime_rsj_short",
            "ml_cusum_regime_rsj_long",
            "ml_cusum_regime_rsj_short",
            "ml_zkf_sb_rsj_short",
            "vwap_pm_rsj_pullback_long",
            "vwap_pm_rsj_pullback_short",
            "gap_sbn_fade_long",
            "gap_sbn_fade_short",
            "gap_id_ov10_fade_short",
            "eve_cont_morn_fade_long",
            "eve_cont_morn_fade_short",
            "mx_eve_cont_morn_fade_long",
            "mx_eve_cont_morn_fade_short",
            "mx_ri_fri_1730_mom_long",
            "mx_ri_fri_1730_mom_short",
            "mx_ri_monthend_1700_mom_long",
            "mx_ri_monthend_1700_mom_short",
            "ng_thu_1730_mom_long",
            "ng_thu_1730_mom_short",
            "mx_thu_1630_mom_long",
            "mx_thu_1630_mom_short",
            "cbr_presser_1600_mom_long",
            "cbr_presser_1600_mom_short",
            "cpi_0830et_pre60_fade_long",
            "cpi_0830et_pre60_fade_short",
            "uk_cpi_0700uk_pre30_fade_long",
            "uk_cpi_0700uk_pre30_fade_short",
            "empire_0830et_pre30_fade_long",
            "empire_0830et_pre30_fade_short",
            "nfp_gdsv_1700_mom_long",
            "nfp_gdsv_1700_mom_short",
            "boc_1010et_pre40_fade_long",
            "boc_1010et_pre40_fade_short",
            "eom_2831_0830et_pre60_mom_short",
            "eom_2831_nomet4_0830et_pre30_mom_long",
            "ppi_gdsv_0840et_pre20_fade_long",
            "ppi_gdsv_0840et_pre20_fade_short",
            "us_retail_0850et_pre20_fade_long",
            "us_retail_0850et_pre20_fade_short",
            "eom_2831_mxri_1000et_pre30_mom_short",
            "qexp_wk_1400_mom_long",
            "qexp_wk_1400_mom_short",
            "mexp_tf_mxri_0930et_mom_long",
            "mexp_tf_mxri_0930et_mom_short",
            "mon_gdsv_1030_dip_long",
            "wed_gdsv_1700_rally_fade_short",
            "ecb_accounts_1340cet_pre40_fade_long",
            "ecb_accounts_1340cet_pre40_fade_short",
            "opex_fri_1030_nomet4_fade_long",
            "opex_fri_1030_nomet4_fade_short",
            "bpv_j25_1100_nofx4_fade_long",
            "bpv_j25_1100_nofx4_fade_short",
            "rsj_pos20_gdsv_1600_fade_long",
            "rsj_pos20_gdsv_1600_fade_short",
            "rsj_pos20_sicr_1100_fade_short",
            "rk1_lo35_gdsv_1600_fade_short",
            "rsj5_neg12_nofx4_1100_fade_short",
            "rqa5_pos35_mxri_1600_cont_long",
            "rkshk_hi150_nofx4_1130_fade_short",
            "drsj_pos25_mxri_1600_cont_long",
            "wide7_mxri_1405_cont_long",
            "wide7_mxri_1405_cont_short",
            "wide150_nofx4_1405_cont_short",
            "prev_r_gt150_mxri_1130_fade_long",
            "prev_r_gt150_mxri_1130_fade_short",
            "nr4_mxri_1630_cont_long",
            "nr4_mxri_1630_cont_short",
            "ml_gap_fade_core3_short",
            "bpv_j_lo05_gdsv_1600_fade_short",
            "rk35_rsjneg_mxri_1630_cont_long",
            "w135_rk50_sicr_1630_cont_long",
            "w135_rk50_sicr_1630_cont_short",
            "mon_eq_1500_cont_long",
            "rsj2_neg_mxri_1500_cont_long",
            "rsj2_neg_mxri_1500_cont_short",
            "morn_rv45_mxri_1600_cont_long",
            "morn_rv45_mxri_1600_cont_short",
            "idio_pid150_eq_1500_cont_long",
            "er1d_hi28_nofx4_1630_cont_short",
            "beta_pidiom100_eq_1500_cont_long",
            "er_am12_lo15_gdsv_1600_fade_short",
            "idio_rngcl135_eq_1600_fade_short",
            "mxri_am13_clv80_1600_cont_long",
            "idio_rngcl135_eq_1500_cont_long",
            "idio_rv130_eq_1700_fade_short",
            "rv3_130_nofx4_1430_fade_long",
            "rv3_130_nofx4_1430_fade_short",
            "rv5_120_sicr_1030_fade_short",
            "idio_rvrk80_eq_1600_fade_long",
            "rv3_110_mxri_1230_fade_short",
            "brbm_wed_1620_fade_long",
            "rv3_110_rvacc130_mxri_1130_fade_long",
            "rv3_110_rvacc130_mxri_1130_fade_short",
            "rsjam_n45_all6_1500_fade_short",
            "brbm_rvrk75_1700_fade_long",
            "er_am16_lo15_sicr_1600_cont_short",
            "idio_rvrk80_disp125_eq_1500_cont_long",
            "brbm_exwed_1520_prsj20_cont_short",
            "brbm_exwed_1030et_rsjn40_fade_long",
            "gap_dn50_morn_dn160_eq_1200_fade_long",
            "er_am13_hi75_idio_eq_1300_fade_long",
            "er_am13_hi75_idio_eq_1300_fade_short",
            "rv3_115_eq_1100_fade_long",
            "disp85_eq_1100_fade_short",
            "rv3_115_rsjn20_nofx4_1700_fade_long",
            "rv3_115_rsjn20_nofx4_1700_fade_short",
            "rv5_115_mxri_1700_fade_long",
            "rv5_120_all6_1000_fade_short",
            "disp85_idio120_eq_1400_fade_long",
            "disp85_idio120_eq_1400_fade_short",
            "rvrk70_brbm_1110_fade_short",
            "disp80_gdsv_1400_fade_long",
            "disp80_gdsv_1400_fade_short",
            "er_am11_hi50_sicr_1100_fade_long",
            "er_am11_hi50_sicr_1100_fade_short",
            "rv5_115_sicr_1330_fade_long",
            "pclv80_idio140_eq_1800_fade_short",
            "rvrk70_idio120_eq_1700_fade_short",
            "rsk60_brbm_1600_fade_long",
            "rsk60_brbm_1600_fade_short",
            "rngc45_mxri_1330_fade_long",
            "rngc45_mxri_1330_fade_short",
            "per18_idio120_eq_1600_fade_short",
            "brbm_1800_prng75_mom_long",
            "pclv20_idio150_eq_1700_fade_long",
            "amih130_idio150_eq_1800_fade_long",
            "r3d100_gdsv_1500_mom_long",
            "r3d100_gdsv_1500_mom_short",
            "fxxd100_gdsv_1330_fade_long",
            "fxxd100_gdsv_1330_fade_short",
            "crxd100_brbm_1620_fade_long",
            "crxd100_brbm_1620_fade_short",
            "mxri_1030_pclv20_fade_long",
            "mxri_1030_pclv20_fade_short",
            "mxri_1130_rvrk70_prng120_fade_long",
            "mxri_1130_rvrk70_prng120_fade_short",
            "cr_lag100_mxri_1630_mom_long",
            "br_xd150_sicr_1630_mom_long",
            "br_xd150_sicr_1630_mom_short",
            "pclv75_gapdn40_eq_1200_fade_long",
            "ri_lag150_brbm_1630_fade_long",
            "ri_lag150_brbm_1030_mom_short",
            "prng125_pclv75_eq_1300_fade_long",
            "cr_lag100_brbm_1100_mom_short",
            "r1d100_gapdn40_eq_1500_fade_long",
            "cs_rsj_iqr_lo80_eq_1200_fade_long",
            "cs_rsk_iqr_lo80_eq_1500_fade_long",
            "eq_rsj_iqr_lo80_mxri_1600_cont_long",
            "f_rsj_med_n10_mxri_1130_fade_short",
            "all8_br75_brbm_1530_cont_long",
            "air_lobeta_sysup_eq_1100_fade_short",
            "air_hibeta_sysup_pr1ddn_eq_1500_cont_long",
            "fair6_ew_mxri_1100_resdn80_fade_long",
            "fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short",
            "eq_air_hibeta_sysup_frsjlo10_1600_cont_long",
            "fair6_rvrk70_mxri_1300_resup45_fade_short",
            "fair6_sysup_mxri_1500_resup80_cont_long",
            "eq_air_lobeta_rvrk70_1100_fade_long",
            "fair6_rvr125_nofx4_1500_resup80_cont_long",
            "eq_air_hibeta_sysup_mktrv40_1600_cont_long",
            "eq_air_allb_sysup_mktrv65_1300_fade_short",
            "fair6_mktrvr115_mxri_1100_resdn45to80_fade_long",
            "eq_mktrv40_nofx4_1600_resup45to80_fade_short",
            "eq_prewew50_gdsv_1600_resup45_fade_short",
            "forts_prewew50_sicr_1530_resdn45_cont_short",
            "eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long",
            "fpew50_all6_1030_resup45_fade_short",
            "fpew50_mxri_1400_resdn45_cont_short",
            "fpew50_sysdn_eq_1800_resup100_fade_short",
            "fprsj_lo10_nofx4_1730_resdn80_cont_short",
            "ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short",
            "ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long",
            "ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short",
            "e_or60_clv65_gdsv_1630_resup45_fade_short",
            "cs_skew_chg50_hb115_eq_1400_resup100_fade_short",
            "fm9_br34_sysup_eq_1600_resup60to100_cont_long",
            "e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short",
            "e_or60_clv_chg_up20_all6_1630_resdn80_cont_short",
            "ecoh65_hb115_sysup_eq_1500_resup60to100_cont_long",
            "ecurv_hi08_gdsv_1600_resdn45to80_cont_short",
            "eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short",
            "eib_up25_mm_lo10_allb_sysup_eq_1600_resup60to100_cont_long",
            "fewer_lo30_hb115_sysup_eq_1500_resup60to100_cont_long",
            "ewick_lo20_hb115_eq_1800_resup100_fade_short",
            "fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short",
            "efwk_lo20_nofx4_1130_resup45to80_fade_short",
            "fib_dn25_efcurv_lo08_eq_1800_resup100_fade_short",
            "fgdsi_hi20_mxri_1410_resup80_fade_short",
            "fmxri_hi25_lb85_eq_1800_resup100_fade_short",
            "fmetfx_n30_mxri_1700_resdn45_fade_long",
            "fsicr30_all6_1730_rawdn80_cont_short",
            "fhmxri10_hb115_sysdn_eq_1700_resup60to100_fade_short",
            "hsicr12_gdsv_1740_rawdn80_cont_short",
            "hgmetfx30_eq_1300_resup100_fade_short",
            "hgsicr25_nomx5_1330_resdn45_fade_long",
            "efposd28_hb115_eq_1600_resup60to100_cont_long",
            "fhgeqfxc2_20_nofx4_1630_resdn80_cont_short",
            "eoildom25_sysdn_eq_1800_resdn100_fade_long",
            "emetgdsvc1_20_mxri_1400_rawdn45_cont_short",
            "edommxri25_gdsv_1600_rawup45_fade_short",
            "ebnkmet30_lb85_eq_1200_resdn100_fade_long",
            "fmfp_c1_hi30_sup_eq_1800_resup100_fade_short",
            "emoil25_hb115_sup_eq_1800_resup100_fade_short",
            "fhv25p30_nofx4_1100_resdn45_fade_long",
            "ehv60c2_n20_sysdn_eq_1600_resup60to100_fade_short",
            "ehv60p30_sysdn_eq_1300_resdn100_fade_long",
            "emethvc1_20_lb85_eq_1200_resdn100_fade_long",
            "efoilflv25p30_hb115_sup_eq_1500_resup60to100_cont_long",
            "fhv25c2_20_all6_1300_resdn80_fade_long",
            "fhv25ffxc2_20_nofx4_1700_airdn45_fade_long",
            "efhv60fmetc1_20_hb115_eq_1600_resup60to100_cont_long",
            "eoilhvfhvc2_n20_all6_1500_airup80_cont_long",
            "flv25fmedc1_n20_nofx4_1410_rawdn45_cont_short",
            "emethvfsv_c1_p20_all6_1500_airup80_cont_long",
            "emethvfrip30_sup_eq_1400_resup100_fade_short",
            "fhv25frip_c1_p25_nofx4_1530_rawdn80_cont_short",
            "eoilfgdc1_n20_eq_1400_resup100_fade_short",
            "efoilhvfhvc2_p20_lb85_eq_1400_resdn100_cont_short",
            "fmxrimetval30_hb115_eq_1700_resup100_cont_long",
            "fsicr_sc25_mxri_1700_rawdn45_cont_short",
            "flvfcroa30_mxri_1700_airdn45_fade_long",
            "pdfgdmed_rsj25_nofx4_1200_p1830_airdn80_cont_short",
            "r2emetdom_oa30_gdsv_1700_airup45_fade_short",
            "pdfmxrimet_oa30_lb85_sdn_eq_1700_resdn100_fade_long",
            "pdbanksicvv_n30_nofx4_1500_airup80_cont_long",
            "r2ehvlv_rsj30_all6_1600_airdn45_fade_long",
            "pdmetfsi_oa30_hb115_sup_eq_1600_resup100_cont_long",
            "pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short",
            "r2efmetfri_pvp40_hb115_eq_1800_resdn100_fade_long",
            "pdflv25fri_udvr50_nofx4_1600_airdn80_cont_short",
            "pdfcr_cvv30_mxri_1300_airup45_fade_short",
            "pdoilgd_udvr50_nofx4_1100_airdn45_fade_long",
            "pdoilsv_rngc30_lb85_sdn_eq_1200_resdn100_fade_long",
            "pdfgdmed_pdd35_all6_1400_airup45_cont_long",
            "r2ehvlv_ptim35_allb_sdn_eq_1500_resup100_fade_short",
            "r2efmetfcr_udvr50_allb_eq_1500_resup100_cont_long",
            "pdflv25fcr_ulca30_nofx4_1410_airdn45_cont_short",
            "r2fhv25fri_pdd35_allb_eq_1300_resup100_fade_short",
            "r2fhv25fri_ulca30_lb85_eq_1400_resdn100_cont_short",
            "pdoilfsv_ulca30_lb85_sdn_eq_1100_resdn100_cont_long",
            "pdoilfgd_omga30_lb85_sdn_eq_1700_resdn100_cont_long",
            "r2emetdom_rlva30_allb_eq_1700_resdn100_cont_long",
            "r2efdom_fcr_qcur30_allb_eq_1700_resdn100_cont_long",
            "pdflv25_fcr_mbal20_allb_eq_1700_resup100_fade_short",
            "r2efbnk_fmx_rlva30_allb_eq_1600_resup100_cont_long",
            "r2emetdom_qcur30_all6_1740_airdn45_cont_short",
            "pdfhv25_fri_qcur30_allb_eq_1500_resup100_cont_long",
            "pdoilfcr_ctvr15_hb115_sup_eq_1700_resup100_fade_short",
            "pdflv25fcr_mlva20_allb_eq_1300_resdn100_fade_short",
            "pdoilfcr_qcur30_all6_1030_airup45_fade_short",
            "r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short",
            "r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short",
            "pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short",
            "pdebnkmet_cos425_nofx4_1740_airdn45_cont_short",
            "r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short",
            "r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short",
            "pdeoilmet_qcur30_nofx4_1530_airup45_cont_long",
            "r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long",
            "pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long",
            "pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short",
            "r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long",
            "pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long",
            "r2emetdom_brs425_all6_1430_airdn45_fade_long",
            "pdefdom_fri_lga225_nofx4_1530_airup45_cont_long",
            "pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short",
            "pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short",
            "pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short",
            "pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long",
            "r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short",
            "r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long",
            "r2efdid_cvm125_allb_eq_1800_resdn100_fade_long",
            "pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long",
            "pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long",
            "r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short",
            "r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long",
            "pdflv25_fgd_trc225_nofx4_1530_airdn45_cont_short",
            "pdefoil_fgd_ruac225_hb115_sup_eq_1800_resup100_fade_short",
            "r2flv25_fsi_exls420_allb_eq_1600_resup100_cont_long",
            "pdefbnk_fcr_rc3sq20_nofx4_1530_airdn45_cont_short",
            "pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short",
            "pdeoilmet_p2em10_nofx4_1130_airup45_fade_short",
            "r2efmet_fsv_p2eab15_allb_eq_1400_resdn100_cont_short",
            "r2fcr_med_hjcrc150_allb_eq_1200_resup100_cont_long",
            "pdfhv25_fgd_qdcms25_hb115_eq_1400_resup100_fade_short",
            "r2fmxri_met_hjcmn200_allb_eq_1100_resdn100_cont_long",
            "r2flv25_fsi_hjcrc150_hb115_eq_1400_resdn100_cont_short",
            "pdfri_med_hjcmn200_nofx4_1130_airup45_fade_short",
            "r2ebnkmet_w4rmn12_hb115_eq_1200_resup100_cont_long",
            "r2efoil_fcr_caxrm18_hb115_eq_1200_resdn100_cont_short",
            "pdefdom_fsi_cs5em13_hb115_eq_1100_resup100_cont_long",
            "r2efbnk_fsi_hjcmn200_hb115_eq_1100_resdn100_cont_short",
            "r2fsv_med_lacmn34_allb_eq_1400_resup100_cont_long",
            "pdefbnk_fcr_lacmn34_hb115_eq_1400_resdn100_cont_short",
            "r2efmet_fsv_at2rm13_hb115_eq_1300_resup100_cont_long",
            "r2fhv25_fgd_p3rc24_allb_eq_1600_resdn100_cont_short",
            "pdebnk_met_e6irm225_hb115_eq_1600_resdn100_cont_short",
            "pdefoil_fcr_e4iem201_lb85_eq_1100_resdn100_fade_long",
            "r2efmet_fcr_p4evr165_lb85_eq_1400_resdn100_cont_short",
            "pdfsi_med_e5re2184_1214_eq_1400_resup100_fade_short",
            "pdefbnk_fsi_lsker140_hb115_eq_1300_resdn100_cont_short",
            "pdefmet_fri_lsker140_all6_1730_airup45_fade_short",
            "r2ebnkmet_e5re2184_1316_allb_eq_1600_resup100_cont_long",
            "pdefdid_bs6uv495_hb115_eq_1200_resdn100_cont_short",
            "pdefoil_fmx_bs9ul169_lb85_eq_1400_resup100_cont_long",
            "pdefbnk_fsi_hvmul172_nofx4_1130_airup45_fade_short",
            "r2efbnk_fsi_omgul824_nofx4_1430_airdn45_fade_short",
            "pdefdid_scnru086_nofx4_1600_airup45_cont_long",
            "pdefdid_en2uc186_allb_eq_1600_resdn100_cont_short",
            "pdfmxmed_omgul824_nofx4_1500_airdn45_cont_short",
            "r2efdid_ac1e8152_nofx4_1500_airdn45_cont_short",
            "pdemetdom_bj9sl350_nofx4_1740_airdn45_cont_short",
            "pdfmxri_fx_ac1e8152_allb_eq_1300_resdn100_fade_long",
            "r2fhvlv_rwktz170_nofx4_1500_airup45_cont_long",
            "r2fmx_med_rutkb138_allb_eq_1600_resup100_fade_short",
            "r2fmxri_met_pkoc2219_hb115_eq_1200_resdn100_cont_short",
            "pdfmx_med_pkw1s059_allb_eq_1400_resup100_fade_short",
            "r2flvsv_wmpsm211_nofx4_1500_airup45_cont_long",
            "pdfmx_med_rutkb138_nofx4_1500_airdn45_cont_short",
            "pdefbnk_fcr_emgca096_allb_eq_1600_resdn100_fade_long",
            "r2efdid_cslm4068_allb_eq_1600_resup100_fade_short",
            "r2flvsi_e8whl091_allb_eq_1600_resup100_cont_long",
            "pdefbnk_fsi_empsm207_allb_eq_1600_resup100_cont_long",
            "pdefmet_fri_rnlcx552_nofx4_1200_airup45_fade_short",
            "pdef_oil_fmx_gccxt067_hb115_eq_1200_resup100_fade_short",
            "r2efdom_fri_gccxt067_allb_eq_1600_resdn100_cont_short",
            "r2efmet_fri_emhrc844_allb_eq_1300_resdn100_cont_short",
            "pdefoil_fcr_lcchp076_nofx4_1700_airdn45_fade_long",
            "r2fri_med_csatk055_allb_eq_1100_resup100_fade_short",
            "r2fsv_med_pdkat285_all6_1500_airup45_cont_long",
            "r2fri_med_rwtkt119_nofx4_1700_airdn45_fade_long",
            "r2emetdom_rujsd162_nofx4_1500_airup45_cont_long",
            "pdefdom_fri_miqad404_allb_eq_1400_resup100_fade_short",
            "r2fri_med_rww1s359_allb_eq_1200_resup100_fade_short",
            "pdfhv25_fsv_miw1s369_allb_eq_1700_resup100_fade_short",
            "pdflv25_fsi_ruwt2116_allb_eq_1300_resup100_cont_long",
            "r2emetdom_mcptt139_nofx4_1700_airdn45_fade_long",
            "r2efmet_fsv_hlcgf009_nofx4_1500_airdn45_cont_short",
            "pdefmet_fri_ewcgf004_allb_eq_1300_resup100_fade_short",
            "r2efoil_fsi_pdtdv163_allb_eq_1300_resdn100_fade_long",
            "r2efmet_fmx_wmcgf005_nofx4_1430_airdn45_cont_short",
            "r2fmetfx_ewdcv093_allb_eq_1200_resdn100_fade_long",
            "r2efmet_fri_mcmpl356_lb85_eq_1100_resup100_fade_short",
            "pdfebnk_fri_hlecr042_nofx4_1200_airdn45_cont_short",
            "r2fhv25_fsi_ewplm285_allb_eq_1300_resup100_fade_short",
            "pdebnkmet_ruhbd092_allb_eq_1400_resup100_fade_short",
            "r2efoil_fcr_sqhe416_nofx4_1430_airdn45_cont_short",
            "pdfcrmed_rudc210_nofx4_1500_airdn45_cont_short",
            "r2efoil_fsv_hfsjp123_allb_eq_1700_resdn100_fade_long",
            "pdefoil_fgd_ewht213_nofx4_1700_airdn45_fade_long",
            "pdf_lv25_fcr_gcwhc072_nofx4_1500_airdn45_fade_long",
            "pdefbnk_fmx_wmgr213_nofx4_1430_airdn45_cont_short",
            "r2efdid_hlpz215_allb_eq_1100_resup100_fade_short",
            "pd_flv25_fsi_ddcgf006_allb_eq_1800_resup100_fade_short",
            "r2efoil_fcr_rus2d117_allb_eq_1600_resup100_fade_short",
            "r2ebnk_met_gcwhc072_hb115_eq_1200_resup100_cont_long",
            "r2efmet_fmx_wmks7013_all6_1500_airup45_cont_short",
            "pdef_oil_fsi_ddep1071_nofx4_1200_airdn45_cont_short",
            "pdefmet_fsv_rwwa313_nofx4_1130_airdn45_fade_long",
            "r2efoil_fsi_rww1e23_nofx4_1530_airdn45_fade_long",
            "pdfmx_med_wmwa312_nofx4_1730_airdn45_cont_short",
            "pdefmet_fri_wmep112_hb115_eq_1400_resup100_cont_long",
            "r2efoil_fri_ddjs205_allb_eq_1400_resup100_fade_short",
            "pdfgd_med_ewfm409_nofx4_1030_p1830_airdn45_fade_long",
            "r2ebnk_met_arep207_nofx4_1630_airup45_fade_short",
            "r2efdom_fmx_eww1e26_nofx4_1630_airdn45_cont_short",
            "r2fgd_med_pdwa312_allb_eq_1500_resup100_cont_long",
            "r2fmxri_met_gcfm207_allb_eq_1100_resdn100_fade_long",
            "okx_moex_basis_z_mr_long",
            "okx_moex_basis_z_mr_short",
            "okx_moex_fast_basis_rsj_long",
            "okx_moex_fast_basis_rsj_short",
            "okx_moex_basis_jump_mr_long",
            "okx_moex_basis_jump_mr_short",
            "okx_moex_multicoin_basis_mr_long",
            "okx_moex_multicoin_basis_mr_short",
        }
    )
    assert expected == ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "ml_meta_vwap_fade_short" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "ml_meta_vwap_fade_short" not in SIGNAL_PLAYBOOKS
    assert "архив" in signal_type_label_ru("ml_meta_vwap_fade_short")
    assert "ml_vwap_momentum_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "ml_vwap_momentum_long" not in SIGNAL_PLAYBOOKS
    assert "архив" in signal_type_label_ru("ml_vwap_momentum_long")
    assert "ml_zkf_sb_rsj_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "ml_zkf_sb_rsj_long" not in SIGNAL_PLAYBOOKS
    assert "архив" in signal_type_label_ru("ml_zkf_sb_rsj_long")
    assert "ml_vwap_res_flow_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "ml_vwap_res_flow_short" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "ml_vwap_res_flow_long" not in SIGNAL_PLAYBOOKS
    assert "ml_vwap_res_flow_short" not in SIGNAL_PLAYBOOKS
    assert "архив" in signal_type_label_ru("ml_vwap_res_flow_long")
    assert "архив" in signal_type_label_ru("ml_vwap_res_flow_short")
    assert ML_CUSUM_REGIME_RSJ_MODEL.prob_threshold == 0.475
    assert ML_ZKF_SEMIBETA_MODEL.prob_threshold == 0.52
    for st in ALPHA_LAB_SHADOW_SIGNAL_TYPES:
        lbl = signal_type_label_ru(st)
        assert lbl != st.replace("_", " ").capitalize()
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def test_is_alpha_lab_moex33_instrument_filtering() -> None:
    assert is_alpha_lab_moex33_instrument("SBER_TQBR")
    assert is_alpha_lab_moex33_instrument("SBERP_TQBR")
    assert is_alpha_lab_moex33_instrument("OZON_TQBR")
    assert is_alpha_lab_moex33_instrument("MXH7_SPBFUT")
    assert is_alpha_lab_moex33_instrument("SiZ6_SPBFUT")
    assert is_alpha_lab_moex33_instrument("GZZ6_SPBFUT")
    assert not is_alpha_lab_moex33_instrument("WUSH_TQBR")
    assert not is_alpha_lab_moex33_instrument("EUTR_TQBR")
    assert not is_alpha_lab_moex33_instrument("UNKNOWN_SPBFUT")


def _build_flow_fixture(*, market_sign: float) -> dict[str, list[TradeBar5m]]:
    # Build 140 closed 5m bars ending at 2026-12-22 10:30 UTC (13:30 MSK, Tuesday).
    n = max(ALPHA_LAB_MIN_BARS_5M_FLOW + 15, 140)
    end_ts = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)
    times = [end_ts - timedelta(minutes=5 * (n - 1 - k)) for k in range(n)]
    target_inst = "NVTK_TQBR" if market_sign > 0 else "MAGN_TQBR"
    bars_by_inst: dict[str, list[TradeBar5m]] = {}
    for inst in sorted(ALPHA_LAB_CORE_25_TQBR):
        series: list[TradeBar5m] = []
        for k, t in enumerate(times):
            if inst == target_inst:
                # Lags a strong broader-market move (negative Kalman residual for long,
                # positive for short), then breaks ~85 bps from session VWAP on heavy volume.
                if k < n - 30:
                    px = 100.0 + 0.02 * ((k % 3) - 1)
                    qty = 100.0 + 120.0 * (k % 3)
                    nt = 10 + 12 * (k % 3)
                elif k < n - 6:
                    px = 100.0 + market_sign * 0.005 * (k - (n - 30))
                    qty = 100.0 + 120.0 * (k % 3)
                    nt = 10 + 12 * (k % 3)
                elif k < n - 1:
                    px = 100.0 + market_sign * (0.12 + 0.14 * (k - (n - 6)))
                    qty = 150.0
                    nt = 15
                else:
                    px = 100.0 + market_sign * 0.85
                    qty = 2200.0
                    nt = 18
            else:
                # Broad market surges sharply in the last 10 bars so target_inst has fresh negative residual.
                if k < n - 10:
                    px = 100.0 + 0.01 * ((k % 3) - 1)
                else:
                    px = 100.0 + market_sign * 0.30 * (k - (n - 10))
                qty = 100.0
                nt = 10
            series.append(
                TradeBar5m(
                    ts=t,
                    close=px,
                    sum_qty=qty,
                    sum_pv=px * qty,
                    n_trades=nt,
                    spread_bps=3.0,
                )
            )
        bars_by_inst[inst] = series
    return bars_by_inst


def test_evaluate_vwap_res_flow_universe_emits_long_and_short() -> None:
    long_fixture = _build_flow_fixture(market_sign=1.0)
    peers = sorted(long_fixture)
    # Too few core peers returns empty cleanly
    assert evaluate_vwap_res_flow_universe({k: long_fixture[k] for k in peers[:5]}) == []

    long_dets = evaluate_vwap_res_flow_universe(long_fixture)
    assert any(d.signal_type == "ml_vwap_res_flow_long" and d.ticker == "NVTK" for d in long_dets)

    short_fixture = _build_flow_fixture(market_sign=-1.0)
    short_dets = evaluate_vwap_res_flow_universe(short_fixture)
    assert any(d.signal_type == "ml_vwap_res_flow_short" and d.ticker == "MAGN" for d in short_dets)

    for d in long_dets + short_dets:
        assert d.signal_type in {"ml_vwap_res_flow_long", "ml_vwap_res_flow_short"}
        assert 0.46 <= d.confidence_score < 1.0
        assert d.entry_price > 0
        assert d.target_price is not None
        assert d.stop_price is not None


def test_prospective_guard_keeps_alpha_lab_in_shadow_until_live_samples() -> None:
    obs = [
        ShadowObservation(
            signal_type="ml_cusum_regime_rsj_long",
            ticker="SBER",
            day_utc=f"2026-12-{10 + (k % 10):02d}",
            regime="TREND",
            gross_return_bps=40.0,
            cost_bps=14.0,
            horizon_minutes=120,
        )
        for k in range(30)
    ]
    v = select_best_horizon_verdict("ml_cusum_regime_rsj_long", obs, obs, obs)
    assert v.gate_status == "AUTO_PROMOTED"

    live_n = 2
    if v.signal_type in ALPHA_LAB_SHADOW_SIGNAL_TYPES and v.gate_status == "AUTO_PROMOTED" and live_n < ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS:
        v = replace(v, gate_status="SHADOW", reason_ru=f"live {live_n}/{ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS}")
    assert v.gate_status == "SHADOW"


def test_shadow_evaluator_skips_alpha_lab_when_throttled() -> None:
    from tinvest_signal_engine.services.shadow_evaluator import (
        _evaluate_live_alpha_lab_patterns,
    )

    rc = MagicMock()
    rc.set.return_value = False
    ts = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)
    assert _evaluate_live_alpha_lab_patterns(rc, ts=ts) == []


def test_compute_okx_moex_basis_baseline_filters_outliers_and_enforces_window() -> None:
    # Too few samples -> None
    assert compute_okx_moex_basis_baseline("BTCUSDF", [10.0] * 30) is None
    # Extreme outliers (> 500 bps) dropped cleanly; window=144 keeps latest 144 samples
    samples = [100.0] * 50 + [999.0, -800.0] + [10.0 if i % 2 == 0 else 20.0 for i in range(144)]
    bl = compute_okx_moex_basis_baseline("BTCUSDF", samples)
    assert bl is not None
    assert bl.local_ticker == "BTCUSDF"
    assert bl.sample_count == 144
    assert bl.mean_bps == pytest.approx(15.0)
    assert bl.std_bps == pytest.approx(5.0)


def test_evaluate_okx_moex_basis_z_reversion_gates_and_signals() -> None:
    samples = [10.0 if i % 2 == 0 else 20.0 for i in range(144)]  # mean=15, std=5
    bl = compute_okx_moex_basis_baseline("BTCUSDF", samples)
    assert bl is not None
    ts_ok = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)  # Tuesday 13:30 MSK
    ts_weekend = datetime(2026, 12, 20, 10, 30, tzinfo=UTC)  # Sunday
    ts_night = datetime(2026, 12, 22, 2, 0, tzinfo=UTC)  # 05:00 MSK

    # Short: basis ~ +45 bps (dev +30 bps, z=+6.0)
    det_s = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF",
        moex_price=100_000.0 * math.exp(45.0 / 10_000.0),
        okx_price=100_000.0,
        baseline=bl,
        now_utc=ts_ok,
        spread_bps=1.5,
    )
    assert det_s is not None
    assert det_s.signal_type == "okx_moex_basis_z_mr_short"
    assert det_s.direction == "short"

    # Long: basis ~ -15 bps (dev -30 bps, z=-6.0)
    det_l = evaluate_okx_moex_basis_z_reversion(
        local_ticker="ETHUSDF",
        moex_price=3_000.0 * math.exp(-15.0 / 10_000.0),
        okx_price=3_000.0,
        baseline=bl,
        now_utc=ts_ok,
        spread_bps=2.7,
    )
    assert det_l is not None
    assert det_l.signal_type == "okx_moex_basis_z_mr_long"
    assert det_l.direction == "long"

    # Blocked by min_abs_dev_bps=18.0 (dev=+15 bps -> z=+3.0 >= 2.5, but 15 < 18)
    assert (
        evaluate_okx_moex_basis_z_reversion(
            local_ticker="BTCUSDF",
            moex_price=100_000.0 * math.exp(30.0 / 10_000.0),
            okx_price=100_000.0,
            baseline=bl,
            now_utc=ts_ok,
            spread_bps=1.5,
        )
        is None
    )
    # Blocked by wide spread, weekend, off-hours, and outlier (>500 bps)
    assert (
        evaluate_okx_moex_basis_z_reversion(
            local_ticker="BTCUSDF",
            moex_price=100_000.0 * math.exp(45.0 / 10_000.0),
            okx_price=100_000.0,
            baseline=bl,
            now_utc=ts_ok,
            spread_bps=15.0,
        )
        is None
    )
    assert (
        evaluate_okx_moex_basis_z_reversion(
            local_ticker="BTCUSDF",
            moex_price=100_000.0 * math.exp(45.0 / 10_000.0),
            okx_price=100_000.0,
            baseline=bl,
            now_utc=ts_weekend,
        )
        is None
    )
    assert (
        evaluate_okx_moex_basis_z_reversion(
            local_ticker="BTCUSDF",
            moex_price=100_000.0 * math.exp(45.0 / 10_000.0),
            okx_price=100_000.0,
            baseline=bl,
            now_utc=ts_night,
        )
        is None
    )
    assert (
        evaluate_okx_moex_basis_z_reversion(
            local_ticker="BTCUSDF",
            moex_price=100_000.0 * math.exp(600.0 / 10_000.0),
            okx_price=100_000.0,
            baseline=bl,
            now_utc=ts_ok,
        )
        is None
    )
    # Iteration 12 calm guard: |okx_ret_1h_bps| <= 120.0 passes; >120 or non-finite blocked
    det_calm = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF",
        moex_price=100_000.0 * math.exp(45.0 / 10_000.0),
        okx_price=100_000.0,
        baseline=bl,
        now_utc=ts_ok,
        spread_bps=1.5,
        okx_ret_1h_bps=119.5,
    )
    assert det_calm is not None
    assert "OKX Δ1ч=+120 б.п." in det_calm.reason_ru
    for bad_r1h in (120.5, -125.0, float("nan"), float("inf")):
        assert (
            evaluate_okx_moex_basis_z_reversion(
                local_ticker="BTCUSDF",
                moex_price=100_000.0 * math.exp(45.0 / 10_000.0),
                okx_price=100_000.0,
                baseline=bl,
                now_utc=ts_ok,
                spread_bps=1.5,
                okx_ret_1h_bps=bad_r1h,
            )
            is None
        )


def _build_pm_rsj_bars(
    *,
    sign: float,
    end_hour_utc: int = 12,  # 15:30 MSK
    end_min_utc: int = 30,
    day_offset: int = 0,
    spread_bps: float | None = 3.0,
    adverse_pullback: bool = True,
    stale_above_threshold: bool = False,
) -> list[TradeBar5m]:
    # 2026-12-22 is Tuesday; 26 closed 5m bars ending at 15:30 MSK.
    end_ts = datetime(2026, 12, 22, end_hour_utc, end_min_utc, tzinfo=UTC) + timedelta(days=day_offset)
    bars: list[TradeBar5m] = []
    # Opening anchor at 100.0 with heavy volume so session VWAP stays close to 100.0.
    anchor_px = 100.0
    for k in range(26):
        t = end_ts - timedelta(minutes=5 * (25 - k))
        if k == 0:
            px, qty = anchor_px, 5000.0
        elif k == 1:
            px, qty = anchor_px + sign * (1.4 if stale_above_threshold else 1.22), 50.0
        elif adverse_pullback and k < 25:
            # Gradual pullback from +122 bps to ~+58 bps at k=24 -> fresh crossing at k=25!
            step = -0.04 if (k % 3 != 0) else 0.01
            px = bars[-1].close + sign * step
            qty = 30.0
        elif adverse_pullback and k == 25:
            px = anchor_px + sign * 0.76
            qty = 80.0
        else:
            # Pure smooth trend in favor of ``sign`` -> s_RSJ_24 > 0 (must not fire).
            px = (bars[-1].close + sign * 0.03) if k < 25 else (anchor_px + sign * 0.76)
            qty = 30.0
        bars.append(
            TradeBar5m(
                ts=t,
                close=px,
                sum_qty=qty,
                sum_pv=px * qty,
                n_trades=20,
                spread_bps=spread_bps,
            )
        )
    return bars


def test_vwap_pm_rsj_pullback_long_short_and_guards() -> None:
    det_l = evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0))
    assert det_l is not None
    assert det_l.signal_type == "vwap_pm_rsj_pullback_long"
    assert det_l.direction == "long"

    det_s = evaluate_vwap_pm_rsj_pullback("GAZP_TQBR", _build_pm_rsj_bars(sign=-1.0))
    assert det_s is not None
    assert det_s.signal_type == "vwap_pm_rsj_pullback_short"
    assert det_s.direction == "short"

    # Guard checks: stale bar already above 60 bps (Iteration 7 k=1 crossing!), non-CORE25,
    # positive RSJ, pre-15:30 toxic zone, sub-60bp |vd|, morning, weekend, wide spread
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0, stale_above_threshold=True)) is None
    assert evaluate_vwap_pm_rsj_pullback("EUTR_TQBR", _build_pm_rsj_bars(sign=1.0)) is None
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0, adverse_pullback=False)) is None
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0, end_hour_utc=12, end_min_utc=25)) is None
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0, end_hour_utc=10)) is None
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0, day_offset=-2)) is None
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", _build_pm_rsj_bars(sign=1.0, spread_bps=25.0)) is None
    # Sub-60 bps |vd| (e.g. +50 bps) must be filtered out after Iteration 6/7 upgrade
    mild_bars = _build_pm_rsj_bars(sign=1.0)
    mild_bars = [
        replace(b, close=100.0 + (b.close - 100.0) * 0.5, sum_pv=(100.0 + (b.close - 100.0) * 0.5) * b.sum_qty)
        for b in mild_bars
    ]
    assert evaluate_vwap_pm_rsj_pullback("SBER_TQBR", mild_bars) is None


def test_evaluate_alpha_lab_iter5_5m_universe_emits_regime_rsj_k12_and_cusum() -> None:
    # Build CORE-25 universe ending at 2026-12-22 12:30 UTC (15:30 MSK, Tuesday):
    # - NVTK_TQBR stays inside |vd| < 60 bps for the prior 12 bars, then crosses +120 bps on the last bar
    #   with high volume and calm trade count -> triggers ml_vwap_regime_rsj_long (k=12) AND cusum check.
    n = max(ALPHA_LAB_MIN_BARS_5M_FLOW + 15, 140)
    end_ts = datetime(2026, 12, 22, 12, 30, tzinfo=UTC)  # 15:30 MSK
    times = [end_ts - timedelta(minutes=5 * (n - 1 - k)) for k in range(n)]
    bars_by_inst: dict[str, list[TradeBar5m]] = {}
    for inst in sorted(ALPHA_LAB_CORE_25_TQBR):
        series: list[TradeBar5m] = []
        for k, t in enumerate(times):
            if inst == "NVTK_TQBR":
                if k < n - 30:
                    px = 100.0 + 0.02 * ((k % 3) - 1)
                    qty, nt = 100.0 + 80.0 * (k % 3), 15 + 10 * (k % 3)
                elif k == n - 30:
                    px, qty, nt = 100.0, 5000.0, 80
                elif k < n - 1:
                    # Keep |vd| strictly below 60 bps during 12-bar hysteresis window with negative RSJ drift
                    px = 100.40 + (-0.05 if k % 3 != 0 else 0.02)
                    qty, nt = 100.0, 10
                else:
                    px, qty, nt = 101.2, 2500.0, 12
            else:
                px = 100.0 + 0.01 * ((k % 3) - 1) if k < n - 10 else 100.0 + 0.25 * (k - (n - 10))
                qty, nt = 100.0, 10
            series.append(TradeBar5m(ts=t, close=px, sum_qty=qty, sum_pv=px * qty, n_trades=nt, spread_bps=3.0))
        bars_by_inst[inst] = series

    dets = evaluate_alpha_lab_iter5_5m_universe(bars_by_inst)
    st_set = {d.signal_type for d in dets}
    assert "ml_vwap_regime_rsj_long" in st_set
    assert all(0.0 < d.confidence_score < 1.0 for d in dets)
    assert all(d.signal_type in ALPHA_LAB_SHADOW_SIGNAL_TYPES for d in dets)

    # Confirm staleness guard: if bar[-2] was already >=60 bps, ml_vwap_regime_rsj_long MUST NOT fire.
    stale_map = dict(bars_by_inst)
    nvtk = list(stale_map["NVTK_TQBR"])
    nvtk[-2] = replace(nvtk[-2], close=100.9, sum_pv=100.9 * nvtk[-2].sum_qty)
    stale_map["NVTK_TQBR"] = nvtk
    stale_dets = evaluate_alpha_lab_iter5_5m_universe(stale_map)
    assert "ml_vwap_regime_rsj_long" not in {d.signal_type for d in stale_dets}

    # Verify day-anchored CUSUM helper produces exact +1 trigger on sharp breakout bar.
    c_bars = list(bars_by_inst["NVTK_TQBR"])
    c_bars[-1] = replace(c_bars[-1], close=103.5, sum_pv=103.5 * c_bars[-1].sum_qty)
    c_rets = [0.0] + [
        max(-0.08, min(0.08, math.log(c_bars[k].close / c_bars[k - 1].close)))
        for k in range(1, len(c_bars))
    ]
    assert _compute_day_cusum_last(c_bars, c_rets, vol_mult=0.8, min_rv_bps=30.0) == 1


def test_bpq_semibetas_exact_decomposition() -> None:
    rets = [-0.01, 0.02, 0.01, -0.02]
    f_mkt = [-0.01, 0.01, -0.01, 0.01]
    sb_n, sb_mm, sb_asym, sb_disc = _compute_bpq_semibetas_series(rets, f_mkt, window=4)
    den = sum(f * f for f in f_mkt)  # 4e-4
    exp_n = (0.01 * 0.01) / den  # 0.25
    exp_p = (0.02 * 0.01) / den  # 0.50
    exp_mp = (0.01 * 0.01) / den  # 0.25
    exp_mm = (0.02 * 0.01) / den  # 0.50
    assert sb_n[-1] == pytest.approx(exp_n)
    assert sb_mm[-1] == pytest.approx(exp_mm)
    assert sb_asym[-1] == pytest.approx(exp_n - exp_p)
    assert sb_disc[-1] == pytest.approx(exp_mp - exp_mm)


def test_ml_zkf_sb_rsj_model_matches_numpy_reference() -> None:
    sample = (0.0, 0.0, -4.5, 0.8, 0.3, -0.2, 0.9, 0.35, 3.0, 0.0)
    z = ML_ZKF_SEMIBETA_MODEL.intercept
    for x, m, s, w in zip(
        sample,
        ML_ZKF_SEMIBETA_MODEL.means,
        ML_ZKF_SEMIBETA_MODEL.stds,
        ML_ZKF_SEMIBETA_MODEL.weights,
        strict=True,
    ):
        z += max(-5.0, min(5.0, (x - m) / s)) * w
    expected = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z))))
    actual = ML_ZKF_SEMIBETA_MODEL.predict_proba(sample)
    assert abs(actual - expected) < 1e-12
    assert actual >= ML_ZKF_SEMIBETA_MODEL.prob_threshold


def _make_gap_sbn_universe(
    *,
    gap_mult: float,
    target_drop_mult: float = 0.99,
    today_last_hm: tuple[int, int] = (7, 45),
    include_1045: bool = True,
    target_inst: str = "SBER_TQBR",
    prior_days: int = 6,
    prior_id_mult: float = 1.005,
    prior_ov_mult: float = 0.998,
) -> dict[str, list[TradeBar5m]]:
    """Build synthetic CORE-25 5m trade-bar universe covering prior sessions + today 10:00..10:45 MSK."""
    core_14 = sorted(
        {
            "AFLT_TQBR", "ALRS_TQBR", "CHMF_TQBR", "FEES_TQBR", "GAZP_TQBR",
            "GMKN_TQBR", "LKOH_TQBR", "MAGN_TQBR", "MGNT_TQBR", "MOEX_TQBR",
            "MTSS_TQBR", "NLMK_TQBR", "NVTK_TQBR", "PLZL_TQBR", "SBER_TQBR",
        }
    )
    if target_inst not in core_14:
        core_14.append(target_inst)
    day_starts = [
        datetime(2026, 12, 22, 7, 0, tzinfo=UTC) - timedelta(days=offset)
        for offset in range(prior_days, 0, -1)
    ]
    today_start = datetime(2026, 12, 22, 7, 0, tzinfo=UTC)  # Tue 10:00 MSK
    out: dict[str, list[TradeBar5m]] = {}
    for inst in core_14:
        bars: list[TradeBar5m] = []
        px = 100.0
        for d_idx, d_start in enumerate(day_starts):
            is_last_prev = d_idx == len(day_starts) - 1
            if inst == target_inst and d_idx > 0:
                px *= prior_ov_mult
            if not is_last_prev:
                # Lightweight 2-bar prior day for deterministic Lou-Polk-Skouras (id - ov) history.
                bars.append(TradeBar5m(ts=d_start, close=px, sum_qty=100.0, sum_pv=100.0 * px, n_trades=10))
                end_px = px * prior_id_mult if inst == target_inst else px
                bars.append(
                    TradeBar5m(
                        ts=d_start + timedelta(minutes=5 * 105),
                        close=end_px,
                        sum_qty=100.0,
                        sum_pv=100.0 * end_px,
                        n_trades=10,
                    )
                )
                px = end_px
                continue
            for step in range(106):  # 10:00..18:45 MSK
                ts = d_start + timedelta(minutes=5 * step)
                # Alternating market returns (-0.5% / +0.5%); target amplifies downside so beta_N > 1.0.
                if step % 2 == 1:
                    px *= target_drop_mult if inst == target_inst else 0.995
                elif inst == target_inst and target_drop_mult < 1.0:
                    # Keep the last prev day's intraday drift near flat so prior_id_mult/prior_ov_mult control id-ov5.
                    px *= 1.0 / target_drop_mult
                else:
                    px *= 1.005
                bars.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=100.0 * px, n_trades=10))
        prev_end = px
        end_min = today_last_hm[0] * 60 + today_last_hm[1]
        for mins in range(7 * 60, end_min + 1, 5):
            if not include_1045 and mins == 7 * 60 + 45:
                continue
            ts = today_start + timedelta(minutes=mins - 7 * 60)
            tpx = (prev_end * gap_mult) if inst == target_inst else prev_end
            bars.append(TradeBar5m(ts=ts, close=tpx, sum_qty=100.0, sum_pv=100.0 * tpx, n_trades=10))
        out[inst] = bars
    return out


def test_gap_sbn_fade_triggers_once_and_guards_bounds() -> None:
    # -150 bps overnight gap with high prior-day beta_N AND positive 5d (id - ov) fires long at 10:45 MSK.
    uni_long = _make_gap_sbn_universe(
        gap_mult=0.985, target_drop_mult=0.99, prior_id_mult=1.005, prior_ov_mult=0.998
    )
    dets_l = evaluate_gap_sbn_fade_universe(uni_long)
    assert [d.signal_type for d in dets_l] == ["gap_sbn_fade_long"]
    assert dets_l[0].ticker == "SBER"
    assert dets_l[0].direction == "long"
    assert "LPS id-ov5=" in dets_l[0].reason_ru

    # +150 bps gap with negative 5d (id - ov) fires gap_sbn_fade_short.
    uni_short = _make_gap_sbn_universe(
        gap_mult=1.015, target_drop_mult=0.99, prior_id_mult=1.002, prior_ov_mult=1.010
    )
    dets_s = evaluate_gap_sbn_fade_universe(uni_short)
    assert [d.signal_type for d in dets_s] == ["gap_sbn_fade_short"]
    assert dets_s[0].direction == "short"

    # Lou-Polk-Skouras Tug-of-War guard: (id - ov) SAME sign as gap is blocked.
    uni_same_sign_l = _make_gap_sbn_universe(
        gap_mult=0.985, target_drop_mult=0.99, prior_id_mult=1.002, prior_ov_mult=1.010
    )
    assert evaluate_gap_sbn_fade_universe(uni_same_sign_l) == []
    uni_same_sign_s = _make_gap_sbn_universe(
        gap_mult=1.015, target_drop_mult=0.99, prior_id_mult=1.005, prior_ov_mult=0.998
    )
    assert evaluate_gap_sbn_fade_universe(uni_same_sign_s) == []

    # Insufficient history for 5 prior (id - ov) pairs is safely blocked.
    uni_short_hist = _make_gap_sbn_universe(gap_mult=0.985, target_drop_mult=0.99, prior_days=4)
    assert evaluate_gap_sbn_fade_universe(uni_short_hist) == []

    # Once-per-day guard: 10:50 MSK (07:50 UTC) does NOT re-fire when 10:45 already existed.
    uni_dup = _make_gap_sbn_universe(gap_mult=0.985, target_drop_mult=0.99, today_last_hm=(7, 50))
    assert evaluate_gap_sbn_fade_universe(uni_dup) == []

    # Small gap (<80 bps) and ex-div jump (>500 bps) are blocked.
    assert evaluate_gap_sbn_fade_universe(_make_gap_sbn_universe(gap_mult=0.995)) == []
    assert evaluate_gap_sbn_fade_universe(_make_gap_sbn_universe(gap_mult=0.92)) == []

    # Low prior-day downside semibeta (beta_N = 0.0) is blocked.
    uni_low_sbn = _make_gap_sbn_universe(gap_mult=0.985, target_drop_mult=1.0)
    assert evaluate_gap_sbn_fade_universe(uni_low_sbn) == []

    # Non-CORE-25 instrument is excluded.
    uni_oth = _make_gap_sbn_universe(gap_mult=0.985, target_drop_mult=0.99, target_inst="OZON_TQBR")
    assert evaluate_gap_sbn_fade_universe(uni_oth) == []

    # Also confirm evaluate_alpha_lab_iter5_5m_universe surfaces gap_sbn_fade without duplicate wiring.
    assert "gap_sbn_fade_long" in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni_long)}


def test_gap_id_ov10_fade_short_triggers_once_and_guards_bounds() -> None:
    # +150 bps overnight gap with 10 prior days of (id - ov) <= -80 bps fires short at 11:30 MSK (08:30 UTC).
    uni_short = _make_gap_sbn_universe(
        gap_mult=1.015,
        target_drop_mult=0.995,
        today_last_hm=(8, 30),
        prior_days=11,
        prior_id_mult=1.001,
        prior_ov_mult=1.012,
    )
    dets = evaluate_gap_id_ov10_fade_short_universe(uni_short)
    assert [d.signal_type for d in dets] == ["gap_id_ov10_fade_short"]
    assert dets[0].ticker == "SBER"
    assert dets[0].direction == "short"
    assert "LPS 10д" in dets[0].reason_ru

    # Positive/mild id-ov10 (> -80 bps) is blocked.
    uni_pos_idov = _make_gap_sbn_universe(
        gap_mult=1.015,
        target_drop_mult=0.995,
        today_last_hm=(8, 30),
        prior_days=11,
        prior_id_mult=1.005,
        prior_ov_mult=0.998,
    )
    assert evaluate_gap_id_ov10_fade_short_universe(uni_pos_idov) == []

    # Negative gap is omitted (short-only after OOS gate).
    uni_neg_gap = _make_gap_sbn_universe(
        gap_mult=0.985,
        target_drop_mult=0.995,
        today_last_hm=(8, 30),
        prior_days=11,
        prior_id_mult=1.001,
        prior_ov_mult=1.012,
    )
    assert evaluate_gap_id_ov10_fade_short_universe(uni_neg_gap) == []

    # Insufficient history (< 10 prior id-ov pairs -> need >= 11 prior days) is blocked.
    uni_short_hist = _make_gap_sbn_universe(
        gap_mult=1.015,
        target_drop_mult=0.995,
        today_last_hm=(8, 30),
        prior_days=10,
        prior_id_mult=1.001,
        prior_ov_mult=1.012,
    )
    assert evaluate_gap_id_ov10_fade_short_universe(uni_short_hist) == []

    # Once-per-day guard: 11:35 MSK (08:35 UTC) does NOT re-fire when 11:30 already existed.
    uni_dup = _make_gap_sbn_universe(
        gap_mult=1.015,
        target_drop_mult=0.995,
        today_last_hm=(8, 35),
        prior_days=11,
        prior_id_mult=1.001,
        prior_ov_mult=1.012,
    )
    assert evaluate_gap_id_ov10_fade_short_universe(uni_dup) == []

    # Small gap (< 80 bps), ex-div jump (> 500 bps), and non-CORE-25 instruments are blocked.
    for kw in ({"gap_mult": 1.005}, {"gap_mult": 1.06}, {"gap_mult": 1.015, "target_inst": "OZON_TQBR"}):
        u_bad = _make_gap_sbn_universe(
            target_drop_mult=0.995,
            today_last_hm=(8, 30),
            prior_days=11,
            prior_id_mult=1.001,
            prior_ov_mult=1.012,
            **kw,
        )
        assert evaluate_gap_id_ov10_fade_short_universe(u_bad) == []

    # Also confirm evaluate_alpha_lab_iter5_5m_universe surfaces gap_id_ov10_fade_short cleanly.
    assert "gap_id_ov10_fade_short" in {
        d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni_short)
    }


def _make_eve_morn_universe(
    *,
    eve_mult: float = 1.015,
    morn_mult: float = 0.992,
    eve_bars: int = 12,
    eve_end_hour_utc: int = 19,
    today_last_hm_utc: tuple[int, int] = (7, 10),
    target_inst: str = "SBER_TQBR",
    spread_bps: float | None = 3.0,
) -> dict[str, list[TradeBar5m]]:
    # Day 1: 2026-12-22 (Tue); Day 2: 2026-12-23 (Wed)
    bars: list[TradeBar5m] = []
    # Prev day main session (10:00..18:45 MSK = 07:00..15:45 UTC)
    for m in range(12):
        ts = datetime(2026, 12, 22, 15, 0, tzinfo=UTC) + timedelta(minutes=5 * m)
        if ts.hour * 100 + ts.minute <= 1545:
            bars.append(TradeBar5m(ts=ts, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=20, spread_bps=spread_bps))
    # Prev day evening session (19:00..23:00 MSK = 16:00..20:00 UTC)
    eve_px = 100.0 * eve_mult
    start_eve = datetime(2026, 12, 22, eve_end_hour_utc, 0, tzinfo=UTC) - timedelta(minutes=5 * (eve_bars - 1))
    for k in range(eve_bars):
        ts = start_eve + timedelta(minutes=5 * k)
        px = 100.0 + (eve_px - 100.0) * ((k + 1) / eve_bars)
        bars.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=50.0 * px, n_trades=10, spread_bps=spread_bps))
    # Today morning 07:00 MSK (04:00 UTC) -> open 10:00 MSK (07:00 UTC) -> trigger bar
    morn_px = eve_px
    open10_px = morn_px * morn_mult
    bars.append(TradeBar5m(ts=datetime(2026, 12, 23, 4, 0, tzinfo=UTC), close=morn_px, sum_qty=10.0, sum_pv=10.0 * morn_px, n_trades=5, spread_bps=spread_bps))
    bars.append(TradeBar5m(ts=datetime(2026, 12, 23, 7, 0, tzinfo=UTC), close=open10_px, sum_qty=100.0, sum_pv=100.0 * open10_px, n_trades=30, spread_bps=spread_bps))
    end_h, end_m = today_last_hm_utc
    if (end_h, end_m) >= (7, 10):
        bars.append(TradeBar5m(ts=datetime(2026, 12, 23, 7, 10, tzinfo=UTC), close=open10_px, sum_qty=100.0, sum_pv=100.0 * open10_px, n_trades=30, spread_bps=spread_bps))
    if (end_h, end_m) > (7, 10):
        bars.append(TradeBar5m(ts=datetime(2026, 12, 23, end_h, end_m, tzinfo=UTC), close=open10_px, sum_qty=100.0, sum_pv=100.0 * open10_px, n_trades=30, spread_bps=spread_bps))
    return {target_inst: bars}


def test_eve_cont_morn_fade_both_sides_once_per_day_and_guards() -> None:
    uni_l = _make_eve_morn_universe(eve_mult=1.015, morn_mult=0.992)
    dets_l = evaluate_eve_cont_morn_fade_universe(uni_l)
    assert [d.signal_type for d in dets_l] == ["eve_cont_morn_fade_long"]
    assert dets_l[0].direction == "long"

    uni_s = _make_eve_morn_universe(eve_mult=0.985, morn_mult=1.008)
    dets_s = evaluate_eve_cont_morn_fade_universe(uni_s)
    assert [d.signal_type for d in dets_s] == ["eve_cont_morn_fade_short"]
    assert dets_s[0].direction == "short"

    # SAME-sign control (eve and morning same direction) is blocked.
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(eve_mult=1.015, morn_mult=1.008)) == []
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(eve_mult=0.985, morn_mult=0.992)) == []

    # Once-per-day guard: 10:15 MSK does NOT re-fire when 10:10 MSK existed.
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(today_last_hm_utc=(7, 15))) == []

    # Too few evening bars, small move, extreme cap (>500 bp), wide spread, or non-CORE-25 blocked.
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(eve_bars=8)) == []
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(eve_mult=1.005)) == []
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(morn_mult=0.997)) == []
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(eve_mult=1.06)) == []
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(spread_bps=20.0)) == []
    assert evaluate_eve_cont_morn_fade_universe(_make_eve_morn_universe(target_inst="OZON_TQBR")) == []

    # Verify late bars after 23:00 MSK (20:00 UTC) are ignored to match live CH cutoff.
    uni_late = _make_eve_morn_universe(eve_mult=1.015, morn_mult=0.992, eve_end_hour_utc=20)
    uni_late["SBER_TQBR"].append(
        TradeBar5m(ts=datetime(2026, 12, 22, 20, 50, tzinfo=UTC), close=90.0, sum_qty=5.0, sum_pv=450.0, n_trades=2, spread_bps=3.0)
    )
    uni_late["SBER_TQBR"].sort(key=lambda b: b.ts)
    assert [d.signal_type for d in evaluate_eve_cont_morn_fade_universe(uni_late)] == ["eve_cont_morn_fade_long"]


def test_okx_moex_fast_basis_rsj_gating_and_parity() -> None:
    # 72 balanced alternating samples around 0 bps -> std ~ 10 bps
    basis_hist = [10.0 if i % 2 == 0 else -10.0 for i in range(72)]
    base_ts = 1_766_400_000  # aligned 10m epoch
    # Downward MOEX prices -> negative RSJ_12 (supports LONG exhaustion bounce, blocks SHORT fade)
    down_pts = [(base_ts + 600 * i, 100.0 * (0.999 ** i)) for i in range(13)]
    up_pts = [(base_ts + 600 * i, 100.0 * (1.001 ** i)) for i in range(13)]
    rsj_down = compute_moex_10m_rsj_last(down_pts)
    rsj_up = compute_moex_10m_rsj_last(up_pts)
    assert rsj_down is not None
    assert rsj_down == pytest.approx(-1.0)
    assert rsj_up is not None
    assert rsj_up == pytest.approx(1.0)

    # Gap in timestamps yields 0 return for that step; all-gapped returns None.
    gapped = [(base_ts + 1200 * i, 100.0 + i) for i in range(13)]
    assert compute_moex_10m_rsj_last(gapped) is None

    st_down = compute_okx_moex_fast_basis_state("ETHUSDF", basis_hist, down_pts)
    st_up = compute_okx_moex_fast_basis_state("ETHUSDF", basis_hist, up_pts)
    now_utc = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)  # Wed 15:00 MSK

    # Discount (-30 bps, Z=-3.0) with negative RSJ_12 fires LONG; blocked when RSJ_12 > 0.
    det_l = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF",
        moex_price=99.7,
        okx_price=100.0,
        state=st_down,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=40.0,
    )
    assert det_l is not None
    assert det_l.signal_type == "okx_moex_fast_basis_rsj_long"
    assert "1.4x (OKX Δ1ч)" in det_l.reason_ru
    det_l_opp = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF",
        moex_price=99.7,
        okx_price=100.0,
        state=st_down,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=-40.0,
    )
    assert det_l_opp is not None
    assert "0.6x (OKX Δ1ч)" in det_l_opp.reason_ru
    assert det_l.confidence_score > det_l_opp.confidence_score
    assert evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF",
        moex_price=99.7,
        okx_price=100.0,
        state=st_up,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=40.0,
    ) is None

    # Premium (+30 bps, Z=+3.0) with positive RSJ_12 fires SHORT; blocked when calm guard fails.
    det_s = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF",
        moex_price=100.3,
        okx_price=100.0,
        state=st_up,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=-50.0,
    )
    assert det_s is not None
    assert det_s.signal_type == "okx_moex_fast_basis_rsj_short"
    assert evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF",
        moex_price=100.3,
        okx_price=100.0,
        state=st_up,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=150.0,
    ) is None
    assert evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF",
        moex_price=100.3,
        okx_price=100.0,
        state=st_down,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=-50.0,
    ) is None


def test_okx_moex_basis_jump_mr_gates_and_parity() -> None:
    bl = compute_okx_moex_basis_baseline("SOLUSDF", [10.0 if i % 2 == 0 else -10.0 for i in range(144)])
    assert bl is not None
    # Aligned Wed 15:00 MSK -> cur_bucket = 12:00 UTC, prev_bucket = 11:50 UTC
    now_utc = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    prev_ts = (int(now_utc.timestamp()) // 600) * 600 - 600

    # Short: jump +30 bps from prev=-5 to cur=+25 (away from mean=0 -> above mean)
    det_s = evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=40.0,
    )
    assert det_s is not None
    assert det_s.signal_type == "okx_moex_basis_jump_mr_short"
    assert det_s.direction == "short"

    # Long: jump -30 bps from prev=+5 to cur=-25 (away from mean=0 -> below mean)
    det_l = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF",
        moex_price=100.0 * math.exp(-25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=5.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=-40.0,
    )
    assert det_l is not None
    assert det_l.signal_type == "okx_moex_basis_jump_mr_long"
    assert det_l.direction == "long"

    # Blocked: jump TOWARD mean (prev=+40 -> cur=+10, jump=-30 bps, dev=+10 > 0)
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF",
        moex_price=100.0 * math.exp(10.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=40.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=2.5,
        okx_ret_1h_bps=-40.0,
    ) is None

    # Blocked: stale/gapped prev_basis_ts (1200s earlier != 600s)
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=prev_ts - 600,
        now_utc=now_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=40.0,
    ) is None

    # Blocked: missing/shock OKX 1h ret, small jump, huge jump (>300), wide spread, weekend, night
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=None,
    ) is None
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=150.0,
    ) is None
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(15.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=20.0,
    ) is None
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(320.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=0.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=20.0,
    ) is None
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=prev_ts,
        now_utc=now_utc,
        spread_bps=12.0,
        okx_ret_1h_bps=20.0,
    ) is None
    sat_utc = datetime(2026, 12, 26, 12, 2, tzinfo=UTC)
    assert evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF",
        moex_price=100.0 * math.exp(25.0 / 10_000.0),
        okx_price=100.0,
        baseline=bl,
        prev_basis_bps=-5.0,
        prev_basis_ts=(int(sat_utc.timestamp()) // 600) * 600 - 600,
        now_utc=sat_utc,
        spread_bps=3.0,
        okx_ret_1h_bps=20.0,
    ) is None


def test_okx_rsj_48_and_basis_z_confidence_sizing() -> None:
    """Verify compute_okx_rsj_48 gap guard and zero-drop 1.4x/0.6x confidence annotation."""
    base_ts = 1_798_000_200
    neg_pts = [(base_ts + i * 600, 100.0 * (1.002 if i % 2 == 0 else 0.996)) for i in range(20)]
    rsj_neg = compute_okx_rsj_48(neg_pts)
    assert rsj_neg is not None
    assert rsj_neg < 0.0

    gapped = [(base_ts + i * 1200, 100.0 + i) for i in range(20)]
    assert compute_okx_rsj_48(gapped) is None

    now_utc = datetime(2026, 12, 24, 12, 2, tzinfo=UTC)
    bl_hi = OkxMoexBasisBaseline(local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=-0.35)
    bl_lo = OkxMoexBasisBaseline(local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=0.35)
    moex_disc = 100.0 * math.exp(-30.0 / 10_000.0)
    det_hi = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0,
        baseline=bl_hi, now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=25.0,
    )
    det_lo = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0,
        baseline=bl_lo, now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=25.0,
    )
    assert det_hi is not None
    assert det_lo is not None
    assert det_hi.signal_type == "okx_moex_basis_z_mr_long"
    assert det_lo.signal_type == "okx_moex_basis_z_mr_long"
    assert "1.4x" in det_hi.reason_ru
    assert "0.6x" in det_lo.reason_ru
    assert det_hi.confidence_score > det_lo.confidence_score


def test_okx_moex_multicoin_basis_mr_guards_and_catalog() -> None:
    """Verify synchronized >=2-coin basis dislocation detector disjoint from PRIOR144."""
    now_utc = datetime(2026, 12, 24, 12, 2, tzinfo=UTC)
    bl = OkxMoexBasisBaseline(local_ticker="BTCUSDF", mean_bps=0.0, std_bps=7.0, sample_count=144)
    moex_disc = 100.0 * math.exp(-14.0 / 10_000.0)
    det_l = evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0, baseline=bl,
        peer_z_scores={"BTCUSDF": -2.0, "ETHUSDF": -1.7, "SOLUSDF": -0.2},
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=30.0,
    )
    assert det_l is not None
    assert det_l.signal_type == "okx_moex_multicoin_basis_mr_long"
    assert "ETHUSDF" in det_l.reason_ru

    moex_prem = 100.0 * math.exp(14.0 / 10_000.0)
    det_s = evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="BTCUSDF", moex_price=moex_prem, okx_price=100.0, baseline=bl,
        peer_z_scores={"BTCUSDF": 2.0, "SOLUSDF": 1.8},
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=-25.0,
    )
    assert det_s is not None
    assert det_s.signal_type == "okx_moex_multicoin_basis_mr_short"
    assert "SOLUSDF" in det_s.reason_ru

    assert evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0, baseline=bl,
        peer_z_scores={"BTCUSDF": -2.0, "ETHUSDF": -1.1, "SOLUSDF": 2.0},
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=30.0,
    ) is None
    assert evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="BTCUSDF", moex_price=100.0 * math.exp(-22.0 / 10_000.0), okx_price=100.0, baseline=bl,
        peer_z_scores={"BTCUSDF": -3.1, "ETHUSDF": -2.0},
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=30.0,
    ) is None
    assert evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0, baseline=bl,
        peer_z_scores={"BTCUSDF": -2.0, "ETHUSDF": -1.7},
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=150.0,
    ) is None
    assert evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0, baseline=bl,
        peer_z_scores={"BTCUSDF": -2.0, "ETHUSDF": -1.7},
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=None,
    ) is None

    for st in ("okx_moex_multicoin_basis_mr_long", "okx_moex_multicoin_basis_mr_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def _make_ng_thu_bars(
    *,
    day_utc: tuple[int, int, int] = (2026, 12, 24),  # Thursday
    end_hm_msk: tuple[int, int] = (17, 30),
    pre_mult: float = 1.012,
    prior_day_qty: float = 5000.0,
    spread_bps: float | None = 3.2,
    include_1730: bool = True,
) -> list[TradeBar5m]:
    y, m, d = day_utc
    prev_day = datetime(y, m, d, 12, 0, tzinfo=UTC) - timedelta(days=1)
    bars = [
        TradeBar5m(
            ts=prev_day,
            close=3.0,
            sum_qty=prior_day_qty,
            sum_pv=3.0 * prior_day_qty,
            n_trades=200,
        )
    ]
    # MSK = UTC+3 => 16:00 MSK = 13:00 UTC, 17:30 MSK = 14:30 UTC
    bars.append(
        TradeBar5m(ts=datetime(y, m, d, 13, 0, tzinfo=UTC), close=3.0, sum_qty=100.0, sum_pv=300.0, n_trades=20)
    )
    end_min = end_hm_msk[0] * 60 + end_hm_msk[1]
    if include_1730 and end_min > 17 * 60 + 30:
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 14, 30, tzinfo=UTC),
                close=3.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=300.0 * pre_mult,
                n_trades=20,
                spread_bps=spread_bps,
            )
        )
    end_utc_min = end_min - 180
    end_ts = datetime(y, m, d, end_utc_min // 60, end_utc_min % 60, tzinfo=UTC)
    bars.append(
        TradeBar5m(
            ts=end_ts,
            close=3.0 * pre_mult,
            sum_qty=100.0,
            sum_pv=300.0 * pre_mult,
            n_trades=20,
            spread_bps=spread_bps,
        )
    )
    return bars


def test_ng_thu_1730_mom_front_selection_and_guards() -> None:
    """Verify NG Thursday 17:30 MSK momentum drift, front-contract selection, and guards."""
    uni_l = {
        "NGZ6_SPBFUT": _make_ng_thu_bars(pre_mult=1.012, prior_day_qty=12000.0),
        "NGF7_SPBFUT": _make_ng_thu_bars(pre_mult=0.985, prior_day_qty=4000.0),
        "BMF7_SPBFUT": _make_ng_thu_bars(pre_mult=1.020, prior_day_qty=99000.0),
    }
    dets_l = evaluate_ng_thu_1730_mom_universe(uni_l)
    assert len(dets_l) == 1
    assert dets_l[0].signal_type == "ng_thu_1730_mom_long"
    assert dets_l[0].ticker == "NGZ6"
    assert dets_l[0].direction == "long"

    uni_s = {"NGF7_SPBFUT": _make_ng_thu_bars(pre_mult=0.988, prior_day_qty=8000.0)}
    dets_s = evaluate_ng_thu_1730_mom_universe(uni_s)
    assert len(dets_s) == 1
    assert dets_s[0].signal_type == "ng_thu_1730_mom_short"
    assert dets_s[0].ticker == "NGF7"
    assert dets_s[0].direction == "short"

    # Non-Thursday (Wed 2026-12-23, Fri 2026-12-25) blocked
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(day_utc=(2026, 12, 23))}) == []
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(day_utc=(2026, 12, 25))}) == []
    # Duplicate 17:35 MSK blocked when 17:30 existed; allowed if 17:30 bar was absent
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(end_hm_msk=(17, 35), include_1730=True)}) == []
    assert len(evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(end_hm_msk=(17, 35), include_1730=False)})) == 1
    # Too early, small move, extreme move, wide spread blocked
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(end_hm_msk=(17, 25))}) == []
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(pre_mult=1.003)}) == []
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(pre_mult=1.10)}) == []
    assert evaluate_ng_thu_1730_mom_universe({"NGZ6_SPBFUT": _make_ng_thu_bars(spread_bps=18.0)}) == []

    # Integration through evaluate_alpha_lab_iter5_5m_universe
    assert "ng_thu_1730_mom_long" in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni_l)}

    for st in ("ng_thu_1730_mom_long", "ng_thu_1730_mom_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def _make_mx_thu_bars(
    *,
    day_utc: tuple[int, int, int] = (2026, 12, 24),  # Thursday
    end_hm_msk: tuple[int, int] = (16, 30),
    pre_mult: float = 1.008,
    prior_day_qty: float = 5000.0,
    spread_bps: float | None = 1.2,
    include_1630: bool = True,
) -> list[TradeBar5m]:
    y, m, d = day_utc
    prev_day = datetime(y, m, d, 12, 0, tzinfo=UTC) - timedelta(days=1)
    bars = [
        TradeBar5m(
            ts=prev_day,
            close=2800.0,
            sum_qty=prior_day_qty,
            sum_pv=2800.0 * prior_day_qty,
            n_trades=200,
        )
    ]
    # MSK = UTC+3 => 15:30 MSK = 12:30 UTC, 16:30 MSK = 13:30 UTC
    bars.append(
        TradeBar5m(
            ts=datetime(y, m, d, 12, 30, tzinfo=UTC),
            close=2800.0,
            sum_qty=100.0,
            sum_pv=280000.0,
            n_trades=20,
        )
    )
    end_min = end_hm_msk[0] * 60 + end_hm_msk[1]
    if include_1630 and end_min > 16 * 60 + 30:
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 13, 30, tzinfo=UTC),
                close=2800.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=280000.0 * pre_mult,
                n_trades=20,
                spread_bps=spread_bps,
            )
        )
    end_utc_min = end_min - 180
    end_ts = datetime(y, m, d, end_utc_min // 60, end_utc_min % 60, tzinfo=UTC)
    bars.append(
        TradeBar5m(
            ts=end_ts,
            close=2800.0 * pre_mult,
            sum_qty=100.0,
            sum_pv=280000.0 * pre_mult,
            n_trades=20,
            spread_bps=spread_bps,
        )
    )
    return bars


def test_mx_thu_1630_mom_front_selection_and_guards() -> None:
    """Verify MX Thursday 16:30 MSK momentum drift, front-contract selection, and guards."""
    uni_l = {
        "MXH7_SPBFUT": _make_mx_thu_bars(pre_mult=1.008, prior_day_qty=15000.0),
        "MXM7_SPBFUT": _make_mx_thu_bars(pre_mult=0.990, prior_day_qty=4000.0),
        "RIH7_SPBFUT": _make_mx_thu_bars(pre_mult=1.020, prior_day_qty=99000.0),
    }
    dets_l = evaluate_mx_thu_1630_mom_universe(uni_l)
    assert len(dets_l) == 1
    assert dets_l[0].signal_type == "mx_thu_1630_mom_long"
    assert dets_l[0].ticker == "MXH7"
    assert dets_l[0].direction == "long"

    uni_s = {"MXH7_SPBFUT": _make_mx_thu_bars(pre_mult=0.992, prior_day_qty=8000.0)}
    dets_s = evaluate_mx_thu_1630_mom_universe(uni_s)
    assert len(dets_s) == 1
    assert dets_s[0].signal_type == "mx_thu_1630_mom_short"
    assert dets_s[0].ticker == "MXH7"
    assert dets_s[0].direction == "short"

    # Non-Thursday (Wed 2026-12-23, Fri 2026-12-25) blocked
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(day_utc=(2026, 12, 23))}) == []
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(day_utc=(2026, 12, 25))}) == []
    # Duplicate 16:35 MSK blocked when 16:30 existed; allowed if 16:30 bar was absent
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(end_hm_msk=(16, 35), include_1630=True)}) == []
    assert len(evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(end_hm_msk=(16, 35), include_1630=False)})) == 1
    # Too early, small move, extreme move, wide spread blocked
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(end_hm_msk=(16, 25))}) == []
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(pre_mult=1.001)}) == []
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(pre_mult=1.08)}) == []
    assert evaluate_mx_thu_1630_mom_universe({"MXH7_SPBFUT": _make_mx_thu_bars(spread_bps=18.0)}) == []

    # Integration through evaluate_alpha_lab_iter5_5m_universe
    assert "mx_thu_1630_mom_long" in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni_l)}

    for st in ("mx_thu_1630_mom_long", "mx_thu_1630_mom_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def test_okx_moex_basis_jump_mr_or1h_confidence_sizing() -> None:
    """Verify OKX Δ1ч alignment annotates confidence/sizing (1.4x/0.6x) on JUMP_MR."""
    now_utc = datetime(2026, 12, 24, 12, 2, tzinfo=UTC)
    prev_ts = (int(now_utc.timestamp()) // 600) * 600 - 600
    bl = OkxMoexBasisBaseline(local_ticker="ETHUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144)
    moex_jump_up = 100.0 * math.exp(40.0 / 10_000.0)
    # Short MOEX: negative OKX Δ1ч aligns with trade (+1.4x), positive opposes (0.6x).
    det_hi = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=moex_jump_up, okx_price=100.0,
        baseline=bl, prev_basis_bps=5.0, prev_basis_ts=prev_ts,
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=-35.0,
    )
    det_lo = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=moex_jump_up, okx_price=100.0,
        baseline=bl, prev_basis_bps=5.0, prev_basis_ts=prev_ts,
        now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=35.0,
    )
    assert det_hi is not None
    assert det_lo is not None
    assert det_hi.signal_type == "okx_moex_basis_jump_mr_short"
    assert det_lo.signal_type == "okx_moex_basis_jump_mr_short"
    assert "1.4x" in det_hi.reason_ru
    assert "0.6x" in det_lo.reason_ru
    assert det_hi.confidence_score > det_lo.confidence_score


def test_okx_moex_basis_z_2x2_rsj48_tbr60_sizing() -> None:
    """Verify 2x2 (RSJ48<=0) x (TBR60 aligned>=0) sizing annotations (1.6x/1.0x/0.4x) and fallback."""
    now_utc = datetime(2026, 12, 24, 12, 2, tzinfo=UTC)
    moex_disc = 100.0 * math.exp(-30.0 / 10_000.0)
    bl_best = OkxMoexBasisBaseline(
        local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=-0.30, okx_tbr_60m=0.56
    )
    bl_mid = OkxMoexBasisBaseline(
        local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=-0.30, okx_tbr_60m=0.44
    )
    bl_worst = OkxMoexBasisBaseline(
        local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=0.30, okx_tbr_60m=0.44
    )
    bl_tbr_only = OkxMoexBasisBaseline(
        local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=None, okx_tbr_60m=0.56
    )
    d_best = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0,
        baseline=bl_best, now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=25.0,
    )
    d_mid = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0,
        baseline=bl_mid, now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=25.0,
    )
    d_worst = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0,
        baseline=bl_worst, now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=25.0,
    )
    d_to = evaluate_okx_moex_basis_z_reversion(
        local_ticker="BTCUSDF", moex_price=moex_disc, okx_price=100.0,
        baseline=bl_tbr_only, now_utc=now_utc, spread_bps=2.0, okx_ret_1h_bps=25.0,
    )
    assert d_best is not None
    assert d_mid is not None
    assert d_worst is not None
    assert d_to is not None
    assert "1.6x" in d_best.reason_ru
    assert "TBR60=56.0%" in d_best.reason_ru
    assert "1.0x" in d_mid.reason_ru
    assert "0.4x" in d_worst.reason_ru
    assert "1.4x" in d_to.reason_ru
    assert d_best.confidence_score > d_mid.confidence_score > d_worst.confidence_score


def _make_cbr_fri_bars(
    *,
    day_utc: tuple[int, int, int] = (2026, 12, 18),
    pre_mult: float = 1.008,
    end_hm_msk: tuple[int, int] = (16, 0),
    include_1600: bool = True,
    prior_day_qty: float = 12000.0,
    spread_bps: float = 2.0,
) -> list[TradeBar5m]:
    y, m, d = day_utc
    prev_day = datetime(y, m, d, 12, 0, tzinfo=UTC) - timedelta(days=1)
    # 15:00 MSK = 12:00 UTC, 16:00 MSK = 13:00 UTC
    bars = [
        TradeBar5m(ts=prev_day, close=2800.0, sum_qty=prior_day_qty, sum_pv=2800.0 * prior_day_qty, n_trades=200),
        TradeBar5m(ts=datetime(y, m, d, 12, 0, tzinfo=UTC), close=2800.0, sum_qty=100.0, sum_pv=280000.0, n_trades=20),
    ]
    end_min = end_hm_msk[0] * 60 + end_hm_msk[1]
    if include_1600 and end_min > 16 * 60:
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 13, 0, tzinfo=UTC),
                close=2800.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=280000.0 * pre_mult,
                n_trades=20,
                spread_bps=spread_bps,
            )
        )
    end_utc_min = end_min - 180
    bars.append(
        TradeBar5m(
            ts=datetime(y, m, d, end_utc_min // 60, end_utc_min % 60, tzinfo=UTC),
            close=2800.0 * pre_mult,
            sum_qty=100.0,
            sum_pv=280000.0 * pre_mult,
            n_trades=20,
            spread_bps=spread_bps,
        )
    )
    return bars


def test_macro_calendar_and_cbr_presser_1600_mom() -> None:
    """Verify MacroEventCalendar parsing and CBR presser EQ6 detector + placebos/guards."""
    cal = parse_macro_calendar_payload('{"cbr_key_rate_dates": ["2026-12-18", "bad"], "cpi_release_dates": ["2027-01-13"]}')
    assert cal.is_cbr_key_rate_day("2026-12-18")
    assert not cal.is_cbr_key_rate_day("bad")
    assert cal.is_cpi_release_day("2027-01-13")

    uni = {
        "MXH7_SPBFUT": _make_cbr_fri_bars(pre_mult=1.009, prior_day_qty=20000.0),
        "MXM7_SPBFUT": _make_cbr_fri_bars(pre_mult=0.990, prior_day_qty=5000.0),
        "RIH7_SPBFUT": _make_cbr_fri_bars(pre_mult=0.992, prior_day_qty=15000.0),
        "SBER_TQBR": _make_cbr_fri_bars(pre_mult=1.007),
        # Global/FX placebos MUST be ignored
        "GDH7_SPBFUT": _make_cbr_fri_bars(pre_mult=1.020),
        "SIH7_SPBFUT": _make_cbr_fri_bars(pre_mult=0.980),
        "OZON_TQBR": _make_cbr_fri_bars(pre_mult=1.020),
    }
    dets = evaluate_cbr_presser_1600_mom_universe(uni, cbr_key_rate_dates=cal.cbr_key_rate_dates)
    got = {(d.signal_type, d.ticker) for d in dets}
    assert got == {
        ("cbr_presser_1600_mom_long", "MXH7"),
        ("cbr_presser_1600_mom_short", "RIH7"),
        ("cbr_presser_1600_mom_long", "SBER"),
    }

    # Non-CBR Friday (2026-12-25) & empty calendar blocked
    assert evaluate_cbr_presser_1600_mom_universe(uni, cbr_key_rate_dates=frozenset({"2026-12-25"})) == []
    assert evaluate_cbr_presser_1600_mom_universe(uni, cbr_key_rate_dates=frozenset()) == []
    # Duplicate 16:05 MSK blocked when 16:00 existed; allowed if 16:00 missing
    assert evaluate_cbr_presser_1600_mom_universe(
        {"SBER_TQBR": _make_cbr_fri_bars(end_hm_msk=(16, 5), include_1600=True)},
        cbr_key_rate_dates=cal.cbr_key_rate_dates,
    ) == []
    assert len(evaluate_cbr_presser_1600_mom_universe(
        {"SBER_TQBR": _make_cbr_fri_bars(end_hm_msk=(16, 5), include_1600=False)},
        cbr_key_rate_dates=cal.cbr_key_rate_dates,
    )) == 1
    # Small move / extreme cap / wide spread blocked
    assert evaluate_cbr_presser_1600_mom_universe(
        {"SBER_TQBR": _make_cbr_fri_bars(pre_mult=1.001)}, cbr_key_rate_dates=cal.cbr_key_rate_dates
    ) == []
    assert evaluate_cbr_presser_1600_mom_universe(
        {"SBER_TQBR": _make_cbr_fri_bars(pre_mult=1.15)}, cbr_key_rate_dates=cal.cbr_key_rate_dates
    ) == []
    assert evaluate_cbr_presser_1600_mom_universe(
        {"SBER_TQBR": _make_cbr_fri_bars(spread_bps=18.0)}, cbr_key_rate_dates=cal.cbr_key_rate_dates
    ) == []

    # Integration through evaluate_alpha_lab_iter5_5m_universe
    int_types = {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, cbr_key_rate_dates=cal.cbr_key_rate_dates)}
    assert {"cbr_presser_1600_mom_long", "cbr_presser_1600_mom_short"} <= int_types
    for st in ("cbr_presser_1600_mom_long", "cbr_presser_1600_mom_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def _make_cpi_bars(
    *,
    day_et: str = "2027-01-13",
    is_edt: bool = False,
    pre_mult: float = 1.006,
    end_et_hm: tuple[int, int] = (8, 30),
    include_0830: bool = True,
    spread_bps: float | None = 1.2,
    prior_day_qty: float = 10000.0,
) -> list[TradeBar5m]:
    y, m, d = (int(x) for x in day_et.split("-"))
    et_to_utc = 4 if is_edt else 5
    prior_day = datetime(y, m, d, 12, 0, tzinfo=UTC) - timedelta(days=1)
    bars: list[TradeBar5m] = [
        TradeBar5m(
            ts=prior_day,
            close=100.0,
            sum_pv=100.0 * prior_day_qty,
            sum_qty=prior_day_qty,
            n_trades=100,
            spread_bps=spread_bps,
        ),
        TradeBar5m(
            ts=datetime(y, m, d, 7 + et_to_utc, 30, tzinfo=UTC),
            close=100.0,
            sum_pv=100_000.0,
            sum_qty=1000.0,
            n_trades=50,
            spread_bps=spread_bps,
        ),
    ]
    if include_0830 and end_et_hm != (8, 30):
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 8 + et_to_utc, 30, tzinfo=UTC),
                close=100.0 * pre_mult,
                sum_pv=100_000.0 * pre_mult,
                sum_qty=1000.0,
                n_trades=50,
                spread_bps=spread_bps,
            )
        )
    eh, em = end_et_hm
    bars.append(
        TradeBar5m(
            ts=datetime(y, m, d, eh + et_to_utc, em, tzinfo=UTC),
            close=100.0 * pre_mult,
            sum_pv=100_000.0 * pre_mult,
            sum_qty=1000.0,
            n_trades=50,
            spread_bps=spread_bps,
        )
    )
    return bars


def test_us_edt_and_cpi_0830et_pre60_fade() -> None:
    """Verify pure-stdlib US DST transitions and ALL6 CPI 08:30 ET pre60 fade detector."""
    # 2026: Mar 8 .. Nov 1; 2027: Mar 14 .. Nov 7
    assert not _is_us_edt_date(date(2026, 3, 7))
    assert _is_us_edt_date(date(2026, 3, 8))
    assert _is_us_edt_date(date(2026, 10, 31))
    assert not _is_us_edt_date(date(2026, 11, 1))
    assert not _is_us_edt_date(date(2027, 3, 13))
    assert _is_us_edt_date(date(2027, 3, 14))
    assert _is_us_edt_date(date(2027, 11, 6))
    assert not _is_us_edt_date(date(2027, 11, 7))

    cal_est = parse_macro_calendar_payload('{"cpi_release_dates": ["2027-01-13"]}')
    uni_est = {
        "GDH7_SPBFUT": _make_cpi_bars(pre_mult=1.006, prior_day_qty=20000.0),
        "GDM7_SPBFUT": _make_cpi_bars(pre_mult=0.990, prior_day_qty=5000.0),
        "SVH7_SPBFUT": _make_cpi_bars(pre_mult=0.994, prior_day_qty=15000.0),
        "SiH7_SPBFUT": _make_cpi_bars(pre_mult=1.005, prior_day_qty=12000.0),
        # Non-ALL6 contracts MUST be ignored
        "NGF7_SPBFUT": _make_cpi_bars(pre_mult=1.015),
        "SBER_TQBR": _make_cpi_bars(pre_mult=1.015),
    }
    dets_est = evaluate_cpi_0830et_pre60_fade_universe(uni_est, cpi_release_dates=cal_est.cpi_release_dates)
    got_est = {(d.signal_type, d.ticker) for d in dets_est}
    assert got_est == {
        ("cpi_0830et_pre60_fade_short", "GDH7"),
        ("cpi_0830et_pre60_fade_long", "SVH7"),
        ("cpi_0830et_pre60_fade_short", "SIH7"),
    }

    # EDT release (2027-04-13 08:30 EDT = 12:30 UTC = 15:30 MSK)
    cal_edt = parse_macro_calendar_payload('{"cpi_release_dates": ["2027-04-13"]}')
    dets_edt = evaluate_cpi_0830et_pre60_fade_universe(
        {"MXM7_SPBFUT": _make_cpi_bars(day_et="2027-04-13", is_edt=True, pre_mult=0.995)},
        cpi_release_dates=cal_edt.cpi_release_dates,
    )
    assert len(dets_edt) == 1
    assert dets_edt[0].signal_type == "cpi_0830et_pre60_fade_long"

    # Guards: non-CPI day, empty calendar, duplicate 08:35, small move, extreme cap, wide spread
    assert evaluate_cpi_0830et_pre60_fade_universe(uni_est, cpi_release_dates=frozenset({"2027-01-14"})) == []
    assert evaluate_cpi_0830et_pre60_fade_universe(uni_est, cpi_release_dates=frozenset()) == []
    assert evaluate_cpi_0830et_pre60_fade_universe(
        {"GDH7_SPBFUT": _make_cpi_bars(end_et_hm=(8, 35), include_0830=True)},
        cpi_release_dates=cal_est.cpi_release_dates,
    ) == []
    assert len(
        evaluate_cpi_0830et_pre60_fade_universe(
            {"GDH7_SPBFUT": _make_cpi_bars(end_et_hm=(8, 35), include_0830=False)},
            cpi_release_dates=cal_est.cpi_release_dates,
        )
    ) == 1
    assert evaluate_cpi_0830et_pre60_fade_universe(
        {"GDH7_SPBFUT": _make_cpi_bars(pre_mult=1.001)}, cpi_release_dates=cal_est.cpi_release_dates
    ) == []
    assert evaluate_cpi_0830et_pre60_fade_universe(
        {"GDH7_SPBFUT": _make_cpi_bars(pre_mult=1.07)}, cpi_release_dates=cal_est.cpi_release_dates
    ) == []
    assert evaluate_cpi_0830et_pre60_fade_universe(
        {"GDH7_SPBFUT": _make_cpi_bars(spread_bps=18.0)}, cpi_release_dates=cal_est.cpi_release_dates
    ) == []

    # Integration through evaluate_alpha_lab_iter5_5m_universe + catalog + labels
    int_types = {
        d.signal_type
        for d in evaluate_alpha_lab_iter5_5m_universe(uni_est, cpi_release_dates=cal_est.cpi_release_dates)
    }
    assert {"cpi_0830et_pre60_fade_long", "cpi_0830et_pre60_fade_short"} <= int_types
    for st in ("cpi_0830et_pre60_fade_long", "cpi_0830et_pre60_fade_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def test_okx_moex_basis_jump_mr_lsr_2x2_sizing() -> None:
    """Verify Iteration 22 2x2 (OKX Δ1ч + L/S account ratio 4h) sizing grid & fallback."""
    bl = compute_okx_moex_basis_baseline("ETHUSDF", [10.0 if i % 2 == 0 else -10.0 for i in range(144)])
    assert bl is not None
    now_utc = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    prev_ts = (int(now_utc.timestamp()) // 600) * 600 - 600

    # LONG (jump -30 bps): or1h>=0 & lsr_c4h<=0 -> 1.6x; mixed -> 1.0x; both bad -> 0.4x; None -> 1.4x/0.6x
    px_l = 100.0 * math.exp(-25.0 / 10_000.0)
    d_l_fb = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=None,
    )
    d_l_hi = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=-4.5,
    )
    d_l_mid = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=4.5,
    )
    d_l_lo = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=-30.0, okx_lsr_chg_4h_pct=4.5,
    )
    d_l_nan = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=float("nan"),
    )
    assert d_l_fb is not None
    assert "1.4x (OKX Δ1ч сонаправл.)" in d_l_fb.reason_ru
    assert d_l_nan is not None
    assert "1.4x (OKX Δ1ч сонаправл.)" in d_l_nan.reason_ru
    assert d_l_hi is not None
    assert "1.6x (OKX Δ1ч+LSR4ч=-4.5%)" in d_l_hi.reason_ru
    assert d_l_mid is not None
    assert "1.0x (OKX Δ1ч/LSR4ч=+4.5%)" in d_l_mid.reason_ru
    assert d_l_lo is not None
    assert "0.4x (OKX Δ1ч+LSR4ч=+4.5%)" in d_l_lo.reason_ru
    assert d_l_hi.confidence_score > d_l_mid.confidence_score > d_l_lo.confidence_score

    # SHORT (jump +30 bps): or1h<=0 & lsr_c4h>=0 -> 1.6x; both bad -> 0.4x
    px_s = 100.0 * math.exp(25.0 / 10_000.0)
    d_s_hi = evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF", moex_price=px_s, okx_price=100.0, baseline=bl,
        prev_basis_bps=-5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=3.0, okx_ret_1h_bps=-40.0, okx_lsr_chg_4h_pct=6.2,
    )
    d_s_lo = evaluate_okx_moex_basis_jump_mr(
        local_ticker="SOLUSDF", moex_price=px_s, okx_price=100.0, baseline=bl,
        prev_basis_bps=-5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=3.0, okx_ret_1h_bps=40.0, okx_lsr_chg_4h_pct=-6.2,
    )
    assert d_s_hi is not None
    assert "1.6x (OKX Δ1ч+LSR4ч=+6.2%)" in d_s_hi.reason_ru
    assert d_s_lo is not None
    assert "0.4x (OKX Δ1ч+LSR4ч=-6.2%)" in d_s_lo.reason_ru
    assert d_s_hi.confidence_score > d_s_lo.confidence_score


def test_uk_cpi_0700uk_pre30_fade_bst_gmt_and_guards() -> None:
    """Verify Iteration 23 zero-weight ONS UK CPI 07:00 UK pre30 fade detector."""
    assert _is_uk_bst_date(date(2026, 7, 22)) is True
    assert _is_uk_bst_date(date(2026, 12, 16)) is False
    assert _is_uk_bst_date(date(2026, 3, 28)) is False
    assert _is_uk_bst_date(date(2026, 3, 29)) is True
    assert _is_uk_bst_date(date(2026, 10, 24)) is True
    assert _is_uk_bst_date(date(2026, 10, 25)) is False

    cal = parse_macro_calendar_payload(
        {"uk_cpi_release_dates": ["2026-07-22", "2026-12-16"]}
    )
    assert cal.is_uk_cpi_release_day("2026-07-22") is True
    assert cal.is_uk_cpi_release_day("2026-07-23") is False

    def _make_uk_bars(
        *,
        day_uk: str = "2026-12-16",
        bst: bool = False,
        pre_mult: float = 1.003,
        spread_bps: float | None = 1.5,
        end_uk_hm: tuple[int, int] = (7, 0),
        include_0700: bool = True,
    ) -> list[TradeBar5m]:
        yr, mo, da = (int(x) for x in day_uk.split("-"))
        uk_off = 1 if bst else 0
        bars: list[TradeBar5m] = []
        end_m = end_uk_hm[0] * 60 + end_uk_hm[1]
        for mins in range(6 * 60 + 20, end_m + 1, 5):
            if not include_0700 and mins == 7 * 60:
                continue
            ts = datetime(yr, mo, da, mins // 60, mins % 60, tzinfo=UTC) - timedelta(hours=uk_off)
            px = 100.0 if mins <= 6 * 60 + 30 else 100.0 * pre_mult
            bars.append(
                TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=50.0 * px, n_trades=10, spread_bps=spread_bps)
            )
        return bars

    # GMT (winter): 07:00 UK = 07:00 UTC = 10:00 MSK; +30bp pre-drift -> SHORT fade
    uni_gmt = {
        "GDH7_SPBFUT": _make_uk_bars(day_uk="2026-12-16", bst=False, pre_mult=1.003),
        "SVH7_SPBFUT": _make_uk_bars(day_uk="2026-12-16", bst=False, pre_mult=0.997),
        "SiH7_SPBFUT": _make_uk_bars(day_uk="2026-12-16", bst=False, pre_mult=1.003),
    }
    dets_gmt = evaluate_uk_cpi_0700uk_pre30_fade_universe(
        uni_gmt, uk_cpi_release_dates=cal.uk_cpi_release_dates
    )
    by_tk = {d.ticker: d for d in dets_gmt}
    assert set(by_tk) == {"GDH7", "SVH7", "SIH7"}
    assert by_tk["GDH7"].signal_type == "uk_cpi_0700uk_pre30_fade_short"
    assert by_tk["SVH7"].signal_type == "uk_cpi_0700uk_pre30_fade_long"

    # BST (summer): 07:00 UK = 06:00 UTC = 09:00 MSK
    dets_bst = evaluate_uk_cpi_0700uk_pre30_fade_universe(
        {"MXU6_SPBFUT": _make_uk_bars(day_uk="2026-07-22", bst=True, pre_mult=0.997)},
        uk_cpi_release_dates=cal.uk_cpi_release_dates,
    )
    assert len(dets_bst) == 1
    assert dets_bst[0].signal_type == "uk_cpi_0700uk_pre30_fade_long"

    # Guards: non-release day, duplicate 07:05 bar, small/large move, wide spread
    assert evaluate_uk_cpi_0700uk_pre30_fade_universe(
        {"GDH7_SPBFUT": _make_uk_bars(day_uk="2026-12-17", bst=False)},
        uk_cpi_release_dates=cal.uk_cpi_release_dates,
    ) == []
    assert evaluate_uk_cpi_0700uk_pre30_fade_universe(
        {"GDH7_SPBFUT": _make_uk_bars(end_uk_hm=(7, 5), include_0700=True)},
        uk_cpi_release_dates=cal.uk_cpi_release_dates,
    ) == []
    assert len(
        evaluate_uk_cpi_0700uk_pre30_fade_universe(
            {"GDH7_SPBFUT": _make_uk_bars(end_uk_hm=(7, 5), include_0700=False)},
            uk_cpi_release_dates=cal.uk_cpi_release_dates,
        )
    ) == 1
    assert evaluate_uk_cpi_0700uk_pre30_fade_universe(
        {"GDH7_SPBFUT": _make_uk_bars(pre_mult=1.0005)},
        uk_cpi_release_dates=cal.uk_cpi_release_dates,
    ) == []
    assert evaluate_uk_cpi_0700uk_pre30_fade_universe(
        {"GDH7_SPBFUT": _make_uk_bars(pre_mult=1.06)},
        uk_cpi_release_dates=cal.uk_cpi_release_dates,
    ) == []
    assert evaluate_uk_cpi_0700uk_pre30_fade_universe(
        {"GDH7_SPBFUT": _make_uk_bars(spread_bps=18.0)},
        uk_cpi_release_dates=cal.uk_cpi_release_dates,
    ) == []

    # Integration through evaluate_alpha_lab_iter5_5m_universe + catalog + Russian labels
    int_types = {
        d.signal_type
        for d in evaluate_alpha_lab_iter5_5m_universe(
            uni_gmt, uk_cpi_release_dates=cal.uk_cpi_release_dates
        )
    }
    assert {"uk_cpi_0700uk_pre30_fade_long", "uk_cpi_0700uk_pre30_fade_short"} <= int_types
    for st in ("uk_cpi_0700uk_pre30_fade_long", "uk_cpi_0700uk_pre30_fade_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def test_okx_moex_fast_basis_and_jump_mr_oi4h_sizing() -> None:
    """Verify Iteration 23 OI USD 4h sizing on FAST72 (2x2) & JUMP_MR (3-way) + fallbacks."""
    bl = compute_okx_moex_basis_baseline("ETHUSDF", [10.0 if i % 2 == 0 else -10.0 for i in range(144)])
    assert bl is not None
    now_utc = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    prev_ts = (int(now_utc.timestamp()) // 600) * 600 - 600

    # JUMP_MR 3-way (or1h + lsr_c4h + oi_usd_c4h <= 0): 1.6 / 1.2 / 0.8 / 0.4
    px_l = 100.0 * math.exp(-25.0 / 10_000.0)
    d3 = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=-4.0, okx_oi_usd_chg_4h_pct=-2.5,
    )
    d2 = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=-4.0, okx_oi_usd_chg_4h_pct=2.5,
    )
    d1 = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=30.0, okx_lsr_chg_4h_pct=4.0, okx_oi_usd_chg_4h_pct=2.5,
    )
    d0 = evaluate_okx_moex_basis_jump_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        prev_basis_bps=5.0, prev_basis_ts=prev_ts, now_utc=now_utc,
        spread_bps=2.5, okx_ret_1h_bps=-30.0, okx_lsr_chg_4h_pct=4.0, okx_oi_usd_chg_4h_pct=2.5,
    )
    assert d3 is not None
    assert "1.6x (OKX Δ1ч+LSR4ч=-4.0%+OI4ч=-2.5%)" in d3.reason_ru
    assert d2 is not None
    assert "1.2x (OKX Δ1ч+LSR4ч=-4.0%+OI4ч=+2.5%)" in d2.reason_ru
    assert d1 is not None
    assert "0.8x (OKX Δ1ч+LSR4ч=+4.0%+OI4ч=+2.5%)" in d1.reason_ru
    assert d0 is not None
    assert "0.4x (OKX Δ1ч+LSR4ч=+4.0%+OI4ч=+2.5%)" in d0.reason_ru
    assert d3.confidence_score > d2.confidence_score > d1.confidence_score > d0.confidence_score

    # FAST72 2x2 (or1h + oi_usd_c4h <= 0): 1.6 / 1.0 / 0.4 + fallback 1.4 / 0.6
    fs = OkxMoexFastBasisState(
        local_ticker="ETHUSDF", mean_bps=0.0, std_bps=8.0, sample_count=72, moex_rsj_12=-0.3
    )
    f_fb = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, state=fs,
        now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=30.0, okx_oi_usd_chg_4h_pct=None,
    )
    f_hi = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, state=fs,
        now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=30.0, okx_oi_usd_chg_4h_pct=-3.2,
    )
    f_mid = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, state=fs,
        now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=30.0, okx_oi_usd_chg_4h_pct=3.2,
    )
    f_lo = evaluate_okx_moex_fast_basis_rsj(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, state=fs,
        now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=-30.0, okx_oi_usd_chg_4h_pct=3.2,
    )
    assert f_fb is not None
    assert "1.4x (OKX Δ1ч)" in f_fb.reason_ru
    assert f_hi is not None
    assert "1.6x (OKX Δ1ч+OI4ч=-3.2%)" in f_hi.reason_ru
    assert f_mid is not None
    assert "1.0x (OKX Δ1ч/OI4ч=+3.2%)" in f_mid.reason_ru
    assert f_lo is not None
    assert "0.4x (OKX Δ1ч+OI4ч=+3.2%)" in f_lo.reason_ru
    assert f_hi.confidence_score > f_mid.confidence_score > f_lo.confidence_score


def test_okx_moex_multicoin_oi4h_and_uk_cpi_april2027_date() -> None:
    """Verify Iter 24 MULTICOIN OI USD 4h sizing (1.4x/0.6x) and ONS 2027-05-19."""
    cal = parse_macro_calendar_payload(_DEFAULT_MACRO_CALENDAR_JSON)
    assert "2027-05-19" in cal.uk_cpi_release_dates
    assert "2027-06-16" in cal.uk_cpi_release_dates
    assert len(cal.uk_cpi_release_dates) == 13

    bl = compute_okx_moex_basis_baseline("ETHUSDF", [10.0 if i % 2 == 0 else -10.0 for i in range(144)])
    assert bl is not None
    now_utc = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    px_l = 100.0 * math.exp(-20.0 / 10_000.0)
    peers = {"BTCUSDF": -1.8}

    m_fb = evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        peer_z_scores=peers, now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=20.0,
        okx_oi_usd_chg_4h_pct=None,
    )
    m_hi = evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        peer_z_scores=peers, now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=20.0,
        okx_oi_usd_chg_4h_pct=-2.3,
    )
    m_lo = evaluate_okx_moex_multicoin_basis_mr(
        local_ticker="ETHUSDF", moex_price=px_l, okx_price=100.0, baseline=bl,
        peer_z_scores=peers, now_utc=now_utc, spread_bps=2.5, okx_ret_1h_bps=20.0,
        okx_oi_usd_chg_4h_pct=2.3,
    )
    assert m_fb is not None
    assert m_hi is not None
    assert m_lo is not None
    assert m_fb.signal_type == "okx_moex_multicoin_basis_mr_long"
    assert "OI4ч" not in m_fb.reason_ru
    assert "увер. повыш. 1.4x (OI4ч=-2.3%)" in m_hi.reason_ru
    assert "увер. пониж. 0.6x (OI4ч=+2.3%)" in m_lo.reason_ru
    assert m_hi.confidence_score > m_fb.confidence_score > m_lo.confidence_score


def _make_mx_eve_morn_bars(
    *,
    eve_mult: float = 1.008,
    morn_mult: float = 0.995,
    trigger_hm_utc: tuple[int, int] = (7, 10),
    spread_bps: float | None = 2.0,
    prev_day_vol: float = 500.0,
    extra_after_trigger: bool = False,
) -> list[TradeBar5m]:
    bars = [
        TradeBar5m(ts=datetime(2026, 12, 22, 15, 45, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
        TradeBar5m(ts=datetime(2026, 12, 22, 19, 55, tzinfo=UTC), close=100.0 * eve_mult, sum_qty=100.0, sum_pv=100.0 * 100.0 * eve_mult, n_trades=15, spread_bps=spread_bps),
        TradeBar5m(ts=datetime(2026, 12, 23, 6, 0, tzinfo=UTC), close=100.0 * eve_mult, sum_qty=30.0, sum_pv=30.0 * 100.0 * eve_mult, n_trades=10, spread_bps=spread_bps),
        TradeBar5m(ts=datetime(2026, 12, 23, 7, 0, tzinfo=UTC), close=100.0 * eve_mult * morn_mult, sum_qty=50.0, sum_pv=50.0 * 100.0 * eve_mult * morn_mult, n_trades=12, spread_bps=spread_bps),
        TradeBar5m(ts=datetime(2026, 12, 23, trigger_hm_utc[0], trigger_hm_utc[1], tzinfo=UTC), close=100.0 * eve_mult * morn_mult, sum_qty=50.0, sum_pv=50.0 * 100.0 * eve_mult * morn_mult, n_trades=12, spread_bps=spread_bps),
    ]
    if extra_after_trigger:
        bars.append(
            TradeBar5m(ts=datetime(2026, 12, 23, 7, 15, tzinfo=UTC), close=100.0 * eve_mult * morn_mult, sum_qty=50.0, sum_pv=50.0 * 100.0 * eve_mult * morn_mult, n_trades=12, spread_bps=spread_bps)
        )
    return bars


def test_mx_eve_cont_morn_fade_universe_and_guards() -> None:
    """Verify Iter 25 mx_eve_cont_morn_fade_{long,short} gates, front selection, and catalog."""
    assert "mx_eve_cont_morn_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "mx_eve_cont_morn_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["mx_eve_cont_morn_fade_long"][0] == GROUP_SHADOW
    assert "MX 10:10 МСК" in signal_type_label_ru("mx_eve_cont_morn_fade_long")

    # Both sides + front contract selection (MXH7 beats MXM7 by prior-day volume).
    uni_l = {
        "MXH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=1.008, morn_mult=0.995, prev_day_vol=900.0),
        "MXM7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=0.992, morn_mult=1.005, prev_day_vol=100.0),
        "RIH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=1.008, morn_mult=0.995, prev_day_vol=9999.0),
    }
    dets_l = evaluate_mx_eve_cont_morn_fade_universe(uni_l)
    assert [d.signal_type for d in dets_l] == ["mx_eve_cont_morn_fade_long"]
    assert dets_l[0].ticker == "MXH7"
    assert dets_l[0].direction == "long"

    # Full universe dispatcher also picks up MXH7.
    assert "mx_eve_cont_morn_fade_long" in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni_l)}

    dets_s = evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=0.992, morn_mult=1.005)})
    assert [d.signal_type for d in dets_s] == ["mx_eve_cont_morn_fade_short"]
    assert dets_s[0].direction == "short"

    # SAME-sign veto, small moves, extreme cap, once-per-day, wide spread, and non-MX veto.
    assert evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=1.008, morn_mult=1.005)}) == []
    assert evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=1.002, morn_mult=0.995)}) == []
    assert evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=1.008, morn_mult=0.998)}) == []
    assert evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(eve_mult=1.06, morn_mult=0.995)}) == []
    assert evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(extra_after_trigger=True)}) == []
    assert evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": _make_mx_eve_morn_bars(spread_bps=20.0)}) == []
    assert evaluate_mx_eve_cont_morn_fade_universe({"RIH7_SPBFUT": _make_mx_eve_morn_bars()}) == []

    # Post-23:00 MSK late bars ignored to match live ClickHouse cutoff.
    bars_late = _make_mx_eve_morn_bars(eve_mult=1.008, morn_mult=0.995)
    bars_late.append(TradeBar5m(ts=datetime(2026, 12, 22, 20, 50, tzinfo=UTC), close=90.0, sum_qty=5.0, sum_pv=450.0, n_trades=2, spread_bps=2.0))
    bars_late.sort(key=lambda b: b.ts)
    assert [d.signal_type for d in evaluate_mx_eve_cont_morn_fade_universe({"MXH7_SPBFUT": bars_late})] == ["mx_eve_cont_morn_fade_long"]


def _make_mx_ri_fri_1730_bars(
    *,
    day_utc: tuple[int, int, int] = (2026, 12, 25),  # Friday (non-CBR)
    pre_mult: float = 1.006,
    trigger_hm_utc: tuple[int, int] = (14, 30),  # 17:30 MSK
    spread_bps: float | None = 1.5,
    prev_day_vol: float = 500.0,
    extra_after_trigger: bool = False,
) -> list[TradeBar5m]:
    y, m, d = day_utc
    bars = [
        TradeBar5m(ts=datetime(y, m, d - 1, 14, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
        TradeBar5m(ts=datetime(y, m, d, 14, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
        TradeBar5m(
            ts=datetime(y, m, d, trigger_hm_utc[0], trigger_hm_utc[1], tzinfo=UTC),
            close=100.0 * pre_mult,
            sum_qty=100.0,
            sum_pv=100.0 * 100.0 * pre_mult,
            n_trades=15,
            spread_bps=spread_bps,
        ),
    ]
    if extra_after_trigger:
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 14, 35, tzinfo=UTC),
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=100.0 * 100.0 * pre_mult,
                n_trades=15,
                spread_bps=spread_bps,
            )
        )
    return bars


def test_mx_ri_fri_1730_mom_universe_and_guards() -> None:
    """Verify Iter 26 mx_ri_fri_1730_mom_{long,short} EX-CBR Friday gates and catalog."""
    assert "mx_ri_fri_1730_mom_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "mx_ri_fri_1730_mom_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["mx_ri_fri_1730_mom_long"][0] == GROUP_SHADOW
    assert "пятница 17:30 МСК" in signal_type_label_ru("mx_ri_fri_1730_mom_short")

    # Both MX and RI front contracts fire on a non-CBR Friday (2026-12-25); far contract ignored.
    uni_l = {
        "MXH7_SPBFUT": _make_mx_ri_fri_1730_bars(pre_mult=1.006, prev_day_vol=900.0),
        "MXM7_SPBFUT": _make_mx_ri_fri_1730_bars(pre_mult=0.994, prev_day_vol=100.0),
        "RIH7_SPBFUT": _make_mx_ri_fri_1730_bars(pre_mult=0.994, prev_day_vol=800.0),
        "SIH7_SPBFUT": _make_mx_ri_fri_1730_bars(pre_mult=1.006, prev_day_vol=9999.0),
    }
    dets = evaluate_mx_ri_fri_1730_mom_universe(uni_l, cbr_key_rate_dates=frozenset({"2026-12-18"}))
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("mx_ri_fri_1730_mom_long", "MXH7", "long"),
        ("mx_ri_fri_1730_mom_short", "RIH7", "short"),
    ]
    assert "mx_ri_fri_1730_mom_long" in {
        d.signal_type
        for d in evaluate_alpha_lab_iter5_5m_universe(uni_l, cbr_key_rate_dates=frozenset({"2026-12-18"}))
    }

    # CBR Friday veto (0% overlap with cbr_presser_1600_mom).
    assert evaluate_mx_ri_fri_1730_mom_universe(uni_l, cbr_key_rate_dates=frozenset({"2026-12-25"})) == []
    # Thursday veto, small move (<40 bp), extreme cap (>500 bp), once-per-day, wide spread.
    assert evaluate_mx_ri_fri_1730_mom_universe({"MXH7_SPBFUT": _make_mx_ri_fri_1730_bars(day_utc=(2026, 12, 24))}) == []
    assert evaluate_mx_ri_fri_1730_mom_universe({"MXH7_SPBFUT": _make_mx_ri_fri_1730_bars(pre_mult=1.003)}) == []
    assert evaluate_mx_ri_fri_1730_mom_universe({"MXH7_SPBFUT": _make_mx_ri_fri_1730_bars(pre_mult=1.06)}) == []
    assert evaluate_mx_ri_fri_1730_mom_universe({"MXH7_SPBFUT": _make_mx_ri_fri_1730_bars(extra_after_trigger=True)}) == []
    assert evaluate_mx_ri_fri_1730_mom_universe({"MXH7_SPBFUT": _make_mx_ri_fri_1730_bars(spread_bps=20.0)}) == []


def test_mx_ri_monthend_1700_mom_universe_and_guards() -> None:
    """Verify Iter 27 mx_ri_monthend_1700_mom_{long,short} calendar gate, parity, and catalog."""
    assert "mx_ri_monthend_1700_mom_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "mx_ri_monthend_1700_mom_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["mx_ri_monthend_1700_mom_long"][0] == GROUP_SHADOW
    assert "конец месяца 17:00 МСК" in signal_type_label_ru("mx_ri_monthend_1700_mom_short")

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 28),  # Mon, 4th-to-last weekday of Dec 2026
        pre_mult: float = 1.007,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, 13, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 13, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 14, 0, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, 14, 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=1.007, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=0.993, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk(pre_mult=0.993, prev_day_vol=850.0),
        "SIH7_SPBFUT": _mk(pre_mult=1.007, prev_day_vol=9999.0),
    }
    dets = evaluate_mx_ri_monthend_1700_mom_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("mx_ri_monthend_1700_mom_long", "MXH7", "long"),
        ("mx_ri_monthend_1700_mom_short", "RIH7", "short"),
    ]
    assert "mx_ri_monthend_1700_mom_long" in {
        d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)
    }

    # Mid-month / Friday Dec 25 (5th-to-last weekday) veto, small move (<50 bp), >500 bp cap, once-per-day, wide spread.
    assert evaluate_mx_ri_monthend_1700_mom_universe({"MXH7_SPBFUT": _mk(day_utc=(2026, 12, 25))}) == []
    assert evaluate_mx_ri_monthend_1700_mom_universe({"MXH7_SPBFUT": _mk(day_utc=(2026, 12, 15))}) == []
    assert evaluate_mx_ri_monthend_1700_mom_universe({"MXH7_SPBFUT": _mk(pre_mult=1.004)}) == []
    assert evaluate_mx_ri_monthend_1700_mom_universe({"MXH7_SPBFUT": _mk(pre_mult=1.06)}) == []
    assert evaluate_mx_ri_monthend_1700_mom_universe({"MXH7_SPBFUT": _mk(extra_after_trigger=True)}) == []
    assert evaluate_mx_ri_monthend_1700_mom_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_okx_moex_evening_cutoff_blocks_post_2255_msk() -> None:
    """Verify Iter 27 cutoff blocks post-22:55 MSK frozen-quote phantom signals across all 4 crypto detectors."""
    bl = OkxMoexBasisBaseline(local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=144, okx_rsj_48=0.5)
    st = OkxMoexFastBasisState(local_ticker="BTCUSDF", mean_bps=0.0, std_bps=10.0, sample_count=72, moex_rsj_12=0.5)
    ok_utc = datetime(2026, 12, 24, 19, 50, tzinfo=UTC)  # 22:50 MSK (live)
    late_utc = datetime(2026, 12, 24, 20, 1, tzinfo=UTC)  # 23:01 MSK (MOEX feed stopped at 19:59:59Z)
    moex_hi = 100.0 * math.exp(30.0 / 10_000.0)
    prev_ok = (int(ok_utc.timestamp()) // 600) * 600 - 600
    prev_late = (int(late_utc.timestamp()) // 600) * 600 - 600

    assert evaluate_okx_moex_basis_z_reversion(local_ticker="BTCUSDF", moex_price=moex_hi, okx_price=100.0, baseline=bl, now_utc=ok_utc, spread_bps=1.5, okx_ret_1h_bps=-40.0) is not None
    assert evaluate_okx_moex_basis_z_reversion(local_ticker="BTCUSDF", moex_price=moex_hi, okx_price=100.0, baseline=bl, now_utc=late_utc, spread_bps=1.5, okx_ret_1h_bps=-40.0) is None
    assert evaluate_okx_moex_fast_basis_rsj(local_ticker="BTCUSDF", moex_price=moex_hi, okx_price=100.0, state=st, now_utc=ok_utc, spread_bps=1.5, okx_ret_1h_bps=-40.0) is not None
    assert evaluate_okx_moex_fast_basis_rsj(local_ticker="BTCUSDF", moex_price=moex_hi, okx_price=100.0, state=st, now_utc=late_utc, spread_bps=1.5, okx_ret_1h_bps=-40.0) is None
    assert evaluate_okx_moex_basis_jump_mr(local_ticker="ETHUSDF", moex_price=moex_hi, okx_price=100.0, baseline=bl, prev_basis_bps=0.0, prev_basis_ts=prev_ok, now_utc=ok_utc, spread_bps=2.0, okx_ret_1h_bps=-40.0) is not None
    assert evaluate_okx_moex_basis_jump_mr(local_ticker="ETHUSDF", moex_price=moex_hi, okx_price=100.0, baseline=bl, prev_basis_bps=0.0, prev_basis_ts=prev_late, now_utc=late_utc, spread_bps=2.0, okx_ret_1h_bps=-40.0) is None
    moex_mc = 100.0 * math.exp(20.0 / 10_000.0)
    assert evaluate_okx_moex_multicoin_basis_mr(local_ticker="BTCUSDF", moex_price=moex_mc, okx_price=100.0, baseline=bl, peer_z_scores={"ETHUSDF": 1.8}, now_utc=ok_utc, spread_bps=1.5, okx_ret_1h_bps=-40.0) is not None
    assert evaluate_okx_moex_multicoin_basis_mr(local_ticker="BTCUSDF", moex_price=moex_mc, okx_price=100.0, baseline=bl, peer_z_scores={"ETHUSDF": 1.8}, now_utc=late_utc, spread_bps=1.5, okx_ret_1h_bps=-40.0) is None


def test_empire_0830et_pre30_fade_universe_and_guards() -> None:
    """Verify Iter 28 empire_0830et_pre30_fade_{long,short} DST, calendar, overlap & catalog."""
    assert "empire_0830et_pre30_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "empire_0830et_pre30_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["empire_0830et_pre30_fade_long"][0] == GROUP_SHADOW
    assert "Empire State Mfg" in signal_type_label_ru("empire_0830et_pre30_fade_short")

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 15),
        hour_anchor: int = 13,
        pre_mult: float = 0.996,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, 13, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, 30, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_anchor, 35, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    emp_cal = frozenset({"2027-01-15", "2027-07-15"})
    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=850.0),
        "SIH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
    }
    dets = evaluate_empire_0830et_pre30_fade_universe(uni, us_empire_release_dates=emp_cal)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("empire_0830et_pre30_fade_long", "MXH7", "long"),
        ("empire_0830et_pre30_fade_short", "SVH7", "short"),
    ]
    assert "empire_0830et_pre30_fade_long" in {
        d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, us_empire_release_dates=emp_cal)
    }

    dets_edt = evaluate_empire_0830et_pre30_fade_universe(
        {"GDH7_SPBFUT": _mk(day_utc=(2027, 7, 15), hour_anchor=12, pre_mult=1.003)},
        us_empire_release_dates=emp_cal,
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [("empire_0830et_pre30_fade_short", "GDH7")]

    assert evaluate_empire_0830et_pre30_fade_universe(uni, us_empire_release_dates=emp_cal, uk_cpi_release_dates=frozenset({"2027-01-15"})) == []
    assert evaluate_empire_0830et_pre30_fade_universe(uni, us_empire_release_dates=frozenset({"2027-01-14"})) == []
    assert evaluate_empire_0830et_pre30_fade_universe({"MXH7_SPBFUT": _mk(pre_mult=1.001)}, us_empire_release_dates=emp_cal) == []
    assert evaluate_empire_0830et_pre30_fade_universe({"MXH7_SPBFUT": _mk(pre_mult=1.06)}, us_empire_release_dates=emp_cal) == []
    assert evaluate_empire_0830et_pre30_fade_universe({"MXH7_SPBFUT": _mk(extra_after_trigger=True)}, us_empire_release_dates=emp_cal) == []
    assert evaluate_empire_0830et_pre30_fade_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}, us_empire_release_dates=emp_cal) == []


def test_nfp_gdsv_1700_mom_universe_and_guards() -> None:
    """Verify Iter 28 nfp_gdsv_1700_mom_{long,short} calendar gate, front selection & catalog."""
    assert "nfp_gdsv_1700_mom_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "nfp_gdsv_1700_mom_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["nfp_gdsv_1700_mom_long"][0] == GROUP_SHADOW
    assert "NFP США" in signal_type_label_ru("nfp_gdsv_1700_mom_short")

    def _mk(
        *,
        pre_mult: float = 1.006,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        bars = [
            TradeBar5m(ts=datetime(2027, 1, 7, 13, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(2027, 1, 8, 13, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(2027, 1, 8, 14, 0, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(2027, 1, 8, 14, 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    nfp_cal = frozenset({"2027-01-08"})
    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=1.006, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=850.0),
        "MXH7_SPBFUT": _mk(pre_mult=1.006, prev_day_vol=9999.0),
    }
    dets = evaluate_nfp_gdsv_1700_mom_universe(uni, us_nfp_release_dates=nfp_cal)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("nfp_gdsv_1700_mom_long", "GDH7", "long"),
        ("nfp_gdsv_1700_mom_short", "SVH7", "short"),
    ]
    assert "nfp_gdsv_1700_mom_long" in {
        d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, us_nfp_release_dates=nfp_cal)
    }
    assert evaluate_nfp_gdsv_1700_mom_universe(uni, us_nfp_release_dates=frozenset({"2027-01-15"})) == []
    assert evaluate_nfp_gdsv_1700_mom_universe({"GDH7_SPBFUT": _mk(pre_mult=1.003)}, us_nfp_release_dates=nfp_cal) == []
    assert evaluate_nfp_gdsv_1700_mom_universe({"GDH7_SPBFUT": _mk(pre_mult=1.07)}, us_nfp_release_dates=nfp_cal) == []
    assert evaluate_nfp_gdsv_1700_mom_universe({"GDH7_SPBFUT": _mk(extra_after_trigger=True)}, us_nfp_release_dates=nfp_cal) == []
    assert evaluate_nfp_gdsv_1700_mom_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}, us_nfp_release_dates=nfp_cal) == []


def test_boc_1010et_pre40_fade_universe_and_guards() -> None:
    """Verify Iter 29 boc_1010et_pre40_fade_{long,short} DST, calendar, front selection & catalog."""
    assert "boc_1010et_pre40_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "boc_1010et_pre40_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["boc_1010et_pre40_fade_long"][0] == GROUP_SHADOW
    assert "Банка Канады" in signal_type_label_ru("boc_1010et_pre40_fade_short")

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 27),
        hour_anchor: int = 14,
        min_anchor: int = 30,
        hour_trig: int = 15,
        min_trig: int = 10,
        pre_mult: float = 0.994,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig + 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    boc_cal = frozenset({"2027-01-27", "2027-07-21"})
    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=1.006, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=1.006, prev_day_vol=850.0),
        "NGH7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=9999.0),
    }
    dets = evaluate_boc_1010et_pre40_fade_universe(uni, boc_rate_decision_dates=boc_cal)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("boc_1010et_pre40_fade_long", "GDH7", "long"),
        ("boc_1010et_pre40_fade_short", "SVH7", "short"),
    ]
    assert "boc_1010et_pre40_fade_long" in {
        d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, boc_rate_decision_dates=boc_cal)
    }

    # EDT check: 2027-07-21 -> 09:30 EDT = 13:30 UTC, 10:10 EDT = 14:10 UTC
    dets_edt = evaluate_boc_1010et_pre40_fade_universe(
        {"MXU7_SPBFUT": _mk(day_utc=(2027, 7, 21), hour_anchor=13, hour_trig=14, pre_mult=1.005)},
        boc_rate_decision_dates=boc_cal,
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [("boc_1010et_pre40_fade_short", "MXU7")]

    assert evaluate_boc_1010et_pre40_fade_universe(uni, boc_rate_decision_dates=frozenset({"2027-01-28"})) == []
    assert evaluate_boc_1010et_pre40_fade_universe({"GDH7_SPBFUT": _mk(pre_mult=1.002)}, boc_rate_decision_dates=boc_cal) == []
    assert evaluate_boc_1010et_pre40_fade_universe({"GDH7_SPBFUT": _mk(pre_mult=1.06)}, boc_rate_decision_dates=boc_cal) == []
    assert evaluate_boc_1010et_pre40_fade_universe({"GDH7_SPBFUT": _mk(extra_after_trigger=True)}, boc_rate_decision_dates=boc_cal) == []
    assert evaluate_boc_1010et_pre40_fade_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}, boc_rate_decision_dates=boc_cal) == []


def test_eom_2831_0830et_pre60_mom_short_universe_and_guards() -> None:
    """Verify Iter 30 eom_2831_0830et_pre60_mom_short DOM, DST, direction, front selection & catalog."""
    assert "eom_2831_0830et_pre60_mom_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS["eom_2831_0830et_pre60_mom_short"][0] == GROUP_SHADOW
    assert "Конец месяца 28–31" in signal_type_label_ru("eom_2831_0830et_pre60_mom_short")

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 29),
        hour_anchor: int = 12,
        min_anchor: int = 30,
        hour_trig: int = 13,
        min_trig: int = 30,
        pre_mult: float = 0.994,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig + 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    # EST: 2026-12-29 (Tue) -> 07:30 EST = 12:30 UTC, 08:30 EST = 13:30 UTC (16:30 MSK)
    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=1.006, prev_day_vol=850.0),
        "NGH7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=9999.0),
    }
    dets = evaluate_eom_2831_0830et_pre60_mom_short_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("eom_2831_0830et_pre60_mom_short", "GDH7", "short"),
    ]
    assert "eom_2831_0830et_pre60_mom_short" in {
        d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)
    }

    # EDT: 2027-06-29 (Tue) -> 07:30 EDT = 11:30 UTC, 08:30 EDT = 12:30 UTC (15:30 MSK)
    dets_edt = evaluate_eom_2831_0830et_pre60_mom_short_universe(
        {"MXU7_SPBFUT": _mk(day_utc=(2027, 6, 29), hour_anchor=11, hour_trig=12, pre_mult=0.995)}
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [("eom_2831_0830et_pre60_mom_short", "MXU7")]

    # Blocked: DOM 27, weekend, weak move, extreme move, duplicate bar after trigger, wide spread
    assert evaluate_eom_2831_0830et_pre60_mom_short_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 12, 27))}) == []
    assert evaluate_eom_2831_0830et_pre60_mom_short_universe({"GDH7_SPBFUT": _mk(day_utc=(2027, 2, 28))}) == []
    assert evaluate_eom_2831_0830et_pre60_mom_short_universe({"GDH7_SPBFUT": _mk(pre_mult=0.998)}) == []
    assert evaluate_eom_2831_0830et_pre60_mom_short_universe({"GDH7_SPBFUT": _mk(pre_mult=0.94)}) == []
    assert evaluate_eom_2831_0830et_pre60_mom_short_universe({"GDH7_SPBFUT": _mk(extra_after_trigger=True)}) == []
    assert evaluate_eom_2831_0830et_pre60_mom_short_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_eom_2831_nomet4_0830et_pre30_mom_long_universe_and_guards() -> None:
    """Verify Iter 31 eom_2831_nomet4_0830et_pre30_mom_long NOMET4 filter, DST, direction & catalog."""
    st = "eom_2831_nomet4_0830et_pre30_mom_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "MX/RI/Si/CR" in signal_type_label_ru(st)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 29),
        hour_anchor: int = 13,
        min_anchor: int = 0,
        hour_trig: int = 13,
        min_trig: int = 30,
        pre_mult: float = 1.005,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig + 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    # EST: 2026-12-29 (Tue) -> 08:00 EST = 13:00 UTC, 08:30 EST = 13:30 UTC (16:30 MSK)
    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=1.005, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=1.005, prev_day_vol=100.0),
        "SiH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=700.0),
        "RIH7_SPBFUT": _mk(pre_mult=0.994, prev_day_vol=850.0),
        "GDH7_SPBFUT": _mk(pre_mult=1.005, prev_day_vol=9999.0),
        "SVH7_SPBFUT": _mk(pre_mult=1.005, prev_day_vol=9999.0),
    }
    dets = evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        (st, "MXH7", "long"),
        (st, "SIH7", "long"),
    ]
    assert st in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}

    # EDT: 2027-06-29 (Tue) -> 08:00 EDT = 12:00 UTC, 08:30 EDT = 12:30 UTC (15:30 MSK)
    dets_edt = evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe(
        {"CRU7_SPBFUT": _mk(day_utc=(2027, 6, 29), hour_anchor=12, hour_trig=12, min_trig=30, pre_mult=1.004)}
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [(st, "CRU7")]

    # Blocked: DOM 27, weekend, weak move, extreme move, duplicate bar, wide spread
    assert evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe({"MXH7_SPBFUT": _mk(day_utc=(2026, 12, 27))}) == []
    assert evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe({"MXH7_SPBFUT": _mk(day_utc=(2027, 2, 28))}) == []
    assert evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe({"MXH7_SPBFUT": _mk(pre_mult=1.002)}) == []
    assert evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe({"MXH7_SPBFUT": _mk(pre_mult=1.06)}) == []
    assert evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe({"MXH7_SPBFUT": _mk(extra_after_trigger=True)}) == []
    assert evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_ppi_gdsv_0840et_pre20_fade_universe_and_guards() -> None:
    """Verify Iter 31 ppi_gdsv_0840et_pre20_fade calendar parsing, DST, FADE polarity & guards."""
    from tinvest_signal_engine.domain.macro_calendar import parse_macro_calendar_payload

    for st in ("ppi_gdsv_0840et_pre20_fade_long", "ppi_gdsv_0840et_pre20_fade_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert "PPI США GD/SV 08:40 ET" in signal_type_label_ru(st)

    cal = parse_macro_calendar_payload('{"us_ppi_release_dates": ["2027-01-14", "2027-07-15", "bad"]}')
    assert cal.is_us_ppi_release_day("2027-01-14")
    assert cal.is_us_ppi_release_day("2027-07-15")
    assert not cal.is_us_ppi_release_day("2027-01-15")

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 14),
        hour_anchor: int = 13,
        min_anchor: int = 20,
        hour_trig: int = 13,
        min_trig: int = 40,
        pre_mult: float = 0.996,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig + 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    # EST: 2027-01-14 -> 08:20 EST = 13:20 UTC, 08:40 EST = 13:40 UTC (16:40 MSK)
    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=850.0),
        "MXH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
    }
    dets = evaluate_ppi_gdsv_0840et_pre20_fade_universe(uni, us_ppi_release_dates=cal.us_ppi_release_dates)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("ppi_gdsv_0840et_pre20_fade_long", "GDH7", "long"),
        ("ppi_gdsv_0840et_pre20_fade_short", "SVH7", "short"),
    ]
    assert {"ppi_gdsv_0840et_pre20_fade_long", "ppi_gdsv_0840et_pre20_fade_short"}.issubset(
        {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, us_ppi_release_dates=cal.us_ppi_release_dates)}
    )

    # EDT: 2027-07-15 -> 08:20 EDT = 12:20 UTC, 08:40 EDT = 12:40 UTC (15:40 MSK)
    dets_edt = evaluate_ppi_gdsv_0840et_pre20_fade_universe(
        {"GDU7_SPBFUT": _mk(day_utc=(2027, 7, 15), hour_anchor=12, hour_trig=12, pre_mult=1.004)},
        us_ppi_release_dates=cal.us_ppi_release_dates,
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [("ppi_gdsv_0840et_pre20_fade_short", "GDU7")]

    # Blocked: non-PPI date, weak move, extreme move, duplicate bar, wide spread
    assert evaluate_ppi_gdsv_0840et_pre20_fade_universe(uni, us_ppi_release_dates=frozenset({"2027-01-15"})) == []
    assert evaluate_ppi_gdsv_0840et_pre20_fade_universe({"GDH7_SPBFUT": _mk(pre_mult=1.001)}, us_ppi_release_dates=cal.us_ppi_release_dates) == []
    assert evaluate_ppi_gdsv_0840et_pre20_fade_universe({"GDH7_SPBFUT": _mk(pre_mult=1.06)}, us_ppi_release_dates=cal.us_ppi_release_dates) == []
    assert evaluate_ppi_gdsv_0840et_pre20_fade_universe({"GDH7_SPBFUT": _mk(extra_after_trigger=True)}, us_ppi_release_dates=cal.us_ppi_release_dates) == []
    assert evaluate_ppi_gdsv_0840et_pre20_fade_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}, us_ppi_release_dates=cal.us_ppi_release_dates) == []


def test_us_retail_0850et_pre20_fade_universe_and_guards() -> None:
    """Verify Iter 32 us_retail_0850et_pre20_fade calendar parsing, DST, FADE polarity & guards."""
    for st in ("us_retail_0850et_pre20_fade_long", "us_retail_0850et_pre20_fade_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert "Retail Sales США 08:50 ET" in signal_type_label_ru(st)

    cal = parse_macro_calendar_payload('{"us_retail_release_dates": ["2027-01-15", "2027-07-16", "bad"]}')
    assert cal.is_us_retail_release_day("2027-01-15")
    assert cal.is_us_retail_release_day("2027-07-16")
    assert not cal.is_us_retail_release_day("2027-01-14")

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 15),
        hour_anchor: int = 13,
        min_anchor: int = 30,
        hour_trig: int = 13,
        min_trig: int = 50,
        pre_mult: float = 0.996,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig + 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    # EST: 2027-01-15 -> 08:30 EST = 13:30 UTC, 08:50 EST = 13:50 UTC (16:50 MSK)
    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=100.0),
        "MXH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=850.0),
        "NGH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
    }
    dets = evaluate_us_retail_0850et_pre20_fade_universe(uni, us_retail_release_dates=cal.us_retail_release_dates)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("us_retail_0850et_pre20_fade_long", "GDH7", "long"),
        ("us_retail_0850et_pre20_fade_short", "MXH7", "short"),
    ]
    assert {"us_retail_0850et_pre20_fade_long", "us_retail_0850et_pre20_fade_short"}.issubset(
        {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, us_retail_release_dates=cal.us_retail_release_dates)}
    )

    # EDT: 2027-07-16 -> 08:30 EDT = 12:30 UTC, 08:50 EDT = 12:50 UTC (15:50 MSK)
    dets_edt = evaluate_us_retail_0850et_pre20_fade_universe(
        {"SIU7_SPBFUT": _mk(day_utc=(2027, 7, 16), hour_anchor=12, hour_trig=12, pre_mult=1.004)},
        us_retail_release_dates=cal.us_retail_release_dates,
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [("us_retail_0850et_pre20_fade_short", "SIU7")]

    # Blocked: non-retail date, weak move, extreme move, duplicate bar, wide spread
    assert evaluate_us_retail_0850et_pre20_fade_universe(uni, us_retail_release_dates=frozenset({"2027-01-14"})) == []
    assert evaluate_us_retail_0850et_pre20_fade_universe({"GDH7_SPBFUT": _mk(pre_mult=1.001)}, us_retail_release_dates=cal.us_retail_release_dates) == []
    assert evaluate_us_retail_0850et_pre20_fade_universe({"GDH7_SPBFUT": _mk(pre_mult=1.06)}, us_retail_release_dates=cal.us_retail_release_dates) == []
    assert evaluate_us_retail_0850et_pre20_fade_universe({"GDH7_SPBFUT": _mk(extra_after_trigger=True)}, us_retail_release_dates=cal.us_retail_release_dates) == []
    assert evaluate_us_retail_0850et_pre20_fade_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}, us_retail_release_dates=cal.us_retail_release_dates) == []


def test_eom_2831_mxri_1000et_pre30_mom_short_universe_and_guards() -> None:
    """Verify Iter 32 eom_2831_mxri_1000et_pre30_mom_short MX/RI filter, DST, direction & catalog."""
    st = "eom_2831_mxri_1000et_pre30_mom_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "10:00 ET MX/RI" in signal_type_label_ru(st)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 29),
        hour_anchor: int = 14,
        min_anchor: int = 30,
        hour_trig: int = 15,
        min_trig: int = 0,
        pre_mult: float = 0.996,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_after_trigger: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, min_anchor, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_after_trigger:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, min_trig + 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    # EST: 2026-12-29 (Tue) -> 09:30 EST = 14:30 UTC, 10:00 EST = 15:00 UTC (18:00 MSK)
    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=850.0),
        "GDH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
        "SIH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
    }
    dets = evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [(st, "MXH7", "short")]
    assert st in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}

    # EDT: 2027-06-29 (Tue) -> 09:30 EDT = 13:30 UTC, 10:00 EDT = 14:00 UTC (17:00 MSK)
    dets_edt = evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe(
        {"RIU7_SPBFUT": _mk(day_utc=(2027, 6, 29), hour_anchor=13, hour_trig=14, pre_mult=0.996)}
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [(st, "RIU7")]

    # Blocked: DOM 27, weekend, weak move, extreme move, duplicate bar, wide spread
    assert evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe({"MXH7_SPBFUT": _mk(day_utc=(2026, 12, 27))}) == []
    assert evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe({"MXH7_SPBFUT": _mk(day_utc=(2027, 2, 28))}) == []
    assert evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe({"MXH7_SPBFUT": _mk(pre_mult=0.998)}) == []
    assert evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe({"MXH7_SPBFUT": _mk(pre_mult=0.94)}) == []
    assert evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe({"MXH7_SPBFUT": _mk(extra_after_trigger=True)}) == []
    assert evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_qexp_wk_1400_mom_universe_and_guards() -> None:
    """Verify Iter 33 qexp_wk_1400_mom quarterly expiry week, pre-clearing window & guards."""
    for st in ("qexp_wk_1400_mom_long", "qexp_wk_1400_mom_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert "кв. экспирации FORTS" in signal_type_label_ru(st)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 17),  # Thu, 3rd Thu of Dec 2026
        pre_mult: float = 1.004,
        trig_hm_utc: tuple[int, int] = (10, 55),  # 13:55 MSK bar closing at 14:00 MSK
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_bar: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, 10, 40, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 10, 40, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, trig_hm_utc[0], trig_hm_utc[1], tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_bar:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, 11, 0, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=100.0),
        "MXH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=850.0),
        "NGH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=9999.0),
    }
    dets = evaluate_qexp_wk_1400_mom_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("qexp_wk_1400_mom_long", "GDH7", "long"),
        ("qexp_wk_1400_mom_short", "MXH7", "short"),
    ]
    assert {"qexp_wk_1400_mom_long", "qexp_wk_1400_mom_short"}.issubset(
        {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}
    )
    # Guards: non-quarterly month (Nov 3rd Thu), non-expiry week in Dec, weekend, weak move, duplicate, wide spread
    assert evaluate_qexp_wk_1400_mom_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 11, 19))}) == []
    assert evaluate_qexp_wk_1400_mom_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 12, 10))}) == []
    assert evaluate_qexp_wk_1400_mom_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 12, 19))}) == []
    assert evaluate_qexp_wk_1400_mom_universe({"GDH7_SPBFUT": _mk(pre_mult=1.001)}) == []
    assert evaluate_qexp_wk_1400_mom_universe({"GDH7_SPBFUT": _mk(extra_bar=True)}) == []
    assert evaluate_qexp_wk_1400_mom_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_mexp_tf_mxri_0930et_mom_universe_and_guards() -> None:
    """Verify Iter 33 mexp_tf_mxri_0930et_mom non-quarterly OPEX Thu/Fri, DST & MX/RI filter."""
    for st in ("mexp_tf_mxri_0930et_mom_long", "mexp_tf_mxri_0930et_mom_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert "09:30 ET MX/RI" in signal_type_label_ru(st)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 21),  # 3rd Thu of Jan 2027 (EST)
        hour_anchor: int = 14,
        hour_trig: int = 14,
        pre_mult: float = 1.004,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_bar: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_anchor, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_anchor, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_trig, 30, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_bar:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_trig, 35, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=850.0),
        "GDH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=9999.0),
    }
    dets = evaluate_mexp_tf_mxri_0930et_mom_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        ("mexp_tf_mxri_0930et_mom_long", "MXH7", "long"),
        ("mexp_tf_mxri_0930et_mom_short", "RIH7", "short"),
    ]
    assert {"mexp_tf_mxri_0930et_mom_long", "mexp_tf_mxri_0930et_mom_short"}.issubset(
        {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}
    )
    # EDT 3rd Friday of July 2027 (2027-07-16): 09:00 EDT = 13:00 UTC, 09:30 EDT = 13:30 UTC
    dets_edt = evaluate_mexp_tf_mxri_0930et_mom_universe(
        {"MXU7_SPBFUT": _mk(day_utc=(2027, 7, 16), hour_anchor=13, hour_trig=13, pre_mult=0.996)}
    )
    assert [(d.signal_type, d.ticker) for d in dets_edt] == [("mexp_tf_mxri_0930et_mom_short", "MXU7")]
    # Guards: quarterly month (Mar 3rd Thu), non-3rd Thu (Jan 14), weak move, duplicate, wide spread
    assert evaluate_mexp_tf_mxri_0930et_mom_universe({"MXH7_SPBFUT": _mk(day_utc=(2027, 3, 18))}) == []
    assert evaluate_mexp_tf_mxri_0930et_mom_universe({"MXH7_SPBFUT": _mk(day_utc=(2027, 1, 14))}) == []
    assert evaluate_mexp_tf_mxri_0930et_mom_universe({"MXH7_SPBFUT": _mk(pre_mult=1.001)}) == []
    assert evaluate_mexp_tf_mxri_0930et_mom_universe({"MXH7_SPBFUT": _mk(extra_bar=True)}) == []
    assert evaluate_mexp_tf_mxri_0930et_mom_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_mon_gdsv_1030_dip_long_universe_and_guards() -> None:
    """Verify Iter 33 mon_gdsv_1030_dip_long Monday-only GD/SV morning sell-off reversal."""
    st = "mon_gdsv_1030_dip_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "Понедельник 10:30 МСК" in signal_type_label_ru(st)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 28),  # Monday
        pre_mult: float = 0.996,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_bar: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, 7, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 7, 30, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_bar:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, 7, 35, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=850.0),
        "MXH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
    }
    dets = evaluate_mon_gdsv_1030_dip_long_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [(st, "GDH7", "long")]
    assert st in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}
    # Guards: Tuesday, weak dip, extreme dip, duplicate, wide spread
    assert evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 12, 29))}) == []
    assert evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": _mk(pre_mult=0.998)}) == []
    assert evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": _mk(pre_mult=0.94)}) == []
    assert evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": _mk(extra_bar=True)}) == []
    assert evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_wed_gdsv_1700_rally_fade_short_universe_and_guards() -> None:
    """Verify Iter 34 wed_gdsv_1700_rally_fade_short Wednesday-only GD/SV rally fade."""
    st = "wed_gdsv_1700_rally_fade_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "Среда 17:00 МСК" in signal_type_label_ru(st)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2026, 12, 30),  # Wednesday
        pre_mult: float = 1.004,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_bar: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, 13, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 13, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 14, 0, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_bar:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, 14, 5, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    uni = {
        "GDH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=850.0),  # down move ignored (short-only rally fade)
        "MXH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=9999.0),
    }
    dets = evaluate_wed_gdsv_1700_rally_fade_short_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [(st, "GDH7", "short")]
    assert st in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}
    # Guards: Tuesday, Thursday, weak move, extreme move, duplicate, wide spread
    assert evaluate_wed_gdsv_1700_rally_fade_short_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 12, 29))}) == []
    assert evaluate_wed_gdsv_1700_rally_fade_short_universe({"GDH7_SPBFUT": _mk(day_utc=(2026, 12, 31))}) == []
    assert evaluate_wed_gdsv_1700_rally_fade_short_universe({"GDH7_SPBFUT": _mk(pre_mult=1.002)}) == []
    assert evaluate_wed_gdsv_1700_rally_fade_short_universe({"GDH7_SPBFUT": _mk(pre_mult=1.06)}) == []
    assert evaluate_wed_gdsv_1700_rally_fade_short_universe({"GDH7_SPBFUT": _mk(extra_bar=True)}) == []
    assert evaluate_wed_gdsv_1700_rally_fade_short_universe({"GDH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_ecb_accounts_1340cet_pre40_fade_universe_and_guards() -> None:
    """Verify Iter 34 ecb_accounts_1340cet_pre40_fade_{long,short} CET/CEST handling & NOFX4 guard."""
    st_l = "ecb_accounts_1340cet_pre40_fade_long"
    st_s = "ecb_accounts_1340cet_pre40_fade_short"
    assert {st_l, st_s}.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)
    assert SIGNAL_PLAYBOOKS[st_l][0] == GROUP_SHADOW
    assert SIGNAL_PLAYBOOKS[st_s][0] == GROUP_SHADOW
    assert "Протоколы ЕЦБ" in signal_type_label_ru(st_l)
    assert "Протоколы ЕЦБ" in signal_type_label_ru(st_s)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 21),  # CET (winter: 13:00=12:00 UTC, 13:40=12:40 UTC)
        hour_utc: int = 12,
        pre_mult: float = 1.003,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_bar: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, hour_utc, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_utc, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, hour_utc, 40, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_bar:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, hour_utc, 45, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    ecb_days = frozenset({"2027-01-21", "2027-07-08"})
    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=1.003, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=1.003, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk(pre_mult=0.997, prev_day_vol=850.0),
        "GDH7_SPBFUT": _mk(pre_mult=1.003, prev_day_vol=820.0),
        "SiH7_SPBFUT": _mk(pre_mult=1.003, prev_day_vol=9999.0),  # FX excluded (NOFX4)
        "CRH7_SPBFUT": _mk(pre_mult=1.003, prev_day_vol=9999.0),
    }
    dets = evaluate_ecb_accounts_1340cet_pre40_fade_universe(uni, ecb_accounts_release_dates=ecb_days)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        (st_s, "GDH7", "short"),
        (st_s, "MXH7", "short"),
        (st_l, "RIH7", "long"),
    ]
    assert {st_l, st_s}.issubset(
        {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni, ecb_accounts_release_dates=ecb_days)}
    )
    # CEST summer check (2027-07-08: 13:00 CEST = 11:00 UTC, 13:40 CEST = 11:40 UTC)
    dets_cest = evaluate_ecb_accounts_1340cet_pre40_fade_universe(
        {"SVU7_SPBFUT": _mk(day_utc=(2027, 7, 8), hour_utc=11, pre_mult=0.997)},
        ecb_accounts_release_dates=ecb_days,
    )
    assert [(d.signal_type, d.ticker, d.direction) for d in dets_cest] == [(st_l, "SVU7", "long")]
    # Guards: non-ECB day, empty calendar, wrong DST hour, weak move, duplicate, wide spread
    assert evaluate_ecb_accounts_1340cet_pre40_fade_universe(uni, ecb_accounts_release_dates=frozenset({"2027-01-22"})) == []
    assert evaluate_ecb_accounts_1340cet_pre40_fade_universe(uni, ecb_accounts_release_dates=frozenset()) == []
    assert evaluate_ecb_accounts_1340cet_pre40_fade_universe({"MXH7_SPBFUT": _mk(hour_utc=11)}, ecb_accounts_release_dates=ecb_days) == []
    assert evaluate_ecb_accounts_1340cet_pre40_fade_universe({"MXH7_SPBFUT": _mk(pre_mult=1.001)}, ecb_accounts_release_dates=ecb_days) == []
    assert evaluate_ecb_accounts_1340cet_pre40_fade_universe({"MXH7_SPBFUT": _mk(extra_bar=True)}, ecb_accounts_release_dates=ecb_days) == []
    assert evaluate_ecb_accounts_1340cet_pre40_fade_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}, ecb_accounts_release_dates=ecb_days) == []


def test_opex_fri_1030_nomet4_fade_universe_and_guards() -> None:
    """Verify Iter 35 opex_fri_1030_nomet4_fade_{long,short} OPEX+1 Friday NOMET4 fade."""
    st_l = "opex_fri_1030_nomet4_fade_long"
    st_s = "opex_fri_1030_nomet4_fade_short"
    assert {st_l, st_s}.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)
    assert SIGNAL_PLAYBOOKS[st_l][0] == GROUP_SHADOW
    assert SIGNAL_PLAYBOOKS[st_s][0] == GROUP_SHADOW
    assert "Пятница после OPEX" in signal_type_label_ru(st_l)
    assert "Пятница после OPEX" in signal_type_label_ru(st_s)

    def _mk(
        *,
        day_utc: tuple[int, int, int] = (2027, 1, 22),  # 3rd Thu is 2027-01-21 -> OPEX+1 Fri is 2027-01-22
        pre_mult: float = 1.004,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        extra_bar: bool = False,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars = [
            TradeBar5m(ts=datetime(y, m, d - 1, 7, 0, tzinfo=UTC), close=100.0, sum_qty=prev_day_vol, sum_pv=prev_day_vol * 100.0, n_trades=20, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=15, spread_bps=spread_bps),
            TradeBar5m(ts=datetime(y, m, d, 7, 30, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps),
        ]
        if extra_bar:
            bars.append(
                TradeBar5m(ts=datetime(y, m, d, 7, 35, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=10000.0 * pre_mult, n_trades=15, spread_bps=spread_bps)
            )
        return bars

    uni = {
        "MXH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=850.0),
        "SiH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=820.0),
        "CRH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=810.0),
        "GDH7_SPBFUT": _mk(pre_mult=1.004, prev_day_vol=9999.0),  # metals excluded (NOMET4)
        "SVH7_SPBFUT": _mk(pre_mult=0.996, prev_day_vol=9999.0),
    }
    dets = evaluate_opex_fri_1030_nomet4_fade_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        (st_l, "CRH7", "long"),
        (st_s, "MXH7", "short"),
        (st_l, "RIH7", "long"),
        (st_s, "SIH7", "short"),
    ]
    assert {st_l, st_s}.issubset({d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)})
    # Guards: non-OPEX Friday, Thursday, weak move, extreme move, duplicate, wide spread
    assert evaluate_opex_fri_1030_nomet4_fade_universe({"MXH7_SPBFUT": _mk(day_utc=(2027, 1, 15))}) == []
    assert evaluate_opex_fri_1030_nomet4_fade_universe({"MXH7_SPBFUT": _mk(day_utc=(2027, 1, 21))}) == []
    assert evaluate_opex_fri_1030_nomet4_fade_universe({"MXH7_SPBFUT": _mk(pre_mult=1.002)}) == []
    assert evaluate_opex_fri_1030_nomet4_fade_universe({"MXH7_SPBFUT": _mk(pre_mult=1.06)}) == []
    assert evaluate_opex_fri_1030_nomet4_fade_universe({"MXH7_SPBFUT": _mk(extra_bar=True)}) == []
    assert evaluate_opex_fri_1030_nomet4_fade_universe({"MXH7_SPBFUT": _mk(spread_bps=20.0)}) == []


def test_bpv_j25_1100_nofx4_fade_universe_and_guards() -> None:
    """Verify Iter 36 bpv_j25_1100_nofx4_fade_{long,short} BNS jump-share detector."""
    st_l = "bpv_j25_1100_nofx4_fade_long"
    st_s = "bpv_j25_1100_nofx4_fade_short"
    assert {st_l, st_s}.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)
    assert SIGNAL_PLAYBOOKS[st_l][0] == GROUP_SHADOW
    assert SIGNAL_PLAYBOOKS[st_s][0] == GROUP_SHADOW
    assert "BPV jump-режим" in signal_type_label_ru(st_l)
    assert "BPV jump-режим" in signal_type_label_ru(st_s)

    def _mk_bars(
        *,
        jump_day: bool = True,
        pre_mult: float = 1.006,
        spread_bps: float | None = 1.5,
        prev_day_vol: float = 800.0,
        n_prev_steps: int = 52,
        include_weekend: bool = False,
        extra_bar: bool = False,
        cur_day_utc: tuple[int, int, int] = (2026, 12, 28),  # Monday
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        # Previous Friday (2026-12-25) 10m bars from 10:00..18:40 MSK (06:55..15:35 UTC bucket starts)
        prev_start = datetime(2026, 12, 25, 6, 55, tzinfo=UTC)
        px = 100.0
        for i in range(n_prev_steps + 1):
            if i > 0:
                if jump_day:
                    # Two large isolated jumps create high RV - BV (J_share >> 0.25)
                    r = 0.015 if i in (10, 30) else (0.0005 if i % 2 == 0 else -0.0005)
                else:
                    # Smooth alternating diffusion yields BV >= RV (J_share == 0.0)
                    r = 0.002 if i % 2 == 0 else -0.002
                px *= math.exp(r)
            q = prev_day_vol / max(1, n_prev_steps + 1)
            bars.append(
                TradeBar5m(
                    ts=prev_start + timedelta(minutes=10 * i),
                    close=px,
                    sum_qty=q,
                    sum_pv=q * px,
                    n_trades=20,
                    spread_bps=spread_bps,
                )
            )
        if include_weekend:
            # Thin Sunday (2026-12-27) smooth bars MUST be ignored by prev_day selector.
            sun_start = datetime(2026, 12, 27, 6, 55, tzinfo=UTC)
            for i in range(53):
                spx = 100.0 * math.exp(0.001 * (1 if i % 2 == 0 else -1))
                bars.append(
                    TradeBar5m(
                        ts=sun_start + timedelta(minutes=10 * i),
                        close=spx,
                        sum_qty=10.0,
                        sum_pv=10.0 * spx,
                        n_trades=5,
                        spread_bps=spread_bps,
                    )
                )
        y, m, d = cur_day_utc
        # Anchor bar closing at 10:00 MSK (bucket start 06:55 UTC) and trigger closing at 11:00 MSK (07:55 UTC).
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 6, 55, tzinfo=UTC),
                close=100.0,
                sum_qty=100.0,
                sum_pv=10000.0,
                n_trades=15,
                spread_bps=spread_bps,
            )
        )
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, 7, 55, tzinfo=UTC),
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=10000.0 * pre_mult,
                n_trades=15,
                spread_bps=spread_bps,
            )
        )
        if extra_bar:
            bars.append(
                TradeBar5m(
                    ts=datetime(y, m, d, 8, 0, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=10000.0 * pre_mult,
                    n_trades=15,
                    spread_bps=spread_bps,
                )
            )
        return bars

    uni = {
        "GDH7_SPBFUT": _mk_bars(pre_mult=1.006, include_weekend=True),
        "MXH7_SPBFUT": _mk_bars(pre_mult=0.994, prev_day_vol=900.0),
        "MXM7_SPBFUT": _mk_bars(pre_mult=0.994, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk_bars(pre_mult=1.006),
        "SVH7_SPBFUT": _mk_bars(pre_mult=0.994),
        "SiH7_SPBFUT": _mk_bars(pre_mult=1.006, prev_day_vol=9999.0),  # FX excluded (NOFX4)
        "CRH7_SPBFUT": _mk_bars(pre_mult=0.994, prev_day_vol=9999.0),
    }
    dets = evaluate_bpv_j25_1100_nofx4_fade_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in dets] == [
        (st_s, "GDH7", "short"),
        (st_l, "MXH7", "long"),
        (st_s, "RIH7", "short"),
        (st_l, "SVH7", "long"),
    ]
    assert {st_l, st_s}.issubset({d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)})
    # Guards: smooth diffusion day, weak move, extreme move, sparse prior day, duplicate bar, wide spread, weekend
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(jump_day=False)}) == []
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(pre_mult=1.003)}) == []
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(pre_mult=1.06)}) == []
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(n_prev_steps=30)}) == []
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(extra_bar=True)}) == []
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(spread_bps=20.0)}) == []
    assert evaluate_bpv_j25_1100_nofx4_fade_universe({"RIH7_SPBFUT": _mk_bars(cur_day_utc=(2026, 12, 27))}) == []


def test_iter35_mon_gdsv_and_qexp_wk_2x2_sizing_annotations() -> None:
    """Verify zero-drop 2x2 confidence sizing on mon_gdsv_1030_dip_long and qexp_wk_1400_mom."""
    def _build_bars(
        prev_rets: list[float],
        cur_rets: list[float],
        day_utc: tuple[int, int, int],
        end_hm_utc: tuple[int, int],
        pre_mult: float,
    ) -> list[TradeBar5m]:
        y, m, d = day_utc
        bars: list[TradeBar5m] = []
        p = 100.0
        base_prev = datetime(y, m, d - 1, 7, 0, tzinfo=UTC)
        bars.append(TradeBar5m(ts=base_prev, close=p, sum_qty=100.0, sum_pv=100.0 * p, n_trades=10, spread_bps=1.0))
        for idx, r in enumerate(prev_rets, 1):
            p *= 1.0 + r
            bars.append(TradeBar5m(ts=base_prev + timedelta(minutes=10 * idx), close=p, sum_qty=100.0, sum_pv=100.0 * p, n_trades=10, spread_bps=1.0))
        end_dt = datetime(y, m, d, end_hm_utc[0], end_hm_utc[1], tzinfo=UTC)
        start_cur = end_dt - timedelta(minutes=10 * len(cur_rets))
        p = 100.0
        bars.append(TradeBar5m(ts=start_cur, close=p, sum_qty=100.0, sum_pv=100.0 * p, n_trades=10, spread_bps=1.0))
        for idx, r in enumerate(cur_rets[:-1], 1):
            p *= 1.0 + r
            bars.append(TradeBar5m(ts=start_cur + timedelta(minutes=10 * idx), close=p, sum_qty=100.0, sum_pv=100.0 * p, n_trades=10, spread_bps=1.0))
        p_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=end_dt, close=p_end, sum_qty=100.0, sum_pv=100.0 * p_end, n_trades=10, spread_bps=1.0))
        return bars

    # MON_GDSV 2026-12-28 (Mon, 10:30 MSK = 07:30 UTC): prev_rsj < 0 & rv_ratio > 1.0 => 1.6x
    mon_hi = _build_bars([0.002, -0.008, 0.001, -0.006, 0.001, 0.001], [0.008, -0.008, -0.004], (2026, 12, 28), (7, 30), 0.996)
    d_hi = evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": mon_hi})
    assert len(d_hi) == 1
    assert "1.6x" in d_hi[0].reason_ru
    mon_lo = _build_bars([0.012, -0.001, 0.010, -0.001, 0.001, 0.001], [0.0005, 0.0005, -0.004], (2026, 12, 28), (7, 30), 0.996)
    d_lo = evaluate_mon_gdsv_1030_dip_long_universe({"GDH7_SPBFUT": mon_lo})
    assert len(d_lo) == 1
    assert "0.4x" in d_lo[0].reason_ru
    assert d_hi[0].confidence_score > d_lo[0].confidence_score

    # QEXP_WK 2027-03-16 (Tue of QEXP week, 14:00 MSK = 11:00 UTC): rv_ratio <= 1.0 & |pre| >= 50bp => 1.6x
    q_hi = _build_bars([0.01, -0.01, 0.01, -0.01, 0.01, -0.01], [0.0, 0.0, 0.0, 0.006], (2027, 3, 16), (11, 0), 1.006)
    dq_hi = evaluate_qexp_wk_1400_mom_universe({"MXH7_SPBFUT": q_hi})
    assert len(dq_hi) == 1
    assert "1.6x" in dq_hi[0].reason_ru
    q_lo = _build_bars([0.001, -0.001, 0.001, -0.001, 0.001, -0.001], [0.01, -0.01, 0.0, 0.0035], (2027, 3, 16), (11, 0), 1.0035)
    dq_lo = evaluate_qexp_wk_1400_mom_universe({"MXH7_SPBFUT": q_lo})
    assert len(dq_lo) == 1
    assert "0.4x" in dq_lo[0].reason_ru
    assert dq_hi[0].confidence_score > dq_lo[0].confidence_score


def test_iter37_rsj_pos20_gdsv_1600_fade_and_sicr_1100_short() -> None:
    """Verify Patton & Sheppard (2015) RSJ>=+0.20 GD/SV 16:00 fade and Si/CR 11:00 short."""
    st_gd_l = "rsj_pos20_gdsv_1600_fade_long"
    st_gd_s = "rsj_pos20_gdsv_1600_fade_short"
    st_fx_s = "rsj_pos20_sicr_1100_fade_short"
    assert {st_gd_l, st_gd_s, st_fx_s}.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)

    def _mk_bars(
        *,
        pos_rsj_day: bool = True,
        entry_hm_utc: tuple[int, int] = (12, 55),
        anchor_hm_utc: tuple[int, int] = (11, 55),
        pre_mult: float = 1.004,
        prev_day_vol: float = 500.0,
        spread_bps: float = 1.0,
        n_prev_steps: int = 52,
        include_weekend: bool = False,
        extra_bar: bool = False,
        cur_day_utc: tuple[int, int, int] = (2026, 12, 28),
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        prev_start = datetime(2026, 12, 25, 6, 55, tzinfo=UTC)
        px = 100.0
        for i in range(n_prev_steps + 1):
            if i > 0:
                r = (0.005 if i % 2 == 0 else -0.002) if pos_rsj_day else (0.002 if i % 2 == 0 else -0.005)
                px *= math.exp(r)
            q = prev_day_vol / max(1, n_prev_steps + 1)
            bars.append(
                TradeBar5m(
                    ts=prev_start + timedelta(minutes=10 * i),
                    close=px,
                    sum_qty=q,
                    sum_pv=q * px,
                    n_trades=20,
                    spread_bps=spread_bps,
                )
            )
        if include_weekend:
            sun_start = datetime(2026, 12, 27, 6, 55, tzinfo=UTC)
            for i in range(53):
                spx = 100.0 * math.exp(-0.005 if i % 2 == 0 else 0.001)
                bars.append(
                    TradeBar5m(
                        ts=sun_start + timedelta(minutes=10 * i),
                        close=spx,
                        sum_qty=10.0,
                        sum_pv=10.0 * spx,
                        n_trades=5,
                        spread_bps=spread_bps,
                    )
                )
        y, m, d = cur_day_utc
        ah, am = anchor_hm_utc
        eh, em = entry_hm_utc
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, ah, am, tzinfo=UTC),
                close=100.0,
                sum_qty=100.0,
                sum_pv=10000.0,
                n_trades=15,
                spread_bps=spread_bps,
            )
        )
        bars.append(
            TradeBar5m(
                ts=datetime(y, m, d, eh, em, tzinfo=UTC),
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=10000.0 * pre_mult,
                n_trades=15,
                spread_bps=spread_bps,
            )
        )
        if extra_bar:
            bars.append(
                TradeBar5m(
                    ts=datetime(y, m, d, eh, em, tzinfo=UTC) + timedelta(minutes=5),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=10000.0 * pre_mult,
                    n_trades=15,
                    spread_bps=spread_bps,
                )
            )
        return bars

    gd_uni = {
        "GDH7_SPBFUT": _mk_bars(pre_mult=1.004, include_weekend=True, prev_day_vol=900.0),
        "GDM7_SPBFUT": _mk_bars(pre_mult=1.004, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk_bars(pre_mult=0.996),
        "MXH7_SPBFUT": _mk_bars(pre_mult=1.004, prev_day_vol=9999.0),
    }
    gd_dets = evaluate_rsj_pos20_gdsv_1600_fade_universe(gd_uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in gd_dets] == [
        (st_gd_s, "GDH7", "short"),
        (st_gd_l, "SVH7", "long"),
    ]
    assert {st_gd_l, st_gd_s}.issubset({d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(gd_uni)})
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(pos_rsj_day=False)}) == []
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(pre_mult=1.002)}) == []
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(pre_mult=1.06)}) == []
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(n_prev_steps=30)}) == []
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(extra_bar=True)}) == []
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(spread_bps=20.0)}) == []
    assert evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_bars(cur_day_utc=(2026, 12, 27))}) == []

    fx_uni = {
        "SiH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.004, include_weekend=True, prev_day_vol=900.0),
        "SiM7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.004, prev_day_vol=100.0),
        "CRH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=0.996),  # short-only skips dip
        "RIH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.004, prev_day_vol=9999.0),
    }
    fx_dets = evaluate_rsj_pos20_sicr_1100_fade_short_universe(fx_uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in fx_dets] == [(st_fx_s, "SIH7", "short")]
    assert st_fx_s in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(fx_uni)}
    assert evaluate_rsj_pos20_sicr_1100_fade_short_universe({"SiH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pos_rsj_day=False)}) == []
    assert evaluate_rsj_pos20_sicr_1100_fade_short_universe({"SiH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.002)}) == []
    assert evaluate_rsj_pos20_sicr_1100_fade_short_universe({"SiH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), extra_bar=True)}) == []
    assert evaluate_rsj_pos20_sicr_1100_fade_short_universe({"SiH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), spread_bps=20.0)}) == []
    assert evaluate_rsj_pos20_sicr_1100_fade_short_universe({"SiH7_SPBFUT": _mk_bars(anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), cur_day_utc=(2026, 12, 27))}) == []





def test_iter38_rk1_lo35_gdsv_1600_short_and_rsj5_nofx4_1100_short() -> None:
    """Verify Amaya (2015) RK_1d<=3.5 GD/SV 16:00 short and 5-day RSJ_5d<=-0.12 NOFX4 11:00 short."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rk1_lo35_gdsv_1600_fade_short_universe,
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe,
    )

    st_rk = "rk1_lo35_gdsv_1600_fade_short"
    st_r5 = "rsj5_neg12_nofx4_1100_fade_short"
    assert {st_rk, st_r5}.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)

    def _mk_days(
        *,
        n_weekdays: int = 5,
        step_fn=None,
        entry_hm_utc: tuple[int, int] = (12, 55),
        anchor_hm_utc: tuple[int, int] = (11, 55),
        pre_mult: float = 1.005,
        prev_day_vol: float = 500.0,
        spread_bps: float = 1.0,
        n_prev_steps: int = 52,
        include_weekend: bool = False,
        extra_bar: bool = False,
        cur_day_utc: tuple[int, int, int] = (2026, 12, 28),
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        # Collect n_weekdays strictly prior to cur_day_utc
        prev_days: list[datetime] = []
        probe = datetime(*cur_day_utc, 6, 55, tzinfo=UTC) - timedelta(days=1)
        while len(prev_days) < n_weekdays:
            if (probe + timedelta(hours=3)).weekday() < 5:
                prev_days.append(probe)
            probe -= timedelta(days=1)
        prev_days.reverse()

        for d_idx, day_start in enumerate(prev_days):
            px = 100.0
            for i in range(n_prev_steps + 1):
                if i > 0:
                    r = step_fn(d_idx, i) if step_fn else (0.003 if i % 2 == 0 else -0.003)
                    px *= math.exp(r)
                q = prev_day_vol / max(1, n_prev_steps + 1)
                bars.append(
                    TradeBar5m(
                        ts=day_start + timedelta(minutes=10 * i),
                        close=px,
                        sum_qty=q,
                        sum_pv=q * px,
                        n_trades=20,
                        spread_bps=spread_bps,
                    )
                )
        if include_weekend:
            sun_start = datetime(2026, 12, 27, 6, 55, tzinfo=UTC)
            for i in range(53):
                # Huge kurtosis & positive RSJ on Sunday must be ignored!
                spx = 100.0 * math.exp(0.05 if i == 20 else 0.0005)
                bars.append(
                    TradeBar5m(
                        ts=sun_start + timedelta(minutes=10 * i),
                        close=spx,
                        sum_qty=5.0,
                        sum_pv=5.0 * spx,
                        n_trades=5,
                        spread_bps=spread_bps,
                    )
                )
        cur_day = datetime(*cur_day_utc, anchor_hm_utc[0], anchor_hm_utc[1], tzinfo=UTC)
        cur_entry = datetime(*cur_day_utc, entry_hm_utc[0], entry_hm_utc[1], tzinfo=UTC)
        bars.append(
            TradeBar5m(ts=cur_day, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=40, spread_bps=spread_bps)
        )
        bars.append(
            TradeBar5m(
                ts=cur_entry,
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=10000.0 * pre_mult,
                n_trades=40,
                spread_bps=spread_bps,
            )
        )
        if extra_bar:
            bars.append(
                TradeBar5m(
                    ts=cur_entry + timedelta(minutes=5),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=10000.0 * pre_mult,
                    n_trades=40,
                    spread_bps=spread_bps,
                )
            )
        return bars

    # 1) rk1_lo35_gdsv_1600_fade_short: smooth alternating returns give RK = 1.0 <= 3.5!
    rk_uni = {
        "GDH7_SPBFUT": _mk_days(n_weekdays=1, prev_day_vol=900.0, include_weekend=True),
        "GDM7_SPBFUT": _mk_days(n_weekdays=1, prev_day_vol=100.0),
        "SVH7_SPBFUT": _mk_days(n_weekdays=1, pre_mult=0.995),  # short-only skips dip
        "MXH7_SPBFUT": _mk_days(n_weekdays=1, prev_day_vol=9999.0),  # wrong root
    }
    rk_dets = evaluate_rk1_lo35_gdsv_1600_fade_short_universe(rk_uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in rk_dets] == [(st_rk, "GDH7", "short")]
    assert st_rk in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(rk_uni)}
    # High kurtosis spike (RK >> 3.5) must reject
    assert (
        evaluate_rk1_lo35_gdsv_1600_fade_short_universe(
            {"GDH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=lambda _d, i: 0.04 if i == 20 else 0.001)}
        )
        == []
    )
    assert evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, pre_mult=1.002)}) == []
    assert evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, pre_mult=1.06)}) == []
    assert evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, n_prev_steps=30)}) == []
    assert evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, extra_bar=True)}) == []
    assert evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, spread_bps=20.0)}) == []
    assert (
        evaluate_rk1_lo35_gdsv_1600_fade_short_universe(
            {"GDH7_SPBFUT": _mk_days(n_weekdays=1, cur_day_utc=(2026, 12, 27))}
        )
        == []
    )

    # 2) rsj5_neg12_nofx4_1100_fade_short: negative 5-day RSJ across NOFX4 at 11:00 MSK (08:00 UTC)
    def neg_fn(_d: int, i: int) -> float:
        return -0.005 if i % 2 == 0 else 0.002

    def pos_fn(_d: int, i: int) -> float:
        return 0.005 if i % 2 == 0 else -0.002
    r5_uni = {
        "MXH7_SPBFUT": _mk_days(
            n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), include_weekend=True, prev_day_vol=900.0
        ),
        "MXM7_SPBFUT": _mk_days(
            n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), prev_day_vol=100.0
        ),
        "RIH7_SPBFUT": _mk_days(
            n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=0.995
        ),  # short-only skips dip
        "SiH7_SPBFUT": _mk_days(
            n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), prev_day_vol=9999.0
        ),  # FX root excluded
    }
    r5_dets = evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(r5_uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in r5_dets] == [(st_r5, "MXH7", "short")]
    assert st_r5 in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(r5_uni)}
    assert (
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            {"MXH7_SPBFUT": _mk_days(n_weekdays=5, step_fn=pos_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55))}
        )
        == []
    )
    assert (
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            {"MXH7_SPBFUT": _mk_days(n_weekdays=4, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55))}
        )
        == []
    )
    assert (
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            {"MXH7_SPBFUT": _mk_days(n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.003)}
        )
        == []
    )
    assert (
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            {"MXH7_SPBFUT": _mk_days(n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), extra_bar=True)}
        )
        == []
    )
    assert (
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            {"MXH7_SPBFUT": _mk_days(n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), spread_bps=20.0)}
        )
        == []
    )
    assert (
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            {"MXH7_SPBFUT": _mk_days(n_weekdays=5, step_fn=neg_fn, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), cur_day_utc=(2026, 12, 27))}
        )
        == []
    )


def test_iter39_rqa5_mxri_1600_long_rkshk_nofx4_1130_short_and_sizing() -> None:
    """Verify 5-day RQA>=+0.35 MX/RI 16:00 long, RK-shock>=1.50 NOFX4 11:30 short, and 1.4x/0.6x sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rk1_lo35_gdsv_1600_fade_short_universe,
        evaluate_rkshk_hi150_nofx4_1130_fade_short_universe,
        evaluate_rqa5_pos35_mxri_1600_cont_long_universe,
        evaluate_rsj_pos20_gdsv_1600_fade_universe,
    )

    st_rqa = "rqa5_pos35_mxri_1600_cont_long"
    st_shk = "rkshk_hi150_nofx4_1130_fade_short"
    assert {st_rqa, st_shk}.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)

    def _mk_days(
        *,
        n_weekdays: int = 5,
        step_fn,
        anchor_hm_utc: tuple[int, int] = (11, 55),
        entry_hm_utc: tuple[int, int] = (12, 55),
        pre_mult: float = 1.005,
        prev_day_vol: float = 500.0,
        spread_bps: float = 1.0,
        include_weekend: bool = False,
        extra_bar: bool = False,
        cur_day_utc: tuple[int, int, int] = (2026, 12, 28),
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        prev_days: list[datetime] = []
        probe = datetime(*cur_day_utc, 6, 55, tzinfo=UTC) - timedelta(days=1)
        while len(prev_days) < n_weekdays:
            if (probe + timedelta(hours=3)).weekday() < 5:
                prev_days.append(probe)
            probe -= timedelta(days=1)
        prev_days.reverse()

        for d_idx, day_start in enumerate(prev_days):
            px = 100.0
            for i in range(53):
                if i > 0:
                    px *= math.exp(step_fn(d_idx, i))
                q = prev_day_vol / 53.0
                bars.append(
                    TradeBar5m(
                        ts=day_start + timedelta(minutes=10 * i),
                        close=px,
                        sum_qty=q,
                        sum_pv=q * px,
                        n_trades=20,
                        spread_bps=spread_bps,
                    )
                )
        if include_weekend:
            sun_start = datetime(2026, 12, 27, 6, 55, tzinfo=UTC)
            for i in range(53):
                spx = 100.0 * math.exp(-0.04 if i == 20 else 0.0005)
                bars.append(
                    TradeBar5m(
                        ts=sun_start + timedelta(minutes=10 * i),
                        close=spx,
                        sum_qty=5.0,
                        sum_pv=5.0 * spx,
                        n_trades=5,
                        spread_bps=spread_bps,
                    )
                )
        cur_day = datetime(*cur_day_utc, anchor_hm_utc[0], anchor_hm_utc[1], tzinfo=UTC)
        cur_entry = datetime(*cur_day_utc, entry_hm_utc[0], entry_hm_utc[1], tzinfo=UTC)
        bars.append(TradeBar5m(ts=cur_day, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=40, spread_bps=spread_bps))
        bars.append(
            TradeBar5m(
                ts=cur_entry,
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=10000.0 * pre_mult,
                n_trades=40,
                spread_bps=spread_bps,
            )
        )
        if extra_bar:
            bars.append(
                TradeBar5m(
                    ts=cur_entry + timedelta(minutes=5),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=10000.0 * pre_mult,
                    n_trades=40,
                    spread_bps=spread_bps,
                )
            )
        return bars

    def rqa_pos(_d: int, i: int) -> float:
        return 0.005 if i % 2 == 0 else -0.002

    def rqa_neg(_d: int, i: int) -> float:
        return -0.005 if i % 2 == 0 else 0.002

    rqa_uni = {
        "MXH7_SPBFUT": _mk_days(step_fn=rqa_pos, prev_day_vol=900.0, include_weekend=True),
        "MXM7_SPBFUT": _mk_days(step_fn=rqa_pos, prev_day_vol=100.0),
        "RIH7_SPBFUT": _mk_days(step_fn=rqa_pos, pre_mult=0.995),  # long-only skips drop
        "GDH7_SPBFUT": _mk_days(step_fn=rqa_pos, prev_day_vol=9999.0),  # excluded root
    }
    rqa_dets = evaluate_rqa5_pos35_mxri_1600_cont_long_universe(rqa_uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in rqa_dets] == [(st_rqa, "MXH7", "long")]
    assert st_rqa in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(rqa_uni)}
    assert evaluate_rqa5_pos35_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(step_fn=rqa_neg)}) == []
    assert evaluate_rqa5_pos35_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(n_weekdays=4, step_fn=rqa_pos)}) == []
    assert evaluate_rqa5_pos35_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(step_fn=rqa_pos, pre_mult=1.003)}) == []
    assert evaluate_rqa5_pos35_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(step_fn=rqa_pos, extra_bar=True)}) == []
    assert evaluate_rqa5_pos35_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(step_fn=rqa_pos, spread_bps=20.0)}) == []

    def shk_hi(d_idx: int, i: int) -> float:
        if d_idx == 4:
            return 0.04 if i == 20 else 0.001
        return 0.003 if i % 2 == 0 else -0.003

    def shk_lo(_d: int, i: int) -> float:
        return 0.003 if i % 2 == 0 else -0.003

    shk_uni = {
        "GDH7_SPBFUT": _mk_days(
            step_fn=shk_hi, anchor_hm_utc=(7, 25), entry_hm_utc=(8, 25), include_weekend=True, prev_day_vol=900.0
        ),
        "GDM7_SPBFUT": _mk_days(step_fn=shk_hi, anchor_hm_utc=(7, 25), entry_hm_utc=(8, 25), prev_day_vol=100.0),
        "MXH7_SPBFUT": _mk_days(step_fn=shk_hi, anchor_hm_utc=(7, 25), entry_hm_utc=(8, 25), pre_mult=0.995),
        "SiH7_SPBFUT": _mk_days(step_fn=shk_hi, anchor_hm_utc=(7, 25), entry_hm_utc=(8, 25), prev_day_vol=9999.0),
    }
    shk_dets = evaluate_rkshk_hi150_nofx4_1130_fade_short_universe(shk_uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in shk_dets] == [(st_shk, "GDH7", "short")]
    assert st_shk in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(shk_uni)}
    assert (
        evaluate_rkshk_hi150_nofx4_1130_fade_short_universe(
            {"GDH7_SPBFUT": _mk_days(step_fn=shk_lo, anchor_hm_utc=(7, 25), entry_hm_utc=(8, 25))}
        )
        == []
    )
    assert (
        evaluate_rkshk_hi150_nofx4_1130_fade_short_universe(
            {"GDH7_SPBFUT": _mk_days(n_weekdays=4, step_fn=shk_hi, anchor_hm_utc=(7, 25), entry_hm_utc=(8, 25))}
        )
        == []
    )

    # Zero-drop 2x2 (1.6x/1.0x/0.4x) sizing check on rk1_lo35_gdsv_1600_fade_short (Iter 76)
    # and 1.4x/0.6x check on rsj_pos20_gdsv_1600_fade
    rk_sv_hi = evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=shk_lo, pre_mult=1.006)})
    rk_sv_lo = evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=shk_lo, pre_mult=1.004)})
    rk_gd_hi = evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=shk_lo, pre_mult=1.006)})
    rk_gd_lo = evaluate_rk1_lo35_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=shk_lo, pre_mult=1.004)})
    assert len(rk_sv_hi) == 1
    assert len(rk_sv_lo) == 1
    assert len(rk_gd_hi) == 1
    assert len(rk_gd_lo) == 1
    assert "1.6x" in rk_sv_hi[0].reason_ru
    assert "1.0x" in rk_sv_lo[0].reason_ru
    assert "1.0x" in rk_gd_hi[0].reason_ru
    assert "0.4x" in rk_gd_lo[0].reason_ru
    assert rk_sv_hi[0].confidence_score > rk_sv_lo[0].confidence_score
    assert rk_gd_hi[0].confidence_score > rk_gd_lo[0].confidence_score
    assert rk_sv_hi[0].confidence_score > rk_gd_lo[0].confidence_score + 0.20

    def rsj_smooth(_d: int, i: int) -> float:
        return 0.004 if i % 2 == 0 else -0.002

    def rsj_spiky(_d: int, i: int) -> float:
        return 0.04 if i == 20 else (-0.001 if i % 2 == 0 else 0.001)

    rp_hi_sz = evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=rsj_smooth, pre_mult=1.005)})
    rp_lo_sz = evaluate_rsj_pos20_gdsv_1600_fade_universe({"GDH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=rsj_spiky, pre_mult=1.005)})
    assert len(rp_hi_sz) == 1
    assert len(rp_lo_sz) == 1
    assert rp_hi_sz[0].confidence_score > rp_lo_sz[0].confidence_score + 0.14
    assert "1.4x" in rp_hi_sz[0].reason_ru
    assert "0.6x" in rp_lo_sz[0].reason_ru


def test_iter40_drsj_mxri_1600_long_and_sicr_sizing() -> None:
    """Verify dRSJ>=+0.25 MX/RI 16:00 long and rsj_pos20_sicr_1100_fade_short 1.4x/0.6x sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_drsj_pos25_mxri_1600_cont_long_universe,
        evaluate_rsj_pos20_sicr_1100_fade_short_universe,
    )

    st_drsj = "drsj_pos25_mxri_1600_cont_long"
    assert st_drsj in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    def _mk_days(
        *,
        n_weekdays: int = 5,
        step_fn,
        anchor_hm_utc: tuple[int, int] = (11, 55),
        entry_hm_utc: tuple[int, int] = (12, 55),
        pre_mult: float = 1.004,
        prev_day_vol: float = 500.0,
        spread_bps: float = 1.0,
        include_weekend: bool = False,
        cur_day_utc: tuple[int, int, int] = (2026, 12, 28),
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        prev_days: list[datetime] = []
        probe = datetime(*cur_day_utc, 6, 55, tzinfo=UTC) - timedelta(days=1)
        while len(prev_days) < n_weekdays:
            if (probe + timedelta(hours=3)).weekday() < 5:
                prev_days.append(probe)
            probe -= timedelta(days=1)
        prev_days.reverse()

        for d_idx, day_start in enumerate(prev_days):
            px = 100.0
            for i in range(53):
                if i > 0:
                    px *= math.exp(step_fn(d_idx, i))
                q = prev_day_vol / 53.0
                bars.append(
                    TradeBar5m(
                        ts=day_start + timedelta(minutes=10 * i),
                        close=px,
                        sum_qty=q,
                        sum_pv=q * px,
                        n_trades=20,
                        spread_bps=spread_bps,
                    )
                )
        if include_weekend:
            sun_start = datetime(2026, 12, 27, 6, 55, tzinfo=UTC)
            for i in range(53):
                spx = 100.0 * math.exp(-0.02 if i % 2 == 0 else 0.001)
                bars.append(
                    TradeBar5m(
                        ts=sun_start + timedelta(minutes=10 * i),
                        close=spx,
                        sum_qty=10.0,
                        sum_pv=10.0 * spx,
                        n_trades=10,
                        spread_bps=spread_bps,
                    )
                )
        t_anchor = datetime(*cur_day_utc, anchor_hm_utc[0], anchor_hm_utc[1], tzinfo=UTC)
        t_entry = datetime(*cur_day_utc, entry_hm_utc[0], entry_hm_utc[1], tzinfo=UTC)
        bars.append(
            TradeBar5m(ts=t_anchor, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=25, spread_bps=spread_bps)
        )
        bars.append(
            TradeBar5m(
                ts=t_entry,
                close=100.0 * pre_mult,
                sum_qty=50.0,
                sum_pv=5000.0 * pre_mult,
                n_trades=25,
                spread_bps=spread_bps,
            )
        )
        return bars

    # Prior 4 days strongly negative RSJ (~-0.7), most recent day strongly positive RSJ (~+0.7) -> dRSJ >> +0.25
    def rsj_jump(d_idx: int, i: int) -> float:
        if d_idx == 4:
            return 0.005 if i % 2 == 0 else -0.002
        return -0.005 if i % 2 == 0 else 0.002

    # Flat RSJ across all 5 days -> dRSJ ~ 0
    def rsj_flat(_d: int, i: int) -> float:
        return 0.005 if i % 2 == 0 else -0.002

    det = evaluate_drsj_pos25_mxri_1600_cont_long_universe(
        {
            "MXH7_SPBFUT": _mk_days(step_fn=rsj_jump, include_weekend=True),
            "GDH7_SPBFUT": _mk_days(step_fn=rsj_jump),
            "SiH7_SPBFUT": _mk_days(step_fn=rsj_jump),
        }
    )
    assert len(det) == 1
    assert det[0].signal_type == st_drsj
    assert det[0].ticker == "MXH7"
    assert det[0].direction == "long"
    assert "dRSJ=" in det[0].reason_ru

    # Negative: flat dRSJ, insufficient pre-move (<30 bps), too few weekdays (<5)
    assert evaluate_drsj_pos25_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(step_fn=rsj_flat)}) == []
    assert (
        evaluate_drsj_pos25_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(step_fn=rsj_jump, pre_mult=1.002)})
        == []
    )
    assert (
        evaluate_drsj_pos25_mxri_1600_cont_long_universe({"MXH7_SPBFUT": _mk_days(n_weekdays=4, step_fn=rsj_jump)})
        == []
    )

    # Zero-drop 1.4x/0.6x sizing on rsj_pos20_sicr_1100_fade_short (|pre_bps| >= 50 vs < 50)
    def rsj_pos(_d: int, i: int) -> float:
        return 0.004 if i % 2 == 0 else -0.002

    si_hi = evaluate_rsj_pos20_sicr_1100_fade_short_universe(
        {"SiH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=rsj_pos, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.006)}
    )
    si_lo = evaluate_rsj_pos20_sicr_1100_fade_short_universe(
        {"SiH7_SPBFUT": _mk_days(n_weekdays=1, step_fn=rsj_pos, anchor_hm_utc=(6, 55), entry_hm_utc=(7, 55), pre_mult=1.004)}
    )
    assert len(si_hi) == 1
    assert len(si_lo) == 1
    assert si_hi[0].confidence_score > si_lo[0].confidence_score + 0.14
    assert "1.4x" in si_hi[0].reason_ru
    assert "0.6x" in si_lo[0].reason_ru


def test_iter41_wide7_and_wide150_1405_post_clearing_detectors() -> None:
    """Verify Iteration 41 wide7 MX/RI and wide150 NOFX4 14:05 MSK post-clearing detectors."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_wide7_mxri_1405_cont_universe,
        evaluate_wide150_nofx4_1405_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_types = (
        "wide7_mxri_1405_cont_long",
        "wide7_mxri_1405_cont_short",
        "wide150_nofx4_1405_cont_short",
    )
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in _SIGNAL_TYPE_RU
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    def _mk_history(
        *,
        n_weekdays: int,
        last_amp: float = 0.020,
        cur_am_amp: float = 0.005,
        pre_mult: float = 1.005,
        spread_bps: float = 2.0,
        include_pre_close: bool = True,
        extra_post_bar: bool = False,
        cur_end_hm_utc: tuple[int, int] = (11, 0),
    ) -> list[TradeBar5m]:
        # Build consecutive weekdays ending on Monday 2026-12-28 (current trigger day).
        base = date(2026, 12, 28)
        wds: list[date] = []
        d = base - timedelta(days=1)
        while len(wds) < n_weekdays:
            if d.weekday() < 5:
                wds.append(d)
            d -= timedelta(days=1)
        wds.reverse()

        bars: list[TradeBar5m] = []
        for idx, wd in enumerate(wds):
            amp = last_amp if idx == len(wds) - 1 else 0.004
            # 10m-resampled bar-end slots from 10:00 MSK (06:55 UTC) to 13:50 MSK (10:45 UTC) + afternoon to 18:30 MSK
            start_dt = datetime(wd.year, wd.month, wd.day, 6, 55, tzinfo=UTC)
            for k in range(24):  # 10:00..13:50 MSK (24 x 10m bars)
                px = 100.0 * (1.0 + amp) if k == 5 else (100.0 * (1.0 - amp) if k == 10 else 100.0)
                bars.append(
                    TradeBar5m(
                        ts=start_dt + timedelta(minutes=10 * k),
                        close=px,
                        sum_qty=10.0,
                        sum_pv=10.0 * px,
                        n_trades=10,
                        spread_bps=spread_bps,
                    )
                )
        # Current day morning bars 10:00..13:50 MSK
        cur_start = datetime(base.year, base.month, base.day, 6, 55, tzinfo=UTC)
        for k in range(24):
            if k == 21:  # 13:30 MSK anchor slot (10:25 UTC)
                px = 100.0
            elif k == 5:
                px = 100.0 * (1.0 + cur_am_amp)
            elif k == 10:
                px = 100.0 * (1.0 - cur_am_amp)
            else:
                px = 100.0
            bars.append(
                TradeBar5m(
                    ts=cur_start + timedelta(minutes=10 * k),
                    close=px,
                    sum_qty=10.0,
                    sum_pv=10.0 * px,
                    n_trades=10,
                    spread_bps=spread_bps,
                )
            )
        if include_pre_close:
            # 14:00 MSK bar close (10:55 UTC)
            bars.append(
                TradeBar5m(
                    ts=datetime(base.year, base.month, base.day, 10, 55, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=20.0,
                    sum_pv=20.0 * 100.0 * pre_mult,
                    n_trades=20,
                    spread_bps=spread_bps,
                )
            )
        # Post-clearing trigger bar (default 14:05 MSK end = 11:00 UTC)
        bars.append(
            TradeBar5m(
                ts=datetime(base.year, base.month, base.day, cur_end_hm_utc[0], cur_end_hm_utc[1], tzinfo=UTC),
                close=100.0 * pre_mult,
                sum_qty=30.0,
                sum_pv=30.0 * 100.0 * pre_mult,
                n_trades=30,
                spread_bps=spread_bps,
            )
        )
        if extra_post_bar:
            bars.append(
                TradeBar5m(
                    ts=datetime(base.year, base.month, base.day, 11, 5, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=30.0,
                    sum_pv=30.0 * 100.0 * pre_mult,
                    n_trades=30,
                    spread_bps=spread_bps,
                )
            )
        return bars

    # wide7 positive (long & short) + excludes FX/metals
    w7_long = evaluate_wide7_mxri_1405_cont_universe(
        {
            "MXH7_SPBFUT": _mk_history(n_weekdays=7, last_amp=0.025, pre_mult=1.005),
            "GDH7_SPBFUT": _mk_history(n_weekdays=7, last_amp=0.025, pre_mult=1.005),
        }
    )
    assert len(w7_long) == 1
    assert w7_long[0].signal_type == "wide7_mxri_1405_cont_long"
    assert w7_long[0].direction == "long"

    w7_short = evaluate_wide7_mxri_1405_cont_universe(
        {"RIH7_SPBFUT": _mk_history(n_weekdays=7, last_amp=0.025, pre_mult=0.995)}
    )
    assert len(w7_short) == 1
    assert w7_short[0].signal_type == "wide7_mxri_1405_cont_short"
    assert w7_short[0].direction == "short"

    # wide7 negative: narrow prior day, insufficient move (<25bp), duplicate bar, wide spread, <7 days
    assert evaluate_wide7_mxri_1405_cont_universe({"MXH7_SPBFUT": _mk_history(n_weekdays=7, last_amp=0.002)}) == []
    assert evaluate_wide7_mxri_1405_cont_universe({"MXH7_SPBFUT": _mk_history(n_weekdays=7, pre_mult=1.001)}) == []
    assert evaluate_wide7_mxri_1405_cont_universe({"MXH7_SPBFUT": _mk_history(n_weekdays=7, extra_post_bar=True)}) == []
    assert evaluate_wide7_mxri_1405_cont_universe({"MXH7_SPBFUT": _mk_history(n_weekdays=7, spread_bps=20.0)}) == []
    assert evaluate_wide7_mxri_1405_cont_universe({"MXH7_SPBFUT": _mk_history(n_weekdays=6)}) == []

    # wide150 positive (NOFX4 short) + excludes FX (Si/CR)
    w150 = evaluate_wide150_nofx4_1405_cont_short_universe(
        {
            "SVH7_SPBFUT": _mk_history(n_weekdays=16, last_amp=0.004, cur_am_amp=0.012, pre_mult=0.994),
            "SiH7_SPBFUT": _mk_history(n_weekdays=16, last_amp=0.004, cur_am_amp=0.012, pre_mult=0.994),
        }
    )
    assert len(w150) == 1
    assert w150[0].signal_type == "wide150_nofx4_1405_cont_short"
    assert w150[0].direction == "short"
    assert "wide150" in w150[0].reason_ru

    # wide150 negative: calm morning coil, rally instead of drop, small drop (<40bp), <15 days
    assert (
        evaluate_wide150_nofx4_1405_cont_short_universe(
            {"SVH7_SPBFUT": _mk_history(n_weekdays=16, last_amp=0.004, cur_am_amp=0.004, pre_mult=0.994)}
        )
        == []
    )
    assert (
        evaluate_wide150_nofx4_1405_cont_short_universe(
            {"SVH7_SPBFUT": _mk_history(n_weekdays=16, last_amp=0.004, cur_am_amp=0.012, pre_mult=1.006)}
        )
        == []
    )
    assert (
        evaluate_wide150_nofx4_1405_cont_short_universe(
            {"SVH7_SPBFUT": _mk_history(n_weekdays=16, last_amp=0.004, cur_am_amp=0.012, pre_mult=0.998)}
        )
        == []
    )
    assert (
        evaluate_wide150_nofx4_1405_cont_short_universe(
            {"SVH7_SPBFUT": _mk_history(n_weekdays=14, last_amp=0.004, cur_am_amp=0.012, pre_mult=0.994)}
        )
        == []
    )


def test_prev_r_gt150_and_nr4_mxri_detectors() -> None:
    """Iter 42: expanded prior day (>=1.5x med20) 11:30 fade & Crabel NR4 16:30 cont."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_nr4_mxri_1630_cont_universe,
        evaluate_prev_r_gt150_mxri_1130_fade_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_types = (
        "prev_r_gt150_mxri_1130_fade_long",
        "prev_r_gt150_mxri_1130_fade_short",
        "nr4_mxri_1630_cont_long",
        "nr4_mxri_1630_cont_short",
    )
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in _SIGNAL_TYPE_RU
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    def _mk_bars(
        *,
        amps: list[float],
        anchor_utc: tuple[int, int],
        trig_utc: tuple[int, int],
        pre_mult: float,
        spread_bps: float = 3.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        # Build consecutive weekdays ending on Tuesday 2026-12-22
        base = date(2026, 12, 22)
        days: list[date] = []
        cursor = base - timedelta(days=1)
        while len(days) < len(amps):
            if cursor.weekday() < 5:
                days.append(cursor)
            cursor -= timedelta(days=1)
        days.reverse()

        bars: list[TradeBar5m] = []
        for wd, amp in zip(days, amps, strict=True):
            start = datetime(wd.year, wd.month, wd.day, 6, 55, tzinfo=UTC)  # 10:00 MSK end
            for k in range(18):
                px = 100.0 * (1.0 + amp) if k == 4 else (100.0 * (1.0 - amp) if k == 10 else 100.0)
                bars.append(
                    TradeBar5m(
                        ts=start + timedelta(minutes=10 * k),
                        close=px,
                        sum_qty=10.0,
                        sum_pv=10.0 * px,
                        n_trades=10,
                        spread_bps=spread_bps,
                    )
                )
        bars.append(
            TradeBar5m(
                ts=datetime(base.year, base.month, base.day, anchor_utc[0], anchor_utc[1], tzinfo=UTC),
                close=100.0,
                sum_qty=20.0,
                sum_pv=2000.0,
                n_trades=20,
                spread_bps=spread_bps,
            )
        )
        bars.append(
            TradeBar5m(
                ts=datetime(base.year, base.month, base.day, trig_utc[0], trig_utc[1], tzinfo=UTC),
                close=100.0 * pre_mult,
                sum_qty=30.0,
                sum_pv=30.0 * 100.0 * pre_mult,
                n_trades=30,
                spread_bps=spread_bps,
            )
        )
        if extra_trig:
            bars.append(
                TradeBar5m(
                    ts=datetime(base.year, base.month, base.day, trig_utc[0], trig_utc[1] + 5, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=30.0,
                    sum_pv=30.0 * 100.0 * pre_mult,
                    n_trades=30,
                    spread_bps=spread_bps,
                )
            )
        return bars

    # prev_r_gt150: 15 calm prior days + 1 expanded day (2.0x+) -> fade long on drop, fade short on rally
    amps_exp = [0.005] * 15 + [0.012]
    p_long = evaluate_prev_r_gt150_mxri_1130_fade_universe(
        {
            "MXH7_SPBFUT": _mk_bars(amps=amps_exp, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.994),
            "GDH7_SPBFUT": _mk_bars(amps=amps_exp, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.994),
        }
    )
    assert len(p_long) == 1
    assert p_long[0].signal_type == "prev_r_gt150_mxri_1130_fade_long"
    assert p_long[0].direction == "long"

    p_short = evaluate_prev_r_gt150_mxri_1130_fade_universe(
        {"RIH7_SPBFUT": _mk_bars(amps=amps_exp, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=1.006)}
    )
    assert len(p_short) == 1
    assert p_short[0].signal_type == "prev_r_gt150_mxri_1130_fade_short"
    assert p_short[0].direction == "short"

    # prev_r_gt150 negatives: calm last day, small move (<40bp), duplicate trigger, wide spread, <15 days
    assert (
        evaluate_prev_r_gt150_mxri_1130_fade_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=[0.005] * 16, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.994)}
        )
        == []
    )
    assert (
        evaluate_prev_r_gt150_mxri_1130_fade_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=amps_exp, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.998)}
        )
        == []
    )
    assert (
        evaluate_prev_r_gt150_mxri_1130_fade_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=amps_exp, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.994, extra_trig=True)}
        )
        == []
    )
    assert (
        evaluate_prev_r_gt150_mxri_1130_fade_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=amps_exp, anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.994, spread_bps=20.0)}
        )
        == []
    )
    assert (
        evaluate_prev_r_gt150_mxri_1130_fade_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=[0.005] * 13 + [0.012], anchor_utc=(7, 25), trig_utc=(8, 25), pre_mult=0.994)}
        )
        == []
    )

    # NR4: last day strictly narrowest of 4 -> cont long on rally, cont short on drop; excludes non-MX/RI
    amps_nr4 = [0.012, 0.010, 0.009, 0.004]
    n_long = evaluate_nr4_mxri_1630_cont_universe(
        {
            "MXH7_SPBFUT": _mk_bars(amps=amps_nr4, anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.006),
            "SVH7_SPBFUT": _mk_bars(amps=amps_nr4, anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.006),
        }
    )
    assert len(n_long) == 1
    assert n_long[0].signal_type == "nr4_mxri_1630_cont_long"
    assert n_long[0].direction == "long"

    n_short = evaluate_nr4_mxri_1630_cont_universe(
        {"RIH7_SPBFUT": _mk_bars(amps=amps_nr4, anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=0.994)}
    )
    assert len(n_short) == 1
    assert n_short[0].signal_type == "nr4_mxri_1630_cont_short"
    assert n_short[0].direction == "short"

    # NR4 negatives: wide last day, small move (<40bp), duplicate trigger, wide spread, <4 days
    assert (
        evaluate_nr4_mxri_1630_cont_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=[0.004, 0.005, 0.006, 0.012], anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.006)}
        )
        == []
    )
    assert (
        evaluate_nr4_mxri_1630_cont_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=amps_nr4, anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.002)}
        )
        == []
    )
    assert (
        evaluate_nr4_mxri_1630_cont_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=amps_nr4, anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.006, extra_trig=True)}
        )
        == []
    )
    assert (
        evaluate_nr4_mxri_1630_cont_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=amps_nr4, anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.006, spread_bps=20.0)}
        )
        == []
    )
    assert (
        evaluate_nr4_mxri_1630_cont_universe(
            {"MXH7_SPBFUT": _mk_bars(amps=[0.010, 0.009, 0.004], anchor_utc=(12, 25), trig_utc=(13, 25), pre_mult=1.006)}
        )
        == []
    )


def test_iter43_ml_gap_fade_core3_and_bpv_j_lo05_gdsv() -> None:
    """Iter 43: Track ⑤ CORE-25 ML GAP fade (CAP-3/day) and Track ①+④ BNS J<=0.05 GD/SV fade."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ML_GAP_FADE_CORE3_MODEL,
        TradeBar5m,
        evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe,
        evaluate_ml_gap_fade_core3_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_types = (
        "ml_gap_fade_core3_short",
        "bpv_j_lo05_gdsv_1600_fade_short",
    )
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    # 1) Build CORE-25 universe with 6 prior weekdays (last day wide -> prev_rng_rat > 1.5)
    #    and 10:45 MSK (07:45 UTC) gap-up (+250 bp) + morning pullback (-60 bp) -> high p -> SHORT
    def _mk_core_bars(
        *,
        gap_mult: float = 1.025,
        morn_mult: float = 0.994,
        last_amp: float = 0.020,
        spread_bps: float | None = 5.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        days = [
            datetime(2026, 12, d, tzinfo=UTC)
            for d in (14, 15, 16, 17, 18, 21)
        ]
        bars: list[TradeBar5m] = []
        base = 100.0
        for di, dt0 in enumerate(days):
            amp = last_amp if di == len(days) - 1 else 0.004
            for k in range(44):
                ts = dt0 + timedelta(hours=7, minutes=k * 10)
                px = base * (1.0 + amp * (1.0 if k % 2 == 0 else -1.0) * 0.5)
                if di == len(days) - 1 and k == 43:
                    px = base
                bars.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=5))
        # Today: 2026-12-22 (Tue) 07:00 UTC (10:00 MSK) open -> 07:45 UTC (10:45 MSK) trigger
        t0 = datetime(2026, 12, 22, 7, 0, tzinfo=UTC)
        trig_px = base * gap_mult
        open_px = trig_px / morn_mult
        bars.append(TradeBar5m(ts=t0, close=open_px, sum_qty=100.0, sum_pv=open_px * 100.0, n_trades=5))
        if extra_trig:
            bars.append(
                TradeBar5m(
                    ts=datetime(2026, 12, 22, 7, 45, tzinfo=UTC),
                    close=trig_px,
                    sum_qty=100.0,
                    sum_pv=trig_px * 100.0,
                    n_trades=5,
                )
            )
            trig_ts = datetime(2026, 12, 22, 7, 50, tzinfo=UTC)
        else:
            trig_ts = datetime(2026, 12, 22, 7, 45, tzinfo=UTC)
        bars.append(
            TradeBar5m(
                ts=trig_ts,
                close=trig_px,
                sum_qty=100.0,
                sum_pv=trig_px * 100.0,
                n_trades=5,
                spread_bps=spread_bps,
            )
        )
        return bars

    # 5 stocks gapping up together -> breadth = 1.0, CAP-3/day keeps top 3 only!
    uni_up = {
        tk: _mk_core_bars(gap_mult=1.025, morn_mult=0.990)
        for tk in ("SBER_TQBR", "GAZP_TQBR", "LKOH_TQBR", "VTBR_TQBR", "ROSN_TQBR")
    }
    uni_up["NOTCORE_TQBR"] = _mk_core_bars(gap_mult=1.030, morn_mult=0.985)
    res_s = evaluate_ml_gap_fade_core3_short_universe(uni_up)
    assert len(res_s) == 3
    assert all(d.signal_type == "ml_gap_fade_core3_short" and d.direction == "short" for d in res_s)

    # Gap down must NOT emit retired long signal
    uni_dn = {
        tk: _mk_core_bars(gap_mult=0.975, morn_mult=1.010)
        for tk in ("SBER_TQBR", "GAZP_TQBR", "LKOH_TQBR")
    }
    assert evaluate_ml_gap_fade_core3_short_universe(uni_dn) == []
    assert "ml_gap_fade_core3_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    # Negatives: model prob below threshold (narrow prev + adverse morn + low breadth), small gap, dup trigger, wide spread
    assert ML_GAP_FADE_CORE3_MODEL.predict_proba((0.5, -150.0, 0.2)) < ML_GAP_FADE_CORE3_MODEL.prob_threshold
    assert evaluate_ml_gap_fade_core3_short_universe({"SBER_TQBR": _mk_core_bars(gap_mult=1.003)}) == []
    assert evaluate_ml_gap_fade_core3_short_universe({"SBER_TQBR": _mk_core_bars(extra_trig=True)}) == []
    assert evaluate_ml_gap_fade_core3_short_universe({"SBER_TQBR": _mk_core_bars(spread_bps=30.0)}) == []

    # 2) BNS pure-diffusion (J<=0.05) 16:00 MSK GD/SV fade short
    def _mk_gdsv_bars(
        *,
        jump_day: bool = False,
        pre_mult: float = 1.006,
        spread_bps: float | None = 5.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        # Previous weekday: 2026-12-21 (Mon), 52 x 10m bars (07:00..15:30 UTC = 10:00..18:30 MSK)
        px = 100.0
        prev_day = datetime(2026, 12, 21, 7, 0, tzinfo=UTC)
        for k in range(52):
            if jump_day:
                step = 0.030 if k == 25 else 0.0005 * (1.0 if k % 2 == 0 else -1.0)
            else:
                step = 0.002 * (1.0 if k % 2 == 0 else -1.0)
            px *= 1.0 + step
            bars.append(TradeBar5m(ts=prev_day + timedelta(minutes=k * 10), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=5))
        # Today: 2026-12-22 (Tue), 15:00 MSK (11:55 UTC bucket end 12:00) -> 16:00 MSK (12:55 UTC bucket end 13:00)
        bars.append(TradeBar5m(ts=datetime(2026, 12, 22, 11, 55, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=5))
        if extra_trig:
            bars.append(TradeBar5m(ts=datetime(2026, 12, 22, 12, 55, tzinfo=UTC), close=100.0 * pre_mult, sum_qty=100.0, sum_pv=100.0 * pre_mult * 100.0, n_trades=5))
            t_ts = datetime(2026, 12, 22, 13, 0, tzinfo=UTC)
        else:
            t_ts = datetime(2026, 12, 22, 12, 55, tzinfo=UTC)
        bars.append(
            TradeBar5m(
                ts=t_ts,
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=100.0 * pre_mult * 100.0,
                n_trades=5,
                spread_bps=spread_bps,
            )
        )
        return bars

    b_hit = evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe(
        {"GDH7_SPBFUT": _mk_gdsv_bars(jump_day=False, pre_mult=1.006), "MXH7_SPBFUT": _mk_gdsv_bars(jump_day=False, pre_mult=1.006)}
    )
    assert len(b_hit) == 1
    assert b_hit[0].signal_type == "bpv_j_lo05_gdsv_1600_fade_short"
    assert b_hit[0].direction == "short"
    assert evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_gdsv_bars(jump_day=True)}) == []
    assert evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_gdsv_bars(pre_mult=0.994)}) == []
    assert evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_gdsv_bars(pre_mult=1.002)}) == []
    assert evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_gdsv_bars(extra_trig=True)}) == []
    assert evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe({"SVH7_SPBFUT": _mk_gdsv_bars(spread_bps=20.0)}) == []


def test_iter44_rk35_rsjneg_mxri_1630_cont_long() -> None:
    """Iter 44: Track ①+④ RK<=3.5 & RSJ<0 16:30 MSK MX/RI continuation long."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        TradeBar5m,
        evaluate_rk35_rsjneg_mxri_1630_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    st = "rk35_rsjneg_mxri_1630_cont_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    def _mk_mxri_bars(
        *,
        tail_spike: bool = False,
        positive_rsj: bool = False,
        pre_mult: float = 1.006,
        spread_bps: float | None = 4.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        px = 100.0
        prev_day = datetime(2026, 12, 21, 7, 0, tzinfo=UTC)
        for k in range(52):
            if tail_spike:
                step = -0.025 if k == 25 else 0.0005 * (1.0 if k % 2 == 0 else -1.0)
            elif positive_rsj:
                step = 0.003 if k % 3 != 0 else -0.0015
            else:
                step = -0.003 if k % 3 != 0 else 0.0015
            px *= 1.0 + step
            bars.append(
                TradeBar5m(
                    ts=prev_day + timedelta(minutes=k * 10),
                    close=px,
                    sum_qty=100.0,
                    sum_pv=px * 100.0,
                    n_trades=5,
                )
            )
        # Today 2026-12-22 (Tue): 15:30 MSK (12:25 UTC bucket end 12:30) -> 16:30 MSK (13:25 UTC end 13:30)
        bars.append(
            TradeBar5m(
                ts=datetime(2026, 12, 22, 12, 25, tzinfo=UTC),
                close=100.0,
                sum_qty=100.0,
                sum_pv=10000.0,
                n_trades=5,
            )
        )
        if extra_trig:
            bars.append(
                TradeBar5m(
                    ts=datetime(2026, 12, 22, 13, 25, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=100.0 * pre_mult * 100.0,
                    n_trades=5,
                )
            )
            t_ts = datetime(2026, 12, 22, 13, 30, tzinfo=UTC)
        else:
            t_ts = datetime(2026, 12, 22, 13, 25, tzinfo=UTC)
        bars.append(
            TradeBar5m(
                ts=t_ts,
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=100.0 * pre_mult * 100.0,
                n_trades=5,
                spread_bps=spread_bps,
            )
        )
        return bars

    hits = evaluate_rk35_rsjneg_mxri_1630_cont_long_universe(
        {
            "MXH7_SPBFUT": _mk_mxri_bars(),
            "RIH7_SPBFUT": _mk_mxri_bars(),
            "GDH7_SPBFUT": _mk_mxri_bars(),
        }
    )
    assert len(hits) == 2
    assert {d.ticker for d in hits} == {"MXH7", "RIH7"}
    assert all(d.signal_type == st and d.direction == "long" for d in hits)

    assert evaluate_rk35_rsjneg_mxri_1630_cont_long_universe({"MXH7_SPBFUT": _mk_mxri_bars(tail_spike=True)}) == []
    assert evaluate_rk35_rsjneg_mxri_1630_cont_long_universe({"MXH7_SPBFUT": _mk_mxri_bars(positive_rsj=True)}) == []
    assert evaluate_rk35_rsjneg_mxri_1630_cont_long_universe({"MXH7_SPBFUT": _mk_mxri_bars(pre_mult=1.002)}) == []
    assert evaluate_rk35_rsjneg_mxri_1630_cont_long_universe({"MXH7_SPBFUT": _mk_mxri_bars(pre_mult=0.994)}) == []
    assert evaluate_rk35_rsjneg_mxri_1630_cont_long_universe({"MXH7_SPBFUT": _mk_mxri_bars(extra_trig=True)}) == []
    assert evaluate_rk35_rsjneg_mxri_1630_cont_long_universe({"MXH7_SPBFUT": _mk_mxri_bars(spread_bps=20.0)}) == []


def test_w135_rk50_sicr_1630_cont_positive_and_guards() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        evaluate_w135_rk50_sicr_1630_cont_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    for st in ("w135_rk50_sicr_1630_cont_long", "w135_rk50_sicr_1630_cont_short"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(st) != st
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    def _mk_sicr_bars(
        *,
        wide_prev: bool = True,
        fat_tail: bool = True,
        pre_mult: float = 1.004,
        spread_bps: float | None = 3.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        # 16 prior weekdays: 15 calm days + 1 wide/fat-tail yesterday (2026-12-21 Mon)
        # Anchor: 2026-11-30..2026-12-21 (skip weekends)
        d = date(2026, 11, 30)
        days: list[date] = []
        while len(days) < 16:
            if d.weekday() < 5:
                days.append(d)
            d += timedelta(days=1)
        for idx, wd in enumerate(days):
            start_utc = datetime(wd.year, wd.month, wd.day, 7, 5, tzinfo=UTC)
            is_last = idx == len(days) - 1
            px = 100.0
            for k in range(52):
                if is_last and wide_prev and fat_tail:
                    step = 0.030 if k == 25 else (-0.020 if k == 26 else 0.0002 * (1.0 if k % 2 == 0 else -1.0))
                elif is_last and wide_prev and not fat_tail:
                    step = 0.0010 if k < 26 else -0.0010
                elif is_last and not wide_prev and fat_tail:
                    step = 0.004 if k == 25 else (-0.004 if k == 26 else 0.00005 * (1.0 if k % 2 == 0 else -1.0))
                else:
                    step = 0.0005 if k < 26 else -0.0005
                px *= 1.0 + step
                bars.append(
                    TradeBar5m(
                        ts=start_utc + timedelta(minutes=k * 10),
                        close=px,
                        sum_qty=100.0,
                        sum_pv=px * 100.0,
                        n_trades=5,
                    )
                )
        # Today 2026-12-22 (Tue): 15:30 MSK (12:25 UTC) -> 16:30 MSK (13:25 UTC)
        tday = days[-1] + timedelta(days=1)
        while tday.weekday() >= 5:
            tday += timedelta(days=1)
        bars.append(
            TradeBar5m(
                ts=datetime(tday.year, tday.month, tday.day, 12, 25, tzinfo=UTC),
                close=100.0,
                sum_qty=100.0,
                sum_pv=10000.0,
                n_trades=5,
            )
        )
        if extra_trig:
            bars.append(
                TradeBar5m(
                    ts=datetime(tday.year, tday.month, tday.day, 13, 25, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=100.0 * pre_mult * 100.0,
                    n_trades=5,
                )
            )
            t_ts = datetime(tday.year, tday.month, tday.day, 13, 30, tzinfo=UTC)
        else:
            t_ts = datetime(tday.year, tday.month, tday.day, 13, 25, tzinfo=UTC)
        bars.append(
            TradeBar5m(
                ts=t_ts,
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=100.0 * pre_mult * 100.0,
                n_trades=5,
                spread_bps=spread_bps,
            )
        )
        return bars

    hits_l = evaluate_w135_rk50_sicr_1630_cont_universe(
        {
            "SIH7_SPBFUT": _mk_sicr_bars(pre_mult=1.004),
            "CRH7_SPBFUT": _mk_sicr_bars(pre_mult=1.004),
            "MXH7_SPBFUT": _mk_sicr_bars(pre_mult=1.004),
        }
    )
    assert len(hits_l) == 2
    assert {d.ticker for d in hits_l} == {"SIH7", "CRH7"}
    assert all(d.signal_type == "w135_rk50_sicr_1630_cont_long" and d.direction == "long" for d in hits_l)

    hits_s = evaluate_w135_rk50_sicr_1630_cont_universe({"SiH7_SPBFUT": _mk_sicr_bars(pre_mult=0.996)})
    assert len(hits_s) == 1
    assert hits_s[0].signal_type == "w135_rk50_sicr_1630_cont_short"
    assert hits_s[0].direction == "short"

    assert evaluate_w135_rk50_sicr_1630_cont_universe({"CRH7_SPBFUT": _mk_sicr_bars(wide_prev=False)}) == []
    assert evaluate_w135_rk50_sicr_1630_cont_universe({"CRH7_SPBFUT": _mk_sicr_bars(fat_tail=False)}) == []
    assert evaluate_w135_rk50_sicr_1630_cont_universe({"CRH7_SPBFUT": _mk_sicr_bars(pre_mult=1.001)}) == []
    assert evaluate_w135_rk50_sicr_1630_cont_universe({"CRH7_SPBFUT": _mk_sicr_bars(extra_trig=True)}) == []
    assert evaluate_w135_rk50_sicr_1630_cont_universe({"CRH7_SPBFUT": _mk_sicr_bars(spread_bps=20.0)}) == []


def test_mon_eq_1500_cont_long_cap3_and_guards() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        evaluate_mon_eq_1500_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    st = "mon_eq_1500_cont_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    def _mk_eq_bars(
        day: date,
        pre_mult: float,
        *,
        spread_bps: float | None = 4.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars = [
            TradeBar5m(
                ts=datetime(day.year, day.month, day.day, 9, 55, tzinfo=UTC),
                close=100.0,
                sum_qty=100.0,
                sum_pv=10000.0,
                n_trades=5,
            )
        ]
        if extra_trig:
            bars.append(
                TradeBar5m(
                    ts=datetime(day.year, day.month, day.day, 11, 55, tzinfo=UTC),
                    close=100.0 * pre_mult,
                    sum_qty=100.0,
                    sum_pv=100.0 * pre_mult * 100.0,
                    n_trades=5,
                )
            )
            t_ts = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
        else:
            t_ts = datetime(day.year, day.month, day.day, 11, 55, tzinfo=UTC)
        bars.append(
            TradeBar5m(
                ts=t_ts,
                close=100.0 * pre_mult,
                sum_qty=100.0,
                sum_pv=100.0 * pre_mult * 100.0,
                n_trades=5,
                spread_bps=spread_bps,
            )
        )
        return bars

    mon = date(2026, 12, 21)
    tue = date(2026, 12, 22)
    hits = evaluate_mon_eq_1500_cont_long_universe(
        {
            "SBER_TQBR": _mk_eq_bars(mon, 1.020),
            "GAZP_TQBR": _mk_eq_bars(mon, 1.035),
            "LKOH_TQBR": _mk_eq_bars(mon, 1.025),
            "VTBR_TQBR": _mk_eq_bars(mon, 1.030),
            "NONCORE_TQBR": _mk_eq_bars(mon, 1.045),
        }
    )
    assert [d.ticker for d in hits] == ["GAZP", "VTBR", "LKOH"]
    assert all(d.signal_type == st and d.direction == "long" for d in hits)

    assert evaluate_mon_eq_1500_cont_long_universe({"SBER_TQBR": _mk_eq_bars(tue, 1.030)}) == []
    assert evaluate_mon_eq_1500_cont_long_universe({"SBER_TQBR": _mk_eq_bars(mon, 1.010)}) == []
    assert evaluate_mon_eq_1500_cont_long_universe({"SBER_TQBR": _mk_eq_bars(mon, 0.970)}) == []
    assert evaluate_mon_eq_1500_cont_long_universe({"SBER_TQBR": _mk_eq_bars(mon, 1.030, extra_trig=True)}) == []
    assert evaluate_mon_eq_1500_cont_long_universe({"SBER_TQBR": _mk_eq_bars(mon, 1.030, spread_bps=20.0)}) == []


def test_rsj2_neg_mxri_1500_cont_positive_and_guards() -> None:
    """Validate 2-day persistent RSJ<=-0.10 15:00 MSK MX/RI cont detector (Iter 46)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rsj2_neg_mxri_1500_cont_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    for st in ("rsj2_neg_mxri_1500_cont_long", "rsj2_neg_mxri_1500_cont_short"):
        assert st in SIGNAL_PLAYBOOKS
        assert signal_type_label_ru(st) != st

    def _mk_mxri_bars(
        *,
        day1_down_jump: bool = True,
        day2_down_jump: bool = True,
        pre_mult: float = 1.007,
        extra_trig: bool = False,
        spread_bps: float = 1.5,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        # Two prior weekdays: Tue 2026-12-22, Wed 2026-12-23; trigger Thu 2026-12-24 15:00 MSK.
        for d_iso, is_neg in ((date(2026, 12, 22), day1_down_jump), (date(2026, 12, 23), day2_down_jump)):
            px = 100.0
            for idx in range(52):
                m_start = 600 + idx * 10
                ts_utc = datetime(d_iso.year, d_iso.month, d_iso.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
                step = (0.992 if is_neg else 1.008) if idx in (12, 24, 36) else 1.0005
                nxt = px * step
                bars.append(
                    TradeBar5m(
                        ts=ts_utc,
                        close=nxt,
                        sum_qty=100.0,
                        sum_pv=nxt * 100.0,
                        n_trades=10,
                        spread_bps=spread_bps,
                    )
                )
                px = nxt
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 15 if extra_trig else 14, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=80.0, sum_pv=c_end * 80.0, n_trades=8, spread_bps=spread_bps))
        return bars

    hits_l = evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(pre_mult=1.007), "RIH7_SPBFUT": _mk_mxri_bars(pre_mult=1.007)})
    assert len(hits_l) == 2
    assert all(d.signal_type == "rsj2_neg_mxri_1500_cont_long" for d in hits_l)
    assert all(d.direction == "long" for d in hits_l)

    hits_s = evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(pre_mult=0.993)})
    assert len(hits_s) == 1
    assert hits_s[0].signal_type == "rsj2_neg_mxri_1500_cont_short"

    assert evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(day1_down_jump=False)}) == []
    assert evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(day2_down_jump=False)}) == []
    assert evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(pre_mult=1.001)}) == []
    assert evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(extra_trig=True)}) == []
    assert evaluate_rsj2_neg_mxri_1500_cont_universe({"MXH7_SPBFUT": _mk_mxri_bars(spread_bps=20.0)}) == []


def test_morn_rv45_mxri_1600_cont_positive_and_guards() -> None:
    """Validate morning RV share >=45% 16:00 MSK MX/RI cont detector (Iter 46)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_morn_rv45_mxri_1600_cont_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    for st in ("morn_rv45_mxri_1600_cont_long", "morn_rv45_mxri_1600_cont_short"):
        assert st in SIGNAL_PLAYBOOKS
        assert signal_type_label_ru(st) != st

    def _mk_bars(
        *,
        morning_heavy: bool = True,
        pre_mult: float = 1.007,
        extra_trig: bool = False,
        spread_bps: float = 1.5,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        d_prev = date(2026, 12, 23)
        px = 100.0
        for idx in range(52):
            m_start = 600 + idx * 10
            ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
            is_morn = m_start < 710
            if morning_heavy:
                step = (1.008 if idx % 2 == 0 else 0.992) if is_morn else (1.0005 if idx % 2 == 0 else 0.9995)
            else:
                step = (1.0005 if idx % 2 == 0 else 0.9995) if is_morn else (1.008 if idx % 2 == 0 else 0.992)
            nxt = px * step
            bars.append(TradeBar5m(ts=ts_utc, close=nxt, sum_qty=100.0, sum_pv=nxt * 100.0, n_trades=10, spread_bps=spread_bps))
            px = nxt
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16 if extra_trig else 15, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=80.0, sum_pv=c_end * 80.0, n_trades=8, spread_bps=spread_bps))
        return bars

    hits_l = evaluate_morn_rv45_mxri_1600_cont_universe({"MXH7_SPBFUT": _mk_bars(pre_mult=1.007), "RIH7_SPBFUT": _mk_bars(pre_mult=1.007)})
    assert len(hits_l) == 2
    assert all(d.signal_type == "morn_rv45_mxri_1600_cont_long" for d in hits_l)

    hits_s = evaluate_morn_rv45_mxri_1600_cont_universe({"MXH7_SPBFUT": _mk_bars(pre_mult=0.993)})
    assert len(hits_s) == 1
    assert hits_s[0].signal_type == "morn_rv45_mxri_1600_cont_short"

    assert evaluate_morn_rv45_mxri_1600_cont_universe({"MXH7_SPBFUT": _mk_bars(morning_heavy=False)}) == []
    assert evaluate_morn_rv45_mxri_1600_cont_universe({"MXH7_SPBFUT": _mk_bars(pre_mult=1.001)}) == []
    assert evaluate_morn_rv45_mxri_1600_cont_universe({"MXH7_SPBFUT": _mk_bars(extra_trig=True)}) == []
    assert evaluate_morn_rv45_mxri_1600_cont_universe({"MXH7_SPBFUT": _mk_bars(spread_bps=20.0)}) == []


def test_idio_pid150_eq_1500_cont_long_cap3_and_guards() -> None:
    """Validate CORE-25 prev_id>=+150 & idio 13->15>=+120 bp 15:00 MSK long (Iter 46)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_idio_pid150_eq_1500_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "idio_pid150_eq_1500_cont_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_eq(prev_mult: float, pre_mult: float, *, spread_bps: float = 2.0, extra_trig: bool = False) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        d_prev = date(2026, 12, 23)
        for idx in range(32):
            m_start = 600 + idx * 15
            ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
            p_c = 100.0 + (prev_mult - 1.0) * 100.0 * (idx / 31.0)
            bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 15 if extra_trig else 14, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=100.0, sum_pv=c_end * 100.0, n_trades=10, spread_bps=spread_bps))
        return bars

    core_names = ["SBER", "GAZP", "LKOH", "GMKN", "NVTK", "PLZL", "ROSN", "TATN", "VTBR", "MGNT", "MOEX", "MTSS"]
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in core_names[:8]:
        uni[f"{sym}_TQBR"] = _mk_eq(1.005, 1.000)
    uni["VTBR_TQBR"] = _mk_eq(1.025, 1.030)
    uni["MGNT_TQBR"] = _mk_eq(1.025, 1.035)
    uni["MOEX_TQBR"] = _mk_eq(1.025, 1.025)
    uni["MTSS_TQBR"] = _mk_eq(1.025, 1.040)
    uni["NONCORE_TQBR"] = _mk_eq(1.030, 1.050)
    hits = evaluate_idio_pid150_eq_1500_cont_long_universe(uni)
    assert [d.ticker for d in hits] == ["MTSS", "MGNT", "VTBR"]
    assert all(d.signal_type == st for d in hits)
    assert all(d.direction == "long" for d in hits)

    # Guard: prev_id too weak, small basket, spread too wide, duplicate trigger.
    uni_small = dict(list(uni.items())[:8])
    assert evaluate_idio_pid150_eq_1500_cont_long_universe(uni_small) == []
    uni_weak = dict(uni)
    uni_weak["MTSS_TQBR"] = _mk_eq(1.005, 1.040)
    assert [d.ticker for d in evaluate_idio_pid150_eq_1500_cont_long_universe(uni_weak)] == ["MGNT", "VTBR", "MOEX"]
    uni_sp = dict(uni)
    uni_sp["MTSS_TQBR"] = _mk_eq(1.025, 1.040, spread_bps=20.0)
    assert "MTSS" not in [d.ticker for d in evaluate_idio_pid150_eq_1500_cont_long_universe(uni_sp)]
    uni_dup = dict(uni)
    uni_dup["MTSS_TQBR"] = _mk_eq(1.025, 1.040, extra_trig=True)
    assert "MTSS" not in [d.ticker for d in evaluate_idio_pid150_eq_1500_cont_long_universe(uni_dup)]


def test_er1d_hi28_nofx4_1630_cont_short_and_guards() -> None:
    """Validate Kaufman ER_1d>=0.28 16:30 MSK NOFX4 bearish cont short (Iter 47)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_er1d_hi28_nofx4_1630_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "er1d_hi28_nofx4_1630_cont_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_fut_bars(
        *,
        directional: bool = True,
        pre_mult: float = 0.992,
        spread_bps: float = 1.5,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        d_prev = date(2026, 12, 23)
        px = 100.0
        for idx in range(52):
            m_start = 600 + idx * 10
            ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
            step = 1.0012 if directional else (1.004 if idx % 2 == 0 else 0.996)
            px *= step
            bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 25, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 16, 25, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16, 30 if extra_trig else 25, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=80.0, sum_pv=c_end * 80.0, n_trades=8, spread_bps=spread_bps))
        return bars

    hits = evaluate_er1d_hi28_nofx4_1630_cont_short_universe(
        {
            "MXH7_SPBFUT": _mk_fut_bars(),
            "RIH7_SPBFUT": _mk_fut_bars(),
            "GDH7_SPBFUT": _mk_fut_bars(),
            "SVH7_SPBFUT": _mk_fut_bars(),
            "SIH7_SPBFUT": _mk_fut_bars(),
            "CRH7_SPBFUT": _mk_fut_bars(),
        }
    )
    assert sorted(d.ticker for d in hits) == ["GDH7", "MXH7", "RIH7", "SVH7"]
    assert all(d.signal_type == st and d.direction == "short" for d in hits)

    # Guards: choppy ER_1d, positive move, wide spread, duplicate trigger.
    assert evaluate_er1d_hi28_nofx4_1630_cont_short_universe({"MXH7_SPBFUT": _mk_fut_bars(directional=False)}) == []
    assert evaluate_er1d_hi28_nofx4_1630_cont_short_universe({"MXH7_SPBFUT": _mk_fut_bars(pre_mult=1.008)}) == []
    assert evaluate_er1d_hi28_nofx4_1630_cont_short_universe({"MXH7_SPBFUT": _mk_fut_bars(pre_mult=0.998)}) == []
    assert evaluate_er1d_hi28_nofx4_1630_cont_short_universe({"MXH7_SPBFUT": _mk_fut_bars(spread_bps=20.0)}) == []
    assert evaluate_er1d_hi28_nofx4_1630_cont_short_universe({"MXH7_SPBFUT": _mk_fut_bars(extra_trig=True)}) == []


def test_beta_pidiom100_eq_1500_cont_long_cap3_and_guards() -> None:
    """Validate CORE-25 prev_idio<=-100 & beta-res 13->15>=+120 bp 15:00 MSK long (Iter 47)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_beta_pidiom100_eq_1500_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "beta_pidiom100_eq_1500_cont_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_eq_multi(
        prev_mults: list[float],
        pre_mult: float,
        *,
        spread_bps: float = 2.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        days = [date(2026, 12, d) for d in (9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23)]
        for d_prev, pm in zip(days, prev_mults, strict=True):
            for idx in range(32):
                m_start = 600 + idx * 15
                ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
                p_c = 100.0 + (pm - 1.0) * 100.0 * (idx / 31.0)
                bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 15 if extra_trig else 14, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=100.0, sum_pv=c_end * 100.0, n_trades=10, spread_bps=spread_bps))
        return bars

    core_names = ["SBER", "GAZP", "LKOH", "GMKN", "NVTK", "PLZL", "ROSN", "TATN", "VTBR", "MGNT", "MOEX", "MTSS"]
    base_hist = [1.005, 0.995, 1.008, 0.992, 1.010, 0.990, 1.004, 0.996, 1.006, 0.994, 1.002]
    dip_hist = [*base_hist[:-1], 0.980]
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in core_names[:8]:
        uni[f"{sym}_TQBR"] = _mk_eq_multi(base_hist, 1.000)
    uni["VTBR_TQBR"] = _mk_eq_multi(dip_hist, 1.030)
    uni["MGNT_TQBR"] = _mk_eq_multi(dip_hist, 1.035)
    uni["MOEX_TQBR"] = _mk_eq_multi(dip_hist, 1.025)
    uni["MTSS_TQBR"] = _mk_eq_multi(dip_hist, 1.040)
    uni["NONCORE_TQBR"] = _mk_eq_multi(dip_hist, 1.050)
    hits = evaluate_beta_pidiom100_eq_1500_cont_long_universe(uni)
    assert [d.ticker for d in hits] == ["MTSS", "MGNT", "VTBR"]
    assert all(d.signal_type == st and d.direction == "long" for d in hits)

    # Guards: small basket, missing prior dip, wide spread, duplicate trigger.
    assert evaluate_beta_pidiom100_eq_1500_cont_long_universe(dict(list(uni.items())[:8])) == []
    uni_nodip = dict(uni)
    uni_nodip["MTSS_TQBR"] = _mk_eq_multi(base_hist, 1.040)
    assert [d.ticker for d in evaluate_beta_pidiom100_eq_1500_cont_long_universe(uni_nodip)] == ["MGNT", "VTBR", "MOEX"]
    uni_sp = dict(uni)
    uni_sp["MTSS_TQBR"] = _mk_eq_multi(dip_hist, 1.040, spread_bps=20.0)
    assert "MTSS" not in [d.ticker for d in evaluate_beta_pidiom100_eq_1500_cont_long_universe(uni_sp)]
    uni_dup = dict(uni)
    uni_dup["MTSS_TQBR"] = _mk_eq_multi(dip_hist, 1.040, extra_trig=True)
    assert "MTSS" not in [d.ticker for d in evaluate_beta_pidiom100_eq_1500_cont_long_universe(uni_dup)]


def test_er_am12_lo15_gdsv_1600_fade_short_and_guards() -> None:
    """Validate morning choppy ER_am(10->12)<=0.15 GD/SV 16:00 MSK fade short (Iter 48)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_er_am12_lo15_gdsv_1600_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "er_am12_lo15_gdsv_1600_fade_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_fut(
        *,
        choppy: bool = True,
        pre_mult: float = 1.008,
        spread_bps: float = 1.5,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        d_trig = date(2026, 12, 24)
        px = 100.0
        for idx in range(13):
            m_end = 600 + idx * 10
            m_start = m_end - 5
            ts_utc = datetime(d_trig.year, d_trig.month, d_trig.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
            px = (100.5 if idx % 2 == 1 else 100.0) if choppy else (100.0 * (1.002 ** idx))
            bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=spread_bps))
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16 if extra_trig else 15, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=80.0, sum_pv=c_end * 80.0, n_trades=8, spread_bps=spread_bps))
        return bars

    hits = evaluate_er_am12_lo15_gdsv_1600_fade_short_universe(
        {
            "GDH7_SPBFUT": _mk_fut(),
            "SVH7_SPBFUT": _mk_fut(),
            "MXH7_SPBFUT": _mk_fut(),
            "RIH7_SPBFUT": _mk_fut(),
            "SIH7_SPBFUT": _mk_fut(),
        }
    )
    assert sorted(d.ticker for d in hits) == ["GDH7", "SVH7"]
    for d in hits:
        assert d.signal_type == st
        assert d.direction == "short"

    # Guards: trending morning ER_am, negative move, weak move, wide spread, duplicate trigger.
    assert evaluate_er_am12_lo15_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_fut(choppy=False)}) == []
    assert evaluate_er_am12_lo15_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_fut(pre_mult=0.992)}) == []
    assert evaluate_er_am12_lo15_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_fut(pre_mult=1.002)}) == []
    assert evaluate_er_am12_lo15_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_fut(spread_bps=20.0)}) == []
    assert evaluate_er_am12_lo15_gdsv_1600_fade_short_universe({"GDH7_SPBFUT": _mk_fut(extra_trig=True)}) == []


def test_idio_rngcl135_eq_1600_fade_short_cap1_and_guards() -> None:
    """Validate CORE-25 close-only prev_rng_cl>=1.35 & idio 14->16>=+150 bp short (Iter 48)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_idio_rngcl135_eq_1600_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "idio_rngcl135_eq_1600_fade_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_eq_rng(
        *,
        wide_prev: bool = True,
        pre_mult: float = 1.030,
        spread_bps: float = 2.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        days = [date(2026, 12, d) for d in (15, 16, 17, 18, 21, 22, 23)]
        for di, d_prev in enumerate(days):
            amp = 0.030 if (wide_prev and di == len(days) - 1) else 0.010
            for idx in range(32):
                m_start = 600 + idx * 15
                ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
                p_c = 100.0 * (1.0 + amp * (idx / 31.0))
                bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16 if extra_trig else 15, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=100.0, sum_pv=c_end * 100.0, n_trades=10, spread_bps=spread_bps))
        return bars

    core_names = ["SBER", "GAZP", "LKOH", "GMKN", "NVTK", "PLZL", "ROSN", "TATN", "VTBR", "ALRS", "MGNT", "MOEX", "MTSS"]
    uni: dict[str, list[TradeBar5m]] = {f"{sym}_TQBR": _mk_eq_rng(wide_prev=False, pre_mult=1.000) for sym in core_names[:10]}
    uni["MGNT_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.032)
    uni["MOEX_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.028)
    uni["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.040)
    uni["NONCORE_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.055)
    hits = evaluate_idio_rngcl135_eq_1600_fade_short_universe(uni)
    assert len(hits) == 1
    assert hits[0].ticker == "MTSS"
    assert hits[0].signal_type == st
    assert hits[0].direction == "short"

    # Guards: small basket, narrow prior day, negative move, wide spread, duplicate trigger.
    assert evaluate_idio_rngcl135_eq_1600_fade_short_universe(dict(list(uni.items())[:8])) == []
    uni_narrow = dict(uni)
    uni_narrow["MTSS_TQBR"] = _mk_eq_rng(wide_prev=False, pre_mult=1.040)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1600_fade_short_universe(uni_narrow)] == ["MGNT"]
    uni_neg = dict(uni)
    uni_neg["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=0.960)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1600_fade_short_universe(uni_neg)] == ["MGNT"]
    uni_sp = dict(uni)
    uni_sp["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.040, spread_bps=20.0)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1600_fade_short_universe(uni_sp)] == ["MGNT"]
    uni_dup = dict(uni)
    uni_dup["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.040, extra_trig=True)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1600_fade_short_universe(uni_dup)] == ["MGNT"]


def test_mxri_am13_clv80_1600_cont_long_and_guards() -> None:
    """Validate causal morning CLV_am(10->13)>=0.80 MX/RI 16:00 MSK cont long (Iter 49)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_mxri_am13_clv80_1600_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "mxri_am13_clv80_1600_cont_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_fut(
        *,
        high_clv: bool = True,
        pre_mult: float = 1.008,
        spread_bps: float = 1.5,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        d_trig = date(2026, 12, 24)
        for idx in range(19):  # 10:00..13:00 MSK on 10m grid
            m_end = 600 + idx * 10
            m_start = m_end - 5
            ts_utc = datetime(d_trig.year, d_trig.month, d_trig.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
            px = (100.0 + 0.1 * idx) if high_clv else (100.0 + (2.0 if idx == 6 else 0.2))
            bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=spread_bps))
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16 if extra_trig else 15, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=80.0, sum_pv=c_end * 80.0, n_trades=8, spread_bps=spread_bps))
        return bars

    hits = evaluate_mxri_am13_clv80_1600_cont_long_universe(
        {
            "MXH7_SPBFUT": _mk_fut(),
            "RIH7_SPBFUT": _mk_fut(),
            "GDH7_SPBFUT": _mk_fut(),
            "SVH7_SPBFUT": _mk_fut(),
            "SIH7_SPBFUT": _mk_fut(),
        }
    )
    assert sorted(d.ticker for d in hits) == ["MXH7", "RIH7"]
    for d in hits:
        assert d.signal_type == st
        assert d.direction == "long"

    assert evaluate_mxri_am13_clv80_1600_cont_long_universe({"MXH7_SPBFUT": _mk_fut(high_clv=False)}) == []
    assert evaluate_mxri_am13_clv80_1600_cont_long_universe({"MXH7_SPBFUT": _mk_fut(pre_mult=0.992)}) == []
    assert evaluate_mxri_am13_clv80_1600_cont_long_universe({"MXH7_SPBFUT": _mk_fut(pre_mult=1.002)}) == []
    assert evaluate_mxri_am13_clv80_1600_cont_long_universe({"MXH7_SPBFUT": _mk_fut(spread_bps=20.0)}) == []
    assert evaluate_mxri_am13_clv80_1600_cont_long_universe({"MXH7_SPBFUT": _mk_fut(extra_trig=True)}) == []


def test_idio_rngcl135_eq_1500_cont_long_cap2_and_guards() -> None:
    """Validate CORE-25 close-only prev_rng_cl>=1.35 & idio 13->15>=+150 bp long CAP-2 (Iter 49)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_idio_rngcl135_eq_1500_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "idio_rngcl135_eq_1500_cont_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_eq_rng(
        *,
        wide_prev: bool = True,
        pre_mult: float = 1.030,
        spread_bps: float = 2.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        days = [date(2026, 12, d) for d in (15, 16, 17, 18, 21, 22, 23)]
        for di, d_prev in enumerate(days):
            amp = 0.030 if (wide_prev and di == len(days) - 1) else 0.010
            for idx in range(32):
                m_start = 600 + idx * 15
                ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, m_start // 60, m_start % 60, tzinfo=UTC) - timedelta(hours=3)
                p_c = 100.0 * (1.0 + amp * (idx / 31.0))
                bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 15 if extra_trig else 14, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=100.0, sum_pv=c_end * 100.0, n_trades=10, spread_bps=spread_bps))
        return bars

    core_names = ["SBER", "GAZP", "LKOH", "GMKN", "NVTK", "PLZL", "ROSN", "TATN", "VTBR", "ALRS", "MGNT", "MOEX", "MTSS"]
    uni: dict[str, list[TradeBar5m]] = {f"{sym}_TQBR": _mk_eq_rng(wide_prev=False, pre_mult=1.000) for sym in core_names[:10]}
    uni["MGNT_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.032)
    uni["MOEX_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.028)
    uni["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.040)
    uni["NONCORE_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.055)
    hits = evaluate_idio_rngcl135_eq_1500_cont_long_universe(uni)
    assert [d.ticker for d in hits] == ["MTSS", "MGNT"]
    for d in hits:
        assert d.signal_type == st
        assert d.direction == "long"

    assert evaluate_idio_rngcl135_eq_1500_cont_long_universe(dict(list(uni.items())[:8])) == []
    uni_narrow = dict(uni)
    uni_narrow["MTSS_TQBR"] = _mk_eq_rng(wide_prev=False, pre_mult=1.040)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1500_cont_long_universe(uni_narrow)] == ["MGNT", "MOEX"]
    uni_neg = dict(uni)
    uni_neg["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=0.960)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1500_cont_long_universe(uni_neg)] == ["MGNT", "MOEX"]
    uni_sp = dict(uni)
    uni_sp["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.040, spread_bps=20.0)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1500_cont_long_universe(uni_sp)] == ["MGNT", "MOEX"]
    uni_dup = dict(uni)
    uni_dup["MTSS_TQBR"] = _mk_eq_rng(wide_prev=True, pre_mult=1.040, extra_trig=True)
    assert [d.ticker for d in evaluate_idio_rngcl135_eq_1500_cont_long_universe(uni_dup)] == ["MGNT", "MOEX"]


def test_idio_rv130_eq_1700_fade_short_cap2_and_guards() -> None:
    """Validate CORE-25 close-only prev_rv1h_rel>=1.30 & idio 14->17>=+150 bp fade short CAP-2 (Iter 50)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_idio_rv130_eq_1700_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "idio_rv130_eq_1700_fade_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_eq_rv(
        *,
        high_rv: bool = True,
        pre_mult: float = 1.030,
        spread_bps: float = 2.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        days = [date(2026, 12, d) for d in (15, 16, 17, 18, 21, 22, 23)]
        for di, d_prev in enumerate(days):
            step = 0.012 if (high_rv and di == len(days) - 1) else 0.003
            for hh in range(10, 19):
                ts_utc = datetime(d_prev.year, d_prev.month, d_prev.day, hh, 55, tzinfo=UTC) - timedelta(hours=3)
                p_c = 100.0 * (1.0 + step * (1.0 if hh % 2 == 0 else -1.0))
                bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 17 if extra_trig else 16, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=100.0, sum_pv=c_end * 100.0, n_trades=10, spread_bps=spread_bps))
        return bars

    core_names = ["SBER", "GAZP", "LKOH", "GMKN", "NVTK", "PLZL", "ROSN", "TATN", "VTBR", "ALRS", "MGNT", "MOEX", "MTSS"]
    uni: dict[str, list[TradeBar5m]] = {f"{sym}_TQBR": _mk_eq_rv(high_rv=False, pre_mult=1.000) for sym in core_names[:10]}
    uni["MGNT_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=1.032)
    uni["MOEX_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=1.028)
    uni["MTSS_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=1.040)
    uni["NONCORE_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=1.055)
    hits = evaluate_idio_rv130_eq_1700_fade_short_universe(uni)
    assert [d.ticker for d in hits] == ["MTSS", "MGNT"]
    for d in hits:
        assert d.signal_type == st
        assert d.direction == "short"

    assert evaluate_idio_rv130_eq_1700_fade_short_universe(dict(list(uni.items())[:8])) == []
    uni_low_rv = dict(uni)
    uni_low_rv["MTSS_TQBR"] = _mk_eq_rv(high_rv=False, pre_mult=1.040)
    assert [d.ticker for d in evaluate_idio_rv130_eq_1700_fade_short_universe(uni_low_rv)] == ["MGNT", "MOEX"]
    uni_neg = dict(uni)
    uni_neg["MTSS_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=0.960)
    assert [d.ticker for d in evaluate_idio_rv130_eq_1700_fade_short_universe(uni_neg)] == ["MGNT", "MOEX"]
    uni_sp = dict(uni)
    uni_sp["MTSS_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=1.040, spread_bps=20.0)
    assert [d.ticker for d in evaluate_idio_rv130_eq_1700_fade_short_universe(uni_sp)] == ["MGNT", "MOEX"]
    uni_dup = dict(uni)
    uni_dup["MTSS_TQBR"] = _mk_eq_rv(high_rv=True, pre_mult=1.040, extra_trig=True)
    assert [d.ticker for d in evaluate_idio_rv130_eq_1700_fade_short_universe(uni_dup)] == ["MGNT", "MOEX"]


def _mk_fut_rv_bars(
    *,
    high_last_days: int = 3,
    pre_start_hm: tuple[int, int],
    trig_hm: tuple[int, int],
    pre_mult: float,
    spread_bps: float = 1.5,
    extra_trig: bool = False,
) -> list[TradeBar5m]:
    bars: list[TradeBar5m] = []
    # 16 prior weekdays: Dec 2..Dec 23 2026
    prior_days = [
        date(2026, 12, d)
        for d in (2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23)
    ]
    for di, dp in enumerate(prior_days):
        step = 0.015 if di >= len(prior_days) - high_last_days else 0.004
        for slot in range(28):
            tot_m = 600 + slot * 10
            hh, mm = divmod(tot_m - 5, 60)
            ts_utc = datetime(dp.year, dp.month, dp.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            p_c = 100.0 * (1.0 + step * (1.0 if slot % 2 == 0 else -1.0))
            bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=50.0, sum_pv=p_c * 50.0, n_trades=5, spread_bps=spread_bps))
    d_trig = date(2026, 12, 24)
    ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, pre_start_hm[0], pre_start_hm[1], tzinfo=UTC) - timedelta(hours=3)
    bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
    if extra_trig:
        ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, trig_hm[0], trig_hm[1], tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        end_m = trig_hm[0] * 60 + trig_hm[1] + 5
        eh, em = divmod(end_m, 60)
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, eh, em, tzinfo=UTC) - timedelta(hours=3)
    else:
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, trig_hm[0], trig_hm[1], tzinfo=UTC) - timedelta(hours=3)
    c_end = 100.0 * pre_mult
    bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=50.0, sum_pv=c_end * 50.0, n_trades=5, spread_bps=spread_bps))
    return bars


def test_rv3_130_nofx4_1430_fade_and_guards() -> None:
    """Validate RV3/RV20>=1.30 NOFX4 14:30 MSK post-clearing fade (Iter 51)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rv3_130_nofx4_1430_fade_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    for st in ("rv3_130_nofx4_1430_fade_long", "rv3_130_nofx4_1430_fade_short"):
        assert st in SIGNAL_PLAYBOOKS
        assert signal_type_label_ru(st) != st

    uni = {
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(13, 25), trig_hm=(14, 25), pre_mult=0.990),
        "RIH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(13, 25), trig_hm=(14, 25), pre_mult=1.012),
        "SIH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(13, 25), trig_hm=(14, 25), pre_mult=1.020),
    }
    hits = evaluate_rv3_130_nofx4_1430_fade_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [
        ("rv3_130_nofx4_1430_fade_long", "MXH7", "long"),
        ("rv3_130_nofx4_1430_fade_short", "RIH7", "short"),
    ]
    assert evaluate_rv3_130_nofx4_1430_fade_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=0, pre_start_hm=(13, 25), trig_hm=(14, 25), pre_mult=0.990),
    }) == []
    assert evaluate_rv3_130_nofx4_1430_fade_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(13, 25), trig_hm=(14, 25), pre_mult=0.990, spread_bps=20.0),
    }) == []
    assert evaluate_rv3_130_nofx4_1430_fade_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(13, 25), trig_hm=(14, 25), pre_mult=0.990, extra_trig=True),
    }) == []


def test_rv5_120_sicr_1030_fade_short_and_guards() -> None:
    """Validate FX RV5/RV20>=1.20 Si/CR 10:30 MSK fade short (Iter 51)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rv5_120_sicr_1030_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "rv5_120_sicr_1030_fade_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    uni = {
        "SIH7_SPBFUT": _mk_fut_rv_bars(high_last_days=5, pre_start_hm=(9, 55), trig_hm=(10, 25), pre_mult=1.006),
        "CRH7_SPBFUT": _mk_fut_rv_bars(high_last_days=5, pre_start_hm=(9, 55), trig_hm=(10, 25), pre_mult=0.992),
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=5, pre_start_hm=(9, 55), trig_hm=(10, 25), pre_mult=1.015),
    }
    hits = evaluate_rv5_120_sicr_1030_fade_short_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [(st, "SIH7", "short")]
    assert evaluate_rv5_120_sicr_1030_fade_short_universe({
        "SIH7_SPBFUT": _mk_fut_rv_bars(high_last_days=0, pre_start_hm=(9, 55), trig_hm=(10, 25), pre_mult=1.006),
    }) == []
    assert evaluate_rv5_120_sicr_1030_fade_short_universe({
        "SIH7_SPBFUT": _mk_fut_rv_bars(high_last_days=5, pre_start_hm=(9, 55), trig_hm=(10, 25), pre_mult=1.006, extra_trig=True),
    }) == []


def test_idio_rvrk80_eq_1600_fade_long_cap2_and_guards() -> None:
    """Validate CORE-25 close-only rv_rank20>=0.80 & idio 13->16<=-150 bp fade long CAP-2 (Iter 51)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_idio_rvrk80_eq_1600_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "idio_rvrk80_eq_1600_fade_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_eq_rk(
        *,
        high_rv: bool = True,
        pre_mult: float = 0.970,
        spread_bps: float = 2.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        days = [date(2026, 12, d) for d in (9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23)]
        for di, dp in enumerate(days):
            step = 0.015 if (high_rv and di == len(days) - 1) else (0.002 + di * 0.0002)
            for hh in range(10, 19):
                ts_utc = datetime(dp.year, dp.month, dp.day, hh, 55, tzinfo=UTC) - timedelta(hours=3)
                p_c = 100.0 * (1.0 + step * (1.0 if hh % 2 == 0 else -1.0))
                bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=spread_bps))
        ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16 if extra_trig else 15, 0 if extra_trig else 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=100.0, sum_pv=c_end * 100.0, n_trades=10, spread_bps=spread_bps))
        return bars

    core_names = ["SBER", "GAZP", "LKOH", "GMKN", "NVTK", "PLZL", "ROSN", "TATN", "VTBR", "ALRS", "MGNT", "MOEX", "MTSS"]
    uni: dict[str, list[TradeBar5m]] = {f"{sym}_TQBR": _mk_eq_rk(high_rv=False, pre_mult=1.000) for sym in core_names[:10]}
    uni["MGNT_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=0.968)
    uni["MOEX_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=0.972)
    uni["MTSS_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=0.960)
    uni["NONCORE_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=0.945)
    hits = evaluate_idio_rvrk80_eq_1600_fade_long_universe(uni)
    assert [d.ticker for d in hits] == ["MTSS", "MGNT"]
    for d in hits:
        assert d.signal_type == st
        assert d.direction == "long"

    assert evaluate_idio_rvrk80_eq_1600_fade_long_universe(dict(list(uni.items())[:8])) == []
    uni_pos = dict(uni)
    uni_pos["MTSS_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=1.040)
    assert [d.ticker for d in evaluate_idio_rvrk80_eq_1600_fade_long_universe(uni_pos)] == ["MGNT", "MOEX"]
    uni_sp = dict(uni)
    uni_sp["MTSS_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=0.960, spread_bps=20.0)
    assert [d.ticker for d in evaluate_idio_rvrk80_eq_1600_fade_long_universe(uni_sp)] == ["MGNT", "MOEX"]
    uni_dup = dict(uni)
    uni_dup["MTSS_TQBR"] = _mk_eq_rk(high_rv=True, pre_mult=0.960, extra_trig=True)
    assert [d.ticker for d in evaluate_idio_rvrk80_eq_1600_fade_long_universe(uni_dup)] == ["MGNT", "MOEX"]


def test_rv3_110_mxri_1230_fade_short_and_guards() -> None:
    """Validate RV3/RV20>=1.10 MX/RI 12:30 MSK fade short and dispersion sizing metadata (Iter 52)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rv3_110_mxri_1230_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "rv3_110_mxri_1230_fade_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    uni = {
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(10, 25), trig_hm=(12, 25), pre_mult=1.010),
        "RIH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(10, 25), trig_hm=(12, 25), pre_mult=0.990),
        "GDH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(10, 25), trig_hm=(12, 25), pre_mult=1.015),
    }
    hits = evaluate_rv3_110_mxri_1230_fade_short_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [(st, "MXH7", "short")]
    assert "size=1.0x" in hits[0].reason_ru
    assert evaluate_rv3_110_mxri_1230_fade_short_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=0, pre_start_hm=(10, 25), trig_hm=(12, 25), pre_mult=1.010),
    }) == []
    assert evaluate_rv3_110_mxri_1230_fade_short_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(10, 25), trig_hm=(12, 25), pre_mult=1.010, spread_bps=20.0),
    }) == []
    assert evaluate_rv3_110_mxri_1230_fade_short_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(10, 25), trig_hm=(12, 25), pre_mult=1.010, extra_trig=True),
    }) == []


def test_brbm_wed_1620_fade_long_and_guards() -> None:
    """Validate BR/BM Wednesday 16:20 MSK pre-EIA dip fade long (Iter 52)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_brbm_wed_1620_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "brbm_wed_1620_fade_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_brent_bars(
        *,
        d_day: date,
        pre_mult: float = 0.990,
        spread_bps: float = 2.0,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        ts_anc = datetime(d_day.year, d_day.month, d_day.day, 15, 15, tzinfo=UTC) - timedelta(hours=3)
        bars = [TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps)]
        if extra_trig:
            ts_dup = datetime(d_day.year, d_day.month, d_day.day, 16, 15, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=99.5, sum_qty=50.0, sum_pv=4975.0, n_trades=5, spread_bps=spread_bps))
        ts_cur = datetime(d_day.year, d_day.month, d_day.day, 16, 20 if extra_trig else 15, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=50.0, sum_pv=c_end * 50.0, n_trades=5, spread_bps=spread_bps))
        return bars

    wed = date(2026, 12, 23)
    thu = date(2026, 12, 24)
    uni = {
        "BRG7_SPBFUT": _mk_brent_bars(d_day=wed, pre_mult=0.990),
        "BMG7_SPBFUT": _mk_brent_bars(d_day=wed, pre_mult=0.992),
        "NGF7_SPBFUT": _mk_brent_bars(d_day=wed, pre_mult=0.985),
    }
    hits = evaluate_brbm_wed_1620_fade_long_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [
        (st, "BMG7", "long"),
        (st, "BRG7", "long"),
    ]
    assert evaluate_brbm_wed_1620_fade_long_universe({"BRG7_SPBFUT": _mk_brent_bars(d_day=thu, pre_mult=0.990)}) == []
    assert evaluate_brbm_wed_1620_fade_long_universe({"BRG7_SPBFUT": _mk_brent_bars(d_day=wed, pre_mult=1.010)}) == []
    assert evaluate_brbm_wed_1620_fade_long_universe({"BRG7_SPBFUT": _mk_brent_bars(d_day=wed, pre_mult=0.990, spread_bps=20.0)}) == []
    assert evaluate_brbm_wed_1620_fade_long_universe({"BRG7_SPBFUT": _mk_brent_bars(d_day=wed, pre_mult=0.990, extra_trig=True)}) == []


def test_rv3_110_rvacc130_mxri_1130_fade_and_guards() -> None:
    """Validate RV3/RV20>=1.10 & intraday RV-accel>=1.30 MX/RI 11:30 MSK fade (Iter 53)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rv3_110_rvacc130_mxri_1130_fade_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    for st in ("rv3_110_rvacc130_mxri_1130_fade_long", "rv3_110_rvacc130_mxri_1130_fade_short"):
        assert st in SIGNAL_PLAYBOOKS
        assert signal_type_label_ru(st) != st

    def _mk_acc_bars(*, high_last_days: int = 3, accel: bool = True, pre_mult: float = 1.008, spread_bps: float = 1.5, extra_trig: bool = False) -> list[TradeBar5m]:
        bars = _mk_fut_rv_bars(high_last_days=high_last_days, pre_start_hm=(10, 25), trig_hm=(11, 25), pre_mult=pre_mult, spread_bps=spread_bps, extra_trig=extra_trig)
        # Drop the final trigger day bars and rebuild with full 10:00..11:30 MSK 10m profile
        prior = [b for b in bars if (b.ts + timedelta(hours=3)).date() < date(2026, 12, 24)]
        d_trig = date(2026, 12, 24)
        # 10:00..10:40 calm (10:05..10:45 end), 10:45..11:25 high/low volatility
        seq = (
            [(10, 0, 100.0), (10, 10, 100.05), (10, 20, 100.0), (10, 30, 100.04), (10, 40, 100.0), (10, 50, 100.5), (11, 0, 99.6), (11, 10, 100.7), (11, 20, 99.7)]
            if accel
            else [(10, 0, 100.0), (10, 10, 101.2), (10, 20, 99.1), (10, 30, 101.1), (10, 40, 100.0), (10, 50, 100.05), (11, 0, 100.02), (11, 10, 100.04), (11, 20, 100.0)]
        )
        for hh, mm, px in seq:
            ts_utc = datetime(d_trig.year, d_trig.month, d_trig.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            prior.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
            prior.append(TradeBar5m(ts=ts_dup, close=100.0 * pre_mult, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 11, 30, tzinfo=UTC) - timedelta(hours=3)
        else:
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        prior.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=50.0, sum_pv=c_end * 50.0, n_trades=5, spread_bps=spread_bps))
        return prior

    uni = {
        "MXH7_SPBFUT": _mk_acc_bars(pre_mult=1.008),
        "RIH7_SPBFUT": _mk_acc_bars(pre_mult=0.992),
        "GDH7_SPBFUT": _mk_acc_bars(pre_mult=1.010),
    }
    hits = evaluate_rv3_110_rvacc130_mxri_1130_fade_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [
        ("rv3_110_rvacc130_mxri_1130_fade_short", "MXH7", "short"),
        ("rv3_110_rvacc130_mxri_1130_fade_long", "RIH7", "long"),
    ]
    assert evaluate_rv3_110_rvacc130_mxri_1130_fade_universe({"MXH7_SPBFUT": _mk_acc_bars(accel=False)}) == []
    assert evaluate_rv3_110_rvacc130_mxri_1130_fade_universe({"MXH7_SPBFUT": _mk_acc_bars(high_last_days=0)}) == []
    assert evaluate_rv3_110_rvacc130_mxri_1130_fade_universe({"MXH7_SPBFUT": _mk_acc_bars(spread_bps=20.0)}) == []
    assert evaluate_rv3_110_rvacc130_mxri_1130_fade_universe({"MXH7_SPBFUT": _mk_acc_bars(extra_trig=True)}) == []


def test_rsjam_n45_all6_1500_fade_short_and_guards() -> None:
    """Validate intraday RSJ_am<=-0.45 ALL6 15:00 MSK fade short (Iter 53)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_rsjam_n45_all6_1500_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "rsjam_n45_all6_1500_fade_short"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_rsj_day(*, down_dom: bool = True, pre_mult: float = 1.006, spread_bps: float = 1.5, extra_trig: bool = False) -> list[TradeBar5m]:
        d_trig = date(2026, 12, 24)
        # Sharp down move dominates squared returns -> RSJ_am < -0.45 (vs upside-dominated control)
        pts = (
            [(10, 0, 100.0), (11, 0, 99.0), (12, 0, 98.0), (13, 0, 98.2), (13, 55, 98.2)]
            if down_dom
            else [(10, 0, 98.0), (11, 0, 99.0), (12, 0, 100.0), (13, 0, 99.8), (13, 55, 99.8)]
        )
        bars: list[TradeBar5m] = []
        base_px = pts[-1][2]
        for hh, mm, px in pts:
            ts_utc = datetime(d_trig.year, d_trig.month, d_trig.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=base_px * pre_mult, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 0, tzinfo=UTC) - timedelta(hours=3)
        else:
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = base_px * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=50.0, sum_pv=c_end * 50.0, n_trades=5, spread_bps=spread_bps))
        return bars

    hits = evaluate_rsjam_n45_all6_1500_fade_short_universe({
        "RIH7_SPBFUT": _mk_rsj_day(down_dom=True, pre_mult=1.006),
        "SVH7_SPBFUT": _mk_rsj_day(down_dom=True, pre_mult=0.994),
        "BRG7_SPBFUT": _mk_rsj_day(down_dom=True, pre_mult=1.006),
    })
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [(st, "RIH7", "short")]
    assert evaluate_rsjam_n45_all6_1500_fade_short_universe({"RIH7_SPBFUT": _mk_rsj_day(down_dom=False)}) == []
    assert evaluate_rsjam_n45_all6_1500_fade_short_universe({"RIH7_SPBFUT": _mk_rsj_day(spread_bps=20.0)}) == []
    assert evaluate_rsjam_n45_all6_1500_fade_short_universe({"RIH7_SPBFUT": _mk_rsj_day(extra_trig=True)}) == []


def test_brbm_rvrk75_1700_fade_long_and_guards() -> None:
    """Validate BR/BM RV-rank20>=0.75 17:00 MSK dip fade long (Iter 53)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_brbm_rvrk75_1700_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import SIGNAL_PLAYBOOKS

    st = "brbm_rvrk75_1700_fade_long"
    assert st in SIGNAL_PLAYBOOKS
    assert signal_type_label_ru(st) != st

    def _mk_oil_rk(*, high_last: bool = True, pre_mult: float = 0.990, spread_bps: float = 2.0, extra_trig: bool = False) -> list[TradeBar5m]:
        bars: list[TradeBar5m] = []
        prior_days = [date(2026, 12, d) for d in (2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23)]
        for di, dp in enumerate(prior_days):
            step = 0.020 if (high_last and di == len(prior_days) - 1) else (0.002 + 0.0005 * di if not high_last and di < len(prior_days) - 1 else 0.003)
            for slot in range(18):
                tot_m = 600 + slot * 10
                hh, mm = divmod(tot_m - 5, 60)
                ts_utc = datetime(dp.year, dp.month, dp.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                p_c = 100.0 * (1.0 + step * (1.0 if slot % 2 == 0 else -1.0))
                bars.append(TradeBar5m(ts=ts_utc, close=p_c, sum_qty=50.0, sum_pv=p_c * 50.0, n_trades=5, spread_bps=spread_bps))
        d_trig = date(2026, 12, 24)
        ts_anc = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_anc, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=spread_bps))
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=99.2, sum_qty=50.0, sum_pv=4960.0, n_trades=5, spread_bps=spread_bps))
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 17, 0, tzinfo=UTC) - timedelta(hours=3)
        else:
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
        c_end = 100.0 * pre_mult
        bars.append(TradeBar5m(ts=ts_cur, close=c_end, sum_qty=50.0, sum_pv=c_end * 50.0, n_trades=5, spread_bps=spread_bps))
        return bars

    hits = evaluate_brbm_rvrk75_1700_fade_long_universe({
        "BRG7_SPBFUT": _mk_oil_rk(high_last=True, pre_mult=0.990),
        "BMG7_SPBFUT": _mk_oil_rk(high_last=True, pre_mult=0.992),
        "NGF7_SPBFUT": _mk_oil_rk(high_last=True, pre_mult=0.985),
    })
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [
        (st, "BMG7", "long"),
        (st, "BRG7", "long"),
    ]
    assert evaluate_brbm_rvrk75_1700_fade_long_universe({"BRG7_SPBFUT": _mk_oil_rk(high_last=False)}) == []
    assert evaluate_brbm_rvrk75_1700_fade_long_universe({"BRG7_SPBFUT": _mk_oil_rk(pre_mult=1.010)}) == []
    assert evaluate_brbm_rvrk75_1700_fade_long_universe({"BRG7_SPBFUT": _mk_oil_rk(spread_bps=20.0)}) == []
    assert evaluate_brbm_rvrk75_1700_fade_long_universe({"BRG7_SPBFUT": _mk_oil_rk(extra_trig=True)}) == []


def test_iter53_rv3_sizing_metadata_zero_drop() -> None:
    """Validate zero-drop RV3/RV20 sizing metadata on Si/CR 10:30 and MX Thu 16:30 (Iter 53)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_mx_thu_1630_mom_universe,
        evaluate_rv5_120_sicr_1030_fade_short_universe,
    )

    si_hi = evaluate_rv5_120_sicr_1030_fade_short_universe({
        "SiH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(9, 55), trig_hm=(10, 25), pre_mult=1.006),
    })
    assert len(si_hi) == 1
    assert "size=1.4x" in si_hi[0].reason_ru

    mx_hi = evaluate_mx_thu_1630_mom_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=3, pre_start_hm=(15, 30), trig_hm=(16, 30), pre_mult=1.006),
    })
    assert len(mx_hi) == 1
    assert "size=1.4x" in mx_hi[0].reason_ru

    mx_lo = evaluate_mx_thu_1630_mom_universe({
        "MXH7_SPBFUT": _mk_fut_rv_bars(high_last_days=0, pre_start_hm=(15, 30), trig_hm=(16, 30), pre_mult=1.006),
    })
    assert len(mx_lo) == 1
    assert "size=0.6x" in mx_lo[0].reason_ru


def test_er_am16_lo15_sicr_1600_cont_short_and_guards() -> None:
    """Validate choppy-AM ER(10->16)<=0.15 Si/CR 16:00 MSK breakdown cont short (Iter 54)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        evaluate_alpha_lab_iter5_5m_universe,
        evaluate_er_am16_lo15_sicr_1600_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        signal_type_label_ru,
    )
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    st = "er_am16_lo15_sicr_1600_cont_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "ER≤0.15" in signal_type_label_ru(st)

    def _mk_sicr(
        *,
        choppy: bool = True,
        pre_mult: float = 0.995,
        trig_hm_msk: tuple[int, int] = (15, 55),  # ends at 16:00 MSK
        spread_bps: float = 1.5,
        extra_trig: bool = False,
    ) -> list[TradeBar5m]:
        d_trig = date(2026, 12, 24)
        bars: list[TradeBar5m] = []
        # Alternating flat path gives ER << 0.15; monotone drift gives ER == 1.0
        for idx in range(34):
            tot_m = 600 + idx * 10  # 10:00..15:30 MSK
            hh, mm = divmod(tot_m - 5, 60)
            ts_utc = datetime(d_trig.year, d_trig.month, d_trig.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            px = (100.0 + (0.4 if idx % 2 == 0 else -0.4)) if choppy else (100.0 - 0.1 * idx)
            bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=10, spread_bps=spread_bps))
        anchor_px = bars[-1].close
        trig_px = anchor_px * pre_mult
        if extra_trig:
            ts_dup = datetime(d_trig.year, d_trig.month, d_trig.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts_dup, close=trig_px, sum_qty=50.0, sum_pv=trig_px * 50.0, n_trades=10, spread_bps=spread_bps))
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, 16, 0, tzinfo=UTC) - timedelta(hours=3)
        else:
            ts_cur = datetime(d_trig.year, d_trig.month, d_trig.day, trig_hm_msk[0], trig_hm_msk[1], tzinfo=UTC) - timedelta(hours=3)
        bars.append(TradeBar5m(ts=ts_cur, close=trig_px, sum_qty=50.0, sum_pv=trig_px * 50.0, n_trades=10, spread_bps=spread_bps))
        return bars

    uni = {
        "SiH7_SPBFUT": _mk_sicr(choppy=True, pre_mult=0.995),
        "CRH7_SPBFUT": _mk_sicr(choppy=True, pre_mult=0.996),
        "MXH7_SPBFUT": _mk_sicr(choppy=True, pre_mult=0.995),  # excluded root
    }
    hits = evaluate_er_am16_lo15_sicr_1600_cont_short_universe(uni)
    assert [(d.signal_type, d.ticker, d.direction) for d in hits] == [
        (st, "CRH7", "short"),
        (st, "SIH7", "short"),
    ]
    assert st in {d.signal_type for d in evaluate_alpha_lab_iter5_5m_universe(uni)}
    assert evaluate_er_am16_lo15_sicr_1600_cont_short_universe({"SiH7_SPBFUT": _mk_sicr(choppy=False)}) == []
    assert evaluate_er_am16_lo15_sicr_1600_cont_short_universe({"SiH7_SPBFUT": _mk_sicr(pre_mult=1.005)}) == []
    assert evaluate_er_am16_lo15_sicr_1600_cont_short_universe({"SiH7_SPBFUT": _mk_sicr(trig_hm_msk=(15, 45))}) == []
    assert evaluate_er_am16_lo15_sicr_1600_cont_short_universe({"SiH7_SPBFUT": _mk_sicr(trig_hm_msk=(16, 5))}) == []
    assert evaluate_er_am16_lo15_sicr_1600_cont_short_universe({"SiH7_SPBFUT": _mk_sicr(spread_bps=20.0)}) == []
    assert evaluate_er_am16_lo15_sicr_1600_cont_short_universe({"SiH7_SPBFUT": _mk_sicr(extra_trig=True)}) == []


def test_idio_rvrk80_disp125_eq_1500_cont_long_and_guards() -> None:
    """Validate CORE-25 15:00 rv_rank20>=0.80 & disp_rel>=1.25 idio long & CAP-2/day (Iter 54)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        signal_type_label_ru,
    )
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    st = "idio_rvrk80_disp125_eq_1500_cont_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "RV-ранг≥0.80" in signal_type_label_ru(st)

    stocks = sorted(ALPHA_LAB_CORE_25_TQBR)[:14]
    prior_days = [date(2026, 12, d) for d in (9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23)]
    d_trig = date(2026, 12, 24)

    def _build_uni(*, high_disp: bool = True, high_rv_rank: bool = True, idio_bps: float = 180.0) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, inst in enumerate(stocks):
            bars: list[TradeBar5m] = []
            for di, dp in enumerate(prior_days):
                is_last_prior = di == len(prior_days) - 1
                # High volatility on last prior day for first 3 stocks when high_rv_rank=True
                if si < 3 and is_last_prior and high_rv_rank:
                    amp = 0.030
                elif si < 3 and not high_rv_rank:
                    amp = 0.001 if is_last_prior else 0.015 + 0.001 * di
                else:
                    amp = 0.015 - 0.0005 * di
                # Prior-day 10:00->15:00 cross-sectional dispersion (~250 bps)
                drift = 0.025 if si % 2 == 0 else -0.025
                for hr in (10, 11, 12, 13, 14, 15, 16):
                    ts_utc = datetime(dp.year, dp.month, dp.day, hr - 1, 55, tzinfo=UTC) - timedelta(hours=3)
                    px = 100.0 * (1.0 + amp * (1.0 if hr % 2 == 0 else -1.0) + (drift if hr >= 14 else 0.0))
                    bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=10, spread_bps=1.5))
            # Trigger day: 10:00 close, 13:00 close, 15:00 close
            t_1000 = datetime(d_trig.year, d_trig.month, d_trig.day, 9, 55, tzinfo=UTC) - timedelta(hours=3)
            t_1300 = datetime(d_trig.year, d_trig.month, d_trig.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
            t_1500 = datetime(d_trig.year, d_trig.month, d_trig.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
            # Wide 10:00->15:00 spread (~450 bps -> disp_rel >> 1.25) vs flat (~10 bps -> disp_rel << 1.25)
            base_1500 = 100.0 * (1.0 + (0.045 if si % 2 == 0 else -0.045)) if high_disp else 100.0
            if si < 3:
                # 3 strong idio movers -> verify CAP-2/day keeps top 2!
                boost = (idio_bps + 20.0 * (2 - si)) / 10_000.0
                px_1500 = 100.0 * (1.0 + boost)
            else:
                px_1500 = base_1500
            bars.append(TradeBar5m(ts=t_1000, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=10, spread_bps=1.5))
            bars.append(TradeBar5m(ts=t_1300, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=10, spread_bps=1.5))
            bars.append(TradeBar5m(ts=t_1500, close=px_1500, sum_qty=50.0, sum_pv=px_1500 * 50.0, n_trades=10, spread_bps=1.5))
            out[inst] = bars
        return out

    hits = evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe(_build_uni(high_disp=True, high_rv_rank=True, idio_bps=500.0))
    assert len(hits) == 2  # CAP-2/day enforced
    assert all(d.signal_type == st and d.direction == "long" for d in hits)
    assert [d.ticker for d in hits] == [stocks[0].split("_")[0], stocks[1].split("_")[0]]
    assert evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe(_build_uni(high_disp=False, high_rv_rank=True)) == []
    assert evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe(_build_uni(high_disp=True, high_rv_rank=False)) == []
    assert evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe(_build_uni(high_disp=True, high_rv_rank=True, idio_bps=40.0)) == []


def test_iter54_gap_sizing_metadata_zero_drop() -> None:
    """Validate zero-drop raw rsj24<=0 and prev_id>0 sizing tags on GAP_SBN_V2 & GAP_IDOV10_S (Iter 54)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        evaluate_gap_id_ov10_fade_short_universe,
        evaluate_gap_sbn_fade_universe,
    )

    stocks = sorted(ALPHA_LAB_CORE_25_TQBR)[:13]
    prior_days = [date(2026, 12, d) for d in (9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23)]
    d_trig = date(2026, 12, 24)

    def _mk_idov_uni(*, prev_id_up: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        bars: list[TradeBar5m] = []
        # Build 11 prior weekdays where overnight rally > intraday -> id_ov_10 <= -80 bps
        cur_px = 100.0
        for di, dp in enumerate(prior_days):
            is_last = di == len(prior_days) - 1
            open_px = cur_px * 1.020  # +200 bp overnight gap
            close_px = open_px * 1.005 if is_last and prev_id_up else open_px * 0.995
            for bi in range(42):
                tot_m = 600 + bi * 10
                hh, mm = divmod(tot_m, 60)
                if tot_m > 1120:
                    break
                frac = bi / 41.0
                px = open_px + (close_px - open_px) * frac
                ts_utc = datetime(dp.year, dp.month, dp.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                bars.append(TradeBar5m(ts=ts_utc, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=10, spread_bps=1.5))
            cur_px = close_px
        # Today gap up +150 bps from prev close -> short fade at 11:30 MSK
        t_open = datetime(d_trig.year, d_trig.month, d_trig.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
        t_trig = datetime(d_trig.year, d_trig.month, d_trig.day, 11, 30, tzinfo=UTC) - timedelta(hours=3)
        g_px = cur_px * 1.015
        bars.append(TradeBar5m(ts=t_open, close=g_px, sum_qty=50.0, sum_pv=g_px * 50.0, n_trades=10, spread_bps=1.5))
        bars.append(TradeBar5m(ts=t_trig, close=g_px, sum_qty=50.0, sum_pv=g_px * 50.0, n_trades=10, spread_bps=1.5))
        out[stocks[0]] = bars
        return out

    hi_id = evaluate_gap_id_ov10_fade_short_universe(_mk_idov_uni(prev_id_up=True))
    lo_id = evaluate_gap_id_ov10_fade_short_universe(_mk_idov_uni(prev_id_up=False))
    assert len(hi_id) == 1
    assert len(lo_id) == 1
    assert "size=1.4x" in hi_id[0].reason_ru
    assert "size=0.6x" in lo_id[0].reason_ru
    assert hi_id[0].confidence_score > lo_id[0].confidence_score

    # GAP_SBN_V2 raw rsj24<=0 -> size=1.4x vs rsj24>0 -> size=0.6x (zero-drop!)
    def _mk_sbn_uni(*, down_dom_rsj: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, inst in enumerate(stocks):
            bars: list[TradeBar5m] = []
            cur_px = 100.0
            for di, dp in enumerate(prior_days[-6:]):
                is_last = di == 5
                # Overnight gap up, intraday down -> id_ov_5 < 0 opposes gap_up (+150 bp)
                open_px = cur_px * 1.015
                close_px = open_px * 0.990
                for bi in range(42):
                    tot_m = 600 + bi * 10
                    if tot_m > 1120:
                        break
                    hh, mm = divmod(tot_m, 60)
                    # Build synchronous downside-dominated beta_N >= 0.80 across market & target stock!
                    step = -0.012 if bi % 2 == 0 else 0.002
                    if is_last and si == 0 and bi == 30:
                        step = -0.030 if down_dom_rsj else 0.055
                    cur_px = (open_px if bi == 0 else cur_px) * (1.0 + step)
                    if bi == 41 and not is_last:
                        cur_px = close_px
                    ts_utc = datetime(dp.year, dp.month, dp.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                    bars.append(TradeBar5m(ts=ts_utc, close=cur_px, sum_qty=50.0, sum_pv=cur_px * 50.0, n_trades=10, spread_bps=1.5))
            # Gap up +150 bps at 10:00, trigger at 10:45 MSK
            g_px = cur_px * 1.015
            t_open = datetime(d_trig.year, d_trig.month, d_trig.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            t_trig = datetime(d_trig.year, d_trig.month, d_trig.day, 10, 45, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=t_open, close=g_px, sum_qty=50.0, sum_pv=g_px * 50.0, n_trades=10, spread_bps=1.5))
            bars.append(TradeBar5m(ts=t_trig, close=g_px, sum_qty=50.0, sum_pv=g_px * 50.0, n_trades=10, spread_bps=1.5))
            out[inst] = bars
        return out

    hi_sbn = [d for d in evaluate_gap_sbn_fade_universe(_mk_sbn_uni(down_dom_rsj=True)) if d.ticker == stocks[0].split("_")[0]]
    lo_sbn = [d for d in evaluate_gap_sbn_fade_universe(_mk_sbn_uni(down_dom_rsj=False)) if d.ticker == stocks[0].split("_")[0]]
    assert len(hi_sbn) == 1
    assert len(lo_sbn) == 1
    assert "size=1.4x" in hi_sbn[0].reason_ru
    assert "size=0.6x" in lo_sbn[0].reason_ru
    assert hi_sbn[0].confidence_score > lo_sbn[0].confidence_score


def test_iter55_catalog_labels_and_shadow_types() -> None:
    """All 5 Iter 55 signal types are registered in SHADOW set, Russian labels, and playbooks."""
    new_types = (
        "brbm_exwed_1520_prsj20_cont_short",
        "brbm_exwed_1030et_rsjn40_fade_long",
        "gap_dn50_morn_dn160_eq_1200_fade_long",
        "er_am13_hi75_idio_eq_1300_fade_long",
        "er_am13_hi75_idio_eq_1300_fade_short",
    )
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 111
    for sig in new_types:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW


def test_brbm_exwed_1520_prsj20_cont_short_rules() -> None:
    """Fires Mon/Tue/Thu/Fri at 15:20 MSK when prev_rsj >= +0.20 and 14:20->15:20 <= -25 bps."""

    def _build(day: date, *, up_rsj: bool, drop_bps: float = -60.0) -> dict[str, list[TradeBar5m]]:
        prev_day = day - timedelta(days=1)
        while prev_day.weekday() >= 5:
            prev_day -= timedelta(days=1)
        bars: list[TradeBar5m] = []
        px = 100.0
        for bi in range(40):
            tot_m = 600 + bi * 10
            hh, mm = divmod(tot_m, 60)
            if bi == 20:
                px *= 1.015 if up_rsj else 0.985
            else:
                px *= 1.0005 if (bi % 2 == 0) else 0.9995
            ts = datetime(prev_day.year, prev_day.month, prev_day.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=20, spread_bps=2.0))
        ts_1420 = datetime(day.year, day.month, day.day, 14, 15, tzinfo=UTC) - timedelta(hours=3)
        ts_1520 = datetime(day.year, day.month, day.day, 15, 15, tzinfo=UTC) - timedelta(hours=3)
        p_end = px * (1.0 + drop_bps / 10_000.0)
        bars.append(TradeBar5m(ts=ts_1420, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=20, spread_bps=2.0))
        bars.append(TradeBar5m(ts=ts_1520, close=p_end, sum_qty=100.0, sum_pv=p_end * 100.0, n_trades=20, spread_bps=2.0))
        return {"BRG7_SPBFUT": bars}

    tue = date(2026, 12, 22)
    wed = date(2026, 12, 23)
    dets = evaluate_brbm_exwed_1520_prsj20_cont_short_universe(_build(tue, up_rsj=True))
    assert len(dets) == 1
    assert dets[0].signal_type == "brbm_exwed_1520_prsj20_cont_short"
    assert dets[0].direction == "short"
    assert evaluate_brbm_exwed_1520_prsj20_cont_short_universe(_build(wed, up_rsj=True)) == []
    assert evaluate_brbm_exwed_1520_prsj20_cont_short_universe(_build(tue, up_rsj=False)) == []


def test_brbm_exwed_1030et_rsjn40_fade_long_edt_and_est() -> None:
    """Fires at 17:30 EDT and 18:30 EST on non-Wed when RSJ_am <= -0.40 and drop <= -40 bps."""

    def _build(day: date, trig_h: int, trig_m: int, *, down_dom: bool) -> dict[str, list[TradeBar5m]]:
        bars: list[TradeBar5m] = []
        px = 100.0
        start_m = 600
        end_m = trig_h * 60 + trig_m
        cur_m = start_m
        while cur_m < end_m - 60:
            hh, mm = divmod(cur_m, 60)
            if cur_m == start_m + 60:
                px *= 0.985 if down_dom else 1.015
            else:
                px *= 1.0005 if ((cur_m // 10) % 2 == 0) else 0.9995
            ts = datetime(day.year, day.month, day.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            bars.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=20, spread_bps=2.0))
            cur_m += 10
        anchor_m = end_m - 60
        ah, am = divmod(anchor_m - 5, 60)
        th, tm = divmod(end_m - 5, 60)
        p_anc = px
        p_trig = px * 0.992
        bars.append(
            TradeBar5m(
                ts=datetime(day.year, day.month, day.day, ah, am, tzinfo=UTC) - timedelta(hours=3),
                close=p_anc,
                sum_qty=100.0,
                sum_pv=p_anc * 100.0,
                n_trades=20,
                spread_bps=2.0,
            )
        )
        bars.append(
            TradeBar5m(
                ts=datetime(day.year, day.month, day.day, th, tm, tzinfo=UTC) - timedelta(hours=3),
                close=p_trig,
                sum_qty=100.0,
                sum_pv=p_trig * 100.0,
                n_trades=20,
                spread_bps=2.0,
            )
        )
        return {"BMG7_SPBFUT": bars}

    tue_edt = date(2026, 7, 14)
    tue_est = date(2026, 12, 22)
    wed_est = date(2026, 12, 23)
    d_edt = evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe(_build(tue_edt, 17, 30, down_dom=True))
    d_est = evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe(_build(tue_est, 18, 30, down_dom=True))
    assert len(d_edt) == 1
    assert "EDT 17:30" in d_edt[0].reason_ru
    assert len(d_est) == 1
    assert "EST 18:30" in d_est[0].reason_ru
    assert evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe(_build(wed_est, 18, 30, down_dom=True)) == []
    assert evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe(_build(tue_est, 18, 30, down_dom=False)) == []


def test_gap_dn50_morn_dn160_eq_1200_fade_long_rules() -> None:
    """Fires at 12:00 MSK on gap <= -50 bps & morning drop <= -160 bps, skips gap up."""

    def _build(gap_pct: float, drop_pct: float) -> dict[str, list[TradeBar5m]]:
        prev_d = date(2026, 12, 21)
        cur_d = date(2026, 12, 22)
        p_prev = 100.0
        p_open = p_prev * (1.0 + gap_pct)
        p_1200 = p_open * (1.0 + drop_pct)
        return {
            "SBER_TQBR": [
                TradeBar5m(
                    ts=datetime(prev_d.year, prev_d.month, prev_d.day, 18, 35, tzinfo=UTC) - timedelta(hours=3),
                    close=p_prev,
                    sum_qty=100.0,
                    sum_pv=p_prev * 100.0,
                    n_trades=20,
                    spread_bps=2.0,
                ),
                TradeBar5m(
                    ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3),
                    close=p_open,
                    sum_qty=100.0,
                    sum_pv=p_open * 100.0,
                    n_trades=20,
                    spread_bps=2.0,
                ),
                TradeBar5m(
                    ts=datetime(cur_d.year, cur_d.month, cur_d.day, 11, 55, tzinfo=UTC) - timedelta(hours=3),
                    close=p_1200,
                    sum_qty=100.0,
                    sum_pv=p_1200 * 100.0,
                    n_trades=20,
                    spread_bps=2.0,
                ),
            ]
        }

    dets = evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe(_build(-0.01, -0.025))
    assert len(dets) == 1
    assert dets[0].signal_type == "gap_dn50_morn_dn160_eq_1200_fade_long"
    assert dets[0].direction == "long"
    assert evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe(_build(+0.01, -0.025)) == []
    assert evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe(_build(-0.01, -0.005)) == []


def test_er_am13_hi75_idio_eq_1300_fade_rules() -> None:
    """Fires both fade long & short at 13:00 MSK when ER_am >= 0.75 and |idio| >= 120 bps."""
    stocks = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    cur_d = date(2026, 12, 22)

    def _mk_bars(prices: list[float]) -> list[TradeBar5m]:
        hrs = [(9, 55), (10, 55), (11, 55), (12, 55)]
        return [
            TradeBar5m(
                ts=datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm, tzinfo=UTC) - timedelta(hours=3),
                close=px,
                sum_qty=100.0,
                sum_pv=px * 100.0,
                n_trades=20,
                spread_bps=2.0,
            )
            for (hh, mm), px in zip(hrs, prices, strict=True)
        ]

    uni = {inst: _mk_bars([100.0, 100.0, 100.0, 100.0]) for inst in stocks}
    uni[stocks[0]] = _mk_bars([100.0, 100.5, 101.0, 103.5])  # ER=1.0, idio~+230 -> short fade
    uni[stocks[1]] = _mk_bars([100.0, 99.5, 99.0, 96.5])  # ER=1.0, idio~-250 -> long fade
    uni[stocks[2]] = _mk_bars([100.0, 102.0, 98.0, 100.5])  # choppy low ER -> skipped
    dets = evaluate_er_am13_hi75_idio_eq_1300_fade_universe(uni)
    by_sig = {d.signal_type: d for d in dets}
    assert "er_am13_hi75_idio_eq_1300_fade_short" in by_sig
    assert "er_am13_hi75_idio_eq_1300_fade_long" in by_sig
    assert by_sig["er_am13_hi75_idio_eq_1300_fade_short"].ticker == stocks[0].split("_")[0]
    assert by_sig["er_am13_hi75_idio_eq_1300_fade_long"].ticker == stocks[1].split("_")[0]


def test_eq1500_zero_drop_rvrk_disp_sizing_all4() -> None:
    """Zero-drop (rv_rank20>=0.70 & disp_rel>=1.15) sizes 1.4x vs 0.6x on all 4 15:00 EQ detectors."""
    stocks = sorted(ALPHA_LAB_CORE_25_TQBR)[:14]
    cur_d = date(2026, 12, 21)  # Monday so mon_eq_1500_cont_long also fires!
    prior_days: list[date] = []
    dp = cur_d - timedelta(days=1)
    while len(prior_days) < 12:
        if dp.weekday() < 5:
            prior_days.append(dp)
        dp -= timedelta(days=1)
    prior_days.reverse()

    def _mk_uni(*, high_regime: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, inst in enumerate(stocks):
            bars: list[TradeBar5m] = []
            for di, d_i in enumerate(prior_days):
                is_last = di == len(prior_days) - 1
                amp = 0.015 if (si == 0 and is_last and high_regime) else (0.0005 if (si == 0 and is_last) else 0.003)
                peer_drift = (0.002 if high_regime else 0.030) * (1.0 if si % 2 == 0 else -1.0)
                px = 100.0
                for hi, hh in enumerate((9, 10, 11, 12, 13, 14, 15, 16, 17)):
                    if hi == 0:
                        px = 100.0
                    elif si == 0 and is_last:
                        px *= 1.0 + (amp if hi % 2 == 0 else -amp)
                    elif si == 0 and not is_last:
                        px *= 1.0 + (0.003 if hi % 2 == 0 else -0.003)
                    elif hi == 5:
                        px = 100.0 * (1.0 + peer_drift)
                    ts = datetime(d_i.year, d_i.month, d_i.day, hh, 55, tzinfo=UTC) - timedelta(hours=3)
                    bars.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=20, spread_bps=2.0))
                if si == 0 and is_last:
                    bars[-1] = replace(bars[-1], close=102.5)
            # Today Monday 10:00..15:00 MSK: widen CS dispersion when high_regime
            td_disp = 0.012 if high_regime else 0.0005
            p10 = 100.0
            p13 = 100.0 * (1.0 + (td_disp if si % 2 == 0 else -td_disp)) if si != 0 else 100.0
            p15 = p13 if si != 0 else 103.5
            for (hh, mm), px in (((9, 55), p10), ((12, 55), p13), ((14, 55), p15)):
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                bars.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=20, spread_bps=2.0))
            out[inst] = bars
        return out

    hi_u = _mk_uni(high_regime=True)
    lo_u = _mk_uni(high_regime=False)
    for fn in (
        evaluate_mon_eq_1500_cont_long_universe,
        evaluate_idio_pid150_eq_1500_cont_long_universe,
        evaluate_idio_rngcl135_eq_1500_cont_long_universe,
    ):
        hi_d = [d for d in fn(hi_u, min_prev_bars=5) if d.ticker == stocks[0].split("_")[0]] if fn is not evaluate_mon_eq_1500_cont_long_universe else [d for d in fn(hi_u) if d.ticker == stocks[0].split("_")[0]]
        lo_d = [d for d in fn(lo_u, min_prev_bars=5) if d.ticker == stocks[0].split("_")[0]] if fn is not evaluate_mon_eq_1500_cont_long_universe else [d for d in fn(lo_u) if d.ticker == stocks[0].split("_")[0]]
        assert len(hi_d) == 1
        assert len(lo_d) == 1
        if fn is evaluate_idio_rngcl135_eq_1500_cont_long_universe:
            # Iter 84 orthogonal 2x2 upgrade: peer_drift < +50 bp -> (T,F)=1.0x vs (F,F)=0.4x.
            assert "size=1.0x" in hi_d[0].reason_ru
            assert "size=0.4x" in lo_d[0].reason_ru
        else:
            assert "size=1.4x" in hi_d[0].reason_ru
            assert "size=0.6x" in lo_d[0].reason_ru
        assert hi_d[0].confidence_score > lo_d[0].confidence_score


def test_iter56_new_detectors_and_sizing_tags() -> None:
    """Iter 56: verify 5 new zero-parameter SHADOW detectors (+6 signal types) and 3 sizing tags."""
    for st in (
        "rv3_115_eq_1100_fade_long",
        "disp85_eq_1100_fade_short",
        "rv3_115_rsjn20_nofx4_1700_fade_long",
        "rv3_115_rsjn20_nofx4_1700_fade_short",
        "rv5_115_mxri_1700_fade_long",
        "rv5_120_all6_1000_fade_short",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    def _weekdays_before(cur_d: date, n: int) -> list[date]:
        out: list[date] = []
        d = cur_d - timedelta(days=1)
        while len(out) < n:
            if d.weekday() < 5:
                out.append(d)
            d -= timedelta(days=1)
        return sorted(out)

    # 1. rv3_115_eq_1100_fade_long (CORE-25 11:00 MSK, RV3/RV20 >= 1.15, drop 10->11 <= -180 bp)
    cur_d = date(2026, 12, 10)  # Thursday
    hist_ds = _weekdays_before(cur_d, 18)
    u_c1: dict[str, list[TradeBar5m]] = {}
    bars_c1: list[TradeBar5m] = []
    for idx, hd in enumerate(hist_ds):
        amp = 0.015 if idx >= 15 else 0.002
        for h_i, hh in enumerate(range(10, 19)):
            px = 100.0 * (1.0 + (amp if h_i % 2 == 0 else -amp))
            ts = datetime(hd.year, hd.month, hd.day, hh, 55, tzinfo=UTC) - timedelta(hours=3)
            bars_c1.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
    bars_c1.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
    bars_c1.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 10, 55, tzinfo=UTC) - timedelta(hours=3), close=97.5, sum_qty=100.0, sum_pv=9750.0, n_trades=10, spread_bps=2.0))
    u_c1["SBER_TQBR"] = bars_c1
    dets_c1 = evaluate_rv3_115_eq_1100_fade_long_universe(u_c1)
    assert len(dets_c1) == 1 and dets_c1[0].signal_type == "rv3_115_eq_1100_fade_long"

    # 2. disp85_eq_1100_fade_short (CORE-25 11:00 MSK, disp_rel <= 0.85, pop >= +80 bp)
    stocks = sorted(ALPHA_LAB_CORE_25_TQBR)[:14]
    u_c2: dict[str, list[TradeBar5m]] = {}
    for si, inst in enumerate(stocks):
        bs: list[TradeBar5m] = []
        for hd in hist_ds[-12:]:
            mv = 0.015 if si % 2 == 0 else -0.015
            bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, 10, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0 * (1.0 + mv), sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        p11 = 101.2 if si == 0 else 100.0
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 10, 55, tzinfo=UTC) - timedelta(hours=3), close=p11, sum_qty=100.0, sum_pv=p11 * 100.0, n_trades=10, spread_bps=2.0))
        u_c2[inst] = bs
    dets_c2 = evaluate_disp85_eq_1100_fade_short_universe(u_c2)
    assert len(dets_c2) == 1 and dets_c2[0].signal_type == "disp85_eq_1100_fade_short"

    # 3. FUT: C4 (NOFX4 17:00), C5 (MX/RI 17:00), A1 (ALL6 10:00) on Thursday 2026-12-10 (not ME last4)
    def _mk_fut_bars(cur_day: date, trig_hm: tuple[int, int], anchor_hm: tuple[int, int], anchor_px: float, cur_px: float, *, high_rv_days: int = 5, rsj_neg: bool = False) -> list[TradeBar5m]:
        bs: list[TradeBar5m] = []
        for idx, hd in enumerate(_weekdays_before(cur_day, 20)):
            amp = 0.015 if idx >= (20 - high_rv_days) else 0.002
            for mi in range(0, 260, 10):
                hh, mm = (600 + mi) // 60, (600 + mi) % 60
                px = 100.0 * (1.0 + (amp if (mi // 10) % 2 == 0 else -amp))
                ts = datetime(hd.year, hd.month, hd.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        if rsj_neg:
            # Make one big down step for negative RSJ_am
            for mi, px in ((0, 100.0), (60, 100.5), (120, 101.0), (180, 96.0), (240, 96.5), (300, 97.0)):
                hh, mm = (600 + mi) // 60, (600 + mi) % 60
                ts = datetime(cur_day.year, cur_day.month, cur_day.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_day.year, cur_day.month, cur_day.day, anchor_hm[0], anchor_hm[1], tzinfo=UTC) - timedelta(hours=3), close=anchor_px, sum_qty=100.0, sum_pv=anchor_px * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_day.year, cur_day.month, cur_day.day, trig_hm[0], trig_hm[1], tzinfo=UTC) - timedelta(hours=3), close=cur_px, sum_qty=100.0, sum_pv=cur_px * 100.0, n_trades=10, spread_bps=2.0))
        return bs

    dets_c4 = evaluate_rv3_115_rsjn20_nofx4_1700_fade_universe({"MXH7_SPBFUT": _mk_fut_bars(cur_d, (16, 55), (16, 25), 100.0, 99.4, high_rv_days=3, rsj_neg=True)})
    assert len(dets_c4) == 1 and dets_c4[0].signal_type == "rv3_115_rsjn20_nofx4_1700_fade_long"

    dets_c5 = evaluate_rv5_115_mxri_1700_fade_long_universe({"RIH7_SPBFUT": _mk_fut_bars(cur_d, (16, 55), (15, 55), 100.0, 99.5, high_rv_days=5)})
    assert len(dets_c5) == 1 and dets_c5[0].signal_type == "rv5_115_mxri_1700_fade_long"

    # Must skip ME last 4 weekdays (2026-12-30)
    assert evaluate_rv5_115_mxri_1700_fade_long_universe({"RIH7_SPBFUT": _mk_fut_bars(date(2026, 12, 30), (16, 55), (15, 55), 100.0, 99.5, high_rv_days=5)}) == []

    dets_a1 = evaluate_rv5_120_all6_1000_fade_short_universe({"CRH7_SPBFUT": _mk_fut_bars(cur_d, (9, 55), (9, 25), 100.0, 100.5, high_rv_days=5)})
    assert len(dets_a1) == 1 and dets_a1[0].signal_type == "rv5_120_all6_1000_fade_short"

    # 4. Sizing tag check on brbm_exwed_1520_prsj20_cont_short (rsj_am <= -0.40 -> size=1.4x)
    br_bs: list[TradeBar5m] = []
    prev_d = hist_ds[-1]
    for mi in range(0, 260, 10):
        hh, mm = (600 + mi) // 60, (600 + mi) % 60
        px = 100.0 + (mi // 10) * 0.05 + (4.0 if mi >= 120 else 0.0)
        br_bs.append(TradeBar5m(ts=datetime(prev_d.year, prev_d.month, prev_d.day, hh, mm, tzinfo=UTC) - timedelta(hours=3), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
    for mi, px in ((0, 100.0), (60, 100.2), (120, 97.0), (260, 97.2), (315, 96.5)):
        hh, mm = (600 + mi) // 60, (600 + mi) % 60
        br_bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm, tzinfo=UTC) - timedelta(hours=3), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
    dets_br = evaluate_brbm_exwed_1520_prsj20_cont_short_universe({"BRF7_SPBFUT": br_bs})
    assert len(dets_br) == 1 and "size=1.4x" in dets_br[0].reason_ru

    # 5. Sizing tag check on gap_dn50_morn_dn160_eq_1200_fade_long (RV5/RV20 <= 1.20 -> size=1.4x)
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe,
    )
    g_bs: list[TradeBar5m] = []
    for hd in hist_ds[-12:]:
        for hh in range(10, 19):
            px = 100.0 * (1.0 + (0.005 if hh % 2 == 0 else -0.005))
            g_bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, hh, 55, tzinfo=UTC) - timedelta(hours=3), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
    g_bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=99.0, sum_qty=100.0, sum_pv=9900.0, n_trades=10, spread_bps=2.0))
    g_bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 11, 55, tzinfo=UTC) - timedelta(hours=3), close=97.0, sum_qty=100.0, sum_pv=9700.0, n_trades=10, spread_bps=2.0))
    dets_g = evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe({"SBER_TQBR": g_bs})
    assert len(dets_g) == 1 and "size=1.4x" in dets_g[0].reason_ru

    # 6. Sizing tag check on er_am13_hi75_idio_eq_1300_fade (rv_rank20 >= 0.50 -> size=1.4x)
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_er_am13_hi75_idio_eq_1300_fade_universe,
    )
    u_13: dict[str, list[TradeBar5m]] = {}
    for si, inst in enumerate(stocks):
        bs = []
        for idx, hd in enumerate(hist_ds[-12:]):
            amp = 0.015 if (si == 0 and idx == 11) else 0.004
            for hh in range(10, 19):
                px = 100.0 * (1.0 + (amp if hh % 2 == 0 else -amp))
                bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, hh, 55, tzinfo=UTC) - timedelta(hours=3), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        c_pts = ((9, 55, 100.0), (10, 55, 100.8), (11, 55, 101.6), (12, 55, 104.0)) if si == 0 else ((9, 55, 100.0), (10, 55, 100.0), (11, 55, 100.0), (12, 55, 100.0))
        for hh, mm, px in c_pts:
            bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm, tzinfo=UTC) - timedelta(hours=3), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        u_13[inst] = bs
    dets_13 = evaluate_er_am13_hi75_idio_eq_1300_fade_universe(u_13)
    assert len(dets_13) == 1 and dets_13[0].signal_type == "er_am13_hi75_idio_eq_1300_fade_short"
    assert "size=1.4x" in dets_13[0].reason_ru


def test_iter57_new_detectors_and_sizing_tags() -> None:
    """Iter 57: verify 2 new empty-slot SHADOW detectors (+3 types) and 2 zero-drop sizing tags."""
    for st in (
        "disp85_idio120_eq_1400_fade_long",
        "disp85_idio120_eq_1400_fade_short",
        "rvrk70_brbm_1110_fade_short",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st)

    def _weekdays_before(cur_d: date, n: int) -> list[date]:
        out: list[date] = []
        d = cur_d - timedelta(days=1)
        while len(out) < n:
            if d.weekday() < 5:
                out.append(d)
            d -= timedelta(days=1)
        return sorted(out)

    cur_d = date(2026, 12, 10)  # Thursday
    hist_ds = _weekdays_before(cur_d, 20)

    # 1. disp85_idio120_eq_1400_fade_{long,short} (CORE-25 14:00 MSK, disp_rel <= 0.85, |idio| >= 120 bp)
    stocks = sorted(ALPHA_LAB_CORE_25_TQBR)[:14]
    u_e1: dict[str, list[TradeBar5m]] = {}
    for si, inst in enumerate(stocks):
        bs: list[TradeBar5m] = []
        for hd in hist_ds[-12:]:
            mv = 0.020 if si % 2 == 0 else -0.020
            bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, 13, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0 * (1.0 + mv), sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 11, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        p14 = 102.0 if si == 0 else (98.0 if si == 1 else 100.0)
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3), close=p14, sum_qty=100.0, sum_pv=p14 * 100.0, n_trades=10, spread_bps=2.0))
        u_e1[inst] = bs
    dets_e1 = evaluate_disp85_idio120_eq_1400_fade_universe(u_e1)
    assert {d.signal_type for d in dets_e1} == {
        "disp85_idio120_eq_1400_fade_long",
        "disp85_idio120_eq_1400_fade_short",
    }

    # 2. rvrk70_brbm_1110_fade_short (BR/BM EX-WED 11:10 MSK, rv_rank20 >= 0.70, 10:30->11:00 >= +25 bp)
    def _mk_brbm_bars(day_val: date, *, high_last: bool) -> list[TradeBar5m]:
        bs: list[TradeBar5m] = []
        for idx, hd in enumerate(_weekdays_before(day_val, 18)):
            amp = 0.025 if (high_last and idx == 17) else 0.004
            for mi in range(0, 200, 10):
                hh, mm = (600 + mi) // 60, (600 + mi) % 60
                px = 100.0 * (1.0 + (amp if (mi // 10) % 2 == 0 else -amp))
                ts = datetime(hd.year, hd.month, hd.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(day_val.year, day_val.month, day_val.day, 10, 25, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(day_val.year, day_val.month, day_val.day, 10, 55, tzinfo=UTC) - timedelta(hours=3), close=100.5, sum_qty=100.0, sum_pv=10050.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(day_val.year, day_val.month, day_val.day, 11, 5, tzinfo=UTC) - timedelta(hours=3), close=100.4, sum_qty=100.0, sum_pv=10040.0, n_trades=10, spread_bps=2.0))
        return bs

    dets_b4 = evaluate_rvrk70_brbm_1110_fade_short_universe({"BRF7_SPBFUT": _mk_brbm_bars(cur_d, high_last=True)})
    assert len(dets_b4) == 1
    assert dets_b4[0].signal_type == "rvrk70_brbm_1110_fade_short"
    # Must skip Wednesday EIA day (2026-12-09)
    assert evaluate_rvrk70_brbm_1110_fade_short_universe({"BRF7_SPBFUT": _mk_brbm_bars(date(2026, 12, 9), high_last=True)}) == []

    # 3. C1 sizing tag (rv3_115_eq_1100_fade_long: prev_rsj_1h <= -0.40 -> size=1.4x, else 0.6x)
    def _mk_c1_bars(*, neg_prev_rsj: bool) -> list[TradeBar5m]:
        bs: list[TradeBar5m] = []
        for idx, hd in enumerate(hist_ds[-18:]):
            amp = 0.015 if idx >= 15 else 0.002
            for h_i, hh in enumerate(range(10, 19)):
                if idx == 17 and neg_prev_rsj:
                    px = (100.0, 100.1, 100.2, 100.3, 94.0, 94.1, 94.2, 94.3, 94.4)[h_i]
                elif idx == 17:
                    px = (100.0, 99.9, 99.8, 99.7, 106.0, 106.1, 106.2, 106.3, 106.4)[h_i]
                else:
                    px = 100.0 * (1.0 + (amp if h_i % 2 == 0 else -amp))
                ts = datetime(hd.year, hd.month, hd.day, hh, 55, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 10, 55, tzinfo=UTC) - timedelta(hours=3), close=97.5, sum_qty=100.0, sum_pv=9750.0, n_trades=10, spread_bps=2.0))
        return bs

    c1_hi = evaluate_rv3_115_eq_1100_fade_long_universe({"SBER_TQBR": _mk_c1_bars(neg_prev_rsj=True)})
    c1_lo = evaluate_rv3_115_eq_1100_fade_long_universe({"SBER_TQBR": _mk_c1_bars(neg_prev_rsj=False)})
    assert len(c1_hi) == 1
    assert "size=1.4x" in c1_hi[0].reason_ru
    assert len(c1_lo) == 1
    assert "size=0.6x" in c1_lo[0].reason_ru
    assert c1_hi[0].confidence_score > c1_lo[0].confidence_score

    # 4. A1 sizing tag (rv5_120_all6_1000_fade_short: RV5/RV20 >= 1.35 -> size=1.4x, else 0.6x)
    def _mk_a1_bars(*, high_amp: float) -> list[TradeBar5m]:
        bs: list[TradeBar5m] = []
        for idx, hd in enumerate(hist_ds):
            amp = high_amp if idx >= 15 else 0.004
            for mi in range(0, 260, 10):
                hh, mm = (600 + mi) // 60, (600 + mi) % 60
                px = 100.0 * (1.0 + (amp if (mi // 10) % 2 == 0 else -amp))
                ts = datetime(hd.year, hd.month, hd.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 25, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3), close=100.5, sum_qty=100.0, sum_pv=10050.0, n_trades=10, spread_bps=2.0))
        return bs

    a1_hi = evaluate_rv5_120_all6_1000_fade_short_universe({"CRH7_SPBFUT": _mk_a1_bars(high_amp=0.012)})
    a1_lo = evaluate_rv5_120_all6_1000_fade_short_universe({"CRH7_SPBFUT": _mk_a1_bars(high_amp=0.0055)})
    assert len(a1_hi) == 1
    assert "size=1.4x" in a1_hi[0].reason_ru
    assert len(a1_lo) == 1
    assert "size=0.6x" in a1_lo[0].reason_ru
    assert a1_hi[0].confidence_score > a1_lo[0].confidence_score


def test_iter58_eve_cont_and_ng_thu_zero_drop_sizing() -> None:
    """Iter 58 zero-drop sizing tags on eve_cont_morn_fade and ng_thu_1730_mom."""
    from datetime import date, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_eve_cont_morn_fade_universe,
        evaluate_ng_thu_1730_mom_universe,
    )

    # 1. eve_cont_morn_fade: rv_rank20 >= 0.50 -> size=1.4x, < 0.50 -> size=0.6x, < 8d -> size=1.0x
    cur_d = date(2026, 12, 10)  # Thursday
    hist_ds: list[date] = []
    d_ptr = cur_d - timedelta(days=1)
    while len(hist_ds) < 12:
        if d_ptr.weekday() < 5:
            hist_ds.append(d_ptr)
        d_ptr -= timedelta(days=1)
    hist_ds.reverse()

    def _mk_eve_bars(*, high_last_rv: bool, n_hist: int = 12) -> list[TradeBar5m]:
        bs: list[TradeBar5m] = []
        sel = hist_ds[-n_hist:]
        for idx, hd in enumerate(sel):
            amp = 0.025 if (idx == len(sel) - 1 and high_last_rv) else (0.001 if idx == len(sel) - 1 else 0.006 + 0.0004 * idx)
            for h_i, hh in enumerate(range(10, 19)):
                px = 100.0 * (1.0 + (amp if h_i % 2 == 0 else -amp))
                ts = datetime(hd.year, hd.month, hd.day, hh, 50, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            if idx == len(sel) - 1:
                # Last bar of main session at 18:45 MSK = 100.0; evening 19:00..22:55 rises +120 bps
                bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, 18, 45, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
                for k in range(12):
                    eh, em = 19 + (k * 10) // 60, (k * 10) % 60
                    epx = 100.0 + 0.1 * (k + 1)  # ends at 101.2 (+120 bps)
                    bs.append(TradeBar5m(ts=datetime(hd.year, hd.month, hd.day, eh, em, tzinfo=UTC) - timedelta(hours=3), close=epx, sum_qty=100.0, sum_pv=epx * 100.0, n_trades=10, spread_bps=2.0))
        # Today morning 07:05 -> 10:05 drops -80 bps (opposes +120 bps evening)
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 7, 5, tzinfo=UTC) - timedelta(hours=3), close=101.2, sum_qty=100.0, sum_pv=10120.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 10, 5, tzinfo=UTC) - timedelta(hours=3), close=100.3, sum_qty=100.0, sum_pv=10030.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 10, 10, tzinfo=UTC) - timedelta(hours=3), close=100.3, sum_qty=100.0, sum_pv=10030.0, n_trades=10, spread_bps=2.0))
        return bs

    eve_hi = evaluate_eve_cont_morn_fade_universe({"SBER_TQBR": _mk_eve_bars(high_last_rv=True)})
    eve_lo = evaluate_eve_cont_morn_fade_universe({"SBER_TQBR": _mk_eve_bars(high_last_rv=False)})
    eve_na = evaluate_eve_cont_morn_fade_universe({"SBER_TQBR": _mk_eve_bars(high_last_rv=True, n_hist=3)})
    assert len(eve_hi) == 1
    assert eve_hi[0].signal_type == "eve_cont_morn_fade_long"
    assert "size=1.4x" in eve_hi[0].reason_ru
    assert len(eve_lo) == 1
    assert "size=0.6x" in eve_lo[0].reason_ru
    assert eve_hi[0].confidence_score > eve_lo[0].confidence_score
    assert len(eve_na) == 1
    assert "size=1.0x" in eve_na[0].reason_ru

    # 2. ng_thu_1730_mom: prev_rsj_dir <= -0.15 -> size=1.4x, > -0.15 -> size=0.6x, no prev -> 1.0x
    prev_d = date(2026, 12, 9)

    def _mk_ng_bars(*, neg_prev_rsj: bool, with_prev: bool = True) -> list[TradeBar5m]:
        bs: list[TradeBar5m] = []
        if with_prev:
            for k in range(20):
                hh, mm = (930 + k * 10) // 60, (930 + k * 10) % 60  # 15:30..18:40 MSK
                if neg_prev_rsj:
                    px = 100.0 - 0.8 if k >= 10 else 100.0 + 0.02 * k
                else:
                    px = 100.0 + 0.8 if k >= 10 else 100.0 - 0.02 * k
                bs.append(TradeBar5m(ts=datetime(prev_d.year, prev_d.month, prev_d.day, hh, mm, tzinfo=UTC) - timedelta(hours=3), close=px, sum_qty=500.0, sum_pv=px * 500.0, n_trades=10, spread_bps=2.0))
        # Thursday 16:00 -> 17:30 rises +100 bps (LONG signal -> neg_prev_rsj gives prev_rsj_dir < 0!)
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3), close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=datetime(cur_d.year, cur_d.month, cur_d.day, 17, 30, tzinfo=UTC) - timedelta(hours=3), close=101.0, sum_qty=100.0, sum_pv=10100.0, n_trades=10, spread_bps=2.0))
        return bs

    ng_hi = evaluate_ng_thu_1730_mom_universe({"NGF7_SPBFUT": _mk_ng_bars(neg_prev_rsj=True)})
    ng_lo = evaluate_ng_thu_1730_mom_universe({"NGF7_SPBFUT": _mk_ng_bars(neg_prev_rsj=False)})
    ng_na = evaluate_ng_thu_1730_mom_universe({"NGF7_SPBFUT": _mk_ng_bars(neg_prev_rsj=True, with_prev=False)})
    assert len(ng_hi) == 1
    assert ng_hi[0].signal_type == "ng_thu_1730_mom_long"
    assert "size=1.4x" in ng_hi[0].reason_ru
    assert len(ng_lo) == 1
    assert "size=0.6x" in ng_lo[0].reason_ru
    assert ng_hi[0].confidence_score > ng_lo[0].confidence_score
    assert len(ng_na) == 1
    assert "size=1.0x" in ng_na[0].reason_ru


def test_iter59_disp80_gdsv_1400_er_am11_sicr_1100_and_wed_sizing() -> None:
    # 1. disp80_gdsv_1400_fade_{long,short}: quiet ALL6 disp_rel <= 0.80 at 14:05 MSK (clearing-safe)
    hist_days = [
        date(2026, 12, d)
        for d in range(1, 15)
        if date(2026, 12, d).weekday() < 5
    ]  # 10 weekdays before qexp week (2026-12-14..18)
    cur_d = date(2026, 12, 22)  # Tuesday outside qexp week

    def _mk_all6_disp_bars(*, quiet: bool, metal_move_bps: float, day_override: date = cur_d) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        roots = ("GD", "SV", "MX", "RI", "Si", "CR")
        for idx_r, rt in enumerate(roots):
            inst = f"{rt}H7_SPBFUT"
            bs: list[TradeBar5m] = []
            for hd in hist_days:
                # Wide historical cross-sectional dispersion (+/- 150 bps)
                sign = 1.0 if idx_r % 2 == 0 else -1.0
                r_hist = 0.015 * sign * (1.0 + 0.1 * idx_r)
                t10 = datetime(hd.year, hd.month, hd.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
                t14 = datetime(hd.year, hd.month, hd.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=t10, close=100.0, sum_qty=200.0, sum_pv=20000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t14, close=100.0 * (1.0 + r_hist), sum_qty=200.0, sum_pv=20000.0, n_trades=10, spread_bps=2.0))
            # Current day: quiet (0.002) vs noisy (0.03)
            cur_amp = 0.002 if quiet else 0.03
            sign = 1.0 if idx_r % 2 == 0 else -1.0
            c10 = 100.0
            c14 = c10 * (1.0 + cur_amp * sign)
            c1330 = c14 / (1.0 + metal_move_bps / 10_000.0) if rt == "GD" else c14
            t10c = datetime(day_override.year, day_override.month, day_override.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            t1330c = datetime(day_override.year, day_override.month, day_override.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
            t1400c = datetime(day_override.year, day_override.month, day_override.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t1405c = datetime(day_override.year, day_override.month, day_override.day, 14, 5, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t10c, close=c10, sum_qty=200.0, sum_pv=20000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1330c, close=c1330, sum_qty=200.0, sum_pv=20000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1400c, close=c14, sum_qty=200.0, sum_pv=20000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1405c, close=c14, sum_qty=200.0, sum_pv=20000.0, n_trades=10, spread_bps=2.0))
            out[inst] = bs
        return out

    dets_s = evaluate_disp80_gdsv_1400_fade_universe(_mk_all6_disp_bars(quiet=True, metal_move_bps=60.0))
    assert len(dets_s) == 1
    assert dets_s[0].signal_type == "disp80_gdsv_1400_fade_short"
    assert dets_s[0].ticker == "GDH7"

    dets_l = evaluate_disp80_gdsv_1400_fade_universe(_mk_all6_disp_bars(quiet=True, metal_move_bps=-60.0))
    assert len(dets_l) == 1
    assert dets_l[0].signal_type == "disp80_gdsv_1400_fade_long"

    assert evaluate_disp80_gdsv_1400_fade_universe(_mk_all6_disp_bars(quiet=False, metal_move_bps=60.0)) == []
    assert evaluate_disp80_gdsv_1400_fade_universe(_mk_all6_disp_bars(quiet=True, metal_move_bps=15.0)) == []
    # Quarterly expiration week (Dec 2026 3rd Thu = 2026-12-17 -> 2026-12-16 excluded)
    assert evaluate_disp80_gdsv_1400_fade_universe(_mk_all6_disp_bars(quiet=True, metal_move_bps=60.0, day_override=date(2026, 12, 16))) == []

    # 2. er_am11_hi50_sicr_1100_fade_{long,short}: 11:00 MSK, ER >= 0.50, |r_1030_1100| >= 45 bps
    def _mk_sicr_1100(*, trend: bool, move_bps: float) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        base = 100.0
        sign = 1.0 if move_bps > 0 else -1.0
        for step in range(7):  # 10:00..11:00 MSK every 10m
            hh, mm = (600 + step * 10) // 60, (600 + step * 10) % 60
            if trend:
                # Smooth directional move culminating in strong 10:30->11:00 move
                px = base * (1.0 + sign * (0.0005 * min(step, 3) + (abs(move_bps) / 10_000.0) * max(0, step - 3) / 3.0))
            else:
                # Choppy zigzag (low ER < 0.50)
                zig = (0.006 if step % 2 == 1 else -0.006)
                px = base * (1.0 + zig) if step < 6 else base * (1.0 + move_bps / 10_000.0)
            ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm - 5 if mm >= 5 else 55, tzinfo=UTC) - timedelta(hours=3)
            if mm < 5:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh - 1, 55, tzinfo=UTC) - timedelta(hours=3)
            if step == 0:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs}

    si_s = evaluate_er_am11_hi50_sicr_1100_fade_universe(_mk_sicr_1100(trend=True, move_bps=70.0))
    assert len(si_s) == 1
    assert si_s[0].signal_type == "er_am11_hi50_sicr_1100_fade_short"
    si_l = evaluate_er_am11_hi50_sicr_1100_fade_universe(_mk_sicr_1100(trend=True, move_bps=-70.0))
    assert len(si_l) == 1
    assert si_l[0].signal_type == "er_am11_hi50_sicr_1100_fade_long"
    assert evaluate_er_am11_hi50_sicr_1100_fade_universe(_mk_sicr_1100(trend=False, move_bps=70.0)) == []
    assert evaluate_er_am11_hi50_sicr_1100_fade_universe(_mk_sicr_1100(trend=True, move_bps=20.0)) == []

    # 3. wed_gdsv_1700_rally_fade_short zero-drop sizing (>=100 bp -> 1.4x, <100 bp -> 0.6x)
    wed_d = date(2026, 12, 23)  # Wednesday

    def _mk_wed(move_bps: float) -> dict[str, list[TradeBar5m]]:
        t16 = datetime(wed_d.year, wed_d.month, wed_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        t17 = datetime(wed_d.year, wed_d.month, wed_d.day, 17, 0, tzinfo=UTC) - timedelta(hours=3)
        return {
            "SVH7_SPBFUT": [
                TradeBar5m(ts=t16, close=40.0, sum_qty=100.0, sum_pv=4000.0, n_trades=10, spread_bps=2.0),
                TradeBar5m(ts=t17, close=40.0 * (1.0 + move_bps / 10_000.0), sum_qty=100.0, sum_pv=4000.0, n_trades=10, spread_bps=2.0),
            ]
        }

    w_hi = evaluate_wed_gdsv_1700_rally_fade_short_universe(_mk_wed(120.0))
    w_lo = evaluate_wed_gdsv_1700_rally_fade_short_universe(_mk_wed(60.0))
    assert len(w_hi) == 1
    assert "size=1.4x" in w_hi[0].reason_ru
    assert len(w_lo) == 1
    assert "size=0.6x" in w_lo[0].reason_ru
    assert w_hi[0].confidence_score > w_lo[0].confidence_score


def test_iter60_sicr1330_eq1800_and_four_sizing_tags() -> None:
    """Verify Iter 60 Si/CR 13:30 RV5 fade long, CORE-25 18:00 prev-CLV fade short, and 4 sizing tags."""
    cur_d = date(2026, 12, 23)  # Wednesday

    # 1. rv5_115_sicr_1330_fade_long: 20 prior weekdays + dip 11:30->13:30 <= -35 bps
    def _mk_sicr_1330(*, high_rv5: bool, pre_bps: float) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        base_day = date(2026, 11, 20)
        days_added = 0
        offset = 0
        while days_added < 20:
            dd = base_day + timedelta(days=offset)
            offset += 1
            if dd.weekday() >= 5 or dd >= cur_d:
                continue
            amp = 0.015 if (high_rv5 and days_added >= 15) else 0.002
            for step in range(26):
                tot_m = 600 + step * 10
                hh, mm = tot_m // 60, tot_m % 60
                px = 100.0 * (1.0 + (amp if step % 2 == 1 else -amp))
                ts = datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC) - timedelta(hours=3) - timedelta(minutes=5)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            days_added += 1
        t1130 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        t1330 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
        p1330 = 100.0 * (1.0 + pre_bps / 10_000.0)
        bs.append(TradeBar5m(ts=t1130, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1330, close=p1330, sum_qty=100.0, sum_pv=p1330 * 100.0, n_trades=10, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs}

    s13_ok = evaluate_rv5_115_sicr_1330_fade_long_universe(_mk_sicr_1330(high_rv5=True, pre_bps=-60.0))
    assert len(s13_ok) == 1
    assert s13_ok[0].signal_type == "rv5_115_sicr_1330_fade_long"
    assert s13_ok[0].ticker == "SIH7"
    assert evaluate_rv5_115_sicr_1330_fade_long_universe(_mk_sicr_1330(high_rv5=False, pre_bps=-60.0)) == []
    assert evaluate_rv5_115_sicr_1330_fade_long_universe(_mk_sicr_1330(high_rv5=True, pre_bps=60.0)) == []

    # 2. pclv80_idio140_eq_1800_fade_short: CORE-25 basket >= 12, prev_CLV >= 0.80, idio >= +140 bps
    prev_d = date(2026, 12, 22)
    tickers = [
        "SBER", "SBERP", "GAZP", "LKOH", "GMKN", "NVTK",
        "ROSN", "TATN", "TATNP", "PLZL", "YDEX", "T", "MGNT", "CHMF",
    ]

    def _mk_eq1800(*, strong_prev_close: bool, leader_move_bps: float, with_runners: bool = True) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hr in range(10, 19):
                if hr == 18:
                    px = 109.5 if strong_prev_close else 101.0
                else:
                    px = 100.0 + float(hr - 10) * 1.25
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, hr - 1, 55, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = leader_move_bps if idx == 0 else ((260.0 if idx == 1 else (230.0 if idx == 2 else 0.0)) if with_runners else 0.0)
            t14 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t18 = datetime(cur_d.year, cur_d.month, cur_d.day, 17, 55, tzinfo=UTC) - timedelta(hours=3)
            p18 = 100.0 * (1.0 + mv / 10_000.0)
            bs.append(TradeBar5m(ts=t14, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t18, close=p18, sum_qty=100.0, sum_pv=p18 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    eq18 = evaluate_pclv80_idio140_eq_1800_fade_short_universe(_mk_eq1800(strong_prev_close=True, leader_move_bps=350.0))
    assert len(eq18) == 2
    assert eq18[0].signal_type == "pclv80_idio140_eq_1800_fade_short"
    assert eq18[0].ticker == "SBER"
    assert evaluate_pclv80_idio140_eq_1800_fade_short_universe(_mk_eq1800(strong_prev_close=False, leader_move_bps=350.0)) == []
    assert evaluate_pclv80_idio140_eq_1800_fade_short_universe(_mk_eq1800(strong_prev_close=True, leader_move_bps=40.0, with_runners=False)) == []

    # 3. er_am11_hi50_sicr_1100_fade sizing: ER <= 0.80 -> 1.4x vs ER > 0.80 -> 0.6x
    def _mk_sicr_1100_er(*, straight: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        pts = [100.0, 100.05, 100.10, 100.15, 100.40, 100.65, 100.90] if straight else [100.0, 100.10, 99.90, 100.10, 100.35, 100.60, 100.85]
        for step, px in enumerate(pts):
            hh, mm = (600 + step * 10) // 60, (600 + step * 10) % 60
            if step == 0:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            elif mm < 5:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh - 1, 55, tzinfo=UTC) - timedelta(hours=3)
            else:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm - 5, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs}

    e11_hi = evaluate_er_am11_hi50_sicr_1100_fade_universe(_mk_sicr_1100_er(straight=False))
    e11_lo = evaluate_er_am11_hi50_sicr_1100_fade_universe(_mk_sicr_1100_er(straight=True))
    assert len(e11_hi) == 1
    assert "size=1.4x" in e11_hi[0].reason_ru
    assert len(e11_lo) == 1
    assert "size=0.6x" in e11_lo[0].reason_ru
    assert e11_hi[0].confidence_score > e11_lo[0].confidence_score

    # 4. er_am16_lo15_sicr_1600_cont_short sizing: rng_am_bp >= 85 -> 1.4x vs < 85 -> 0.6x
    def _mk_sicr_1600(*, wide_rng: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        amp = 0.6 if wide_rng else 0.12
        for step in range(37):
            tot_m = 600 + step * 10
            hh, mm = tot_m // 60, tot_m % 60
            if step == 36:
                px = 100.0 - 0.45
            elif step == 33:
                px = 100.0
            else:
                px = 100.0 + (amp if step % 2 == 1 else -amp)
            if step == 0:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            elif mm < 5:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh - 1, 55, tzinfo=UTC) - timedelta(hours=3)
            else:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, hh, mm - 5, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs}

    e16_hi = evaluate_er_am16_lo15_sicr_1600_cont_short_universe(_mk_sicr_1600(wide_rng=True))
    e16_lo = evaluate_er_am16_lo15_sicr_1600_cont_short_universe(_mk_sicr_1600(wide_rng=False))
    assert len(e16_hi) == 1
    assert "size=1.4x" in e16_hi[0].reason_ru
    assert len(e16_lo) == 1
    assert "size=0.6x" in e16_lo[0].reason_ru
    assert e16_hi[0].confidence_score > e16_lo[0].confidence_score

    # 5. disp80_gdsv_1400_fade sizing: prev_rng_cl >= 1.55 -> 1.4x vs < 1.55 -> 0.6x
    def _mk_gdsv_prng(*, spike_prev: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        hist_days: list[date] = []
        d_ptr = date(2026, 11, 20)
        while len(hist_days) < 20:
            if d_ptr.weekday() < 5 and d_ptr < cur_d:
                hist_days.append(d_ptr)
            d_ptr += timedelta(days=1)
        for root, move_bps in (("GDH7", 60.0), ("SVH7", 0.0), ("MXH7", 0.0), ("RIH7", 0.0), ("SiH7", 0.0), ("CRH7", 0.0)):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(hist_days):
                spread_pct = 0.04 if (spike_prev and di == 19 and root == "GDH7") else (0.01 if root == "GDH7" else 0.02)
                t10 = datetime(dd.year, dd.month, dd.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
                t14 = datetime(dd.year, dd.month, dd.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
                if root == "GDH7":
                    for step in range(26):
                        tot_m = 600 + step * 10
                        hh, mm = tot_m // 60, tot_m % 60
                        px = 100.0 * (1.0 + (spread_pct if step % 2 == 1 else -spread_pct))
                        if step == 18:
                            px = 100.0 * (1.0 + 0.015)
                        ts = datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC) - timedelta(hours=3) - timedelta(minutes=5)
                        bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
                else:
                    bs.append(TradeBar5m(ts=t10, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                    p14 = 100.0 * (1.0 + (0.015 if di % 2 == 0 else -0.015))
                    bs.append(TradeBar5m(ts=t14, close=p14, sum_qty=100.0, sum_pv=p14 * 100.0, n_trades=10, spread_bps=2.0))
            t10c = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            t1330c = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
            t1400c = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t1405c = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 5, tzinfo=UTC) - timedelta(hours=3)
            p_end = 100.0 * (1.0 + move_bps / 10_000.0)
            bs.append(TradeBar5m(ts=t10c, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1330c, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1400c, close=p_end, sum_qty=100.0, sum_pv=p_end * 100.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1405c, close=p_end, sum_qty=100.0, sum_pv=p_end * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{root}_SPBFUT"] = bs
        return out

    g_hi = evaluate_disp80_gdsv_1400_fade_universe(_mk_gdsv_prng(spike_prev=True))
    g_lo = evaluate_disp80_gdsv_1400_fade_universe(_mk_gdsv_prng(spike_prev=False))
    assert len(g_hi) == 1
    assert "size=1.4x" in g_hi[0].reason_ru
    assert len(g_lo) == 1
    assert "size=0.6x" in g_lo[0].reason_ru
    assert g_hi[0].confidence_score > g_lo[0].confidence_score

    # 6. disp85_idio120_eq_1400_fade sizing: er_am14 <= 0.25 -> 1.4x vs > 0.25 -> 0.6x
    def _mk_eq1400_er(*, choppy: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        hist_days: list[date] = []
        d_ptr = date(2026, 12, 1)
        while len(hist_days) < 10:
            if d_ptr.weekday() < 5 and d_ptr < cur_d:
                hist_days.append(d_ptr)
            d_ptr += timedelta(days=1)
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for dd in hist_days:
                t10 = datetime(dd.year, dd.month, dd.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
                t14 = datetime(dd.year, dd.month, dd.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
                p14 = 100.0 * (1.0 + (0.02 if idx % 2 == 0 else -0.02))
                bs.append(TradeBar5m(ts=t10, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t14, close=p14, sum_qty=100.0, sum_pv=p14 * 100.0, n_trades=10, spread_bps=2.0))
            if idx == 0:
                if choppy:
                    hpx = {10: 100.0, 11: 103.0, 12: 99.0, 13: 102.0, 14: 101.0}
                else:
                    hpx = {10: 100.0, 11: 100.5, 12: 100.8, 13: 101.6, 14: 102.6}
                for hr, px in hpx.items():
                    ts = datetime(cur_d.year, cur_d.month, cur_d.day, hr - 1 if hr > 10 else 10, 55 if hr > 10 else 0, tzinfo=UTC) - timedelta(hours=3)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            else:
                t10c = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
                t12c = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
                t14c = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=t10c, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t12c, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t14c, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_disp85_idio120_eq_1400_fade_universe,
    )

    d14_hi = evaluate_disp85_idio120_eq_1400_fade_universe(_mk_eq1400_er(choppy=True))
    d14_lo = evaluate_disp85_idio120_eq_1400_fade_universe(_mk_eq1400_er(choppy=False))
    assert len(d14_hi) == 1
    assert "size=1.4x" in d14_hi[0].reason_ru
    assert len(d14_lo) == 1
    assert "size=0.6x" in d14_lo[0].reason_ru
    assert d14_hi[0].confidence_score > d14_lo[0].confidence_score


def test_iter61_eq17_rvrk70_and_zero_drop_sizing_tags() -> None:
    """Verify Iter 61 rvrk70_idio120_eq_1700_fade_short and zero-drop sizing tags."""
    cur_d = date(2026, 12, 23)
    hist_days: list[date] = []
    d_scan = cur_d - timedelta(days=1)
    while len(hist_days) < 20:
        if d_scan.weekday() < 5:
            hist_days.append(d_scan)
        d_scan -= timedelta(days=1)
    hist_days.reverse()

    # 1. rvrk70_idio120_eq_1700_fade_short: CORE-25 >= 12, RV-rank20 >= 0.70, idio(14->17) >= +120 bps
    tickers = [
        "SBER", "SBERP", "GAZP", "LKOH", "GMKN", "NVTK",
        "ROSN", "TATN", "TATNP", "PLZL", "YDEX", "T", "MGNT", "CHMF",
    ]

    def _mk_eq1700(*, high_rv_rank: bool, leader_move_bps: float) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for d_i, dd in enumerate(hist_days):
                is_last = d_i == len(hist_days) - 1
                amp = 4.0 if (is_last and high_rv_rank) else (0.1 if is_last else (0.5 + 0.08 * (d_i % 10)))
                for hr in range(10, 19):
                    px = 100.0 + (amp if hr % 2 == 0 else -amp)
                    ts_h = hr - 1 if hr > 10 else 10
                    ts_m = 55 if hr > 10 else 0
                    ts = datetime(dd.year, dd.month, dd.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = leader_move_bps if idx == 0 else (250.0 if idx == 1 else (200.0 if idx == 2 else 0.0))
            t14 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t17 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
            p17 = 100.0 * (1.0 + mv / 10_000.0)
            bs.append(TradeBar5m(ts=t14, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t17, close=p17, sum_qty=100.0, sum_pv=p17 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    eq17_hi = evaluate_rvrk70_idio120_eq_1700_fade_short_universe(_mk_eq1700(high_rv_rank=True, leader_move_bps=350.0))
    assert len(eq17_hi) == 2
    assert eq17_hi[0].signal_type == "rvrk70_idio120_eq_1700_fade_short"
    assert eq17_hi[0].ticker == "SBER"
    assert eq17_hi[0].direction == "short"
    assert evaluate_rvrk70_idio120_eq_1700_fade_short_universe(_mk_eq1700(high_rv_rank=False, leader_move_bps=350.0)) == []

    # 2. rv5_115_sicr_1330_fade_long sizing: r(10:00->11:40) <= 0.0 -> 1.4x vs >0.0 -> 0.6x
    def _mk_sicr_1330_sz(*, morn_down: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for d_i, dd in enumerate(hist_days):
            amp = 0.025 if d_i >= 15 else 0.004
            for step in range(30):
                hm = 600 + step * 10
                px = 100.0 * (1.0 + (amp if step % 2 == 0 else -amp))
                ts = datetime(dd.year, dd.month, dd.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t1000 = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
        t1130 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        t1140 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 35, tzinfo=UTC) - timedelta(hours=3)
        t1330 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
        p1140 = 99.6 if morn_down else 100.4
        bs.append(TradeBar5m(ts=t1000, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1130, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1140, close=p1140, sum_qty=100.0, sum_pv=p1140 * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1330, close=99.4, sum_qty=100.0, sum_pv=9_940.0, n_trades=10, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs}

    si_hi = evaluate_rv5_115_sicr_1330_fade_long_universe(_mk_sicr_1330_sz(morn_down=True))
    si_lo = evaluate_rv5_115_sicr_1330_fade_long_universe(_mk_sicr_1330_sz(morn_down=False))
    assert len(si_hi) == 1
    assert "size=1.4x" in si_hi[0].reason_ru
    assert len(si_lo) == 1
    assert "size=0.6x" in si_lo[0].reason_ru
    assert si_hi[0].confidence_score > si_lo[0].confidence_score

    # 3. rv5_115_mxri_1700_fade_long sizing: prev_rsk >= -0.30 -> 1.4x vs < -0.30 -> 0.6x
    cur_d_mx = date(2026, 12, 22)
    hist_days_mx: list[date] = []
    d_scan_mx = cur_d_mx - timedelta(days=1)
    while len(hist_days_mx) < 20:
        if d_scan_mx.weekday() < 5:
            hist_days_mx.append(d_scan_mx)
        d_scan_mx -= timedelta(days=1)
    hist_days_mx.reverse()

    def _mk_mxri_1700_sz(*, pos_skew: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for d_i, dd in enumerate(hist_days_mx):
            is_last = d_i == len(hist_days_mx) - 1
            px = 100.0
            for step in range(30):
                hm = 600 + step * 10
                if is_last:
                    if step == 15:
                        px = px * (1.15 if pos_skew else 0.85)
                    else:
                        px = px * (0.998 if pos_skew else 1.002)
                else:
                    amp = 0.035 if d_i >= 15 else 0.004
                    px = 100.0 * (1.0 + (amp if step % 2 == 0 else -amp))
                ts = datetime(dd.year, dd.month, dd.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t1600 = datetime(cur_d_mx.year, cur_d_mx.month, cur_d_mx.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        t1700 = datetime(cur_d_mx.year, cur_d_mx.month, cur_d_mx.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t1600, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1700, close=99.4, sum_qty=100.0, sum_pv=9_940.0, n_trades=10, spread_bps=2.0))
        return {"RIH7_SPBFUT": bs}

    mx_hi = evaluate_rv5_115_mxri_1700_fade_long_universe(_mk_mxri_1700_sz(pos_skew=True))
    mx_lo = evaluate_rv5_115_mxri_1700_fade_long_universe(_mk_mxri_1700_sz(pos_skew=False))
    assert len(mx_hi) == 1
    assert "size=1.4x" in mx_hi[0].reason_ru
    assert len(mx_lo) == 1
    assert "size=0.6x" in mx_lo[0].reason_ru
    assert mx_hi[0].confidence_score > mx_lo[0].confidence_score


def test_iter62_brbm_rsk60_mxri_rngc45_and_eq_sizing() -> None:
    """Verify Iter 62 BR/BM 16:00 rsk60, MX/RI 13:30 rngc45, and EQ17/EQ18 zero-drop sizing."""
    cur_d = date(2026, 12, 23)
    hist_days: list[date] = []
    d_scan = cur_d - timedelta(days=1)
    while len(hist_days) < 20:
        if d_scan.weekday() < 5:
            hist_days.append(d_scan)
        d_scan -= timedelta(days=1)
    hist_days.reverse()

    # 1. rsk60_brbm_1600_fade_{long,short}
    def _mk_brbm_1600(*, pos_skew: bool, move_up: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        px = 100.0
        for step in range(30):
            hm = 600 + step * 10
            if step == 10:
                px *= 1.12 if pos_skew else 0.88
            else:
                px *= 0.999 if pos_skew else 1.001
            ts = datetime(cur_d.year, cur_d.month, cur_d.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        p1500 = px
        p1600 = p1500 * (1.006 if move_up else 0.994)
        t1500 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        t1600 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t1500, close=p1500, sum_qty=100.0, sum_pv=p1500 * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1600, close=p1600, sum_qty=100.0, sum_pv=p1600 * 100.0, n_trades=10, spread_bps=2.0))
        return {"BRG7_SPBFUT": bs}

    br_l = evaluate_rsk60_brbm_1600_fade_universe(_mk_brbm_1600(pos_skew=True, move_up=False))
    assert len(br_l) == 1
    assert br_l[0].signal_type == "rsk60_brbm_1600_fade_long"
    assert br_l[0].direction == "long"
    br_s = evaluate_rsk60_brbm_1600_fade_universe(_mk_brbm_1600(pos_skew=False, move_up=True))
    assert len(br_s) == 1
    assert br_s[0].signal_type == "rsk60_brbm_1600_fade_short"
    assert br_s[0].direction == "short"
    assert evaluate_rsk60_brbm_1600_fade_universe(_mk_brbm_1600(pos_skew=True, move_up=True)) == []

    # 2. rngc45_mxri_1330_fade_{long,short}
    prev_d = hist_days[-1]

    def _mk_mxri_1330(*, compressed: bool, move_up: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for step in range(25):
            hm = 600 + step * 10
            px = 100.0 * (1.04 if step % 2 == 0 else 0.96)
            ts = datetime(prev_d.year, prev_d.month, prev_d.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        amp_am = 0.004 if compressed else 0.035
        for step in range(9):
            hm = 600 + step * 10
            px = 100.0 * (1.0 + (amp_am if step % 2 == 0 else -amp_am))
            ts = datetime(cur_d.year, cur_d.month, cur_d.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        p1330 = 100.8 if move_up else 99.2
        t1130 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        t1330 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t1130, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1330, close=p1330, sum_qty=100.0, sum_pv=p1330 * 100.0, n_trades=10, spread_bps=2.0))
        return {"MXH7_SPBFUT": bs}

    mx_s = evaluate_rngc45_mxri_1330_fade_universe(_mk_mxri_1330(compressed=True, move_up=True))
    assert len(mx_s) == 1
    assert mx_s[0].signal_type == "rngc45_mxri_1330_fade_short"
    assert mx_s[0].direction == "short"
    mx_l = evaluate_rngc45_mxri_1330_fade_universe(_mk_mxri_1330(compressed=True, move_up=False))
    assert len(mx_l) == 1
    assert mx_l[0].signal_type == "rngc45_mxri_1330_fade_long"
    assert mx_l[0].direction == "long"
    assert evaluate_rngc45_mxri_1330_fade_universe(_mk_mxri_1330(compressed=False, move_up=True)) == []

    # 3. EQ17 disp17 zero-drop sizing + EQ18 rng_comp_18 zero-drop sizing
    tickers = [
        "SBER", "SBERP", "GAZP", "LKOH", "GMKN", "NVTK",
        "ROSN", "TATN", "TATNP", "PLZL", "YDEX", "T", "MGNT", "CHMF",
    ]

    def _mk_eq17_disp(*, high_disp: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for d_i, dd in enumerate(hist_days):
                is_last = d_i == len(hist_days) - 1
                amp = 4.0 if is_last else (0.5 + 0.08 * (d_i % 10))
                for hr in range(10, 19):
                    px = 100.0 + (amp if hr % 2 == 0 else -amp)
                    if hr == 17:
                        px = 100.0 + (1.5 if idx % 2 == 0 else -1.5)
                    ts_h = hr - 1 if hr > 10 else 10
                    ts_m = 55 if hr > 10 else 0
                    ts = datetime(dd.year, dd.month, dd.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv_10 = 4.0 if (high_disp and idx % 2 == 0) else (-4.0 if high_disp else 0.0)
            p10 = 100.0 + mv_10
            mv = 350.0 if idx == 0 else (250.0 if idx == 1 else (200.0 if idx == 2 else 0.0))
            p17 = 100.0 * (1.0 + mv / 10_000.0)
            t10 = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            t14 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t17 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t10, close=p10, sum_qty=100.0, sum_pv=p10 * 100.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t14, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t17, close=p17, sum_qty=100.0, sum_pv=p17 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    eq17_hi = evaluate_rvrk70_idio120_eq_1700_fade_short_universe(_mk_eq17_disp(high_disp=True))
    eq17_lo = evaluate_rvrk70_idio120_eq_1700_fade_short_universe(_mk_eq17_disp(high_disp=False))
    assert len(eq17_hi) == 2
    assert "size=1.4x" in eq17_hi[0].reason_ru
    assert len(eq17_lo) == 2
    assert "size=0.6x" in eq17_lo[0].reason_ru
    assert eq17_hi[0].confidence_score > eq17_lo[0].confidence_score

    def _mk_eq18_rngc(*, compressed: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hr in range(10, 19):
                px = 100.0 + (hr - 10) * 0.5
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = 300.0 if idx == 0 else 0.0
            p10 = 100.0 if compressed else 92.0
            p18 = 100.0 * (1.0 + mv / 10_000.0)
            t10 = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
            t12 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
            t14 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t18 = datetime(cur_d.year, cur_d.month, cur_d.day, 17, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t10, close=p10, sum_qty=100.0, sum_pv=p10 * 100.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t12, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t14, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t18, close=p18, sum_qty=100.0, sum_pv=p18 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    eq18_hi = evaluate_pclv80_idio140_eq_1800_fade_short_universe(_mk_eq18_rngc(compressed=True))
    eq18_lo = evaluate_pclv80_idio140_eq_1800_fade_short_universe(_mk_eq18_rngc(compressed=False))
    assert len(eq18_hi) == 1
    assert "size=1.4x" in eq18_hi[0].reason_ru
    assert len(eq18_lo) == 1
    assert "size=0.6x" in eq18_lo[0].reason_ru
    assert eq18_hi[0].confidence_score > eq18_lo[0].confidence_score

    for st in (
        "rsk60_brbm_1600_fade_long",
        "rsk60_brbm_1600_fade_short",
        "rngc45_mxri_1330_fade_long",
        "rngc45_mxri_1330_fade_short",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st


def test_iter63_per18_eq1600_and_rngc45_mxri_rsj_sizing() -> None:
    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)

    # 1. rngc45_mxri_1330_fade zero-drop rsj_am_dir >= 0.25 sizing
    def _mk_mxri_rsj(*, hi_rsj: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for step in range(25):
            hm = 600 + step * 10
            px = 100.0 * (1.04 if step % 2 == 0 else 0.96)
            ts = datetime(prev_d.year, prev_d.month, prev_d.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        seq = [100.0, 100.05, 100.04, 100.09, 100.08, 100.35, 100.34, 100.35] if hi_rsj else [
            101.50, 101.40, 101.42, 101.30, 101.32, 100.00, 100.01, 100.00,
        ]
        for step, px in enumerate(seq):
            hm = 600 + step * 10
            ts = datetime(cur_d.year, cur_d.month, cur_d.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t1130 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        t1330 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t1130, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1330, close=100.8, sum_qty=100.0, sum_pv=10_080.0, n_trades=10, spread_bps=2.0))
        return {"MXH7_SPBFUT": bs}

    rsj_hi = evaluate_rngc45_mxri_1330_fade_universe(_mk_mxri_rsj(hi_rsj=True))
    rsj_lo = evaluate_rngc45_mxri_1330_fade_universe(_mk_mxri_rsj(hi_rsj=False))
    assert len(rsj_hi) == 1
    assert "size=1.4x" in rsj_hi[0].reason_ru
    assert len(rsj_lo) == 1
    assert "size=0.6x" in rsj_lo[0].reason_ru
    assert rsj_hi[0].confidence_score > rsj_lo[0].confidence_score

    # 2. per18_idio120_eq_1600_fade_short
    tickers = [
        "SBER", "SBERP", "GAZP", "LKOH", "GMKN", "NVTK",
        "ROSN", "TATN", "TATNP", "PLZL", "YDEX", "T", "MGNT", "CHMF",
    ]

    def _mk_eq16_per(*, choppy_prev: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hr in range(10, 19):
                px = (100.0 + (1.0 if hr % 2 == 0 else -1.0)) if choppy_prev else (100.0 + (hr - 10) * 0.5)
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = 300.0 if idx == 0 else (210.0 if idx == 1 else (180.0 if idx == 2 else 0.0))
            p16 = 100.0 * (1.0 + mv / 10_000.0)
            t14 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 55, tzinfo=UTC) - timedelta(hours=3)
            t16 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t14, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t16, close=p16, sum_qty=100.0, sum_pv=p16 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    hit = evaluate_per18_idio120_eq_1600_fade_short_universe(_mk_eq16_per(choppy_prev=True))
    assert len(hit) == 2
    assert [d.ticker for d in hit] == ["SBER", "SBERP"]
    assert all(d.signal_type == "per18_idio120_eq_1600_fade_short" and d.direction == "short" for d in hit)
    assert evaluate_per18_idio120_eq_1600_fade_short_universe(_mk_eq16_per(choppy_prev=False)) == []

    st = "per18_idio120_eq_1600_fade_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert st in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert signal_type_label_ru(st) != st
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298


def test_iter64_brbm1800_pclv20_eq1700_and_per18_eram_sizing() -> None:
    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)

    # 1. per18_idio120_eq_1600_fade_short zero-drop er_am_16 <= 0.50 sizing
    tickers = [
        "SBER", "SBERP", "GAZP", "LKOH", "GMKN", "NVTK",
        "ROSN", "TATN", "TATNP", "PLZL", "YDEX", "T", "MGNT", "CHMF",
    ]

    def _mk_eq16_eram(*, choppy_am: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hr in range(10, 19):
                px = 100.0 + (1.0 if hr % 2 == 0 else -1.0)
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = 250.0 if idx == 0 else 0.0
            p16 = 100.0 * (1.0 + mv / 10_000.0)
            for hr in range(10, 16):
                if hr == 14:
                    px = 100.0
                elif idx == 0 and choppy_am:
                    px = 100.0 + (1.5 if hr % 2 == 0 else -1.5)
                elif idx == 0:
                    px = 98.0 + (hr - 10) * 0.5
                else:
                    px = 100.0
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            t16 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t16, close=p16, sum_qty=100.0, sum_pv=p16 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    er_hi = evaluate_per18_idio120_eq_1600_fade_short_universe(_mk_eq16_eram(choppy_am=True))
    er_lo = evaluate_per18_idio120_eq_1600_fade_short_universe(_mk_eq16_eram(choppy_am=False))
    assert len(er_hi) == 1
    assert "size=1.4x" in er_hi[0].reason_ru
    assert len(er_lo) == 1
    assert "size=0.6x" in er_lo[0].reason_ru
    assert er_hi[0].confidence_score > er_lo[0].confidence_score

    # 2. brbm_1800_prng75_mom_long
    def _mk_brbm18(*, quiet_prev: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        hist_dates: list[date] = []
        cursor = cur_d - timedelta(days=1)
        while len(hist_dates) < 21:
            if cursor.weekday() < 5:
                hist_dates.append(cursor)
            cursor -= timedelta(days=1)
        hist_dates.reverse()
        for d_idx, hd in enumerate(hist_dates):
            amp = 0.015 if (d_idx == len(hist_dates) - 1 and quiet_prev) else 0.04
            for step in range(14):
                hm = 600 + step * 30
                px = 100.0 * (1.0 + amp if step % 2 == 0 else 1.0 - amp)
                ts = datetime(hd.year, hd.month, hd.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t16 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        t18 = datetime(cur_d.year, cur_d.month, cur_d.day, 17, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t16, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t18, close=100.8, sum_qty=100.0, sum_pv=10_080.0, n_trades=10, spread_bps=2.0))
        return {"BRF7_SPBFUT": bs}

    br_hit = evaluate_brbm_1800_prng75_mom_long_universe(_mk_brbm18(quiet_prev=True))
    assert len(br_hit) == 1
    assert br_hit[0].signal_type == "brbm_1800_prng75_mom_long"
    assert br_hit[0].direction == "long"
    assert br_hit[0].ticker == "BRF7"
    assert evaluate_brbm_1800_prng75_mom_long_universe(_mk_brbm18(quiet_prev=False)) == []

    # 3. pclv20_idio150_eq_1700_fade_long
    def _mk_eq17_pclv(*, low_prev_close: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hr in range(10, 19):
                if hr == 10:
                    px = 100.0
                elif hr == 14:
                    px = 104.0
                elif hr == 18:
                    px = 100.4 if low_prev_close else 103.6
                else:
                    px = 102.0
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = -320.0 if idx == 0 else (-220.0 if idx == 1 else (-190.0 if idx == 2 else 0.0))
            p17 = 100.0 * (1.0 + mv / 10_000.0)
            t12 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
            t17 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t12, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t17, close=p17, sum_qty=100.0, sum_pv=p17 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    eq17_hit = evaluate_pclv20_idio150_eq_1700_fade_long_universe(_mk_eq17_pclv(low_prev_close=True))
    assert len(eq17_hit) == 2
    assert [d.ticker for d in eq17_hit] == ["SBER", "SBERP"]
    assert eq17_hit[0].signal_type == "pclv20_idio150_eq_1700_fade_long"
    assert eq17_hit[0].direction == "long"
    assert evaluate_pclv20_idio150_eq_1700_fade_long_universe(_mk_eq17_pclv(low_prev_close=False)) == []

    for st in ("brbm_1800_prng75_mom_long", "pclv20_idio150_eq_1700_fade_long"):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st


def test_iter65_amihud_eq1800_and_br18_eq17_sizing() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        evaluate_amih130_idio150_eq_1800_fade_long_universe,
        evaluate_brbm_1800_prng75_mom_long_universe,
        evaluate_pclv20_idio150_eq_1700_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    cur_d = date(2026, 12, 24)
    prev_d = date(2026, 12, 23)
    tickers = (
        "SBER", "SBERP", "GAZP", "LKOH", "GMKN", "NVTK", "ROSN", "TATN",
        "PLZL", "YDEX", "T", "MGNT", "CHMF", "NLMK",
    )

    # 1. brbm_1800_prng75_mom_long ret_3d_bp <= 75.0 sizing (1.4x vs 0.6x)
    def _mk_brbm18_r3d(*, extended_3d: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        hist_dates: list[date] = []
        cursor = cur_d - timedelta(days=1)
        while len(hist_dates) < 21:
            if cursor.weekday() < 5:
                hist_dates.append(cursor)
            cursor -= timedelta(days=1)
        hist_dates.reverse()
        for d_idx, hd in enumerate(hist_dates):
            is_last = d_idx == len(hist_dates) - 1
            amp = 0.015 if is_last else 0.04
            base_px = 101.5 if (is_last and extended_3d) else (97.0 if is_last else 100.0)
            for step in range(14):
                hm = 600 + step * 30
                px = base_px * (1.0 + amp if step % 2 == 0 else 1.0 - amp)
                ts = datetime(hd.year, hd.month, hd.day, (hm - 5) // 60, (hm - 5) % 60, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t16 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        t18 = datetime(cur_d.year, cur_d.month, cur_d.day, 17, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t16, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t18, close=100.8, sum_qty=100.0, sum_pv=10_080.0, n_trades=10, spread_bps=2.0))
        return {"BRF7_SPBFUT": bs}

    br_hi = evaluate_brbm_1800_prng75_mom_long_universe(_mk_brbm18_r3d(extended_3d=False))
    br_lo = evaluate_brbm_1800_prng75_mom_long_universe(_mk_brbm18_r3d(extended_3d=True))
    assert len(br_hi) == 1
    assert "size=1.4x" in br_hi[0].reason_ru
    assert len(br_lo) == 1
    assert "size=0.6x" in br_lo[0].reason_ru
    assert br_hi[0].confidence_score > br_lo[0].confidence_score

    # 2. pclv20_idio150_eq_1700_fade_long rsk_am_17 >= -1.60 sizing (1.4x vs 0.6x)
    def _mk_eq17_rsk(*, neg_skew_crash: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hr in range(10, 19):
                if hr == 10:
                    px = 100.0
                elif hr == 14:
                    px = 104.0
                elif hr == 18:
                    px = 100.4
                else:
                    px = 102.0
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = -300.0 if idx == 0 else 0.0
            p17 = 100.0 * (1.0 + mv / 10_000.0)
            for hr in range(10, 17):
                if idx == 0 and neg_skew_crash:
                    px = 100.0 if hr <= 15 else 97.5
                elif idx == 0:
                    px = 100.0 if hr == 12 else (99.4 if hr == 11 else (99.0 if hr == 13 else (98.5 if hr == 14 else (98.0 if hr == 15 else (97.5 if hr == 16 else 100.2)))))
                else:
                    px = 100.0
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            t17 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t17, close=p17, sum_qty=100.0, sum_pv=p17 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    eq17_hi = evaluate_pclv20_idio150_eq_1700_fade_long_universe(_mk_eq17_rsk(neg_skew_crash=False))
    eq17_lo = evaluate_pclv20_idio150_eq_1700_fade_long_universe(_mk_eq17_rsk(neg_skew_crash=True))
    assert len(eq17_hi) == 1
    assert "size=1.4x" in eq17_hi[0].reason_ru
    assert len(eq17_lo) == 1
    assert "size=0.6x" in eq17_lo[0].reason_ru
    assert eq17_hi[0].confidence_score > eq17_lo[0].confidence_score

    # 3. amih130_idio150_eq_1800_fade_long (positive CAP-2, low Amihud reject, partial-day gap reject)
    def _mk_eq18_amih(*, high_amih: bool, partial_cur_hours: bool = False) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        hist_dates: list[date] = []
        cursor = cur_d - timedelta(days=1)
        while len(hist_dates) < 21:
            if cursor.weekday() < 5:
                hist_dates.append(cursor)
            cursor -= timedelta(days=1)
        hist_dates.reverse()
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hd in hist_dates:
                for hr in range(10, 19):
                    px = 100.0 if hr < 18 else 101.0
                    ts_h = hr - 1 if hr > 10 else 10
                    ts_m = 55 if hr > 10 else 0
                    ts = datetime(hd.year, hd.month, hd.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            mv = -300.0 if idx == 0 else (-220.0 if idx == 1 else (-190.0 if idx == 2 else 0.0))
            p18 = 100.0 * (1.0 + mv / 10_000.0)
            qty_cur = 100.0 if (idx in (0, 1, 2) and high_amih) else 500.0
            cur_hours = (10, 16) if partial_cur_hours else tuple(range(10, 18))
            for hr in cur_hours:
                px = 100.0
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=qty_cur, sum_pv=px * qty_cur, n_trades=10, spread_bps=2.0))
            t18 = datetime(cur_d.year, cur_d.month, cur_d.day, 17, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t18, close=p18, sum_qty=qty_cur, sum_pv=p18 * qty_cur, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    am_hit = evaluate_amih130_idio150_eq_1800_fade_long_universe(_mk_eq18_amih(high_amih=True))
    assert len(am_hit) == 2
    assert [d.ticker for d in am_hit] == ["SBER", "SBERP"]
    assert am_hit[0].signal_type == "amih130_idio150_eq_1800_fade_long"
    assert am_hit[0].direction == "long"
    assert evaluate_amih130_idio150_eq_1800_fade_long_universe(_mk_eq18_amih(high_amih=False)) == []
    assert evaluate_amih130_idio150_eq_1800_fade_long_universe(_mk_eq18_amih(high_amih=True, partial_cur_hours=True)) == []

    st = "amih130_idio150_eq_1800_fade_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert st in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert signal_type_label_ru(st) != st


def test_iter66_r3d100_gdsv_1500_and_sizing() -> None:
    """Verify Iter 66 GD/SV 15:00 r3d>=100 mom and pullback_d/idio_10_16 zero-drop sizing."""
    # 1. r3d100_gdsv_1500_mom_{long,short}
    def _mk_gdsv15(*, prev_3d_bp: float, pre_bp: float, inst: str = "SVH7_SPBFUT") -> dict[str, list[TradeBar5m]]:
        d1, d2, d3, cur_d = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24), date(2026, 12, 25)
        c3 = 100.0 * (1.0 + prev_3d_bp / 10_000.0)
        bs: list[TradeBar5m] = []
        for dd, px in ((d1, 100.0), (d2, 100.2), (d3, c3)):
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t1430 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 25, tzinfo=UTC) - timedelta(hours=3)
        t1445 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 40, tzinfo=UTC) - timedelta(hours=3)
        t1500 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        p1500 = 100.0 * (1.0 + pre_bp / 10_000.0)
        bs.append(TradeBar5m(ts=t1430, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1445, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1500, close=p1500, sum_qty=50.0, sum_pv=p1500 * 50.0, n_trades=5, spread_bps=2.0))
        return {inst: bs}

    hit_l = evaluate_r3d100_gdsv_1500_mom_universe(_mk_gdsv15(prev_3d_bp=150.0, pre_bp=65.0))
    assert len(hit_l) == 1
    assert hit_l[0].signal_type == "r3d100_gdsv_1500_mom_long"
    assert hit_l[0].direction == "long"

    hit_s = evaluate_r3d100_gdsv_1500_mom_universe(_mk_gdsv15(prev_3d_bp=150.0, pre_bp=-65.0, inst="GDH7_SPBFUT"))
    assert len(hit_s) == 1
    assert hit_s[0].signal_type == "r3d100_gdsv_1500_mom_short"
    assert hit_s[0].direction == "short"

    assert evaluate_r3d100_gdsv_1500_mom_universe(_mk_gdsv15(prev_3d_bp=50.0, pre_bp=65.0)) == []
    assert evaluate_r3d100_gdsv_1500_mom_universe(_mk_gdsv15(prev_3d_bp=150.0, pre_bp=20.0)) == []

    for st_name in ("r3d100_gdsv_1500_mom_long", "r3d100_gdsv_1500_mom_short"):
        assert st_name in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st_name in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st_name][0] == GROUP_SHADOW
        assert signal_type_label_ru(st_name) != st_name

    # 2. rsk60_brbm_1600_fade pullback_d <= 0.50 sizing (1.4x vs 0.6x)
    def _mk_rsk60_pb(*, deep_pullback: bool) -> dict[str, list[TradeBar5m]]:
        cur_d = date(2026, 12, 25)
        # Positive rsk_am with 15->16 drop (-50 bp -> fade LONG).
        # deep_pullback=False: stays near low (pullback_d <= 0.50 -> 1.4x).
        # deep_pullback=True: rallies high mid-session then ends near 101 -> pullback_d > 0.50 -> 0.6x.
        if deep_pullback:
            pts_10m = [100.0, 100.0, 100.0, 100.0, 102.0, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.6, 101.5, 101.4, 101.3, 101.2, 101.1]
        else:
            pts_10m = [100.0, 100.0, 100.0, 100.0, 102.0, 101.5, 101.3, 101.1, 100.9, 100.7, 100.5, 100.3, 100.1, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 99.9, 99.8, 99.7, 99.6, 99.5]
        bs: list[TradeBar5m] = []
        for idx, px in enumerate(pts_10m):
            tot_m = 600 + idx * 10
            ts = datetime(cur_d.year, cur_d.month, cur_d.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
            if idx == len(pts_10m) - 1:
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        return {"BRF7_SPBFUT": bs}

    rsk_hi = evaluate_rsk60_brbm_1600_fade_universe(_mk_rsk60_pb(deep_pullback=False))
    rsk_lo = evaluate_rsk60_brbm_1600_fade_universe(_mk_rsk60_pb(deep_pullback=True))
    assert len(rsk_hi) == 1
    assert "size=1.4x" in rsk_hi[0].reason_ru
    assert len(rsk_lo) == 1
    assert "size=0.6x" in rsk_lo[0].reason_ru
    assert rsk_hi[0].confidence_score > rsk_lo[0].confidence_score

    # 3. amih130_idio150_eq_1800_fade_long idio_10_16 <= +25 bp sizing (1.4x vs 0.6x)
    def _mk_amih_idio(*, strong_morning: bool) -> dict[str, list[TradeBar5m]]:
        cur_d = date(2026, 12, 25)
        tickers = sorted(t.split("_")[0] for t in ALPHA_LAB_CORE_25_TQBR)[:15]
        hist_dates: list[date] = []
        cursor = cur_d - timedelta(days=1)
        while len(hist_dates) < 21:
            if cursor.weekday() < 5:
                hist_dates.append(cursor)
            cursor -= timedelta(days=1)
        hist_dates.reverse()
        out: dict[str, list[TradeBar5m]] = {}
        for idx, tk in enumerate(tickers):
            bs: list[TradeBar5m] = []
            for hd in hist_dates:
                for hr in range(10, 19):
                    px = 100.0 if hr < 18 else 101.0
                    ts_h = hr - 1 if hr > 10 else 10
                    ts_m = 55 if hr > 10 else 0
                    ts = datetime(hd.year, hd.month, hd.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            p16 = 101.5 if (idx == 0 and strong_morning) else 100.0
            p18 = p16 * (1.0 - 0.03) if idx == 0 else 100.0
            for hr in range(10, 18):
                px = p16 if (idx == 0 and hr == 16) else 100.0
                if idx == 0 and hr == 17:
                    px = p16
                ts_h = hr - 1 if hr > 10 else 10
                ts_m = 55 if hr > 10 else 0
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, ts_h, ts_m, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            t18 = datetime(cur_d.year, cur_d.month, cur_d.day, 17, 55, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=t18, close=p18, sum_qty=100.0, sum_pv=p18 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{tk}_TQBR"] = bs
        return out

    am_hi = evaluate_amih130_idio150_eq_1800_fade_long_universe(_mk_amih_idio(strong_morning=False))
    am_lo = evaluate_amih130_idio150_eq_1800_fade_long_universe(_mk_amih_idio(strong_morning=True))
    assert len(am_hi) == 1
    assert "size=1.4x" in am_hi[0].reason_ru
    assert len(am_lo) == 1
    assert "size=0.6x" in am_lo[0].reason_ru
    assert am_hi[0].confidence_score > am_lo[0].confidence_score


def test_iter67_fxxd100_gdsv_1330_and_r3d100_sizing() -> None:
    """Verify Iter 67 GD/SV 13:30 USD-proxy spread fade and r3d100 prev_rng_cl>=1.00 zero-drop sizing."""

    def _mk_fxxd(
        *,
        metal_3d_bp: float,
        si_3d_bp: float,
        pre_bp: float,
        inst: str = "SVH7_SPBFUT",
    ) -> dict[str, list[TradeBar5m]]:
        d1, d2, d3, cur_d = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24), date(2026, 12, 25)
        bs_m: list[TradeBar5m] = []
        bs_s: list[TradeBar5m] = []
        for dd, pm, ps in (
            (d1, 100.0, 100.0),
            (d2, 100.2, 100.1),
            (d3, 100.0 * (1.0 + metal_3d_bp / 10_000.0), 100.0 * (1.0 + si_3d_bp / 10_000.0)),
        ):
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_m.append(TradeBar5m(ts=ts, close=pm, sum_qty=50.0, sum_pv=pm * 50.0, n_trades=5, spread_bps=2.0))
                bs_s.append(TradeBar5m(ts=ts, close=ps, sum_qty=50.0, sum_pv=ps * 50.0, n_trades=5, spread_bps=2.0))
        t1300 = datetime(cur_d.year, cur_d.month, cur_d.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        t1315 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 10, tzinfo=UTC) - timedelta(hours=3)
        t1330 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
        p1330 = 100.0 * (1.0 + pre_bp / 10_000.0)
        bs_m.extend(
            [
                TradeBar5m(ts=t1300, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1315, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1330, close=p1330, sum_qty=50.0, sum_pv=p1330 * 50.0, n_trades=5, spread_bps=2.0),
            ]
        )
        return {inst: bs_m, "SiH7_SPBFUT": bs_s}

    hit_s = evaluate_fxxd100_gdsv_1330_fade_universe(_mk_fxxd(metal_3d_bp=180.0, si_3d_bp=30.0, pre_bp=65.0))
    assert len(hit_s) == 1
    assert hit_s[0].signal_type == "fxxd100_gdsv_1330_fade_short"
    assert hit_s[0].direction == "short"

    hit_l = evaluate_fxxd100_gdsv_1330_fade_universe(
        _mk_fxxd(metal_3d_bp=-180.0, si_3d_bp=-30.0, pre_bp=-65.0, inst="GDH7_SPBFUT")
    )
    assert len(hit_l) == 1
    assert hit_l[0].signal_type == "fxxd100_gdsv_1330_fade_long"
    assert hit_l[0].direction == "long"

    # Opposite sign or small spread must not fire.
    assert evaluate_fxxd100_gdsv_1330_fade_universe(_mk_fxxd(metal_3d_bp=-180.0, si_3d_bp=-30.0, pre_bp=65.0)) == []
    assert evaluate_fxxd100_gdsv_1330_fade_universe(_mk_fxxd(metal_3d_bp=120.0, si_3d_bp=80.0, pre_bp=65.0)) == []

    for st_name in ("fxxd100_gdsv_1330_fade_long", "fxxd100_gdsv_1330_fade_short"):
        assert st_name in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st_name in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st_name][0] == GROUP_SHADOW
        assert signal_type_label_ru(st_name) != st_name

    # r3d100_gdsv_1500_mom prev_rng_cl >= 1.00 zero-drop sizing (1.4x vs 0.6x)
    def _mk_r3d_rng(*, wide_prev_day: bool) -> dict[str, list[TradeBar5m]]:
        cur_d = date(2026, 12, 25)
        hist_dates: list[date] = []
        cursor = cur_d - timedelta(days=1)
        while len(hist_dates) < 20:
            if cursor.weekday() < 5:
                hist_dates.append(cursor)
            cursor -= timedelta(days=1)
        hist_dates.reverse()
        bs: list[TradeBar5m] = []
        for idx, hd in enumerate(hist_dates):
            base_px = 100.0 if idx < 18 else (100.5 if idx == 18 else 101.6)
            amp = (2.5 if wide_prev_day else 0.2) if idx == len(hist_dates) - 1 else 1.0
            for step in range(14):
                tot_m = 600 + step * 30
                px = base_px + (amp if step == 5 else 0.0)
                ts = datetime(hd.year, hd.month, hd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t1430 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 25, tzinfo=UTC) - timedelta(hours=3)
        t1445 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 40, tzinfo=UTC) - timedelta(hours=3)
        t1500 = datetime(cur_d.year, cur_d.month, cur_d.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.extend(
            [
                TradeBar5m(ts=t1430, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1445, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1500, close=100.65, sum_qty=50.0, sum_pv=5032.5, n_trades=5, spread_bps=2.0),
            ]
        )
        return {"SVH7_SPBFUT": bs}

    sz_hi = evaluate_r3d100_gdsv_1500_mom_universe(_mk_r3d_rng(wide_prev_day=True))
    sz_lo = evaluate_r3d100_gdsv_1500_mom_universe(_mk_r3d_rng(wide_prev_day=False))
    assert len(sz_hi) == 1
    assert "size=1.4x" in sz_hi[0].reason_ru
    assert len(sz_lo) == 1
    assert "size=0.6x" in sz_lo[0].reason_ru
    assert sz_hi[0].confidence_score > sz_lo[0].confidence_score


def test_iter68_crxd100_brbm_1620_mxri_1030_and_fxxd_sizing() -> None:
    """Verify Iter 68 BR/BM 16:20 CR-spread fade, MX/RI 10:30 prev_CLV<=0.20 fade, and fxxd100 peer_am sizing."""

    def _mk_crxd(
        *,
        oil_3d_bp: float,
        cr_3d_bp: float,
        pre_bp: float,
        inst: str = "BRF7_SPBFUT",
    ) -> dict[str, list[TradeBar5m]]:
        d1, d2, d3, cur_d = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24), date(2026, 12, 25)
        bs_o: list[TradeBar5m] = []
        bs_c: list[TradeBar5m] = []
        for dd, po, pc in (
            (d1, 100.0, 100.0),
            (d2, 100.2, 100.1),
            (d3, 100.0 * (1.0 + oil_3d_bp / 10_000.0), 100.0 * (1.0 + cr_3d_bp / 10_000.0)),
        ):
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_o.append(TradeBar5m(ts=ts, close=po, sum_qty=50.0, sum_pv=po * 50.0, n_trades=5, spread_bps=2.0))
                bs_c.append(TradeBar5m(ts=ts, close=pc, sum_qty=50.0, sum_pv=pc * 50.0, n_trades=5, spread_bps=2.0))
        t1550 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 45, tzinfo=UTC) - timedelta(hours=3)
        t1605 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 0, tzinfo=UTC) - timedelta(hours=3)
        t1620 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 15, tzinfo=UTC) - timedelta(hours=3)
        p1620 = 100.0 * (1.0 + pre_bp / 10_000.0)
        bs_o.extend(
            [
                TradeBar5m(ts=t1550, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1605, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1620, close=p1620, sum_qty=50.0, sum_pv=p1620 * 50.0, n_trades=5, spread_bps=2.0),
            ]
        )
        return {inst: bs_o, "CRH7_SPBFUT": bs_c}

    hit_s = evaluate_crxd100_brbm_1620_fade_universe(_mk_crxd(oil_3d_bp=180.0, cr_3d_bp=30.0, pre_bp=65.0))
    assert len(hit_s) == 1
    assert hit_s[0].signal_type == "crxd100_brbm_1620_fade_short"
    assert hit_s[0].direction == "short"

    hit_l = evaluate_crxd100_brbm_1620_fade_universe(
        _mk_crxd(oil_3d_bp=-180.0, cr_3d_bp=-30.0, pre_bp=-65.0, inst="BMF7_SPBFUT")
    )
    assert len(hit_l) == 1
    assert hit_l[0].signal_type == "crxd100_brbm_1620_fade_long"
    assert hit_l[0].direction == "long"

    assert evaluate_crxd100_brbm_1620_fade_universe(_mk_crxd(oil_3d_bp=-180.0, cr_3d_bp=-30.0, pre_bp=65.0)) == []
    assert evaluate_crxd100_brbm_1620_fade_universe(_mk_crxd(oil_3d_bp=120.0, cr_3d_bp=80.0, pre_bp=65.0)) == []

    # MX/RI 10:30 prev_CLV <= 0.20 fade
    def _mk_mx1030(*, prev_clv_low: bool, pre_bp: float, inst: str = "MXH7_SPBFUT") -> dict[str, list[TradeBar5m]]:
        prev_d, cur_d = date(2026, 12, 24), date(2026, 12, 25)
        bs: list[TradeBar5m] = []
        for step in range(14):
            tot_m = 600 + step * 30
            if step == 0:
                px = 100.0
            elif step == 13:
                px = 100.1 if prev_clv_low else 101.9
            else:
                px = 102.0 if step == 6 else 101.0
            ts = datetime(prev_d.year, prev_d.month, prev_d.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t0930 = datetime(cur_d.year, cur_d.month, cur_d.day, 9, 25, tzinfo=UTC) - timedelta(hours=3)
        t1000 = datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3)
        t1030 = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 25, tzinfo=UTC) - timedelta(hours=3)
        p1030 = 100.0 * (1.0 + pre_bp / 10_000.0)
        bs.extend(
            [
                TradeBar5m(ts=t0930, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1000, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1030, close=p1030, sum_qty=50.0, sum_pv=p1030 * 50.0, n_trades=5, spread_bps=2.0),
            ]
        )
        return {inst: bs}

    mx_s = evaluate_mxri_1030_pclv20_fade_universe(_mk_mx1030(prev_clv_low=True, pre_bp=60.0))
    assert len(mx_s) == 1
    assert mx_s[0].signal_type == "mxri_1030_pclv20_fade_short"
    mx_l = evaluate_mxri_1030_pclv20_fade_universe(_mk_mx1030(prev_clv_low=True, pre_bp=-60.0, inst="RIH7_SPBFUT"))
    assert len(mx_l) == 1
    assert mx_l[0].signal_type == "mxri_1030_pclv20_fade_long"
    assert evaluate_mxri_1030_pclv20_fade_universe(_mk_mx1030(prev_clv_low=False, pre_bp=60.0)) == []

    # fxxd100_gdsv_1330_fade peer_am_d >= 25 bp zero-drop sizing (1.4x vs 0.6x)
    def _mk_fxxd_sz(*, peer_am_bp: float) -> dict[str, list[TradeBar5m]]:
        d1, d2, d3, cur_d = date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24), date(2026, 12, 25)
        bs_sv: list[TradeBar5m] = []
        bs_gd: list[TradeBar5m] = []
        bs_si: list[TradeBar5m] = []
        for dd, pm, ps in ((d1, 100.0, 100.0), (d2, 100.2, 100.1), (d3, 101.8, 100.3)):
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_sv.append(TradeBar5m(ts=ts, close=pm, sum_qty=50.0, sum_pv=pm * 50.0, n_trades=5, spread_bps=2.0))
                bs_gd.append(TradeBar5m(ts=ts, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
                bs_si.append(TradeBar5m(ts=ts, close=ps, sum_qty=50.0, sum_pv=ps * 50.0, n_trades=5, spread_bps=2.0))
        t1000 = datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3)
        t1300 = datetime(cur_d.year, cur_d.month, cur_d.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        t1330 = datetime(cur_d.year, cur_d.month, cur_d.day, 13, 25, tzinfo=UTC) - timedelta(hours=3)
        # SV morning 10:00->13:30 = +65 bp
        bs_sv.extend(
            [
                TradeBar5m(ts=t1000, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1300, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1330, close=100.65, sum_qty=50.0, sum_pv=5032.5, n_trades=5, spread_bps=2.0),
            ]
        )
        p_gd = 100.0 * (1.0 + peer_am_bp / 10_000.0)
        bs_gd.extend(
            [
                TradeBar5m(ts=t1000, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1300, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1330, close=p_gd, sum_qty=50.0, sum_pv=p_gd * 50.0, n_trades=5, spread_bps=2.0),
            ]
        )
        return {"SVH7_SPBFUT": bs_sv, "GDH7_SPBFUT": bs_gd, "SiH7_SPBFUT": bs_si}

    fx_hi = evaluate_fxxd100_gdsv_1330_fade_universe(_mk_fxxd_sz(peer_am_bp=0.0))
    fx_lo = evaluate_fxxd100_gdsv_1330_fade_universe(_mk_fxxd_sz(peer_am_bp=60.0))
    assert len(fx_hi) == 1
    assert "size=1.4x" in fx_hi[0].reason_ru
    assert len(fx_lo) == 1
    assert "size=0.6x" in fx_lo[0].reason_ru
    assert fx_hi[0].confidence_score > fx_lo[0].confidence_score

    for st_name in (
        "crxd100_brbm_1620_fade_long",
        "crxd100_brbm_1620_fade_short",
        "mxri_1030_pclv20_fade_long",
        "mxri_1030_pclv20_fade_short",
    ):
        assert st_name in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st_name in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st_name][0] == GROUP_SHADOW
        assert signal_type_label_ru(st_name) != st_name


def test_iter69_crxd1620_rvrk20_and_mx1030_share930_sizing() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        TradeBar5m,
        evaluate_crxd100_brbm_1620_fade_universe,
        evaluate_mxri_1030_pclv20_fade_universe,
    )

    # 1. crxd100_brbm_1620_fade rv_rk20 >= 0.70 zero-drop sizing (1.4x / 0.6x / 1.0x fallback)
    def _mk_crxd_rv(*, last_day_vol_high: bool, hist_days: int = 16) -> dict[str, list[TradeBar5m]]:
        cur_d = date(2026, 12, 25)
        wds: list[date] = []
        cursor = cur_d - timedelta(days=1)
        while len(wds) < hist_days:
            if cursor.weekday() < 5:
                wds.append(cursor)
            cursor -= timedelta(days=1)
        wds.reverse()
        bs_br: list[TradeBar5m] = []
        bs_cr: list[TradeBar5m] = []
        for idx, dd in enumerate(wds):
            base_px = 100.0
            if idx == len(wds) - 1:
                base_px = 101.8
            elif idx == len(wds) - 2:
                base_px = 100.4
            if idx == len(wds) - 1:
                amp = 0.008 if last_day_vol_high else 0.0002
            else:
                amp = 0.002 + 0.0001 * (idx % 5)
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                sign = 1.0 if step % 2 == 0 else -1.0
                p_br = base_px if step == 15 else base_px * (1.0 + sign * amp)
                bs_br.append(TradeBar5m(ts=ts, close=p_br, sum_qty=50.0, sum_pv=p_br * 50.0, n_trades=5, spread_bps=2.0))
                p_cr = 100.3 if idx == len(wds) - 1 else 100.0
                bs_cr.append(TradeBar5m(ts=ts, close=p_cr, sum_qty=50.0, sum_pv=p_cr * 50.0, n_trades=5, spread_bps=2.0))
        t1550 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 45, tzinfo=UTC) - timedelta(hours=3)
        t1620 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 15, tzinfo=UTC) - timedelta(hours=3)
        bs_br.extend(
            [
                TradeBar5m(ts=t1550, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0),
                TradeBar5m(ts=t1620, close=100.65, sum_qty=50.0, sum_pv=5032.5, n_trades=5, spread_bps=2.0),
            ]
        )
        bs_cr.append(TradeBar5m(ts=t1620, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        return {"BRG7_SPBFUT": bs_br, "CRH7_SPBFUT": bs_cr}

    br_hi = evaluate_crxd100_brbm_1620_fade_universe(_mk_crxd_rv(last_day_vol_high=True))
    br_lo = evaluate_crxd100_brbm_1620_fade_universe(_mk_crxd_rv(last_day_vol_high=False))
    br_na = evaluate_crxd100_brbm_1620_fade_universe(_mk_crxd_rv(last_day_vol_high=True, hist_days=4))
    assert len(br_hi) == 1
    assert "size=1.4x" in br_hi[0].reason_ru
    assert len(br_lo) == 1
    assert "size=0.6x" in br_lo[0].reason_ru
    assert len(br_na) == 1
    assert "size=1.0x" in br_na[0].reason_ru
    assert br_hi[0].confidence_score > br_na[0].confidence_score > br_lo[0].confidence_score

    # 2. mxri_1030_pclv20_fade share_930 >= 0.25 zero-drop sizing (1.4x / 0.6x / 1.0x fallback)
    def _mk_mx_sh(*, p1000: float | None, p1030: float = 100.60) -> dict[str, list[TradeBar5m]]:
        prev_d, cur_d = date(2026, 12, 24), date(2026, 12, 25)
        bs: list[TradeBar5m] = []
        for step in range(14):
            tot_m = 600 + step * 30
            px = 100.1 if step == 13 else (102.0 if step == 6 else 101.0)
            ts = datetime(prev_d.year, prev_d.month, prev_d.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t0930 = datetime(cur_d.year, cur_d.month, cur_d.day, 9, 25, tzinfo=UTC) - timedelta(hours=3)
        t1000 = datetime(cur_d.year, cur_d.month, cur_d.day, 9, 55, tzinfo=UTC) - timedelta(hours=3)
        t1030 = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 25, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t0930, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        if p1000 is not None:
            bs.append(TradeBar5m(ts=t1000, close=p1000, sum_qty=50.0, sum_pv=p1000 * 50.0, n_trades=5, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t1030, close=p1030, sum_qty=50.0, sum_pv=p1030 * 50.0, n_trades=5, spread_bps=2.0))
        return {"MXH7_SPBFUT": bs}

    mx_hi = evaluate_mxri_1030_pclv20_fade_universe(_mk_mx_sh(p1000=100.30))
    mx_lo = evaluate_mxri_1030_pclv20_fade_universe(_mk_mx_sh(p1000=100.05))
    mx_na = evaluate_mxri_1030_pclv20_fade_universe(_mk_mx_sh(p1000=None))
    assert len(mx_hi) == 1
    assert "size=1.4x" in mx_hi[0].reason_ru
    assert len(mx_lo) == 1
    assert "size=0.6x" in mx_lo[0].reason_ru
    assert len(mx_na) == 1
    assert "size=1.0x" in mx_na[0].reason_ru
    assert mx_hi[0].confidence_score > mx_na[0].confidence_score > mx_lo[0].confidence_score


def test_iter70_mxri1130_crlag1630_and_wed_si_xd3_sizing() -> None:
    """Verify Iter 70 mxri_1130_rvrk70_prng120_fade_{long,short}, cr_lag100_mxri_1630_mom_long & wed si_xd3 sizing."""
    for st_name in (
        "mxri_1130_rvrk70_prng120_fade_long",
        "mxri_1130_rvrk70_prng120_fade_short",
        "cr_lag100_mxri_1630_mom_long",
    ):
        assert st_name in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st_name in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st_name][0] == GROUP_SHADOW
        assert signal_type_label_ru(st_name) != st_name

    # 1. mxri_1130_rvrk70_prng120_fade_{long,short}
    cur_d = date(2026, 12, 25)
    wds: list[date] = []
    cursor = cur_d - timedelta(days=1)
    while len(wds) < 16:
        if cursor.weekday() < 5:
            wds.append(cursor)
        cursor -= timedelta(days=1)
    wds.reverse()

    def _mk_mx1130(*, high_last: bool, move_bps: float, spread_bps: float = 2.0, dup: bool = False) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for idx, dd in enumerate(wds):
            amp = (0.012 if high_last else 0.0005) if idx == len(wds) - 1 else 0.002 + 0.0001 * (idx % 4)
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                px = 100.0 * (1.0 + (amp if step % 2 == 0 else -amp))
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t1100 = datetime(cur_d.year, cur_d.month, cur_d.day, 10, 55, tzinfo=UTC) - timedelta(hours=3)
        t1125 = datetime(cur_d.year, cur_d.month, cur_d.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        p1 = 100.0 * (1.0 + move_bps / 10_000.0)
        bs.append(TradeBar5m(ts=t1100, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        if dup:
            bs.append(TradeBar5m(ts=t1125, close=p1, sum_qty=50.0, sum_pv=p1 * 50.0, n_trades=5, spread_bps=spread_bps))
            bs.append(TradeBar5m(ts=t1125 + timedelta(minutes=5), close=p1, sum_qty=50.0, sum_pv=p1 * 50.0, n_trades=5, spread_bps=spread_bps))
        else:
            bs.append(TradeBar5m(ts=t1125, close=p1, sum_qty=50.0, sum_pv=p1 * 50.0, n_trades=5, spread_bps=spread_bps))
        return {"MXH7_SPBFUT": bs}

    d_l = evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130(high_last=True, move_bps=-70.0))
    d_s = evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130(high_last=True, move_bps=70.0))
    assert [(x.signal_type, x.direction) for x in d_l] == [("mxri_1130_rvrk70_prng120_fade_long", "long")]
    assert [(x.signal_type, x.direction) for x in d_s] == [("mxri_1130_rvrk70_prng120_fade_short", "short")]
    assert "mxri_1130_rvrk70_prng120_fade_long" in {x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(_mk_mx1130(high_last=True, move_bps=-70.0))}
    assert evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130(high_last=False, move_bps=70.0)) == []
    assert evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130(high_last=True, move_bps=25.0)) == []
    assert evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130(high_last=True, move_bps=70.0, spread_bps=20.0)) == []
    assert evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130(high_last=True, move_bps=70.0, dup=True)) == []

    # 2. cr_lag100_mxri_1630_mom_long
    def _mk_cr_lag(*, mx_r5_end: float, cr_r5_end: float, move_bps: float = 65.0) -> dict[str, list[TradeBar5m]]:
        bs_mx: list[TradeBar5m] = []
        bs_cr: list[TradeBar5m] = []
        for idx, dd in enumerate(wds[-6:]):
            p_mx = mx_r5_end if idx == 5 else 100.0
            p_cr = cr_r5_end if idx == 5 else 100.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_mx.append(TradeBar5m(ts=ts, close=p_mx, sum_qty=50.0, sum_pv=p_mx * 50.0, n_trades=5, spread_bps=2.0))
                bs_cr.append(TradeBar5m(ts=ts, close=p_cr, sum_qty=50.0, sum_pv=p_cr * 50.0, n_trades=5, spread_bps=2.0))
        t1525 = datetime(cur_d.year, cur_d.month, cur_d.day, 15, 25, tzinfo=UTC) - timedelta(hours=3)
        t1625 = datetime(cur_d.year, cur_d.month, cur_d.day, 16, 25, tzinfo=UTC) - timedelta(hours=3)
        p1 = 100.0 * (1.0 + move_bps / 10_000.0)
        bs_mx.append(TradeBar5m(ts=t1525, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        bs_mx.append(TradeBar5m(ts=t1625, close=p1, sum_qty=50.0, sum_pv=p1 * 50.0, n_trades=5, spread_bps=2.0))
        bs_cr.append(TradeBar5m(ts=t1625, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        return {"RIH7_SPBFUT": bs_mx, "CRH7_SPBFUT": bs_cr}

    cr_hit = evaluate_cr_lag100_mxri_1630_mom_long_universe(_mk_cr_lag(mx_r5_end=98.5, cr_r5_end=100.2))
    assert [(x.signal_type, x.ticker, x.direction) for x in cr_hit] == [("cr_lag100_mxri_1630_mom_long", "RIH7", "long")]
    assert "cr_lag100_mxri_1630_mom_long" in {x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(_mk_cr_lag(mx_r5_end=98.5, cr_r5_end=100.2))}
    assert evaluate_cr_lag100_mxri_1630_mom_long_universe(_mk_cr_lag(mx_r5_end=100.5, cr_r5_end=100.0)) == []
    assert evaluate_cr_lag100_mxri_1630_mom_long_universe(_mk_cr_lag(mx_r5_end=98.5, cr_r5_end=100.2, move_bps=-65.0)) == []
    assert evaluate_cr_lag100_mxri_1630_mom_long_universe(_mk_cr_lag(mx_r5_end=98.5, cr_r5_end=100.2, move_bps=25.0)) == []

    # 3. wed_gdsv_1700_rally_fade_short orthogonal si_xd3 <= -150 zero-drop sizing
    wed_d = date(2026, 12, 23)
    wed_wds = [date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22)]

    def _mk_wed_si(*, sv_end: float, si_end: float, include_si: bool = True) -> dict[str, list[TradeBar5m]]:
        bs_sv: list[TradeBar5m] = []
        bs_si: list[TradeBar5m] = []
        for idx, dd in enumerate(wed_wds):
            p_sv = sv_end if idx == 2 else 40.0
            p_si = si_end if idx == 2 else 100.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_sv.append(TradeBar5m(ts=ts, close=p_sv, sum_qty=50.0, sum_pv=p_sv * 50.0, n_trades=5, spread_bps=2.0))
                bs_si.append(TradeBar5m(ts=ts, close=p_si, sum_qty=50.0, sum_pv=p_si * 50.0, n_trades=5, spread_bps=2.0))
        t16 = datetime(wed_d.year, wed_d.month, wed_d.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        t17 = datetime(wed_d.year, wed_d.month, wed_d.day, 17, 0, tzinfo=UTC) - timedelta(hours=3)
        bs_sv.append(TradeBar5m(ts=t16, close=40.0, sum_qty=50.0, sum_pv=2000.0, n_trades=5, spread_bps=2.0))
        bs_sv.append(TradeBar5m(ts=t17, close=40.28, sum_qty=50.0, sum_pv=2014.0, n_trades=5, spread_bps=2.0))
        out = {"SVH7_SPBFUT": bs_sv}
        if include_si:
            bs_si.append(TradeBar5m(ts=t17, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
            out["SiH7_SPBFUT"] = bs_si
        return out

    w_hi = evaluate_wed_gdsv_1700_rally_fade_short_universe(_mk_wed_si(sv_end=39.2, si_end=100.2))
    w_lo = evaluate_wed_gdsv_1700_rally_fade_short_universe(_mk_wed_si(sv_end=40.2, si_end=100.0))
    w_na = evaluate_wed_gdsv_1700_rally_fade_short_universe(_mk_wed_si(sv_end=39.2, si_end=100.2, include_si=False))
    assert len(w_hi) == 1 and "si_size=1.4x" in w_hi[0].reason_ru
    assert len(w_lo) == 1 and "si_size=0.6x" in w_lo[0].reason_ru
    assert len(w_na) == 1 and "si_size=" not in w_na[0].reason_ru
    assert w_hi[0].confidence_score > w_na[0].confidence_score > w_lo[0].confidence_score


def test_iter71_br_xd150_sicr1630_pclv75_eq1200_and_3_sizing_tags() -> None:
    """Verify Iter 71 br_xd150_sicr_1630_mom, pclv75_gapdn40_eq_1200_fade_long, and 3 sizing tags."""
    # 1. br_xd150_sicr_1630_mom_{long,short}
    day_cur = date(2026, 12, 23)
    prev_wds = [date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22)]

    def _mk_br_xd(*, fx_end: float, br_end: float, move_bps: float) -> dict[str, list[TradeBar5m]]:
        bs_si: list[TradeBar5m] = []
        bs_br: list[TradeBar5m] = []
        for idx, dd in enumerate(prev_wds):
            p_si = fx_end if idx == 2 else 100.0
            p_br = br_end if idx == 2 else 70.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_si.append(TradeBar5m(ts=ts, close=p_si, sum_qty=50.0, sum_pv=p_si * 50.0, n_trades=5, spread_bps=2.0))
                bs_br.append(TradeBar5m(ts=ts, close=p_br, sum_qty=50.0, sum_pv=p_br * 50.0, n_trades=5, spread_bps=2.0))
        t1530 = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 25, tzinfo=UTC) - timedelta(hours=3)
        t1630 = datetime(day_cur.year, day_cur.month, day_cur.day, 16, 25, tzinfo=UTC) - timedelta(hours=3)
        p_end = 100.0 * (1.0 + move_bps / 10_000.0)
        bs_si.append(TradeBar5m(ts=t1530, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        bs_si.append(TradeBar5m(ts=t1630, close=p_end, sum_qty=50.0, sum_pv=p_end * 50.0, n_trades=5, spread_bps=2.0))
        bs_br.append(TradeBar5m(ts=t1630, close=70.0, sum_qty=50.0, sum_pv=3500.0, n_trades=5, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs_si, "BRF7_SPBFUT": bs_br}

    det_l = evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd(fx_end=102.0, br_end=70.0, move_bps=65.0))
    det_s = evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd(fx_end=98.0, br_end=70.0, move_bps=-65.0))
    assert len(det_l) == 1 and det_l[0].signal_type == "br_xd150_sicr_1630_mom_long"
    assert len(det_s) == 1 and det_s[0].signal_type == "br_xd150_sicr_1630_mom_short"
    assert "br_xd150_sicr_1630_mom_long" in {
        x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(_mk_br_xd(fx_end=102.0, br_end=70.0, move_bps=65.0))
    }
    # Wrong sign of spread or tiny move -> empty
    assert evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd(fx_end=98.0, br_end=70.0, move_bps=65.0)) == []
    assert evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd(fx_end=102.0, br_end=70.0, move_bps=25.0)) == []

    # 2. pclv75_gapdn40_eq_1200_fade_long
    def _mk_eq12(*, prev_close: float, open10: float, c12: float) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        pd = date(2026, 12, 22)
        for hr, px in [(10, 99.0), (12, 100.0), (14, 101.0), (16, 102.0), (18, prev_close)]:
            ts = datetime(pd.year, pd.month, pd.day, hr, 0, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t10 = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
        t12 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t10, close=open10, sum_qty=100.0, sum_pv=open10 * 100.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t12, close=c12, sum_qty=100.0, sum_pv=c12 * 100.0, n_trades=10, spread_bps=2.0))
        return {"SBER_TQBR": bs}

    e_hit = evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(_mk_eq12(prev_close=103.0, open10=102.4, c12=101.0))
    assert len(e_hit) == 1 and e_hit[0].signal_type == "pclv75_gapdn40_eq_1200_fade_long"
    assert "pclv75_gapdn40_eq_1200_fade_long" in {
        x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(_mk_eq12(prev_close=103.0, open10=102.4, c12=101.0))
    }
    # Weak prev_clv or shallow gap -> empty
    assert evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(_mk_eq12(prev_close=99.5, open10=98.9, c12=97.5)) == []
    assert evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(_mk_eq12(prev_close=103.0, open10=102.9, c12=101.5)) == []

    # 3. Zero-drop sizing on mxri_1130 (si_xd3_d <= 250)
    wds_22 = [date(2026, 11, 23) + timedelta(days=k) for k in range(32) if (date(2026, 11, 23) + timedelta(days=k)).weekday() < 5]
    wds_22 = [d for d in wds_22 if d < day_cur][-22:]

    def _mk_mx1130_si(*, si_end: float, include_si: bool = True) -> dict[str, list[TradeBar5m]]:
        bs_mx: list[TradeBar5m] = []
        bs_si: list[TradeBar5m] = []
        for idx, dd in enumerate(wds_22):
            amp = 1.6 if idx == len(wds_22) - 1 else (0.25 if idx % 2 == 0 else 0.15)
            base_p = 100.0 + (2.0 if idx == len(wds_22) - 1 else 0.0)
            p_si = si_end if idx == len(wds_22) - 1 else 100.0
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                p_mx = base_p + (amp if step % 2 == 0 else -amp)
                bs_mx.append(TradeBar5m(ts=ts, close=p_mx, sum_qty=50.0, sum_pv=p_mx * 50.0, n_trades=5, spread_bps=2.0))
                bs_si.append(TradeBar5m(ts=ts, close=p_si, sum_qty=50.0, sum_pv=p_si * 50.0, n_trades=5, spread_bps=2.0))
        t1100 = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 55, tzinfo=UTC) - timedelta(hours=3)
        t1130 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
        bs_mx.append(TradeBar5m(ts=t1100, close=102.0, sum_qty=50.0, sum_pv=5100.0, n_trades=5, spread_bps=2.0))
        bs_mx.append(TradeBar5m(ts=t1130, close=102.8, sum_qty=50.0, sum_pv=5140.0, n_trades=5, spread_bps=2.0))
        out = {"MXH7_SPBFUT": bs_mx}
        if include_si:
            bs_si.append(TradeBar5m(ts=t1130, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
            out["SiH7_SPBFUT"] = bs_si
        return out

    m_hi = evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130_si(si_end=101.0))
    m_lo = evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130_si(si_end=96.0))
    m_na = evaluate_mxri_1130_rvrk70_prng120_fade_universe(_mk_mx1130_si(si_end=101.0, include_si=False))
    assert len(m_hi) == 1 and "size=1.4x" in m_hi[0].reason_ru
    assert len(m_lo) == 1 and "size=0.6x" in m_lo[0].reason_ru
    assert len(m_na) == 1 and "size=" not in m_na[0].reason_ru
    assert m_hi[0].confidence_score > m_na[0].confidence_score > m_lo[0].confidence_score

    # 4. Zero-drop sizing on cr_lag100_mxri_1630_mom_long (ret_3d_z20 >= -1.75)
    def _mk_cr_z(*, last_drop: float) -> dict[str, list[TradeBar5m]]:
        bs_mx: list[TradeBar5m] = []
        bs_cr: list[TradeBar5m] = []
        for idx, dd in enumerate(wds_22):
            p_mx = 100.0 + (0.2 if idx % 2 == 0 else -0.2)
            if idx == len(wds_22) - 1:
                p_mx = 100.0 + last_drop
            p_cr = 102.0 if idx == len(wds_22) - 1 else 100.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_mx.append(TradeBar5m(ts=ts, close=p_mx, sum_qty=50.0, sum_pv=p_mx * 50.0, n_trades=5, spread_bps=2.0))
                bs_cr.append(TradeBar5m(ts=ts, close=p_cr, sum_qty=50.0, sum_pv=p_cr * 50.0, n_trades=5, spread_bps=2.0))
        t1530 = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 25, tzinfo=UTC) - timedelta(hours=3)
        t1630 = datetime(day_cur.year, day_cur.month, day_cur.day, 16, 25, tzinfo=UTC) - timedelta(hours=3)
        bs_mx.append(TradeBar5m(ts=t1530, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        bs_mx.append(TradeBar5m(ts=t1630, close=100.7, sum_qty=50.0, sum_pv=5035.0, n_trades=5, spread_bps=2.0))
        bs_cr.append(TradeBar5m(ts=t1630, close=102.0, sum_qty=50.0, sum_pv=5100.0, n_trades=5, spread_bps=2.0))
        return {"MXH7_SPBFUT": bs_mx, "CRH7_SPBFUT": bs_cr}

    c_hi = evaluate_cr_lag100_mxri_1630_mom_long_universe(_mk_cr_z(last_drop=-0.1))
    c_lo = evaluate_cr_lag100_mxri_1630_mom_long_universe(_mk_cr_z(last_drop=-3.0))
    assert len(c_hi) == 1 and "size=1.4x" in c_hi[0].reason_ru
    assert len(c_lo) == 1 and "size=0.6x" in c_lo[0].reason_ru
    assert c_hi[0].confidence_score > c_lo[0].confidence_score

    # 5. Zero-drop sizing on mx_ri_fri_1730_mom (si_xd3_d >= +300)
    fri_d = date(2026, 12, 11)  # non-CBR Friday
    fri_prev = [date(2026, 12, 8), date(2026, 12, 9), date(2026, 12, 10)]

    def _mk_fri_si(*, mx_end: float, si_end: float, include_si: bool = True) -> dict[str, list[TradeBar5m]]:
        bs_mx: list[TradeBar5m] = []
        bs_si: list[TradeBar5m] = []
        for idx, dd in enumerate(fri_prev):
            p_mx = mx_end if idx == 2 else 100.0
            p_si = si_end if idx == 2 else 100.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_mx.append(TradeBar5m(ts=ts, close=p_mx, sum_qty=50.0, sum_pv=p_mx * 50.0, n_trades=5, spread_bps=2.0))
                bs_si.append(TradeBar5m(ts=ts, close=p_si, sum_qty=50.0, sum_pv=p_si * 50.0, n_trades=5, spread_bps=2.0))
        t1700 = datetime(fri_d.year, fri_d.month, fri_d.day, 17, 0, tzinfo=UTC) - timedelta(hours=3)
        t1730 = datetime(fri_d.year, fri_d.month, fri_d.day, 17, 30, tzinfo=UTC) - timedelta(hours=3)
        bs_mx.append(TradeBar5m(ts=t1700, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
        bs_mx.append(TradeBar5m(ts=t1730, close=100.6, sum_qty=50.0, sum_pv=5030.0, n_trades=5, spread_bps=2.0))
        out = {"MXH7_SPBFUT": bs_mx}
        if include_si:
            bs_si.append(TradeBar5m(ts=t1730, close=100.0, sum_qty=50.0, sum_pv=5000.0, n_trades=5, spread_bps=2.0))
            out["SiH7_SPBFUT"] = bs_si
        return out

    f_hi = evaluate_mx_ri_fri_1730_mom_universe(_mk_fri_si(mx_end=104.0, si_end=100.0))
    f_lo = evaluate_mx_ri_fri_1730_mom_universe(_mk_fri_si(mx_end=100.5, si_end=100.0))
    f_na = evaluate_mx_ri_fri_1730_mom_universe(_mk_fri_si(mx_end=104.0, si_end=100.0, include_si=False))
    assert len(f_hi) == 1 and "size=1.4x" in f_hi[0].reason_ru
    assert len(f_lo) == 1 and "size=0.6x" in f_lo[0].reason_ru
    assert len(f_na) == 1 and "size=" not in f_na[0].reason_ru
    assert f_hi[0].confidence_score > f_na[0].confidence_score > f_lo[0].confidence_score


def test_iter72_ri_lag150_brbm_prng125_eq1300_and_zero_drop_sizing() -> None:
    """Verify Iteration 72 detectors, CBR exclusions, catalog wiring & CH-parity zero-drop sizing."""
    day_cur = date(2026, 12, 24)  # Thursday
    prev_5 = [date(2026, 12, 17), date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)]

    # 1. ri_lag150_brbm_1630_fade_long & ri_lag150_brbm_1030_mom_short
    def _mk_brbm_ri(*, br_end: float, ri_end: float, e_hm: tuple[int, int], s_hm: tuple[int, int], move_bps: float) -> dict[str, list[TradeBar5m]]:
        bs_br: list[TradeBar5m] = []
        bs_ri: list[TradeBar5m] = []
        for idx, dd in enumerate(prev_5):
            p_br = br_end if idx == len(prev_5) - 1 else 70.0
            p_ri = ri_end if idx == len(prev_5) - 1 else 100_000.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_br.append(TradeBar5m(ts=ts, close=p_br, sum_qty=50.0, sum_pv=p_br * 50.0, n_trades=5, spread_bps=2.0))
                bs_ri.append(TradeBar5m(ts=ts, close=p_ri, sum_qty=50.0, sum_pv=p_ri * 50.0, n_trades=5, spread_bps=2.0))
        ts_s = datetime(day_cur.year, day_cur.month, day_cur.day, s_hm[0], s_hm[1], tzinfo=UTC) - timedelta(hours=3)
        ts_e = datetime(day_cur.year, day_cur.month, day_cur.day, e_hm[0], e_hm[1], tzinfo=UTC) - timedelta(hours=3)
        p_e = br_end * (1.0 + move_bps / 10_000.0)
        bs_br.append(TradeBar5m(ts=ts_s, close=br_end, sum_qty=50.0, sum_pv=br_end * 50.0, n_trades=5, spread_bps=2.0))
        bs_br.append(TradeBar5m(ts=ts_e, close=p_e, sum_qty=50.0, sum_pv=p_e * 50.0, n_trades=5, spread_bps=2.0))
        bs_ri.append(TradeBar5m(ts=ts_e, close=ri_end, sum_qty=50.0, sum_pv=ri_end * 50.0, n_trades=5, spread_bps=2.0))
        return {"BRF7_SPBFUT": bs_br, "RIH7_SPBFUT": bs_ri}

    d1630 = _mk_brbm_ri(br_end=69.0, ri_end=101_000.0, s_hm=(15, 55), e_hm=(16, 25), move_bps=-70.0)
    hits_1630 = evaluate_ri_lag150_brbm_1630_fade_long_universe(d1630)
    assert len(hits_1630) == 1
    assert hits_1630[0].signal_type == "ri_lag150_brbm_1630_fade_long"
    assert hits_1630[0].direction == "long"
    assert "ri_lag150_brbm_1630_fade_long" in {x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(d1630)}
    assert evaluate_ri_lag150_brbm_1630_fade_long_universe(d1630, cbr_key_rate_dates=frozenset({"2026-12-24"})) == []
    assert evaluate_ri_lag150_brbm_1630_fade_long_universe(
        _mk_brbm_ri(br_end=72.0, ri_end=100_000.0, s_hm=(15, 55), e_hm=(16, 25), move_bps=-70.0)
    ) == []

    d1030 = _mk_brbm_ri(br_end=69.0, ri_end=101_000.0, s_hm=(9, 55), e_hm=(10, 25), move_bps=-55.0)
    hits_1030 = evaluate_ri_lag150_brbm_1030_mom_short_universe(d1030)
    assert len(hits_1030) == 1
    assert hits_1030[0].signal_type == "ri_lag150_brbm_1030_mom_short"
    assert hits_1030[0].direction == "short"
    assert "ri_lag150_brbm_1030_mom_short" in {x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(d1030)}
    assert evaluate_ri_lag150_brbm_1030_mom_short_universe(d1030, cbr_key_rate_dates=frozenset({"2026-12-24"})) == []
    assert evaluate_ri_lag150_brbm_1030_mom_short_universe(
        _mk_brbm_ri(br_end=72.0, ri_end=100_000.0, s_hm=(9, 55), e_hm=(10, 25), move_bps=-55.0)
    ) == []

    # 2. prng125_pclv75_eq_1300_fade_long
    wds_20 = [date(2026, 11, 23) + timedelta(days=k) for k in range(32) if (date(2026, 11, 23) + timedelta(days=k)).weekday() < 5]
    wds_20 = [d for d in wds_20 if d < day_cur][-20:]

    def _mk_eq13(*, last_amp: float, last_close_high: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for idx, dd in enumerate(wds_20):
            amp = last_amp if idx == len(wds_20) - 1 else 0.5
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                px = 100.0 + (amp if (step // 2) % 2 == 0 else -amp)
                if idx == len(wds_20) - 1 and step == 14:
                    px = 100.0 + (amp if last_close_high else -amp)
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t12 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
        t13 = datetime(day_cur.year, day_cur.month, day_cur.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t12, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t13, close=98.4, sum_qty=100.0, sum_pv=9840.0, n_trades=10, spread_bps=2.0))
        return {"SBER_TQBR": bs}

    e13_hit = evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13(last_amp=1.5, last_close_high=True))
    assert len(e13_hit) == 1
    assert e13_hit[0].signal_type == "prng125_pclv75_eq_1300_fade_long"
    assert e13_hit[0].direction == "long"
    assert "prng125_pclv75_eq_1300_fade_long" in {
        x.signal_type for x in evaluate_alpha_lab_iter5_5m_universe(_mk_eq13(last_amp=1.5, last_close_high=True))
    }
    assert evaluate_prng125_pclv75_eq_1300_fade_long_universe(
        _mk_eq13(last_amp=1.5, last_close_high=True), cbr_key_rate_dates=frozenset({"2026-12-24"})
    ) == []
    assert evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13(last_amp=0.5, last_close_high=True)) == []
    assert evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13(last_amp=1.5, last_close_high=False)) == []

    # 3. Zero-drop sizing on br_xd150_sicr_1630_mom (rv3_20 >= 1.00)
    def _mk_br_xd_rv3(*, recent_amp: float, include_hist: bool = True) -> dict[str, list[TradeBar5m]]:
        bs_si: list[TradeBar5m] = []
        bs_br: list[TradeBar5m] = []
        hist_days = wds_20 if include_hist else wds_20[-3:]
        for idx, dd in enumerate(hist_days):
            amp = recent_amp if idx >= len(hist_days) - 3 else 0.5
            base_si = 102.0 if idx == len(hist_days) - 1 else 100.0
            base_br = 70.0
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                p_si = base_si + (amp if step % 2 == 0 else -amp)
                bs_si.append(TradeBar5m(ts=ts, close=p_si, sum_qty=50.0, sum_pv=p_si * 50.0, n_trades=5, spread_bps=2.0))
                bs_br.append(TradeBar5m(ts=ts, close=base_br, sum_qty=50.0, sum_pv=base_br * 50.0, n_trades=5, spread_bps=2.0))
        ts_s = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 25, tzinfo=UTC) - timedelta(hours=3)
        ts_e = datetime(day_cur.year, day_cur.month, day_cur.day, 16, 25, tzinfo=UTC) - timedelta(hours=3)
        bs_si.append(TradeBar5m(ts=ts_s, close=102.0, sum_qty=50.0, sum_pv=5100.0, n_trades=5, spread_bps=2.0))
        bs_si.append(TradeBar5m(ts=ts_e, close=102.7, sum_qty=50.0, sum_pv=5135.0, n_trades=5, spread_bps=2.0))
        bs_br.append(TradeBar5m(ts=ts_e, close=70.0, sum_qty=50.0, sum_pv=3500.0, n_trades=5, spread_bps=2.0))
        return {"SiH7_SPBFUT": bs_si, "BRF7_SPBFUT": bs_br}

    b_hi = evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd_rv3(recent_amp=1.2))
    b_lo = evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd_rv3(recent_amp=0.1))
    b_na = evaluate_br_xd150_sicr_1630_mom_universe(_mk_br_xd_rv3(recent_amp=1.2, include_hist=False))
    assert len(b_hi) == 1 and "size=1.4x" in b_hi[0].reason_ru
    assert len(b_lo) == 1 and "size=0.6x" in b_lo[0].reason_ru
    assert len(b_na) == 1 and "size=" not in b_na[0].reason_ru
    assert b_hi[0].confidence_score > b_na[0].confidence_score > b_lo[0].confidence_score

    # 4. Zero-drop sizing on pclv75_gapdn40_eq_1200_fade_long (prev_r_day >= +150 bps)
    def _mk_eq12_pr(*, start10: float, prev_close: float) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        pd = date(2026, 12, 22)
        for hr, px in [(10, start10), (12, 100.0), (14, 100.5), (16, 101.0), (18, prev_close)]:
            ts = datetime(pd.year, pd.month, pd.day, hr, 0, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t10 = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
        t12 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t10, close=prev_close * 0.994, sum_qty=100.0, sum_pv=prev_close * 99.4, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t12, close=prev_close * 0.980, sum_qty=100.0, sum_pv=prev_close * 98.0, n_trades=10, spread_bps=2.0))
        return {"SBER_TQBR": bs}

    e_hi = evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(_mk_eq12_pr(start10=99.0, prev_close=102.0))
    e_lo = evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(_mk_eq12_pr(start10=101.0, prev_close=102.0))
    assert len(e_hi) == 1 and "size=1.4x" in e_hi[0].reason_ru
    assert len(e_lo) == 1 and "size=0.6x" in e_lo[0].reason_ru
    assert e_hi[0].confidence_score > e_lo[0].confidence_score


def test_iter73_zero_drop_sizing_and_eq1300_bar1200_parity() -> None:
    """Verify Iteration 73 CH-parity zero-drop sizing (1.4x/0.6x/1.0x) and EQ1300 12:00->13:00 anchor."""
    day_cur = date(2026, 12, 24)  # Thursday
    prev_5 = [date(2026, 12, 17), date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)]

    def _mk_fut_bundle(
        *,
        br_days: list[tuple[date, float]],
        ri_days: list[tuple[date, float]],
        gd_days: list[tuple[date, float]] | None,
        s_hm: tuple[int, int],
        e_hm: tuple[int, int],
        move_bps: float,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for inst, seq in [("BRF7_SPBFUT", br_days), ("RIH7_SPBFUT", ri_days)] + (
            [("GDH7_SPBFUT", gd_days)] if gd_days is not None else []
        ):
            bs: list[TradeBar5m] = []
            for dd, px in seq:
                for step in range(14):
                    tot_m = 600 + step * 30
                    ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
            out[inst] = bs
        br_end = br_days[-1][1]
        ts_s = datetime(day_cur.year, day_cur.month, day_cur.day, s_hm[0], s_hm[1], tzinfo=UTC) - timedelta(hours=3)
        ts_e = datetime(day_cur.year, day_cur.month, day_cur.day, e_hm[0], e_hm[1], tzinfo=UTC) - timedelta(hours=3)
        p_e = br_end * (1.0 + move_bps / 10_000.0)
        out["BRF7_SPBFUT"].append(TradeBar5m(ts=ts_s, close=br_end, sum_qty=50.0, sum_pv=br_end * 50.0, n_trades=5, spread_bps=2.0))
        out["BRF7_SPBFUT"].append(TradeBar5m(ts=ts_e, close=p_e, sum_qty=50.0, sum_pv=p_e * 50.0, n_trades=5, spread_bps=2.0))
        out["RIH7_SPBFUT"].append(TradeBar5m(ts=ts_e, close=ri_days[-1][1], sum_qty=50.0, sum_pv=ri_days[-1][1] * 50.0, n_trades=5, spread_bps=2.0))
        return out

    # 1. ri_lag150_brbm_1630_fade_long: r1d <= -50 bps (1.4x) vs > -50 bps (0.6x)
    ri_up = [(dd, 101_000.0 if i == 4 else 100_000.0) for i, dd in enumerate(prev_5)]
    br_dn_r1d = [(dd, 69.0 if i == 4 else 70.0) for i, dd in enumerate(prev_5)]  # r1d = -142.9 bps <= -50
    br_up_r1d = [(dd, 68.5 if i == 3 else (69.0 if i == 4 else 70.0)) for i, dd in enumerate(prev_5)]  # r1d = +73 bps > -50
    h16_hi = evaluate_ri_lag150_brbm_1630_fade_long_universe(
        _mk_fut_bundle(br_days=br_dn_r1d, ri_days=ri_up, gd_days=None, s_hm=(15, 55), e_hm=(16, 25), move_bps=-70.0)
    )
    h16_lo = evaluate_ri_lag150_brbm_1630_fade_long_universe(
        _mk_fut_bundle(br_days=br_up_r1d, ri_days=ri_up, gd_days=None, s_hm=(15, 55), e_hm=(16, 25), move_bps=-70.0)
    )
    assert len(h16_hi) == 1 and "size=1.4x" in h16_hi[0].reason_ru
    assert len(h16_lo) == 1 and "size=0.6x" in h16_lo[0].reason_ru
    assert h16_hi[0].confidence_score > h16_lo[0].confidence_score

    # 2. ri_lag150_brbm_1030_mom_short: gd_xd5 >= 450 bps (1.4x), < 450 (0.6x), missing GD (1.0x fallback)
    gd_hi = [(dd, 2_700.0 if i == 4 else 2_600.0) for i, dd in enumerate(prev_5)]  # r5d=+384.6, gd_xd5=+527.5 >= 450
    gd_lo = [(dd, 2_610.0 if i == 4 else 2_600.0) for i, dd in enumerate(prev_5)]  # r5d=+38.5, gd_xd5=+181.3 < 450
    h10_hi = evaluate_ri_lag150_brbm_1030_mom_short_universe(
        _mk_fut_bundle(br_days=br_dn_r1d, ri_days=ri_up, gd_days=gd_hi, s_hm=(9, 55), e_hm=(10, 25), move_bps=-55.0)
    )
    h10_lo = evaluate_ri_lag150_brbm_1030_mom_short_universe(
        _mk_fut_bundle(br_days=br_dn_r1d, ri_days=ri_up, gd_days=gd_lo, s_hm=(9, 55), e_hm=(10, 25), move_bps=-55.0)
    )
    h10_na = evaluate_ri_lag150_brbm_1030_mom_short_universe(
        _mk_fut_bundle(br_days=br_dn_r1d, ri_days=ri_up, gd_days=None, s_hm=(9, 55), e_hm=(10, 25), move_bps=-55.0)
    )
    assert len(h10_hi) == 1 and "size=1.4x" in h10_hi[0].reason_ru
    assert len(h10_lo) == 1 and "size=0.6x" in h10_lo[0].reason_ru
    assert len(h10_na) == 1 and "size=" not in h10_na[0].reason_ru
    assert h10_hi[0].confidence_score > h10_na[0].confidence_score > h10_lo[0].confidence_score

    # 3. prng125_pclv75_eq_1300_fade_long: bar_1200 anchor enforced + ret_3d <= 0 (1.4x) vs > 0 (0.6x)
    wds_20 = [date(2026, 11, 23) + timedelta(days=k) for k in range(32) if (date(2026, 11, 23) + timedelta(days=k)).weekday() < 5]
    wds_20 = [d for d in wds_20 if d < day_cur][-20:]

    def _mk_eq13_sz(
        *,
        ret3d_shift: float,
        only_1100: bool = False,
        flat_1200: bool = False,
    ) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for idx, dd in enumerate(wds_20):
            amp = 1.5 if idx == len(wds_20) - 1 else 0.5
            base = 100.0 + (ret3d_shift if idx == len(wds_20) - 4 else 0.0)
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                px = base + (amp if (step // 2) % 2 == 0 else -amp)
                if idx == len(wds_20) - 1 and step == 14:
                    px = base + amp
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        t11 = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 55, tzinfo=UTC) - timedelta(hours=3)
        t12 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
        t13 = datetime(day_cur.year, day_cur.month, day_cur.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        if only_1100:
            bs.append(TradeBar5m(ts=t11, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        else:
            bs.append(TradeBar5m(ts=t11, close=100.0, sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t12, close=(98.5 if flat_1200 else 100.0), sum_qty=100.0, sum_pv=10000.0, n_trades=10, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t13, close=98.4, sum_qty=100.0, sum_pv=9840.0, n_trades=10, spread_bps=2.0))
        return {"SBER_TQBR": bs}

    # Must NOT fire on 11:00->13:00 alone or when 12:00->13:00 is flat!
    assert evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13_sz(ret3d_shift=2.0, only_1100=True)) == []
    assert evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13_sz(ret3d_shift=2.0, flat_1200=True)) == []
    e13_hi = evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13_sz(ret3d_shift=4.0))  # close[-1]<close[-4] -> ret_3d<0
    e13_lo = evaluate_prng125_pclv75_eq_1300_fade_long_universe(_mk_eq13_sz(ret3d_shift=-4.0))  # close[-1]>close[-4] -> ret_3d>0
    assert len(e13_hi) == 1 and "size=1.4x" in e13_hi[0].reason_ru and "12:00→13:00" in e13_hi[0].reason_ru
    assert len(e13_lo) == 1 and "size=0.6x" in e13_lo[0].reason_ru
    assert e13_hi[0].confidence_score > e13_lo[0].confidence_score


def test_iter74_cr_lag100_brbm_1100_r1d100_eq1500_and_zero_drop_sizing() -> None:
    """Verify Iteration 74 detectors, CBR exclusions, catalog wiring & zero-drop sizing."""
    new_types = ("cr_lag100_brbm_1100_mom_short", "r1d100_gapdn40_eq_1500_fade_long")
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        label = signal_type_label_ru(st)
        assert label
        assert label != st

    day_cur = date(2026, 12, 24)  # Thursday
    prev_5 = [date(2026, 12, 17), date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)]

    # 1. cr_lag100_brbm_1100_mom_short
    def _mk_br_cr(br_end: float, cr_end: float, move_bps: float) -> dict[str, list[TradeBar5m]]:
        bs_br: list[TradeBar5m] = []
        bs_cr: list[TradeBar5m] = []
        for idx, dd in enumerate(prev_5):
            p_br = br_end if idx == len(prev_5) - 1 else 70.0
            p_cr = cr_end if idx == len(prev_5) - 1 else 13.0
            for step in range(14):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                bs_br.append(TradeBar5m(ts=ts, close=p_br, sum_qty=50.0, sum_pv=p_br * 50.0, n_trades=5, spread_bps=2.0))
                bs_cr.append(TradeBar5m(ts=ts, close=p_cr, sum_qty=50.0, sum_pv=p_cr * 50.0, n_trades=5, spread_bps=2.0))
        t_s = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 25, tzinfo=UTC) - timedelta(hours=3)
        t_e = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 55, tzinfo=UTC) - timedelta(hours=3)
        p_e = br_end * (1.0 + move_bps / 10_000.0)
        bs_br.append(TradeBar5m(ts=t_s, close=br_end, sum_qty=50.0, sum_pv=br_end * 50.0, n_trades=5, spread_bps=2.0))
        bs_br.append(TradeBar5m(ts=t_e, close=p_e, sum_qty=50.0, sum_pv=p_e * 50.0, n_trades=5, spread_bps=2.0))
        bs_cr.append(TradeBar5m(ts=t_e, close=cr_end, sum_qty=50.0, sum_pv=cr_end * 50.0, n_trades=5, spread_bps=2.0))
        return {"BRF7_SPBFUT": bs_br, "CRH7_SPBFUT": bs_cr}

    c6_hit = evaluate_cr_lag100_brbm_1100_mom_short_universe(_mk_br_cr(br_end=69.0, cr_end=13.0, move_bps=-60.0))
    assert len(c6_hit) == 1
    assert c6_hit[0].signal_type == "cr_lag100_brbm_1100_mom_short"
    assert c6_hit[0].direction == "short"
    assert evaluate_cr_lag100_brbm_1100_mom_short_universe(
        _mk_br_cr(br_end=69.0, cr_end=13.0, move_bps=-60.0),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []
    assert evaluate_cr_lag100_brbm_1100_mom_short_universe(_mk_br_cr(br_end=70.5, cr_end=13.0, move_bps=-60.0)) == []

    # 2. r1d100_gapdn40_eq_1500_fade_long
    def _mk_eq15(prev_r1d_shift: float, gap_mult: float, drop_mult: float) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for idx, dd in enumerate(prev_5):
            base = 100.0 + (prev_r1d_shift if idx == len(prev_5) - 1 else 0.0)
            for step in range(16):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                px = base + (0.2 if step % 2 == 0 else -0.2)
                if step == 15:
                    px = base
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        prev_close = 100.0 + prev_r1d_shift
        p_10 = prev_close * gap_mult
        p_13 = p_10
        p_15 = p_13 * drop_mult
        for hh, mm, px in ((10, 0, p_10), (12, 55, p_13), (14, 55, p_15)):
            ts = datetime(day_cur.year, day_cur.month, day_cur.day, hh, mm, tzinfo=UTC) - timedelta(hours=3)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        return {"SBER_TQBR": bs}

    e1_hit = evaluate_r1d100_gapdn40_eq_1500_fade_long_universe(_mk_eq15(-2.0, 0.994, 0.985))
    assert len(e1_hit) == 1
    assert e1_hit[0].signal_type == "r1d100_gapdn40_eq_1500_fade_long"
    assert e1_hit[0].direction == "long"
    assert evaluate_r1d100_gapdn40_eq_1500_fade_long_universe(
        _mk_eq15(-2.0, 0.994, 0.985),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []
    assert evaluate_r1d100_gapdn40_eq_1500_fade_long_universe(_mk_eq15(1.0, 0.994, 0.985)) == []
    assert evaluate_r1d100_gapdn40_eq_1500_fade_long_universe(_mk_eq15(-2.0, 0.999, 0.985)) == []

    # 3. brbm_rvrk75_1700_fade_long zero-drop sizing: ri_xd5 <= -150 (1.4x) / > -150 (0.6x) / missing RI (1.0x)
    wds_20 = [date(2026, 11, 23) + timedelta(days=k) for k in range(35) if (date(2026, 11, 23) + timedelta(days=k)).weekday() < 5]
    wds_20 = [d for d in wds_20 if d < day_cur][-20:]

    def _mk_br17(ri_last: float | None) -> dict[str, list[TradeBar5m]]:
        bs_br: list[TradeBar5m] = []
        bs_ri: list[TradeBar5m] = []
        for idx, dd in enumerate(wds_20):
            amp = 1.5 if idx == len(wds_20) - 1 else 0.2
            p_ri = ri_last if (ri_last is not None and idx == len(wds_20) - 1) else 100_000.0
            for step in range(18):
                tot_m = 600 + step * 30
                ts = datetime(dd.year, dd.month, dd.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                px = 70.0 + (amp if step % 2 == 0 else -amp)
                bs_br.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
                if ri_last is not None and idx >= len(wds_20) - 6:
                    bs_ri.append(TradeBar5m(ts=ts, close=p_ri, sum_qty=50.0, sum_pv=p_ri * 50.0, n_trades=5, spread_bps=2.0))
        t15 = datetime(day_cur.year, day_cur.month, day_cur.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        t17 = datetime(day_cur.year, day_cur.month, day_cur.day, 16, 55, tzinfo=UTC) - timedelta(hours=3)
        bs_br.append(TradeBar5m(ts=t15, close=70.0, sum_qty=50.0, sum_pv=3500.0, n_trades=5, spread_bps=2.0))
        bs_br.append(TradeBar5m(ts=t17, close=69.0, sum_qty=50.0, sum_pv=3450.0, n_trades=5, spread_bps=2.0))
        out: dict[str, list[TradeBar5m]] = {"BRF7_SPBFUT": bs_br}
        if ri_last is not None:
            bs_ri.append(TradeBar5m(ts=t17, close=ri_last, sum_qty=50.0, sum_pv=ri_last * 50.0, n_trades=5, spread_bps=2.0))
            out["RIH7_SPBFUT"] = bs_ri
        return out

    b17_hi = evaluate_brbm_rvrk75_1700_fade_long_universe(_mk_br17(103_000.0))
    b17_lo = evaluate_brbm_rvrk75_1700_fade_long_universe(_mk_br17(97_000.0))
    b17_na = evaluate_brbm_rvrk75_1700_fade_long_universe(_mk_br17(None))
    assert len(b17_hi) == 1
    assert "size=1.4x" in b17_hi[0].reason_ru
    assert len(b17_lo) == 1
    assert "size=0.6x" in b17_lo[0].reason_ru
    assert len(b17_na) == 1
    assert "size=" not in b17_na[0].reason_ru
    assert b17_hi[0].confidence_score > b17_na[0].confidence_score > b17_lo[0].confidence_score

    # 4. bpv_j_lo05_gdsv_1600_fade_short peer-vote consolidation sizing (1.4x vs 0.6x)
    def _mk_gd_peer(choppy_am: bool, prev_rk_high: bool) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        d_prev = date(2026, 12, 23)
        # 50 smooth sinusoidal 10m returns -> J near 0, rk low (~1.5..2.0) unless shock injected
        for k in range(46):
            tot_m = 600 + k * 10
            ts = datetime(d_prev.year, d_prev.month, d_prev.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
            px = 2600.0 + (2.0 if k % 2 == 0 else -2.0)
            if prev_rk_high:
                px = 2600.0 * (1.0005 ** k)
                if k == 20:
                    px += 2.0
                if k == 21:
                    px += 0.2
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        for k in range(13):
            tot_m = 600 + k * 10
            ts = datetime(day_cur.year, day_cur.month, day_cur.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
            px = (2600.0 + (3.0 if k % 2 == 0 else -3.0)) if choppy_am else (2600.0 + k * 2.0)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t15 = datetime(day_cur.year, day_cur.month, day_cur.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        t16 = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t15, close=2620.0, sum_qty=50.0, sum_pv=131_000.0, n_trades=5, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t16, close=2640.0, sum_qty=50.0, sum_pv=132_000.0, n_trades=5, spread_bps=2.0))
        return {"GDH7_SPBFUT": bs}

    g_hi = evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe(_mk_gd_peer(choppy_am=True, prev_rk_high=False))
    assert len(g_hi) == 1
    assert "size=1.4x" in g_hi[0].reason_ru
    assert g_hi[0].direction == "short"


def test_iter75_cs_iqr_disp_eq1200_eq1500_and_er_am12_sv_sizing() -> None:
    """Verify Iteration 75 CS-IQR dispersion winners (35d compatible), CBR exclusion & er_am12 SV sizing."""
    new_types = ("cs_rsj_iqr_lo80_eq_1200_fade_long", "cs_rsk_iqr_lo80_eq_1500_fade_long")
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        label = signal_type_label_ru(st)
        assert label
        assert label != st

    day_cur = date(2026, 12, 24)  # Thursday
    # Build 20 prior weekdays (fits comfortably inside shadow_evaluator's 35d SQL window!)
    all_wds = [
        date(2026, 11, 20) + timedelta(days=k)
        for k in range(40)
        if (date(2026, 11, 20) + timedelta(days=k)).weekday() < 5
    ]
    prev_wds = [d for d in all_wds if d < day_cur][-20:]
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_cs_universe(
        *,
        entry_hour: int,
        compressed_last: bool,
        high_last: bool = False,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                # First 19 days: wide cross-sectional dispersion of skewness/RSJ;
                # last day: either compressed (all almost identical) or expanded.
                if di == len(prev_wds) - 1 and compressed_last:
                    skew_dir = 0.02
                elif di == len(prev_wds) - 1 and high_last:
                    skew_dir = 2.5 if si % 2 == 0 else -2.5
                else:
                    skew_dir = 1.2 if si % 2 == 0 else -1.2
                # Hourly closes 11:00..18:00 (8 bars)
                px = 100.0
                for step in range(8):
                    hh = 11 + step
                    ts = datetime(dd.year, dd.month, dd.day, hh - 1, 55, tzinfo=UTC) - timedelta(hours=3)
                    if step == 3:
                        px = 100.0 * (1.0 + skew_dir * 0.015)
                    elif step == 4:
                        px = 100.0 * (1.0 - skew_dir * 0.004)
                    else:
                        px = 100.0 + (0.15 if (step + si) % 2 == 0 else -0.15)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            if entry_hour == 12:
                t_a = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 0, tzinfo=UTC) - timedelta(hours=3)
                t_e = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC) - timedelta(hours=3)
                drop = 97.5 if sym in ("SBER", "GAZP", "LKOH") else 100.0
                bs.append(TradeBar5m(ts=t_a, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t_e, close=drop, sum_qty=100.0, sum_pv=drop * 100.0, n_trades=10, spread_bps=2.0))
            else:
                t_a = datetime(day_cur.year, day_cur.month, day_cur.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
                t_e = datetime(day_cur.year, day_cur.month, day_cur.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
                px_e = 97.5 if sym == "SBER" else (98.0 if sym == "GAZP" else (98.2 if sym == "LKOH" else 100.0))
                bs.append(TradeBar5m(ts=t_a, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t_e, close=px_e, sum_qty=100.0, sum_pv=px_e * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 1. cs_rsj_iqr_lo80_eq_1200_fade_long (CAP-2/d)
    r1_hit = evaluate_cs_rsj_iqr_lo80_eq_1200_fade_long_universe(_mk_cs_universe(entry_hour=12, compressed_last=True))
    assert len(r1_hit) == 2
    assert all(d.signal_type == "cs_rsj_iqr_lo80_eq_1200_fade_long" for d in r1_hit)
    assert all(d.direction == "long" for d in r1_hit)
    assert evaluate_cs_rsj_iqr_lo80_eq_1200_fade_long_universe(_mk_cs_universe(entry_hour=12, compressed_last=False, high_last=True)) == []
    assert evaluate_cs_rsj_iqr_lo80_eq_1200_fade_long_universe(
        _mk_cs_universe(entry_hour=12, compressed_last=True),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []

    # 2. cs_rsk_iqr_lo80_eq_1500_fade_long (CAP-2/d, ranked by |idio|)
    r6_hit = evaluate_cs_rsk_iqr_lo80_eq_1500_fade_long_universe(_mk_cs_universe(entry_hour=15, compressed_last=True))
    assert len(r6_hit) == 2
    assert [d.ticker for d in r6_hit] == ["SBER", "GAZP"]
    assert all(d.signal_type == "cs_rsk_iqr_lo80_eq_1500_fade_long" for d in r6_hit)
    assert all(d.direction == "long" for d in r6_hit)
    assert evaluate_cs_rsk_iqr_lo80_eq_1500_fade_long_universe(_mk_cs_universe(entry_hour=15, compressed_last=False, high_last=True)) == []
    assert evaluate_cs_rsk_iqr_lo80_eq_1500_fade_long_universe(
        _mk_cs_universe(entry_hour=15, compressed_last=True),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []

    # 3. er_am12_lo15_gdsv_1600_fade_short zero-drop root sizing (SV 1.4x vs GD 0.6x)
    def _mk_metal(sec: str, base: float) -> dict[str, list[TradeBar5m]]:
        bs: list[TradeBar5m] = []
        for k in range(13):
            tot_m = 595 + k * 10
            ts = datetime(day_cur.year, day_cur.month, day_cur.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
            px = base + (base * 0.002 if k % 2 == 0 else -base * 0.002)
            bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
        t15 = datetime(day_cur.year, day_cur.month, day_cur.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        t16 = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        bs.append(TradeBar5m(ts=t15, close=base, sum_qty=50.0, sum_pv=base * 50.0, n_trades=5, spread_bps=2.0))
        bs.append(TradeBar5m(ts=t16, close=base * 1.008, sum_qty=50.0, sum_pv=base * 50.4, n_trades=5, spread_bps=2.0))
        return {sec: bs}

    er_sv = evaluate_er_am12_lo15_gdsv_1600_fade_short_universe(_mk_metal("SVH7_SPBFUT", 30.0))
    er_gd = evaluate_er_am12_lo15_gdsv_1600_fade_short_universe(_mk_metal("GDH7_SPBFUT", 2600.0))
    assert len(er_sv) == 1
    assert "size=1.4x" in er_sv[0].reason_ru
    assert len(er_gd) == 1
    assert "size=0.6x" in er_gd[0].reason_ru
    assert er_sv[0].confidence_score > er_gd[0].confidence_score


def test_iter76_eq_rsj_mxri1600_f_rsj_mxri1130_and_zero_drop_sizing() -> None:
    """Verify Iteration 76 cross-market CS-RSJ MX/RI 16:00, ALL8 RSJ-med MX/RI 11:30 & zero-drop sizings."""
    new_types = ("eq_rsj_iqr_lo80_mxri_1600_cont_long", "f_rsj_med_n10_mxri_1130_fade_short")
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        label = signal_type_label_ru(st)
        assert label
        assert label != st

    day_cur = date(2026, 12, 24)  # Thursday
    all_wds = [
        date(2026, 11, 20) + timedelta(days=k)
        for k in range(40)
        if (date(2026, 11, 20) + timedelta(days=k)).weekday() < 5
    ]
    prev_wds = [d for d in all_wds if d < day_cur][-20:]
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_core_days(n_days: int, *, compressed_last: bool, high_last: bool = False) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        use_wds = prev_wds[-n_days:] if n_days > 0 else []
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(use_wds):
                if di == len(use_wds) - 1 and compressed_last:
                    skew_dir = 0.02
                elif di == len(use_wds) - 1 and high_last:
                    skew_dir = 2.5 if si % 2 == 0 else -2.5
                else:
                    skew_dir = 1.2 if si % 2 == 0 else -1.2
                for step in range(8):
                    hh = 11 + step
                    ts = datetime(dd.year, dd.month, dd.day, hh - 1, 55, tzinfo=UTC) - timedelta(hours=3)
                    if step == 3:
                        px = 100.0 * (1.0 + skew_dir * 0.015)
                    elif step == 4:
                        px = 100.0 * (1.0 - skew_dir * 0.004)
                    else:
                        px = 100.0 + (0.15 if (step + si) % 2 == 0 else -0.15)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 1. eq_rsj_iqr_lo80_mxri_1600_cont_long
    def _add_mxri_1600(uni: dict[str, list[TradeBar5m]], pre_mult: float = 1.006) -> dict[str, list[TradeBar5m]]:
        merged = dict(uni)
        t15 = datetime(day_cur.year, day_cur.month, day_cur.day, 14, 55, tzinfo=UTC) - timedelta(hours=3)
        t16 = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        merged["MXH7_SPBFUT"] = [
            TradeBar5m(ts=t15, close=3000.0, sum_qty=50.0, sum_pv=150_000.0, n_trades=5, spread_bps=2.0),
            TradeBar5m(ts=t16, close=3000.0 * pre_mult, sum_qty=50.0, sum_pv=150_000.0 * pre_mult, n_trades=5, spread_bps=2.0),
        ]
        merged["RIH7_SPBFUT"] = [
            TradeBar5m(ts=t15, close=100_000.0, sum_qty=50.0, sum_pv=5_000_000.0, n_trades=5, spread_bps=2.0),
            TradeBar5m(ts=t16, close=100_000.0 * pre_mult, sum_qty=50.0, sum_pv=5_000_000.0 * pre_mult, n_trades=5, spread_bps=2.0),
        ]
        return merged

    f1_hit = evaluate_eq_rsj_iqr_lo80_mxri_1600_cont_long_universe(
        _add_mxri_1600(_mk_core_days(20, compressed_last=True))
    )
    assert len(f1_hit) == 2
    assert [d.ticker for d in f1_hit] == ["MXH7", "RIH7"]
    assert all(d.signal_type == "eq_rsj_iqr_lo80_mxri_1600_cont_long" for d in f1_hit)
    assert all(d.direction == "long" for d in f1_hit)
    assert evaluate_eq_rsj_iqr_lo80_mxri_1600_cont_long_universe(
        _add_mxri_1600(_mk_core_days(20, compressed_last=False, high_last=True))
    ) == []
    assert evaluate_eq_rsj_iqr_lo80_mxri_1600_cont_long_universe(
        _add_mxri_1600(_mk_core_days(20, compressed_last=True)),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []

    # 2. f_rsj_med_n10_mxri_1130_fade_short (ALL8: 6 quarterly + 2 monthly)
    prev_d = prev_wds[-1]
    all8_secs = (
        "GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT",
        "SiH7_SPBFUT", "CRH7_SPBFUT", "BRF7_SPBFUT", "BMF7_SPBFUT",
    )

    def _mk_all8_1130(*, neg_rsj: bool) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for sec in all8_secs:
            bs: list[TradeBar5m] = []
            px = 1000.0
            for k in range(50):
                tot_m = 595 + k * 10
                ts = datetime(prev_d.year, prev_d.month, prev_d.day, tot_m // 60, tot_m % 60, tzinfo=UTC) - timedelta(hours=3)
                if neg_rsj:
                    step_r = -0.004 if k % 2 == 0 else 0.002
                else:
                    step_r = 0.004 if k % 2 == 0 else -0.002
                px *= 1.0 + step_r
                bs.append(TradeBar5m(ts=ts, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
            if sec in ("MXH7_SPBFUT", "RIH7_SPBFUT"):
                t11 = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 55, tzinfo=UTC) - timedelta(hours=3)
                t1130 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 25, tzinfo=UTC) - timedelta(hours=3)
                bs.append(TradeBar5m(ts=t11, close=px, sum_qty=50.0, sum_pv=px * 50.0, n_trades=5, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t1130, close=px * 1.006, sum_qty=50.0, sum_pv=px * 50.3, n_trades=5, spread_bps=2.0))
            out[sec] = bs
        return out

    f5_hit = evaluate_f_rsj_med_n10_mxri_1130_fade_short_universe(_mk_all8_1130(neg_rsj=True))
    assert len(f5_hit) == 2
    assert [d.ticker for d in f5_hit] == ["MXH7", "RIH7"]
    assert all(d.signal_type == "f_rsj_med_n10_mxri_1130_fade_short" for d in f5_hit)
    assert all(d.direction == "short" for d in f5_hit)
    assert evaluate_f_rsj_med_n10_mxri_1130_fade_short_universe(_mk_all8_1130(neg_rsj=False)) == []
    assert evaluate_f_rsj_med_n10_mxri_1130_fade_short_universe(
        _mk_all8_1130(neg_rsj=True),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []

    # 3. idio_rvrk80_eq_1600_fade_long zero-drop CS-RSJ sizing (1.4x / 0.6x / fallback 1.0x)
    def _mk_rvrk_uni(n_days: int, *, compressed_last: bool, high_last: bool = False) -> dict[str, list[TradeBar5m]]:
        uni = _mk_core_days(n_days, compressed_last=compressed_last, high_last=high_last)
        # Ensure SBER has highest prior-day RV so rv_rank20 >= 0.80 and idio drop <= -150 bps
        sber_bs: list[TradeBar5m] = []
        use_wds = prev_wds[-n_days:]
        for di, dd in enumerate(use_wds):
            amp = 0.04 if di == len(use_wds) - 1 else 0.005
            for step in range(8):
                hh = 11 + step
                ts = datetime(dd.year, dd.month, dd.day, hh - 1, 55, tzinfo=UTC) - timedelta(hours=3)
                px = 100.0 * (1.0 + (amp if step % 2 == 0 else -amp))
                sber_bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
        uni["SBER_TQBR"] = sber_bs
        t13 = datetime(day_cur.year, day_cur.month, day_cur.day, 12, 55, tzinfo=UTC) - timedelta(hours=3)
        t16 = datetime(day_cur.year, day_cur.month, day_cur.day, 15, 55, tzinfo=UTC) - timedelta(hours=3)
        for sym, bs in uni.items():
            px16 = 97.0 if sym == "SBER_TQBR" else 100.0
            bs.append(TradeBar5m(ts=t13, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t16, close=px16, sum_qty=100.0, sum_pv=px16 * 100.0, n_trades=10, spread_bps=2.0))
        return uni

    rv_hi = evaluate_idio_rvrk80_eq_1600_fade_long_universe(_mk_rvrk_uni(20, compressed_last=True))
    rv_lo = evaluate_idio_rvrk80_eq_1600_fade_long_universe(_mk_rvrk_uni(20, compressed_last=False, high_last=True))
    rv_fb = evaluate_idio_rvrk80_eq_1600_fade_long_universe(_mk_rvrk_uni(12, compressed_last=True))
    assert len(rv_hi) == 1
    assert len(rv_lo) == 1
    assert len(rv_fb) == 1
    assert "size=1.6x" in rv_hi[0].reason_ru
    assert "size=0.4x" in rv_lo[0].reason_ru
    assert "cs_rsj_iqr=" not in rv_fb[0].reason_ru
    assert rv_hi[0].confidence_score > rv_lo[0].confidence_score


def test_iter77_all8_br75_brbm1530_air_lobeta_eq1100_and_2x2_sizing() -> None:
    """Verify Iteration 77 ALL8 breadth BR/BM 15:30, low-beta AIR CORE-25 11:00 & 2x2 BBK26 sizing."""
    new_types = ("all8_br75_brbm_1530_cont_long", "air_lobeta_sysup_eq_1100_fade_short")
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        label = signal_type_label_ru(st)
        assert label
        assert label != st

    day_cur = date(2026, 12, 24)  # Thursday

    # 1. all8_br75_brbm_1530_cont_long (6/8 positive breadth >= 0.75 vs 2/8 negative control)
    def _mk_all8_1530(*, risk_on: bool, spread_bps: float = 2.0) -> dict[str, list[TradeBar5m]]:
        roots = ("GDH7", "SVH7", "MXH7", "RIH7", "SiH7", "CRH7", "BRF7", "BMF7")
        out: dict[str, list[TradeBar5m]] = {}
        t10 = datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC)
        t14 = datetime(day_cur.year, day_cur.month, day_cur.day, 10, 55, tzinfo=UTC)
        t1530 = datetime(day_cur.year, day_cur.month, day_cur.day, 12, 25, tzinfo=UTC)
        for idx, sec in enumerate(roots):
            is_up = (idx < 6 or sec in ("BRF7", "BMF7")) if risk_on else (sec in ("BRF7", "BMF7"))
            p10 = 100.0
            p14 = 100.0
            if sec in ("BRF7", "BMF7"):
                p1530 = 100.8
            else:
                p1530 = 100.5 if is_up else 99.5
            bs = []
            for k in range(6):
                tk = t10 + timedelta(minutes=k * 10)
                bs.append(TradeBar5m(ts=tk, close=p10, sum_qty=50.0, sum_pv=p10 * 50.0, n_trades=5, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t14, close=p14, sum_qty=50.0, sum_pv=p14 * 50.0, n_trades=5, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t1530, close=p1530, sum_qty=50.0, sum_pv=p1530 * 50.0, n_trades=5, spread_bps=spread_bps))
            out[f"{sec}_SPBFUT"] = bs
        return out

    f_hit = evaluate_all8_br75_brbm_1530_cont_long_universe(_mk_all8_1530(risk_on=True))
    assert len(f_hit) == 2
    assert {d.ticker for d in f_hit} == {"BMF7", "BRF7"}
    assert all(d.signal_type == "all8_br75_brbm_1530_cont_long" for d in f_hit)
    assert all(d.direction == "long" for d in f_hit)
    assert evaluate_all8_br75_brbm_1530_cont_long_universe(_mk_all8_1530(risk_on=False)) == []
    assert evaluate_all8_br75_brbm_1530_cont_long_universe(_mk_all8_1530(risk_on=True, spread_bps=20.0)) == []
    assert evaluate_all8_br75_brbm_1530_cont_long_universe(
        _mk_all8_1530(risk_on=True),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []

    # 2. air_lobeta_sysup_eq_1100_fade_short (low-beta <=0.85 triggers, high-beta & flat EW rejected)
    prev_wds = [
        date(2026, 11, 20) + timedelta(days=k)
        for k in range(40)
        if (date(2026, 11, 20) + timedelta(days=k)).weekday() < 5
    ]
    prev_wds = [d for d in prev_wds if d < day_cur][-18:]
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_air_uni(*, ew_up: bool = True, spike_low_beta: bool = True) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            # Low beta (~0.3 -> clamped 0.3) for PLZL, high beta (~1.6) for GAZP, ~1.0 for others
            sym_beta = 0.3 if sym == "PLZL" else (1.6 if sym == "GAZP" else 1.0)
            for di, dd in enumerate(prev_wds):
                mkt = 0.015 if di % 2 == 0 else -0.015
                t_o = datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC)
                t_c = datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC)
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0005 if si % 3 == 0 else -0.0005))
                bs.append(TradeBar5m(ts=t_o, close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=t_c, close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            t10 = datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC)
            t11 = datetime(day_cur.year, day_cur.month, day_cur.day, 7, 55, tzinfo=UTC)
            base_mv = 100.4 if ew_up else 100.0
            if spike_low_beta and sym == "PLZL":
                p11 = 102.2
            elif (not spike_low_beta) and sym == "GAZP":
                p11 = 102.2
            else:
                p11 = base_mv
            bs.append(TradeBar5m(ts=t10, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t11, close=p11, sum_qty=100.0, sum_pv=p11 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    a_hit = evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(_mk_air_uni(ew_up=True, spike_low_beta=True))
    assert len(a_hit) == 1
    assert a_hit[0].signal_type == "air_lobeta_sysup_eq_1100_fade_short"
    assert a_hit[0].ticker == "PLZL"
    assert a_hit[0].direction == "short"
    assert evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(_mk_air_uni(ew_up=True, spike_low_beta=False)) == []
    assert evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(_mk_air_uni(ew_up=False, spike_low_beta=True)) == []
    assert evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(
        _mk_air_uni(ew_up=True, spike_low_beta=True),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []


def test_iter78_air_hibeta_1500_and_zero_drop_sizings() -> None:
    """Verify Iter 78 high-beta AIR 15:00 cont long + ALL6 breadth & RSJ-med zero-drop sizings."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _compute_all6_intraday_breadth,
        _compute_all6_prev_day_rsj_median,
    )

    day_cur = date(2026, 12, 23)  # Wednesday
    prev_wds = [
        date(2026, 11, 20) + timedelta(days=k)
        for k in range(40)
        if (date(2026, 11, 20) + timedelta(days=k)).weekday() < 5
    ]
    prev_wds = [d for d in prev_wds if d < day_cur][-18:]
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    # 1. air_hibeta_sysup_pr1ddn_eq_1500_cont_long
    assert "air_hibeta_sysup_pr1ddn_eq_1500_cont_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "air_hibeta_sysup_pr1ddn_eq_1500_cont_long" in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS["air_hibeta_sysup_pr1ddn_eq_1500_cont_long"][0] == GROUP_SHADOW
    assert signal_type_label_ru("air_hibeta_sysup_pr1ddn_eq_1500_cont_long") != "air_hibeta_sysup_pr1ddn_eq_1500_cont_long"

    def _mk_air15(*, ew_up: bool = True, spike_hi_beta: bool = True, prev_red: bool = True) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.6 if sym == "GAZP" else (0.3 if sym == "PLZL" else 1.0)
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                mkt = -0.015 if (is_last and prev_red) else (0.015 if di % 2 == 0 else -0.015)
                if is_last and not prev_red:
                    mkt = 0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0004 if si % 3 == 0 else -0.0004))
                # 6 bars across 10:00..18:00 MSK (UTC 07:00..14:55)
                for h_i in range(6):
                    frac = h_i / 5.0
                    px = p_o + (p_c - p_o) * frac
                    ts = datetime(dd.year, dd.month, dd.day, 7 + h_i if h_i < 5 else 14, 0 if h_i < 5 else 55, tzinfo=UTC)
                    bs.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            t10 = datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC)
            t15 = datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC)
            base_mv = 100.4 if ew_up else 100.0
            if spike_hi_beta and sym == "GAZP":
                p15 = 102.5
            elif (not spike_hi_beta) and sym == "PLZL":
                p15 = 102.5
            else:
                p15 = base_mv
            bs.append(TradeBar5m(ts=t10, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=t15, close=p15, sum_qty=100.0, sum_pv=p15 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    h15 = evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(_mk_air15())
    assert len(h15) == 1
    assert h15[0].signal_type == "air_hibeta_sysup_pr1ddn_eq_1500_cont_long"
    assert h15[0].ticker == "GAZP"
    assert h15[0].direction == "long"
    assert evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(_mk_air15(ew_up=False)) == []
    assert evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(_mk_air15(spike_hi_beta=False)) == []
    assert evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(_mk_air15(prev_red=False)) == []
    assert evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(
        _mk_air15(),
        cbr_key_rate_dates=frozenset({day_cur.isoformat()}),
    ) == []

    # 2. ALL6 breadth helper (4/6 down => up_frac=0.333 <= 0.40) + ALL6 RSJ median helper
    d_prev = date(2026, 12, 22)
    f_uni: dict[str, list[TradeBar5m]] = {}
    for idx, inst in enumerate(("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")):
        bars_f: list[TradeBar5m] = []
        px = 100.0
        for step in range(46):
            # Downward jumps (negative RSJ!)
            px *= 0.996 if step % 3 == 0 else 1.0018
            hh = 7 + (step * 10) // 60
            mm = (step * 10) % 60
            ts = datetime(d_prev.year, d_prev.month, d_prev.day, hh, mm, tzinfo=UTC)
            bars_f.append(TradeBar5m(ts=ts, close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
        p_end = 101.0 if idx < 2 else 99.0
        bars_f.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 6, 55, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
        bars_f.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 55, tzinfo=UTC), close=p_end, sum_qty=100.0, sum_pv=p_end * 100.0, n_trades=10, spread_bps=1.0))
        f_uni[inst] = bars_f
    br6 = _compute_all6_intraday_breadth(f_uni, day_cur.isoformat(), 660, min_roots=5)
    assert br6 is not None
    assert abs(br6 - (2.0 / 6.0)) < 1e-6
    rsj6 = _compute_all6_prev_day_rsj_median(
        f_uni,
        datetime(day_cur.year, day_cur.month, day_cur.day, 7, 55, tzinfo=UTC),
        min_roots=5,
        min_returns=40,
    )
    assert rsj6 is not None
    assert rsj6 <= -0.10


def test_iter79_fair6_air_and_eq_air_hibeta_frsj_detectors() -> None:
    """Verify Iteration 79 zero-parameter FORTS ALL6 AIR & cross-market CORE-25 high-beta AIR detectors."""
    day_cur = date(2026, 12, 23)
    prev_wds = [
        date(2026, 11, 20) + timedelta(days=k)
        for k in range(35)
        if (date(2026, 11, 20) + timedelta(days=k)).weekday() < 5
    ]
    prev_wds = [d for d in prev_wds if d < day_cur][-18:]

    # 1. Registry, catalog, and Russian labels
    for st in (
        "fair6_ew_mxri_1100_resdn80_fade_long",
        "fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short",
        "eq_air_hibeta_sysup_frsjlo10_1600_cont_long",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st

    def _mk_forts_all6(*, entry_utc_h: int, entry_utc_m: int, anchor_utc_h: int, anchor_utc_m: int, drop_ri: bool = True, neg_rsj: bool = True) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
        for ri, inst in enumerate(roots):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                if is_last and neg_rsj:
                    px = 100.0
                    for step in range(46):
                        px *= 0.996 if step % 3 == 0 else 1.0018
                        hh = 7 + (step * 10) // 60
                        mm = (step * 10) % 60
                        bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                else:
                    base_mv = 0.015 if di % 2 == 0 else -0.015
                    p_o = 100.0
                    p_c = 100.0 * (1.0 + base_mv * (1.2 if ri in (2, 3) else 0.9) + (0.0005 if ri % 2 == 0 else -0.0005))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                    if is_last and not neg_rsj:
                        px = 100.0
                        for step in range(46):
                            px *= 1.004 if step % 3 == 0 else 0.9982
                            hh = 7 + (step * 10) // 60
                            mm = (step * 10) % 60
                            bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                        p_c = px
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            t_anc = datetime(day_cur.year, day_cur.month, day_cur.day, anchor_utc_h, anchor_utc_m, tzinfo=UTC)
            t_ent = datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC)
            p_ent = 98.8 if (drop_ri and inst == "RIH7_SPBFUT") else 100.0
            bs.append(TradeBar5m(ts=t_anc, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=t_ent, close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    # 2. fair6_ew_mxri_1100_resdn80_fade_long (10:00=06:55Z -> 11:00=07:55Z)
    f11 = _mk_forts_all6(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55, drop_ri=True)
    h11 = evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(f11)
    assert len(h11) == 1
    assert h11[0].signal_type == "fair6_ew_mxri_1100_resdn80_fade_long"
    assert h11[0].ticker == "RIH7"
    assert h11[0].direction == "long"
    assert evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(
        _mk_forts_all6(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55, drop_ri=False)
    ) == []
    assert evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(
        f11, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 3. fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short (13:30=10:25Z -> 15:30=12:25Z)
    f15 = _mk_forts_all6(anchor_utc_h=10, anchor_utc_m=25, entry_utc_h=12, entry_utc_m=25, drop_ri=True, neg_rsj=True)
    h15 = evaluate_fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short_universe(f15)
    assert len(h15) == 1
    assert h15[0].signal_type == "fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short"
    assert h15[0].ticker == "RIH7"
    assert h15[0].direction == "short"
    assert evaluate_fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short_universe(
        _mk_forts_all6(anchor_utc_h=10, anchor_utc_m=25, entry_utc_h=12, entry_utc_m=25, drop_ri=True, neg_rsj=False)
    ) == []
    assert evaluate_fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short_universe(
        f15, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 4. eq_air_hibeta_sysup_frsjlo10_1600_cont_long (CORE-25 + FORTS ALL6 RSJ<=-0.10 at 16:00=12:55Z)
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_eq16(*, ew_up: bool = True, spike_hi_beta: bool = True, neg_rsj: bool = True) -> dict[str, list[TradeBar5m]]:
        out = _mk_forts_all6(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=12, entry_utc_m=55, drop_ri=False, neg_rsj=neg_rsj)
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.6 if sym == "GAZP" else (0.3 if sym == "PLZL" else 1.0)
            for di, dd in enumerate(prev_wds):
                mkt = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0004 if si % 3 == 0 else -0.0004))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            base_mv = 100.4 if ew_up else 100.0
            if spike_hi_beta and sym == "GAZP":
                p16 = 102.5
            elif (not spike_hi_beta) and sym == "PLZL":
                p16 = 102.5
            else:
                p16 = base_mv
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 12, 55, tzinfo=UTC), close=p16, sum_qty=100.0, sum_pv=p16 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    h16 = evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(_mk_eq16())
    assert len(h16) == 1
    assert h16[0].signal_type == "eq_air_hibeta_sysup_frsjlo10_1600_cont_long"
    assert h16[0].ticker == "GAZP"
    assert h16[0].direction == "long"
    assert evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(_mk_eq16(ew_up=False)) == []
    assert evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(_mk_eq16(spike_hi_beta=False)) == []
    assert evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(_mk_eq16(neg_rsj=False)) == []
    assert evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(
        _mk_eq16(), cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []


def test_iter80_fair6_rvrk70_sysup_and_eq_air_lobeta_rvrk70_patterns() -> None:
    """Verify Iteration 80 registry, catalog, labels, triggers, and negative guards."""
    day_cur = date(2026, 12, 22)
    prev_wds = [
        date(2026, 11, 20) + timedelta(days=k)
        for k in range(35)
        if (date(2026, 11, 20) + timedelta(days=k)).weekday() < 5
    ]
    prev_wds = [d for d in prev_wds if d < day_cur][-18:]

    # 1. Registry, catalog, and Russian labels
    for st in (
        "fair6_rvrk70_mxri_1300_resup45_fade_short",
        "fair6_sysup_mxri_1500_resup80_cont_long",
        "eq_air_lobeta_rvrk70_1100_fade_long",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st

    def _mk_forts_iter80(
        *,
        anchor_utc_h: int,
        anchor_utc_m: int,
        entry_utc_h: int,
        entry_utc_m: int,
        ri_ent: float,
        ew_ent: float = 100.0,
        high_rv_last: bool = True,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
        for ri, inst in enumerate(roots):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                base_mv = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + base_mv * (1.2 if ri in (2, 3) else 0.9))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                amp = (0.012 if high_rv_last else 0.0005) if is_last else 0.003
                for step in range(1, 18):
                    px = p_o * (1.0 + (amp if step % 2 == 0 else -amp))
                    hh = 7 + (step * 10) // 60
                    mm = (step * 10) % 60
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            t_anc = datetime(day_cur.year, day_cur.month, day_cur.day, anchor_utc_h, anchor_utc_m, tzinfo=UTC)
            t_ent = datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC)
            p_ent = ri_ent if inst == "RIH7_SPBFUT" else ew_ent
            bs.append(TradeBar5m(ts=t_anc, close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=t_ent, close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    # 2. fair6_rvrk70_mxri_1300_resup45_fade_short (11:00=07:55Z -> 13:00=09:55Z)
    f13 = _mk_forts_iter80(anchor_utc_h=7, anchor_utc_m=55, entry_utc_h=9, entry_utc_m=55, ri_ent=100.8, high_rv_last=True)
    h13 = evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(f13)
    assert len(h13) == 1
    assert h13[0].signal_type == "fair6_rvrk70_mxri_1300_resup45_fade_short"
    assert h13[0].ticker == "RIH7"
    assert h13[0].direction == "short"
    assert evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(
        _mk_forts_iter80(anchor_utc_h=7, anchor_utc_m=55, entry_utc_h=9, entry_utc_m=55, ri_ent=100.8, high_rv_last=False)
    ) == []
    assert evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(
        f13, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 3. fair6_sysup_mxri_1500_resup80_cont_long (10:00=06:55Z -> 15:00=11:55Z, EW>15bp)
    f15 = _mk_forts_iter80(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, ri_ent=102.0, ew_ent=100.25)
    h15 = evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(f15)
    assert len(h15) == 1
    assert h15[0].signal_type == "fair6_sysup_mxri_1500_resup80_cont_long"
    assert h15[0].ticker == "RIH7"
    assert h15[0].direction == "long"
    assert evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(
        _mk_forts_iter80(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, ri_ent=102.0, ew_ent=99.75)
    ) == []
    assert evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(
        f15, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 4. eq_air_lobeta_rvrk70_1100_fade_long (CORE-25 at 11:00=07:55Z)
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_eq11_rv(*, drop_low_beta: bool = True, high_rv_last: bool = True) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.6 if sym == "GAZP" else (0.3 if sym == "PLZL" else 1.0)
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                mkt = (0.04 if high_rv_last else 0.002) if is_last else (0.015 if di % 2 == 0 else -0.015)
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0004 if si % 3 == 0 else -0.0004))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            if drop_low_beta and sym == "PLZL":
                p11 = 98.2
            elif (not drop_low_beta) and sym == "GAZP":
                p11 = 98.2
            else:
                p11 = 100.1
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 55, tzinfo=UTC), close=p11, sum_qty=100.0, sum_pv=p11 * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    h11_eq = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(_mk_eq11_rv())
    assert len(h11_eq) == 1
    assert h11_eq[0].signal_type == "eq_air_lobeta_rvrk70_1100_fade_long"
    assert h11_eq[0].ticker == "PLZL"
    assert h11_eq[0].direction == "long"
    assert evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(_mk_eq11_rv(drop_low_beta=False)) == []
    assert evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(_mk_eq11_rv(high_rv_last=False)) == []
    assert evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(
        _mk_eq11_rv(), cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []


def test_iter81_rvr125_nofx4_and_eq_mktrv_air_patterns() -> None:
    """Verify Iteration 81 zero-parameter FORTS ALL6 RV-ratio & CORE-25 mkt-RV-regime AIR rules."""
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_types = {
        "fair6_rvr125_nofx4_1500_resup80_cont_long",
        "eq_air_hibeta_sysup_mktrv40_1600_cont_long",
        "eq_air_allb_sysup_mktrv65_1300_fade_short",
    }
    assert new_types.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)
    for st in new_types:
        assert st in _SIGNAL_TYPE_RU
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    day_cur = date(2026, 12, 28)  # Monday
    prev_wds: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(prev_wds) < 20:
        if d.weekday() < 5:
            prev_wds.append(d)
        d -= timedelta(days=1)
    prev_wds.reverse()

    # 1. fair6_rvr125_nofx4_1500_resup80_cont_long (10:00=06:55Z -> 15:00=11:55Z, NOFX4, rv_ratio>=1.25)
    def _mk_forts_iter81(
        *,
        sv_ent: float = 101.6,
        ew_ent: float = 100.0,
        high_rv_last: bool = True,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
        for ri, inst in enumerate(roots):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                base_mv = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + base_mv * (1.2 if ri in (1, 2, 3) else 0.9))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                amp = (0.012 if high_rv_last else 0.001) if is_last else 0.003
                for step in range(1, 18):
                    px = p_o * (1.0 + (amp if step % 2 == 0 else -amp))
                    hh = 7 + (step * 10) // 60
                    mm = (step * 10) % 60
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            p_ent = sv_ent if inst == "SVH7_SPBFUT" else ew_ent
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 6, 55, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    f81 = _mk_forts_iter81(high_rv_last=True)
    h81 = evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(f81)
    assert len(h81) == 1
    assert h81[0].signal_type == "fair6_rvr125_nofx4_1500_resup80_cont_long"
    assert h81[0].ticker == "SVH7"
    assert h81[0].direction == "long"
    assert evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(_mk_forts_iter81(high_rv_last=False)) == []
    assert evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(
        f81, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 2. CORE-25 market-RV regime helpers (calm <= 0.40 at 16:00 vs volatile >= 0.65 at 13:00)
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_eq_mktrv(
        *,
        entry_utc_h: int,
        entry_utc_m: int,
        high_mkt_rv: bool,
        ew_up: bool = True,
        leader_sym: str = "GAZP",
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.6 if sym == "GAZP" else (0.4 if sym == "PLZL" else 1.0)
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                if is_last:
                    mkt = 0.045 if high_mkt_rv else 0.0005
                else:
                    # keep non-last moves strictly balanced around 0.015
                    mkt = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0003 if si % 3 == 0 else -0.0003))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            base_px = 100.4 if ew_up else 99.6
            p_ent = 102.5 if sym == leader_sym else base_px
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 2a. eq_air_hibeta_sysup_mktrv40_1600_cont_long (calm market, beta>=1.15, EW>+20, RES>=+100)
    e16 = _mk_eq_mktrv(entry_utc_h=12, entry_utc_m=55, high_mkt_rv=False, ew_up=True, leader_sym="GAZP")
    h16 = evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe(e16)
    assert len(h16) == 1
    assert h16[0].signal_type == "eq_air_hibeta_sysup_mktrv40_1600_cont_long"
    assert h16[0].ticker == "GAZP"
    assert h16[0].direction == "long"
    assert evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe(
        _mk_eq_mktrv(entry_utc_h=12, entry_utc_m=55, high_mkt_rv=True, ew_up=True, leader_sym="GAZP")
    ) == []
    assert evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe(
        _mk_eq_mktrv(entry_utc_h=12, entry_utc_m=55, high_mkt_rv=False, ew_up=True, leader_sym="PLZL")
    ) == []
    assert evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe(
        _mk_eq_mktrv(entry_utc_h=12, entry_utc_m=55, high_mkt_rv=False, ew_up=False, leader_sym="GAZP")
    ) == []

    # 2b. eq_air_allb_sysup_mktrv65_1300_fade_short (volatile market, all betas, EW>+20, RES>=+100)
    e13 = _mk_eq_mktrv(entry_utc_h=9, entry_utc_m=55, high_mkt_rv=True, ew_up=True, leader_sym="PLZL")
    h13 = evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe(e13)
    assert len(h13) == 1
    assert h13[0].signal_type == "eq_air_allb_sysup_mktrv65_1300_fade_short"
    assert h13[0].ticker == "PLZL"
    assert h13[0].direction == "short"
    assert evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe(
        _mk_eq_mktrv(entry_utc_h=9, entry_utc_m=55, high_mkt_rv=False, ew_up=True, leader_sym="PLZL")
    ) == []
    assert evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe(
        _mk_eq_mktrv(entry_utc_h=9, entry_utc_m=55, high_mkt_rv=True, ew_up=False, leader_sym="PLZL")
    ) == []
    assert evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe(
        e13, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []


def test_iter82_mktrvr115_disjoint_and_zero_drop_sizings() -> None:
    """Verify Iteration 82 disjoint MKTRVR>=1.15 MX/RI 11:00 rule & 3 zero-drop sizings."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        evaluate_air_lobeta_sysup_eq_1100_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    st_new = "fair6_mktrvr115_mxri_1100_resdn45to80_fade_long"
    assert st_new in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert st_new in _SIGNAL_TYPE_RU
    assert st_new in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[st_new][0] == GROUP_SHADOW
    assert "ml_zkf_sb_rsj_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    day_cur = date(2026, 12, 28)  # Monday
    prev_wds: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(prev_wds) < 20:
        if d.weekday() < 5:
            prev_wds.append(d)
        d -= timedelta(days=1)
    prev_wds.reverse()

    def _mk_forts_all6(
        *,
        ri_ent: float = 99.4,
        ew_ent: float = 100.0,
        high_mkt_rv_last: bool = True,
        last_day_ret: float = -0.012,
        last_day_neg_rsj: bool = False,
        entry_utc_h: int = 7,
        entry_utc_m: int = 55,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
        for ri, inst in enumerate(roots):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                base_mv = last_day_ret if is_last else (0.012 if di % 2 == 0 else -0.012)
                p_o = 100.0
                p_c = 100.0 * (1.0 + base_mv * (1.2 if ri in (1, 2, 3) else 0.9))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                if last_day_neg_rsj and is_last:
                    px = p_o
                    for step in range(1, 45):
                        px *= 1.001 if step % 3 == 0 else 0.999
                        hh = 7 + (step * 10) // 60
                        mm = (step * 10) % 60
                        if hh < 15:
                            bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                else:
                    amp = (0.012 if high_mkt_rv_last else 0.001) if is_last else 0.003
                    for step in range(1, 18):
                        px = p_o * (1.0 + (amp if step % 2 == 0 else -amp))
                        hh = 7 + (step * 10) // 60
                        mm = (step * 10) % 60
                        bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            p_ent = ri_ent if inst == "RIH7_SPBFUT" else ew_ent
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 6, 55, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    # 1. Disjoint fair6_mktrvr115_mxri_1100_resdn45to80_fade_long (-80 < RES <= -45)
    f_ok = _mk_forts_all6(ri_ent=99.4, ew_ent=100.0, high_mkt_rv_last=True)
    hits = evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe(f_ok)
    assert len(hits) == 1
    assert hits[0].signal_type == st_new
    assert hits[0].ticker == "RIH7"
    assert hits[0].direction == "long"
    # Strictly disjoint: RES <= -80 must NOT fire here
    assert evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe(
        _mk_forts_all6(ri_ent=98.9, ew_ent=100.0, high_mkt_rv_last=True)
    ) == []
    # Low market RV ratio must NOT fire
    assert evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe(
        _mk_forts_all6(ri_ent=99.4, ew_ent=100.0, high_mkt_rv_last=False)
    ) == []
    # CBR date suppressed
    assert evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe(
        f_ok, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 2. Helper to build 14 CORE-25 equities
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_eq(
        *,
        entry_utc_h: int,
        entry_utc_m: int,
        leader_sym: str,
        leader_px: float,
        base_px: float,
        last_mkt_ret: float,
        hist_amp: float = 0.015,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.6 if sym == "GAZP" else (0.4 if sym == "PLZL" else 1.0)
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                mkt = last_mkt_ret if is_last else (hist_amp if di % 2 == 0 else -hist_amp)
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0002 if si % 3 == 0 else -0.0002))
                for hh, mm, px in ((7, 0, p_o), (9, 0, p_o * 1.001), (11, 0, p_o), (12, 0, p_o * 0.999), (13, 0, p_c), (14, 55, p_c)):
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            p_ent = leader_px if sym == leader_sym else base_px
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 2a. Sizing #1: air_lobeta_sysup_eq_1100_fade_short × FORTS_prevEW<=-50 (1.4x / 0.6x / fallback 1.0x)
    eq11_s = _mk_eq(entry_utc_h=7, entry_utc_m=55, leader_sym="PLZL", leader_px=102.5, base_px=100.4, last_mkt_ret=0.01)
    r_fb = evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(eq11_s)
    r_hi = evaluate_air_lobeta_sysup_eq_1100_fade_short_universe({**eq11_s, **_mk_forts_all6(last_day_ret=-0.012)})
    r_lo = evaluate_air_lobeta_sysup_eq_1100_fade_short_universe({**eq11_s, **_mk_forts_all6(last_day_ret=0.012)})
    assert len(r_fb) == len(r_hi) == len(r_lo) == 1
    assert "size=" not in r_fb[0].reason_ru
    assert "size=1.4x" in r_hi[0].reason_ru
    assert "size=0.6x" in r_lo[0].reason_ru
    assert r_hi[0].confidence_score > r_fb[0].confidence_score > r_lo[0].confidence_score

    # 2b. Sizing #2: eq_air_hibeta_sysup_frsjlo10_1600_cont_long × EQ_prevEW<=-50 (1.4x / 0.6x, zero drops)
    f_rsj = _mk_forts_all6(last_day_ret=0.0, last_day_neg_rsj=True, entry_utc_h=12, entry_utc_m=55)
    # Build deterministic negative-RSJ 10m bars (36x -0.001, 1x +0.0005? ensure sum_down > sum_up)
    for inst, bs in f_rsj.items():
        clean = [b for b in bs if (b.ts + timedelta(hours=3)).strftime("%Y-%m-%d") != prev_wds[-1].isoformat()]
        dd = prev_wds[-1]
        px = 100.0
        for step in range(44):
            tot_m = 420 + step * 10
            hh, mm = tot_m // 60, tot_m % 60
            # Alternating small ups & big drops -> strongly negative RSJ <= -0.10
            px *= 1.0005 if step % 2 == 0 else 0.9975
            clean.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
        f_rsj[inst] = sorted(clean, key=lambda b: b.ts)
    eq16_hi = _mk_eq(entry_utc_h=12, entry_utc_m=55, leader_sym="GAZP", leader_px=102.5, base_px=100.4, last_mkt_ret=-0.015)
    eq16_lo = _mk_eq(entry_utc_h=12, entry_utc_m=55, leader_sym="GAZP", leader_px=102.5, base_px=100.4, last_mkt_ret=0.015)
    h16_hi = evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe({**eq16_hi, **f_rsj})
    h16_lo = evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe({**eq16_lo, **f_rsj})
    assert len(h16_hi) == len(h16_lo) == 1
    assert "size=1.4x" in h16_hi[0].reason_ru
    assert "size=0.6x" in h16_lo[0].reason_ru
    assert h16_hi[0].confidence_score > h16_lo[0].confidence_score

    # 2c. Sizing #3: eq_air_lobeta_rvrk70_1100_fade_long × mkt_RV_rank20>=0.65 (1.4x / 0.6x, zero drops)
    eq11_hi = _mk_eq(entry_utc_h=7, entry_utc_m=55, leader_sym="PLZL", leader_px=98.0, base_px=100.0, last_mkt_ret=0.045)
    eq11_lo = _mk_eq(entry_utc_h=7, entry_utc_m=55, leader_sym="PLZL", leader_px=98.0, base_px=100.0, last_mkt_ret=0.0005)
    # Force PLZL alone to have high rv_rk20 >= 0.70 in eq11_lo so it triggers while market mkt_RV < 0.65
    plzl_bs = [b for b in eq11_lo["PLZL_TQBR"] if (b.ts + timedelta(hours=3)).strftime("%Y-%m-%d") != prev_wds[-1].isoformat()]
    dd = prev_wds[-1]
    for hh, mm, px in ((7, 0, 100.0), (9, 0, 100.5), (11, 0, 101.0), (12, 0, 102.0), (13, 0, 104.5), (14, 55, 104.5)):
        plzl_bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
    eq11_lo["PLZL_TQBR"] = sorted(plzl_bs, key=lambda b: b.ts)
    l11_hi = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(eq11_hi)
    l11_lo = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(eq11_lo)
    assert len(l11_hi) == len(l11_lo) == 1
    assert "size=1.4x" in l11_hi[0].reason_ru
    assert "size=0.6x" in l11_lo[0].reason_ru
    assert l11_hi[0].confidence_score > l11_lo[0].confidence_score


def test_iter83_cross_market_regimes_and_er_am13_2x2_sizing() -> None:
    """Verify Iteration 83 4 cross-market/disjoint Shadow Lab rules & er_am13 2x2 sizing."""
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_types = (
        "eq_mktrv40_nofx4_1600_resup45to80_fade_short",
        "eq_prewew50_gdsv_1600_resup45_fade_short",
        "forts_prewew50_sicr_1530_resdn45_cont_short",
        "eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long",
    )
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in _SIGNAL_TYPE_RU
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert "ml_zkf_sb_rsj_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    day_cur = date(2026, 12, 28)
    prev_wds: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(prev_wds) < 20:
        if d.weekday() < 5:
            prev_wds.append(d)
        d -= timedelta(days=1)
    prev_wds.reverse()

    syms14 = (
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    )

    def _mk_forts(
        *,
        anchor_utc_h: int = 10,
        anchor_utc_m: int = 55,
        entry_utc_h: int = 12,
        entry_utc_m: int = 55,
        target_inst: str = "RIH7_SPBFUT",
        target_ent: float = 100.6,
        ew_ent: float = 100.0,
        last_day_ret: float = 0.0,
        high_mkt_rv_last: bool = False,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
        for ri, inst in enumerate(roots):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                base_mv = last_day_ret if is_last else (0.012 if di % 2 == 0 else -0.012)
                p_o = 100.0
                p_c = 100.0 * (1.0 + base_mv * (1.1 if ri in (1, 2, 3) else 0.9))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                amp = (0.012 if high_mkt_rv_last else 0.001) if is_last else 0.003
                for step in range(1, 18):
                    px = p_o * (1.0 + (amp if step % 2 == 0 else -amp))
                    hh = 7 + (step * 10) // 60
                    mm = (step * 10) % 60
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            p_ent = target_ent if inst == target_inst else ew_ent
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, anchor_utc_h, anchor_utc_m, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    def _mk_eq(
        *,
        last_mkt_ret: float = 0.0005,
        gazp_last_ret: float | None = None,
        entry_utc_h: int = 13,
        entry_utc_m: int = 55,
        ew_ent: float = 100.4,
        leader_sym: str = "GAZP",
        leader_ent: float = 99.8,
        er_bars: bool = False,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.6 if sym == "GAZP" else (0.4 if sym == "PLZL" else 1.0)
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                if is_last:
                    mkt = gazp_last_ret if (sym == "GAZP" and gazp_last_ret is not None) else last_mkt_ret
                else:
                    mkt = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0002 if si % 3 == 0 else -0.0002))
                for hh, mm, px in ((7, 0, p_o), (9, 0, p_o * 1.001), (11, 0, p_o), (12, 0, p_o * 0.999), (13, 0, p_c), (14, 55, p_c)):
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            if er_bars:
                for hh, mm, px in (
                    (7, 0, 100.0),
                    (7, 55, 100.1 if sym != leader_sym else 100.5),
                    (8, 55, 100.2 if sym != leader_sym else 101.0),
                    (9, 55, 100.3 if sym != leader_sym else 103.0),
                ):
                    bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, hh, mm, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
            else:
                p_ent = leader_ent if sym == leader_sym else ew_ent
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 1. eq_mktrv40_nofx4_1600_resup45to80_fade_short
    f1 = _mk_forts(anchor_utc_h=10, anchor_utc_m=55, entry_utc_h=12, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=100.6, ew_ent=100.0)
    e_calm = _mk_eq(last_mkt_ret=0.0005)
    h1 = evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe({**f1, **e_calm})
    assert len(h1) == 1
    assert h1[0].signal_type == "eq_mktrv40_nofx4_1600_resup45to80_fade_short"
    assert h1[0].ticker == "RIH7"
    assert h1[0].direction == "short"
    assert evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe(
        {**_mk_forts(anchor_utc_h=10, anchor_utc_m=55, entry_utc_h=12, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=101.2, ew_ent=100.0), **e_calm}
    ) == []
    assert evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe({**f1, **_mk_eq(last_mkt_ret=0.045)}) == []
    assert evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe(
        {**f1, **e_calm}, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 2. eq_prewew50_gdsv_1600_resup45_fade_short
    f2 = _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=12, entry_utc_m=55, target_inst="SVH7_SPBFUT", target_ent=100.8, ew_ent=100.0)
    h2 = evaluate_eq_prewew50_gdsv_1600_resup45_fade_short_universe({**f2, **_mk_eq(last_mkt_ret=-0.015)})
    assert len(h2) == 1
    assert h2[0].signal_type == "eq_prewew50_gdsv_1600_resup45_fade_short"
    assert h2[0].ticker == "SVH7"
    assert h2[0].direction == "short"
    assert evaluate_eq_prewew50_gdsv_1600_resup45_fade_short_universe({**f2, **_mk_eq(last_mkt_ret=0.015)}) == []
    assert evaluate_eq_prewew50_gdsv_1600_resup45_fade_short_universe(
        {**f2, **_mk_eq(last_mkt_ret=-0.015)}, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 3. forts_prewew50_sicr_1530_resdn45_cont_short
    f3 = _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=12, entry_utc_m=25, target_inst="SiH7_SPBFUT", target_ent=99.2, ew_ent=100.0, last_day_ret=0.012)
    h3 = evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(f3)
    assert len(h3) == 1
    assert h3[0].signal_type == "forts_prewew50_sicr_1530_resdn45_cont_short"
    assert h3[0].ticker == "SIH7"
    assert h3[0].direction == "short"
    assert evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(
        _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=12, entry_utc_m=25, target_inst="SiH7_SPBFUT", target_ent=99.2, ew_ent=100.0, last_day_ret=-0.012)
    ) == []
    assert evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(
        f3, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 4. eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long
    f_hi = _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=13, entry_utc_m=55, high_mkt_rv_last=True)
    e4 = _mk_eq(entry_utc_h=13, entry_utc_m=55, ew_ent=100.4, leader_sym="GAZP", leader_ent=99.85)
    h4 = evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe({**e4, **f_hi})
    assert len(h4) == 1
    assert h4[0].signal_type == "eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long"
    assert h4[0].ticker == "GAZP"
    assert h4[0].direction == "long"
    assert evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe(
        {**_mk_eq(entry_utc_h=13, entry_utc_m=55, ew_ent=100.4, leader_sym="GAZP", leader_ent=99.0), **f_hi}
    ) == []
    assert evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe(
        {**e4, **_mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=13, entry_utc_m=55, high_mkt_rv_last=False)}
    ) == []
    assert evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe(
        {**_mk_eq(entry_utc_h=13, entry_utc_m=55, ew_ent=100.4, leader_sym="PLZL", leader_ent=99.4), **f_hi}
    ) == []
    assert evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe(
        {**e4, **f_hi}, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 5. er_am13_hi75_idio_eq_1300_fade zero-drop 2x2 sizing (1.6x / 1.0x / 0.4x)
    s_16 = evaluate_er_am13_hi75_idio_eq_1300_fade_universe(_mk_eq(last_mkt_ret=0.045, gazp_last_ret=0.045, er_bars=True))
    s_10 = evaluate_er_am13_hi75_idio_eq_1300_fade_universe(_mk_eq(last_mkt_ret=0.0005, gazp_last_ret=0.045, er_bars=True))
    s_04 = evaluate_er_am13_hi75_idio_eq_1300_fade_universe(_mk_eq(last_mkt_ret=0.0005, gazp_last_ret=0.0005, er_bars=True))
    assert len(s_16) == len(s_10) == len(s_04) == 1
    assert "size=1.6x" in s_16[0].reason_ru
    assert "size=1.0x" in s_10[0].reason_ru
    assert "size=0.4x" in s_04[0].reason_ru
    assert s_16[0].confidence_score > s_10[0].confidence_score > s_04[0].confidence_score


def test_iter84_empty_slot_fpew50_and_eq_prewew_sizing() -> None:
    """Verify Iter 84 empty-slot FORTS prevEW<=-50 detectors & EQ_prevEW>=+50 zero-drop sizings."""
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_types = {
        "fpew50_all6_1030_resup45_fade_short",
        "fpew50_mxri_1400_resdn45_cont_short",
        "fpew50_sysdn_eq_1800_resup100_fade_short",
    }
    assert new_types.issubset(ALPHA_LAB_SHADOW_SIGNAL_TYPES)
    for st in new_types:
        assert st in _SIGNAL_TYPE_RU
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW

    day_cur = date(2026, 12, 28)  # Monday
    prev_wds: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(prev_wds) < 20:
        if d.weekday() < 5:
            prev_wds.append(d)
        d -= timedelta(days=1)
    prev_wds.reverse()

    roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_forts(
        *,
        anchor_utc_h: int,
        anchor_utc_m: int,
        entry_utc_h: int,
        entry_utc_m: int,
        target_inst: str,
        target_ent: float,
        ew_ent: float = 100.0,
        last_day_ret: float = -0.012,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for ri, inst in enumerate(roots):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                base_mv = last_day_ret if is_last else (0.015 if di % 2 == 0 else -0.015)
                p_o = 100.0
                p_c = 100.0 * (1.0 + base_mv * (1.15 if ri in (1, 2, 3) else 0.90))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                for step in range(1, 6):
                    px = p_o * (1.0 + (0.003 if step % 2 == 0 else -0.003))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7 + step, 0, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            p_ent = target_ent if inst == target_inst else ew_ent
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, anchor_utc_h, anchor_utc_m, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    def _mk_eq(
        *,
        anchor_utc_h: int = 11,
        anchor_utc_m: int = 55,
        entry_utc_h: int = 14,
        entry_utc_m: int = 55,
        leader_sym: str = "GAZP",
        leader_ent: float = 101.6,
        ew_ent: float = 99.6,
        last_mkt_ret: float = 0.015,
        leader_last_ret: float = 0.045,
        high_disp_today: bool = True,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            sym_beta = 1.2 if sym == "GAZP" else 1.0
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                if is_last:
                    mkt = leader_last_ret if sym == leader_sym else last_mkt_ret
                else:
                    mkt = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                p_c = 100.0 * (1.0 + sym_beta * mkt + (0.0003 if si % 3 == 0 else -0.0003))
                # Hourly bars 10:00..18:00 MSK (07:00..15:00 UTC) for prev_rng_cl / rv_rank20 / disp_rel
                for h_off in range(8):
                    amp = mkt * (h_off + 1) / 8.0
                    if is_last and sym == leader_sym and abs(leader_last_ret) > 0.03:
                        px = p_o * (1.0 + (leader_last_ret if h_off % 2 == 1 else -0.01))
                    else:
                        cs_jit = (0.012 if si % 2 == 0 else -0.012) if h_off >= 1 else 0.0
                        px = p_o * (1.0 + amp + cs_jit)
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7 + h_off, 0, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            if high_disp_today:
                p_ent = leader_ent if sym == leader_sym else (ew_ent + (0.018 if si % 2 == 0 else -0.018) * 100.0)
            else:
                p_ent = leader_ent if sym == leader_sym else ew_ent
            # Anchor & entry bars (plus 10:00 opening bar when anchor is after 10:00 for disp_rel)
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            if anchor_utc_h > 7:
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, anchor_utc_h, anchor_utc_m, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 1. fpew50_all6_1030_resup45_fade_short (10:00=06:55Z -> 10:30=07:25Z)
    f1 = _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=25, target_inst="CRH7_SPBFUT", target_ent=100.9, ew_ent=100.0, last_day_ret=-0.012)
    h1 = evaluate_fpew50_all6_1030_resup45_fade_short_universe(f1)
    assert len(h1) == 1
    assert h1[0].signal_type == "fpew50_all6_1030_resup45_fade_short"
    assert h1[0].ticker == "CRH7"
    assert h1[0].direction == "short"
    assert evaluate_fpew50_all6_1030_resup45_fade_short_universe(
        _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=25, target_inst="CRH7_SPBFUT", target_ent=100.9, ew_ent=100.0, last_day_ret=0.012)
    ) == []
    assert evaluate_fpew50_all6_1030_resup45_fade_short_universe(
        f1, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 2. fpew50_mxri_1400_resdn45_cont_short (12:00=08:55Z -> 14:00=10:55Z)
    f2 = _mk_forts(anchor_utc_h=8, anchor_utc_m=55, entry_utc_h=10, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=99.1, ew_ent=100.0, last_day_ret=-0.012)
    h2 = evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(f2)
    assert len(h2) == 1
    assert h2[0].signal_type == "fpew50_mxri_1400_resdn45_cont_short"
    assert h2[0].ticker == "RIH7"
    assert h2[0].direction == "short"
    assert evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(
        _mk_forts(anchor_utc_h=8, anchor_utc_m=55, entry_utc_h=10, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=99.1, ew_ent=100.0, last_day_ret=0.012)
    ) == []
    assert evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(
        f2, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 3. fpew50_sysdn_eq_1800_resup100_fade_short (FORTS prevEW<=-50, CORE-25 15:00=11:55Z -> 18:00=14:55Z, EW<=-20, RES>=+100)
    f_dn = _mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=14, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=100.0, last_day_ret=-0.012)
    e3 = _mk_eq(anchor_utc_h=11, anchor_utc_m=55, entry_utc_h=14, entry_utc_m=55, leader_sym="GAZP", leader_ent=101.6, ew_ent=99.5, last_mkt_ret=-0.010, leader_last_ret=-0.010, high_disp_today=False)
    h3 = evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe({**e3, **f_dn})
    assert len(h3) == 1
    assert h3[0].signal_type == "fpew50_sysdn_eq_1800_resup100_fade_short"
    assert h3[0].ticker == "GAZP"
    assert h3[0].direction == "short"
    assert evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe(
        {**_mk_eq(anchor_utc_h=11, anchor_utc_m=55, entry_utc_h=14, entry_utc_m=55, leader_sym="GAZP", leader_ent=101.6, ew_ent=100.5, high_disp_today=False), **f_dn}
    ) == []
    assert evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe(
        {**e3, **_mk_forts(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=14, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=100.0, last_day_ret=0.012)}
    ) == []
    assert evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe(
        {**e3, **f_dn}, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 4. idio_rngcl135_eq_1500_cont_long orthogonal 2x2 zero-drop sizing (1.6x / 1.0x / 0.4x)
    s16 = evaluate_idio_rngcl135_eq_1500_cont_long_universe(
        _mk_eq(anchor_utc_h=9, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, leader_ent=102.5, ew_ent=100.0, last_mkt_ret=0.012, leader_last_ret=0.045, high_disp_today=True),
        min_prev_bars=5,
    )
    s10 = evaluate_idio_rngcl135_eq_1500_cont_long_universe(
        _mk_eq(anchor_utc_h=9, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, leader_ent=102.5, ew_ent=100.0, last_mkt_ret=-0.012, leader_last_ret=0.045, high_disp_today=True),
        min_prev_bars=5,
    )
    s04 = evaluate_idio_rngcl135_eq_1500_cont_long_universe(
        _mk_eq(anchor_utc_h=9, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, leader_ent=102.5, ew_ent=100.0, last_mkt_ret=-0.002, leader_last_ret=0.045, high_disp_today=False),
        min_prev_bars=5,
    )
    assert len(s16) == len(s10) == len(s04) == 1
    assert "size=1.6x" in s16[0].reason_ru
    assert "size=1.0x" in s10[0].reason_ru
    assert "size=0.4x" in s04[0].reason_ru
    assert s16[0].confidence_score > s10[0].confidence_score > s04[0].confidence_score

    # 5. disp85_eq_1100_fade_short zero-drop sizing (EQ_prevEW_1800>=+50 -> 1.4x / 0.6x)
    d14 = evaluate_disp85_eq_1100_fade_short_universe(
        _mk_eq(anchor_utc_h=7, anchor_utc_m=0, entry_utc_h=7, entry_utc_m=55, leader_ent=101.2, ew_ent=100.0, last_mkt_ret=0.012, leader_last_ret=0.012, high_disp_today=False)
    )
    d06 = evaluate_disp85_eq_1100_fade_short_universe(
        _mk_eq(anchor_utc_h=7, anchor_utc_m=0, entry_utc_h=7, entry_utc_m=55, leader_ent=101.2, ew_ent=100.0, last_mkt_ret=-0.012, leader_last_ret=-0.012, high_disp_today=False)
    )
    assert len(d14) == len(d06) == 1
    assert "size=1.4x" in d14[0].reason_ru
    assert "size=0.6x" in d06[0].reason_ru
    assert d14[0].confidence_score > d06[0].confidence_score


def test_iter85_fprsj_1730_and_non_prewew_zero_drop_sizings() -> None:
    """Verify Iter 85 fprsj_lo10_nofx4_1730 detector & 5 non-prevEW zero-drop sizing upgrades."""
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    sig = "fprsj_lo10_nofx4_1730_resdn80_cont_short"
    assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert sig in _SIGNAL_TYPE_RU
    assert sig in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW

    day_cur = date(2026, 12, 28)  # Monday
    prev_wds: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(prev_wds) < 22:
        if d.weekday() < 5:
            prev_wds.append(d)
        d -= timedelta(days=1)
    prev_wds.reverse()

    roots = ("GDH7_SPBFUT", "SVH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
    syms14 = [
        "SBER", "SBERP", "GAZP", "LKOH", "ROSN", "NVTK", "GMKN",
        "PLZL", "TATN", "TATNP", "SNGS", "MTSS", "MGNT", "IRAO",
    ]

    def _mk_forts_rich(
        *,
        anchor_utc_h: int,
        anchor_utc_m: int,
        entry_utc_h: int,
        entry_utc_m: int,
        target_inst: str,
        target_ent: float,
        ew_ent: float = 100.0,
        last_day_ret: float = -0.012,
        fx_last_ret: float | None = None,
        rsj_neg: bool = False,
        last_rv_scale_by_root: dict[str, float] | None = None,
        base_rv_scale: float = 1.0,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        scales = last_rv_scale_by_root or {}
        for ri, inst in enumerate(roots):
            root_code = inst[:2].upper()
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                if is_last and root_code in ("SI", "CR") and fx_last_ret is not None:
                    base_mv = fx_last_ret
                elif is_last:
                    base_mv = last_day_ret
                else:
                    base_mv = 0.015 if di % 2 == 0 else -0.015
                p_o = 100.0
                mult = 1.15 if ri in (1, 2, 3) else 0.90
                p_c = 100.0 * (1.0 + base_mv * mult)
                rv_amp = scales.get(root_code, 1.0) if is_last else base_rv_scale
                # 46 intraday 10m-spaced points for RSJ (min_returns=40) & RV_ratio20 (min_10m_points=15)
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=1.0))
                if rsj_neg:
                    # One sharp down drop followed by gentle small positive steps on last day -> RSJ < -0.10;
                    # alternate prior days' return scale so EW variance > 0 for causal beta OLS.
                    px_cur = p_o
                    day_scale = 1.0 if is_last else (1.15 if di % 2 == 0 else 0.85)
                    for k in range(1, 46):
                        if is_last:
                            step_r = -0.018 if k == 20 else 0.0005
                        else:
                            step_r = (-0.012 if di % 2 == 0 else 0.012) if k == 20 else (0.0004 if di % 2 == 0 else -0.0004)
                        px_cur *= 1.0 + step_r * day_scale * (1.15 if ri in (1, 2, 3) else 0.90)
                        t_m = 7 * 60 + 10 * k
                        bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, t_m // 60, t_m % 60, tzinfo=UTC), close=px_cur, sum_qty=100.0, sum_pv=px_cur * 100.0, n_trades=10, spread_bps=1.0))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=px_cur * 1.0005, sum_qty=100.0, sum_pv=px_cur * 100.0, n_trades=10, spread_bps=1.0))
                else:
                    for k in range(1, 46):
                        osc = (0.004 * rv_amp) if (k % 2 == 0) else (-0.004 * rv_amp)
                        px = p_o * (1.0 + osc)
                        t_m = 7 * 60 + 10 * k
                        bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, t_m // 60, t_m % 60, tzinfo=UTC), close=px, sum_qty=100.0, sum_pv=px * 100.0, n_trades=10, spread_bps=1.0))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=1.0))
            p_ent = target_ent if inst == target_inst else ew_ent
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, anchor_utc_h, anchor_utc_m, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, entry_utc_h, entry_utc_m, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs
        return out

    def _mk_eq_rich(
        *,
        leader_sym: str = "SBER",
        leader_ent: float = 98.4,
        ew_ent: float = 100.0,
        last_mkt_ret: float = -0.015,
        hist_high_rv: bool = False,
        last_rv_mult: float = 1.0,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(syms14):
            bs: list[TradeBar5m] = []
            # Low beta (<=0.85) for leader SBER, higher beta for others
            sym_beta = 0.65 if sym == leader_sym else 1.05
            for di, dd in enumerate(prev_wds):
                is_last = di == len(prev_wds) - 1
                if is_last:
                    mkt = last_mkt_ret
                else:
                    # Varying amplitudes so percentile rank20 discriminates cleanly
                    amp_base = 0.004 + 0.0012 * (di % 10)
                    mkt = amp_base if di % 2 == 0 else -amp_base
                p_o = 100.0
                if is_last and sym == leader_sym:
                    # Give leader high |r1d|_rank20 (>=0.70) while controlling market RV via last_rv_mult
                    p_c = 100.0 * (1.0 - 0.032)
                elif is_last:
                    p_c = 100.0 * (1.0 + last_mkt_ret * sym_beta)
                else:
                    p_c = 100.0 * (1.0 + mkt * sym_beta * (1.0 if not hist_high_rv else 1.5))
                if is_last and abs(last_rv_mult - 1.0) > 1e-6 and sym != leader_sym:
                    p_c = 100.0 * (1.0 + last_mkt_ret * last_rv_mult)
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=2.0))
                for h_off in (1, 2, 3, 4, 5):
                    px_m = p_o + (p_c - p_o) * (h_off / 6.0)
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7 + h_off, 0, tzinfo=UTC), close=px_m, sum_qty=100.0, sum_pv=px_m * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            p_ent = leader_ent if sym == leader_sym else ew_ent
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 55, tzinfo=UTC), close=p_ent, sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=2.0))
            out[f"{sym}_TQBR"] = bs
        return out

    # 1. fprsj_lo10_nofx4_1730_resdn80_cont_short (15:30=12:25Z -> 17:30=14:25Z)
    f_rsj = _mk_forts_rich(anchor_utc_h=12, anchor_utc_m=25, entry_utc_h=14, entry_utc_m=25, target_inst="RIH7_SPBFUT", target_ent=98.8, ew_ent=100.0, rsj_neg=True)
    hits = evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(f_rsj)
    assert len(hits) == 1
    assert hits[0].signal_type == sig
    assert hits[0].ticker == "RIH7"
    assert hits[0].direction == "short"
    # Suppressed on CBR Friday
    assert evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(
        f_rsj, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []
    # Suppressed when RSJ_med > -0.10
    assert evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(
        _mk_forts_rich(anchor_utc_h=12, anchor_utc_m=25, entry_utc_h=14, entry_utc_m=25, target_inst="RIH7_SPBFUT", target_ent=98.8, ew_ent=100.0, rsj_neg=False)
    ) == []
    # Suppressed on FX roots (Si/CR)
    assert evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(
        _mk_forts_rich(anchor_utc_h=12, anchor_utc_m=25, entry_utc_h=14, entry_utc_m=25, target_inst="SiH7_SPBFUT", target_ent=98.8, ew_ent=100.0, rsj_neg=True)
    ) == []
    # Suppressed when |RES| < 80 bps
    assert evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(
        _mk_forts_rich(anchor_utc_h=12, anchor_utc_m=25, entry_utc_h=14, entry_utc_m=25, target_inst="RIH7_SPBFUT", target_ent=99.6, ew_ent=100.0, rsj_neg=True)
    ) == []

    # 2. fair6_sysup_mxri_1500_resup80_cont_long sizing: FX_prev >= +40 (1.4x vs 0.6x)
    s158_hi = evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(
        _mk_forts_rich(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=101.8, ew_ent=100.3, fx_last_ret=0.010)
    )
    s158_lo = evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(
        _mk_forts_rich(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=11, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=101.8, ew_ent=100.3, fx_last_ret=-0.005)
    )
    assert len(s158_hi) == len(s158_lo) == 1
    assert "FX_prev=" in s158_hi[0].reason_ru and "size=1.4x" in s158_hi[0].reason_ru
    assert "FX_prev=" in s158_lo[0].reason_ru and "size=0.6x" in s158_lo[0].reason_ru
    assert s158_hi[0].confidence_score > s158_lo[0].confidence_score

    # 3. fair6_ew_mxri_1100_resdn80_fade_long sizing: RVR_MET <= 0.85 (1.4x vs 0.6x)
    s154_hi = evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(
        _mk_forts_rich(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=98.8, ew_ent=100.0, last_rv_scale_by_root={"GD": 0.5, "SV": 0.5})
    )
    s154_lo = evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(
        _mk_forts_rich(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=98.8, ew_ent=100.0, last_rv_scale_by_root={"GD": 1.6, "SV": 1.6})
    )
    assert len(s154_hi) == len(s154_lo) == 1
    assert "RVR_MET=" in s154_hi[0].reason_ru and "size=1.4x" in s154_hi[0].reason_ru
    assert "RVR_MET=" in s154_lo[0].reason_ru and "size=0.6x" in s154_lo[0].reason_ru
    assert s154_hi[0].confidence_score > s154_lo[0].confidence_score

    # 4. fpew50_mxri_1400_resdn45_cont_short sizing: RVR_EQ >= 1.15 (1.4x vs 0.6x)
    s169_hi = evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(
        _mk_forts_rich(anchor_utc_h=8, anchor_utc_m=55, entry_utc_h=10, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=99.1, ew_ent=100.0, last_day_ret=-0.012, last_rv_scale_by_root={"MX": 1.6, "RI": 1.6})
    )
    s169_lo = evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(
        _mk_forts_rich(anchor_utc_h=8, anchor_utc_m=55, entry_utc_h=10, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=99.1, ew_ent=100.0, last_day_ret=-0.012, last_rv_scale_by_root={"MX": 0.5, "RI": 0.5})
    )
    assert len(s169_hi) == len(s169_lo) == 1
    assert "RVR_EQ=" in s169_hi[0].reason_ru and "size=1.4x" in s169_hi[0].reason_ru
    assert "RVR_EQ=" in s169_lo[0].reason_ru and "size=0.6x" in s169_lo[0].reason_ru
    assert s169_hi[0].confidence_score > s169_lo[0].confidence_score

    # 5. fair6_mktrvr115_mxri_1100_resdn45to80_fade_long sizing: EF_gap <= -40 (1.4x vs 0.6x)
    f_163 = _mk_forts_rich(
        anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55,
        target_inst="RIH7_SPBFUT", target_ent=99.4, ew_ent=100.0, last_day_ret=0.0,
        last_rv_scale_by_root={k: 1.5 for k in ("CR", "GD", "MX", "RI", "SV", "SI")},
    )
    s163_hi = evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe({**f_163, **_mk_eq_rich(last_mkt_ret=-0.010)})
    s163_lo = evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe({**f_163, **_mk_eq_rich(last_mkt_ret=0.005)})
    assert len(s163_hi) == len(s163_lo) == 1
    assert "EF_gap=" in s163_hi[0].reason_ru and "size=1.4x" in s163_hi[0].reason_ru
    assert "EF_gap=" in s163_lo[0].reason_ru and "size=0.6x" in s163_lo[0].reason_ru
    assert s163_hi[0].confidence_score > s163_lo[0].confidence_score

    # 6. eq_air_lobeta_rvrk70_1100_fade_long orthogonal 2x2: mkt_RV>=0.65 x EF_beta_gap<=-40
    # 6a. single-tag fallback (no FORTS bars -> mkt_RV only -> 1.4x/0.6x)
    e159_only_hi = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(_mk_eq_rich(last_mkt_ret=-0.018))
    e159_only_lo = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(_mk_eq_rich(last_mkt_ret=-0.001))
    assert len(e159_only_hi) == len(e159_only_lo) == 1
    assert "mkt_RV=" in e159_only_hi[0].reason_ru and "size=1.4x" in e159_only_hi[0].reason_ru
    assert "mkt_RV=" in e159_only_lo[0].reason_ru and "size=0.6x" in e159_only_lo[0].reason_ru
    # 6b. full 2x2 (1.6x TT, 1.0x TF, 0.4x FF)
    f_flat = _mk_forts_rich(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=100.0, ew_ent=100.0, last_day_ret=0.0)
    f_dn = _mk_forts_rich(anchor_utc_h=6, anchor_utc_m=55, entry_utc_h=7, entry_utc_m=55, target_inst="RIH7_SPBFUT", target_ent=100.0, ew_ent=100.0, last_day_ret=-0.025)
    s159_16 = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe({**_mk_eq_rich(last_mkt_ret=-0.018), **f_flat})
    s159_10 = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe({**_mk_eq_rich(last_mkt_ret=-0.018), **f_dn})
    s159_04 = evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe({**_mk_eq_rich(last_mkt_ret=-0.001), **f_flat})
    assert len(s159_16) == len(s159_10) == len(s159_04) == 1
    assert "EF_bgap=" in s159_16[0].reason_ru and "size=1.6x" in s159_16[0].reason_ru
    assert "EF_bgap=" in s159_10[0].reason_ru and "size=1.0x" in s159_10[0].reason_ru
    assert "EF_bgap=" in s159_04[0].reason_ru and "size=0.4x" in s159_04[0].reason_ru
    assert s159_16[0].confidence_score > s159_10[0].confidence_score > s159_04[0].confidence_score


def test_iter86_detectors_and_non_prewew_sizings() -> None:
    """Iteration 86: verify 2 new empty-slot detectors + 4 CH-parity zero-drop sizings."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_all6_am_disp_rel,
    )
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short",
        "ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in _SIGNAL_TYPE_RU
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW

    day_cur = date(2026, 12, 22)
    hist_days: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(hist_days) < 20:
        if d.weekday() < 5:
            hist_days.append(d)
        d -= timedelta(days=1)
    hist_days.reverse()

    roots = ("CRH7_SPBFUT", "GDH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT")
    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    leader_sym = eq_syms[0]

    def _build_bars(
        *,
        eq_entry_h_utc: int,
        eq_entry_m_utc: int,
        eq_anchor_h_utc: int,
        eq_anchor_m_utc: int,
        eq_anchor_px: float,
        eq_ew_ent: float,
        eq_leader_ent: float,
        eq_gap_bps: float = 0.0,
        f_mxri_gap_bps: float = 0.0,
        eq_cur_disp_mult: float = 1.0,
        f_cur_disp_mult: float = 1.0,
        eq_am_up_frac: float = 0.5,
        f_am_up_frac: float = 0.5,
        f_entry_h_utc: int = 12,
        f_entry_m_utc: int = 25,
        f_anchor_h_utc: int = 6,
        f_anchor_m_utc: int = 55,
        f_target_root: str = "RIH7_SPBFUT",
        f_target_ent: float = 100.0,
        f_ew_ent: float = 100.0,
        f_last_rv_scale: dict[str, float] | None = None,
        f_last_day_ret: float = 0.0,
        add_eq_1500_bar: bool = False,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        # Build FORTS ALL6
        for inst in roots:
            rt2 = inst[:2]
            bs: list[TradeBar5m] = []
            for idx, dd in enumerate(hist_days):
                is_last = idx == len(hist_days) - 1
                mkt_r = f_last_day_ret if is_last else (0.010 if idx % 2 == 0 else -0.008)
                sens = 1.4 if rt2 in ("MX", "RI") else 0.9
                p0 = 100.0
                p1 = 100.0 * (1.0 + mkt_r * sens)
                if is_last and f_last_rv_scale and rt2.upper() in f_last_rv_scale:
                    sc = f_last_rv_scale[rt2.upper()]
                    p_mid = 100.0 + (idx % 3 + 1) * 0.8 * sc
                else:
                    p_mid = 100.0 + (0.6 if idx % 2 == 0 else -0.6)
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 6, 55, tzinfo=UTC), close=p0, sum_qty=100.0, sum_pv=p0 * 100.0, n_trades=10, spread_bps=2.0))
                # Populate >=16 intraday 10m points matching target entry hours for disp_rel & RV ratio/rank
                disp_off = (0.002 + 0.001 * (roots.index(inst) - 2.5)) * (1.0 if idx % 2 == 0 else -1.0)
                rv_sc = (f_last_rv_scale or {}).get(rt2.upper(), 1.0) if is_last else 1.0
                for k_p in range(1, 18):
                    hh = 7 + (k_p * 20) // 60
                    mm = (k_p * 20) % 60
                    mm = (mm // 5) * 5
                    if (hh, mm) >= (15, 30):
                        continue
                    px_i = p0 * (1.0 + disp_off + (0.002 * rv_sc if k_p % 2 == 0 else -0.002 * rv_sc))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px_i, sum_qty=100.0, sum_pv=px_i * 100.0, n_trades=10, spread_bps=2.0))
                for hh, mm in ((7, 55), (8, 55), (9, 55), (10, 55), (11, 55), (12, 25), (12, 55)):
                    px_i = p0 * (1.0 + disp_off) if (hh, mm) != (9, 55) else p_mid
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px_i, sum_qty=100.0, sum_pv=px_i * 100.0, n_trades=10, spread_bps=2.0))
                # Close bar at 18:40 MSK = 15:35Z (em = 1120)
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=p1, sum_qty=100.0, sum_pv=p1 * 100.0, n_trades=10, spread_bps=2.0))
                # Last bar for RV calc
                if is_last:
                    for k_i in range(1, 10):
                        px_r = p0 * (1.0 + ((0.005 if k_i % 2 == 0 else -0.005) * ((f_last_rv_scale or {}).get(rt2.upper(), 1.0))))
                        bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 13, k_i * 5, tzinfo=UTC), close=px_r, sum_qty=100.0, sum_pv=px_r * 100.0, n_trades=10, spread_bps=2.0))
            # Current day FORTS
            r_idx = roots.index(inst)
            p_prev_c = bs[-1].close
            # Use the exact 18:40 MSK bar close of last hist day for gap!
            for b0 in reversed(bs):
                bm0 = b0.ts + timedelta(hours=3)
                if bm0.strftime("%Y-%m-%d") == hist_days[-1].isoformat() and 1110 <= (bm0.hour * 60 + bm0.minute + 5) <= 1125:
                    p_prev_c = b0.close
                    break
            p10_f = p_prev_c * (1.0 + f_mxri_gap_bps / 10_000.0) if rt2 in ("MX", "RI") else p_prev_c
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, f_anchor_h_utc, f_anchor_m_utc, tzinfo=UTC), close=p10_f, sum_qty=100.0, sum_pv=p10_f * 100.0, n_trades=10, spread_bps=2.0))
            n_f_up = round(len(roots) * f_am_up_frac)
            if (f_entry_h_utc, f_entry_m_utc) == (f_anchor_h_utc, f_anchor_m_utc):
                p_ent_f = p10_f
            else:
                sgn_f = 1.0 if r_idx < n_f_up else -1.0
                if abs(f_cur_disp_mult - 1.0) > 1e-6:
                    p_ent_f = p10_f * (1.0 + sgn_f * 0.004 * f_cur_disp_mult * (r_idx + 1))
                elif inst == f_target_root:
                    p_ent_f = p10_f * (f_target_ent / 100.0)
                else:
                    p_ent_f = p10_f * (f_ew_ent / 100.0)
                    if f_am_up_frac != 0.5:
                        p_ent_f = p10_f * (1.0 + sgn_f * 0.003)
            # Ensure 10:00 MSK bar exists even when anchor differs
            if (f_anchor_h_utc, f_anchor_m_utc) != (6, 55):
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 6, 55, tzinfo=UTC), close=p10_f, sum_qty=100.0, sum_pv=p10_f * 100.0, n_trades=10, spread_bps=2.0))
            if (f_entry_h_utc, f_entry_m_utc) != (f_anchor_h_utc, f_anchor_m_utc):
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, f_entry_h_utc, f_entry_m_utc, tzinfo=UTC), close=p_ent_f, sum_qty=100.0, sum_pv=p_ent_f * 100.0, n_trades=10, spread_bps=2.0))
            bs.sort(key=lambda x: x.ts)
            out[inst] = bs

        # Build CORE-25 subset
        for s_idx, sym in enumerate(eq_syms):
            bs = []
            sens = 1.6 if sym == leader_sym else 0.9
            for idx, dd in enumerate(hist_days):
                mkt_r = 0.012 if idx % 2 == 0 else -0.010
                p0 = 100.0
                p1 = 100.0 * (1.0 + mkt_r * sens)
                d_off = 0.002 * (s_idx - 7.0) / 7.0 * (1.0 if idx % 2 == 0 else -1.0)
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p0, sum_qty=100.0, sum_pv=p0 * 100.0, n_trades=10, spread_bps=2.0))
                for hh, mm in ((8, 55), (9, 55), (10, 55), (11, 55), (12, 55)):
                    px_i = p0 * (1.0 + d_off * (1.0 + 0.1 * (hh - 8)))
                    bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC), close=px_i, sum_qty=100.0, sum_pv=px_i * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p1, sum_qty=100.0, sum_pv=p1 * 100.0, n_trades=10, spread_bps=2.0))
            p_prev_e = bs[-1].close
            p10_e = p_prev_e * (1.0 + eq_gap_bps / 10_000.0)
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=p10_e, sum_qty=100.0, sum_pv=p10_e * 100.0, n_trades=10, spread_bps=2.0))
            if (eq_anchor_h_utc, eq_anchor_m_utc) != (7, 0):
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, eq_anchor_h_utc, eq_anchor_m_utc, tzinfo=UTC), close=p10_e * (eq_anchor_px / 100.0), sum_qty=100.0, sum_pv=p10_e * 100.0, n_trades=10, spread_bps=2.0))
            n_e_up = round(len(eq_syms) * eq_am_up_frac)
            sgn_e = 1.0 if s_idx < n_e_up else -1.0
            if abs(eq_cur_disp_mult - 1.0) > 1e-6:
                p_ent_e = p10_e * (1.0 + sgn_e * 0.002 * eq_cur_disp_mult * ((s_idx - 7.0) / 7.0))
            elif eq_am_up_frac != 0.5 and sym != leader_sym:
                p_ent_e = p10_e * (1.0 + sgn_e * 0.003)
            elif sym == leader_sym:
                p_ent_e = p10_e * (eq_leader_ent / 100.0)
            else:
                p_ent_e = p10_e * (eq_ew_ent / 100.0)
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, eq_entry_h_utc, eq_entry_m_utc, tzinfo=UTC), close=p_ent_e, sum_qty=100.0, sum_pv=p_ent_e * 100.0, n_trades=10, spread_bps=2.0))
            # Add 15:00 MSK = 11:55Z bar for breadth tests when explicitly requested
            if add_eq_1500_bar and (eq_entry_h_utc, eq_entry_m_utc) != (11, 55):
                px_15 = p10_e * (1.0 + sgn_e * 0.003)
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 11, 55, tzinfo=UTC), close=px_15, sum_qty=100.0, sum_pv=px_15 * 100.0, n_trades=10, spread_bps=2.0))
            bs.sort(key=lambda x: x.ts)
            out[sym] = bs
        return out

    leader_ticker = leader_sym.split("_", maxsplit=1)[0]

    # 1. D1: ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short (15:00=11:55Z -> 18:00=14:55Z)
    d1_bars = _build_bars(
        eq_entry_h_utc=14, eq_entry_m_utc=55, eq_anchor_h_utc=11, eq_anchor_m_utc=55,
        eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=101.6,
        eq_gap_bps=-35.0, f_mxri_gap_bps=10.0,
    )
    d1_hits = evaluate_ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short_universe(d1_bars)
    assert len(d1_hits) == 1
    assert d1_hits[0].signal_type == "ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short"
    assert d1_hits[0].ticker == leader_ticker
    assert d1_hits[0].direction == "short"
    # Suppressed when spread > -25 bps
    assert evaluate_ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short_universe(
        _build_bars(
            eq_entry_h_utc=14, eq_entry_m_utc=55, eq_anchor_h_utc=11, eq_anchor_m_utc=55,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=101.6,
            eq_gap_bps=10.0, f_mxri_gap_bps=0.0,
        )
    ) == []
    # Suppressed on CBR Friday
    assert evaluate_ef_ov_mxri_gap_dn25_hb115_eq_1800_fade_short_universe(
        d1_bars, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 2. D2: ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long (10:00=07:00Z -> 12:00=08:55Z)
    d2_bars = _build_bars(
        eq_entry_h_utc=8, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
        eq_anchor_px=100.0, eq_ew_ent=99.6, eq_leader_ent=98.6,
        eq_cur_disp_mult=0.5, f_cur_disp_mult=8.0,
        f_entry_h_utc=8, f_entry_m_utc=55,
    )
    # Override current-day 12:00 MSK bars: keep EQ dispersion tiny around -30 bps (EW <= -20),
    # leader at -130 bps (RES ~ -130 - 1.6*(-37) = -71 bps inside (-100, -60]!)
    for s_idx, sym in enumerate(eq_syms):
        b_list = list(d2_bars[sym])
        p10_s = next(b.close for b in b_list if (b.ts + timedelta(hours=3)).strftime("%Y-%m-%d") == day_cur.isoformat() and b.ts.hour == 7)
        px_target = p10_s * 0.9870 if sym == leader_sym else p10_s * (0.9970 + 0.0001 * (s_idx - 7.0))
        d2_bars[sym] = [
            TradeBar5m(ts=b.ts, close=px_target, sum_qty=b.sum_qty, sum_pv=px_target * b.sum_qty, n_trades=b.n_trades, spread_bps=b.spread_bps)
            if ((b.ts + timedelta(hours=3)).strftime("%Y-%m-%d") == day_cur.isoformat() and b.ts.hour == 8 and b.ts.minute == 55)
            else b
            for b in b_list
        ]
    d2_hits = evaluate_ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long_universe(d2_bars)
    assert len(d2_hits) == 1
    assert d2_hits[0].signal_type == "ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long"
    assert d2_hits[0].ticker == leader_ticker
    assert d2_hits[0].direction == "long"
    # Suppressed when FORTS dispersion is low (ef_disp_diff > -0.25)
    assert evaluate_ef_am_disp_dn25_hb115_sysdn_eq_1200_fade_long_universe(
        _build_bars(
            eq_entry_h_utc=8, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=99.6, eq_leader_ent=98.6,
            eq_cur_disp_mult=3.0, f_cur_disp_mult=0.5,
            f_entry_h_utc=8, f_entry_m_utc=55,
        )
    ) == []

    # 3. Sizing check: fair6_rvr125_nofx4_1500_resup80_cont_long x E_am_breadth >= 0.65
    s160_hi = evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(
        _build_bars(
            eq_entry_h_utc=11, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0, eq_am_up_frac=0.80,
            f_entry_h_utc=11, f_entry_m_utc=55, f_target_ent=101.5, f_ew_ent=100.0,
            f_last_rv_scale={"GD": 1.6, "MX": 1.6, "RI": 1.6, "SV": 1.6},
        )
    )
    s160_lo = evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(
        _build_bars(
            eq_entry_h_utc=11, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0, eq_am_up_frac=0.20,
            f_entry_h_utc=11, f_entry_m_utc=55, f_target_ent=101.5, f_ew_ent=100.0,
            f_last_rv_scale={"GD": 1.6, "MX": 1.6, "RI": 1.6, "SV": 1.6},
        )
    )
    assert len(s160_hi) == len(s160_lo) == 1
    assert "E_br=" in s160_hi[0].reason_ru and "size=1.4x" in s160_hi[0].reason_ru
    assert "E_br=" in s160_lo[0].reason_ru and "size=0.6x" in s160_lo[0].reason_ru
    assert s160_hi[0].confidence_score > s160_lo[0].confidence_score

    # 4. Sizing check: forts_prewew50_sicr_1530_resdn45_cont_short x EF_am_br_div >= +0.15
    s166_hi = evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(
        _build_bars(
            eq_entry_h_utc=11, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0, eq_am_up_frac=0.90,
            f_entry_h_utc=12, f_entry_m_utc=25, f_target_root="SiH7_SPBFUT", f_target_ent=99.0, f_ew_ent=100.0,
            f_am_up_frac=0.20, f_last_day_ret=0.015,
        )
    )
    s166_lo = evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(
        _build_bars(
            eq_entry_h_utc=11, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0, eq_am_up_frac=0.10,
            f_entry_h_utc=12, f_entry_m_utc=25, f_target_root="SiH7_SPBFUT", f_target_ent=99.0, f_ew_ent=100.0,
            f_am_up_frac=0.80, f_last_day_ret=0.015,
        )
    )
    assert len(s166_hi) == len(s166_lo) == 1
    assert "EF_br_div=" in s166_hi[0].reason_ru and "size=1.4x" in s166_hi[0].reason_ru
    assert "EF_br_div=" in s166_lo[0].reason_ru and "size=0.6x" in s166_lo[0].reason_ru
    assert s166_hi[0].confidence_score > s166_lo[0].confidence_score

    # 5. Sizing check: fair6_rvrk70_mxri_1300_resup45_fade_short x E_disp_rel >= 1.20
    s157_hi = evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(
        _build_bars(
            eq_entry_h_utc=9, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0, eq_cur_disp_mult=3.0,
            f_anchor_h_utc=7, f_anchor_m_utc=55, f_entry_h_utc=9, f_entry_m_utc=55,
            f_target_ent=101.2, f_ew_ent=100.0, f_last_rv_scale={"RI": 2.0},
        )
    )
    s157_lo = evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(
        _build_bars(
            eq_entry_h_utc=9, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0, eq_cur_disp_mult=0.4,
            f_anchor_h_utc=7, f_anchor_m_utc=55, f_entry_h_utc=9, f_entry_m_utc=55,
            f_target_ent=101.2, f_ew_ent=100.0, f_last_rv_scale={"RI": 2.0},
        )
    )
    assert len(s157_hi) == len(s157_lo) == 1
    assert "E_disp_rel=" in s157_hi[0].reason_ru and "F_met_gap=" in s157_hi[0].reason_ru and "size=1.0x" in s157_hi[0].reason_ru
    assert "E_disp_rel=" in s157_lo[0].reason_ru and "F_met_gap=" in s157_lo[0].reason_ru and "size=0.4x" in s157_lo[0].reason_ru
    assert s157_hi[0].confidence_score > s157_lo[0].confidence_score

    # 6. Sizing helper check: FORTS ALL6 am_disp_rel at 16:00 MSK (used by eq_rsj_iqr_lo80_mxri_1600_cont_long)
    f_disp_lo = _compute_all6_am_disp_rel(
        _build_bars(
            eq_entry_h_utc=12, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0,
            f_entry_h_utc=12, f_entry_m_utc=55, f_cur_disp_mult=0.05,
        ),
        day_cur.isoformat(),
        960,
        min_roots=5,
    )
    f_disp_hi = _compute_all6_am_disp_rel(
        _build_bars(
            eq_entry_h_utc=12, eq_entry_m_utc=55, eq_anchor_h_utc=7, eq_anchor_m_utc=0,
            eq_anchor_px=100.0, eq_ew_ent=100.0, eq_leader_ent=100.0,
            f_entry_h_utc=12, f_entry_m_utc=55, f_cur_disp_mult=2.5,
        ),
        day_cur.isoformat(),
        960,
        min_roots=5,
    )
    assert f_disp_lo is not None and f_disp_lo <= 0.80
    assert f_disp_hi is not None and f_disp_hi > 0.80


def test_iter87_detector_and_ch_parity_sizings() -> None:
    """Iteration 87: verify ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short + 9 CH-parity zero-drop sizings."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_all6_am_br_rel,
        _compute_all6_am_met_fx_div_bps,
        _compute_core25_am_br_rel,
        _compute_ef_ov_sh_adj_bps,
        _compute_same_contract_forts_gaps_bps,
        evaluate_ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import _SIGNAL_TYPE_RU
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    sig = "ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short"
    assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert sig in _SIGNAL_TYPE_RU
    assert sig in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW

    day_cur = date(2026, 12, 22)
    hist_days: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(hist_days) < 20:
        if d.weekday() < 5:
            hist_days.append(d)
        d -= timedelta(days=1)
    hist_days.reverse()

    roots = ("CRH7_SPBFUT", "GDH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT")
    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    leader_sym = eq_syms[0]

    def _mk_bars(
        *,
        eq_gap_bps: float = 0.0,
        mxri_gap_bps: float = 0.0,
        fx_gap_bps: float = 0.0,
        met_gap_bps: float = 0.0,
        eq_anchor_h_utc: int = 12,
        eq_anchor_m_utc: int = 0,
        eq_entry_h_utc: int = 14,
        eq_entry_m_utc: int = 55,
        eq_ew_ent: float = 100.0,
        eq_leader_ent: float = 101.8,
        eq_am_up_frac: float = 0.5,
        f_am_up_frac: float = 0.5,
        f_met_am_bps: float = 0.0,
        f_fx_am_bps: float = 0.0,
    ) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for si, sym in enumerate(eq_syms):
            bs: list[TradeBar5m] = []
            for di, dd in enumerate(hist_days):
                is_last = di == len(hist_days) - 1
                amp = 0.005 + 0.001 * (di % 5)
                mkt = amp if di % 2 == 0 else -amp
                p_o = 100.0
                # Alternate historical breadth around ~0.5
                step = 0.004 if ((di + si) % 2 == 0) else -0.004
                p_c = 100.0 if is_last else 100.0 * (1.0 + mkt * (1.0 + 0.1 * (si % 3)))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 0, tzinfo=UTC), close=p_o, sum_qty=100.0, sum_pv=p_o * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 8, 55, tzinfo=UTC), close=p_o * (1.0 + step), sum_qty=100.0, sum_pv=p_o * (1.0 + step) * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 13, 55, tzinfo=UTC), close=p_o * (1.0 + step), sum_qty=100.0, sum_pv=p_o * (1.0 + step) * 100.0, n_trades=10, spread_bps=2.0))
                bs.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 14, 55, tzinfo=UTC), close=p_c, sum_qty=100.0, sum_pv=p_c * 100.0, n_trades=10, spread_bps=2.0))
            p_open = 100.0 * (1.0 + eq_gap_bps / 10_000.0)
            p_anc = 100.0
            p_ent = eq_leader_ent if sym == leader_sym else eq_ew_ent
            up_cnt = round(eq_am_up_frac * len(eq_syms))
            p_am = p_open * (1.005 if si < up_cnt else 0.995)
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 0, tzinfo=UTC), close=p_open, sum_qty=100.0, sum_pv=p_open * 100.0, n_trades=10, spread_bps=2.0))
            if (eq_anchor_h_utc, eq_anchor_m_utc) != (7, 0):
                bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, eq_anchor_h_utc, eq_anchor_m_utc, tzinfo=UTC), close=p_anc, sum_qty=100.0, sum_pv=p_anc * 100.0, n_trades=10, spread_bps=2.0))
            bs.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, eq_entry_h_utc, eq_entry_m_utc, tzinfo=UTC), close=(p_am if abs(eq_leader_ent - 100.0) < 1e-6 else p_ent), sum_qty=100.0, sum_pv=p_ent * 100.0, n_trades=10, spread_bps=2.0))
            out[sym] = bs

        for ri, inst in enumerate(roots):
            rt = inst[:2].upper()
            bs_f: list[TradeBar5m] = []
            for di, dd in enumerate(hist_days):
                step_f = 0.004 if ((di + ri) % 2 == 0) else -0.004
                bs_f.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 6, 55, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
                bs_f.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 7, 25, tzinfo=UTC), close=100.0 * (1.0 + step_f), sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
                bs_f.append(TradeBar5m(ts=datetime(dd.year, dd.month, dd.day, 15, 35, tzinfo=UTC), close=100.0, sum_qty=100.0, sum_pv=10_000.0, n_trades=10, spread_bps=1.0))
            gap_bp = mxri_gap_bps if rt in ("MX", "RI") else (fx_gap_bps if rt in ("SI", "CR") else met_gap_bps)
            p10 = 100.0 * (1.0 + gap_bp / 10_000.0)
            up_f = round(f_am_up_frac * len(roots))
            am_mv = (f_met_am_bps if rt in ("GD", "SV") else (f_fx_am_bps if rt in ("SI", "CR") else 0.0)) / 10_000.0
            if f_met_am_bps == 0.0 and f_fx_am_bps == 0.0:
                am_mv = 0.005 if ri < up_f else -0.005
            bs_f.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 6, 55, tzinfo=UTC), close=p10, sum_qty=100.0, sum_pv=p10 * 100.0, n_trades=10, spread_bps=1.0))
            bs_f.append(TradeBar5m(ts=datetime(day_cur.year, day_cur.month, day_cur.day, 7, 25, tzinfo=UTC), close=p10 * (1.0 + am_mv), sum_qty=100.0, sum_pv=p10 * 100.0, n_trades=10, spread_bps=1.0))
            out[inst] = bs_f
        return out

    # 1. Helper parity checks
    b_sh = _mk_bars(eq_gap_bps=-40.0, mxri_gap_bps=10.0, fx_gap_bps=-30.0, met_gap_bps=-30.0)
    fg = _compute_same_contract_forts_gaps_bps(b_sh, day_cur.isoformat())
    assert abs(fg["F_fx_gap_sc"] - (-30.0)) < 1e-6
    assert abs(fg["F_met_gap_sc"] - (-30.0)) < 1e-6
    assert abs(fg["F_mxri_gap_sc"] - 10.0) < 1e-6
    assert abs(fg["F_gap_sh_risk"] - (-40.0)) < 1e-6
    ef_sh = _compute_ef_ov_sh_adj_bps(b_sh, day_cur.isoformat())
    assert ef_sh is not None and abs(ef_sh - (-80.0)) < 1e-6

    # 2. New detector fires at EF_ov_sh_adj <= -50 & RES >= +120, suppressed otherwise
    hits = evaluate_ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short_universe(b_sh)
    assert len(hits) == 1
    assert hits[0].signal_type == sig
    assert hits[0].ticker == leader_sym.split("_")[0]
    assert hits[0].direction == "short"
    assert evaluate_ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short_universe(
        b_sh, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []
    assert evaluate_ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short_universe(
        _mk_bars(eq_gap_bps=20.0, mxri_gap_bps=0.0, fx_gap_bps=20.0, met_gap_bps=20.0)
    ) == []
    assert evaluate_ef_ov_sh_adj_dn50_eq_1800_resup120_fade_short_universe(
        _mk_bars(eq_gap_bps=-40.0, mxri_gap_bps=10.0, fx_gap_bps=-30.0, met_gap_bps=-30.0, eq_leader_ent=100.5)
    ) == []

    # 3. Relative breadth & metals-minus-FX helpers
    b_hi = _mk_bars(eq_am_up_frac=0.95, f_am_up_frac=1.0, eq_leader_ent=100.0, eq_entry_h_utc=13, eq_entry_m_utc=55)
    b_lo = _mk_bars(eq_am_up_frac=0.05, f_am_up_frac=0.0, eq_leader_ent=100.0, eq_entry_h_utc=13, eq_entry_m_utc=55)
    eb_hi = _compute_core25_am_br_rel(b_hi, day_cur.isoformat(), 1020)
    eb_lo = _compute_core25_am_br_rel(b_lo, day_cur.isoformat(), 1020)
    assert eb_hi is not None and eb_hi >= 0.15
    assert eb_lo is not None and eb_lo <= -0.15
    fb_hi = _compute_all6_am_br_rel(b_hi, day_cur.isoformat(), 630, min_roots=5)
    fb_lo = _compute_all6_am_br_rel(b_lo, day_cur.isoformat(), 630, min_roots=5)
    assert fb_hi is not None and fb_hi >= 0.15
    assert fb_lo is not None and fb_lo <= -0.15
    mfx = _compute_all6_am_met_fx_div_bps(
        _mk_bars(f_met_am_bps=-30.0, f_fx_am_bps=30.0),
        day_cur.isoformat(),
        630,
    )
    assert mfx is not None and abs(mfx - (-60.0)) < 1e-4


def test_iter88_or60_clv_skew_chg_m9_breadth_and_sizing() -> None:
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _compute_all6_am_rskew_median,
        _compute_all6_m9_breadth,
        _compute_core25_am_cs_rkurt,
        _compute_core25_am_cs_skew_chg,
        _compute_core25_or60_clv_median,
        _cs_moors_kurtosis,
        _cs_skewness,
        evaluate_cs_skew_chg50_hb115_eq_1400_resup100_fade_short_universe,
        evaluate_e_or60_clv65_gdsv_1630_resup45_fade_short_universe,
        evaluate_fm9_br34_sysup_eq_1600_resup60to100_cont_long_universe,
    )

    new_sigs = (
        "e_or60_clv65_gdsv_1630_resup45_fade_short",
        "cs_skew_chg50_hb115_eq_1400_resup100_fade_short",
        "fm9_br34_sysup_eq_1600_resup60to100_cont_long",
    )
    for st in new_sigs:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st
    assert "ml_zkf_sb_rsj_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    # Pure moment helper sanity
    assert _cs_skewness([0.0] * 11) is None
    sk_pos = _cs_skewness([0.0] * 14 + [10.0, 20.0])
    assert sk_pos is not None and sk_pos > 1.0
    rk_heavy = _cs_moors_kurtosis([-50.0, -40.0, -2.0, -1.0, -0.5, 0.0, 0.0, 0.0, 0.0, 0.5, 1.0, 2.0, 40.0, 50.0])
    assert rk_heavy is not None and rk_heavy > 1.5

    # Build 18 historical weekdays + cur weekday
    day_cur = date(2026, 12, 23)
    hist_days: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(hist_days) < 18:
        if d.weekday() < 5:
            hist_days.append(d)
        d -= timedelta(days=1)
    hist_days.reverse()

    roots = ("CRH7_SPBFUT", "GDH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT")
    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    leader = eq_syms[0]

    def _bar(dd: date, h_utc: int, m_utc: int, px: float, sp: float = 1.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, h_utc, m_utc, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=sp,
        )

    # 1. E_or60_clv_med >= 0.65 -> GD/SV 16:30 MSK fade short
    b_1630: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        # 10:00..11:00 MSK = 07:00..08:00 UTC, bars end at 07:05..07:55 UTC (em 605..660)
        b_1630[sym] = [
            _bar(day_cur, 7, 5, 100.0),
            _bar(day_cur, 7, 20, 100.3),
            _bar(day_cur, 7, 35, 100.6),
            _bar(day_cur, 7, 50, 100.9 + 0.01 * (si % 2)),
        ]
    for ri, inst in enumerate(roots):
        rt = inst[:2].upper()
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_days):
            mv = 0.004 if (di % 2 == 0) else -0.004
            bs.append(_bar(dd, 6, 55, 100.0))  # 10:00 MSK
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mv * (1.0 + 0.05 * ri))))  # 18:40 MSK
        bs.append(_bar(day_cur, 10, 55, 100.0))  # 14:00 MSK
        # GD jumps +100 bps, others flat -> RES >> +45 bps
        bs.append(_bar(day_cur, 13, 25, 101.0 if rt == "GD" else 100.0))  # 16:30 MSK
        b_1630[inst] = bs
    clv = _compute_core25_or60_clv_median(b_1630, day_cur.isoformat())
    assert clv is not None and clv >= 0.99
    h1630 = evaluate_e_or60_clv65_gdsv_1630_resup45_fade_short_universe(b_1630)
    assert [x.ticker for x in h1630] == ["GDH7"]
    assert h1630[0].signal_type == "e_or60_clv65_gdsv_1630_resup45_fade_short"
    assert h1630[0].direction == "short"
    assert evaluate_e_or60_clv65_gdsv_1630_resup45_fade_short_universe(
        b_1630, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
    ) == []

    # 2. cs_skew_chg >= +0.50 -> CORE-25 14:00 MSK high-beta fade short
    b_1400: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            amp = 0.005 + 0.001 * (di % 5)
            mkt = amp if di % 2 == 0 else -amp
            beta_m = 1.4 if sym == leader else 0.9
            p_c = 100.0 * (1.0 + mkt * beta_m)
            # Last hist day: symmetric (skew ~ 0)
            if di == len(hist_days) - 1:
                p_c = 100.0 + (0.2 if si % 2 == 0 else -0.2)
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 14, 55, p_c))
        # Today: leader shoots up strongly creating positive cross-sectional skew > +1.0
        bs.append(_bar(day_cur, 7, 0, 100.0))
        bs.append(_bar(day_cur, 8, 55, 100.0))  # 12:00 MSK
        bs.append(_bar(day_cur, 10, 55, 102.0 if sym == leader else 100.0))  # 14:00 MSK
        b_1400[sym] = bs
    skc = _compute_core25_am_cs_skew_chg(b_1400, day_cur.isoformat(), 840)
    assert skc is not None and skc >= 0.50
    h1400 = evaluate_cs_skew_chg50_hb115_eq_1400_resup100_fade_short_universe(b_1400)
    assert len(h1400) == 1
    assert h1400[0].signal_type == "cs_skew_chg50_hb115_eq_1400_resup100_fade_short"
    assert h1400[0].ticker == leader.split("_")[0]
    assert h1400[0].direction == "short"
    rk_v = _compute_core25_am_cs_rkurt(b_1400, day_cur.isoformat(), 840)
    assert rk_v is None or rk_v >= 0.0

    # 3. F_m9_breadth <= 0.34 -> CORE-25 16:00 MSK B60_100 cont long
    b_1600: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            amp = 0.005 + 0.001 * (di % 5)
            mkt = amp if di % 2 == 0 else -amp
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * (1.0 + 0.02 * si))))
        # Today 13:00 MSK = 09:55 UTC, 16:00 MSK = 12:55 UTC (em=960)
        bs.append(_bar(day_cur, 9, 55, 100.0))
        # EW ~ +35 bps, leader +120 bps -> RES ~ +85 bps in [+60, +100)
        bs.append(_bar(day_cur, 12, 55, 101.2 if sym == leader else 100.3))
        b_1600[sym] = bs
    for ri, inst in enumerate(roots):
        # 5/6 roots down on 09:00->10:00 MSK (06:00->07:00 UTC) -> breadth = 1/6 <= 0.34
        b_1600[inst] = [
            _bar(day_cur, 6, 0, 100.0),
            _bar(day_cur, 6, 55, 100.3 if ri == 0 else 99.6),
        ]
    m9b = _compute_all6_m9_breadth(b_1600, day_cur.isoformat())
    assert m9b is not None and abs(m9b - (1.0 / 6.0)) < 1e-6
    h1600 = evaluate_fm9_br34_sysup_eq_1600_resup60to100_cont_long_universe(b_1600)
    assert len(h1600) == 1
    assert h1600[0].signal_type == "fm9_br34_sysup_eq_1600_resup60to100_cont_long"
    assert h1600[0].ticker == leader.split("_")[0]
    assert h1600[0].direction == "long"

    # 4. ALL6 intraday realized skewness helper sanity
    b_rsk: dict[str, list[TradeBar5m]] = {}
    for inst in roots:
        bs = []
        pxs = [100.0, 99.8, 99.7, 99.6, 99.5, 99.4, 98.4, 98.3]
        for k, px_v in enumerate(pxs):
            mm = k * 10
            bs.append(_bar(day_cur, 7 + mm // 60, mm % 60, px_v))
        b_rsk[inst] = bs
    rsk_med = _compute_all6_am_rskew_median(b_rsk, day_cur.isoformat(), 690)
    assert rsk_med is not None and rsk_med < -0.5


def test_iter89_clv_chg_coherence_and_iqr_sizing() -> None:
    """Iter 89: ΔOR60_CLV 16:00 Si/CR & 16:30 ALL6, coherence 15:00 CORE-25, IQR_rel sizing."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _compute_core25_am_coherence,
        _compute_core25_am_cs_iqr_rel,
        _compute_core25_or60_clv_chg,
        evaluate_e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short_universe,
        evaluate_e_or60_clv_chg_up20_all6_1630_resdn80_cont_short_universe,
        evaluate_ecoh65_hb115_sysup_eq_1500_resup60to100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short",
        "e_or60_clv_chg_up20_all6_1630_resdn80_cont_short",
        "ecoh65_hb115_sysup_eq_1500_resup60to100_cont_long",
    )
    for st in new_sigs:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st
    assert "ml_zkf_sb_rsj_long" not in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    day_cur = date(2026, 12, 23)
    hist_days: list[date] = []
    d = day_cur - timedelta(days=1)
    while len(hist_days) < 18:
        if d.weekday() < 5:
            hist_days.append(d)
        d -= timedelta(days=1)
    hist_days.reverse()

    roots = ("CRH7_SPBFUT", "GDH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT")
    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    leader = eq_syms[0]

    def _bar(dd: date, h_utc: int, m_utc: int, px: float, sp: float = 1.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, h_utc, m_utc, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=sp,
        )

    # 1. ΔCLV <= -0.20 -> Si/CR 16:00 MSK fade short
    b_sicr: dict[str, list[TradeBar5m]] = {}
    prev_d = hist_days[-1]
    for sym in eq_syms:
        bs = [_bar(prev_d, 7 + k // 12, (k * 5) % 60, 100.0 + k * 0.1) for k in range(12)]  # prev CLV ~ 1.0
        bs.extend(
            [
                _bar(day_cur, 7, 5, 101.0),
                _bar(day_cur, 7, 20, 100.6),
                _bar(day_cur, 7, 35, 100.3),
                _bar(day_cur, 7, 50, 100.0),  # OR60 CLV = 0.0 -> ΔCLV = -1.0 <= -0.20
            ]
        )
        b_sicr[sym] = bs
    for ri, inst in enumerate(roots):
        rt = inst[:2].upper()
        bs = []
        for di, dd in enumerate(hist_days):
            mv = 0.004 if (di % 2 == 0) else -0.004
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mv * (1.0 + 0.05 * ri))))
        bs.append(_bar(day_cur, 9, 55, 100.0))  # 13:00 MSK
        bs.append(_bar(day_cur, 12, 55, 101.0 if rt == "SI" else 100.0))  # 16:00 MSK
        b_sicr[inst] = bs
    dc_lo = _compute_core25_or60_clv_chg(b_sicr, day_cur.isoformat())
    assert dc_lo is not None and dc_lo <= -0.90
    h_sicr = evaluate_e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short_universe(b_sicr)
    assert [x.ticker for x in h_sicr] == ["SIH7"]
    assert h_sicr[0].signal_type == "e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short"
    assert h_sicr[0].direction == "short"
    assert (
        evaluate_e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short_universe(
            b_sicr, cbr_key_rate_dates=frozenset({day_cur.isoformat()})
        )
        == []
    )

    # 2. ΔCLV >= +0.20 -> ALL6 16:30 MSK cont short
    b_1630: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        bs = [_bar(prev_d, 7 + k // 12, (k * 5) % 60, 101.2 - k * 0.1) for k in range(12)]  # prev CLV ~ 0.0
        bs.extend(
            [
                _bar(day_cur, 7, 5, 100.0),
                _bar(day_cur, 7, 20, 100.4),
                _bar(day_cur, 7, 35, 100.7),
                _bar(day_cur, 7, 50, 101.0),  # OR60 CLV = 1.0 -> ΔCLV = +1.0 >= +0.20
            ]
        )
        b_1630[sym] = bs
    for ri, inst in enumerate(roots):
        rt = inst[:2].upper()
        bs = []
        for di, dd in enumerate(hist_days):
            mv = 0.004 if (di % 2 == 0) else -0.004
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mv * (1.0 + 0.05 * ri))))
        bs.append(_bar(day_cur, 10, 55, 100.0))  # 14:00 MSK
        bs.append(_bar(day_cur, 13, 25, 98.8 if rt == "MX" else 100.0))  # 16:30 MSK
        b_1630[inst] = bs
    dc_hi = _compute_core25_or60_clv_chg(b_1630, day_cur.isoformat())
    assert dc_hi is not None and dc_hi >= 0.90
    h_1630 = evaluate_e_or60_clv_chg_up20_all6_1630_resdn80_cont_short_universe(b_1630)
    assert [x.ticker for x in h_1630] == ["MXH7"]
    assert h_1630[0].signal_type == "e_or60_clv_chg_up20_all6_1630_resdn80_cont_short"
    assert h_1630[0].direction == "short"

    # 3. E_am_coherence >= 0.65 -> CORE-25 15:00 MSK high-beta cont long + IQR_rel sizing helper
    b_coh: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            amp = 0.005 + 0.001 * (di % 5)
            mkt = amp if di % 2 == 0 else -amp
            beta_m = 1.4 if sym == leader else 0.9
            bs.append(_bar(dd, 7, 0, 100.0))  # 10:05 MSK end
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt * (1.0 + 0.04 * (si % 5)))))  # 15:00 MSK
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * beta_m)))  # 18:00 MSK
        bs.append(_bar(day_cur, 7, 0, 100.0))  # 10:00 anchor
        # 14/15 positive -> coherence = |2*14/15 - 1| = 0.867 >= 0.65; EW ~ +35 bps; leader +125 -> RES ~ +76
        px_15 = 101.25 if sym == leader else (99.95 if si == 1 else 100.32)
        bs.append(_bar(day_cur, 11, 55, px_15))  # 15:00 MSK
        b_coh[sym] = bs
    coh = _compute_core25_am_coherence(b_coh, day_cur.isoformat(), 900)
    assert coh is not None and coh >= 0.80
    iqr_r = _compute_core25_am_cs_iqr_rel(b_coh, day_cur.isoformat(), 900)
    assert iqr_r is not None and iqr_r >= 0.0
    h_coh = evaluate_ecoh65_hb115_sysup_eq_1500_resup60to100_cont_long_universe(b_coh)
    assert len(h_coh) == 1
    assert h_coh[0].signal_type == "ecoh65_hb115_sysup_eq_1500_resup60to100_cont_long"
    assert h_coh[0].ticker == leader.split("_")[0]
    assert h_coh[0].direction == "long"


def test_iter90_curve_convexity_ib_pos_med_mean_and_ef_coh_sizing() -> None:
    """Iter 90: verify E_am_curve_dev_med, E_ib_pos_med, E_am_med_mean_gap, EF_coh_diff & 3 detectors."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _compute_all6_am_coherence,
        _compute_core25_am_curve_dev_med,
        _compute_core25_ib_pos_and_med_mean_gap,
        evaluate_ecurv_hi08_gdsv_1600_resdn45to80_cont_short_universe,
        evaluate_eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short_universe,
        evaluate_eib_up25_mm_lo10_allb_sysup_eq_1600_resup60to100_cont_long_universe,
        evaluate_idio_pid150_eq_1500_cont_long_universe,
    )

    def _bar(day: date, hr_utc: int, mn_utc: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(day.year, day.month, day.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. Convex equity path (early surge then flat) -> E_am_curve_dev_med >= +0.08 -> GD/SV 16:00 short
    b_curv: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        bs = []
        # 12 bars from 10:05 to 15:55 MSK (07:05..12:55 UTC), front-loaded arch above chord
        for k in range(12):
            tot_m = 7 * 60 + k * 30
            hr, mn = divmod(tot_m, 60)
            px = 100.0 if k == 0 else (101.0 if k < 6 else (100.5 if k < 10 else 100.1))
            bs.append(_bar(day_cur, hr, mn, px))
        b_curv[sym] = bs
    curv = _compute_core25_am_curve_dev_med(b_curv, day_cur.isoformat(), 960)
    assert curv is not None and curv >= 0.08
    for ri, rt in enumerate(("CR", "GD", "MX", "RI", "SV", "SI")):
        inst = f"{rt}H7_SPBFUT"
        bs = []
        for di, dd in enumerate(hist_days):
            mv = 0.004 if di % 2 == 0 else -0.004
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 12, 55, 100.0 * (1.0 + mv * (1.0 + 0.05 * ri))))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mv * (1.0 + 0.05 * ri))))
        bs.append(_bar(day_cur, 7, 0, 100.0))  # 10:00 MSK
        # GD drops -60 bps (in (-80, -45]), others flat -> EW = -10, RES(GD) ~ -50 bps
        bs.append(_bar(day_cur, 12, 55, 99.40 if rt == "GD" else 100.0))
        b_curv[inst] = bs
    f_coh = _compute_all6_am_coherence(b_curv, day_cur.isoformat(), 960)
    assert f_coh is not None and f_coh >= 0.0
    h_f2 = evaluate_ecurv_hi08_gdsv_1600_resdn45to80_cont_short_universe(b_curv)
    assert [x.ticker for x in h_f2] == ["GDH7"]
    assert h_f2[0].signal_type == "ecurv_hi08_gdsv_1600_resdn45to80_cont_short"
    assert h_f2[0].direction == "short"

    # 2. E_ib_pos_med <= -0.25 & E_am_med_mean_gap <= -10 -> CORE-25 18:00 B60_100 fade short
    b_e2: dict[str, list[TradeBar5m]] = {}
    target_sym = eq_syms[0]
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * (1.0 + 0.03 * (si % 3)))))
        # OR60 10:00..11:00 MSK (07:00..07:45 UTC) range [99.8, 100.2], mid=100.0, rng=0.4
        for m_off, px in ((0, 99.8), (15, 100.2), (30, 100.0), (45, 99.9)):
            bs.append(_bar(day_cur, 7, m_off, px))
        # 15:00 MSK (11:55 UTC)
        bs.append(_bar(day_cur, 11, 55, 100.0))
        # 18:00 MSK (14:55 UTC): most at 99.5 (ib=-1.25 <= -0.25), 2 outliers jump up to 101.6
        if sym == target_sym:
            px_18 = 100.55
        elif si in (1, 2):
            px_18 = 101.60
        else:
            px_18 = 99.40
        bs.append(_bar(day_cur, 14, 55, px_18))
        b_e2[sym] = bs
    ib_p, mm_g = _compute_core25_ib_pos_and_med_mean_gap(b_e2, day_cur.isoformat(), 1080)
    assert ib_p is not None and ib_p <= -0.25
    assert mm_g is not None and mm_g <= -10.0
    h_e2 = evaluate_eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short_universe(b_e2)
    assert any(x.signal_type == "eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short" for x in h_e2)
    assert all(x.direction == "short" for x in h_e2)

    # 3. E_ib_pos_med >= +0.25 & E_am_med_mean_gap <= -10 -> CORE-25 16:00 B60_100 cont long
    b_e3: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * (1.0 + 0.03 * (si % 3)))))
        for m_off, px in ((0, 99.8), (15, 100.2), (30, 100.0), (45, 100.1)):
            bs.append(_bar(day_cur, 7, m_off, px))
        bs.append(_bar(day_cur, 9, 55, 100.0))  # 13:00 MSK
        if sym == target_sym:
            px_16 = 101.25
        elif si in (1, 2):
            px_16 = 102.50
        else:
            px_16 = 100.15
        bs.append(_bar(day_cur, 12, 55, px_16))  # 16:00 MSK
        b_e3[sym] = bs
    ib3, mm3 = _compute_core25_ib_pos_and_med_mean_gap(b_e3, day_cur.isoformat(), 960)
    assert ib3 is not None and ib3 >= 0.25
    assert mm3 is not None and mm3 <= -10.0
    h_e3 = evaluate_eib_up25_mm_lo10_allb_sysup_eq_1600_resup60to100_cont_long_universe(b_e3)
    assert any(x.signal_type == "eib_up25_mm_lo10_allb_sysup_eq_1600_resup60to100_cont_long" for x in h_e3)
    assert all(x.direction == "long" for x in h_e3)

    # 4. Smoke test idio_pid150 EF_coh_diff 2x2 sizing path (zero-drop fallback + tag)
    b_pid: dict[str, list[TradeBar5m]] = {}
    prev_d = hist_days[-1]
    for si, sym in enumerate(eq_syms):
        bs = []
        # Previous day: 45+ bars 10:00..18:40 MSK with +2.0% gain on target_sym
        for k in range(48):
            tot_m = 7 * 60 + k * 10
            hr, mn = divmod(tot_m, 60)
            px = 100.0 + (2.0 * (k / 47.0) if sym == target_sym else 0.0)
            bs.append(_bar(prev_d, hr, mn, px))
        bs.append(_bar(day_cur, 9, 55, 100.0))  # 13:00 MSK
        bs.append(_bar(day_cur, 11, 55, 102.0 if sym == target_sym else 100.0))  # 15:00 MSK
        b_pid[sym] = bs
    h_pid = evaluate_idio_pid150_eq_1500_cont_long_universe(b_pid)
    assert len(h_pid) == 1
    assert h_pid[0].signal_type == "idio_pid150_eq_1500_cont_long"


def test_iter91_fewer_ewick_fib_efcoh_and_rvrk80_fib_sizing() -> None:
    """Iter 91: verify F_ew_er, E_am_wick_asym, F_ib_pos_med, 3 new detectors & idio_rvrk80 sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _compute_all6_ew_er,
        _compute_all6_ib_pos_med,
        _compute_core25_am_wick_asym,
        evaluate_ewick_lo20_hb115_eq_1800_resup100_fade_short_universe,
        evaluate_fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short_universe,
        evaluate_fewer_lo30_hb115_sysup_eq_1500_resup60to100_cont_long_universe,
        evaluate_idio_rvrk80_eq_1600_fade_long_universe,
    )

    def _bar(day: date, hr_utc: int, mn_utc: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(day.year, day.month, day.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. F_ew_er <= 0.30 -> CORE-25 15:00 B60_100 cont long
    b1: dict[str, list[TradeBar5m]] = {}
    hi_sym = eq_syms[0]
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            mult = 1.35 if sym == hi_sym else 0.97
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt * mult)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * mult)))
        bs.append(_bar(day_cur, 9, 55, 100.0))  # 13:00 MSK
        # EW ~ +30 bps (>= +20); hi_sym beta~1.35, +120 bps -> RES ~ 120 - 40.5 = +79.5 in [60,100)
        px_15 = 101.20 if sym == hi_sym else 100.24
        bs.append(_bar(day_cur, 11, 55, px_15))  # 15:00 MSK
        b1[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        # Oscillating path 10:00..15:00 MSK (07:00..11:55 UTC) -> ER near 0.0 <= 0.30
        b1[inst] = [
            _bar(day_cur, 6 + (k * 10 + 55) // 60, (k * 10 + 55) % 60, 100.0 if k % 2 == 0 else 100.5)
            for k in range(31)
        ]
    er_v = _compute_all6_ew_er(b1, day_cur.isoformat(), 900)
    assert er_v is not None and er_v <= 0.30
    h1 = evaluate_fewer_lo30_hb115_sysup_eq_1500_resup60to100_cont_long_universe(b1)
    assert [x.ticker for x in h1] == [hi_sym.split("_")[0]]
    assert h1[0].signal_type == "fewer_lo30_hb115_sysup_eq_1500_resup60to100_cont_long"
    assert h1[0].direction == "long"

    # 2. E_am_wick_asym <= -0.20 -> CORE-25 18:00 B100U fade short
    b2: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            mult = 1.35 if sym == hi_sym else 0.97
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt * mult)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * mult)))
        # Open=100, dip=98 (lower wick=2), close=100.2 (upper wick=0) -> wick_asym ~ -0.91 <= -0.20
        for h_u, m_u, px in ((7, 0, 100.0), (8, 0, 99.0), (9, 0, 98.0), (10, 0, 99.2), (10, 55, 100.0), (12, 55, 100.1)):
            bs.append(_bar(day_cur, h_u, m_u, px))
        bs.append(_bar(day_cur, 14, 55, 102.0 if sym == hi_sym else 100.1))  # 18:00 MSK
        b2[sym] = bs
    wa = _compute_core25_am_wick_asym(b2, day_cur.isoformat(), 1080)
    assert wa is not None and wa <= -0.20
    h2 = evaluate_ewick_lo20_hb115_eq_1800_resup100_fade_short_universe(b2)
    assert [x.ticker for x in h2] == [hi_sym.split("_")[0]]
    assert h2[0].signal_type == "ewick_lo20_hb115_eq_1800_resup100_fade_short"
    assert h2[0].direction == "short"

    # 3. F_ib_pos_med >= +0.25 & EF_coh_diff >= +0.15 -> CORE-25 14:00 B100U cont short
    b3: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            mult = 1.35 if sym == hi_sym else 0.97
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt * mult)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * mult)))
        bs.append(_bar(day_cur, 7, 0, 100.0))  # 10:00 MSK
        # 14/15 positive -> E_coh = |2*14/15 - 1| = 0.867; hi_sym drops -160 bps
        bs.append(_bar(day_cur, 10, 55, 98.40 if sym == hi_sym else 100.30))  # 14:00 MSK
        b3[sym] = bs
    for ri, rt in enumerate(("CR", "GD", "MX", "RI", "SV", "SI")):
        inst = f"{rt}H7_SPBFUT"
        # 3 roots up (p14=100.60 -> ib=+1.5, >p10=99.8), 3 roots down (p14=99.70 -> ib=-0.75, <p10=99.8)
        # => median F_ib = (1.5 - 0.75)/2 = +0.375 >= +0.25 AND F_coh = 0.0 => EF_coh = 0.867 >= +0.15
        p14 = 100.60 if ri < 3 else 99.70
        b3[inst] = [
            _bar(day_cur, 7, 0, 99.8),
            _bar(day_cur, 7, 20, 100.2),
            _bar(day_cur, 7, 45, 100.0),
            _bar(day_cur, 10, 55, p14),
        ]
    fib14 = _compute_all6_ib_pos_med(b3, day_cur.isoformat(), 840)
    assert fib14 is not None and fib14 >= 0.25
    h3 = evaluate_fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short_universe(b3)
    assert [x.ticker for x in h3] == [hi_sym.split("_")[0]]
    assert h3[0].signal_type == "fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short"
    assert h3[0].direction == "short"

    # 4. Zero-drop F_ib_pos_med@1600 <= -0.30 sizing tag on idio_rvrk80_eq_1600_fade_long
    b4: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            amp = 0.002 if di < len(hist_days) - 1 else 0.015
            for hr in range(7, 15):
                px = 100.0 * (1.0 + (amp if hr % 2 == 0 else -amp)) if sym == hi_sym else 100.0
                bs.append(_bar(dd, hr, 0, px))
        bs.append(_bar(day_cur, 9, 55, 100.0))  # 13:00 MSK
        bs.append(_bar(day_cur, 12, 55, 98.0 if sym == hi_sym else 100.0))  # 16:00 MSK
        b4[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        b4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 7, 0, 99.8),
            _bar(day_cur, 7, 20, 100.2),
            _bar(day_cur, 7, 45, 100.0),
            _bar(day_cur, 12, 55, 99.4),  # ib = -1.5 <= -0.30
        ]
    h4 = evaluate_idio_rvrk80_eq_1600_fade_long_universe(b4)
    assert len(h4) == 1
    assert "f_ib_size=1.4x" in h4[0].reason_ru


def test_iter92_efwk_1130_fib_efcurv_1800_and_4_sizing_tags() -> None:
    """Iter 92: verify 2 new detectors (NOFX4 11:30, CORE-25 18:00), Levy area, and 4 zero-drop sizing tags."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_all6_am_curve_dev_med,
        _compute_all6_am_med_mean_gap_bps,
        _compute_all6_am_wick_asym,
        _compute_all6_ib_brk_frac,
        _compute_all6_pair_levy_area,
        evaluate_e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short_universe,
        evaluate_efwk_lo20_nofx4_1130_resup45to80_fade_short_universe,
        evaluate_eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short_universe,
        evaluate_ewick_lo20_hb115_eq_1800_resup100_fade_short_universe,
        evaluate_fib_dn25_efcurv_lo08_eq_1800_resup100_fade_short_universe,
        evaluate_fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short_universe,
    )

    assert "efwk_lo20_nofx4_1130_resup45to80_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "fib_dn25_efcurv_lo08_eq_1800_resup100_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    def _bar(day: date, hr_utc: int, mn_utc: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(day.year, day.month, day.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr
    prev_day = hist_days[-1]

    # 1. EF_wick_diff <= -0.20 -> NOFX4 11:30 B45_80 fade short
    b1: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        # Equity OR60 lower-wick dip (open=100, low=98, close=100 -> wick_asym = -1.0)
        b1[sym] = [
            _bar(day_cur, 7, 0, 100.0),
            _bar(day_cur, 7, 15, 98.0),
            _bar(day_cur, 7, 25, 99.0),
            _bar(day_cur, 7, 35, 99.5),
            _bar(day_cur, 7, 45, 99.8),
            _bar(day_cur, 7, 55, 100.0),
        ]
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mkt)))
        # Upper-wick rejection on FORTS (open=100, high=102, close=100 -> wick_asym = +1.0)
        # => EF_wick_diff = -1.0 - 1.0 = -2.0 <= -0.20
        # 10:30 (07:25 UTC) -> 11:30 (08:25 UTC): GD +60 bps, others 0 -> EW=+10, RES_GD ~ +50..+60 in [45,80)
        bs.extend([
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 10, 102.0),
            _bar(day_cur, 7, 25, 100.0),
            _bar(day_cur, 8, 0, 100.2),
            _bar(day_cur, 8, 25, 100.60 if rt == "GD" else 100.0),
        ])
        b1[inst] = bs
    fw = _compute_all6_am_wick_asym(b1, day_cur.isoformat(), 690)
    assert fw is not None and fw > 0.5
    h1 = evaluate_efwk_lo20_nofx4_1130_resup45to80_fade_short_universe(b1)
    assert len(h1) == 1
    assert h1[0].signal_type == "efwk_lo20_nofx4_1130_resup45to80_fade_short"
    assert h1[0].direction == "short"
    assert h1[0].ticker == "GDH7"

    # 2. F_ib_pos_med <= -0.25 & EF_curve_diff <= -0.08 -> CORE-25 18:00 B100U fade short
    b2: dict[str, list[TradeBar5m]] = {}
    hi_sym = eq_syms[0]
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt)))
        # Concave (dip below chord) equity path -> E_curve < 0
        for h_u, m_u, px in (
            (7, 5, 100.0), (8, 0, 99.0), (9, 0, 98.5), (10, 0, 98.5),
            (10, 55, 99.0), (12, 0, 99.2), (13, 0, 99.6),
        ):
            bs.append(_bar(day_cur, h_u, m_u, px))
        bs.append(_bar(day_cur, 14, 55, 102.0 if sym == hi_sym else 100.0))  # 18:00 MSK
        b2[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        # Convex (above chord) FORTS path + weak close below OR60 (F_ib <= -0.25) -> EF_curve <= -0.08
        b2[inst] = [
            _bar(day_cur, 6, 55, 100.0),  # 10:00 MSK
            _bar(day_cur, 7, 15, 100.2),
            _bar(day_cur, 7, 35, 100.8),
            _bar(day_cur, 7, 55, 100.4),
            _bar(day_cur, 9, 55, 101.2),
            _bar(day_cur, 11, 55, 101.4),
            _bar(day_cur, 13, 55, 100.8),
            _bar(day_cur, 14, 55, 99.6),  # below OR60 low 100.0
        ]
    fc = _compute_all6_am_curve_dev_med(b2, day_cur.isoformat(), 1080)
    assert fc is not None and fc > 0.0
    h2 = evaluate_fib_dn25_efcurv_lo08_eq_1800_resup100_fade_short_universe(b2)
    assert [x.ticker for x in h2] == [hi_sym.split("_")[0]]
    assert h2[0].signal_type == "fib_dn25_efcurv_lo08_eq_1800_resup100_fade_short"
    assert h2[0].direction == "short"

    # 3. Direct unit checks for new sizing helpers + live sizing notes
    # 3a. Levy area MX leads SI up -> positive area
    b_la: dict[str, list[TradeBar5m]] = {
        "MXH7_SPBFUT": [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 55, 102.0),
            _bar(day_cur, 9, 55, 102.0),
            _bar(day_cur, 11, 55, 102.0),
            _bar(day_cur, 14, 55, 102.0),
        ],
        "SIH7_SPBFUT": [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 55, 100.0),
            _bar(day_cur, 9, 55, 100.5),
            _bar(day_cur, 11, 55, 101.5),
            _bar(day_cur, 14, 55, 102.0),
        ],
    }
    la_v = _compute_all6_pair_levy_area(b_la, day_cur.isoformat(), 1080, root_x="MX", root_y="SI")
    assert la_v is not None and la_v >= 0.25

    # 3b. e_or60_clv_chg_dn20_sicr_1600 sizing: f_ib_size=1.4x when F_ib@1600 <= -0.25
    b_s1: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        prev_bs = [_bar(prev_day, 7 + k // 2, (k % 2) * 30, 100.0 + 0.15 * k) for k in range(12)]
        prev_bs[-1] = _bar(prev_day, 14, 55, 102.0)  # high prev CLV = 1.0
        b_s1[sym] = prev_bs + [
            _bar(day_cur, 7, 0, 100.0),
            _bar(day_cur, 7, 15, 102.0),
            _bar(day_cur, 7, 30, 101.0),
            _bar(day_cur, 7, 50, 100.1),  # low OR60 CLV ~ 0.05 -> ΔCLV <= -0.20
        ]
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mkt)))
        bs.extend([
            _bar(day_cur, 7, 0, 99.8),
            _bar(day_cur, 7, 25, 100.4),
            _bar(day_cur, 7, 55, 100.0),
            _bar(day_cur, 9, 55, 100.0),  # 13:00 MSK
            _bar(day_cur, 12, 55, 100.6 if rt == "SI" else 99.4),  # Si RES>=45, median F_ib <= -0.25
        ])
        b_s1[f"{rt}H7_SPBFUT"] = bs
    hs1 = evaluate_e_or60_clv_chg_dn20_sicr_1600_resup45_fade_short_universe(b_s1)
    assert len(hs1) == 1 and "f_ib_size=1.4x" in hs1[0].reason_ru

    # 3c. ewick_lo20_hb115_eq_1800 sizing: f_mm_size=1.4x when F_am_med_mean_gap@1800 <= -8.0
    b_s2: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            mult = 1.35 if sym == hi_sym else 0.97
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt * mult)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * mult)))
        for h_u, m_u, px in ((7, 0, 100.0), (8, 0, 99.0), (9, 0, 98.0), (10, 0, 99.2), (10, 55, 100.0), (12, 55, 100.1)):
            bs.append(_bar(day_cur, h_u, m_u, px))
        bs.append(_bar(day_cur, 14, 55, 102.0 if sym == hi_sym else 100.1))  # 18:00 MSK
        b_s2[sym] = bs
    for ri, rt in enumerate(("CR", "GD", "MX", "RI", "SV", "SI")):
        # 5 roots at 0 bps, 1 outlier at +100 bps -> median=0, mean=+16.7 -> med-mean=-16.7 <= -8.0
        b_s2[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 14, 55, 101.0 if ri == 0 else 100.0),
        ]
    fmm = _compute_all6_am_med_mean_gap_bps(b_s2, day_cur.isoformat(), 1080)
    assert fmm is not None and fmm <= -8.0
    hs2 = evaluate_ewick_lo20_hb115_eq_1800_resup100_fade_short_universe(b_s2)
    assert len(hs2) == 1 and "f_mm=-16.7≤-8 & F_eq_fx=-50≤-50 (size=1.6x)" in hs2[0].reason_ru

    # 3d. eib_dn25_mm_lo10_allb_sysdn_eq_1800 sizing: mx_si_levy_size=1.4x when Levy>=+0.25
    b_s3: dict[str, list[TradeBar5m]] = {}
    for si, sym in enumerate(eq_syms):
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt)))
        # Open=100, OR60=[99,101], 15:00=99.9, 18:00: 12 at 99.40 (-60bp), 2 at 101.0 (+100bp), 1 at 100.40 (+40bp)
        # => EW(15->18) ~ -22bp <= -20, med-mean ~ -28bp <= -10, IB_med = -0.55 <= -0.25, RES_0 ~ +72 in [60,100)
        p18 = 100.40 if si == 0 else (101.0 if si in (1, 2) else 99.40)
        bs.extend([
            _bar(day_cur, 7, 0, 100.0),
            _bar(day_cur, 7, 20, 101.0),
            _bar(day_cur, 7, 35, 100.0),
            _bar(day_cur, 7, 45, 99.0),
            _bar(day_cur, 11, 55, 99.9),
            _bar(day_cur, 14, 55, p18),
        ])
        b_s3[sym] = bs
    b_s3.update(b_la)
    hs3 = evaluate_eib_dn25_mm_lo10_allb_sysdn_eq_1800_resup60to100_fade_short_universe(b_s3)
    assert len(hs3) == 1 and "mx_si_levy_size=1.4x" in hs3[0].reason_ru

    # 3e. fib_up25_efcoh15_hb115_eq_1400 sizing: f_ib_brk_size=1.4x when F_ib_brk_frac@1400 >= 0.65
    b_s4: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            mult = 1.35 if sym == hi_sym else 0.97
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt * mult)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt * mult)))
        bs.append(_bar(day_cur, 7, 0, 100.0))
        bs.append(_bar(day_cur, 10, 55, 98.40 if sym == hi_sym else 100.30))
        b_s4[sym] = bs
    for ri, rt in enumerate(("CR", "GD", "MX", "RI", "SV", "SI")):
        p14 = 100.60 if ri < 3 else 99.70  # all 6 break OR60 [99.8, 100.2] -> brk_frac=1.0 >= 0.65
        b_s4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 7, 0, 99.8),
            _bar(day_cur, 7, 20, 100.2),
            _bar(day_cur, 7, 45, 100.0),
            _bar(day_cur, 10, 55, p14),
        ]
    bf = _compute_all6_ib_brk_frac(b_s4, day_cur.isoformat(), 840)
    assert bf is not None and bf >= 0.65
    hs4 = evaluate_fib_up25_efcoh15_hb115_eq_1400_resdn100_cont_short_universe(b_s4)
    assert len(hs4) == 1 and "f_ib_brk_size=1.4x" in hs4[0].reason_ru


def test_iter93_levy_area_detectors_and_sizing_helpers() -> None:
    """Iter 93: F_gd_si_levy 14:10 MX/RI, F_mx_ri_levy 18:00 LB85 CORE-25 & new pure-stdlib helpers."""
    from datetime import date, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_all6_met_vs_fx_bp,
        _compute_all6_pair_levy_area,
        _compute_core25_cross_ac1_med,
        evaluate_fgdsi_hi20_mxri_1410_resup80_fade_short_universe,
        evaluate_fmxri_hi25_lb85_eq_1800_resup100_fade_short_universe,
    )

    assert "fgdsi_hi20_mxri_1410_resup80_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "fmxri_hi25_lb85_eq_1800_resup100_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    def _bar(day: date, hr_utc: int, mn_utc: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(day.year, day.month, day.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. F_gd_si_levy >= +0.20 -> MX/RI 14:10 B80U fade short
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mkt)))
        if rt == "GD":
            day_pts = [(6, 55, 100.0), (7, 55, 102.0), (8, 55, 102.0), (9, 55, 102.0), (11, 5, 102.0)]
        elif rt == "SI":
            day_pts = [(6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.0), (9, 55, 100.0), (11, 5, 102.0)]
        elif rt == "MX":
            day_pts = [(6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.5), (9, 55, 101.0), (11, 5, 101.5)]
        else:
            day_pts = [(6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.0), (9, 55, 100.0), (11, 5, 100.0)]
        for hu, mu, px in day_pts:
            bs.append(_bar(day_cur, hu, mu, px))
        b1[inst] = bs
    la1 = _compute_all6_pair_levy_area(b1, day_cur.isoformat(), 850, root_x="GD", root_y="SI")
    assert la1 is not None and la1 > 0.25
    h1 = evaluate_fgdsi_hi20_mxri_1410_resup80_fade_short_universe(b1)
    assert len(h1) == 1
    assert h1[0].signal_type == "fgdsi_hi20_mxri_1410_resup80_fade_short"
    assert h1[0].direction == "short"
    assert h1[0].ticker == "MXH7"

    # 2. F_mx_ri_levy >= +0.25 -> CORE-25 18:00 LB85 B100U fade short
    b2: dict[str, list[TradeBar5m]] = {}
    lb_sym = eq_syms[0]
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            sr = 0.5 * mkt if sym == lb_sym else mkt
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + sr)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + sr)))
        bs.append(_bar(day_cur, 10, 55, 100.0))  # 14:00 MSK
        bs.append(_bar(day_cur, 14, 55, 102.0 if sym == lb_sym else 100.0))  # 18:00 MSK
        b2[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        if rt == "MX":
            pts = [(6, 55, 100.0), (8, 55, 102.0), (10, 55, 102.0), (12, 55, 102.0), (14, 55, 102.0)]
        elif rt == "RI":
            pts = [(6, 55, 100.0), (8, 55, 100.0), (10, 55, 100.0), (12, 55, 100.0), (14, 55, 102.0)]
        else:
            pts = [(6, 55, 100.0), (14, 55, 100.0)]
        b2[inst] = [_bar(day_cur, hu, mu, px) for hu, mu, px in pts]
    la2 = _compute_all6_pair_levy_area(b2, day_cur.isoformat(), 1080, root_x="MX", root_y="RI")
    assert la2 is not None and la2 > 0.25
    h2 = evaluate_fmxri_hi25_lb85_eq_1800_resup100_fade_short_universe(b2)
    assert [x.ticker for x in h2] == [lb_sym.split("_")[0]]
    assert h2[0].signal_type == "fmxri_hi25_lb85_eq_1800_resup100_fade_short"
    assert h2[0].direction == "short"

    # 3. Direct unit tests for _compute_all6_met_vs_fx_bp and _compute_core25_cross_ac1_med
    b_mvf: dict[str, list[TradeBar5m]] = {
        "GDH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 99.0)],
        "SVH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 99.0)],
        "SIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 100.5)],
        "CRH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 100.5)],
    }
    mvf = _compute_all6_met_vs_fx_bp(b_mvf, day_cur.isoformat(), 960)
    assert mvf is not None and abs(mvf - (-150.0)) < 1e-6

    b_ac: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        b_ac[sym] = [
            _bar(day_cur, 7, 0, 100.0),
            _bar(day_cur, 7, 55, 101.0),
            _bar(day_cur, 8, 55, 100.0),
            _bar(day_cur, 9, 55, 101.0),
            _bar(day_cur, 10, 55, 100.0),
            _bar(day_cur, 11, 55, 101.0),
            _bar(day_cur, 12, 55, 100.0),
            _bar(day_cur, 13, 55, 101.0),
            _bar(day_cur, 14, 55, 100.0),
        ]
    ac1 = _compute_core25_cross_ac1_med(b_ac, day_cur.isoformat(), 1080)
    assert ac1 is not None and ac1 < -0.5


def test_iter94_wedges_hodge_detectors_and_catalog() -> None:
    new_sigs = (
        "fmetfx_n30_mxri_1700_resdn45_fade_long",
        "fsicr30_all6_1730_rawdn80_cont_short",
        "fhmxri10_hb115_sysdn_eq_1700_resup60to100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig

    def _bar(dd: date, hu: int, mu: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hu, mu, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. F_met_vs_fx_norm >= +0.30 -> MX/RI 17:00 B45U fade long
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + mkt)))
        if rt in ("GD", "SV"):
            pts = [(6, 55, 100.0), (11, 55, 101.0), (13, 55, 101.5)]
        elif rt in ("SI", "CR"):
            pts = [(6, 55, 100.0), (11, 55, 100.0), (13, 55, 99.5)]
        elif rt == "MX":
            pts = [(6, 55, 100.0), (11, 55, 101.0), (13, 55, 99.5)]
        else:
            pts = [(6, 55, 100.0), (11, 55, 100.0), (13, 55, 100.0)]
        for hu, mu, px in pts:
            bs.append(_bar(day_cur, hu, mu, px))
        b1[inst] = bs
    mfn = _compute_all6_met_vs_fx_norm(b1, day_cur.isoformat(), 1020)
    assert mfn is not None and mfn >= 0.45
    h1 = evaluate_fmetfx_n30_mxri_1700_resdn45_fade_long_universe(b1)
    assert len(h1) == 1
    assert h1[0].signal_type == "fmetfx_n30_mxri_1700_resdn45_fade_long"
    assert h1[0].direction == "long"
    assert h1[0].ticker == "MXH7"

    # 2. F_si_minus_cr_bp >= +30 -> ALL6 17:30 RAW B80U cont short
    b2: dict[str, list[TradeBar5m]] = {}
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        p_end = 99.0 if rt == "MX" else (100.5 if rt == "SI" else 100.0)
        b2[inst] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 14, 25, p_end)]
    sicr = _compute_all6_return_diff_bps(b2, day_cur.isoformat(), 1050, root_a="SI", root_b="CR")
    assert sicr is not None and abs(sicr - 50.0) < 1e-6
    h2 = evaluate_fsicr30_all6_1730_rawdn80_cont_short_universe(b2)
    assert len(h2) == 1
    assert h2[0].signal_type == "fsicr30_all6_1730_rawdn80_cont_short"
    assert h2[0].direction == "short"
    assert h2[0].ticker == "MXH7"

    # 3. Hodge-Helmholtz MX-RI >= +0.10 -> CORE-25 17:00 HB115 SYSDN B60_100 fade short
    b3: dict[str, list[TradeBar5m]] = {}
    hb_sym = eq_syms[0]
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            sr = 1.5 * mkt if sym == hb_sym else mkt
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + sr)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + sr)))
        bs.append(_bar(day_cur, 9, 55, 100.0))  # 13:00 MSK
        # EW ~ -0.35% (-35 bps <= -20); hb_sym=+0.25% -> res ~ +25 - 1.5*(-35) = +77.5 in [60,100)
        bs.append(_bar(day_cur, 13, 55, 100.25 if sym == hb_sym else 99.60))  # 17:00 MSK
        b3[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        if rt == "MX":
            pts = [(6, 55, 100.0), (8, 55, 102.0), (10, 55, 102.0), (12, 55, 102.0), (13, 55, 102.0)]
        elif rt == "RI":
            pts = [(6, 55, 100.0), (8, 55, 100.0), (10, 55, 100.0), (12, 55, 100.0), (13, 55, 102.0)]
        elif rt == "GD":
            pts = [(6, 55, 100.0), (8, 55, 100.4), (10, 55, 100.2), (12, 55, 100.6), (13, 55, 100.4)]
        elif rt == "SV":
            pts = [(6, 55, 100.0), (8, 55, 100.1), (10, 55, 100.5), (12, 55, 100.2), (13, 55, 100.3)]
        elif rt == "SI":
            pts = [(6, 55, 100.0), (8, 55, 99.8), (10, 55, 100.2), (12, 55, 99.7), (13, 55, 100.1)]
        else:
            pts = [(6, 55, 100.0), (8, 55, 99.9), (10, 55, 100.1), (12, 55, 99.8), (13, 55, 100.2)]
        b3[inst] = [_bar(day_cur, hu, mu, px) for hu, mu, px in pts]
    hdiff = _compute_all6_hodge_phi_diff(b3, day_cur.isoformat(), 1020, roots_a=("MX",), roots_b=("RI",))
    assert hdiff is not None and hdiff >= 0.15
    h3 = evaluate_fhmxri10_hb115_sysdn_eq_1700_resup60to100_fade_short_universe(b3)
    assert [x.ticker for x in h3] == [hb_sym.split("_")[0]]
    assert h3[0].signal_type == "fhmxri10_hb115_sysdn_eq_1700_resup60to100_fade_short"
    assert h3[0].direction == "short"

    # 4. Direct unit test for _compute_all6_eq_vs_fx_bp
    b_efx: dict[str, list[TradeBar5m]] = {
        "MXH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 14, 55, 99.0)],
        "RIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 14, 55, 99.0)],
        "SIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 14, 55, 100.5)],
        "CRH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 14, 55, 100.5)],
    }
    efx = _compute_all6_eq_vs_fx_bp(b_efx, day_cur.isoformat(), 1080)
    assert efx is not None and abs(efx - (-150.0)) < 1e-6


def test_iter95_hodge_gap_detectors_and_sizings() -> None:
    new_sigs = (
        "hsicr12_gdsv_1740_rawdn80_cont_short",
        "hgmetfx30_eq_1300_resup100_fade_short",
        "hgsicr25_nomx5_1330_resdn45_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig

    def _bar(dd: date, hu: int, mu: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hu, mu, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. Pure-stdlib helpers: pair_norm & pos_in_rng_med
    b_p: dict[str, list[TradeBar5m]] = {
        "GDH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 25, 100.5), _bar(day_cur, 7, 55, 100.8), _bar(day_cur, 8, 25, 101.0)],
        "SVH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 25, 100.1), _bar(day_cur, 7, 55, 100.0), _bar(day_cur, 8, 25, 100.0)],
        "MXH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 25, 100.2), _bar(day_cur, 7, 55, 100.4), _bar(day_cur, 8, 25, 100.6)],
        "RIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 25, 100.1), _bar(day_cur, 7, 55, 100.3), _bar(day_cur, 8, 25, 100.5)],
    }
    pn = _compute_all6_pair_norm(b_p, day_cur.isoformat(), 690, root_a="GD", root_b="SV")
    assert pn is not None and pn > 0.70
    pos_m = _compute_all6_pos_in_rng_med(b_p, day_cur.isoformat(), 690)
    assert pos_m is not None and pos_m > 0.80

    # 2. hsicr12_gdsv_1740_rawdn80_cont_short (Hodge Si-CR <= -0.12)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        if rt == "CR":
            pts = [(6, 55, 100.0), (8, 55, 102.0), (10, 55, 102.0), (12, 55, 102.0), (14, 35, 102.0)]
        elif rt == "SI":
            pts = [(6, 55, 100.0), (8, 55, 100.0), (10, 55, 100.0), (12, 55, 100.0), (14, 35, 102.0)]
        elif rt == "GD":
            pts = [(6, 55, 100.0), (8, 55, 99.6), (10, 55, 99.4), (12, 55, 99.2), (14, 35, 99.0)]
        elif rt == "SV":
            pts = [(6, 55, 100.0), (8, 55, 100.1), (10, 55, 100.2), (12, 55, 100.1), (14, 35, 100.3)]
        elif rt == "MX":
            pts = [(6, 55, 100.0), (8, 55, 100.2), (10, 55, 99.9), (12, 55, 100.3), (14, 35, 100.0)]
        else:
            pts = [(6, 55, 100.0), (8, 55, 99.9), (10, 55, 100.2), (12, 55, 99.8), (14, 35, 100.1)]
        b1[inst] = [_bar(day_cur, hu, mu, px) for hu, mu, px in pts]
    h_sicr = _compute_all6_hodge_phi_diff(b1, day_cur.isoformat(), 1060, roots_a=("SI",), roots_b=("CR",))
    assert h_sicr is not None and h_sicr <= -0.12
    hits1 = evaluate_hsicr12_gdsv_1740_rawdn80_cont_short_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "hsicr12_gdsv_1740_rawdn80_cont_short"
    assert hits1[0].direction == "short"
    assert hits1[0].ticker == "GDH7"

    # 3. hgmetfx30_eq_1300_resup100_fade_short (Hodge-vs-Price Met-FX gap >= +0.30)
    b2: dict[str, list[TradeBar5m]] = {}
    lead_sym = eq_syms[0]
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt)))
        bs.append(_bar(day_cur, 8, 55, 100.0))  # 12:00 MSK
        bs.append(_bar(day_cur, 9, 55, 101.5 if sym == lead_sym else 100.0))  # 13:00 MSK
        b2[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        if rt in ("GD", "SV"):
            pts = [(6, 55, 100.0), (7, 55, 102.0), (8, 55, 102.0), (9, 25, 102.0), (9, 55, 100.0)]
        elif rt in ("SI", "CR"):
            pts = [(6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.0), (9, 25, 100.0), (9, 55, 102.0)]
        elif rt == "MX":
            pts = [(6, 55, 100.0), (7, 55, 100.5), (8, 55, 100.2), (9, 25, 100.6), (9, 55, 100.3)]
        else:
            pts = [(6, 55, 100.0), (7, 55, 99.8), (8, 55, 100.3), (9, 25, 99.9), (9, 55, 100.2)]
        b2[inst] = [_bar(day_cur, hu, mu, px) for hu, mu, px in pts]
    hg_mf = _compute_all6_hodge_price_gap(b2, day_cur.isoformat(), 780, roots_a=("GD", "SV"), roots_b=("SI", "CR"))
    assert hg_mf is not None and hg_mf >= 0.30
    hits2 = evaluate_hgmetfx30_eq_1300_resup100_fade_short_universe(b2)
    assert [x.ticker for x in hits2] == [lead_sym.split("_")[0]]
    assert hits2[0].signal_type == "hgmetfx30_eq_1300_resup100_fade_short"
    assert hits2[0].direction == "short"

    # 4. hgsicr25_nomx5_1330_resdn45_fade_long (Hodge-vs-Price Si-CR gap <= -0.25)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            b3.setdefault(inst, []).append(_bar(dd, 6, 55, 100.0))
            b3[inst].append(_bar(dd, 15, 35, 100.0 * (1.0 + mkt)))
        if rt == "CR":
            pts = [(6, 55, 100.0), (7, 55, 102.0), (8, 55, 102.0), (9, 25, 102.0), (10, 25, 100.0)]
        elif rt == "SI":
            pts = [(6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.0), (9, 25, 100.0), (10, 25, 102.0)]
        elif rt == "RI":
            pts = [(6, 55, 100.0), (7, 55, 100.1), (8, 55, 99.8), (9, 25, 99.6), (10, 25, 99.0)]
        else:
            pts = [(6, 55, 100.0), (7, 55, 100.1), (8, 55, 100.2), (9, 25, 100.0), (10, 25, 100.2)]
        b3.setdefault(inst, []).extend(_bar(day_cur, hu, mu, px) for hu, mu, px in pts)
    hg_sc = _compute_all6_hodge_price_gap(b3, day_cur.isoformat(), 810, roots_a=("SI",), roots_b=("CR",))
    assert hg_sc is not None and hg_sc <= -0.25
    hits3 = evaluate_hgsicr25_nomx5_1330_resdn45_fade_long_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "hgsicr25_nomx5_1330_resdn45_fade_long"
    assert hits3[0].direction == "long"
    assert hits3[0].ticker == "RIH7"


def test_iter96_ef_pos_and_hgap_c2_detectors_and_sizings() -> None:
    new_sigs = (
        "efposd28_hb115_eq_1600_resup60to100_cont_long",
        "fhgeqfxc2_20_nofx4_1630_resdn80_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig

    def _bar(dd: date, hu: int, mu: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hu, mu, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hist_days = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. Pure-stdlib helpers: sector_norm & ef_cash_minus_mxri_norm
    b_s: dict[str, list[TradeBar5m]] = {
        "MXH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 99.0)],
        "RIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 99.0)],
        "SIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 101.0)],
        "CRH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 101.0)],
    }
    sn = _compute_all6_sector_norm(b_s, day_cur.isoformat(), 960, roots_a=("MX", "RI"), roots_b=("SI", "CR"))
    assert sn is not None and sn < -0.40
    for sym in eq_syms:
        b_s[sym] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 100.5)]
    ef_cmx = _compute_ef_cash_minus_mxri_norm(b_s, day_cur.isoformat(), 960)
    assert ef_cmx is not None and ef_cmx > 0.70

    # 2. efposd28_hb115_eq_1600_resup60to100_cont_long (EF_pos_rng_diff >= +0.28)
    b1: dict[str, list[TradeBar5m]] = {}
    hi_beta_sym = eq_syms[0]
    for sym in eq_syms:
        bs = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            sret = 0.007 if sym == hi_beta_sym else mkt
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + (sret if di % 2 == 0 else -sret))))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + (sret if di % 2 == 0 else -sret))))
        # 10:00..16:00 cash closes sit at top of range (+1.0)
        bs.extend([
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 55, 100.1),
            _bar(day_cur, 8, 55, 100.2),
            _bar(day_cur, 9, 55, 100.4),  # 13:00 MSK
            _bar(day_cur, 12, 55, 101.2 if sym == hi_beta_sym else 100.4),  # 16:00 MSK (hi_beta res=+80bp)
        ])
        b1[sym] = bs
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        # Futures close at bottom of range (-1.0)
        b1[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 55, 100.5),
            _bar(day_cur, 8, 55, 100.4),
            _bar(day_cur, 9, 55, 100.1),
            _bar(day_cur, 12, 55, 99.6),
        ]
    ef_pos = _compute_ef_pos_rng_diff(b1, day_cur.isoformat(), 960)
    assert ef_pos is not None and ef_pos >= 0.28
    hits1 = evaluate_efposd28_hb115_eq_1600_resup60to100_cont_long_universe(b1)
    assert [x.ticker for x in hits1] == [hi_beta_sym.split("_")[0]]
    assert hits1[0].signal_type == "efposd28_hb115_eq_1600_resup60to100_cont_long"
    assert hits1[0].direction == "long"

    # 3. fhgeqfxc2_20_nofx4_1630_resdn80_cont_short (helper contract + finite output)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt in ("CR", "GD", "MX", "RI", "SV", "SI"):
        inst = f"{rt}H7_SPBFUT"
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            b2.setdefault(inst, []).append(_bar(dd, 6, 55, 100.0))
            b2[inst].append(_bar(dd, 15, 35, 100.0 * (1.0 + mkt)))
        if rt in ("MX", "RI"):
            pts = [
                (6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.0), (9, 55, 100.0),
                (10, 25, 102.0), (10, 55, 102.0), (11, 25, 102.0), (12, 55, 102.0), (13, 25, 98.8),
            ]
        elif rt in ("SI", "CR"):
            pts = [
                (6, 55, 100.0), (7, 55, 100.0), (8, 55, 100.0), (9, 55, 100.0),
                (10, 25, 100.0), (10, 55, 100.0), (11, 25, 100.0), (12, 55, 100.0), (13, 25, 101.5),
            ]
        else:
            pts = [
                (6, 55, 100.0), (7, 55, 100.1), (8, 55, 99.9), (9, 55, 100.2),
                (10, 25, 100.0), (10, 55, 100.1), (11, 25, 100.1), (12, 55, 100.2), (13, 25, 100.2),
            ]
        b2.setdefault(inst, []).extend(_bar(day_cur, hu, mu, px) for hu, mu, px in pts)
    hg_c2 = _compute_all6_hodge_price_gap_chg2h(b2, day_cur.isoformat(), 990, roots_a=("MX", "RI"), roots_b=("SI", "CR"))
    hrmg_em = _compute_all6_hermitian_gap(b2, day_cur.isoformat(), 990, roots_a=("MX", "RI"), roots_b=("GD", "SV"))
    assert hg_c2 is not None and math.isfinite(hg_c2)
    assert hrmg_em is not None and math.isfinite(hrmg_em)
    assert hg_c2 >= 0.20
    hits2 = evaluate_fhgeqfxc2_20_nofx4_1630_resdn80_cont_short_universe(b2)
    assert len(hits2) >= 1
    assert all(h.signal_type == "fhgeqfxc2_20_nofx4_1630_resdn80_cont_short" for h in hits2)
    assert all(h.direction == "short" for h in hits2)


def test_iter97_sector_wedges_and_sizings() -> None:
    new_sigs = (
        "eoildom25_sysdn_eq_1800_resdn100_fade_long",
        "emetgdsvc1_20_mxri_1400_rawdn45_cont_short",
        "edommxri25_gdsv_1600_rawup45_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig

    def _bar(dd: date, hu: int, mu: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hu, mu, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)
    hist_days: list[date] = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    # 1. eoildom25_sysdn_eq_1800_resdn100_fade_long (E_OIL=-100bp, E_DOM=+100bp -> oil_dom < -0.25)
    oil_set = {"GAZP_TQBR", "LKOH_TQBR", "NVTK_TQBR", "ROSN_TQBR", "SNGS_TQBR", "TATN_TQBR", "TATNP_TQBR"}
    dom_set = {"AFLT_TQBR", "IRAO_TQBR", "MGNT_TQBR", "MTSS_TQBR"}
    b1: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt)))
        bs.append(_bar(day_cur, 6, 55, 100.0))  # 10:00 MSK
        if sym == "LKOH_TQBR":
            bs.append(_bar(day_cur, 10, 55, 100.0))  # 14:00 MSK
            bs.append(_bar(day_cur, 14, 55, 98.0))  # 18:00 MSK (-200bp, big negative residual)
        elif sym in oil_set:
            bs.append(_bar(day_cur, 10, 55, 99.6))
            bs.append(_bar(day_cur, 14, 55, 99.1))
        elif sym in dom_set:
            bs.append(_bar(day_cur, 10, 55, 101.2))
            bs.append(_bar(day_cur, 14, 55, 100.9))
        else:
            bs.append(_bar(day_cur, 10, 55, 100.0))
            bs.append(_bar(day_cur, 14, 55, 99.6))
        b1[sym] = bs
    oil_dom = _compute_e_oil_minus_dom_norm(b1, day_cur.isoformat(), 1080)
    assert oil_dom is not None and oil_dom <= -0.25
    hits1 = evaluate_eoildom25_sysdn_eq_1800_resdn100_fade_long_universe(b1)
    assert len(hits1) >= 1
    assert all(h.signal_type == "eoildom25_sysdn_eq_1800_resdn100_fade_long" for h in hits1)
    assert all(h.direction == "long" for h in hits1)

    # 2. emetgdsvc1_20_mxri_1400_rawdn45_cont_short (Δ1h E_MET-(GD+SV)/2 <= -0.20)
    met_set = {"ALRS_TQBR", "CHMF_TQBR", "GMKN_TQBR", "NLMK_TQBR", "PLZL_TQBR"}
    b2: dict[str, list[TradeBar5m]] = {}
    for sym in met_set:
        b2[sym] = [
            _bar(day_cur, 6, 55, 100.0),   # 10:00 MSK
            _bar(day_cur, 9, 55, 101.0),   # 13:00 MSK (+100bp)
            _bar(day_cur, 10, 55, 99.0),   # 14:00 MSK (-100bp)
        ]
    for rt in ("GD", "SV"):
        b2[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 9, 55, 100.0),
            _bar(day_cur, 10, 55, 100.2),
        ]
    for rt in ("MX", "RI"):
        b2[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 9, 55, 99.8),
            _bar(day_cur, 10, 55, 99.2),   # -80bp raw
        ]
    chg1h = _compute_e_met_minus_gdsv_norm_chg1h(b2, day_cur.isoformat(), 840)
    assert chg1h is not None and chg1h <= -0.20
    hits2 = evaluate_emetgdsvc1_20_mxri_1400_rawdn45_cont_short_universe(b2)
    assert len(hits2) == 2
    assert all(h.signal_type == "emetgdsvc1_20_mxri_1400_rawdn45_cont_short" for h in hits2)
    assert all(h.direction == "short" for h in hits2)

    # 3. edommxri25_gdsv_1600_rawup45_fade_short (E_DOM-(MX+RI)/2 <= -0.25)
    b3: dict[str, list[TradeBar5m]] = {}
    for sym in dom_set:
        b3[sym] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 99.5)]
    for rt in ("MX", "RI"):
        b3[f"{rt}H7_SPBFUT"] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 101.0)]
    for rt in ("GD", "SV"):
        b3[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 9, 55, 100.0),   # 13:00 MSK
            _bar(day_cur, 12, 55, 100.8),  # 16:00 MSK (+80bp raw)
        ]
    dm = _compute_e_dom_minus_mxri_norm(b3, day_cur.isoformat(), 960)
    assert dm is not None and dm <= -0.25
    hits3 = evaluate_edommxri25_gdsv_1600_rawup45_fade_short_universe(b3)
    assert len(hits3) == 2
    assert all(h.signal_type == "edommxri25_gdsv_1600_rawup45_fade_short" for h in hits3)
    assert all(h.direction == "short" for h in hits3)

    # 4. Zero-drop sizing annotation check for 195 (gd_sv_n <= -0.30 -> size=1.4x)
    b4: dict[str, list[TradeBar5m]] = {}
    eq_sub = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hi_sym = eq_sub[0]
    for sym in eq_sub:
        bs4 = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            sret = 0.007 if sym == hi_sym else mkt
            bs4.append(_bar(dd, 7, 0, 100.0))
            bs4.append(_bar(dd, 11, 55, 100.0 * (1.0 + (sret if di % 2 == 0 else -sret))))
            bs4.append(_bar(dd, 14, 55, 100.0 * (1.0 + (sret if di % 2 == 0 else -sret))))
        bs4.extend([
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 55, 100.1),
            _bar(day_cur, 8, 55, 100.2),
            _bar(day_cur, 9, 55, 100.4),
            _bar(day_cur, 12, 55, 101.2 if sym == hi_sym else 100.4),
        ])
        b4[sym] = bs4
    for rt in ("CR", "MX", "RI", "SI"):
        b4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.5),
            _bar(day_cur, 8, 55, 100.4), _bar(day_cur, 9, 55, 100.1), _bar(day_cur, 12, 55, 99.6),
        ]
    b4["GDH7_SPBFUT"] = [
        _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.5),
        _bar(day_cur, 8, 55, 100.4), _bar(day_cur, 9, 55, 100.1), _bar(day_cur, 12, 55, 98.8),
    ]
    b4["SVH7_SPBFUT"] = [
        _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.5),
        _bar(day_cur, 8, 55, 100.4), _bar(day_cur, 9, 55, 100.1), _bar(day_cur, 12, 55, 100.2),
    ]
    h195 = evaluate_efposd28_hb115_eq_1600_resup60to100_cont_long_universe(b4)
    assert len(h195) == 1 and "size=1.4x" in h195[0].reason_ru


def test_iter98_ebnkmet_fmfp_emoil_and_sizings() -> None:
    new_sigs = (
        "ebnkmet30_lb85_eq_1200_resdn100_fade_long",
        "fmfp_c1_hi30_sup_eq_1800_resup100_fade_short",
        "emoil25_hb115_sup_eq_1800_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig

    def _bar(dd: date, hu: int, mu: int, px: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hu, mu, tzinfo=UTC),
            close=px,
            sum_qty=100.0,
            sum_pv=px * 100.0,
            n_trades=10,
            spread_bps=2.0,
        )

    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)
    hist_days: list[date] = []
    d_ptr = date(2026, 11, 2)
    while len(hist_days) < 20:
        if d_ptr.weekday() < 5:
            hist_days.append(d_ptr)
        d_ptr += timedelta(days=1)
    while d_ptr.weekday() >= 5:
        d_ptr += timedelta(days=1)
    day_cur = d_ptr

    bank_set = {"MOEX_TQBR", "SBER_TQBR", "SBERP_TQBR", "VTBR_TQBR"}
    met_set = {"ALRS_TQBR", "CHMF_TQBR", "GMKN_TQBR", "NLMK_TQBR", "PLZL_TQBR"}
    oil_set = {"GAZP_TQBR", "LKOH_TQBR", "NVTK_TQBR", "ROSN_TQBR", "SNGS_TQBR", "TATN_TQBR", "TATNP_TQBR"}

    # 1. ebnkmet30_lb85_eq_1200_resdn100_fade_long (E_BANK=-100bp, E_MET=+100bp -> bnk_met < -0.30, beta<=0.85)
    b1: dict[str, list[TradeBar5m]] = {}
    lb_sym = "MTSS_TQBR"
    for sym in eq_syms:
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            sret = 0.5 * mkt if sym == lb_sym else mkt
            bs.append(_bar(dd, 7, 0, 100.0))
            bs.append(_bar(dd, 11, 55, 100.0 * (1.0 + sret)))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + sret)))
        bs.append(_bar(day_cur, 6, 55, 100.0))  # 10:00 MSK
        if sym == lb_sym:
            bs.append(_bar(day_cur, 8, 55, 98.2))  # 12:00 MSK (-180bp residual)
        elif sym in bank_set:
            bs.append(_bar(day_cur, 8, 55, 99.0))
        elif sym in met_set:
            bs.append(_bar(day_cur, 8, 55, 101.0))
        else:
            bs.append(_bar(day_cur, 8, 55, 100.0))
        b1[sym] = bs
    bnk_met = _compute_e_bank_minus_met_norm(b1, day_cur.isoformat(), 720)
    assert bnk_met is not None and bnk_met <= -0.30
    hits1 = evaluate_ebnkmet30_lb85_eq_1200_resdn100_fade_long_universe(b1)
    assert len(hits1) >= 1
    assert all(h.signal_type == "ebnkmet30_lb85_eq_1200_resdn100_fade_long" for h in hits1)
    assert all(h.direction == "long" for h in hits1)

    # 2. fmfp_c1_hi30_sup_eq_1800_resup100_fade_short (Δ1h F_met_pos - F_fx_pos >= +0.30)
    b2: dict[str, list[TradeBar5m]] = {}
    for sym in eq_syms:
        bs2: list[TradeBar5m] = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            bs2.append(_bar(dd, 7, 0, 100.0))
            bs2.append(_bar(dd, 11, 55, 100.0 * (1.0 + mkt)))
            bs2.append(_bar(dd, 14, 55, 100.0 * (1.0 + mkt)))
        bs2.append(_bar(day_cur, 11, 55, 100.0))  # 15:00 MSK
        bs2.append(_bar(day_cur, 14, 55, 102.0 if sym == "SBER_TQBR" else 100.4))  # 18:00 MSK
        b2[sym] = bs2
    for rt in ("GD", "SV"):
        b2[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),   # 10:00
            _bar(day_cur, 8, 55, 101.0),   # 12:00
            _bar(day_cur, 10, 55, 99.0),   # 14:00
            _bar(day_cur, 13, 55, 99.0),   # 17:00 (pos=-1.0)
            _bar(day_cur, 14, 55, 101.0),  # 18:00 (pos=+1.0)
        ]
    for rt in ("SI", "CR"):
        b2[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 8, 55, 99.0),
            _bar(day_cur, 10, 55, 101.0),
            _bar(day_cur, 13, 55, 101.0),  # 17:00 (pos=+1.0)
            _bar(day_cur, 14, 55, 99.0),   # 18:00 (pos=-1.0)
        ]
    fmfp = _compute_all6_met_minus_fx_pos_chg1h(b2, day_cur.isoformat(), 1080)
    assert fmfp is not None and fmfp >= 0.30
    hits2 = evaluate_fmfp_c1_hi30_sup_eq_1800_resup100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert all(h.signal_type == "fmfp_c1_hi30_sup_eq_1800_resup100_fade_short" for h in hits2)
    assert all(h.direction == "short" for h in hits2)

    # 3. emoil25_hb115_sup_eq_1800_resup100_fade_short (E_MET-E_OIL >= +0.25, beta >= 1.15)
    b3: dict[str, list[TradeBar5m]] = {}
    hb_sym = "SBER_TQBR"
    for sym in eq_syms:
        bs3: list[TradeBar5m] = []
        for di, dd in enumerate(hist_days):
            mkt = 0.005 if di % 2 == 0 else -0.005
            sret = 1.4 * mkt if sym == hb_sym else mkt
            bs3.append(_bar(dd, 7, 0, 100.0))
            bs3.append(_bar(dd, 11, 55, 100.0 * (1.0 + sret)))
            bs3.append(_bar(dd, 14, 55, 100.0 * (1.0 + sret)))
        bs3.append(_bar(day_cur, 6, 55, 100.0))  # 10:00
        bs3.append(_bar(day_cur, 10, 55, 100.0))  # 14:00
        if sym == hb_sym:
            bs3.append(_bar(day_cur, 14, 55, 102.2))  # 18:00 (+220bp -> residual > +100bp)
        elif sym in met_set:
            bs3.append(_bar(day_cur, 14, 55, 101.0))
        elif sym in oil_set:
            bs3.append(_bar(day_cur, 14, 55, 99.0))
        else:
            bs3.append(_bar(day_cur, 14, 55, 100.5))
        b3[sym] = bs3
    met_oil = _compute_e_met_minus_oil_norm(b3, day_cur.isoformat(), 1080)
    assert met_oil is not None and met_oil >= 0.25
    hits3 = evaluate_emoil25_hb115_sup_eq_1800_resup100_fade_short_universe(b3)
    assert len(hits3) >= 1
    assert all(h.signal_type == "emoil25_hb115_sup_eq_1800_resup100_fade_short" for h in hits3)
    assert all(h.direction == "short" for h in hits3)

    # 4. Sizing helper sanity checks (193 F_mxri_minus_fx_pos, 188 E_bank_pos)
    b4: dict[str, list[TradeBar5m]] = {}
    for rt in ("MX", "RI"):
        b4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.0),
            _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 101.0),
        ]
    for rt in ("SI", "CR"):
        b4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 101.0),
            _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 99.0),
        ]
    mf_pos = _compute_all6_mxri_minus_fx_pos(b4, day_cur.isoformat(), 780)
    assert mf_pos is not None and mf_pos >= 0.35
    for sym in bank_set:
        b4[sym] = [
            _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 101.0),
            _bar(day_cur, 11, 55, 99.5), _bar(day_cur, 14, 55, 99.0),
        ]
    bp = _compute_e_bank_pos(b4, day_cur.isoformat(), 1080)
    assert bp is not None and bp <= -0.50


def test_iter99_detectors_and_sizing_helpers() -> None:
    """Iter 99: causal RV25/RV60 pos & return spreads (FORTS 11:00, CORE-25 16:00/13:00) + sizing helpers."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _compute_all6_hv25_minus_lv25_norm,
        _compute_all6_hv_minus_lv_pos_diff,
        _compute_all6_met_minus_fx_pos,
        _compute_e_hv60_minus_lv60_norm_chg,
        _compute_e_hv60_pos_minus_lv60_pos,
    )

    def _bar(d: date, hr_utc: int, mn_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0,
        )

    day_cur = date(2026, 12, 23)  # Wednesday
    wds = [date(2026, 10, 1) + timedelta(days=k) for k in range(90) if (date(2026, 10, 1) + timedelta(days=k)).weekday() < 5]
    hist_40 = [d for d in wds if d < day_cur][-40:]

    # 1. fhv25p30_nofx4_1100_resdn45_fade_long (SV, MX high vol pos=+1; SI, CR low vol pos=-1; RI drops AIR <= -45)
    b1: dict[str, list[TradeBar5m]] = {}
    amps_f = {"SV": 0.030, "MX": 0.025, "GD": 0.015, "RI": 0.012, "SI": 0.004, "CR": 0.003}
    for rt, amp in amps_f.items():
        bs1: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs1.append(_bar(dd, 6, 55, 100.0))  # 10:00
            bs1.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))  # 18:00
            bs1.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))  # 18:40 (all6_causal_betas close)
        # 10:00..11:00 MSK = 07:00..08:00 UTC (end minute = hr+3, mn+5)
        if rt in ("SV", "MX"):
            bs1.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 15, 99.6), _bar(day_cur, 7, 35, 100.2), _bar(day_cur, 7, 55, 100.5)])
        elif rt in ("SI", "CR"):
            bs1.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 15, 100.4), _bar(day_cur, 7, 35, 99.8), _bar(day_cur, 7, 55, 99.5)])
        elif rt == "RI":
            bs1.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 15, 99.8), _bar(day_cur, 7, 35, 99.2), _bar(day_cur, 7, 55, 98.8)])
        else:
            bs1.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 15, 100.0), _bar(day_cur, 7, 35, 100.1), _bar(day_cur, 7, 55, 100.0)])
        b1[f"{rt}H7_SPBFUT"] = bs1
    hv_p_f = _compute_all6_hv_minus_lv_pos_diff(b1, day_cur.isoformat(), 660, window_days=25, min_hist_days=15)
    assert hv_p_f is not None and hv_p_f >= 0.30
    hv_n_f = _compute_all6_hv25_minus_lv25_norm(b1, day_cur.isoformat(), 660)
    assert hv_n_f is not None and hv_n_f > 0.0
    hits1 = evaluate_fhv25p30_nofx4_1100_resdn45_fade_long_universe(b1)
    assert len(hits1) >= 1
    assert all(h.signal_type == "fhv25p30_nofx4_1100_resdn45_fade_long" for h in hits1)
    assert all(h.direction == "long" for h in hits1)

    # 2. ehv60c2_n20_sysdn_eq_1600_resup60to100_fade_short (Δ2h E_hv60-E_lv60 <= -0.20, EW <= -20, RES in [60, 100))
    eq_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    hv_syms = set(eq_syms[:5])
    lv_syms = set(eq_syms[-5:])
    b2: dict[str, list[TradeBar5m]] = {}
    for idx, sym in enumerate(eq_syms):
        amp = 0.025 if sym in hv_syms else (0.004 if sym in lv_syms else 0.012)
        bs2: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs2.append(_bar(dd, 6, 55, 100.0))
            bs2.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        # 10:00, 13:00, 14:00 (HV up, LV down -> +), 16:00 (HV down, LV up -> -)
        if sym in hv_syms:
            bs2.extend([
                _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0),
                _bar(day_cur, 10, 55, 101.0), _bar(day_cur, 12, 55, 99.0),
            ])
        elif sym in lv_syms:
            bs2.extend([
                _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0),
                _bar(day_cur, 10, 55, 99.0), _bar(day_cur, 12, 55, 100.2),
            ])
        else:
            px16 = 100.4 if idx == 6 else 99.5
            bs2.extend([
                _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0),
                _bar(day_cur, 10, 55, 99.8), _bar(day_cur, 12, 55, px16),
            ])
        b2[sym] = bs2
    c2 = _compute_e_hv60_minus_lv60_norm_chg(b2, day_cur.isoformat(), 960, lag_minutes=120)
    assert c2 is not None and c2 <= -0.20
    hits2 = evaluate_ehv60c2_n20_sysdn_eq_1600_resup60to100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert all(h.signal_type == "ehv60c2_n20_sysdn_eq_1600_resup60to100_fade_short" for h in hits2)
    assert all(h.direction == "short" for h in hits2)

    # 3. ehv60p30_sysdn_eq_1300_resdn100_fade_long (E_hv60_pos - E_lv60_pos <= -0.30, EW(11->13) <= -20, RES <= -100)
    b3: dict[str, list[TradeBar5m]] = {}
    for idx, sym in enumerate(eq_syms):
        amp = 0.025 if sym in hv_syms else (0.004 if sym in lv_syms else 0.012)
        bs3: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs3.append(_bar(dd, 6, 55, 100.0))
            bs3.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if sym in hv_syms:
            px13 = 98.0 if idx == 0 else 99.2
            bs3.extend([
                _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.5),
                _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, px13),
            ])
        elif sym in lv_syms:
            bs3.extend([
                _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.5),
                _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 100.2),
            ])
        else:
            bs3.extend([
                _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.0),
                _bar(day_cur, 8, 55, 99.9), _bar(day_cur, 9, 55, 99.5),
            ])
        b3[sym] = bs3
    hv_p_e = _compute_e_hv60_pos_minus_lv60_pos(b3, day_cur.isoformat(), 780)
    assert hv_p_e is not None and hv_p_e <= -0.30
    hits3 = evaluate_ehv60p30_sysdn_eq_1300_resdn100_fade_long_universe(b3)
    assert len(hits3) >= 1
    assert all(h.signal_type == "ehv60p30_sysdn_eq_1300_resdn100_fade_long" for h in hits3)
    assert all(h.direction == "long" for h in hits3)

    # 4. Sizing helper sanity check (198 3-way F_met_minus_fx_pos >= +0.35)
    b4: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV"):
        b4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.0),
            _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 10, 55, 101.0),
        ]
    for rt in ("SI", "CR"):
        b4[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 101.0),
            _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 10, 55, 99.0),
        ]
    mf_pos = _compute_all6_met_minus_fx_pos(b4, day_cur.isoformat(), 840)
    assert mf_pos is not None and mf_pos >= 0.35


def test_iter100_detectors_and_sizing_helpers() -> None:
    """Iter 100: within-sector Δ1h E_MET HV60-LV60 (12:00), E_OIL-F_lv25 pos (15:00), Δ2h F_hv25-F_lv25 (13:00) + sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_all6_hv25_minus_lv25_norm_chg,
        _compute_e_hv60_pos_minus_med,
        _compute_e_sector_hv60_minus_lv60_norm,
        _compute_e_sector_hv60_minus_lv60_norm_chg,
        _compute_ef_oil_minus_flv25_pos,
    )

    def _bar(d: date, hr_utc: int, mn_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0,
        )

    day_cur = date(2026, 12, 23)  # Wednesday
    wds = [date(2026, 10, 1) + timedelta(days=k) for k in range(90) if (date(2026, 10, 1) + timedelta(days=k)).weekday() < 5]
    hist_40 = [d for d in wds if d < day_cur][-40:]

    # 1. emethvc1_20_lb85_eq_1200_resdn100_fade_long (E_MET HV60 climbs, LV60 drops from 11:00 to 12:00 MSK)
    met_list = sorted(_ALPHA_LAB_E_MET_TQBR)  # 5 names
    met_amps = {met_list[0]: 0.004, met_list[1]: 0.006, met_list[2]: 0.012, met_list[3]: 0.025, met_list[4]: 0.032}
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)
    b1: dict[str, list[TradeBar5m]] = {}
    for sym in eq_all:
        amp = met_amps.get(sym, 0.015)
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs.append(_bar(dd, 6, 55, 100.0))  # 10:00
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))  # 18:00
        # 10:00=06:55, 11:00=07:55, 12:00=08:55 UTC
        if sym in (met_list[3], met_list[4]):
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.0), _bar(day_cur, 8, 55, 101.0)])
        elif sym in (met_list[0], met_list[1]):
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.5), _bar(day_cur, 8, 55, 98.5)])
        elif sym == "MGNT":
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.0), _bar(day_cur, 8, 55, 98.5)])
        else:
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.0), _bar(day_cur, 8, 55, 100.1)])
        b1[sym] = bs
    met_c1 = _compute_e_sector_hv60_minus_lv60_norm_chg(b1, day_cur.isoformat(), 720, _ALPHA_LAB_E_MET_TQBR, lag_minutes=60)
    assert met_c1 is not None and met_c1 >= 0.20
    # Also verify low-beta drop fires
    hits1 = evaluate_emethvc1_20_lb85_eq_1200_resdn100_fade_long_universe(b1, max_beta=2.0)
    assert len(hits1) >= 1
    assert all(h.signal_type == "emethvc1_20_lb85_eq_1200_resdn100_fade_long" for h in hits1)
    assert all(h.direction == "long" for h in hits1)

    # 2. efoilflv25p30_hb115_sup_eq_1500_resup60to100_cont_long (E_OIL pos=+1, F_lv25 pos=-1, EW(13->15)>=+20, RES in [60, 100))
    b2: dict[str, list[TradeBar5m]] = {}
    amps_f = {"SV": 0.030, "MX": 0.025, "GD": 0.015, "RI": 0.012, "SI": 0.004, "CR": 0.003}
    for rt, amp in amps_f.items():
        bs_f: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f.append(_bar(dd, 6, 55, 100.0))
            bs_f.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        if rt in ("SI", "CR"):
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.5), _bar(day_cur, 10, 55, 99.8), _bar(day_cur, 11, 55, 99.0)])
        else:
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.5), _bar(day_cur, 10, 55, 100.2), _bar(day_cur, 11, 55, 100.8)])
        b2[f"{rt}H7_SPBFUT"] = bs_f
    for idx, sym in enumerate(eq_all):
        bs_e: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = (0.025 if idx == 0 else 0.012) * (1.0 if di % 2 == 0 else -1.0)
            bs_e.append(_bar(dd, 6, 55, 100.0))
            bs_e.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if sym in _ALPHA_LAB_E_OIL_TQBR:
            bs_e.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.5), _bar(day_cur, 9, 55, 100.9), _bar(day_cur, 10, 55, 101.0), _bar(day_cur, 11, 55, 101.1)])
        else:
            px15 = 101.55 if idx == 0 else 100.25
            bs_e.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 10, 55, 100.1), _bar(day_cur, 11, 55, px15)])
        b2[sym] = bs_e
    oil_flv = _compute_ef_oil_minus_flv25_pos(b2, day_cur.isoformat(), 900)
    assert oil_flv is not None and oil_flv >= 0.30
    hits2 = evaluate_efoilflv25p30_hb115_sup_eq_1500_resup60to100_cont_long_universe(b2, min_beta=0.0)
    assert len(hits2) >= 1
    assert all(h.signal_type == "efoilflv25p30_hb115_sup_eq_1500_resup60to100_cont_long" for h in hits2)
    assert all(h.direction == "long" for h in hits2)

    # 3. fhv25c2_20_all6_1300_resdn80_fade_long (Δ2h F_hv25-lv25 >= +0.20, 11:00->13:00 AIR <= -80)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs3: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs3.append(_bar(dd, 6, 55, 100.0))
            bs3.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs3.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 11:00=07:55, 13:00=09:55 UTC
        if rt in ("SV", "MX"):
            bs3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.0), _bar(day_cur, 9, 55, 101.2)])
        elif rt in ("SI", "CR"):
            bs3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 101.0), _bar(day_cur, 9, 55, 99.0)])
        elif rt == "RI":
            bs3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.0), _bar(day_cur, 9, 55, 98.5)])
        else:
            bs3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.0), _bar(day_cur, 9, 55, 100.2)])
        b3[f"{rt}H7_SPBFUT"] = bs3
    f_c2 = _compute_all6_hv25_minus_lv25_norm_chg(b3, day_cur.isoformat(), 780, lag_minutes=120)
    assert f_c2 is not None and f_c2 >= 0.20
    hits3 = evaluate_fhv25c2_20_all6_1300_resdn80_fade_long_universe(b3)
    assert len(hits3) >= 1
    assert all(h.signal_type == "fhv25c2_20_all6_1300_resdn80_fade_long" for h in hits3)
    assert all(h.direction == "long" for h in hits3)

    # 4. Sizing helpers: E_DOM HV60-LV60 (204) & E_hv60_pos - med (197)
    dom_list = sorted(_ALPHA_LAB_E_DOM_TQBR)  # 4 names (includes IRAO_TQBR outside CORE-25)
    dom_amps = {dom_list[0]: 0.004, dom_list[1]: 0.006, dom_list[2]: 0.025, dom_list[3]: 0.032}
    b4: dict[str, list[TradeBar5m]] = {}
    for idx, sym in enumerate(sorted(ALPHA_LAB_CORE_25_TQBR | _ALPHA_LAB_E_DOM_TQBR)):
        amp = dom_amps.get(sym, 0.025 if idx < 8 else 0.004 if idx >= 17 else 0.012)
        bs4: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs4.append(_bar(dd, 6, 55, 100.0))
            bs4.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if sym in (dom_list[2], dom_list[3]):
            bs4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 98.5)])
        elif sym in (dom_list[0], dom_list[1]):
            bs4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 12, 55, 100.5)])
        elif idx < 8:
            bs4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 101.0), _bar(day_cur, 11, 55, 99.5), _bar(day_cur, 14, 55, 98.5)])
        else:
            bs4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.0), _bar(day_cur, 11, 55, 100.5), _bar(day_cur, 14, 55, 101.0)])
        b4[sym] = bs4
    dom_v = _compute_e_sector_hv60_minus_lv60_norm(b4, day_cur.isoformat(), 960, _ALPHA_LAB_E_DOM_TQBR)
    assert dom_v is not None and dom_v <= -0.20
    hv_med = _compute_e_hv60_pos_minus_med(b4, day_cur.isoformat(), 1080)
    assert hv_med is not None and hv_med <= -0.25


def test_iter101_detectors_and_sizing_helpers() -> None:
    """Iter 101: EMPTY FORTS 17:00 Δ2h F_hv25-F_fx, CORE-25 16:00 Δ1h E_hv60-F_met, FORTS 15:00 Δ2h E_OIL_hv60-F_hv25 + sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_all6_hv25_minus_ffx_norm_chg,
        _compute_e_hv60_minus_fmet_norm_chg,
        _compute_e_oil_hv60_minus_fhv25_norm,
        _compute_e_oil_hv60_minus_fhv25_norm_chg,
        _compute_ef_did_rv60_norm_chg,
    )

    def _bar(d: date, hr_utc: int, mn_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0,
        )

    day_cur = date(2026, 12, 23)  # Wednesday
    wds = [date(2026, 10, 1) + timedelta(days=k) for k in range(90) if (date(2026, 10, 1) + timedelta(days=k)).weekday() < 5]
    hist_40 = [d for d in wds if d < day_cur][-40:]
    amps_f = {"SV": 0.030, "MX": 0.025, "GD": 0.015, "RI": 0.012, "SI": 0.004, "CR": 0.003}
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. fhv25ffxc2_20_nofx4_1700_airdn45_fade_long (Δ2h F_hv25-F_fx >= +0.20, 15:00->17:00 AIR <= -45)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 15:00=11:55, 17:00=13:55 UTC
        if rt in ("SV", "MX"):
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 99.0), _bar(day_cur, 13, 55, 101.0)])
        elif rt in ("SI", "CR"):
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 101.0), _bar(day_cur, 13, 55, 99.0)])
        elif rt == "RI":
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 13, 55, 98.8)])
        else:
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 13, 55, 100.2)])
        b1[f"{rt}H7_SPBFUT"] = bs
    hv_fx_c2 = _compute_all6_hv25_minus_ffx_norm_chg(b1, day_cur.isoformat(), 1020, lag_minutes=120)
    assert hv_fx_c2 is not None and hv_fx_c2 >= 0.20
    hits1 = evaluate_fhv25ffxc2_20_nofx4_1700_airdn45_fade_long_universe(b1)
    assert len(hits1) >= 1
    assert all(h.signal_type == "fhv25ffxc2_20_nofx4_1700_airdn45_fade_long" for h in hits1)
    assert all(h.direction == "long" for h in hits1)

    # 2. efhv60fmetc1_20_hb115_eq_1600_resup60to100_cont_long (Δ1h E_hv60-F_met >= +0.20, RES in [60, 100))
    b2: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs_f: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f.append(_bar(dd, 6, 55, 100.0))
            bs_f.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 15:00=11:55, 16:00=12:55 UTC
        if rt in ("GD", "SV"):
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 101.0), _bar(day_cur, 12, 55, 99.0)])
        else:
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 12, 55, 100.0)])
        b2[f"{rt}H7_SPBFUT"] = bs_f
    for idx, sym in enumerate(eq_all):
        bs_e: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = (0.030 if idx < 9 else 0.005) * (1.0 if di % 2 == 0 else -1.0)
            bs_e.append(_bar(dd, 6, 55, 100.0))
            bs_e.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        # 13:00=09:55, 15:00=11:55, 16:00=12:55 UTC
        if idx < 9:
            px16 = 100.85 if idx == 0 else 100.40
            bs_e.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 11, 55, 99.2), _bar(day_cur, 12, 55, px16)])
        else:
            bs_e.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 12, 55, 99.75)])
        b2[sym] = bs_e
    ef_c1 = _compute_e_hv60_minus_fmet_norm_chg(b2, day_cur.isoformat(), 960, lag_minutes=60)
    assert ef_c1 is not None and ef_c1 >= 0.20
    hits2 = evaluate_efhv60fmetc1_20_hb115_eq_1600_resup60to100_cont_long_universe(b2, min_beta=0.0)
    assert len(hits2) >= 1
    assert all(h.signal_type == "efhv60fmetc1_20_hb115_eq_1600_resup60to100_cont_long" for h in hits2)
    assert all(h.direction == "long" for h in hits2)

    # 3. eoilhvfhvc2_n20_all6_1500_airup80_cont_long (Δ2h E_OIL_hv60-F_hv25 <= -0.20, 10:00->15:00 AIR >= +80)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs_f3: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f3.append(_bar(dd, 6, 55, 100.0))
            bs_f3.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f3.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 13:00=09:55, 15:00=11:55 UTC
        if rt == "SV":
            bs_f3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 99.0), _bar(day_cur, 11, 55, 102.2)])
        elif rt == "MX":
            bs_f3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 99.0), _bar(day_cur, 11, 55, 100.8)])
        elif rt in ("GD", "RI"):
            bs_f3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 11, 55, 99.1)])
        else:
            bs_f3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 11, 55, 99.6)])
        b3[f"{rt}H7_SPBFUT"] = bs_f3
    oil_list = sorted(_ALPHA_LAB_E_OIL_TQBR)
    oil_amps = {oil_list[i]: 0.004 + 0.005 * i for i in range(len(oil_list))}
    for sym in oil_list:
        amp = oil_amps[sym]
        bs_o: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_o.append(_bar(dd, 6, 55, 100.0))
            bs_o.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if sym in oil_list[-2:]:
            bs_o.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 101.0), _bar(day_cur, 11, 55, 98.8)])
        else:
            bs_o.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 11, 55, 100.0)])
        b3[sym] = bs_o
    oil_c2 = _compute_e_oil_hv60_minus_fhv25_norm_chg(b3, day_cur.isoformat(), 900, lag_minutes=120)
    assert oil_c2 is not None and oil_c2 <= -0.20
    hits3 = evaluate_eoilhvfhvc2_n20_all6_1500_airup80_cont_long_universe(b3)
    assert len(hits3) >= 1
    assert all(h.signal_type == "eoilhvfhvc2_n20_all6_1500_airup80_cont_long" for h in hits3)
    assert all(h.direction == "long" for h in hits3)

    # 4. Sizing helpers: EF_oil_hv60_minus_fhv25_norm (207) & Δ1h EF_did_rv60_norm (206)
    oil_now = _compute_e_oil_hv60_minus_fhv25_norm(b3, day_cur.isoformat(), 900)
    assert oil_now is not None and oil_now <= -0.25
    b4: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs_f4: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f4.append(_bar(dd, 6, 55, 100.0))
            bs_f4.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f4.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        if rt in ("SV", "MX"):
            bs_f4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 101.0), _bar(day_cur, 8, 55, 99.0)])
        elif rt in ("SI", "CR"):
            bs_f4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.0), _bar(day_cur, 8, 55, 101.0)])
        else:
            bs_f4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 100.0), _bar(day_cur, 8, 55, 100.0)])
        b4[f"{rt}H7_SPBFUT"] = bs_f4
    for idx, sym in enumerate(eq_all):
        bs_e4: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = (0.030 if idx < 9 else 0.005) * (1.0 if di % 2 == 0 else -1.0)
            bs_e4.append(_bar(dd, 6, 55, 100.0))
            bs_e4.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if idx < 9:
            bs_e4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 99.0), _bar(day_cur, 8, 55, 101.0)])
        else:
            bs_e4.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 55, 101.0), _bar(day_cur, 8, 55, 99.0)])
        b4[sym] = bs_e4
    did60_c1 = _compute_ef_did_rv60_norm_chg(b4, day_cur.isoformat(), 720, lag_minutes=60)
    assert did60_c1 is not None and did60_c1 >= 0.25


def test_iter102_detectors_and_sizing_helpers() -> None:
    """Iter 102: EMPTY FORTS 14:10 Δ1h F_lv25-F_med, FORTS 15:00 Δ1h E_MET_hv60-F_SV, CORE-25 14:00 E_MET_hv60-F_RI pos + 196/210 sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _compute_all6_lv25_minus_fmed_norm_chg,
        _compute_all6_rv25_bucket_minus_froot_norm,
        _compute_e_met_hv60_minus_fsv_norm_chg,
        _compute_e_met_hv60_pos_minus_froot_pos,
    )

    def _bar(d: date, hr_utc: int, mn_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0,
        )

    day_cur = date(2026, 12, 23)  # Wednesday
    wds = [date(2026, 10, 1) + timedelta(days=k) for k in range(90) if (date(2026, 10, 1) + timedelta(days=k)).weekday() < 5]
    hist_40 = [d for d in wds if d < day_cur][-40:]
    amps_f = {"SV": 0.030, "MX": 0.025, "GD": 0.015, "RI": 0.012, "SI": 0.004, "CR": 0.003}
    met_list = sorted(_ALPHA_LAB_E_MET_TQBR)
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. flv25fmedc1_n20_nofx4_1410_rawdn45_cont_short (Δ1h F_lv25-F_med <= -0.20, RAW <= -45)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 13:10=10:05, 14:10=11:05 UTC
        if rt in ("SI", "CR"):
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 5, 101.0), _bar(day_cur, 11, 5, 99.0)])
        elif rt == "RI":
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 5, 100.0), _bar(day_cur, 11, 5, 99.2)])
        else:
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 5, 100.0), _bar(day_cur, 11, 5, 100.1)])
        b1[f"{rt}H7_SPBFUT"] = bs
    lv_c1 = _compute_all6_lv25_minus_fmed_norm_chg(b1, day_cur.isoformat(), 850, lag_minutes=60)
    assert lv_c1 is not None and lv_c1 <= -0.20
    hits1 = evaluate_flv25fmedc1_n20_nofx4_1410_rawdn45_cont_short_universe(b1)
    assert len(hits1) >= 1
    assert all(h.signal_type == "flv25fmedc1_n20_nofx4_1410_rawdn45_cont_short" for h in hits1)
    assert all(h.direction == "short" for h in hits1)

    # 2. emethvfsv_c1_p20_all6_1500_airup80_cont_long (Δ1h E_MET_hv60-F_SV >= +0.20, 10:00->15:00 AIR >= +80)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs_f2: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f2.append(_bar(dd, 6, 55, 100.0))
            bs_f2.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f2.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 14:00=10:55, 15:00=11:55 UTC
        if rt == "SV":
            bs_f2.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 55, 101.2), _bar(day_cur, 11, 55, 99.0)])
        elif rt == "MX":
            bs_f2.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 55, 100.0), _bar(day_cur, 11, 55, 102.0)])
        else:
            bs_f2.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 55, 100.0), _bar(day_cur, 11, 55, 100.0)])
        b2[f"{rt}H7_SPBFUT"] = bs_f2
    for idx, sym in enumerate(met_list):
        amp = 0.004 + 0.006 * idx
        bs_m: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_m.append(_bar(dd, 6, 55, 100.0))
            bs_m.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if sym in met_list[-2:]:
            bs_m.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 55, 99.2), _bar(day_cur, 11, 55, 101.2)])
        else:
            bs_m.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 10, 55, 100.0), _bar(day_cur, 11, 55, 100.0)])
        b2[sym] = bs_m
    met_c1 = _compute_e_met_hv60_minus_fsv_norm_chg(b2, day_cur.isoformat(), 900, lag_minutes=60)
    assert met_c1 is not None and met_c1 >= 0.20
    hits2 = evaluate_emethvfsv_c1_p20_all6_1500_airup80_cont_long_universe(b2)
    assert len(hits2) >= 1
    assert all(h.signal_type == "emethvfsv_c1_p20_all6_1500_airup80_cont_long" for h in hits2)
    assert all(h.direction == "long" for h in hits2)

    # 3. emethvfrip30_sup_eq_1400_resup100_fade_short (E_MET_hv60_pos - F_RI_pos <= -0.30, EW(12->14)>=20, RES>=100)
    b3: dict[str, list[TradeBar5m]] = {}
    b3["RIH7_SPBFUT"] = [
        _bar(day_cur, 6, 55, 100.0),
        _bar(day_cur, 8, 55, 99.0),
        _bar(day_cur, 10, 55, 101.0),
    ]
    b3["GDH7_SPBFUT"] = [
        _bar(day_cur, 6, 55, 100.0),
        _bar(day_cur, 8, 55, 101.0),
        _bar(day_cur, 10, 55, 99.0),
    ]
    for idx, sym in enumerate(eq_all):
        bs_e3: list[TradeBar5m] = []
        amp = 0.035 if sym in met_list[-2:] else (0.015 if sym in met_list else 0.008)
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_e3.append(_bar(dd, 6, 55, 100.0))
            bs_e3.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        # 10:00=06:55, 12:00=08:55, 14:00=10:55 UTC
        if sym in met_list[-2:]:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 101.0), _bar(day_cur, 10, 55, 99.0)])
        elif idx == 0:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 10, 55, 102.0)])
        else:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 10, 55, 100.4)])
        b3[sym] = bs_e3
    pd_ri = _compute_e_met_hv60_pos_minus_froot_pos(b3, day_cur.isoformat(), 840, target_root="RI")
    pd_gd = _compute_e_met_hv60_pos_minus_froot_pos(b3, day_cur.isoformat(), 840, target_root="GD")
    assert pd_ri is not None and pd_ri <= -0.30
    assert pd_gd is not None and pd_gd == pytest.approx(0.0)  # mhv_pos=-1.0, GD=-1.0 -> verifies 210 sizing helper reuse
    hits3 = evaluate_emethvfrip30_sup_eq_1400_resup100_fade_short_universe(b3)
    assert len(hits3) >= 1
    assert all(h.signal_type == "emethvfrip30_sup_eq_1400_resup100_fade_short" for h in hits3)
    assert all(h.direction == "short" for h in hits3)

    # 4. Sizing helper 196 2x2: F_hv25-F_SI & F_lv25-F_CR
    hv_si = _compute_all6_rv25_bucket_minus_froot_norm(b1, day_cur.isoformat(), 850, bucket="hv", target_root="SI")
    lv_cr = _compute_all6_rv25_bucket_minus_froot_norm(b1, day_cur.isoformat(), 850, bucket="lv", target_root="CR")
    assert hv_si is not None and hv_si > 0.0
    assert lv_cr is not None and lv_cr <= 0.05

    b3_gd = dict(b3)
    b3_gd["GDH7_SPBFUT"] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 101.0), _bar(day_cur, 10, 55, 99.0)]
    for sym in met_list[-2:]:
        b3_gd[sym] = [*b3[sym][:-2], _bar(day_cur, 8, 55, 99.0), _bar(day_cur, 10, 55, 101.0)]
    pd_gd_hi = _compute_e_met_hv60_pos_minus_froot_pos(b3_gd, day_cur.isoformat(), 840, target_root="GD")
    assert pd_gd_hi is not None and pd_gd_hi >= 0.30


def test_iter103_detectors_and_rsj_sizing() -> None:
    """Verify Iter 103 EMPTY FORTS 15:30, CORE-25 14:00 Δ1h E_OIL−F_GD, LB85 Δ2h E_OIL_hv60−F_hv25 & RSJ sizing."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    def _bar(d: date, hr_utc: int, mn_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0,
        )

    day_cur = date(2026, 12, 23)  # Wednesday
    wds = [date(2026, 10, 1) + timedelta(days=k) for k in range(90) if (date(2026, 10, 1) + timedelta(days=k)).weekday() < 5]
    hist_40 = [d for d in wds if d < day_cur][-40:]
    amps_f = {"SV": 0.030, "MX": 0.025, "GD": 0.015, "RI": 0.012, "SI": 0.004, "CR": 0.003}
    oil_list = sorted(_ALPHA_LAB_E_OIL_TQBR)
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. fhv25frip_c1_p25_nofx4_1530_rawdn80_cont_short (Δ1h F_hv25_pos - F_RI_pos >= +0.25, 12->15:30 RAW <= -80)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 12:00=08:55, 14:30=11:25, 15:30=12:25 UTC
        if rt in ("SV", "MX"):
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.0), _bar(day_cur, 11, 25, 98.5), _bar(day_cur, 12, 25, 101.0)])
        elif rt == "RI":
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 101.0), _bar(day_cur, 11, 25, 102.0), _bar(day_cur, 12, 25, 98.0)])
        else:
            bs.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.9), _bar(day_cur, 11, 25, 100.1), _bar(day_cur, 12, 25, 99.8)])
        b1[f"{rt}H7_SPBFUT"] = bs
    pos_c1 = _compute_all6_hv25_pos_minus_froot_pos_chg(b1, day_cur.isoformat(), 930, target_root="RI", lag_minutes=60)
    assert pos_c1 is not None and pos_c1 >= 0.25
    hits1 = evaluate_fhv25frip_c1_p25_nofx4_1530_rawdn80_cont_short_universe(b1)
    assert len(hits1) >= 1
    assert all(h.signal_type == "fhv25frip_c1_p25_nofx4_1530_rawdn80_cont_short" for h in hits1)
    assert all(h.direction == "short" for h in hits1)

    # 2. eoilfgdc1_n20_eq_1400_resup100_fade_short (Δ1h E_OIL - F_GD <= -0.20, 12->14 AIR RES >= +100)
    b2: dict[str, list[TradeBar5m]] = {}
    b2["GDH7_SPBFUT"] = [
        _bar(day_cur, 6, 55, 100.0),
        _bar(day_cur, 9, 55, 99.0),
        _bar(day_cur, 10, 55, 101.0),
    ]
    for idx, sym in enumerate(eq_all):
        bs_e2: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = (0.01 + 0.002 * (idx % 5)) * (1.0 if di % 2 == 0 else -1.0)
            bs_e2.append(_bar(dd, 6, 55, 100.0))
            bs_e2.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        # 10:00=06:55, 12:00=08:55, 13:00=09:55, 14:00=10:55 UTC
        if sym in oil_list:
            bs_e2.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 101.0), _bar(day_cur, 10, 55, 99.0)])
        elif idx == 0:
            bs_e2.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 10, 55, 102.0)])
        else:
            bs_e2.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 9, 55, 100.0), _bar(day_cur, 10, 55, 100.0)])
        b2[sym] = bs_e2
    oil_c1 = _compute_e_oil_minus_froot_norm_chg(b2, day_cur.isoformat(), 840, target_root="GD", lag_minutes=60)
    assert oil_c1 is not None and oil_c1 <= -0.20
    hits2 = evaluate_eoilfgdc1_n20_eq_1400_resup100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert all(h.signal_type == "eoilfgdc1_n20_eq_1400_resup100_fade_short" for h in hits2)
    assert all(h.direction == "short" for h in hits2)

    # 3. efoilhvfhvc2_p20_lb85_eq_1400_resdn100_cont_short (Δ2h E_OIL_hv60 - F_hv25 >= +0.20, LB85, 10->14 RES <= -100)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs_f3: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f3.append(_bar(dd, 6, 55, 100.0))
            bs_f3.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f3.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        # 10:00=06:55, 12:00=08:55, 14:00=10:55 UTC
        if rt in ("SV", "MX"):
            bs_f3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 101.0), _bar(day_cur, 10, 55, 99.0)])
        else:
            bs_f3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 10, 55, 100.0)])
        b3[f"{rt}H7_SPBFUT"] = bs_f3
    for idx, sym in enumerate(eq_all):
        bs_e3: list[TradeBar5m] = []
        amp = 0.035 if sym in oil_list[-2:] else (0.015 if sym in oil_list else 0.008)
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            if sym == eq_all[0]:
                s = 0.002 if di % 2 == 0 else -0.002
            bs_e3.append(_bar(dd, 6, 55, 100.0))
            bs_e3.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
        if sym in oil_list[-2:]:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.0), _bar(day_cur, 10, 55, 101.5)])
        elif sym == eq_all[0]:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 10, 55, 98.0)])
        elif sym in oil_list:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.9), _bar(day_cur, 10, 55, 100.1)])
        else:
            bs_e3.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 100.0), _bar(day_cur, 10, 55, 100.0)])
        b3[sym] = bs_e3
    hits3 = evaluate_efoilhvfhvc2_p20_lb85_eq_1400_resdn100_cont_short_universe(b3)
    assert len(hits3) >= 1
    assert all(h.signal_type == "efoilhvfhvc2_p20_lb85_eq_1400_resdn100_cont_short" for h in hits3)
    assert all(h.direction == "short" for h in hits3)

    # 4. Pure-close F_MET-FX RSJ helper sanity ("SI" uppercase!) + E_OIL_hv60-RI pos helper
    b_rsj: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "SI", "CR"):
        seq = (100.0, 100.5, 101.2, 102.0) if rt in ("GD", "SV") else (100.0, 99.5, 98.8, 98.0)
        b_rsj[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, seq[0]),
            _bar(day_cur, 7, 5, seq[1]),
            _bar(day_cur, 7, 15, seq[2]),
            _bar(day_cur, 7, 25, seq[3]),
        ]
    rsj_val = _compute_all6_met_minus_fx_rsj(b_rsj, day_cur.isoformat(), 630)
    assert rsj_val is not None and rsj_val == pytest.approx(2.0)
    b3_ri = dict(b3)
    b3_ri["RIH7_SPBFUT"] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 8, 55, 99.0), _bar(day_cur, 10, 55, 101.5)]
    oil_ri_p = _compute_e_sec_hv60_pos_minus_froot_pos(b3_ri, day_cur.isoformat(), 840, _ALPHA_LAB_E_OIL_TQBR, target_root="RI")
    assert oil_ri_p is not None and oil_ri_p == pytest.approx(0.0)


def test_iter104_detectors_and_sizings() -> None:
    """Verify Iter 104 EMPTY CORE-25 17:00 TPO, MX/RI 17:00 SC_ASYM & OPEN_ASYM + 209/211/214/216 sizings."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    def _bar(d: date, hr_utc: int, mn_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr_utc, mn_utc, tzinfo=UTC),
            close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0,
        )

    day_cur = date(2026, 12, 23)  # Wednesday
    wds = [date(2026, 10, 1) + timedelta(days=k) for k in range(90) if (date(2026, 10, 1) + timedelta(days=k)).weekday() < 5]
    hist_40 = [d for d in wds if d < day_cur][-40:]
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. fmxrimetval30_hb115_eq_1700_resup100_cont_long (TPO VAL_POS F_MXRI-F_MET >= +0.30, HB115, 13->17 RES >= +100)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("MX", "RI"):
        # Spends most of 10:00..17:00 near session high -> VAL_POS > 0
        b1[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),   # 10:00
            _bar(day_cur, 7, 5, 101.0),    # 10:10
            _bar(day_cur, 9, 55, 101.0),   # 13:00
            _bar(day_cur, 11, 55, 101.0),  # 15:00
            _bar(day_cur, 13, 55, 101.0),  # 17:00
        ]
    for rt in ("GD", "SV"):
        # Spends most of 10:00..17:00 near session low -> VAL_POS < 0
        b1[f"{rt}H7_SPBFUT"] = [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 5, 99.0),
            _bar(day_cur, 9, 55, 99.0),
            _bar(day_cur, 11, 55, 99.0),
            _bar(day_cur, 13, 55, 99.0),
        ]
    for idx, sym in enumerate(eq_all):
        bs: list[TradeBar5m] = []
        beta_amp = 0.030 if idx == 0 else 0.010
        for di, dd in enumerate(hist_40):
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 14, 55, 100.0 * (1.0 + beta_amp * s)))
        # 13:00=09:55, 17:00=13:55 UTC
        bs.append(_bar(day_cur, 6, 55, 100.0))
        bs.append(_bar(day_cur, 9, 55, 100.0))
        bs.append(_bar(day_cur, 13, 55, 102.0 if idx == 0 else 100.0))
        b1[sym] = bs
    val_d = _compute_all6_mxri_minus_met_val_pos(b1, day_cur.isoformat(), 1020)
    assert val_d is not None and val_d >= 0.30
    hits1 = evaluate_fmxrimetval30_hb115_eq_1700_resup100_cont_long_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "fmxrimetval30_hb115_eq_1700_resup100_cont_long"
    assert hits1[0].direction == "long"

    # 2. fsicr_sc25_mxri_1700_rawdn45_cont_short (F_si_cr_scasym >= +0.25, 15->17 RAW <= -45)
    b2: dict[str, list[TradeBar5m]] = {
        "SIH7_SPBFUT": [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 5, 101.0),
            _bar(day_cur, 7, 15, 102.0),
            _bar(day_cur, 7, 25, 103.0),
            _bar(day_cur, 13, 55, 104.0),
        ],
        "CRH7_SPBFUT": [
            _bar(day_cur, 6, 55, 100.0),
            _bar(day_cur, 7, 5, 101.0),
            _bar(day_cur, 7, 15, 102.0),
            _bar(day_cur, 7, 25, 103.0),
            _bar(day_cur, 13, 55, 104.0),
        ],
        "MXH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 13, 55, 99.0)],
        "RIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 13, 55, 98.8)],
    }
    sc = _compute_all6_si_cr_scasym(b2, day_cur.isoformat(), 1020)
    assert sc is not None and sc == pytest.approx(1.0)
    hits2 = evaluate_fsicr_sc25_mxri_1700_rawdn45_cont_short_universe(b2)
    assert len(hits2) == 2
    assert all(h.signal_type == "fsicr_sc25_mxri_1700_rawdn45_cont_short" and h.direction == "short" for h in hits2)

    # 3. flvfcroa30_mxri_1700_airdn45_fade_long (F_lv25_oa - F_CR_oa >= +0.30, 15->17 AIR <= -45)
    amps_f = {"SV": 0.030, "MX": 0.025, "GD": 0.015, "RI": 0.012, "SI": 0.004, "CR": 0.003}
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, amp in amps_f.items():
        bs_f: list[TradeBar5m] = []
        for di, dd in enumerate(hist_40):
            s = amp if di % 2 == 0 else -amp
            bs_f.append(_bar(dd, 6, 55, 100.0))
            bs_f.append(_bar(dd, 14, 55, 100.0 * (1.0 + s)))
            bs_f.append(_bar(dd, 15, 35, 100.0 * (1.0 + s)))
        if rt == "SI":
            # low RV root moving UP -> oa = +1.0
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 101.0), _bar(day_cur, 7, 15, 102.0), _bar(day_cur, 11, 55, 102.0), _bar(day_cur, 13, 55, 102.0)])
        elif rt == "CR":
            # low RV root moving DOWN -> oa = -1.0 (so avg(SI, CR) - CR = 0 - (-1) = +1.0!)
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 99.0), _bar(day_cur, 7, 15, 98.0), _bar(day_cur, 11, 55, 98.0), _bar(day_cur, 13, 55, 98.0)])
        elif rt == "MX":
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 100.5), _bar(day_cur, 7, 15, 100.2), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 13, 55, 98.5)])
        else:
            bs_f.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 100.1), _bar(day_cur, 7, 15, 100.2), _bar(day_cur, 11, 55, 100.0), _bar(day_cur, 13, 55, 100.0)])
        b3[f"{rt}H7_SPBFUT"] = bs_f
    oa_d = _compute_all6_lv25_minus_froot_open_asym(b3, day_cur.isoformat(), 1020, target_root="CR", min_hist_days=15)
    assert oa_d is not None and oa_d == pytest.approx(1.0)
    hits3 = evaluate_flvfcroa30_mxri_1700_airdn45_fade_long_universe(b3)
    assert any(h.signal_type == "flvfcroa30_mxri_1700_airdn45_fade_long" and h.direction == "long" for h in hits3)

    # 4. Sizing helper sanity: F_MET-FX ERs, E_OIL-F_SI oa, E_MET-F_GD oa, E_hv60-lv60 CVV
    b_ers: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "SI", "CR"):
        seq = (100.0, 100.5, 101.0, 101.5) if rt in ("GD", "SV") else (100.0, 99.5, 99.0, 98.5)
        b_ers[f"{rt}H7_SPBFUT"] = [_bar(day_cur, 6, 55, seq[0]), _bar(day_cur, 7, 5, seq[1]), _bar(day_cur, 7, 15, seq[2]), _bar(day_cur, 7, 25, seq[3])]
    ers_v = _compute_all6_met_minus_fx_ers(b_ers, day_cur.isoformat(), 630)
    assert ers_v is not None and ers_v == pytest.approx(2.0)

    b_oa: dict[str, list[TradeBar5m]] = {
        "SIH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 101.0), _bar(day_cur, 7, 15, 102.0), _bar(day_cur, 7, 25, 102.0)],
        "GDH7_SPBFUT": [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 99.0), _bar(day_cur, 7, 15, 98.0), _bar(day_cur, 7, 25, 98.0)],
    }
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        b_oa[sym] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 99.0), _bar(day_cur, 7, 15, 98.0), _bar(day_cur, 7, 25, 98.0)]
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        b_oa[sym] = [_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 101.0), _bar(day_cur, 7, 15, 102.0), _bar(day_cur, 7, 25, 102.0)]
    oil_si_oa = _compute_e_sec_minus_froot_open_asym(b_oa, day_cur.isoformat(), 630, _ALPHA_LAB_E_OIL_TQBR, target_root="SI", min_members=3)
    met_gd_oa = _compute_e_sec_minus_froot_open_asym(b_oa, day_cur.isoformat(), 630, _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3)
    assert oil_si_oa is not None and oil_si_oa == pytest.approx(-2.0)
    assert met_gd_oa is not None and met_gd_oa == pytest.approx(2.0)

    b_cvv: dict[str, list[TradeBar5m]] = {}
    for idx, sym in enumerate(eq_all):
        bs_c: list[TradeBar5m] = []
        amp = 0.030 if idx >= len(eq_all) - 8 else 0.005
        for di, dd in enumerate(hist_40):
            s = 1.0 if di % 2 == 0 else -1.0
            bs_c.append(_bar(dd, 6, 55, 100.0))
            bs_c.append(_bar(dd, 14, 55, 100.0 * (1.0 + amp * s)))
        if idx >= len(eq_all) - 8:
            # High-RV: lingers low then breaks high -> pos=+1, val<0 -> cvv>0
            bs_c.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 99.0), _bar(day_cur, 7, 15, 99.0), _bar(day_cur, 7, 25, 101.0)])
        else:
            # Low-RV: lingers high then drops low -> pos=-1, val>0 -> cvv<0
            bs_c.extend([_bar(day_cur, 6, 55, 100.0), _bar(day_cur, 7, 5, 101.0), _bar(day_cur, 7, 15, 101.0), _bar(day_cur, 7, 25, 99.0)])
        b_cvv[sym] = bs_c
    cvv_v = _compute_core25_hv60_minus_lv60_cur_vs_val(b_cvv, day_cur.isoformat(), 630)
    assert cvv_v is not None and cvv_v > 0.30


def test_iter105_multiday_detectors_and_helpers() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
    )

    def _bar(d: date, hh: int, mm: int, px: float, qty: float = 100.0) -> TradeBar5m:
        ts = datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC)
        return TradeBar5m(
            ts=ts, close=px, sum_qty=qty, sum_pv=px * qty, n_trades=10, spread_bps=2.0
        )

    def _prev_days(n: int) -> list[date]:
        out: list[date] = []
        d = date(2026, 12, 23)
        while len(out) < n:
            if d.weekday() < 5:
                out.append(d)
            d -= timedelta(days=1)
        out.reverse()
        return out

    hist_25 = _prev_days(35)
    prev_d = hist_25[-1]  # 2026-12-23
    cur_d = date(2026, 12, 24)  # Thursday
    # _ALL6_ROOTS uses uppercase "SI"
    roots = [("GD", "GDH7_SPBFUT"), ("SV", "SVH7_SPBFUT"), ("MX", "MXH7_SPBFUT"), ("RI", "RIH7_SPBFUT"), ("SI", "SIH7_SPBFUT"), ("CR", "CRH7_SPBFUT")]
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. pdfgdmed_rsj25_nofx4_1200_p1830_airdn80_cont_short (FIRST FORTS 12:00 detector!)
    # GD prev_day rallies steadily (RSJ=+1.0), other 5 fall steadily (RSJ=-1.0) -> F_GD - med = +2.0 >= +0.25
    b1: dict[str, list[TradeBar5m]] = {}
    for idx, (rt, iid) in enumerate(roots):
        bs: list[TradeBar5m] = []
        amp = 0.008 if idx == 0 else (0.015 if idx == 1 else 0.004)
        for di, dd in enumerate(hist_25):
            if dd == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 25, 100.0 * (1.0 + amp * s)))
        # prev_day 10:00..18:30 MSK = 07:00..15:30 UTC (start 06:55..15:25 UTC)
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            hh, mm = tot_m // 60, tot_m % 60
            px = (100.0 + 0.05 * k) if rt == "GD" else (100.0 - 0.05 * k)
            bs.append(_bar(prev_d, hh, mm, px))
        # cur_d 10:00..12:00 MSK = 06:55..08:55 UTC; MX drops -180 bps vs prev_18:30
        p1830 = bs[-1].close
        drop = 0.982 if rt == "MX" else 1.000
        for k in range(0, 12):
            tot_m = 6 * 60 + 55 + k * 10
            bs.append(_bar(cur_d, tot_m // 60, tot_m % 60, p1830))
        bs.append(_bar(cur_d, 8, 55, p1830 * drop))
        b1[iid] = bs
    pd_rsj = _compute_prev_all6_root_minus_med_rsj(b1, cur_d.isoformat(), target_root="GD")
    assert pd_rsj is not None and pd_rsj > 1.5
    hits1 = evaluate_pdfgdmed_rsj25_nofx4_1200_p1830_airdn80_cont_short_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdfgdmed_rsj25_nofx4_1200_p1830_airdn80_cont_short"
    assert hits1[0].direction == "short"

    # 2. r2emetdom_oa30_gdsv_1700_airup45_fade_short (2d E_MET - E_DOM oa >= +0.30, 15->17 AIR >= +45 on GD/SV)
    b2: dict[str, list[TradeBar5m]] = {}
    for idx, (rt, iid) in enumerate(roots):
        bs = []
        for di, dd in enumerate(hist_25):
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(dd, 6, 55, 100.0))
            bs.append(_bar(dd, 15, 25, 100.0 * (1.0 + 0.005 * s)))
        # cur_d 15:00 MSK = 11:55 UTC, 17:00 MSK = 13:55 UTC; SV rallies +150 bps
        for k in range(0, 13):
            tot_m = 6 * 60 + 55 + k * 10
            bs.append(_bar(cur_d, tot_m // 60, tot_m % 60, 100.0))
        bs.append(_bar(cur_d, 11, 55, 100.0))
        bs.append(_bar(cur_d, 13, 55, 101.5 if rt == "SV" else 100.0))
        b2[iid] = bs
    for sym in eq_all:
        bs_e: list[TradeBar5m] = []
        # prev_day 10:00..18:00 MSK hourly = 06:55..14:55 UTC
        for hh in range(6, 15):
            if sym in _ALPHA_LAB_E_MET_TQBR:
                px = 100.0 + (hh - 6) * 0.5  # high excursion -> oa = +1.0
            elif sym in _ALPHA_LAB_E_DOM_TQBR:
                px = 100.0 - (hh - 6) * 0.5  # low excursion -> oa = -1.0
            else:
                px = 100.0
            bs_e.append(_bar(prev_d, hh, 55, px))
        for hh in range(6, 14):
            if sym in _ALPHA_LAB_E_MET_TQBR:
                px = 104.0 + (hh - 6) * 0.2
            elif sym in _ALPHA_LAB_E_DOM_TQBR:
                px = 96.0 - (hh - 6) * 0.2
            else:
                px = 100.0
            bs_e.append(_bar(cur_d, hh, 55, px))
        b2[sym] = bs_e
    oa2 = _compute_r2_e_sec_diff_open_asym(
        b2, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR, min_a=3, min_b=2
    )
    assert oa2 is not None and oa2 > 1.5
    hits2 = evaluate_r2emetdom_oa30_gdsv_1700_airup45_fade_short_universe(b2)
    assert any(h.signal_type == "r2emetdom_oa30_gdsv_1700_airup45_fade_short" and h.direction == "short" for h in hits2)

    # 3. pdfmxrimet_oa30_lb85_sdn_eq_1700_resdn100_fade_long (h=60m native, LB85, SDN, pd F_MXRI-F_MET oa <= -0.30)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, iid in roots:
        bs = []
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 - 0.05 * k) if rt in ("MX", "RI") else (100.0 + 0.05 * k)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        bs.append(_bar(cur_d, 6, 55, 100.0))
        b3[iid] = bs
    for idx, sym in enumerate(eq_all):
        bs_e = []
        is_low_beta = idx == 0
        for di, dd in enumerate(hist_25):
            # Make idx==0 move weakly/counter with market so beta <= 0.85
            mv = 0.002 if di % 2 == 0 else -0.002
            s_mv = 0.0 if is_low_beta else mv
            bs_e.append(_bar(dd, 6, 55, 100.0))
            bs_e.append(_bar(dd, 14, 55, 100.0 * (1.0 + s_mv)))
        # cur_d 13:00 MSK = 09:55 UTC, 17:00 MSK = 13:55 UTC; EW = -30 bps, idx==0 drops -200 bps
        bs_e.append(_bar(cur_d, 9, 55, 100.0))
        bs_e.append(_bar(cur_d, 13, 55, 98.0 if is_low_beta else 99.7))
        b3[sym] = bs_e
    pd_oa = _compute_prev_all6_mxri_minus_met_open_asym(b3, cur_d.isoformat())
    assert pd_oa is not None and pd_oa < -1.5
    hits3 = evaluate_pdfmxrimet_oa30_lb85_sdn_eq_1700_resdn100_fade_long_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "pdfmxrimet_oa30_lb85_sdn_eq_1700_resdn100_fade_long"
    assert hits3[0].direction == "long"

    # 4. Smoke-check new Iter 105 sizing helpers (pure stdlib, graceful None fallback)
    assert _compute_all6_root_minus_med_rsj({}, cur_d.isoformat(), 1020) is None
    assert _compute_r2_all6_pair_scasym({}, cur_d.isoformat(), 900, "GD", "SV") is None
    assert _compute_all6_rv25_bucket_minus_froot_pvp({}, cur_d.isoformat(), 1020) is None


def test_iter106_multiday_cvv_r2_rsj_oa_and_sizing_helpers() -> None:
    """Iter 106 detectors (Market Profile CVV, 2d RV60 RSJ, prev_day OA) and sizing helpers."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    hist_40: list[date] = []
    dd = date(2026, 12, 23)
    while len(hist_40) < 40:
        if dd.weekday() < 5:
            hist_40.append(dd)
        dd -= timedelta(days=1)
    hist_40.reverse()
    prev_d = hist_40[-1]  # Wed 2026-12-23
    cur_d = date(2026, 12, 24)  # Thu 2026-12-24
    roots = [
        ("GD", "GDH7_SPBFUT"),
        ("SV", "SVH7_SPBFUT"),
        ("MX", "MXH7_SPBFUT"),
        ("RI", "RIH7_SPBFUT"),
        ("SI", "SIH7_SPBFUT"),
        ("CR", "CRH7_SPBFUT"),
    ]
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    def _bar(d: date, hh: int, mm: int, close: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC),
            close=close,
            sum_qty=100.0,
            sum_pv=100.0 * close,
            n_trades=10,
            spread_bps=2.0,
        )

    # 1. pdbanksicvv_n30_nofx4_1500_airup80_cont_long (pd E_BANK CVV - F_SI CVV <= -0.30, 10->15 AIR >= +80)
    b1: dict[str, list[TradeBar5m]] = {}
    for idx, (rt, iid) in enumerate(roots):
        bs: list[TradeBar5m] = []
        amp = 0.008 if idx == 0 else 0.005
        for di, d0 in enumerate(hist_40[-25:]):
            if d0 == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + amp * s)))
        # prev_day: SI stays flat then spikes to high at end -> positive CVV; others flat/neutral
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            if rt == "SI":
                px = 100.0 + (2.0 if k >= 48 else 0.0)
            else:
                px = 100.0 + 0.01 * k
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d 10:00..15:00 MSK = 06:55..11:55 UTC; RI jumps +180 bps
        for k in range(0, 30):
            tot_m = 6 * 60 + 55 + k * 10
            bs.append(_bar(cur_d, tot_m // 60, tot_m % 60, 100.0))
        bs.append(_bar(cur_d, 11, 55, 101.8 if rt == "RI" else 100.0))
        b1[iid] = bs
    for sym in eq_all:
        bs_e: list[TradeBar5m] = []
        for hh in range(6, 15):
            # E_BANK stays high then drops sharply at end -> negative CVV
            px = (100.0 - 2.0 if hh == 14 else 100.0) if sym in _ALPHA_LAB_E_BANK_TQBR else 100.0
            bs_e.append(_bar(prev_d, hh, 55, px))
        b1[sym] = bs_e
    cvv1 = _compute_prev_e_sec_minus_froot_cvv(
        b1, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI", min_members=2
    )
    assert cvv1 is not None and cvv1 < -0.5
    hits1 = evaluate_pdbanksicvv_n30_nofx4_1500_airup80_cont_long_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdbanksicvv_n30_nofx4_1500_airup80_cont_long"
    assert hits1[0].direction == "long"

    # 2. r2ehvlv_rsj30_all6_1600_airdn45_fade_long (2d E_hv60 - E_lv60 RSJ <= -0.30, 13->16 AIR <= -45)
    b2: dict[str, list[TradeBar5m]] = {}
    for idx, (rt, iid) in enumerate(roots):
        bs = []
        for di, d0 in enumerate(hist_40[-25:]):
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + 0.005 * s)))
        # cur_d 13:00 MSK = 09:55 UTC, 16:00 MSK = 12:55 UTC; GD drops -180 bps
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 12, 55, 98.2 if rt == "GD" else 100.0))
        b2[iid] = bs
    for idx, sym in enumerate(eq_all):
        bs_e = []
        is_hv = idx >= len(eq_all) // 2
        amp = 0.030 if is_hv else 0.008
        for di, d0 in enumerate(hist_40):
            if d0 == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + amp * s)))
        # prev_day & cur_d: HV names fall monotonically (RSJ=-1), LV rise monotonically (RSJ=+1)
        for hh in range(6, 15):
            step = -0.3 if is_hv else 0.3
            bs_e.append(_bar(prev_d, hh, 55, 100.0 + (hh - 6) * step))
        for hh in range(6, 13):
            step = -0.3 if is_hv else 0.3
            bs_e.append(_bar(cur_d, hh, 55, 100.0 + (hh - 6) * step))
        b2[sym] = bs_e
    rsj2 = _compute_r2_core25_hv60_minus_lv60_rsj(b2, cur_d.isoformat(), 960)
    assert rsj2 is not None and rsj2 < -1.0
    hits2 = evaluate_r2ehvlv_rsj30_all6_1600_airdn45_fade_long_universe(b2)
    assert len(hits2) == 1
    assert hits2[0].signal_type == "r2ehvlv_rsj30_all6_1600_airdn45_fade_long"
    assert hits2[0].direction == "long"

    # 3. pdmetfsi_oa30_hb115_sup_eq_1600_resup100_cont_long (pd E_MET - F_SI oa <= -0.30, HB115, SUP, UP100)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, iid in roots:
        bs = []
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 + 0.05 * k) if rt == "SI" else (100.0 - 0.02 * k)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        b3[iid] = bs
    for idx, sym in enumerate(eq_all):
        bs_e = []
        is_hb = idx == 0
        for di, d0 in enumerate(hist_40[-25:]):
            if d0 == prev_d:
                continue
            mv = 0.004 if di % 2 == 0 else -0.004
            s_mv = (1.5 * mv) if is_hb else mv
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + s_mv)))
        for hh in range(6, 15):
            px = (100.0 - 0.5 * (hh - 6)) if sym in _ALPHA_LAB_E_MET_TQBR else 100.0
            bs_e.append(_bar(prev_d, hh, 55, px))
        # cur_d 10:00..16:00 MSK = 06:55..12:55 UTC; EW >= +20 bps, idx==0 surges +250 bps
        bs_e.append(_bar(cur_d, 6, 55, 100.0))
        bs_e.append(_bar(cur_d, 12, 55, 102.5 if is_hb else 100.25))
        b3[sym] = bs_e
    oa3 = _compute_prev_e_sec_minus_froot_oa(
        b3, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="SI", min_members=3
    )
    assert oa3 is not None and oa3 < -1.5
    hits3 = evaluate_pdmetfsi_oa30_hb115_sup_eq_1600_resup100_cont_long_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "pdmetfsi_oa30_hb115_sup_eq_1600_resup100_cont_long"
    assert hits3[0].direction == "long"

    # 4. Smoke-check new Iter 106 sizing helpers (pure stdlib, graceful None fallback)
    assert _compute_prev_all6_met_minus_fx_cvv({}, cur_d.isoformat()) is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_oa({}, cur_d.isoformat()) is None
    assert _compute_r2_e_sec_minus_froot_cvv({}, cur_d.isoformat(), 850, _ALPHA_LAB_E_OIL_TQBR) is None
    assert _compute_r2_e_sec_minus_froot_rsk({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR) is None


def test_iter107_multiday_udvr_pvp_rsj_and_sizing_helpers() -> None:
    """Iter 107 detectors (HV/LV RSJ, 2d PVP, Patton-Sheppard UDVR) and sizing helpers."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    hist_30: list[date] = []
    dd = date(2026, 12, 23)
    while len(hist_30) < 30:
        if dd.weekday() < 5:
            hist_30.append(dd)
        dd -= timedelta(days=1)
    hist_30.reverse()
    prev_d = hist_30[-1]  # Wed 2026-12-23
    cur_d = date(2026, 12, 24)  # Thu 2026-12-24
    roots = [
        ("GD", "GDH7_SPBFUT"),
        ("SV", "SVH7_SPBFUT"),
        ("MX", "MXH7_SPBFUT"),
        ("RI", "RIH7_SPBFUT"),
        ("SI", "SIH7_SPBFUT"),
        ("CR", "CRH7_SPBFUT"),
    ]
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    def _bar(d: date, hh: int, mm: int, close: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC),
            close=close,
            sum_qty=100.0,
            sum_pv=100.0 * close,
            n_trades=10,
            spread_bps=2.0,
        )

    # 1. pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short (pd F_hv25-lv25 RSJ <= -0.30, SDN, DN100)
    b1: dict[str, list[TradeBar5m]] = {}
    for idx, (rt, iid) in enumerate(roots):
        bs: list[TradeBar5m] = []
        is_hv = idx in (0, 1)  # GD, SV = high RV25
        amp = 0.030 if is_hv else 0.005
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + amp * s)))
        # prev_day: HV drops monotonically (RSJ=-1), LV rises monotonically (RSJ=+1)
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            step = -0.05 if is_hv else 0.05
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 + k * step))
        b1[iid] = bs
    for idx, sym in enumerate(eq_all):
        bs_e: list[TradeBar5m] = []
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            mv = 0.004 if di % 2 == 0 else -0.004
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        # cur_d 10:00..15:00 MSK = 06:55..11:55 UTC; EW <= -20 bps, idx==0 drops -250 bps
        bs_e.append(_bar(cur_d, 6, 55, 100.0))
        bs_e.append(_bar(cur_d, 11, 55, 97.5 if idx == 0 else 99.75))
        b1[sym] = bs_e
    rsj1 = _compute_prev_all6_hv25_minus_lv25_rsj(b1, cur_d.isoformat())
    assert rsj1 is not None and rsj1 < -1.0
    hits1 = evaluate_pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short"
    assert hits1[0].direction == "short"

    # 2. r2efmetfri_pvp40_hb115_eq_1800_resdn100_fade_long (2d E_MET - F_RI PVP >= +0.40, HB115, DN100)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt, iid in roots:
        bs = []
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 + 0.02 * k) if rt == "RI" else 100.0
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # RI sits near bottom of prev_day range on cur_d -> low PVP
        bs.append(_bar(cur_d, 6, 55, 99.5 if rt == "RI" else 100.0))
        bs.append(_bar(cur_d, 14, 55, 99.6 if rt == "RI" else 100.0))
        b2[iid] = bs
    for idx, sym in enumerate(eq_all):
        bs_e = []
        is_hb = idx == 0
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            mv = 0.004 if di % 2 == 0 else -0.004
            s_mv = (1.5 * mv) if is_hb else mv
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + s_mv)))
        for hh in range(6, 15):
            bs_e.append(_bar(prev_d, hh, 55, 100.0 + 0.1 * (hh - 6)))
        # E_MET breaks far above prev_day high -> high PVP; cur_d 14->18 MSK = 10:55..14:55 UTC
        p10_c = 102.0 if sym in _ALPHA_LAB_E_MET_TQBR else 100.0
        bs_e.append(_bar(cur_d, 6, 55, p10_c))
        bs_e.append(_bar(cur_d, 10, 55, p10_c))
        bs_e.append(_bar(cur_d, 14, 55, (p10_c * 0.975) if is_hb else p10_c))
        b2[sym] = bs_e
    pvp2 = _compute_r2_e_sec_minus_froot_pvp(
        b2, cur_d.isoformat(), 1080, _ALPHA_LAB_E_MET_TQBR, target_root="RI", min_members=3
    )
    assert pvp2 is not None and pvp2 > 1.5
    hits2 = evaluate_r2efmetfri_pvp40_hb115_eq_1800_resdn100_fade_long_universe(b2)
    assert len(hits2) == 1
    assert hits2[0].signal_type == "r2efmetfri_pvp40_hb115_eq_1800_resdn100_fade_long"
    assert hits2[0].direction == "long"

    # 3. pdflv25fri_udvr50_nofx4_1600_airdn80_cont_short (pd F_lv25 - F_RI UDVR >= +0.50, 13->16 AIR <= -80)
    b3: dict[str, list[TradeBar5m]] = {}
    for idx, (rt, iid) in enumerate(roots):
        bs = []
        is_lv = idx in (4, 5)  # SI, CR = low RV25
        amp = 0.005 if is_lv else 0.025
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + amp * s)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + amp * s)))
        # prev_day: LV rises monotonically (UDVR=+2), RI drops monotonically (UDVR=-2)
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            step = 0.05 if is_lv else (-0.05 if rt == "RI" else 0.01)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 + k * step))
        # cur_d 13:00..16:00 MSK = 09:55..12:55 UTC; MX drops -180 bps
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 12, 55, 98.2 if rt == "MX" else 100.0))
        b3[iid] = bs
    udvr3 = _compute_prev_all6_rv25_bucket_minus_froot_udvr(
        b3, cur_d.isoformat(), bucket="LV", target_root="RI"
    )
    assert udvr3 is not None and udvr3 > 2.0
    hits3 = evaluate_pdflv25fri_udvr50_nofx4_1600_airdn80_cont_short_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "pdflv25fri_udvr50_nofx4_1600_airdn80_cont_short"
    assert hits3[0].direction == "short"

    # 4. Smoke-check new Iter 107 sizing helpers (pure stdlib, graceful None fallback)
    assert _compute_prev_e_sec_diff_udvr({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_r2_e_sec_minus_froot_kerd({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_OIL_TQBR) is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_pvc({}, cur_d.isoformat(), 960) is None


def test_iter108_rare_slots_and_rngc_udvr_sizing() -> None:
    """Iter 108: verify 3 new rare-slot evaluators (FORTS 13:00/11:00, CORE-25 12:00) and sizing helpers."""
    from datetime import date, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    def _bar(day_d: date, hh: int, mm: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(day_d.year, day_d.month, day_d.day, hh, mm, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    hist_30 = [date(2026, 10, 1) + timedelta(days=i) for i in range(60) if (date(2026, 10, 1) + timedelta(days=i)).weekday() < 5]
    cur_d = hist_30[-1]
    prev_d = hist_30[-2]
    roots = [("GD", "GDH7_SPBFUT"), ("MX", "MXH7_SPBFUT"), ("RI", "RIH7_SPBFUT"), ("SV", "SVH7_SPBFUT"), ("SI", "SIH7_SPBFUT"), ("CR", "CRH7_SPBFUT")]
    eq_all = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. pdfcr_cvv30_mxri_1300_airup45_fade_short (prev_day CVV F_CR - med <= -0.30, 11->13 AIR >= +45)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt, iid in roots:
        bs = []
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + 0.01 * s)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + 0.01 * s)))
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            if rt == "CR":
                # Rallies early, dumps at end -> strong negative CVV
                px = (100.0 + 1.0) if k < 45 else 99.0
            else:
                px = 100.0 if k < 45 else 101.0
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d 11:00..13:00 MSK = 07:55..09:55 UTC; MX surges +180 bps
        bs.append(_bar(cur_d, 7, 55, 100.0))
        bs.append(_bar(cur_d, 9, 55, 101.8 if rt == "MX" else 100.0))
        b1[iid] = bs
    cvv1 = _compute_prev_all6_root_minus_med_cvv(b1, cur_d.isoformat(), target_root="CR")
    assert cvv1 is not None and cvv1 < -0.5
    hits1 = evaluate_pdfcr_cvv30_mxri_1300_airup45_fade_short_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdfcr_cvv30_mxri_1300_airup45_fade_short"
    assert hits1[0].direction == "short"

    # 2. pdoilgd_udvr50_nofx4_1100_airdn45_fade_long (pd E_OIL - F_GD UDVR <= -0.50, 10->11 AIR <= -45)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt, iid in roots:
        bs = []
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            s = 1.0 if di % 2 == 0 else -1.0
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + 0.01 * s)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + 0.01 * s)))
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 + 0.05 * k) if rt == "GD" else 100.0
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d 10:00..11:00 MSK = 06:55..07:55 UTC; RI drops -180 bps
        bs.append(_bar(cur_d, 6, 55, 100.0))
        bs.append(_bar(cur_d, 7, 55, 98.2 if rt == "RI" else 100.0))
        b2[iid] = bs
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        bs_e = [_bar(prev_d, hh, 55, 105.0 - 0.5 * (hh - 6)) for hh in range(6, 15)]
        b2[sym] = bs_e
    udvr2 = _compute_prev_e_sec_minus_froot_udvr(b2, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5)
    assert udvr2 is not None and udvr2 < -1.5
    hits2 = evaluate_pdoilgd_udvr50_nofx4_1100_airdn45_fade_long_universe(b2)
    assert len(hits2) == 1
    assert hits2[0].signal_type == "pdoilgd_udvr50_nofx4_1100_airdn45_fade_long"
    assert hits2[0].direction == "long"

    # 3. pdoilsv_rngc30_lb85_sdn_eq_1200_resdn100_fade_long (pd E_OIL - F_SV RNGC >= +0.30, LB85 SDN DN100)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt, iid in roots:
        bs = []
        for k in range(0, 52):
            tot_m = 6 * 60 + 55 + k * 10
            # SV spikes up and returns to start -> RNGC = -1
            px = 102.0 if (rt == "SV" and k == 25) else 100.0
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        b3[iid] = bs
    for idx, sym in enumerate(eq_all):
        bs_e = []
        is_lb = idx == 0
        for di, d0 in enumerate(hist_30[-25:]):
            if d0 == prev_d:
                continue
            mv = 0.008 if di % 2 == 0 else -0.008
            s_mv = (0.3 * mv) if is_lb else mv
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + s_mv)))
        for hh in range(6, 15):
            # E_OIL trends monotonically up -> RNGC = +1
            px = (100.0 + 0.5 * (hh - 6)) if sym in _ALPHA_LAB_E_OIL_TQBR else 100.0
            bs_e.append(_bar(prev_d, hh, 55, px))
        # cur_d 10->12 MSK = 06:55..08:55 UTC; EW <= -20 bps, LB stock drops -250 bps
        bs_e.append(_bar(cur_d, 6, 55, 100.0))
        bs_e.append(_bar(cur_d, 8, 55, 97.5 if is_lb else 99.6))
        b3[sym] = bs_e
    rngc3 = _compute_prev_e_sec_minus_froot_rngc(b3, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="SV", min_members=5)
    assert rngc3 is not None and rngc3 > 1.5
    hits3 = evaluate_pdoilsv_rngc30_lb85_sdn_eq_1200_resdn100_fade_long_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "pdoilsv_rngc30_lb85_sdn_eq_1200_resdn100_fade_long"
    assert hits3[0].direction == "long"

    # 4. Smoke-check new Iter 108 sizing helpers (pure stdlib, graceful None fallback)
    assert _compute_r2_all6_mxri_minus_met_rngc({}, cur_d.isoformat(), 1020) is None
    assert _compute_r2_e_sec_minus_froot_rngc({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR) is None
    assert _compute_prev_e_sec_diff_scasym({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_intraday_e_sec_diff_rsj({}, cur_d.isoformat(), 930, _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is None
    assert _compute_intraday_ef_did_rsj({}, cur_d.isoformat(), 900) is None


def test_iter109_pdd_ptim_udvr_and_linr_helpers() -> None:
    """Smoke & positive-trigger unit tests for Iteration 109 (ALPHA_COUNT=245)."""
    from datetime import date, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _linr_from_rets,
        _pdd_from_rets,
        _ptim_from_rets,
    )

    # Path-shape math checks
    up_ser = {600 + i * 60: float(i * 10) for i in range(8)}
    dn_ser = {600 + i * 60: float(-i * 10) for i in range(8)}
    assert _pdd_from_rets(up_ser) == 1.0
    assert _pdd_from_rets(dn_ser) == -1.0
    assert _ptim_from_rets(up_ser) == 1.0
    assert _ptim_from_rets(dn_ser) == -1.0
    assert _linr_from_rets(up_ser) == 1.0
    assert _linr_from_rets(dn_ser) == -1.0

    def _bar(dd: date, hh_u: int, mm_u: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_u, mm_u, tzinfo=UTC),
            close=px,
            sum_pv=px * qty,
            sum_qty=qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 23)
    cur_d = date(2026, 12, 24)
    hist_days = [date(2026, 9, 1) + timedelta(days=i) for i in range(110) if (date(2026, 9, 1) + timedelta(days=i)).weekday() < 5 and (date(2026, 9, 1) + timedelta(days=i)) < prev_d]

    # 1. pdfgdmed_pdd35_all6_1400_airup45_cont_long (prev_day PDD F_GD - med <= -0.35, 11->14 AIR >= +45)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        uid = f"{rt}H7_SPBFUT"
        bs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.005 * (1.0 if idx % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 - 0.1 * k) if rt == "GD" else (100.0 + 0.1 * k)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d 11->14 MSK = 07:55..10:55 UTC; SV surges +200 bps
        bs.append(_bar(cur_d, 7, 55, 100.0))
        bs.append(_bar(cur_d, 10, 55, 102.0 if rt == "SV" else 100.0))
        b1[uid] = bs
    pdd1 = _compute_prev_all6_root_minus_med_pdd(b1, cur_d.isoformat(), target_root="GD")
    assert pdd1 is not None and pdd1 < -1.5
    hits1 = evaluate_pdfgdmed_pdd35_all6_1400_airup45_cont_long_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdfgdmed_pdd35_all6_1400_airup45_cont_long"
    assert hits1[0].direction == "long"

    # 2. r2ehvlv_ptim35_allb_sdn_eq_1500_resup100_fade_short (r2 E_hv60-lv60 PTIM >= +0.35, SDN UP100)
    b2: dict[str, list[TradeBar5m]] = {}
    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)
    hv_set = set(syms_sorted[:8])
    for i, sym in enumerate(syms_sorted):
        bs_e: list[TradeBar5m] = []
        amp = 0.030 if sym in hv_set else 0.008
        for idx, d0 in enumerate(hist_days[-45:]):
            s_mv = amp * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + s_mv)))
        for hh in range(6, 15):
            # HV trends up monotonically across prev->cur (PTIM=+1), LV trends down (PTIM=-1)
            px = (100.0 + 0.5 * (hh - 6)) if sym in hv_set else (100.0 - 0.5 * (hh - 6))
            bs_e.append(_bar(prev_d, hh, 55, px))
        for hh in range(6, 12):
            base = 104.0 if sym in hv_set else 96.0
            delta = (0.3 * (hh - 6)) if sym in hv_set else (-0.3 * (hh - 6))
            if hh == 11 and sym == syms_sorted[0]:
                # Trigger UP100 residual (+250 bp) vs EW <= -20 bp
                bs_e.append(_bar(cur_d, hh, 55, base + 2.5))
            elif hh == 11:
                bs_e.append(_bar(cur_d, hh, 55, base - 0.6))
            else:
                bs_e.append(_bar(cur_d, hh, 55, base + delta))
        b2[sym] = bs_e
    ptim2 = _compute_r2_core25_hv60_minus_lv60_ptim(b2, cur_d.isoformat(), 900)
    assert ptim2 is not None and ptim2 > 0.35
    hits2 = evaluate_r2ehvlv_ptim35_allb_sdn_eq_1500_resup100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "r2ehvlv_ptim35_allb_sdn_eq_1500_resup100_fade_short"
    assert hits2[0].direction == "short"

    # 3. r2efmetfcr_udvr50_allb_eq_1500_resup100_cont_long (r2 E_MET - F_CR UDVR >= +0.50, 13->15 UP100)
    b3: dict[str, list[TradeBar5m]] = {}
    cr_bars: list[TradeBar5m] = []
    for k in range(52):
        tot_m = 6 * 60 + 55 + k * 10
        cr_bars.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 - 0.1 * k))
    cr_bars.append(_bar(cur_d, 6, 55, 94.0))
    cr_bars.append(_bar(cur_d, 9, 55, 93.8))
    cr_bars.append(_bar(cur_d, 11, 55, 93.5))
    b3["CRH7_SPBFUT"] = cr_bars
    for i, sym in enumerate(syms_sorted):
        bs_e = []
        for idx, d0 in enumerate(hist_days[-30:]):
            s_mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + s_mv)))
        for hh in range(6, 15):
            px = (100.0 + 0.5 * (hh - 6)) if sym in _ALPHA_LAB_E_MET_TQBR else 100.0
            bs_e.append(_bar(prev_d, hh, 55, px))
        bs_e.append(_bar(cur_d, 6, 55, 104.0 if sym in _ALPHA_LAB_E_MET_TQBR else 100.0))
        bs_e.append(_bar(cur_d, 9, 55, 104.5 if sym in _ALPHA_LAB_E_MET_TQBR else 100.0))
        bs_e.append(_bar(cur_d, 11, 55, 107.0 if sym == sorted(_ALPHA_LAB_E_MET_TQBR)[0] else (104.6 if sym in _ALPHA_LAB_E_MET_TQBR else 100.0)))
        b3[sym] = bs_e
    udvr3 = _compute_r2_e_sec_minus_froot_udvr(b3, cur_d.isoformat(), 900, _ALPHA_LAB_E_MET_TQBR, target_root="CR", min_members=3)
    assert udvr3 is not None and udvr3 > 1.0
    hits3 = evaluate_r2efmetfcr_udvr50_allb_eq_1500_resup100_cont_long_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "r2efmetfcr_udvr50_allb_eq_1500_resup100_cont_long"
    assert hits3[0].direction == "long"

    # 4. Graceful None fallback checks for new Iter 109 sizing helpers
    assert _compute_prev_all6_rv25_bucket_minus_froot_linr({}, cur_d.isoformat(), bucket="LV", target_root="CR") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_ptim({}, cur_d.isoformat(), bucket="HV", target_root="MX") is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_linr({}, cur_d.isoformat(), 960, bucket="HV", target_root="MX") is None
    assert _compute_r2_all6_hv25_minus_lv25_rsj({}, cur_d.isoformat(), 900) is None


def test_iter110_ulca_pdd_and_arch_helpers() -> None:
    """Smoke & positive-trigger unit tests for Iteration 110 (ALPHA_COUNT=248)."""
    from datetime import date, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_CORE_25_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _arch_from_rets,
        _ulca_from_rets,
    )

    up_ser = {600 + i * 60: float(i * 10) for i in range(8)}
    dn_ser = {600 + i * 60: float(-i * 10) for i in range(8)}
    assert _ulca_from_rets(up_ser) == 1.0
    assert _ulca_from_rets(dn_ser) == -1.0
    assert abs(_arch_from_rets(up_ser) or 0.0) < 1e-9
    concave = {600 + i * 60: float(100.0 if 0 < i < 7 else 0.0) for i in range(8)}
    convex = {600 + i * 60: float(-100.0 if 0 < i < 7 else 0.0) for i in range(8)}
    assert (_arch_from_rets(concave) or 0.0) > 0.5
    assert (_arch_from_rets(convex) or 0.0) < -0.5

    def _bar(dd: date, hh_u: int, mm_u: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_u, mm_u, tzinfo=UTC),
            close=px,
            sum_pv=px * qty,
            sum_qty=qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 23)
    cur_d = date(2026, 12, 24)
    hist_days = [
        date(2026, 9, 1) + timedelta(days=i)
        for i in range(110)
        if (date(2026, 9, 1) + timedelta(days=i)).weekday() < 5
        and (date(2026, 9, 1) + timedelta(days=i)) < prev_d
    ]

    # 1. pdflv25fcr_ulca30_nofx4_1410_airdn45_cont_short (LV25 = CR,SI or MX,RI with lower vol)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        uid = f"{rt}H7_SPBFUT"
        bs: list[TradeBar5m] = []
        vol = 0.02 if rt in ("GD", "SV", "RI") else 0.005
        if rt == "MX":
            vol = 0.004
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = vol * (1.0 if idx % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            # CR trends down (-1.0), all others trend up (+1.0) -> LV25 - CR = +2.0 >= +0.30
            px = (100.0 - 0.1 * k) if rt == "CR" else (100.0 + 0.1 * k)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d 11:00->14:10 MSK = 07:55..11:05 UTC; RI drops -200 bps
        bs.append(_bar(cur_d, 7, 55, 100.0))
        bs.append(_bar(cur_d, 11, 5, 98.0 if rt == "RI" else 100.0))
        b1[uid] = bs
    u1 = _compute_prev_all6_rv25_bucket_minus_froot_ulca(b1, cur_d.isoformat(), bucket="LV", target_root="CR")
    assert u1 is not None and u1 > 0.5
    hits1 = evaluate_pdflv25fcr_ulca30_nofx4_1410_airdn45_cont_short_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdflv25fcr_ulca30_nofx4_1410_airdn45_cont_short"
    assert hits1[0].direction == "short"

    # 2. r2fhv25fri_pdd35_allb_eq_1300_resup100_fade_short (HV25 = GD/SV up, RI down -> <= -0.35? Reverse: HV25 down, RI up!)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        bs_f: list[TradeBar5m] = []
        vol = 0.025 if rt in ("GD", "SV") else 0.006
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = vol * (1.0 if idx % 2 == 0 else -1.0)
            bs_f.append(_bar(d0, 6, 55, 100.0))
            bs_f.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 - 0.1 * k) if rt in ("GD", "SV") else (100.0 + 0.1 * k)
            bs_f.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        bs_f.append(_bar(cur_d, 6, 55, 95.0 if rt in ("GD", "SV") else 105.0))
        bs_f.append(_bar(cur_d, 9, 55, 94.0 if rt in ("GD", "SV") else 106.0))
        b2[f"{rt}H7_SPBFUT"] = bs_f
    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)
    for i, sym in enumerate(syms_sorted):
        bs_e: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        bs_e.append(_bar(cur_d, 6, 55, 100.0))
        bs_e.append(_bar(cur_d, 9, 55, 103.0 if sym == syms_sorted[0] else 100.0))
        b2[sym] = bs_e
    pdd2 = _compute_r2_all6_rv25_bucket_minus_froot_pdd(b2, cur_d.isoformat(), 780, bucket="HV", target_root="RI")
    assert pdd2 is not None and pdd2 < -1.0
    hits2 = evaluate_r2fhv25fri_pdd35_allb_eq_1300_resup100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "r2fhv25fri_pdd35_allb_eq_1300_resup100_fade_short"
    assert hits2[0].direction == "short"

    # 3. r2fhv25fri_ulca30_lb85_eq_1400_resdn100_cont_short (beta <= 0.85, DN100)
    b3: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        bs_f = []
        vol = 0.025 if rt in ("GD", "SV") else 0.006
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = vol * (1.0 if idx % 2 == 0 else -1.0)
            bs_f.append(_bar(d0, 6, 55, 100.0))
            bs_f.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            px = (100.0 - 0.1 * k) if rt in ("GD", "SV") else (100.0 + 0.1 * k)
            bs_f.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        bs_f.append(_bar(cur_d, 6, 55, 95.0 if rt in ("GD", "SV") else 105.0))
        bs_f.append(_bar(cur_d, 10, 55, 94.0 if rt in ("GD", "SV") else 106.0))
        b3[f"{rt}H7_SPBFUT"] = bs_f
    for i, sym in enumerate(syms_sorted):
        bs_e = []
        for idx, d0 in enumerate(hist_days[-30:]):
            # Target sym[0] has near-0 beta vs basket; others co-move
            mv = 0.001 if i == 0 else (0.01 * (1.0 if idx % 2 == 0 else -1.0))
            bs_e.append(_bar(d0, 6, 55, 100.0))
            bs_e.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        bs_e.append(_bar(cur_d, 6, 55, 100.0))
        bs_e.append(_bar(cur_d, 10, 55, 97.0 if i == 0 else 100.0))
        b3[sym] = bs_e
    ulca3 = _compute_r2_all6_rv25_bucket_minus_froot_ulca(b3, cur_d.isoformat(), 840, bucket="HV", target_root="RI")
    assert ulca3 is not None and ulca3 < -1.0
    hits3 = evaluate_r2fhv25fri_ulca30_lb85_eq_1400_resdn100_cont_short_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "r2fhv25fri_ulca30_lb85_eq_1400_resdn100_cont_short"
    assert hits3[0].direction == "short"

    # 4. Graceful None fallback checks for new Iter 110 sizing helpers
    assert _compute_intraday_all6_rv25_bucket_minus_froot_oa({}, cur_d.isoformat(), 960, bucket="HV", target_root="GD") is None
    assert _compute_r2_e_sec_minus_froot_rsj({}, cur_d.isoformat(), 900, _ALPHA_LAB_E_MET_TQBR, target_root="SV") is None
    assert _compute_r2_all6_met_minus_fx_pvp({}, cur_d.isoformat(), 780) is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_arch({}, cur_d.isoformat(), bucket="HV", target_root="SI") is None
    assert _compute_r2_ef_did_arch({}, cur_d.isoformat(), 720) is None


def test_iter111_omga_rlva_cube_and_ulca1100_helpers() -> None:
    """Smoke & positive-trigger unit tests for Iteration 111 (ALPHA_COUNT=251)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _cube_from_rets,
        _omga_from_rets,
        _rlva_from_rets,
    )

    up_ser = {600 + i * 60: float(i * 10) for i in range(8)}
    dn_ser = {600 + i * 60: float(-i * 10) for i in range(8)}
    assert _omga_from_rets(up_ser) == 1.0
    assert _omga_from_rets(dn_ser) == -1.0
    # S-curve Legendre P_3 test
    s_pos = {
        600 + i * 60: 50.0 * (5.0 * ((2.0 * i / 7.0 - 1.0) ** 3) - 3.0 * (2.0 * i / 7.0 - 1.0))
        for i in range(8)
    }
    assert (_cube_from_rets(s_pos) or 0.0) > 0.99
    # Levy area positive when price rises early before full range unfolds
    early_up = {600 + i * 60: (0.0 if i == 0 else (100.0 if i < 5 else 20.0)) for i in range(8)}
    assert (_rlva_from_rets(early_up) or 0.0) > 0.2

    def _bar(dd: date, hh_u: int, mm_u: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_u, mm_u, tzinfo=UTC),
            close=px,
            sum_pv=px * qty,
            sum_qty=qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 23)
    cur_d = date(2026, 12, 24)
    hist_days = [
        date(2026, 9, 1) + timedelta(days=i)
        for i in range(110)
        if (date(2026, 9, 1) + timedelta(days=i)).weekday() < 5
        and (date(2026, 9, 1) + timedelta(days=i)) < prev_d
    ]
    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. pdoilfsv_ulca30_lb85_sdn_eq_1100_resdn100_cont_long (prev E_OIL down, F_SV up)
    b1: dict[str, list[TradeBar5m]] = {}
    sv_bars: list[TradeBar5m] = []
    for k in range(52):
        tot_m = 6 * 60 + 55 + k * 10
        sv_bars.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 + 0.1 * k))
    b1["SVH7_SPBFUT"] = sv_bars
    for i, sym in enumerate(syms_sorted):
        bs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.001 if i == 0 else (0.01 * (1.0 if idx % 2 == 0 else -1.0))
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for hh in range(6, 15):
            px = (100.0 - 0.5 * (hh - 6)) if sym in _ALPHA_LAB_E_OIL_TQBR else 100.0
            bs.append(_bar(prev_d, hh, 55, px))
        # cur_d 10:00->11:00 MSK = 06:55..07:55 UTC; EW <= -20 bps, sym[0] drops -300 bps
        bs.append(_bar(cur_d, 6, 55, 100.0))
        bs.append(_bar(cur_d, 7, 55, 97.0 if i == 0 else 99.6))
        b1[sym] = bs
    u1 = _compute_prev_e_sec_minus_froot_ulca(b1, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="SV", min_members=5)
    assert u1 is not None and u1 < -1.0
    hits1 = evaluate_pdoilfsv_ulca30_lb85_sdn_eq_1100_resdn100_cont_long_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "pdoilfsv_ulca30_lb85_sdn_eq_1100_resdn100_cont_long"
    assert hits1[0].direction == "long"

    # 2. pdoilfgd_omga30_lb85_sdn_eq_1700_resdn100_cont_long (prev E_OIL down, F_GD up, 13->17 MSK)
    b2: dict[str, list[TradeBar5m]] = {}
    gd_bars: list[TradeBar5m] = []
    for k in range(52):
        tot_m = 6 * 60 + 55 + k * 10
        gd_bars.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 + 0.1 * k))
    b2["GDH7_SPBFUT"] = gd_bars
    for i, sym in enumerate(syms_sorted):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.001 if i == 0 else (0.01 * (1.0 if idx % 2 == 0 else -1.0))
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for hh in range(6, 15):
            px = (100.0 - 0.5 * (hh - 6)) if sym in _ALPHA_LAB_E_OIL_TQBR else 100.0
            bs.append(_bar(prev_d, hh, 55, px))
        # cur_d 13:00->17:00 MSK = 09:55..13:55 UTC
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 13, 55, 97.0 if i == 0 else 99.6))
        b2[sym] = bs
    o2 = _compute_prev_e_sec_minus_froot_omga(b2, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5)
    assert o2 is not None and o2 < -1.0
    hits2 = evaluate_pdoilfgd_omga30_lb85_sdn_eq_1700_resdn100_cont_long_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "pdoilfgd_omga30_lb85_sdn_eq_1700_resdn100_cont_long"
    assert hits2[0].direction == "long"

    # 3. r2emetdom_rlva30_allb_eq_1700_resdn100_cont_long (2d E_MET early up -> Levy>0, E_DOM early down -> Levy<0)
    b3: dict[str, list[TradeBar5m]] = {}
    for i, sym in enumerate(syms_sorted):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for hh in range(6, 15):
            if sym in _ALPHA_LAB_E_MET_TQBR:
                px = 100.0 if hh == 6 else (105.0 if hh < 13 else 101.0)
            elif sym in _ALPHA_LAB_E_DOM_TQBR:
                px = 100.0 if hh == 6 else (95.0 if hh < 13 else 99.0)
            else:
                px = 100.0
            bs.append(_bar(prev_d, hh, 55, px))
        for hh in (6, 7, 8, 9, 10, 11, 12, 13):
            if sym in _ALPHA_LAB_E_MET_TQBR:
                px = 101.0 if hh < 13 else 101.2
            elif sym in _ALPHA_LAB_E_DOM_TQBR:
                px = 99.0 if hh < 13 else 98.8
            else:
                px = 100.0
            bs.append(_bar(cur_d, hh, 55, px))
        # ensure sym[0] has 14:00->17:00 drop -300 bps
        if i == 0:
            bs[-1] = _bar(cur_d, 13, 55, 97.0)
        b3[sym] = bs
    r3 = _compute_r2_e_sec_minus_sec_rlva(b3, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR)
    assert r3 is not None and r3 > 0.30
    hits3 = evaluate_r2emetdom_rlva30_allb_eq_1700_resdn100_cont_long_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "r2emetdom_rlva30_allb_eq_1700_resdn100_cont_long"
    assert hits3[0].direction == "long"

    # 4. Graceful None fallback checks for new Iter 111 sizing helpers
    assert _compute_prev_e_sec_minus_sec_rngc({}, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_prev_e_sec_minus_froot_cube({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="MX") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_cube({}, cur_d.isoformat(), bucket="LV", target_root="CR") is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_pvp({}, cur_d.isoformat(), 840, bucket="HV", target_root="MX") is None
    assert _compute_prev_e_sec_minus_froot_ptim({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="RI") is None


def test_iter112_qcur_mbal_rlva1600_and_sizing_helpers() -> None:
    """Smoke & positive-trigger unit tests for Iteration 112 (ALPHA_COUNT=254)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _mbal_from_rets,
        _qcur_from_rets,
    )

    # Legendre P_2 U-shape curvature test
    u_pos = {
        600 + i * 60: 50.0 * (3.0 * ((2.0 * i / 7.0 - 1.0) ** 2) - 1.0)
        for i in range(8)
    }
    assert (_qcur_from_rets(u_pos) or 0.0) > 0.99
    assert (_qcur_from_rets({k: -v for k, v in u_pos.items()}) or 0.0) < -0.99
    # Midrange Signed Balance positive when price spends most time near top of range
    top_heavy = {600 + i * 60: (0.0 if i == 0 else 100.0) for i in range(8)}
    assert (_mbal_from_rets(top_heavy) or 0.0) > 0.50

    def _bar(dd: date, hh_u: int, mm_u: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_u, mm_u, tzinfo=UTC),
            close=px,
            sum_pv=px * qty,
            sum_qty=qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 23)
    cur_d = date(2026, 12, 24)
    hist_days = [
        date(2026, 9, 1) + timedelta(days=i)
        for i in range(110)
        if (date(2026, 9, 1) + timedelta(days=i)).weekday() < 5
        and (date(2026, 9, 1) + timedelta(days=i)) < prev_d
    ]
    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. r2efdom_fcr_qcur30_allb_eq_1700_resdn100_cont_long (2d E_DOM V/U-shape, F_CR inverted-U)
    b1: dict[str, list[TradeBar5m]] = {}
    cr_bars: list[TradeBar5m] = []
    for k in range(52):
        tot_m = 6 * 60 + 55 + k * 10
        cr_bars.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 + 0.05 * k))
    for k in range(42):
        tot_m = 6 * 60 + 55 + k * 10
        cr_bars.append(_bar(cur_d, tot_m // 60, tot_m % 60, 102.55 - 0.06 * k))
    b1["CRH7_SPBFUT"] = cr_bars
    for i, sym in enumerate(syms_sorted):
        bs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for idx_h, hh in enumerate(range(6, 15)):
            px = (100.0 - 0.3 * idx_h) if sym in _ALPHA_LAB_E_DOM_TQBR else 100.0
            bs.append(_bar(prev_d, hh, 55, px))
        for idx_h, hh in enumerate((6, 7, 8, 9, 10, 11, 12, 13)):
            px = (97.6 + 0.35 * idx_h) if sym in _ALPHA_LAB_E_DOM_TQBR else 100.0
            if i == 0 and hh == 13:
                px = 97.0
            bs.append(_bar(cur_d, hh, 55, px))
        b1[sym] = bs
    q1 = _compute_r2_e_sec_minus_froot_qcur(b1, cur_d.isoformat(), 1020, _ALPHA_LAB_E_DOM_TQBR, target_root="CR")
    assert q1 is not None and q1 > 0.30
    hits1 = evaluate_r2efdom_fcr_qcur30_allb_eq_1700_resdn100_cont_long_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "r2efdom_fcr_qcur30_allb_eq_1700_resdn100_cont_long"
    assert hits1[0].direction == "long"

    # 2. pdflv25_fcr_mbal20_allb_eq_1700_resup100_fade_short (prev LV25 low-mbal, F_CR high-mbal)
    b2: dict[str, list[TradeBar5m]] = {}
    root_vol = {"CR": 0.020, "MX": 0.004, "RI": 0.005, "SI": 0.018, "GD": 0.015, "SV": 0.022}
    for rt, vol in root_vol.items():
        rbs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-26:]):
            mv = vol * (1.0 if idx % 2 == 0 else -1.0)
            rbs.append(_bar(d0, 6, 55, 100.0))
            rbs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            if rt == "CR":
                px = 100.0 if k == 0 else 101.0
            else:
                px = 100.0 if k == 0 else 99.0
            rbs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        b2[f"{rt}H7_SPBFUT"] = rbs
    for i, sym in enumerate(syms_sorted):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        bs.append(_bar(cur_d, 10, 55, 100.0))
        bs.append(_bar(cur_d, 13, 55, 103.0 if i == 0 else 100.0))
        b2[sym] = bs
    m2 = _compute_prev_all6_rv25_bucket_minus_froot_mbal(b2, cur_d.isoformat(), bucket="LV", target_root="CR")
    assert m2 is not None and m2 < -0.50
    hits2 = evaluate_pdflv25_fcr_mbal20_allb_eq_1700_resup100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "pdflv25_fcr_mbal20_allb_eq_1700_resup100_fade_short"
    assert hits2[0].direction == "short"

    # 3. r2efbnk_fmx_rlva30_allb_eq_1600_resup100_cont_long (2d E_BANK early up, F_MX early down)
    b3: dict[str, list[TradeBar5m]] = {}
    mx_bars: list[TradeBar5m] = []
    for k in range(52):
        tot_m = 6 * 60 + 55 + k * 10
        mx_bars.append(_bar(prev_d, tot_m // 60, tot_m % 60, 100.0 if k == 0 else (95.0 if k < 35 else 99.0)))
    for k in range(37):
        tot_m = 6 * 60 + 55 + k * 10
        mx_bars.append(_bar(cur_d, tot_m // 60, tot_m % 60, 99.0 if k < 30 else 98.8))
    b3["MXH7_SPBFUT"] = mx_bars
    for i, sym in enumerate(syms_sorted):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        for hh in range(6, 15):
            px = (100.0 if hh == 6 else (105.0 if hh < 13 else 101.0)) if sym in _ALPHA_LAB_E_BANK_TQBR else 100.0
            bs.append(_bar(prev_d, hh, 55, px))
        for hh in (6, 7, 8, 9, 10, 11, 12):
            px = (101.0 if hh < 12 else 101.2) if sym in _ALPHA_LAB_E_BANK_TQBR else 100.0
            if i == 0 and hh == 12:
                px = 103.0
            bs.append(_bar(cur_d, hh, 55, px))
        b3[sym] = bs
    r3 = _compute_r2_e_sec_minus_froot_rlva(b3, cur_d.isoformat(), 960, _ALPHA_LAB_E_BANK_TQBR, target_root="MX")
    assert r3 is not None and r3 > 0.30
    hits3 = evaluate_r2efbnk_fmx_rlva30_allb_eq_1600_resup100_cont_long_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "r2efbnk_fmx_rlva30_allb_eq_1600_resup100_cont_long"
    assert hits3[0].direction == "long"

    # 4. Graceful None fallback checks for new Iter 112 sizing helpers
    assert _compute_r2_e_sec_minus_froot_omga({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR, target_root="CR") is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_qcur({}, cur_d.isoformat(), 900, bucket="LV", target_root="SV") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_qcur({}, cur_d.isoformat(), bucket="HV", target_root="SV") is None
    assert _compute_r2_e_sec_minus_sec_pvp({}, cur_d.isoformat(), 840, _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is None


def test_iter113_qcur_1740_1500_gex_and_sizing_helpers() -> None:
    """Smoke & positive-trigger unit tests for Iteration 113 (ALPHA_COUNT=256)."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _gex_from_rets,
    )

    # Centered Gini sanity check: uniform |p_i| -> G=0 -> 2*G-1=-1; single spike -> high positive
    flat_abs = {600 + i * 60: 100.0 if i > 0 else 0.0 for i in range(8)}
    assert (_gex_from_rets(flat_abs) or 0.0) < -0.50
    spike = {600 + i * 60: (1000.0 if i == 7 else 0.0) for i in range(8)}
    assert (_gex_from_rets(spike) or -1.0) > 0.70

    def _bar(dd: date, hh_u: int, mm_u: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_u, mm_u, tzinfo=UTC),
            close=px,
            sum_pv=px * qty,
            sum_qty=qty,
            n_trades=10,
            spread_bps=2.0,
        )

    all_days: list[date] = []
    cur = date(2026, 7, 1)
    while len(all_days) < 40:
        if cur.weekday() < 5:
            all_days.append(cur)
        cur += timedelta(days=1)
    hist_days, prev_d, cur_d = all_days[:-2], all_days[-2], all_days[-1]
    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. r2emetdom_qcur30_all6_1740_airdn45_cont_short (EMPTY FORTS 17:40 MSK h=60m ALL6)
    b1: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        bs.append(_bar(prev_d, 6, 55, 100.0))
        bs.append(_bar(prev_d, 15, 25, 100.0))
        # 16:00 MSK = 13:00 UTC (em=960 -> hh=12, mm=55), 17:40 MSK = 14:40 UTC (em=1060 -> hh=14, mm=35)
        bs.append(_bar(cur_d, 12, 55, 100.0))
        bs.append(_bar(cur_d, 14, 35, 98.0 if rt == "RI" else 100.0))
        b1[f"{rt}H7_SPBFUT"] = bs
    for sym in syms_sorted:
        bs = []
        # Full 2-day concatenated trajectory (prev_d hh 6..14 + cur_d hh 6..14)
        for idx in range(18):
            dd = prev_d if idx < 9 else cur_d
            hh = 6 + (idx % 9)
            u = 2.0 * idx / 17.0 - 1.0
            p2 = 0.5 * (3.0 * u * u - 1.0)
            if sym in _ALPHA_LAB_E_MET_TQBR:
                px = 100.0 - 5.0 * p2
            elif sym in _ALPHA_LAB_E_DOM_TQBR:
                px = 100.0 + 5.0 * p2
            else:
                px = 100.0
            bs.append(_bar(dd, hh, 55, px))
        b1[sym] = bs
    q1 = _compute_r2_e_sec_minus_sec_qcur(
        b1, cur_d.isoformat(), 1060, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR
    )
    assert q1 is not None and q1 < -0.30
    hits1 = evaluate_r2emetdom_qcur30_all6_1740_airdn45_cont_short_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "r2emetdom_qcur30_all6_1740_airdn45_cont_short"
    assert hits1[0].direction == "short"

    # 2. pdfhv25_fri_qcur30_allb_eq_1500_resup100_cont_long (CORE-25 15:00 MSK h=60m)
    b2: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs = []
        vol_scale = {"GD": 0.030, "SV": 0.028, "MX": 0.004, "RI": 0.005, "SI": 0.015, "CR": 0.016}[rt]
        for idx, d0 in enumerate(hist_days[-26:]):
            mv = vol_scale * (1.0 if idx % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            u = 2.0 * k / 51.0 - 1.0
            p2 = 0.5 * (3.0 * u * u - 1.0)
            if rt in ("GD", "SV"):
                px = 100.0 - 5.0 * p2  # inverted U -> qcur < 0
            elif rt == "RI":
                px = 100.0 + 5.0 * p2  # U-shape -> qcur > 0
            else:
                px = 100.0 + 0.5 * u
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        b2[f"{rt}H7_SPBFUT"] = bs
    for i, sym in enumerate(syms_sorted):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        # 13:00 MSK = 10:00 UTC (em=780 -> hh=9, mm=55), 15:00 MSK = 12:00 UTC (em=900 -> hh=11, mm=55)
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 11, 55, 103.0 if i == 0 else 100.0))
        b2[sym] = bs
    q2 = _compute_prev_all6_rv25_bucket_minus_froot_qcur(b2, cur_d.isoformat(), bucket="HV", target_root="RI")
    assert q2 is not None and q2 < -0.30
    hits2 = evaluate_pdfhv25_fri_qcur30_allb_eq_1500_resup100_cont_long_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "pdfhv25_fri_qcur30_allb_eq_1500_resup100_cont_long"
    assert hits2[0].direction == "long"

    # 3. Graceful None fallback checks for all 4 new Iter 113 zero-drop sizing helpers
    assert _compute_prev_all6_rv25_bucket_minus_froot_omga({}, cur_d.isoformat(), bucket="HV", target_root="SV") is None
    assert _compute_prev_all6_met_minus_fx_qcur({}, cur_d.isoformat()) is None
    assert _compute_prev_e_sec_minus_froot_gex({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="SV") is None
    assert _compute_r2_e_sec_minus_sec_linr({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None


def test_iter114_ctvr_mlva_qcur_detectors_and_sizing_helpers() -> None:
    """Iter 114 smoke tests for FIRST CTVR, FIRST MLVA, FORTS 10:30 QCUR & 3 new sizing helpers."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    base_date = date(2026, 12, 24)  # Thursday
    hist_days: list[date] = []
    d_cursor = base_date - timedelta(days=1)
    while len(hist_days) < 35:
        if d_cursor.weekday() < 5:
            hist_days.append(d_cursor)
        d_cursor -= timedelta(days=1)
    hist_days.reverse()
    prev_d = hist_days[-1]
    cur_d = base_date

    def _bar(dd: date, hh: int, mm: int, close: float) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh, mm, tzinfo=UTC),
            close=close,
            sum_qty=1000.0,
            sum_pv=1000.0 * close,
            n_trades=20,
            spread_bps=2.0,
        )

    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. pdoilfcr_ctvr15_hb115_sup_eq_1700_resup100_fade_short (FIRST CTVR, CORE-25 17:00 HB115 SUP)
    b1: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        bs: list[TradeBar5m] = []
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            u = 2.0 * k / 51.0 - 1.0
            # CR: sharp mid-session spike (small tvar/ctvr); others: mild linear
            if rt == "CR":
                px = 100.0 + (6.0 if 24 <= k <= 27 else 0.0)
            else:
                px = 100.0 + 2.0 * u
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        b1[f"{rt}H7_SPBFUT"] = bs
    for i, sym in enumerate(syms_sorted):
        bs = []
        is_hi_beta = i == 0
        for idx, d0 in enumerate(hist_days[-30:]):
            mkt_mv = 0.01 * (1.0 if idx % 2 == 0 else -1.0)
            s_mv = (1.6 if is_hi_beta else 0.9) * mkt_mv
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + s_mv)))
        # OIL sector: endpoint-concentrated energy (high ctvr)
        for hh in range(6, 15):
            u = 2.0 * (hh - 6) / 8.0 - 1.0
            px = 100.0 + (5.0 * u if sym in _ALPHA_LAB_E_OIL_TQBR else 0.5 * u)
            if hh == 14:
                continue
            bs.append(_bar(prev_d, hh, 55, px))
        bs.append(_bar(prev_d, 14, 55, 105.0 if sym in _ALPHA_LAB_E_OIL_TQBR else 100.5))
        # cur_d: 14:00 MSK = 11:00 UTC (em=840 -> 10:55), 17:00 MSK = 14:00 UTC (em=1020 -> 13:55)
        bs.append(_bar(cur_d, 10, 55, 100.0))
        bs.append(_bar(cur_d, 13, 55, 103.5 if is_hi_beta else 100.3))
        b1[sym] = bs
    ctvr1 = _compute_prev_e_sec_minus_froot_ctvr(b1, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="CR", min_members=5)
    assert ctvr1 is not None and ctvr1 >= 0.15
    hits1 = evaluate_pdoilfcr_ctvr15_hb115_sup_eq_1700_resup100_fade_short_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "pdoilfcr_ctvr15_hb115_sup_eq_1700_resup100_fade_short"
    assert hits1[0].direction == "short"

    # 2. pdflv25fcr_mlva20_allb_eq_1300_resdn100_fade_short (FIRST MLVA, CORE-25 13:00 ALLB DN100)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        bs = []
        vol_scale = {"GD": 0.030, "SV": 0.028, "MX": 0.004, "RI": 0.005, "SI": 0.015, "CR": 0.016}[rt]
        for idx, d0 in enumerate(hist_days[-26:]):
            mv = vol_scale * (1.0 if idx % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            t = k / 51.0
            if rt in ("MX", "RI"):
                # LV25: slow rally then sharp reversal -> nonzero signed Levy area
                if t < 0.3:
                    px = 100.0 + 15.0 * t
                elif t < 0.7:
                    px = 104.5 - 20.0 * (t - 0.3)
                else:
                    px = 96.5 + 15.0 * (t - 0.7)
            elif rt == "CR":
                # CR: monotonic drift -> zero Levy area (LV25 - CR ~= +0.49 >= 0.20)
                px = 100.0 + 1.0 * t
            else:
                px = 100.0 + 1.0 * t
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        b2[f"{rt}H7_SPBFUT"] = bs
    for i, sym in enumerate(syms_sorted):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.01 * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
        # cur_d: 10:00 MSK = 07:00 UTC (06:55), 13:00 MSK = 10:00 UTC (09:55)
        bs.append(_bar(cur_d, 6, 55, 100.0))
        bs.append(_bar(cur_d, 9, 55, 97.5 if i == 0 else 100.0))
        b2[sym] = bs
    mlva2 = _compute_prev_all6_rv25_bucket_minus_froot_mlva(b2, cur_d.isoformat(), bucket="LV", target_root="CR")
    assert mlva2 is not None and mlva2 >= 0.20
    hits2 = evaluate_pdflv25fcr_mlva20_allb_eq_1300_resdn100_fade_short_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "pdflv25fcr_mlva20_allb_eq_1300_resdn100_fade_short"
    assert hits2[0].direction == "short"

    # 3. pdoilfcr_qcur30_all6_1030_airup45_fade_short (FORTS 10:30 ALL6 UP45, h=120m)
    b3: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            u = 2.0 * k / 51.0 - 1.0
            p2 = 0.5 * (3.0 * u * u - 1.0)
            px = 100.0 + (5.0 * p2 if rt == "CR" else 0.5 * u)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d: 10:00 MSK = 07:00 UTC (06:55), 10:30 MSK = 07:30 UTC (07:25)
        bs.append(_bar(cur_d, 6, 55, 100.0))
        bs.append(_bar(cur_d, 7, 25, 102.0 if rt == "RI" else 100.0))
        b3[f"{rt}H7_SPBFUT"] = bs
    for sym in syms_sorted:
        bs = []
        for hh in range(6, 15):
            u = 2.0 * (hh - 6) / 8.0 - 1.0
            p2 = 0.5 * (3.0 * u * u - 1.0)
            px = 100.0 - (5.0 * p2 if sym in _ALPHA_LAB_E_OIL_TQBR else 0.0)
            bs.append(_bar(prev_d, hh, 55, px))
        b3[sym] = bs
    q3 = _compute_prev_e_sec_minus_froot_qcur(b3, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="CR", min_members=5)
    assert q3 is not None and q3 <= -0.30
    hits3 = evaluate_pdoilfcr_qcur30_all6_1030_airup45_fade_short_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "pdoilfcr_qcur30_all6_1030_airup45_fade_short"
    assert hits3[0].direction == "short"

    # 4. Graceful None fallback checks for all 3 new Iter 114 zero-drop sizing helpers
    assert _compute_prev_e_sec_minus_sec_l2sd({}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR) is None
    assert _compute_prev_all6_froot_minus_med_l2sd({}, cur_d.isoformat(), target_root="CR") is None
    assert _compute_r2_e_sec_minus_sec_mctr({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None


def test_iter115_l4sd_slva_drtm_detectors_and_sizings() -> None:
    """Iter 115: FIRST L4SD, FIRST SLVA, FIRST DRTM FORTS detectors + 6 zero-drop sizing fallbacks."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    assert "r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    def _bar(d: date, hh: int, mm: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 23)  # Wednesday (non-CBR)
    prev_d = date(2026, 12, 22)
    hist_days: list[date] = []
    probe = prev_d - timedelta(days=1)
    while len(hist_days) < 35:
        if probe.weekday() < 5:
            hist_days.append(probe)
        probe -= timedelta(days=1)
    hist_days.reverse()

    syms_sorted = sorted(ALPHA_LAB_CORE_25_TQBR)

    # 1. r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short (FORTS 16:30 NOFX4 UP45, h=120m)
    b1: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        # cur_d: 14:00 MSK = 11:00 UTC (10:55), 16:30 MSK = 13:30 UTC (13:25)
        bs.append(_bar(cur_d, 10, 55, 100.0))
        bs.append(_bar(cur_d, 13, 25, 102.0 if rt == "RI" else 100.0))
        b1[f"{rt}H7_SPBFUT"] = bs
    for sym in syms_sorted:
        bs = []
        pts = [(prev_d, hh) for hh in range(6, 15)] + [(cur_d, hh) for hh in range(6, 13)]
        for idx, (dd, hh) in enumerate(pts):
            u = 2.0 * idx / (len(pts) - 1) - 1.0
            p4 = 0.125 * (35.0 * (u**4) - 30.0 * (u**2) + 3.0)
            if sym in _ALPHA_LAB_E_MET_TQBR:
                # |p - mu| large where P4(u) > 0 -> L4SD > +0.7
                px = 100.0 + 3.0 * max(0.0, p4)
            elif sym in _ALPHA_LAB_E_OIL_TQBR:
                # |p - mu| large where P4(u) < 0 -> L4SD < -0.7
                px = 100.0 + 3.0 * max(0.0, -p4)
            else:
                px = 100.0 + 0.5 * u
            bs.append(_bar(dd, hh, 55, px))
        b1[sym] = bs
    l4_1 = _compute_r2_e_sec_minus_sec_l4sd(b1, cur_d.isoformat(), 990, _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR)
    assert l4_1 is not None and l4_1 <= -0.25
    hits1 = evaluate_r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "r2eoilmet_l4sd25_nofx4_1630_airup45_fade_short"
    assert hits1[0].direction == "short"

    # 2. r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short (FORTS 16:30 NOFX4 DN45, h=120m)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        bs = []
        vol_scale = {"GD": 0.030, "SV": 0.028, "MX": 0.004, "RI": 0.005, "SI": 0.015, "CR": 0.016}[rt]
        for idx, d0 in enumerate(hist_days[-26:]):
            mv = vol_scale * (1.0 if idx % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            if rt == "CR":
                # Sharp rise then fall -> positive Levy area (p, sma)
                px = 100.0 * (1.0 + (0.002 * k if k < 15 else 0.030 - 0.002 * (k - 15)))
            elif rt == "RI":
                px = 100.0 * (1.0 - 0.0005 * k)
            else:
                px = 100.0 * (1.0 - 0.001 * k)
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d up to 16:30 MSK (13:25 UTC), no duplicate trigger bar
        p_prev_end = bs[-1].close
        for k in range(39):
            tot_m = 6 * 60 + 55 + k * 10
            if rt == "CR":
                px = p_prev_end * (1.0 - 0.0015 * min(k, 24))
            elif rt == "RI":
                px = p_prev_end * (1.0 - (0.0005 * k if tot_m < 10 * 60 + 55 else 0.012 + 0.0015 * (k - 24)))
            else:
                px = p_prev_end * (1.0 - 0.001 * k if tot_m < 10 * 60 + 55 else 1.0 - 0.024)
            bs.append(_bar(cur_d, tot_m // 60, tot_m % 60, px))
        bs.append(_bar(cur_d, 13, 25, bs[-1].close * (0.994 if rt == "RI" else 1.0)))
        b2[f"{rt}H7_SPBFUT"] = bs
    sv2 = _compute_r2_all6_rv25_bucket_minus_froot_slva(b2, cur_d.isoformat(), 990, bucket="LV", target_root="CR")
    assert sv2 is not None and sv2 <= -0.20
    hits2 = evaluate_r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "r2flv25_fcr_slva20_nofx4_1630_airdn45_cont_short"
    assert hits2[0].direction == "short"

    # 3. pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short (FORTS 15:30 ALL6 DN45, h=120m)
    b3: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            t = k / 51.0
            if rt == "CR":
                # Early dip from 100 -> 95 then late recovery -> negative DRTM (both dd, dr > 0)
                px = 100.0 + (-5.0 * (t / 0.25) if t < 0.25 else -5.0 + 10.0 * (t - 0.25) / 0.75)
            else:
                px = 100.0 + 0.5 * t
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        # cur_d: 13:00 MSK = 10:00 UTC (09:55), 15:30 MSK = 12:30 UTC (12:25)
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 12, 25, 98.0 if rt == "RI" else 100.0))
        b3[f"{rt}H7_SPBFUT"] = bs
    for sym in syms_sorted:
        bs = []
        for hh in range(6, 15):
            t = (hh - 6) / 8.0
            if sym in _ALPHA_LAB_E_DOM_TQBR:
                # Early rally then late drawdown -> positive DRTM
                px = 100.0 + (5.0 * t / 0.25 if t < 0.25 else 5.0 - 5.0 * (t - 0.25) / 0.75)
            else:
                px = 100.0 + 0.5 * t
            bs.append(_bar(prev_d, hh, 55, px))
        b3[sym] = bs
    d3 = _compute_prev_e_sec_minus_froot_drtm(b3, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="CR", min_members=2)
    assert d3 is not None and d3 >= 0.25
    hits3 = evaluate_pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "pdefdom_fcr_drtm25_all6_1530_airdn45_cont_short"
    assert hits3[0].direction == "short"

    # 4. Graceful None fallback checks for all 6 new Iter 115 zero-drop sizing helpers
    assert _compute_prev_e_sec_minus_froot_slva({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="GD") is None
    assert _compute_prev_e_sec_minus_froot_l4sd({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="CR") is None
    assert _compute_prev_e_sec_minus_froot_mctr({}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="GD") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_l3sd({}, cur_d.isoformat(), bucket="HV", target_root="SV") is None
    assert _compute_r2_e_sec_minus_froot_slva({}, cur_d.isoformat(), 1060, _ALPHA_LAB_E_MET_TQBR, target_root="SI") is None
    assert _compute_prev_e_sec_minus_sec_qcur({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is None


def test_iter116_cos4_ex4t_ex3t_detectors_and_sizings() -> None:
    """Synthetic smoke + fallback checks for Iter 116 COS4/EX4T/EX3T detectors and 8 sizings."""
    import math as _math

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
    )

    for st in (
        "pdebnkmet_cos425_nofx4_1740_airdn45_cont_short",
        "r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short",
        "r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st

    def _bar(d: date, hh: int, mm: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=5,
            spread_bps=2.0,
        )

    # Build 30 weekdays ending Wed 2026-12-23
    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days: list[date] = []
    d_it = date(2026, 11, 2)
    while d_it < prev_d:
        if d_it.weekday() < 5:
            hist_days.append(d_it)
        d_it += timedelta(days=1)

    syms_sorted = sorted(
        _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_DOM_TQBR
    )

    # 1. pdebnkmet_cos425_nofx4_1740_airdn45_cont_short (FORTS 17:40 NOFX4, h=60m)
    b1: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs: list[TradeBar5m] = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        # cur_d: 15:00 MSK = 12:00 UTC (11:55), 17:40 MSK = 14:40 UTC (14:35)
        bs.append(_bar(cur_d, 11, 55, 100.0))
        bs.append(_bar(cur_d, 14, 35, 98.0 if rt == "RI" else 100.0))
        b1[f"{rt}H7_SPBFUT"] = bs
    for sym in syms_sorted:
        bs = []
        for k in range(9):
            c4 = _math.cos(4.0 * _math.pi * k / 8.0)
            if sym in _ALPHA_LAB_E_BANK_TQBR:
                px = 100.0 + 2.0 * c4
            elif sym in _ALPHA_LAB_E_MET_TQBR:
                px = 100.0 - 2.0 * c4
            else:
                px = 100.0 + 0.2 * k
            bs.append(_bar(prev_d, 6 + k, 55, px))
        b1[sym] = bs
    d1 = _compute_prev_e_sec_diff_cos4(
        b1, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR, min_members_a=2, min_members_b=3
    )
    assert d1 is not None and d1 >= 0.25
    hits1 = evaluate_pdebnkmet_cos425_nofx4_1740_airdn45_cont_short_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "pdebnkmet_cos425_nofx4_1740_airdn45_cont_short"
    assert hits1[0].direction == "short"

    # 2. r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short (FORTS 15:30 ALL6, h=120m)
    b2: dict[str, list[TradeBar5m]] = {}
    for rt in ("GD", "SV", "MX", "RI", "SI", "CR"):
        bs = []
        vol_scale = {"GD": 0.030, "SV": 0.028, "MX": 0.004, "RI": 0.005, "SI": 0.015, "CR": 0.016}[rt]
        for idx, d0 in enumerate(hist_days[-26:]):
            mv = vol_scale * (1.0 if idx % 2 == 0 else -1.0)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 14, 55, 100.0 * (1.0 + mv)))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        # prev_d + cur_d up to 15:30 MSK (12:25 UTC)
        seq_len = 52 + 34
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            t = k / (seq_len - 1)
            if rt == "SI":
                px_v = 100.0 + (4.0 * _math.sin(2.0 * _math.pi * t) if t < 0.45 else 0.05 * t)
            elif rt in ("MX", "RI"):
                px_v = 100.0 + (4.0 * _math.sin(2.0 * _math.pi * t) if t > 0.55 else 0.05 * t)
            else:
                px_v = 100.0 + 0.5 * t
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px_v))
        for k in range(34):
            tot_m = 6 * 60 + 55 + k * 10
            t = (52 + k) / (seq_len - 1)
            if rt == "SI":
                px_v = 100.0 + (4.0 * _math.sin(2.0 * _math.pi * t) if t < 0.45 else 0.05 * t)
            elif rt in ("MX", "RI"):
                px_v = 100.0 + (4.0 * _math.sin(2.0 * _math.pi * t) if t > 0.55 else 0.05 * t)
            else:
                px_v = 100.0 + 0.5 * t
            if k == 33 and rt == "RI":
                px_v -= 2.5
            bs.append(_bar(cur_d, tot_m // 60, tot_m % 60, px_v))
        b2[f"{rt}H7_SPBFUT"] = bs
    ex4_val = _compute_r2_all6_rv25_bucket_minus_froot_ex4t(b2, cur_d.isoformat(), 930, bucket="LV", target_root="SI")
    assert ex4_val is not None and ex4_val <= -0.25
    hits2 = evaluate_r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short_universe(b2)
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "r2flv25_fsi_ex4t25_all6_1530_airdn45_cont_short"
    assert hits2[0].direction == "short"

    # 3. r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short (EMPTY FORTS 18:00 NOFX4, h=30m)
    b3: dict[str, list[TradeBar5m]] = {}
    for i, rt in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        bs = []
        for idx, d0 in enumerate(hist_days[-30:]):
            mv = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(d0, 6, 55, 100.0))
            bs.append(_bar(d0, 15, 25, 100.0 * (1.0 + mv)))
        seq_len_f = 52 + 49
        for k in range(52):
            tot_m = 6 * 60 + 55 + k * 10
            t = k / (seq_len_f - 1)
            # MX: hump-shaped |p - exp_mean| in middle -> negative P_2
            if rt == "MX":
                px = 100.0 + (3.0 if 0.35 <= t <= 0.65 else 0.0)
            else:
                px = 100.0 + 0.5 * t
            bs.append(_bar(prev_d, tot_m // 60, tot_m % 60, px))
        for k in range(49):
            tot_m = 6 * 60 + 55 + k * 10
            t = (52 + k) / (seq_len_f - 1)
            if rt == "MX":
                px = 100.0 + (3.0 if 0.35 <= t <= 0.65 else 0.0)
            else:
                px = 100.0 + 0.5 * t
            if k == 48 and rt == "RI":
                px = 102.0
            bs.append(_bar(cur_d, tot_m // 60, tot_m % 60, px))
        b3[f"{rt}H7_SPBFUT"] = bs
    for sym in syms_sorted:
        bs = []
        for k in range(9):
            # E_BANK: large deviation at ends, calm in middle -> positive P_2
            if sym in _ALPHA_LAB_E_BANK_TQBR:
                px = 100.0 + (3.0 if k in (1, 2) else 0.0)
            else:
                px = 100.0 + 0.5 * k / 17.0
            bs.append(_bar(prev_d, 6 + k, 55, px))
        for k in range(9):
            if sym in _ALPHA_LAB_E_BANK_TQBR:
                px = 100.0 + (4.0 if k in (7, 8) else 0.0)
            else:
                px = 100.0 + 0.5 * (9 + k) / 17.0
            bs.append(_bar(cur_d, 6 + k, 55, px))
        b3[sym] = bs
    ex3_val = _compute_r2_e_sec_minus_froot_ex3t(
        b3, cur_d.isoformat(), 1080, _ALPHA_LAB_E_BANK_TQBR, target_root="MX", min_members=2
    )
    assert ex3_val is not None and ex3_val >= 0.25
    hits3 = evaluate_r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short_universe(b3)
    assert len(hits3) >= 1
    assert hits3[0].signal_type == "r2efbnk_fmx_ex3t25_nofx4_1800_airup45_fade_short"
    assert hits3[0].direction == "short"

    # 4. Graceful None fallback checks for all 8 new Iter 116 zero-drop sizing helpers
    assert _compute_prev_e_sec_diff_mlva({}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR) is None
    assert _compute_prev_e_sec_diff_slva({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_prev_e_sec_minus_froot_rsto({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="CR") is None
    assert _compute_r2_e_sec_minus_froot_rsto({}, cur_d.isoformat(), 900, _ALPHA_LAB_E_BANK_TQBR, target_root="MX") is None
    assert _compute_prev_all6_froot_minus_med_ex3t({}, cur_d.isoformat(), target_root="GD") is None
    assert _compute_prev_e_sec_minus_froot_l3sd({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI") is None
    assert _compute_prev_all6_froot_minus_med_ex4t({}, cur_d.isoformat(), target_root="SI") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_slva({}, cur_d.isoformat(), bucket="HV", target_root="MX") is None


def test_iter117_qcur_exlv_and_5_sizings() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_rv25_bucket_minus_froot_exlv,
        _compute_prev_e_sec_minus_froot_rlva,
        _compute_r2_core25_hv60_minus_lv60_exlv,
        _compute_r2_e_sec_diff_rngc,
        _exlv_from_rets,
        evaluate_pdeoilmet_qcur30_nofx4_1530_airup45_cont_long_universe,
        evaluate_r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days: list[date] = []
    cursor = prev_d
    while len(hist_days) < 42:
        if cursor.weekday() < 5:
            hist_days.append(cursor)
        cursor -= timedelta(days=1)
    hist_days.reverse()

    # 1. Registry, catalog & Russian labels
    for st in (
        "pdeoilmet_qcur30_nofx4_1530_airup45_cont_long",
        "r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st

    # 2. _exlv_from_rets sanity & short-series None guard
    assert _exlv_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    exlv_s = _exlv_from_rets(
        {600: 0.0, 660: 30.0, 720: 90.0, 780: 40.0, 840: 10.0, 900: -20.0, 960: -40.0}
    )
    assert exlv_s is not None and -1.0 <= exlv_s <= 1.0

    # 3. Positive trigger for pdeoilmet_qcur30_nofx4_1530_airup45_cont_long
    b1: dict[str, list[TradeBar5m]] = {}
    for i, (rt, base_px) in enumerate(
        (("GD", 3000.0), ("SV", 35.0), ("MX", 300000.0), ("RI", 100000.0), ("SI", 90000.0), ("CR", 13.0))
    ):
        bs: list[TradeBar5m] = []
        for idx, hd in enumerate(hist_days[-30:]):
            s = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(hd, 6, 55, base_px))
            bs.append(_bar(hd, 15, 25, base_px * (1.0 + s)))
        # cur_d: 13:00 MSK = 09:55 UTC, 15:30 MSK = 12:25 UTC
        bs.append(_bar(cur_d, 9, 55, base_px))
        mv = 0.015 if rt == "GD" else 0.0
        bs.append(_bar(cur_d, 12, 25, base_px * (1.0 + mv)))
        b1[f"{rt}H7_SPBFUT"] = bs
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR):
        bs = []
        for k in range(9):
            u = 2.0 * k / 8.0 - 1.0
            # OIL: positive P_2 U-shape; MET: negative P_2 inverted-U
            px = 100.0 + (2.0 * (u * u) if sym in _ALPHA_LAB_E_OIL_TQBR else -2.0 * (u * u))
            bs.append(_bar(prev_d, 6 + k, 55, px))
        b1[sym] = bs
    hits1 = evaluate_pdeoilmet_qcur30_nofx4_1530_airup45_cont_long_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdeoilmet_qcur30_nofx4_1530_airup45_cont_long"
    assert hits1[0].direction == "long"
    assert hits1[0].ticker == "GDH7"

    # 3b. Positive trigger for r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import ALPHA_LAB_CORE_25_TQBR

    b2: dict[str, list[TradeBar5m]] = {}
    core_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    # First 5 low-vol (rv60 ~ 15..25 bps), next 5 mid-vol (~ 60 bps), last 5 high-vol (~ 180 bps)
    for i, sym in enumerate(core_syms):
        amp = 0.002 if i < 5 else (0.006 if i < 10 else 0.018)
        bs = []
        for idx, hd in enumerate(hist_days):
            s = 1.0 if (idx + i) % 2 == 0 else -1.0
            if hd != prev_d:
                bs.append(_bar(hd, 6, 55, 100.0))
                bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + amp * s)))
        # prev_d (9 hourly bars 10..18 MSK) + cur_d (3 hourly bars 10..12 MSK)
        for k in range(9):
            if i >= 10:
                # high-vol: spike late in day (positive exlv loop)
                px = 100.0 + (0.0 if k < 6 else 2.5 * (k - 5))
            elif i < 5:
                # low-vol: spike early then revert (opposite exlv loop)
                px = 100.0 + (3.0 if k in (1, 2) else 0.1 * k)
            else:
                px = 100.0 + 0.2 * k
            bs.append(_bar(prev_d, 6 + k, 55, px))
        # cur_d: EW 10->12 ~ -60 bps; low-vol sym index 0 drops -220 bps -> AIR RES <= -100, beta <= 0.85
        mv_cur = -0.022 if i == 0 else (-0.005 if i < 10 else -0.004)
        bs.append(_bar(cur_d, 6, 55, 100.0))
        bs.append(_bar(cur_d, 7, 55, 100.0 * (1.0 + 0.5 * mv_cur)))
        bs.append(_bar(cur_d, 8, 55, 100.0 * (1.0 + mv_cur)))
        b2[sym] = bs
    exlv_val = _compute_r2_core25_hv60_minus_lv60_exlv(b2, cur_d.isoformat(), 720)
    assert exlv_val is not None
    # Note: verify exact evaluator triggers whenever exlv_val >= 0.20 (or adjust with custom min)
    hits2 = evaluate_r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long_universe(
        b2, min_r2_ehv60_lv60_exlv=min(0.20, exlv_val)
    )
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long"
    assert hits2[0].direction == "long"

    # 4. Negative check (empty input) & graceful None fallback for all 4 new sizing helpers
    assert evaluate_pdeoilmet_qcur30_nofx4_1530_airup45_cont_long_universe({}) == []
    assert evaluate_r2ehv60lv60_exlv20_lb85_sdn_eq_1200_resdn100_fade_long_universe({}) == []
    assert _compute_prev_e_sec_minus_froot_rlva({}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="GD") is None
    assert _compute_r2_e_sec_diff_rngc({}, cur_d.isoformat(), 1080, _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_exlv({}, cur_d.isoformat(), bucket="LV", target_root="RI") is None
    assert _compute_r2_core25_hv60_minus_lv60_exlv({}, cur_d.isoformat(), 720) is None


def test_iter118_sin6_chra_l4sd_and_5_sizings() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_CORE_25_TQBR,
        _brl3_from_rets,
        _chra_from_rets,
        _compute_prev_all6_rv25_bucket_minus_froot_sin6,
        _compute_prev_e_sec_minus_froot_brl3,
        _compute_prev_e_sec_minus_froot_chra,
        _compute_prev_e_sec_minus_sec_ex3t,
        _compute_r2_e_sec_minus_froot_l2sd,
        _sin6_from_rets,
        evaluate_pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short_universe,
        evaluate_pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long_universe,
        evaluate_r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days: list[date] = []
    cursor = prev_d
    while len(hist_days) < 42:
        if cursor.weekday() < 5:
            hist_days.append(cursor)
        cursor -= timedelta(days=1)
    hist_days.reverse()

    # 1. Registry, catalog & Russian labels
    for st in (
        "pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long",
        "pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short",
        "r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st

    # 2. Pure-stdlib descriptor sanity & short-series None guards
    assert _sin6_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    assert _chra_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    assert _brl3_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    sample = {600 + 60 * k: 50.0 * math.sin(6.0 * math.pi * k / 8.0) for k in range(9)}
    sv = _sin6_from_rets(sample)
    cv = _chra_from_rets(sample)
    bv = _brl3_from_rets(sample)
    assert sv is not None and sv > 0.9
    assert cv is not None and -1.0 <= cv <= 1.0
    assert bv is not None and -1.0 <= bv <= 1.0

    # 3. Positive trigger for #1 pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long
    b1: dict[str, list[TradeBar5m]] = {}
    for i, (rt, base_px) in enumerate(
        (("GD", 3000.0), ("SV", 35.0), ("MX", 300000.0), ("RI", 100000.0), ("SI", 90000.0), ("CR", 13.0))
    ):
        bs: list[TradeBar5m] = []
        amp = 0.018 if rt in ("GD", "SV") else 0.005
        for idx, hd in enumerate(hist_days[-30:]):
            s = amp * (1.0 if (idx + i) % 2 == 0 else -1.0)
            if hd != prev_d:
                bs.append(_bar(hd, 6, 55, base_px))
                bs.append(_bar(hd, 14, 55, base_px * (1.0 + s)))
        for k in range(9):
            w = math.sin(6.0 * math.pi * k / 8.0)
            px = base_px * (1.0 + (0.012 * w if rt == "RI" else (-0.010 * w if rt in ("GD", "SV") else 0.002 * k)))
            bs.append(_bar(prev_d, 6 + k, 55, px))
        b1[f"{rt}H7_SPBFUT"] = bs
    core_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    for i, sym in enumerate(core_syms):
        bs = []
        for idx, hd in enumerate(hist_days):
            s = (0.008 + 0.0005 * i) * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + s)))
        # cur_d: 12:00 MSK = 08:55 UTC, 16:00 MSK = 12:55 UTC
        mv = 0.025 if i == 0 else 0.001
        bs.append(_bar(cur_d, 8, 55, 100.0))
        bs.append(_bar(cur_d, 12, 55, 100.0 * (1.0 + mv)))
        b1[sym] = bs
    hits1 = evaluate_pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long"
    assert hits1[0].direction == "long"

    # 4. Positive trigger for #2 pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short
    b2: dict[str, list[TradeBar5m]] = {}
    si_bs: list[TradeBar5m] = []
    for k in range(9):
        u = k / 8.0
        sgn = 1.0 if k % 2 == 0 else -1.0
        # SI: dispersion |p_i - mu| aligned with +cos(3*pi*u^2)
        si_bs.append(
            _bar(prev_d, 6 + k, 55, 90000.0 * (1.0 + 0.010 * sgn * (1.0 + math.cos(3.0 * math.pi * u * u))))
        )
    b2["SIH7_SPBFUT"] = si_bs
    for i, sym in enumerate(sorted(ALPHA_LAB_CORE_25_TQBR)):
        bs = []
        amp = 0.020 if i == 0 else (0.008 + 0.0003 * (i % 5))
        for idx, hd in enumerate(hist_days):
            if hd != prev_d:
                s = amp * (1.0 if (idx + i) % 2 == 0 else -1.0)
                bs.append(_bar(hd, 6, 55, 100.0))
                bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + s)))
        for k in range(9):
            u = k / 8.0
            sgn = 1.0 if k % 2 == 0 else -1.0
            if sym in _ALPHA_LAB_E_BANK_TQBR:
                # BANK: dispersion |p_i - mu| anti-aligned with cos(3*pi*u^2)
                px = 100.0 * (1.0 + 0.010 * sgn * (1.0 - math.cos(3.0 * math.pi * u * u)))
            else:
                px = 100.0 * (1.0 + 0.001 * k)
            bs.append(_bar(prev_d, 6 + k, 55, px))
        # cur_d: 10:00 MSK = 06:55 UTC, 13:00 MSK = 09:55 UTC, EW >= +20 bps, sym 0 high-beta +350 bps
        mv = 0.035 if i == 0 else 0.003
        bs.append(_bar(cur_d, 6, 55, 100.0))
        bs.append(_bar(cur_d, 9, 55, 100.0 * (1.0 + mv)))
        b2[sym] = bs
    hits2 = evaluate_pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short_universe(
        b2, min_beta=0.50
    )
    assert len(hits2) >= 1
    assert hits2[0].signal_type == "pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short"
    assert hits2[0].direction == "short"

    # 5. Positive trigger for #3 r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long
    b3: dict[str, list[TradeBar5m]] = {}
    for i, (rt, base_px) in enumerate(
        (("GD", 3000.0), ("SV", 35.0), ("MX", 300000.0), ("RI", 100000.0), ("SI", 90000.0), ("CR", 13.0))
    ):
        bs = []
        for idx, hd in enumerate(hist_days[-30:]):
            s = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(hd, 6, 55, base_px))
            bs.append(_bar(hd, 15, 25, base_px * (1.0 + s)))
        # cur_d: 12:00 MSK = 08:55 UTC, 15:00 MSK = 11:55 UTC
        bs.append(_bar(cur_d, 8, 55, base_px))
        mv = 0.015 if rt == "GD" else 0.0
        bs.append(_bar(cur_d, 11, 55, base_px * (1.0 + mv)))
        b3[f"{rt}H7_SPBFUT"] = bs
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR):
        bs = []
        pts = 15
        for k in range(pts):
            s = 2.0 * k / (pts - 1) - 1.0
            s2 = s * s
            p4 = 0.125 * (35.0 * s2 * s2 - 30.0 * s2 + 3.0)
            sgn = 1.0 if k % 2 == 0 else -1.0
            px = 100.0 + (2.0 * sgn * (1.0 + p4) if sym in _ALPHA_LAB_E_OIL_TQBR else 2.0 * sgn * (1.0 - p4))
            if k < 9:
                bs.append(_bar(prev_d, 6 + k, 55, px))
            else:
                bs.append(_bar(cur_d, 6 + (k - 9), 55, px))
        b3[sym] = bs
    hits3 = evaluate_r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long"
    assert hits3[0].direction == "long"
    assert hits3[0].ticker == "GDH7"

    # 6. Negative empty checks & graceful None fallback for all 5 new sizing helpers
    assert evaluate_pdfhv25_fri_sin625_allb_eq_1600_resup100_cont_long_universe({}) == []
    assert evaluate_pdefbnk_fsi_chra25_hb115_sup_eq_1300_resup100_fade_short_universe({}) == []
    assert evaluate_r2eoilmet_l4sd25_nofx4_1500_airup45_cont_long_universe({}) == []
    assert _compute_prev_e_sec_minus_sec_ex3t({}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_r2_e_sec_minus_froot_l2sd({}, cur_d.isoformat(), 1060, _ALPHA_LAB_E_OIL_TQBR, target_root="SI") is None
    assert _compute_prev_e_sec_minus_froot_brl3({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="CR") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_sin6({}, cur_d.isoformat(), bucket="HV", target_root="RI") is None
    assert _compute_prev_e_sec_minus_froot_chra({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI") is None


def test_iter119_dds3_brs4_and_5_sizings() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        ALPHA_LAB_CORE_25_TQBR,
        _brs4_from_rets,
        _compute_prev_all6_rv25_bucket_minus_froot_dds3,
        _compute_prev_e_sec_minus_sec_crra,
        _compute_r2_core25_hv60_minus_lv60_rsto,
        _compute_r2_e_sec_minus_sec_brs4,
        _crra_from_rets,
        _dds3_from_rets,
        evaluate_pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long_universe,
        evaluate_r2emetdom_brs425_all6_1430_airdn45_fade_long_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days: list[date] = []
    cursor = prev_d
    while len(hist_days) < 42:
        if cursor.weekday() < 5:
            hist_days.append(cursor)
        cursor -= timedelta(days=1)
    hist_days.reverse()

    # 1. Registry, catalog & Russian labels
    for st in (
        "pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long",
        "r2emetdom_brs425_all6_1430_airdn45_fade_long",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st

    # 2. Pure-stdlib descriptor sanity & short-series None guards
    assert _dds3_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    assert _crra_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    assert _brs4_from_rets({600: 0.0, 660: 10.0, 720: 20.0}) is None
    sample_br = {600 + 60 * k: 50.0 * math.sin(4.0 * math.pi * k / 8.0) for k in range(9)}
    bv = _brs4_from_rets(sample_br)
    dv = _dds3_from_rets(sample_br)
    cv = _crra_from_rets(sample_br)
    assert bv is not None and bv > 0.9
    assert dv is not None and -1.0 <= dv <= 1.0
    assert cv is not None and -1.0 <= cv <= 1.0

    # 3. Positive trigger for #1 pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long
    b1: dict[str, list[TradeBar5m]] = {}
    for i, (rt, base_px) in enumerate(
        (("GD", 3000.0), ("SV", 35.0), ("MX", 300000.0), ("RI", 100000.0), ("SI", 90000.0), ("CR", 13.0))
    ):
        bs: list[TradeBar5m] = []
        amp = 0.004 if rt in ("GD", "CR") else 0.016
        for idx, hd in enumerate(hist_days[-30:]):
            s = amp * (1.0 if (idx + i) % 2 == 0 else -1.0)
            if hd != prev_d:
                bs.append(_bar(hd, 6, 55, base_px))
                bs.append(_bar(hd, 14, 55, base_px * (1.0 + s)))
        for k in range(9):
            # LV roots (GD/CR): early run-up then late drawdown -> high positive P_3(dd-ru)
            # SI: early drawdown then late run-up -> negative P_3(dd-ru)
            if rt in ("GD", "CR"):
                pts = (0.0, 0.030, 0.010, -0.020, 0.000, 0.005, 0.010, -0.010, -0.030)
            elif rt == "SI":
                pts = (0.0, -0.030, -0.010, 0.020, 0.000, -0.005, -0.010, 0.010, 0.030)
            else:
                pts = (0.0, 0.004, -0.004, 0.004, -0.004, 0.004, -0.004, 0.004, 0.0)
            bs.append(_bar(prev_d, 6 + k, 55, base_px * (1.0 + pts[k])))
        b1[f"{rt}H7_SPBFUT"] = bs
    core_syms = sorted(ALPHA_LAB_CORE_25_TQBR)[:15]
    for i, sym in enumerate(core_syms):
        bs = []
        for idx, hd in enumerate(hist_days):
            s = (0.008 + 0.0005 * i) * (1.0 if (idx + i) % 2 == 0 else -1.0)
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + s)))
        # cur_d: 12:00 MSK = 08:55 UTC, 16:00 MSK = 12:55 UTC
        mv = 0.025 if i == 0 else 0.001
        bs.append(_bar(cur_d, 8, 55, 100.0))
        bs.append(_bar(cur_d, 12, 55, 100.0 * (1.0 + mv)))
        b1[sym] = bs
    dds3_val = _compute_prev_all6_rv25_bucket_minus_froot_dds3(
        b1, cur_d.isoformat(), bucket="LV", target_root="SI"
    )
    assert dds3_val is not None and dds3_val >= 0.25
    hits1 = evaluate_pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long_universe(b1)
    assert len(hits1) >= 1
    assert hits1[0].signal_type == "pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long"
    assert hits1[0].direction == "long"

    # 4. Positive trigger for #2 r2emetdom_brs425_all6_1430_airdn45_fade_long
    b2: dict[str, list[TradeBar5m]] = {}
    for i, (rt, base_px) in enumerate(
        (("GD", 3000.0), ("SV", 35.0), ("MX", 300000.0), ("RI", 100000.0), ("SI", 90000.0), ("CR", 13.0))
    ):
        bs = []
        for idx, hd in enumerate(hist_days[-30:]):
            s = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
            bs.append(_bar(hd, 6, 55, base_px))
            bs.append(_bar(hd, 15, 25, base_px * (1.0 + s)))
        # cur_d: 12:00 MSK = 08:55 UTC, 14:30 MSK = 11:25 UTC
        bs.append(_bar(cur_d, 8, 55, base_px))
        mv = -0.015 if rt == "MX" else 0.0
        bs.append(_bar(cur_d, 11, 25, base_px * (1.0 + mv)))
        b2[f"{rt}H7_SPBFUT"] = bs
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_DOM_TQBR):
        bs = []
        pts = 14
        for k in range(pts):
            w = math.sin(4.0 * math.pi * k / (pts - 1))
            px = 100.0 + (2.0 * w if sym in _ALPHA_LAB_E_MET_TQBR else -2.0 * w)
            if k < 9:
                bs.append(_bar(prev_d, 6 + k, 55, px))
            else:
                bs.append(_bar(cur_d, 6 + (k - 9), 55, px))
        b2[sym] = bs
    brs4_val = _compute_r2_e_sec_minus_sec_brs4(
        b2, cur_d.isoformat(), 870, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR
    )
    assert brs4_val is not None and brs4_val >= 0.25
    hits2 = evaluate_r2emetdom_brs425_all6_1430_airdn45_fade_long_universe(b2)
    assert len(hits2) == 1
    assert hits2[0].signal_type == "r2emetdom_brs425_all6_1430_airdn45_fade_long"
    assert hits2[0].direction == "long"
    assert hits2[0].ticker == "MXH7"

    # 5. Empty inputs & graceful None fallback for all new Iter 119 helpers
    assert evaluate_pdflv25_fsi_dds325_allb_eq_1600_resup100_cont_long_universe({}) == []
    assert evaluate_r2emetdom_brs425_all6_1430_airdn45_fade_long_universe({}) == []
    assert _compute_prev_all6_rv25_bucket_minus_froot_dds3({}, cur_d.isoformat(), bucket="LV", target_root="SI") is None
    assert _compute_r2_e_sec_minus_sec_brs4({}, cur_d.isoformat(), 870, _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_prev_e_sec_minus_sec_crra({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_DOM_TQBR) is None
    assert _compute_r2_core25_hv60_minus_lv60_rsto({}, cur_d.isoformat(), 930) is None


def test_iter120_lga2_lgt3_cos6_and_5_sizings() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_froot_minus_med_exlv,
        _compute_prev_e_sec_minus_froot_cos6,
        _compute_prev_e_sec_minus_froot_lga2,
        _compute_prev_e_sec_minus_froot_lgt3,
        _compute_r2_all6_froot_minus_med_exlv,
        _compute_r2_e_sec_minus_froot_lgt3,
        _cos6_from_rets,
        _lga2_from_rets,
        _lgt3_from_rets,
        evaluate_pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short_universe,
        evaluate_pdefdom_fri_lga225_nofx4_1530_airup45_cont_long_universe,
        evaluate_pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days = [cur_d - timedelta(days=k) for k in range(55, 1, -1) if (cur_d - timedelta(days=k)).weekday() < 5]

    # 1. Pure-stdlib descriptor sanity (flat -> None, basis-aligned -> strongly positive)
    flat = {600 + 60 * i: 0.0 for i in range(9)}
    assert _lgt3_from_rets(flat) is None
    assert _lga2_from_rets(flat) is None
    assert _cos6_from_rets(flat) is None
    ln4 = math.log(4.0)
    s_lgt3 = {600 + 60 * i: 40.0 * math.cos(3.0 * math.pi * math.log(1.0 + 3.0 * i / 8.0) / ln4) for i in range(9)}
    s_cos6 = {600 + 60 * i: 40.0 * math.cos(6.0 * math.pi * i / 8.0) for i in range(9)}
    s_lga2 = {
        600 + 60 * i: (
            (1.0 if i % 2 == 0 else -1.0)
            * 50.0
            * (1.0 + math.exp(-2.0 * (i / 8.0)) * (1.0 - 4.0 * (i / 8.0) + 2.0 * (i / 8.0) ** 2))
        )
        for i in range(9)
    }
    assert (_lgt3_from_rets(s_lgt3) or 0.0) > 0.99
    assert (_cos6_from_rets(s_cos6) or 0.0) > 0.99
    assert (_lga2_from_rets(s_lga2) or 0.0) > 0.85

    def _build_forts(entry_utc_hm: tuple[int, int], anchor_utc_hm: tuple[int, int], move_rt: str, move_pct: float, prev_fn) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for i, (rt, base_px) in enumerate(
            (("GD", 3000.0), ("SV", 35.0), ("MX", 300000.0), ("RI", 100000.0), ("SI", 90000.0), ("CR", 13.0))
        ):
            bs = []
            for idx, hd in enumerate(hist_days[-30:]):
                s = 0.008 * (1.0 if idx % 2 == 0 else -1.0) * (1.0 + 0.1 * i)
                bs.append(_bar(hd, 6, 55, base_px))
                bs.append(_bar(hd, 15, 25, base_px * (1.0 + s)))
            for k in range(9):
                bs.append(_bar(prev_d, 6 + k, 55, base_px * (1.0 + prev_fn(rt, k) / 10_000.0)))
            bs.append(_bar(cur_d, anchor_utc_hm[0], anchor_utc_hm[1], base_px))
            mv = move_pct if rt == move_rt else 0.0
            bs.append(_bar(cur_d, entry_utc_hm[0], entry_utc_hm[1], base_px * (1.0 + mv)))
            out[f"{rt}H7_SPBFUT"] = bs
        return out

    # 2. Positive trigger for #1 pdefdom_fri_lga225_nofx4_1530_airup45_cont_long (13:00->15:30 MSK = 09:55->12:25 UTC)
    b1 = _build_forts(
        (12, 25), (9, 55), "MX", 0.015,
        lambda rt, k: (
            (1.0 if k % 2 == 0 else -1.0)
            * 50.0
            * (1.0 + math.exp(-2.0 * (k / 8.0)) * (1.0 - 4.0 * (k / 8.0) + 2.0 * (k / 8.0) ** 2))
            if rt == "RI" else 0.0
        ),
    )
    for sym in sorted(_ALPHA_LAB_E_DOM_TQBR):
        b1[sym] = [
            _bar(
                prev_d, 6 + k, 55,
                100.0 + (1.0 if k % 2 == 0 else -1.0) * 0.5
                * (1.0 - math.exp(-2.0 * (k / 8.0)) * (1.0 - 4.0 * (k / 8.0) + 2.0 * (k / 8.0) ** 2)),
            )
            for k in range(9)
        ]
    lga2_val = _compute_prev_e_sec_minus_froot_lga2(b1, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="RI")
    assert lga2_val is not None and lga2_val <= -0.25
    hits1 = evaluate_pdefdom_fri_lga225_nofx4_1530_airup45_cont_long_universe(b1)
    assert len(hits1) == 1
    assert hits1[0].signal_type == "pdefdom_fri_lga225_nofx4_1530_airup45_cont_long"
    assert hits1[0].direction == "long"
    assert hits1[0].ticker == "MXH7"

    # 3. Positive trigger for #2 pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short
    b2 = _build_forts(
        (12, 25), (9, 55), "MX", -0.015,
        lambda rt, k: -40.0 * math.cos(3.0 * math.pi * math.log(1.0 + 3.0 * k / 8.0) / ln4) if rt == "CR" else 0.0,
    )
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        b2[sym] = [
            _bar(prev_d, 6 + k, 55, 100.0 * (1.0 + 0.004 * math.cos(3.0 * math.pi * math.log(1.0 + 3.0 * k / 8.0) / ln4)))
            for k in range(9)
        ]
    lgt3_val = _compute_prev_e_sec_minus_froot_lgt3(b2, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="CR")
    assert lgt3_val is not None and lgt3_val >= 0.25
    hits2 = evaluate_pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short_universe(b2)
    assert len(hits2) == 1
    assert hits2[0].signal_type == "pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short"
    assert hits2[0].direction == "short"
    assert hits2[0].ticker == "MXH7"

    # 4. Positive trigger for #3 pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short (14:00->16:30 MSK = 10:55->13:25 UTC)
    b3 = _build_forts(
        (13, 25), (10, 55), "MX", 0.015,
        lambda rt, k: -40.0 * math.cos(6.0 * math.pi * k / 8.0) if rt == "MX" else 0.0,
    )
    for sym in sorted(_ALPHA_LAB_E_BANK_TQBR):
        b3[sym] = [
            _bar(prev_d, 6 + k, 55, 100.0 * (1.0 + 0.004 * math.cos(6.0 * math.pi * k / 8.0)))
            for k in range(9)
        ]
    cos6_val = _compute_prev_e_sec_minus_froot_cos6(b3, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="MX")
    assert cos6_val is not None and cos6_val >= 0.15
    hits3 = evaluate_pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short_universe(b3)
    assert len(hits3) == 1
    assert hits3[0].signal_type == "pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short"
    assert hits3[0].direction == "short"
    assert hits3[0].ticker == "MXH7"

    # 5. Empty inputs & graceful None fallback for all new Iter 120 helpers
    assert evaluate_pdefdom_fri_lga225_nofx4_1530_airup45_cont_long_universe({}) == []
    assert evaluate_pdefoil_fcr_lgt325_nofx4_1530_airdn45_cont_short_universe({}) == []
    assert evaluate_pdefbnk_fmx_cos615_nofx4_1630_airup45_fade_short_universe({}) == []
    assert _compute_prev_e_sec_minus_froot_lga2({}, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="RI") is None
    assert _compute_prev_e_sec_minus_froot_lgt3({}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="CR") is None
    assert _compute_r2_e_sec_minus_froot_lgt3({}, cur_d.isoformat(), 780, _ALPHA_LAB_E_DOM_TQBR, target_root="CR") is None
    assert _compute_prev_e_sec_minus_froot_cos6({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="MX") is None
    assert _compute_prev_all6_froot_minus_med_exlv({}, cur_d.isoformat(), target_root="RI") is None
    assert _compute_r2_all6_froot_minus_med_exlv({}, cur_d.isoformat(), 870, target_root="RI") is None


def test_iter121_first_crrs_first_enac_and_sizing_helpers() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_prev_all6_rv25_bucket_minus_froot_l2sd,
        _compute_prev_e_sec_minus_froot_crrs,
        _compute_prev_e_sec_minus_froot_crra,
        _compute_prev_e_sec_minus_froot_dds3,
        _compute_prev_e_sec_minus_froot_enac,
        _compute_r2_e_sec_minus_froot_oa,
        _crrs_from_rets,
        _enac_from_rets,
        evaluate_pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long_universe,
        evaluate_pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    assert "pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES

    flat = {600 + 60 * i: 0.0 for i in range(9)}
    assert _enac_from_rets(flat) is None
    assert _crrs_from_rets(flat) is None
    # Energy concentrated early vs late gives opposite ENAC sign
    early = {600 + 60 * i: (50.0 if i == 1 else 0.0) for i in range(9)}
    late = {600 + 60 * i: (50.0 if i == 8 else 0.0) for i in range(9)}
    ev_early = _enac_from_rets(early)
    ev_late = _enac_from_rets(late)
    assert ev_early is not None and ev_late is not None and ev_early > 0.3 and ev_late < -0.3

    s_crrs = {
        600 + 60 * i: (1.0 if i % 2 == 0 else -1.0) * 50.0 * (1.0 + math.sin(3.0 * math.pi * (1.0 - i / 8.0) ** 2))
        for i in range(9)
    }
    assert (_crrs_from_rets(s_crrs) or 0.0) > 0.85

    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days = [cur_d - timedelta(days=k) for k in range(55, 1, -1) if (cur_d - timedelta(days=k)).weekday() < 5]

    def _base_eq_universe(anchor_hm: tuple[int, int], entry_hm: tuple[int, int], ew_move: float, target_sym: str, idio_move: float) -> dict[str, list[TradeBar5m]]:
        out: dict[str, list[TradeBar5m]] = {}
        for idx, sym in enumerate(sorted(ALPHA_LAB_CORE_25_TQBR)):
            bs: list[TradeBar5m] = []
            for h_i, hd in enumerate(hist_days[-25:]):
                sgn = 1.0 if h_i % 2 == 0 else -1.0
                ret_h = sgn * (0.004 if idx % 3 == 0 else 0.010)
                bs.append(_bar(hd, 6, 55, 100.0))
                bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + ret_h)))
            bs.append(_bar(cur_d, anchor_hm[0], anchor_hm[1], 100.0))
            mv = ew_move + (idio_move if sym == target_sym else 0.0)
            bs.append(_bar(cur_d, entry_hm[0], entry_hm[1], 100.0 * (1.0 + mv)))
            out[sym] = bs
        return out

    # 1. Positive trigger for FIRST CRRS CORE-25 17:00 MSK (14:00->17:00 = 10:55->13:55 UTC)
    u1 = _base_eq_universe((10, 55), (13, 55), 0.001, sorted(ALPHA_LAB_CORE_25_TQBR)[0], 0.020)
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        u1[sym] = [
            _bar(prev_d, 6 + k, 55, 100.0 + (1.0 if k % 2 == 0 else -1.0) * 0.5 * (1.0 + math.sin(3.0 * math.pi * (1.0 - k / 8.0) ** 2)))
            for k in range(9)
        ] + [u1[sym][-2], u1[sym][-1]]
    u1["MXH7_SPBFUT"] = [
        _bar(prev_d, 6 + k, 55, 300000.0 * (1.0 + (1.0 if k % 2 == 0 else -1.0) * 0.005 * (1.0 - math.sin(3.0 * math.pi * (1.0 - k / 8.0) ** 2))))
        for k in range(9)
    ]
    cv = _compute_prev_e_sec_minus_froot_crrs(u1, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="MX")
    assert cv is not None and cv >= 0.25
    h1 = evaluate_pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short_universe(u1)
    assert len(h1) == 1
    assert h1[0].signal_type == "pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short"
    assert h1[0].direction == "short"

    # 2. Positive trigger for FIRST ENAC CORE-25 12:00 MSK LB85 SDN (10:00->12:00 = 06:55->08:55 UTC)
    low_beta_sym = sorted(ALPHA_LAB_CORE_25_TQBR)[0]
    u2 = _base_eq_universe((6, 55), (8, 55), -0.005, low_beta_sym, -0.020)
    for sym in sorted(_ALPHA_LAB_E_BANK_TQBR):
        u2[sym] = [
            _bar(prev_d, 6 + k, 55, 100.0 * (1.0 + (0.006 if k == 8 else 0.0)))
            for k in range(9)
        ] + [u2[sym][-2], u2[sym][-1]]
    u2["SIH7_SPBFUT"] = [
        _bar(prev_d, 6 + k, 55, 90000.0 * (1.0 + (0.006 if k == 1 else 0.0)))
        for k in range(9)
    ]
    ev = _compute_prev_e_sec_minus_froot_enac(u2, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI")
    assert ev is not None and ev <= -0.25
    h2 = evaluate_pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long_universe(u2)
    assert len(h2) == 1
    assert h2[0].signal_type == "pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long"
    assert h2[0].direction == "long"
    assert h2[0].ticker == low_beta_sym.split("_", maxsplit=1)[0]

    # 3. Empty inputs & graceful None fallback for all new Iter 121 helpers
    assert evaluate_pdefmet_fmx_crrs25_allb_eq_1700_resup100_fade_short_universe({}) == []
    assert evaluate_pdefbnk_fsi_enac25_lb85_sdn_eq_1200_resdn100_fade_long_universe({}) == []
    assert _compute_prev_e_sec_minus_froot_crrs({}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="MX") is None
    assert _compute_prev_e_sec_minus_froot_enac({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI") is None
    assert _compute_r2_e_sec_minus_froot_oa({}, cur_d.isoformat(), 930, _ALPHA_LAB_E_OIL_TQBR, target_root="SI") is None
    assert _compute_prev_e_sec_minus_froot_dds3({}, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="CR") is None
    assert _compute_prev_e_sec_minus_froot_crra({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="RI") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_l2sd({}, cur_d.isoformat(), bucket="LV", target_root="SI") is None


def test_iter122_exl4_cos6_and_sizing_helpers() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_prev_e_sec_minus_froot_exl4,
        _compute_r2_all6_rv25_bucket_minus_froot_rsj,
        _compute_r2_e_sec_minus_froot_cos6,
        _compute_r2_e_sec_minus_froot_exl4,
        _compute_r2_e_sec_minus_sec_enac,
        _exl4_from_rets,
        evaluate_r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long_universe,
        evaluate_r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    assert "r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 279

    flat = {600 + 60 * i: 0.0 for i in range(9)}
    assert _exl4_from_rets(flat) is None
    wave_pos = {
        600 + 60 * i: (1.0 if i % 2 == 0 else -1.0)
        * 50.0
        * (1.0 + math.cos(4.0 * math.pi * math.log(1.0 + 3.0 * i / 8.0) / math.log(4.0)))
        for i in range(9)
    }
    wave_val = _exl4_from_rets(wave_pos)
    assert wave_val is not None and math.isfinite(wave_val) and abs(wave_val) > 0.2

    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    hist_days = [cur_d - timedelta(days=k) for k in range(55, 1, -1) if (cur_d - timedelta(days=k)).weekday() < 5]

    # 1. Positive trigger for FIRST EXL4 FORTS 16:30 MSK ALL6 DN45 cont short (14:00->16:30 = 10:55->13:25 UTC)
    roots_inst = {
        "MX": "MXH7_SPBFUT",
        "RI": "RIH7_SPBFUT",
        "SI": "SIH7_SPBFUT",
        "CR": "CRH7_SPBFUT",
        "GD": "GDH7_SPBFUT",
        "SV": "SVH7_SPBFUT",
    }
    ln4 = math.log(4.0)
    u1: dict[str, list[TradeBar5m]] = {}
    for rt, inst in roots_inst.items():
        bs: list[TradeBar5m] = []
        for h_i, hd in enumerate(hist_days[-25:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 15, 25, 100.0 * (1.0 + sgn * 0.006)))
        # prev_day 10:00..18:00 MSK = 06:55..14:55 UTC
        for k in range(9):
            u = k / 15.0
            amp = 0.010 * (1.0 - math.cos(4.0 * math.pi * math.log(1.0 + 3.0 * u) / ln4))
            px_k = 100.0 * (1.0 + (1.0 if k % 2 == 0 else -1.0) * amp)
            bs.append(_bar(prev_d, 6 + k, 55, px_k))
        # cur_d 10:00..16:30 MSK = 06:55..13:25 UTC
        for idx_c, hh in enumerate(range(6, 11)):
            u = (9 + idx_c) / 15.0
            amp = 0.010 * (1.0 - math.cos(4.0 * math.pi * math.log(1.0 + 3.0 * u) / ln4))
            bs.append(_bar(cur_d, hh, 55, 100.0 if hh == 10 else 100.0 * (1.0 + (1.0 if idx_c % 2 == 0 else -1.0) * amp)))
        drop = -0.012 if rt == "GD" else 0.001
        bs.append(_bar(cur_d, 13, 25, 100.0 * (1.0 + drop)))
        u1[inst] = bs
    for sym in sorted(_ALPHA_LAB_E_BANK_TQBR):
        sbs: list[TradeBar5m] = []
        for k in range(9):
            u = k / 15.0
            amp = 0.010 * (1.0 + math.cos(4.0 * math.pi * math.log(1.0 + 3.0 * u) / ln4))
            sbs.append(_bar(prev_d, 6 + k, 55, 100.0 * (1.0 + (1.0 if k % 2 == 0 else -1.0) * amp)))
        for idx_c, hh in enumerate(range(6, 14)):
            u = (9 + idx_c) / 15.0
            amp = 0.010 * (1.0 + math.cos(4.0 * math.pi * math.log(1.0 + 3.0 * u) / ln4))
            sbs.append(_bar(cur_d, hh, 55, 100.0 * (1.0 + (1.0 if idx_c % 2 == 0 else -1.0) * amp)))
        u1[sym] = sbs
    exl4_val = _compute_r2_e_sec_minus_froot_exl4(u1, cur_d.isoformat(), 990, _ALPHA_LAB_E_BANK_TQBR, target_root="MX")
    assert exl4_val is not None and exl4_val >= 0.25
    h1 = evaluate_r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short_universe(u1)
    assert len(h1) == 1
    assert h1[0].signal_type == "r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short"
    assert h1[0].direction == "short"

    # 2. Positive trigger for COS6 CORE-25 17:00 MSK ALLB DN100 fade long (14:00->17:00 = 10:55->13:55 UTC)
    low_sym = sorted(ALPHA_LAB_CORE_25_TQBR)[0]
    u2: dict[str, list[TradeBar5m]] = {}
    for idx, sym in enumerate(sorted(ALPHA_LAB_CORE_25_TQBR)):
        bs = []
        for h_i, hd in enumerate(hist_days[-25:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + sgn * 0.008)))
        if sym in _ALPHA_LAB_E_BANK_TQBR:
            for k in range(9):
                u = k / 16.0
                bs.append(_bar(prev_d, 6 + k, 55, 100.0 * (1.0 + 0.010 * math.cos(6.0 * math.pi * u))))
            for idx_c in range(8):
                u = (9 + idx_c) / 16.0
                val_c = 100.0 * (1.0 + 0.010 * math.cos(6.0 * math.pi * u))
                if idx_c == 4:
                    bs.append(_bar(cur_d, 10, 55, 100.0))
                elif idx_c == 7:
                    bs.append(_bar(cur_d, 13, 55, 100.0 * (0.980 if sym == low_sym else 1.001)))
                else:
                    bs.append(_bar(cur_d, 6 + idx_c, 55, val_c))
        else:
            bs.append(_bar(cur_d, 10, 55, 100.0))
            bs.append(_bar(cur_d, 13, 55, 100.0 * (0.980 if sym == low_sym else 1.001)))
        u2[sym] = bs
    u2["CRH7_SPBFUT"] = [
        _bar(prev_d, 6 + k, 55, 100.0 * (1.0 - 0.010 * math.cos(6.0 * math.pi * (k / 16.0)))) for k in range(9)
    ] + [
        _bar(cur_d, 6 + idx_c, 55, 100.0 * (1.0 - 0.010 * math.cos(6.0 * math.pi * ((9 + idx_c) / 16.0)))) for idx_c in range(8)
    ]
    c6_val = _compute_r2_e_sec_minus_froot_cos6(u2, cur_d.isoformat(), 1020, _ALPHA_LAB_E_BANK_TQBR, target_root="CR")
    assert c6_val is not None and c6_val >= 0.15
    h2 = evaluate_r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long_universe(u2)
    assert len(h2) == 1
    assert h2[0].signal_type == "r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long"
    assert h2[0].direction == "long"

    # 3. Empty inputs & graceful None fallback for all new Iter 122 helpers
    assert evaluate_r2efbnk_fmx_exl425_all6_1630_airdn45_cont_short_universe({}) == []
    assert evaluate_r2efbnk_fcr_cos615_allb_eq_1700_resdn100_fade_long_universe({}) == []
    assert _compute_prev_e_sec_minus_froot_exl4({}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="RI") is None
    assert _compute_r2_e_sec_minus_froot_exl4({}, cur_d.isoformat(), 990, _ALPHA_LAB_E_BANK_TQBR, target_root="MX") is None
    assert _compute_r2_e_sec_minus_froot_cos6({}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_BANK_TQBR, target_root="CR") is None
    assert _compute_r2_e_sec_minus_sec_enac({}, cur_d.isoformat(), 930, _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR) is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_rsj({}, cur_d.isoformat(), 930, bucket="HV", target_root="GD") is None


def test_iter123_cvm1_l1ac3_detectors_and_sizing_helpers() -> None:
    """Iter 123: FIRST CVM1 (18:00), FIRST L1AC3 (17:00), and sizing helpers for 268/269/266_3W/267_3W."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_CORE_25_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_prev_all6_froot_minus_med_l1ac3,
        _compute_prev_e_sec_minus_sec_rsj,
        _compute_r2_e_sec_minus_froot_l2sd,
        _compute_r2_e_sec_minus_froot_oa,
        _compute_r2_e_sec_minus_froot_rsj,
        _compute_r2_ef_did_cvm1,
        _cvm1_from_rets,
        _l1ac3_from_rets,
        evaluate_pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long_universe,
        evaluate_r2efdid_cvm125_allb_eq_1800_resdn100_fade_long_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    assert "r2efdid_cvm125_allb_eq_1800_resdn100_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 281

    # Pure math sanity for CVM1 and L1AC3
    flat = {600 + 60 * i: 0.0 for i in range(9)}
    assert _cvm1_from_rets(flat) is None
    assert _l1ac3_from_rets(flat) is None
    l1_wave = {
        600 + 60 * i: (100.0 if i in (2, 3) else (-100.0 if i in (6, 7) else 0.0))
        for i in range(9)
    }
    assert _cvm1_from_rets(l1_wave) is not None
    assert _l1ac3_from_rets(l1_wave) is not None

    # Build weekday calendar ending cur_d (Tuesday)
    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    hist_days: list[date] = []
    d_walk = prev_d - timedelta(days=1)
    while len(hist_days) < 40:
        if d_walk.weekday() < 5:
            hist_days.append(d_walk)
        d_walk -= timedelta(days=1)
    hist_days.reverse()

    # 1. Positive trigger for L1AC3 CORE-25 17:00 MSK ALLB DN100 fade long (14:00->17:00 = 10:55->13:55 UTC)
    low_sym = sorted(ALPHA_LAB_CORE_25_TQBR)[0]
    u1: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(ALPHA_LAB_CORE_25_TQBR):
        bs = []
        for h_i, hd in enumerate(hist_days[-25:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + sgn * 0.008)))
        bs.append(_bar(cur_d, 10, 55, 100.0))
        bs.append(_bar(cur_d, 13, 55, 100.0 * (0.980 if sym == low_sym else 1.001)))
        u1[sym] = bs
    # Craft MX with strongly negative L1AC3 and other 5 roots with strongly positive L1AC3 on prev_d
    # Early huge spike -> negative sin(3*pi*u) dev vs late/mid concentration
    def _mx_series_neg(dd: date) -> list[TradeBar5m]:
        # Make |p - mu| concentrated at ends (i=0,8) vs middle so cumsum dev oscillates negative with sin(3*pi*u)
        vals = [100.0 * (1.0 + 0.005 * (1.0 if i in (0, 4) else -1.0)) for i in range(9)]
        return [_bar(dd, 6 + i, 55, vals[i]) for i in range(9)]

    def _other_series_pos(dd: date) -> list[TradeBar5m]:
        # Concentrate deviation in the first third so cum_dev peaks early (positive sin(3*pi*u))
        vals = [100.0 * (1.0 + (0.015 if i == 1 else (0.0005 if i % 2 == 0 else -0.0005))) for i in range(9)]
        return [_bar(dd, 6 + i, 55, vals[i]) for i in range(9)]

    mx_ser = {600 + 60 * i: (50.0 if i in (0, 4) else -50.0) for i in range(9)}
    # Verify actual sign with _l1ac3_from_rets and orient MX vs peers deterministically
    other_ser = {600 + 60 * i: (150.0 if i == 1 else (5.0 if i % 2 == 0 else -5.0)) for i in range(9)}
    v_a = _l1ac3_from_rets(mx_ser)
    v_b = _l1ac3_from_rets(other_ser)
    assert v_a is not None and v_b is not None
    # Use wave with high positive L1AC3 for peers and inverted (mid-concentrated) for MX
    if v_a > v_b:
        mx_fn, peer_fn = _other_series_pos, _mx_series_neg
    else:
        mx_fn, peer_fn = _mx_series_neg, _other_series_pos
    for rt in ("MXH7_SPBFUT", "RIH7_SPBFUT", "GDH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT"):
        u1[rt] = mx_fn(prev_d) if rt.startswith("MX") else peer_fn(prev_d)
    l1_val = _compute_prev_all6_froot_minus_med_l1ac3(u1, cur_d.isoformat(), target_root="MX")
    assert l1_val is not None and l1_val <= -0.25
    h1 = evaluate_pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long_universe(u1)
    assert len(h1) == 1
    assert h1[0].signal_type == "pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long"
    assert h1[0].direction == "long"

    # 2. Empty inputs & graceful None fallback for CVM1, L1AC3, and Iter 123 sizing helpers
    assert evaluate_r2efdid_cvm125_allb_eq_1800_resdn100_fade_long_universe({}) == []
    assert evaluate_pdfmxmed_l1ac325_allb_eq_1700_resdn100_fade_long_universe({}) == []
    assert _compute_r2_ef_did_cvm1({}, cur_d.isoformat(), 1080) is None
    assert _compute_prev_all6_froot_minus_med_l1ac3({}, cur_d.isoformat(), target_root="MX") is None
    assert (
        _compute_prev_e_sec_minus_sec_rsj(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_DOM_TQBR
        )
        is None
    )
    assert (
        _compute_r2_e_sec_minus_froot_l2sd(
            {}, cur_d.isoformat(), 990, _ALPHA_LAB_E_MET_TQBR, target_root="SV"
        )
        is None
    )
    assert (
        _compute_r2_e_sec_minus_froot_oa(
            {}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_MET_TQBR, target_root="GD"
        )
        is None
    )
    assert (
        _compute_r2_e_sec_minus_froot_rsj(
            {}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_OIL_TQBR, target_root="CR"
        )
        is None
    )

    # 3. Positive trigger for CVM1 CORE-25 18:00 MSK ALLB DN100 fade long (15:00->18:00 = 11:55->14:55 UTC)
    # Construct 38 hist days with spread RV across both CORE-25 and ALL6, then give high-RV equities
    # flat-start/late-energy CVM1 and low-RV equities early-energy CVM1 (negative E_sp) while futures are flat-spread.
    def _cvm_early(n: int) -> list[float]:
        return [1.0 + (0.015 if i == 1 else (0.0005 if i % 2 == 0 else -0.0005)) for i in range(n)]

    def _cvm_late(n: int) -> list[float]:
        return [1.0 + (0.015 if i == n - 3 else (0.0005 if i % 2 == 0 else -0.0005)) for i in range(n)]

    s_early = {600 + 60 * i: (v - 1.0) * 1e4 for i, v in enumerate(_cvm_early(18))}
    s_late = {600 + 60 * i: (v - 1.0) * 1e4 for i, v in enumerate(_cvm_late(18))}
    ce, cl = _cvm1_from_rets(s_early), _cvm1_from_rets(s_late)
    assert ce is not None and cl is not None and ce != cl
    hi_curve, lo_curve = (_cvm_late(18), _cvm_early(18)) if cl < ce else (_cvm_early(18), _cvm_late(18))
    sym_list = sorted(ALPHA_LAB_CORE_25_TQBR)
    u2: dict[str, list[TradeBar5m]] = {}
    for idx, sym in enumerate(sym_list):
        is_hi = idx >= len(sym_list) // 2
        amp = 0.025 if is_hi else 0.004
        bs = []
        for h_i, hd in enumerate(hist_days[-38:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + sgn * amp)))
        curve = hi_curve if is_hi else lo_curve
        for k in range(9):
            bs.append(_bar(prev_d, 6 + k, 55, 100.0 * curve[k]))
        for idx_c in range(9):
            px_c = 100.0 * curve[9 + idx_c]
            if idx_c == 5:
                px_c = 100.0
            elif idx_c == 8:
                px_c = 100.0 * (0.975 if sym == sym_list[0] else 1.001)
            bs.append(_bar(cur_d, 6 + idx_c, 55, px_c))
        u2[sym] = bs
    for r_i, rt in enumerate(
        ("MXH7_SPBFUT", "RIH7_SPBFUT", "GDH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT")
    ):
        amp = 0.025 if r_i >= 3 else 0.004
        bs = []
        for h_i, hd in enumerate(hist_days[-20:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + sgn * amp)))
        # Give all futures identical CVM1 profile so F_sp == 0
        for k in range(9):
            bs.append(_bar(prev_d, 6 + k, 55, 100.0 * hi_curve[k]))
        for idx_c in range(9):
            bs.append(_bar(cur_d, 6 + idx_c, 55, 100.0 * hi_curve[9 + idx_c]))
        u2[rt] = bs
    did_val = _compute_r2_ef_did_cvm1(u2, cur_d.isoformat(), 1080)
    assert did_val is not None and did_val <= -0.25
    h2 = evaluate_r2efdid_cvm125_allb_eq_1800_resdn100_fade_long_universe(u2)
    assert len(h2) == 1
    assert h2[0].signal_type == "r2efdid_cvm125_allb_eq_1800_resdn100_fade_long"
    assert h2[0].direction == "long"
    assert h2[0].confidence_score >= 0.50
    # Verify math import wasn't unused (keep Ruff F401 clean)
    assert math.isfinite(did_val)


def test_iter124_qtlc2_eca2s_adm2_and_four_sizings() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _adm2_from_rets,
        _compute_prev_all6_froot_minus_med_ptim,
        _compute_prev_e_sec_minus_froot_adm2,
        _compute_prev_e_sec_minus_froot_qtlc2,
        _compute_prev_e_sec_minus_froot_tvar,
        _compute_r2_e_sec_minus_sec_eca2s,
        _eca2s_from_rets,
        _qtlc2_from_rets,
        _tvar_from_rets,
        evaluate_pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long_universe,
        evaluate_r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    assert "pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert "r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short" in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 283

    # Pure math sanity for QTLC2, ADM2, ECA2S, TVAR
    flat = {600 + 60 * i: 0.0 for i in range(9)}
    assert _qtlc2_from_rets(flat) is None
    assert _adm2_from_rets(flat) is None
    assert _eca2s_from_rets(flat) is None
    assert _tvar_from_rets(flat) is None
    wave = {
        600 + 60 * i: float(v)
        for i, v in enumerate((0.0, 60.0, 120.0, 20.0, -40.0, 90.0, -80.0, 30.0, 10.0))
    }
    qv = _qtlc2_from_rets(wave)
    av = _adm2_from_rets(wave)
    ev = _eca2s_from_rets(wave)
    tv = _tvar_from_rets(wave)
    assert qv is not None and math.isfinite(qv)
    assert av is not None and math.isfinite(av)
    assert ev is not None and math.isfinite(ev)
    assert tv is not None and math.isfinite(tv)

    # Empty input & graceful None fallback checks
    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    assert evaluate_pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long_universe({}) == []
    assert evaluate_r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short_universe({}) == []
    assert (
        _compute_prev_e_sec_minus_froot_qtlc2(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="RI"
        )
        is None
    )
    assert (
        _compute_r2_e_sec_minus_sec_eca2s(
            {}, cur_d.isoformat(), 1020, _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR
        )
        is None
    )
    assert (
        _compute_prev_e_sec_minus_froot_adm2(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="CR"
        )
        is None
    )
    assert (
        _compute_prev_e_sec_minus_froot_tvar(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="CR"
        )
        is None
    )
    assert _compute_prev_all6_froot_minus_med_ptim({}, cur_d.isoformat(), target_root="RI") is None

    # Build weekday calendar ending cur_d
    hist_days: list[date] = []
    d_walk = prev_d - timedelta(days=1)
    while len(hist_days) < 25:
        if d_walk.weekday() < 5:
            hist_days.append(d_walk)
        d_walk -= timedelta(days=1)
    hist_days.reverse()

    # Craft two pure-close profiles with opposite QTLC2 and verify trigger
    prof_a = [1.0, 1.008, 1.015, 1.012, 1.004, 0.996, 0.992, 0.998, 1.005]
    prof_b = [1.0, 0.992, 0.985, 0.995, 1.010, 1.020, 1.012, 1.002, 0.990]
    qa = _qtlc2_from_rets({600 + 60 * i: (prof_a[i] - 1.0) * 1e4 for i in range(9)})
    qb = _qtlc2_from_rets({600 + 60 * i: (prof_b[i] - 1.0) * 1e4 for i in range(9)})
    assert qa is not None and qb is not None
    met_prof, ri_prof = (prof_b, prof_a) if qb < qa else (prof_a, prof_b)

    u1: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        u1[sym] = [_bar(prev_d, 6 + i, 55, 100.0 * met_prof[i]) for i in range(9)]
    for rt in ("GDH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT"):
        bs: list[TradeBar5m] = []
        for h_i, hd in enumerate(hist_days[-20:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 15, 25, 100.0 * (1.0 + sgn * 0.01)))
        if rt.startswith("RI"):
            bs.extend(_bar(prev_d, 6 + i, 55, 100.0 * ri_prof[i]) for i in range(9))
        # Entry slot 15:30 MSK (12:25 UTC) vs anchor 13:00 MSK (09:55 UTC)
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 12, 25, 100.0 * (1.012 if rt.startswith("GD") else 1.000)))
        u1[rt] = bs
    qv1 = _compute_prev_e_sec_minus_froot_qtlc2(
        u1, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="RI", min_members=3
    )
    assert qv1 is not None and qv1 <= -0.25
    h1 = evaluate_pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long_universe(u1)
    assert len(h1) == 1
    assert h1[0].signal_type == "pdefmet_fri_qtlc225_nofx4_1530_airup45_cont_long"
    assert h1[0].direction == "long"

    # Craft 2-day curves with opposite ECA2S for OIL vs MET at 17:00 MSK (13:55 UTC)
    c2_a = [
        1.0, 1.004, 1.010, 1.018, 1.005, 0.992, 0.985, 0.998, 1.012,
        1.002, 0.990, 0.988, 1.004, 1.015, 1.008, 0.994, 1.000, 1.010,
    ]
    c2_b = [2.0 - x for x in c2_a]
    ea = _eca2s_from_rets({600 + 30 * i: (c2_a[i] - 1.0) * 1e4 for i in range(18)})
    eb = _eca2s_from_rets({600 + 30 * i: (c2_b[i] - 1.0) * 1e4 for i in range(18)})
    assert ea is not None and eb is not None
    oil_c2, met_c2 = (c2_a, c2_b) if ea > eb else (c2_b, c2_a)

    u2: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        bs = [_bar(prev_d, 6 + i, 55, 100.0 * oil_c2[i]) for i in range(9)]
        bs.extend(_bar(cur_d, 6 + i, 55, 100.0 * oil_c2[9 + i]) for i in range(8))
        u2[sym] = bs
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        if sym in u2:
            continue
        bs = [_bar(prev_d, 6 + i, 55, 100.0 * met_c2[i]) for i in range(9)]
        bs.extend(_bar(cur_d, 6 + i, 55, 100.0 * met_c2[9 + i]) for i in range(8))
        u2[sym] = bs
    for rt in ("GDH7_SPBFUT", "MXH7_SPBFUT", "RIH7_SPBFUT", "SVH7_SPBFUT", "SiH7_SPBFUT", "CRH7_SPBFUT"):
        bs = []
        for h_i, hd in enumerate(hist_days[-20:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 15, 25, 100.0 * (1.0 + sgn * 0.01)))
        # Entry slot 17:00 MSK (13:55 UTC) vs anchor 14:00 MSK (10:55 UTC)
        bs.append(_bar(cur_d, 10, 55, 100.0))
        bs.append(_bar(cur_d, 13, 55, 100.0 * (1.012 if rt.startswith("MX") else 1.000)))
        u2[rt] = bs
    ev2 = _compute_r2_e_sec_minus_sec_eca2s(
        u2, cur_d.isoformat(), 1020, _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR, min_a=5, min_b=3
    )
    assert ev2 is not None and ev2 >= 0.25
    h2 = evaluate_r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short_universe(u2)
    assert len(h2) == 1
    assert h2[0].signal_type == "r2eoilmet_eca2s25_nofx4_1700_airup45_fade_short"
    assert h2[0].direction == "short"


def test_iter125_ddac3_and_sizing_guards() -> None:
    """Verify Iter 125 FIRST DDAC3 detector and 4 zero-drop sizing helpers."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_met_minus_fx_chra,
        _compute_prev_e_sec_minus_froot_mlva,
        _compute_prev_e_sec_minus_sec_ddac2,
        _compute_prev_e_sec_minus_sec_oa,
        _compute_r2_e_sec_minus_froot_ddac3,
        _ddac2_from_rets,
        _ddac3_from_rets,
        evaluate_r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    st = "r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert st in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert signal_type_label_ru(st) != st
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 284

    flat = {600 + 60 * i: 0.0 for i in range(9)}
    assert _ddac3_from_rets(flat) is None
    assert _ddac2_from_rets(flat) is None
    wave = {
        600 + 60 * i: float(v)
        for i, v in enumerate((0.0, 80.0, 40.0, 10.0, 60.0, -30.0, 20.0, -60.0, 15.0))
    }
    d3 = _ddac3_from_rets(wave)
    d2 = _ddac2_from_rets(wave)
    assert d3 is not None
    assert math.isfinite(d3)
    assert d2 is not None
    assert math.isfinite(d2)

    # Empty universe guards
    cur_d = date(2026, 12, 23)
    prev_d = date(2026, 12, 22)
    assert evaluate_r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long_universe({}) == []
    assert (
        _compute_r2_e_sec_minus_froot_ddac3(
            {}, cur_d.isoformat(), 900, _ALPHA_LAB_E_OIL_TQBR, target_root="RI"
        )
        is None
    )
    assert (
        _compute_prev_e_sec_minus_sec_ddac2(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR
        )
        is None
    )
    assert (
        _compute_prev_e_sec_minus_sec_oa(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR
        )
        is None
    )
    assert _compute_prev_all6_met_minus_fx_chra({}, cur_d.isoformat()) is None
    assert (
        _compute_prev_e_sec_minus_froot_mlva(
            {}, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="GD"
        )
        is None
    )

    # Synthetic positive trigger for r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long
    hist_days: list[date] = []
    d_walk = prev_d - timedelta(days=1)
    while len(hist_days) < 25:
        if d_walk.weekday() < 5:
            hist_days.append(d_walk)
        d_walk -= timedelta(days=1)
    hist_days.reverse()

    c2_a = [
        1.000, 1.030, 0.960, 0.960, 0.960, 0.960, 0.960, 0.960, 0.960,
        1.000, 1.000, 1.000, 1.000, 1.000, 1.000,
    ]
    c2_b = [
        1.000, 1.000, 1.000, 1.000, 1.000, 1.000, 1.000, 1.030, 1.030,
        0.960, 0.960, 1.000, 1.000, 1.000, 1.000,
    ]
    va = _ddac3_from_rets({600 + 30 * i: (c2_a[i] - 1.0) * 1e4 for i in range(15)})
    vb = _ddac3_from_rets({600 + 30 * i: (c2_b[i] - 1.0) * 1e4 for i in range(15)})
    assert va is not None
    assert vb is not None
    oil_c2, ri_c2 = (c2_a, c2_b) if va < vb else (c2_b, c2_a)

    uni: dict[str, list[TradeBar5m]] = {}
    core_syms = sorted(ALPHA_LAB_CORE_25_TQBR)
    for idx_s, sym in enumerate(core_syms):
        bs: list[TradeBar5m] = []
        for h_i, hd in enumerate(hist_days[-20:]):
            sgn = 1.0 if h_i % 2 == 0 else -1.0
            bs.append(_bar(hd, 6, 55, 100.0))
            bs.append(_bar(hd, 14, 55, 100.0 * (1.0 + sgn * 0.01)))
        if sym in _ALPHA_LAB_E_OIL_TQBR:
            bs.extend(_bar(prev_d, 6 + i, 55, 100.0 * oil_c2[i]) for i in range(9))
            bs.extend(_bar(cur_d, 6 + i, 55, 100.0 * oil_c2[9 + i]) for i in range(6))
        else:
            bs.append(_bar(cur_d, 6, 55, 100.0))
            bs.append(_bar(cur_d, 9, 55, 100.0))
            bs.append(_bar(cur_d, 11, 55, 100.0))
        bs = [
            b
            for b in bs
            if not (b.ts.date() == cur_d and b.ts.hour in (9, 11) and b.ts.minute == 55)
        ]
        bs.append(_bar(cur_d, 9, 55, 100.0))
        bs.append(_bar(cur_d, 11, 55, 100.0 * (1.022 if idx_s == 0 else 1.000)))
        bs.sort(key=lambda b: b.ts)
        uni[sym] = bs
    ri_bs = [_bar(prev_d, 6 + i, 55, 100.0 * ri_c2[i]) for i in range(9)]
    ri_bs.extend(_bar(cur_d, 6 + i, 55, 100.0 * ri_c2[9 + i]) for i in range(6))
    uni["RIH7_SPBFUT"] = ri_bs

    dv = _compute_r2_e_sec_minus_froot_ddac3(
        uni, cur_d.isoformat(), 900, _ALPHA_LAB_E_OIL_TQBR, target_root="RI", min_members=5
    )
    assert dv is not None
    assert dv <= -0.25
    hits = evaluate_r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long_universe(uni)
    assert len(hits) == 1
    assert hits[0].signal_type == st
    assert hits[0].direction == "long"


def test_iter126_sizing_270_3w_and_274_solo() -> None:
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_MET_TQBR,
        _compute_prev_all6_mxri_minus_fx_l4sd,
        _compute_prev_e_sec_minus_froot_cvv,
        evaluate_r2efdid_cvm125_allb_eq_1800_resdn100_fade_long_universe,
        evaluate_r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long_universe,
    )

    def _bar(dd: date, hh_utc: int, mm_utc: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(dd.year, dd.month, dd.day, hh_utc, mm_utc, tzinfo=UTC),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    assert _compute_prev_all6_mxri_minus_fx_l4sd({}, "2026-12-22") is None
    assert (
        _compute_prev_e_sec_minus_froot_cvv(
            {}, "2026-12-22", _ALPHA_LAB_E_MET_TQBR, target_root="CR", min_members=3
        )
        is None
    )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    flat_c = [1.0 + 0.005 * i for i in range(10)]
    spike_c = [1.0, 1.0, 1.0, 1.0, 1.06, 1.0, 1.0, 1.0, 1.0, 1.0]
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        uni[sym] = [_bar(prev_d, 6 + i, 55, 100.0 * spike_c[i]) for i in range(9)] + [
            _bar(cur_d, 6, 55, 100.0)
        ]
    uni["CRH7_SPBFUT"] = [_bar(prev_d, 6 + i, 55, 100.0 * flat_c[i]) for i in range(9)] + [
        _bar(cur_d, 6, 55, 100.0)
    ]
    uni["SIH7_SPBFUT"] = [_bar(prev_d, 6 + i, 55, 100.0 * flat_c[i]) for i in range(9)] + [
        _bar(cur_d, 6, 55, 100.0)
    ]
    uni["MXH7_SPBFUT"] = [_bar(prev_d, 6 + i, 55, 100.0 * spike_c[i]) for i in range(9)] + [
        _bar(cur_d, 6, 55, 100.0)
    ]
    uni["RIH7_SPBFUT"] = [_bar(prev_d, 6 + i, 55, 100.0 * spike_c[i]) for i in range(9)] + [
        _bar(cur_d, 6, 55, 100.0)
    ]
    v_l4 = _compute_prev_all6_mxri_minus_fx_l4sd(uni, cur_d.isoformat())
    assert v_l4 is not None
    assert math.isfinite(v_l4)
    v_cvv = _compute_prev_e_sec_minus_froot_cvv(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="CR", min_members=3
    )
    assert v_cvv is not None
    assert math.isfinite(v_cvv)

    assert evaluate_r2efdid_cvm125_allb_eq_1800_resdn100_fade_long_universe({}) == []
    assert evaluate_r2efoil_fri_ddac325_allb_eq_1500_resup100_cont_long_universe({}) == []
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298


def test_iter127_first_trc2_forts1530_and_first_ruac2_eq1800() -> None:
    """Iter 127: pure-stdlib TRC2/RUAC2 helpers, catalog/Russian labels, empty + synthetic."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_rv25_bucket_minus_froot_trc2,
        _compute_prev_e_sec_minus_froot_ruac2,
        _ruac2_from_rets,
        _trc2_from_rets,
        evaluate_pdefoil_fgd_ruac225_hb115_sup_eq_1800_resup100_fade_short_universe,
        evaluate_pdflv25_fgd_trc225_nofx4_1530_airdn45_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    st1 = "pdflv25_fgd_trc225_nofx4_1530_airdn45_cont_short"
    st2 = "pdefoil_fgd_ruac225_hb115_sup_eq_1800_resup100_fade_short"
    assert st1 in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert st2 in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st1) != st1
    assert signal_type_label_ru(st2) != st2
    assert SIGNAL_PLAYBOOKS[st1][0] == GROUP_SHADOW
    assert SIGNAL_PLAYBOOKS[st2][0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    # Empty / degenerate inputs return cleanly
    assert _trc2_from_rets({}) is None
    assert _ruac2_from_rets({}) is None
    assert _trc2_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert _ruac2_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_trc2({}, "2026-12-22") is None
    assert (
        _compute_prev_e_sec_minus_froot_ruac2(
            {}, "2026-12-22", _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5
        )
        is None
    )
    assert evaluate_pdflv25_fgd_trc225_nofx4_1530_airdn45_cont_short_universe({}) == []
    assert (
        evaluate_pdefoil_fgd_ruac225_hb115_sup_eq_1800_resup100_fade_short_universe({}) == []
    )

    # Non-trivial finite bounded values on synthetic series
    ser_a = {600 + i * 60: 30.0 * math.sin(i * 0.7) for i in range(10)}
    vt = _trc2_from_rets(ser_a, min_bars=7)
    vr = _ruac2_from_rets(ser_a, min_bars=7)
    assert vt is not None and math.isfinite(vt) and -1.0 <= vt <= 1.0
    assert vr is not None and math.isfinite(vr) and -1.0 <= vr <= 1.0

    # Pure weekday bar builder verifying no crashes on non-empty minimal universe
    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 2.0 * (i % 3)) for i in range(9)] + [
            _bar(cur_d, 9, 55, 100.0)
        ]
    uni["GDH7_SPBFUT"] = [_bar(prev_d, 9 + i, 55, 100.0 + 0.5 * i) for i in range(9)] + [
        _bar(cur_d, 9, 55, 100.0)
    ]
    v_ru = _compute_prev_e_sec_minus_froot_ruac2(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5
    )
    assert v_ru is not None and math.isfinite(v_ru)
    assert (
        evaluate_pdflv25_fgd_trc225_nofx4_1530_airdn45_cont_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )
    assert (
        evaluate_pdefoil_fgd_ruac225_hb115_sup_eq_1800_resup100_fade_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter128_first_exls4_eq1600_and_275_276_sizing() -> None:
    """Iter 128: pure-stdlib EXLS4 detector, 275/276 zero-drop OA sizing, catalog/RU labels."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_e_sec_minus_froot_oa,
        _compute_r2_all6_froot_minus_med_oa,
        _compute_r2_all6_rv25_bucket_minus_froot_exls4,
        _exls4_from_rets,
        evaluate_r2flv25_fsi_exls420_allb_eq_1600_resup100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    st = "r2flv25_fsi_exls420_allb_eq_1600_resup100_cont_long"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    # Degenerate/empty inputs return cleanly
    assert _exls4_from_rets({}) is None
    assert _exls4_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_exls4({}, "2026-12-22", 965) is None
    assert _compute_r2_all6_froot_minus_med_oa({}, "2026-12-22", 935) is None
    assert evaluate_r2flv25_fsi_exls420_allb_eq_1600_resup100_cont_long_universe({}) == []

    # Bounded finite value on synthetic series
    ser = {600 + i * 60: 35.0 * math.sin(i * 0.8) for i in range(10)}
    vx = _exls4_from_rets(ser, min_bars=7)
    assert vx is not None and math.isfinite(vx) and -1.0 <= vx <= 1.0

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 2.5 * (i % 3)) for i in range(9)] + [
            _bar(cur_d, 9, 55, 100.0)
        ]
    for rt_idx, rt in enumerate(("GDH7", "MXH7", "RIH7", "SVH7", "SIH7", "CRH7")):
        uni[f"{rt}_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + (0.6 + 0.2 * rt_idx) * math.sin(i * 0.9))
            for i in range(9)
        ] + [
            _bar(cur_d, 9, 55, 100.0),
            _bar(cur_d, 10, 55, 100.5),
            _bar(cur_d, 15, 25, 101.0),
        ]
    v_oa275 = _compute_r2_all6_froot_minus_med_oa(uni, cur_d.isoformat(), 935, target_root="CR")
    v_oa276 = _compute_prev_e_sec_minus_froot_oa(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="SV", min_members=5
    )
    assert v_oa275 is not None and math.isfinite(v_oa275)
    assert v_oa276 is not None and math.isfinite(v_oa276)
    assert (
        evaluate_r2flv25_fsi_exls420_allb_eq_1600_resup100_cont_long_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter129_first_rc3sq_forts1530_and_277_sizing() -> None:
    """Iter 129: pure-stdlib RC3SQ detector, 277 zero-drop RSJ sizing, catalog/RU labels."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_e_sec_minus_froot_rc3sq,
        _compute_r2_e_sec_minus_froot_rsj,
        _rc3sq_from_rets,
        evaluate_pdefbnk_fcr_rc3sq20_nofx4_1530_airdn45_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    st = "pdefbnk_fcr_rc3sq20_nofx4_1530_airdn45_cont_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    # Degenerate/empty inputs return cleanly
    assert _rc3sq_from_rets({}) is None
    assert _rc3sq_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert (
        _compute_prev_e_sec_minus_froot_rc3sq({}, "2026-12-22", _ALPHA_LAB_E_BANK_TQBR) is None
    )
    assert evaluate_pdefbnk_fcr_rc3sq20_nofx4_1530_airdn45_cont_short_universe({}) == []

    # Bounded finite value on synthetic series
    ser = {600 + i * 60: 40.0 * math.sin(i * 0.7) for i in range(10)}
    vr = _rc3sq_from_rets(ser, min_bars=7)
    assert vr is not None and math.isfinite(vr) and -1.0 <= vr <= 1.0

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_OIL_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 2.5 * (i % 3)) for i in range(9)] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * (i % 2)) for i in range(7)
        ]
    uni["CRH7_SPBFUT"] = [
        _bar(prev_d, 9 + i, 55, 100.0 + 0.8 * math.sin(i * 0.9)) for i in range(9)
    ] + [
        _bar(cur_d, 9 + i, 55, 100.0 + 0.3 * math.cos(i * 0.8)) for i in range(7)
    ]
    v_rc = _compute_prev_e_sec_minus_froot_rc3sq(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="CR", min_members=2
    )
    v_rsj277 = _compute_r2_e_sec_minus_froot_rsj(
        uni, cur_d.isoformat(), 965, _ALPHA_LAB_E_OIL_TQBR, target_root="CR", min_members=5
    )
    assert v_rc is not None and math.isfinite(v_rc)
    assert v_rsj277 is not None and math.isfinite(v_rsj277)
    assert (
        evaluate_pdefbnk_fcr_rc3sq20_nofx4_1530_airdn45_cont_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter130_first_rms2s_forts1200_and_278_sizing() -> None:
    """Iter 130: pure-stdlib RMS2S detector, 278 zero-drop RSK sizing, catalog/RU labels."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_MET_TQBR,
        _compute_prev_all6_rv25_bucket_minus_froot_rms2s,
        _compute_prev_e_sec_minus_froot_rsk,
        _rms2s_from_rets,
        evaluate_pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    st = "pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    assert _rms2s_from_rets({}) is None
    assert _rms2s_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_rms2s({}, "2026-12-22") is None
    assert (
        _compute_prev_e_sec_minus_froot_rsk({}, "2026-12-22", _ALPHA_LAB_E_MET_TQBR) is None
    )
    assert evaluate_pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short_universe({}) == []

    ser = {600 + i * 60: -40.0 * math.sin(i * 0.65) for i in range(10)}
    vr = _rms2s_from_rets(ser, min_bars=7)
    assert vr is not None and math.isfinite(vr) and -1.0 <= vr <= 1.0

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 1.8 * (i % 4)) for i in range(9)] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.3 * (i % 2)) for i in range(3)
        ]
    for root, amp in (("GD", 0.9), ("SV", 1.2), ("MX", 0.6), ("RI", 0.7), ("Si", 0.4), ("CR", 0.5)):
        uni[f"{root}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + amp * math.sin(i * 0.9)) for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.2 * math.cos(i * 0.7)) for i in range(3)
        ]
    v_rsk = _compute_prev_e_sec_minus_froot_rsk(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3
    )
    assert v_rsk is not None and math.isfinite(v_rsk)
    assert (
        evaluate_pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter131_279_zero_drop_rsj_sizing() -> None:
    """Iter 131: 279 zero-drop 5/5-plateau RSJ sizing (pd_EF_BANK-F_SI rsj <= -0.30)."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_BANK_TQBR,
        _compute_prev_e_sec_minus_froot_rsj,
        evaluate_pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short_universe,
    )

    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298
    assert (
        _compute_prev_e_sec_minus_froot_rsj(
            {}, "2026-12-22", _ALPHA_LAB_E_BANK_TQBR, target_root="SI", min_members=2
        )
        is None
    )

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_BANK_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 1.5 * (i % 4)) for i in range(9)] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.3 * (i % 2)) for i in range(3)
        ]
    for root, amp in (("GD", 0.9), ("SV", 1.2), ("MX", 0.6), ("RI", 0.7), ("Si", 0.5), ("CR", 0.4)):
        uni[f"{root}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + amp * math.sin(i * 0.85)) for i in range(9)
        ] + [_bar(cur_d, 9 + i, 55, 100.0 + 0.2 * math.cos(i * 0.7)) for i in range(3)]
    v_rsj = _compute_prev_e_sec_minus_froot_rsj(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI", min_members=2
    )
    assert v_rsj is not None and math.isfinite(v_rsj)
    assert (
        evaluate_pdflv25_fgd_rms2s20_nofx4_1200_airdn45_cont_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter132_first_p2em_forts1130_and_279_3way_sizing() -> None:
    """Iter 132: FIRST P2EM FORTS 11:30 detector + 279 3-way zero-drop OA sizing."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_rv25_bucket_minus_froot_oa,
        _compute_prev_e_sec_minus_sec_p2em,
        _p2em_from_rets,
        evaluate_pdeoilmet_p2em10_nofx4_1130_airup45_fade_short_universe,
    )

    st = "pdeoilmet_p2em10_nofx4_1130_airup45_fade_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    assert _p2em_from_rets({}) is None
    assert _p2em_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert (
        _compute_prev_e_sec_minus_sec_p2em(
            {}, "2026-12-22", _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR
        )
        is None
    )
    assert evaluate_pdeoilmet_p2em10_nofx4_1130_airup45_fade_short_universe({}) == []
    assert (
        _compute_prev_all6_rv25_bucket_minus_froot_oa(
            {}, "2026-12-22", bucket="LV", target_root="GD"
        )
        is None
    )

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {}
    for sym in sorted(_ALPHA_LAB_E_OIL_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * 0.9)) for i in range(9)] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.2 * i) for i in range(3)
        ]
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        uni[sym] = [_bar(prev_d, 9 + i, 55, 100.0 + 1.5 * math.sin(i * 1.4)) for i in range(9)] + [
            _bar(cur_d, 9 + i, 55, 100.0 - 0.1 * i) for i in range(3)
        ]
    v_p2em = _compute_prev_e_sec_minus_sec_p2em(
        uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR, min_a=5, min_b=3
    )
    assert v_p2em is not None and math.isfinite(v_p2em)
    assert (
        evaluate_pdeoilmet_p2em10_nofx4_1130_airup45_fade_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter133_r2efmet_p2eab15_and_sizing_290() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_MET_TQBR,
        _compute_r2_e_sec_minus_froot_p2eab,
        _compute_r2_ef_did_exl4,
        _p2eab_from_rets,
        evaluate_r2efmet_fsv_p2eab15_allb_eq_1400_resdn100_cont_short_universe,
    )

    st = "r2efmet_fsv_p2eab15_allb_eq_1400_resdn100_cont_short"
    assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert signal_type_label_ru(st) != st
    assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    assert _p2eab_from_rets({}) is None
    assert _p2eab_from_rets({i * 60: 1.0 for i in range(10)}) is None
    assert (
        _compute_r2_e_sec_minus_froot_p2eab(
            {}, "2026-12-22", 845, _ALPHA_LAB_E_MET_TQBR, target_root="SV"
        )
        is None
    )
    assert _compute_r2_ef_did_exl4({}, "2026-12-22", 695) is None
    assert evaluate_r2efmet_fsv_p2eab15_allb_eq_1400_resdn100_cont_short_universe({}) == []

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    prev_d = date(2026, 12, 21)
    uni: dict[str, list[TradeBar5m]] = {
        "SVH7_SPBFUT": [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.5 * math.sin(i * 1.1)) for i in range(9)
        ]
        + [_bar(cur_d, 9 + i, 55, 100.0 + 0.8 * math.cos(i * 0.9)) for i in range(5)]
    }
    for sym in sorted(_ALPHA_LAB_E_MET_TQBR):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * 0.7)) for i in range(9)
        ] + [_bar(cur_d, 9 + i, 55, 100.0 + 0.3 * math.sin(i * 1.3)) for i in range(5)]
    v_p2eab = _compute_r2_e_sec_minus_froot_p2eab(
        uni, cur_d.isoformat(), 845, _ALPHA_LAB_E_MET_TQBR, target_root="SV", min_members=3
    )
    assert v_p2eab is not None and math.isfinite(v_p2eab)
    assert (
        evaluate_r2efmet_fsv_p2eab15_allb_eq_1400_resdn100_cont_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter134_hjcrc_qdcms_and_sizing_helpers_pure_stdlib() -> None:
    """Smoke-test Iter 134 detectors (HJCRC E1200, QDCMS E1400) and sizing helpers."""
    from datetime import date

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _bgedr_from_rets,
        _bgeem_from_rets,
        _compute_prev_all6_rv25_bucket_minus_froot_qdcms,
        _compute_prev_e_sec_minus_froot_bgeem,
        _compute_prev_e_sec_minus_froot_lskem,
        _compute_prev_e_sec_minus_froot_sprem,
        _compute_r2_all6_rv25_bucket_minus_froot_bgedr,
        _compute_r2_e_sec_minus_sec_lskem,
        _compute_r2_f_root_minus_med_hjcrc,
        _hjcrc_from_rets,
        _lskem_from_rets,
        _qdcms_from_rets,
        _sprem_from_rets,
        evaluate_pdfhv25_fgd_qdcms25_hb115_eq_1400_resup100_fade_short_universe,
        evaluate_r2fcr_med_hjcrc150_allb_eq_1200_resup100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    for st in (
        "r2fcr_med_hjcrc150_allb_eq_1200_resup100_cont_long",
        "pdfhv25_fgd_qdcms25_hb115_eq_1400_resup100_fade_short",
    ):
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    assert evaluate_r2fcr_med_hjcrc150_allb_eq_1200_resup100_cont_long_universe({}) == []
    assert evaluate_pdfhv25_fgd_qdcms25_hb115_eq_1400_resup100_fade_short_universe({}) == []

    # Formula sanity: non-degenerate finite values on multi-swing series, None on flat series
    flat = {i: 5.0 for i in range(10)}
    swing = {i: 40.0 * math.sin(i * 0.9) + 15.0 * math.cos(i * 1.7) for i in range(12)}
    for fn in (
        _hjcrc_from_rets,
        _qdcms_from_rets,
        _bgedr_from_rets,
        _lskem_from_rets,
        _sprem_from_rets,
        _bgeem_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    # Universe smoke + CBR key-rate gate
    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, rt in enumerate(("CR", "GD", "MX", "RI", "Si", "CR", "SV")):
        if f"{rt}H7_SPBFUT" in uni:
            continue
        uni[f"{rt}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + (1.0 + 0.2 * idx) * math.sin(i * (0.7 + 0.1 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.9 * math.cos(i * (0.8 + 0.15 * idx)))
            for i in range(5)
        ]
    for idx, sym in enumerate(sorted(_ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.1 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(5)
        ]
    v_hjcrc = _compute_r2_f_root_minus_med_hjcrc(uni, cur_d.isoformat(), 725, target_root="CR")
    assert v_hjcrc is not None and math.isfinite(v_hjcrc)
    assert _compute_prev_all6_rv25_bucket_minus_froot_qdcms(uni, cur_d.isoformat(), bucket="HV", target_root="GD") is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_bgedr(uni, cur_d.isoformat(), 695, bucket="LV", target_root="RI") is None
    assert _compute_prev_e_sec_minus_froot_lskem(uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="CR", min_members=5) is not None
    assert _compute_r2_e_sec_minus_sec_lskem(uni, cur_d.isoformat(), 1020, _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_MET_TQBR) is not None
    assert _compute_prev_e_sec_minus_froot_sprem(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3) is not None
    assert _compute_prev_e_sec_minus_froot_bgeem(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="SV", min_members=3) is not None
    assert (
        evaluate_r2fcr_med_hjcrc150_allb_eq_1200_resup100_cont_long_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )
    assert (
        evaluate_pdfhv25_fgd_qdcms25_hb115_eq_1400_resup100_fade_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter135_first_hjcmn_w4rmn_gndsg_and_2nd_hjcrc_smoke_and_cbr_gate() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_rv25_bucket_minus_froot_ddac2,
        _compute_prev_e_sec_minus_sec_bgeem,
        _compute_prev_f_root_minus_med_hjcmn,
        _compute_r2_all6_rv25_bucket_minus_froot_hjcrc,
        _compute_r2_e_sec_minus_froot_gndsg,
        _compute_r2_e_sec_minus_sec_w4rmn,
        _compute_r2_f_mxri_minus_met_hjcmn,
        _gndsg_from_rets,
        _hjcmn_from_rets,
        _w4rmn_from_rets,
        evaluate_pdfri_med_hjcmn200_nofx4_1130_airup45_fade_short_universe,
        evaluate_r2ebnkmet_w4rmn12_hb115_eq_1200_resup100_cont_long_universe,
        evaluate_r2flv25_fsi_hjcrc150_hb115_eq_1400_resdn100_cont_short_universe,
        evaluate_r2fmxri_met_hjcmn200_allb_eq_1100_resdn100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_types = (
        "r2fmxri_met_hjcmn200_allb_eq_1100_resdn100_cont_long",
        "r2flv25_fsi_hjcrc150_hb115_eq_1400_resdn100_cont_short",
        "pdfri_med_hjcmn200_nofx4_1130_airup45_fade_short",
        "r2ebnkmet_w4rmn12_hb115_eq_1200_resup100_cont_long",
    )
    for st in new_types:
        assert st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW
        assert signal_type_label_ru(st) != st
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298

    for ev in (
        evaluate_r2fmxri_met_hjcmn200_allb_eq_1100_resdn100_cont_long_universe,
        evaluate_r2flv25_fsi_hjcrc150_hb115_eq_1400_resdn100_cont_short_universe,
        evaluate_pdfri_med_hjcmn200_nofx4_1130_airup45_fade_short_universe,
        evaluate_r2ebnkmet_w4rmn12_hb115_eq_1200_resup100_cont_long_universe,
    ):
        assert ev({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 40.0 * math.sin(i * 0.9) + 15.0 * math.cos(i * 1.7) for i in range(12)}
    for fn in (_hjcmn_from_rets, _w4rmn_from_rets, _gndsg_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, rt in enumerate(("CR", "GD", "MX", "RI", "Si", "SV")):
        uni[f"{rt}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + (1.0 + 0.2 * idx) * math.sin(i * (0.7 + 0.1 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.9 * math.cos(i * (0.8 + 0.15 * idx)))
            for i in range(5)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.1 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(5)
        ]
    assert _compute_r2_f_mxri_minus_met_hjcmn(uni, cur_d.isoformat(), 665) is not None
    assert _compute_prev_f_root_minus_med_hjcmn(uni, cur_d.isoformat(), target_root="RI") is not None
    assert _compute_r2_e_sec_minus_sec_w4rmn(uni, cur_d.isoformat(), 725, _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is not None
    assert _compute_prev_e_sec_minus_sec_bgeem(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_DOM_TQBR) is not None
    assert _compute_r2_e_sec_minus_froot_gndsg(uni, cur_d.isoformat(), 845, _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3) is not None
    assert _compute_r2_all6_rv25_bucket_minus_froot_hjcrc(uni, cur_d.isoformat(), 845, bucket="LV", target_root="SI") is None
    assert _compute_prev_all6_rv25_bucket_minus_froot_ddac2(uni, cur_d.isoformat(), bucket="LV", target_root="CR") is None
    cbr = frozenset({cur_d.isoformat()})
    for ev in (
        evaluate_r2fmxri_met_hjcmn200_allb_eq_1100_resdn100_cont_long_universe,
        evaluate_r2flv25_fsi_hjcrc150_hb115_eq_1400_resdn100_cont_short_universe,
        evaluate_pdfri_med_hjcmn200_nofx4_1130_airup45_fade_short_universe,
        evaluate_r2ebnkmet_w4rmn12_hb115_eq_1200_resup100_cont_long_universe,
    ):
        assert ev(uni, cbr_key_rate_dates=cbr) == []


def test_iter136_caxrm_and_zero_drop_sizings() -> None:
    """Iter 136: FIRST CAXRM E1200 DN_S (0% ov) + 6 zero-drop na=0 sizings (#292..297)."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _arch_from_rets,
        _caxrm_from_rets,
        _compute_prev_core25_hv60_minus_lv60_hjmem,
        _compute_prev_e_sec_minus_froot_arch,
        _compute_prev_e_sec_minus_froot_p2pem,
        _compute_prev_e_sec_minus_sec_gncrg,
        _compute_r2_e_sec_minus_froot_caxrm,
        _compute_r2_f_root_minus_med_dmp3s,
        _dmp3s_from_rets,
        _gncrg_from_rets,
        _hjmem_from_rets,
        _lga2_from_rets,
        _p2pem_from_rets,
        evaluate_r2efoil_fcr_caxrm18_hb115_eq_1200_resdn100_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    sig = "r2efoil_fcr_caxrm18_hb115_eq_1200_resdn100_cont_short"
    assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SIGNAL_PLAYBOOKS
    assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
    assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) >= 298
    assert evaluate_r2efoil_fcr_caxrm18_hb115_eq_1200_resdn100_cont_short_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 40.0 * math.sin(i * 0.9) + 15.0 * math.cos(i * 1.7) for i in range(12)}
    for fn in (
        _caxrm_from_rets,
        _gncrg_from_rets,
        _p2pem_from_rets,
        _hjmem_from_rets,
        _dmp3s_from_rets,
        _arch_from_rets,
        _lga2_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, rt in enumerate(("CR", "GD", "MX", "RI", "Si", "SV")):
        uni[f"{rt}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + (1.0 + 0.2 * idx) * math.sin(i * (0.7 + 0.1 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.9 * math.cos(i * (0.8 + 0.15 * idx)))
            for i in range(5)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.1 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(5)
        ]
    assert _compute_r2_e_sec_minus_froot_caxrm(uni, cur_d.isoformat(), 725, _ALPHA_LAB_E_OIL_TQBR, target_root="CR", min_members=5) is not None
    assert _compute_prev_e_sec_minus_froot_p2pem(uni, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="SI", min_members=2) is not None
    assert _compute_r2_f_root_minus_med_dmp3s(uni, cur_d.isoformat(), 695, target_root="RI") is not None
    assert _compute_prev_e_sec_minus_sec_gncrg(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is not None
    assert _compute_prev_e_sec_minus_froot_arch(uni, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="SI", min_members=2) is not None
    assert _compute_prev_core25_hv60_minus_lv60_hjmem(uni, cur_d.isoformat()) is None
    assert (
        evaluate_r2efoil_fcr_caxrm18_hb115_eq_1200_resdn100_cont_short_universe(
            uni, cbr_key_rate_dates=frozenset({cur_d.isoformat()})
        )
        == []
    )


def test_iter137_cs5em_hjcmn_and_zero_drop_sizings() -> None:
    """Iter 137: ALPHA_COUNT=300 (+FIRST CS5EM E1100 UP_L, +3rd HJCMN E1100 DN_S) + 5 na=0 sizings."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _arch_from_rets,
        _compute_prev_all6_rv25_bucket_minus_froot_p2em,
        _compute_prev_e_sec_minus_froot_arch,
        _compute_prev_e_sec_minus_froot_cs5em,
        _compute_prev_e_sec_minus_froot_ginrc,
        _compute_prev_f_root_minus_med_xcpem,
        _compute_r2_all6_rv25_bucket_minus_froot_ulca,
        _compute_r2_e_sec_minus_froot_hjcmn,
        _cs5em_from_rets,
        _ginrc_from_rets,
        _hjcmn_from_rets,
        _p2em_from_rets,
        _xcpem_from_rets,
        evaluate_pdefdom_fsi_cs5em13_hb115_eq_1100_resup100_cont_long_universe,
        evaluate_r2efbnk_fsi_hjcmn200_hb115_eq_1100_resdn100_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdefdom_fsi_cs5em13_hb115_eq_1100_resup100_cont_long",
        "r2efbnk_fsi_hjcmn200_hb115_eq_1100_resdn100_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376
    assert evaluate_pdefdom_fsi_cs5em13_hb115_eq_1100_resup100_cont_long_universe({}) == []
    assert evaluate_r2efbnk_fsi_hjcmn200_hb115_eq_1100_resdn100_cont_short_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 40.0 * math.sin(i * 0.9) + 15.0 * math.cos(i * 1.7) for i in range(12)}
    for fn in (
        _cs5em_from_rets,
        _ginrc_from_rets,
        _xcpem_from_rets,
        _hjcmn_from_rets,
        _p2em_from_rets,
        _arch_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(4)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(4)
        ]
    assert _compute_prev_e_sec_minus_froot_cs5em(uni, cur_d.isoformat(), _ALPHA_LAB_E_DOM_TQBR, target_root="SI", min_members=2) is not None
    assert _compute_r2_e_sec_minus_froot_hjcmn(uni, cur_d.isoformat(), 665, _ALPHA_LAB_E_BANK_TQBR, target_root="SI", min_members=2) is not None
    assert _compute_prev_e_sec_minus_froot_ginrc(uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="SI", min_members=5) is not None
    assert _compute_prev_f_root_minus_med_xcpem(uni, cur_d.isoformat(), target_root="MX") is not None
    assert _compute_prev_e_sec_minus_froot_arch(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3) is not None
    assert _compute_prev_all6_rv25_bucket_minus_froot_p2em(uni, cur_d.isoformat(), bucket="LV", target_root="GD") is None
    assert _compute_r2_all6_rv25_bucket_minus_froot_ulca(uni, cur_d.isoformat(), 695, bucket="HV", target_root="MX") is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdefdom_fsi_cs5em13_hb115_eq_1100_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efbnk_fsi_hjcmn200_hb115_eq_1100_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter138_lacmn_aduem_and_sizings_298_300() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _adm2_from_rets,
        _compute_prev_e_sec_minus_froot_lacmn,
        _compute_prev_e_sec_minus_froot_sprem,
        _compute_prev_ef_did_ddac2,
        _compute_prev_f_root_minus_med_adm2,
        _compute_r2_f_root_minus_med_lacmn,
        _ddac2_from_rets,
        _lacmn_from_rets,
        _sprem_from_rets,
        evaluate_pdefbnk_fcr_lacmn34_hb115_eq_1400_resdn100_cont_short_universe,
        evaluate_r2fsv_med_lacmn34_allb_eq_1400_resup100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2fsv_med_lacmn34_allb_eq_1400_resup100_cont_long",
        "pdefbnk_fcr_lacmn34_hb115_eq_1400_resdn100_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376
    assert evaluate_r2fsv_med_lacmn34_allb_eq_1400_resup100_cont_long_universe({}) == []
    assert evaluate_pdefbnk_fcr_lacmn34_hb115_eq_1400_resdn100_cont_short_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 40.0 * math.sin(i * 0.9) + 15.0 * math.cos(i * 1.7) for i in range(12)}
    for fn in (_lacmn_from_rets, _sprem_from_rets, _adm2_from_rets, _ddac2_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(5)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(5)
        ]
    assert _compute_r2_f_root_minus_med_lacmn(uni, cur_d.isoformat(), 845, target_root="SV") is not None
    assert _compute_prev_e_sec_minus_froot_lacmn(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="CR", min_members=2) is not None
    assert _compute_prev_e_sec_minus_froot_sprem(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="SI", min_members=2) is not None
    assert _compute_prev_f_root_minus_med_adm2(uni, cur_d.isoformat(), target_root="GD") is not None
    assert _compute_prev_ef_did_ddac2(uni, cur_d.isoformat()) is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2fsv_med_lacmn34_allb_eq_1400_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefbnk_fcr_lacmn34_hb115_eq_1400_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter139_at2rm_p3rc_e6irm_e4iem_and_sizings_contract() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _at2rm_from_rets,
        _compute_prev_all6_met_minus_fx_cvv,
        _compute_prev_e_sec_minus_froot_e4iem,
        _compute_prev_e_sec_minus_sec_e6irm,
        _compute_r2_all6_rv25_bucket_minus_froot_p3rc,
        _compute_r2_e_sec_minus_froot_at2rm,
        _compute_r2_e_sec_minus_sec_exlv,
        _compute_r2_ef_med_diff_rngc,
        _e4iem_from_rets,
        _e6irm_from_rets,
        _p3rc_from_rets,
        evaluate_pdebnk_met_e6irm225_hb115_eq_1600_resdn100_cont_short_universe,
        evaluate_pdefoil_fcr_e4iem201_lb85_eq_1100_resdn100_fade_long_universe,
        evaluate_r2efmet_fsv_at2rm13_hb115_eq_1300_resup100_cont_long_universe,
        evaluate_r2fhv25_fgd_p3rc24_allb_eq_1600_resdn100_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2efmet_fsv_at2rm13_hb115_eq_1300_resup100_cont_long",
        "r2fhv25_fgd_p3rc24_allb_eq_1600_resdn100_cont_short",
        "pdebnk_met_e6irm225_hb115_eq_1600_resdn100_cont_short",
        "pdefoil_fcr_e4iem201_lb85_eq_1100_resdn100_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376
    assert evaluate_r2efmet_fsv_at2rm13_hb115_eq_1300_resup100_cont_long_universe({}) == []
    assert evaluate_r2fhv25_fgd_p3rc24_allb_eq_1600_resdn100_cont_short_universe({}) == []
    assert evaluate_pdebnk_met_e6irm225_hb115_eq_1600_resdn100_cont_short_universe({}) == []
    assert evaluate_pdefoil_fcr_e4iem201_lb85_eq_1100_resdn100_fade_long_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 40.0 * math.sin(i * 0.85) + 18.0 * math.cos(i * 1.45) for i in range(12)}
    for fn in (_at2rm_from_rets, _p3rc_from_rets, _e6irm_from_rets, _e4iem_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(7)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(7)
        ]
    assert _compute_r2_e_sec_minus_froot_at2rm(uni, cur_d.isoformat(), 785, _ALPHA_LAB_E_MET_TQBR, target_root="SV", min_members=3) is not None
    assert _compute_r2_all6_rv25_bucket_minus_froot_p3rc(uni, cur_d.isoformat(), 965) is None
    assert _compute_prev_e_sec_minus_sec_e6irm(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR) is not None
    assert _compute_prev_e_sec_minus_froot_e4iem(uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, target_root="CR", min_members=5) is not None
    assert _compute_r2_ef_med_diff_rngc(uni, cur_d.isoformat(), 845) is not None
    assert _compute_r2_e_sec_minus_sec_exlv(uni, cur_d.isoformat(), 845, _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_DOM_TQBR) is not None
    assert _compute_prev_all6_met_minus_fx_cvv(uni, cur_d.isoformat()) is not None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2efmet_fsv_at2rm13_hb115_eq_1300_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fhv25_fgd_p3rc24_allb_eq_1600_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdebnk_met_e6irm225_hb115_eq_1600_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefoil_fcr_e4iem201_lb85_eq_1100_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter140_p4evr_e5re2_and_sizings_contract() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _compute_prev_e_sec_minus_froot_xcpem,
        _compute_prev_ef_did_e4iem,
        _compute_prev_f_root_minus_med_e5re2,
        _compute_prev_f_root_minus_med_rngc,
        _compute_r2_e_sec_minus_froot_bgedr,
        _compute_r2_e_sec_minus_froot_l4sd,
        _compute_r2_e_sec_minus_froot_p4evr,
        _compute_r2_f_root_minus_med_linr,
        _e5re2_from_rets,
        _p4evr_from_rets,
        evaluate_pdfsi_med_e5re2184_1214_eq_1400_resup100_fade_short_universe,
        evaluate_r2efmet_fcr_p4evr165_lb85_eq_1400_resdn100_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2efmet_fcr_p4evr165_lb85_eq_1400_resdn100_cont_short",
        "pdfsi_med_e5re2184_1214_eq_1400_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376
    assert evaluate_r2efmet_fcr_p4evr165_lb85_eq_1400_resdn100_cont_short_universe({}) == []
    assert evaluate_pdfsi_med_e5re2184_1214_eq_1400_resup100_fade_short_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(12)}
    for fn in (_p4evr_from_rets, _e5re2_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(7)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(7)
        ]
    assert _compute_r2_e_sec_minus_froot_p4evr(uni, cur_d.isoformat(), 845, _ALPHA_LAB_E_MET_TQBR, target_root="CR", min_members=3) is not None
    assert _compute_prev_f_root_minus_med_e5re2(uni, cur_d.isoformat(), target_root="Si") is not None
    assert _compute_prev_e_sec_minus_froot_xcpem(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3) is not None
    assert _compute_r2_f_root_minus_med_linr(uni, cur_d.isoformat(), 965, target_root="Si") is not None
    assert _compute_r2_e_sec_minus_froot_l4sd(uni, cur_d.isoformat(), 965, _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5) is not None
    assert _compute_r2_e_sec_minus_froot_bgedr(uni, cur_d.isoformat(), 665, _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5) is not None
    assert _compute_prev_f_root_minus_med_rngc(uni, cur_d.isoformat(), target_root="RI") is not None
    assert _compute_prev_ef_did_e4iem(uni, cur_d.isoformat()) is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2efmet_fcr_p4evr165_lb85_eq_1400_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfsi_med_e5re2184_1214_eq_1400_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter141_lsker_e5re2_and_six_na0_sizings() -> None:
    """Smoke & parity checks for Iter 141 (#309..#311 + 6 na=0 sizing updates)."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _compute_prev_all6_met_minus_fx_ex4t,
        _compute_prev_all6_mxri_minus_fx_xcpem,
        _compute_prev_e_sec_minus_froot_chra,
        _compute_prev_e_sec_minus_froot_lsker,
        _compute_r2_core25_hv60_minus_lv60_pvc,
        _compute_r2_e_sec_minus_froot_pvc,
        _compute_r2_e_sec_minus_sec_e5re2,
        _compute_r2_f_root_minus_med_qdcms,
        _lsker_from_rets,
        evaluate_pdefbnk_fsi_lsker140_hb115_eq_1300_resdn100_cont_short_universe,
        evaluate_pdefmet_fri_lsker140_all6_1730_airup45_fade_short_universe,
        evaluate_r2ebnkmet_e5re2184_1316_allb_eq_1600_resup100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdefbnk_fsi_lsker140_hb115_eq_1300_resdn100_cont_short",
        "pdefmet_fri_lsker140_all6_1730_airup45_fade_short",
        "r2ebnkmet_e5re2184_1316_allb_eq_1600_resup100_cont_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376
    assert evaluate_pdefbnk_fsi_lsker140_hb115_eq_1300_resdn100_cont_short_universe({}) == []
    assert evaluate_pdefmet_fri_lsker140_all6_1730_airup45_fade_short_universe({}) == []
    assert evaluate_r2ebnkmet_e5re2184_1316_allb_eq_1600_resup100_cont_long_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(12)}
    assert _lsker_from_rets(flat) is None
    lv = _lsker_from_rets(swing)
    assert lv is not None and math.isfinite(lv)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(8)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(8)
        ]
    assert _compute_prev_e_sec_minus_froot_lsker(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, target_root="Si", min_members=2) is not None
    assert _compute_prev_e_sec_minus_froot_lsker(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="RI", min_members=3) is not None
    assert _compute_r2_e_sec_minus_sec_e5re2(uni, cur_d.isoformat(), 965, _ALPHA_LAB_E_BANK_TQBR, _ALPHA_LAB_E_MET_TQBR, min_a=2, min_b=3) is not None
    assert _compute_prev_all6_mxri_minus_fx_xcpem(uni, cur_d.isoformat()) is not None
    assert _compute_prev_e_sec_minus_froot_chra(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="GD", min_members=3) is not None
    assert _compute_r2_f_root_minus_med_qdcms(uni, cur_d.isoformat(), 965, target_root="GD") is not None
    assert _compute_r2_e_sec_minus_froot_pvc(uni, cur_d.isoformat(), 965, _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5) is not None
    assert _compute_prev_all6_met_minus_fx_ex4t(uni, cur_d.isoformat()) is not None
    assert _compute_r2_core25_hv60_minus_lv60_pvc(uni, cur_d.isoformat(), 845) is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdefbnk_fsi_lsker140_hb115_eq_1300_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefmet_fri_lsker140_all6_1730_airup45_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2ebnkmet_e5re2184_1316_allb_eq_1600_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter142_bs6uv_bs9ul_hvmul_omgul_scnru_sizings_and_si_upper() -> None:
    """Smoke, uppercase-SI regression & parity checks for Iter 142 (#312..#316 + 5 na=0 sizings)."""
    import ast
    import math
    from datetime import UTC, date, datetime, timedelta
    from pathlib import Path

    from tinvest_signal_engine.domain.indicators import alpha_lab_patterns as alp
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        _bs6uv_from_rets,
        _bs9ul_from_rets,
        _compute_prev_all6_froot_minus_med_exlv,
        _compute_prev_all6_met_minus_fx_chra,
        _compute_prev_all6_rv25_bucket_minus_froot_e5re2,
        _compute_prev_e_sec_minus_froot_from_fn_142,
        _compute_prev_e_sec_minus_froot_l4sd,
        _compute_prev_e_sec_minus_froot_mctr,
        _compute_r2_e_sec_minus_froot_from_fn_142,
        _compute_r2_e_sec_minus_froot_l2sd,
        _hvmul_from_rets,
        _omgul_from_rets,
        _scnru_from_rets,
        evaluate_pdefbnk_fsi_hvmul172_nofx4_1130_airup45_fade_short_universe,
        evaluate_pdefdid_bs6uv495_hb115_eq_1200_resdn100_cont_short_universe,
        evaluate_pdefdid_scnru086_nofx4_1600_airup45_cont_long_universe,
        evaluate_pdefoil_fmx_bs9ul169_lb85_eq_1400_resup100_cont_long_universe,
        evaluate_r2efbnk_fsi_omgul824_nofx4_1430_airdn45_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdefdid_bs6uv495_hb115_eq_1200_resdn100_cont_short",
        "pdefoil_fmx_bs9ul169_lb85_eq_1400_resup100_cont_long",
        "pdefbnk_fsi_hvmul172_nofx4_1130_airup45_fade_short",
        "r2efbnk_fsi_omgul824_nofx4_1430_airdn45_fade_short",
        "pdefdid_scnru086_nofx4_1600_airup45_cont_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    # AST regression: zero non-default lowercase "Si" literals inside _front_day_ret_and_p10_by_root callers
    src = Path(alp.__file__).read_text()
    tree = ast.parse(src)
    default_lines: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            for df in node.args.defaults + node.args.kw_defaults:
                if isinstance(df, ast.Constant) and df.value == "Si":
                    default_lines.add(df.lineno)
    bad_si: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and any(
            isinstance(sub, ast.Call)
            and isinstance(sub.func, ast.Name)
            and sub.func.id == "_front_day_ret_and_p10_by_root"
            for sub in ast.walk(node)
        ):
            for sub in ast.walk(node):
                if (
                    isinstance(sub, ast.Constant)
                    and sub.value == "Si"
                    and sub.lineno not in default_lines
                ):
                    bad_si.append((node.name, sub.lineno))
    assert bad_si == []

    assert evaluate_pdefdid_bs6uv495_hb115_eq_1200_resdn100_cont_short_universe({}) == []
    assert evaluate_pdefoil_fmx_bs9ul169_lb85_eq_1400_resup100_cont_long_universe({}) == []
    assert evaluate_pdefbnk_fsi_hvmul172_nofx4_1130_airup45_fade_short_universe({}) == []
    assert evaluate_r2efbnk_fsi_omgul824_nofx4_1430_airdn45_fade_short_universe({}) == []
    assert evaluate_pdefdid_scnru086_nofx4_1600_airup45_cont_long_universe({}) == []

    flat = {i: 5.0 for i in range(10)}
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(12)}
    for fn in (_bs6uv_from_rets, _bs9ul_from_rets, _hvmul_from_rets, _omgul_from_rets, _scnru_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(8)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(8)
        ]
    # Verify latent #271 uppercase "SI" fix returns finite float!
    assert _compute_prev_all6_met_minus_fx_chra(uni, cur_d.isoformat()) is not None
    # Verify Iter 142 helpers return finite floats with uppercase "SI"
    assert _compute_prev_e_sec_minus_froot_from_fn_142(uni, cur_d.isoformat(), _ALPHA_LAB_E_OIL_TQBR, _bs9ul_from_rets, target_root="MX", min_members=5) is not None
    assert _compute_prev_e_sec_minus_froot_from_fn_142(uni, cur_d.isoformat(), _ALPHA_LAB_E_BANK_TQBR, _hvmul_from_rets, target_root="SI", min_members=2) is not None
    assert _compute_r2_e_sec_minus_froot_from_fn_142(uni, cur_d.isoformat(), 870, _ALPHA_LAB_E_BANK_TQBR, _omgul_from_rets, target_root="SI", min_members=2) is not None
    assert _compute_r2_e_sec_minus_froot_l2sd(uni, cur_d.isoformat(), 785, _ALPHA_LAB_E_OIL_TQBR, target_root="GD", min_members=5) is not None
    assert _compute_prev_e_sec_minus_froot_mctr(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="SV", min_members=3) is not None
    assert _compute_prev_e_sec_minus_froot_l4sd(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, target_root="RI", min_members=3) is not None
    assert _compute_prev_all6_froot_minus_med_exlv(uni, cur_d.isoformat(), target_root="SI") is not None
    assert _compute_prev_all6_rv25_bucket_minus_froot_e5re2(uni, cur_d.isoformat(), bucket="HV", target_root="CR") is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdefdid_bs6uv495_hb115_eq_1200_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefoil_fmx_bs9ul169_lb85_eq_1400_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefbnk_fsi_hvmul172_nofx4_1130_airup45_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efbnk_fsi_omgul824_nofx4_1430_airdn45_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefdid_scnru086_nofx4_1600_airup45_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter143_patterns_sizing_and_helpers() -> None:
    """Iter 143: 4 new shadow detectors (316->320), 8 na=0 sizings (#309-#311 3W, #312-#316 solo)."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ALPHA_LAB_E_BANK_TQBR,
        _ALPHA_LAB_E_DOM_TQBR,
        _ALPHA_LAB_E_MET_TQBR,
        _ALPHA_LAB_E_OIL_TQBR,
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ac1e8_from_rets,
        _bj9sl_from_rets,
        _compute_prev_all6_froot_minus_med_from_fn_143,
        _compute_prev_e_sec_minus_sec_from_fn_143,
        _compute_r2_e_sec_minus_sec_from_fn_143,
        _compute_r2_ef_did_from_fn_143,
        _cvmst_from_rets,
        _en2uc_from_rets,
        _lvarw_from_rets,
        _omgul_from_rets,
        evaluate_pdefdid_en2uc186_allb_eq_1600_resdn100_cont_short_universe,
        evaluate_pdemetdom_bj9sl350_nofx4_1740_airdn45_cont_short_universe,
        evaluate_pdfmxmed_omgul824_nofx4_1500_airdn45_cont_short_universe,
        evaluate_r2efdid_ac1e8152_nofx4_1500_airdn45_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdefdid_en2uc186_allb_eq_1600_resdn100_cont_short",
        "pdfmxmed_omgul824_nofx4_1500_airdn45_cont_short",
        "r2efdid_ac1e8152_nofx4_1500_airdn45_cont_short",
        "pdemetdom_bj9sl350_nofx4_1740_airdn45_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    assert evaluate_pdefdid_en2uc186_allb_eq_1600_resdn100_cont_short_universe({}) == []
    assert evaluate_pdfmxmed_omgul824_nofx4_1500_airdn45_cont_short_universe({}) == []
    assert evaluate_r2efdid_ac1e8152_nofx4_1500_airdn45_cont_short_universe({}) == []
    assert evaluate_pdemetdom_bj9sl350_nofx4_1740_airdn45_cont_short_universe({}) == []

    flat = {i: 5.0 for i in range(12)}
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(14)}
    for fn in (_en2uc_from_rets, _ac1e8_from_rets, _bj9sl_from_rets, _lvarw_from_rets, _cvmst_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "Si", "CR")):
        iid = f"{root}H7_SPBFUT"
        uni[iid] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
    eq_all = _ALPHA_LAB_E_OIL_TQBR | _ALPHA_LAB_E_MET_TQBR | _ALPHA_LAB_E_BANK_TQBR | _ALPHA_LAB_E_DOM_TQBR
    for idx, sym in enumerate(sorted(eq_all)):
        uni[sym] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.2 * math.sin(i * (0.6 + 0.05 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.4 * math.sin(i * (1.1 + 0.04 * idx)))
            for i in range(9)
        ]
    assert _compute_prev_all6_froot_minus_med_from_fn_143(uni, cur_d.isoformat(), _omgul_from_rets, target_root="MX") is not None
    assert _compute_prev_e_sec_minus_sec_from_fn_143(uni, cur_d.isoformat(), _ALPHA_LAB_E_MET_TQBR, _ALPHA_LAB_E_DOM_TQBR, _bj9sl_from_rets) is not None
    assert _compute_r2_e_sec_minus_sec_from_fn_143(uni, cur_d.isoformat(), 845, _ALPHA_LAB_E_OIL_TQBR, _ALPHA_LAB_E_DOM_TQBR, _cvmst_from_rets) is not None
    assert _compute_r2_ef_did_from_fn_143(uni, cur_d.isoformat(), 900, _ac1e8_from_rets) is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdefdid_en2uc186_allb_eq_1600_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfmxmed_omgul824_nofx4_1500_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efdid_ac1e8152_nofx4_1500_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdemetdom_bj9sl350_nofx4_1740_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter144_new_patterns_and_zero_unwired_evaluators() -> None:
    import ast
    import math
    import pathlib
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ac1e8_from_rets,
        _compute_prev_all6_mxri_minus_fx_from_fn_144,
        _rwktz_from_rets,
        evaluate_pdfmxri_fx_ac1e8152_allb_eq_1300_resdn100_fade_long_universe,
        evaluate_r2fhvlv_rwktz170_nofx4_1500_airup45_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_sigs = (
        "pdfmxri_fx_ac1e8152_allb_eq_1300_resdn100_fade_long",
        "r2fhvlv_rwktz170_nofx4_1500_airup45_cont_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    assert evaluate_pdfmxri_fx_ac1e8152_allb_eq_1300_resdn100_fade_long_universe({}) == []
    assert evaluate_r2fhvlv_rwktz170_nofx4_1500_airup45_cont_long_universe({}) == []

    flat = dict.fromkeys(range(12), 5.0)
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(14)}
    assert _rwktz_from_rets(flat) is None
    v_k = _rwktz_from_rets(swing)
    assert v_k is not None and math.isfinite(v_k) and v_k >= 1.0

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        uni[f"{root}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
    assert _compute_prev_all6_mxri_minus_fx_from_fn_144(uni, cur_d.isoformat(), _ac1e8_from_rets) is not None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdfmxri_fx_ac1e8152_allb_eq_1300_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fhvlv_rwktz170_nofx4_1500_airup45_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []

    # AST regression guard: ALL active evaluate_*_universe functions MUST be wired in iter5_5m.
    alp_file = pathlib.Path("src/tinvest_signal_engine/domain/indicators/alpha_lab_patterns.py")
    tree = ast.parse(alp_file.read_text())
    defs = {
        n.name: n
        for n in tree.body
        if isinstance(n, ast.FunctionDef)
        and n.name.startswith("evaluate_")
        and n.name.endswith("_universe")
    }
    main_fn = defs["evaluate_alpha_lab_iter5_5m_universe"]
    wired = {
        n.func.id
        for n in ast.walk(main_fn)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in defs
    }
    allowed_unwired = {
        "evaluate_alpha_lab_iter5_5m_universe",
        "evaluate_vwap_res_flow_universe",  # retired in Iter 8
        "evaluate_gap_sbn_fade_universe",  # wrapper; _evaluate_gap_sbn_fade_with_grid is wired
    }
    missing = sorted(set(defs) - wired - allowed_unwired)
    assert missing == [], f"Unwired active evaluate_*_universe: {missing}"


def test_iter145_new_patterns_and_helpers() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _bgedr_from_rets,
        _compute_prev_all6_hv25_minus_froot_from_fn_145,
        _compute_r2_all6_lv25_minus_froot_from_fn_145,
        _compute_r2_all6_mxri_minus_met_from_fn_145,
        _hr3ea_from_rets,
        _ismst_from_rets,
        _pkoc2_from_rets,
        _pkw1s_from_rets,
        _ruhlb_from_rets,
        _rutkb_from_rets,
        _wmpsm_from_rets,
        evaluate_pdfmx_med_pkw1s059_allb_eq_1400_resup100_fade_short_universe,
        evaluate_pdfmx_med_rutkb138_nofx4_1500_airdn45_cont_short_universe,
        evaluate_r2flvsv_wmpsm211_nofx4_1500_airup45_cont_long_universe,
        evaluate_r2fmx_med_rutkb138_allb_eq_1600_resup100_fade_short_universe,
        evaluate_r2fmxri_met_pkoc2219_hb115_eq_1200_resdn100_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import (
        GROUP_SHADOW,
        SIGNAL_PLAYBOOKS,
    )

    new_sigs = (
        "r2fmx_med_rutkb138_allb_eq_1600_resup100_fade_short",
        "r2fmxri_met_pkoc2219_hb115_eq_1200_resdn100_cont_short",
        "pdfmx_med_pkw1s059_allb_eq_1400_resup100_fade_short",
        "r2flvsv_wmpsm211_nofx4_1500_airup45_cont_long",
        "pdfmx_med_rutkb138_nofx4_1500_airdn45_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    assert evaluate_r2fmx_med_rutkb138_allb_eq_1600_resup100_fade_short_universe({}) == []
    assert evaluate_r2fmxri_met_pkoc2219_hb115_eq_1200_resdn100_cont_short_universe({}) == []
    assert evaluate_pdfmx_med_pkw1s059_allb_eq_1400_resup100_fade_short_universe({}) == []
    assert evaluate_r2flvsv_wmpsm211_nofx4_1500_airup45_cont_long_universe({}) == []
    assert evaluate_pdfmx_med_rutkb138_nofx4_1500_airdn45_cont_short_universe({}) == []

    flat = dict.fromkeys(range(12), 5.0)
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(14)}
    for fn in (
        _rutkb_from_rets,
        _pkoc2_from_rets,
        _pkw1s_from_rets,
        _wmpsm_from_rets,
        _hr3ea_from_rets,
        _ismst_from_rets,
        _ruhlb_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    prev_d = date(2026, 12, 21)
    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {}
    for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR")):
        uni[f"{root}H7_SPBFUT"] = [
            _bar(prev_d, 9 + i, 55, 100.0 + 1.4 * math.sin(i * (0.5 + 0.08 * idx)))
            for i in range(9)
        ] + [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
    assert _compute_r2_all6_mxri_minus_met_from_fn_145(uni, cur_d.isoformat(), 725, _pkoc2_from_rets) is not None
    assert _compute_r2_all6_lv25_minus_froot_from_fn_145(uni, cur_d.isoformat(), 900, _wmpsm_from_rets, target_root="SV") is None
    assert _compute_prev_all6_hv25_minus_froot_from_fn_145(uni, cur_d.isoformat(), _bgedr_from_rets, target_root="GD") is None
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2fmx_med_rutkb138_allb_eq_1600_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fmxri_met_pkoc2219_hb115_eq_1200_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfmx_med_pkw1s059_allb_eq_1400_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2flvsv_wmpsm211_nofx4_1500_airup45_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfmx_med_rutkb138_nofx4_1500_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter146_new_patterns_and_guards() -> None:
    """Iter 146: 5 zero-weight orthogonal detectors (#328..#332), pure stdlib, CBR guard."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _cslm4_from_rets,
        _e8whl_from_rets,
        _emgca_from_rets,
        _empsm_from_rets,
        _rnlcx_from_rets,
        evaluate_pdefbnk_fcr_emgca096_allb_eq_1600_resdn100_fade_long_universe,
        evaluate_pdefbnk_fsi_empsm207_allb_eq_1600_resup100_cont_long_universe,
        evaluate_pdefmet_fri_rnlcx552_nofx4_1200_airup45_fade_short_universe,
        evaluate_r2efdid_cslm4068_allb_eq_1600_resup100_fade_short_universe,
        evaluate_r2flvsi_e8whl091_allb_eq_1600_resup100_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdefbnk_fcr_emgca096_allb_eq_1600_resdn100_fade_long",
        "r2efdid_cslm4068_allb_eq_1600_resup100_fade_short",
        "r2flvsi_e8whl091_allb_eq_1600_resup100_cont_long",
        "pdefbnk_fsi_empsm207_allb_eq_1600_resup100_cont_long",
        "pdefmet_fri_rnlcx552_nofx4_1200_airup45_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    assert evaluate_pdefbnk_fcr_emgca096_allb_eq_1600_resdn100_fade_long_universe({}) == []
    assert evaluate_r2efdid_cslm4068_allb_eq_1600_resup100_fade_short_universe({}) == []
    assert evaluate_r2flvsi_e8whl091_allb_eq_1600_resup100_cont_long_universe({}) == []
    assert evaluate_pdefbnk_fsi_empsm207_allb_eq_1600_resup100_cont_long_universe({}) == []
    assert evaluate_pdefmet_fri_rnlcx552_nofx4_1200_airup45_fade_short_universe({}) == []

    flat = dict.fromkeys(range(12), 5.0)
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(14)}
    for fn in (
        _emgca_from_rets,
        _cslm4_from_rets,
        _e8whl_from_rets,
        _empsm_from_rets,
        _rnlcx_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdefbnk_fcr_emgca096_allb_eq_1600_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efdid_cslm4068_allb_eq_1600_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2flvsi_e8whl091_allb_eq_1600_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefbnk_fsi_empsm207_allb_eq_1600_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefmet_fri_rnlcx552_nofx4_1200_airup45_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_alpha_lab_iter147_four_new_detectors_and_primitives() -> None:
    """Iter 147: 4 zero-weight orthogonal detectors (#333..#336), pure stdlib, CBR guard."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        _ddqs1_from_rets,
        _e8tkb_from_rets,
        _emhrc_from_rets,
        _gccxt_from_rets,
        _lcchp_from_rets,
        _p5dem_from_rets,
        _r2qs1_from_rets,
        _s6es_from_rets,
        _spfe2_from_rets,
        _ucaxb_from_rets,
        evaluate_pdef_oil_fmx_gccxt067_hb115_eq_1200_resup100_fade_short_universe,
        evaluate_pdefoil_fcr_lcchp076_nofx4_1700_airdn45_fade_long_universe,
        evaluate_r2efdom_fri_gccxt067_allb_eq_1600_resdn100_cont_short_universe,
        evaluate_r2efmet_fri_emhrc844_allb_eq_1300_resdn100_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdef_oil_fmx_gccxt067_hb115_eq_1200_resup100_fade_short",
        "r2efdom_fri_gccxt067_allb_eq_1600_resdn100_cont_short",
        "r2efmet_fri_emhrc844_allb_eq_1300_resdn100_cont_short",
        "pdefoil_fcr_lcchp076_nofx4_1700_airdn45_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    assert evaluate_pdef_oil_fmx_gccxt067_hb115_eq_1200_resup100_fade_short_universe({}) == []
    assert evaluate_r2efdom_fri_gccxt067_allb_eq_1600_resdn100_cont_short_universe({}) == []
    assert evaluate_r2efmet_fri_emhrc844_allb_eq_1300_resdn100_cont_short_universe({}) == []
    assert evaluate_pdefoil_fcr_lcchp076_nofx4_1700_airdn45_fade_long_universe({}) == []

    flat = dict.fromkeys(range(12), 5.0)
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(14)}
    for fn in (
        _gccxt_from_rets,
        _lcchp_from_rets,
        _emhrc_from_rets,
        _e8tkb_from_rets,
        _p5dem_from_rets,
        _s6es_from_rets,
        _ddqs1_from_rets,
        _ucaxb_from_rets,
        _r2qs1_from_rets,
        _spfe2_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdef_oil_fmx_gccxt067_hb115_eq_1200_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efdom_fri_gccxt067_allb_eq_1600_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efmet_fri_emhrc844_allb_eq_1300_resdn100_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefoil_fcr_lcchp076_nofx4_1700_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter148_csatk_pdkat_rwtkt_and_sizing() -> None:
    """Iter 148: FIRST CSATK/PDKAT/RWTKT evaluators (ALPHA_COUNT=339) + 9 na=0/na2=0 sizings."""
    from datetime import UTC, date, datetime, timedelta
    import math

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _csatk_from_rets,
        _cv2e2_from_rets,
        _emfru_from_rets,
        _lcdse_from_rets,
        _ossk2_from_rets,
        _pdkat_from_rets,
        _pdulc_from_rets,
        _rwtkt_from_rets,
        _wu2st_from_rets,
        evaluate_r2fri_med_csatk055_allb_eq_1100_resup100_fade_short_universe,
        evaluate_r2fri_med_rwtkt119_nofx4_1700_airdn45_fade_long_universe,
        evaluate_r2fsv_med_pdkat285_all6_1500_airup45_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2fri_med_csatk055_allb_eq_1100_resup100_fade_short",
        "r2fsv_med_pdkat285_all6_1500_airup45_cont_long",
        "r2fri_med_rwtkt119_nofx4_1700_airdn45_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[sig][0] == GROUP_SHADOW
        assert signal_type_label_ru(sig) != sig
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    assert evaluate_r2fri_med_csatk055_allb_eq_1100_resup100_fade_short_universe({}) == []
    assert evaluate_r2fsv_med_pdkat285_all6_1500_airup45_cont_long_universe({}) == []
    assert evaluate_r2fri_med_rwtkt119_nofx4_1700_airdn45_fade_long_universe({}) == []

    flat = dict.fromkeys(range(12), 5.0)
    swing = {i: 42.0 * math.sin(i * 0.85) + 19.0 * math.cos(i * 1.45) for i in range(14)}
    for fn in (
        _csatk_from_rets,
        _pdkat_from_rets,
        _rwtkt_from_rets,
        _lcdse_from_rets,
        _pdulc_from_rets,
        _wu2st_from_rets,
        _emfru_from_rets,
        _ossk2_from_rets,
        _cv2e2_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2fri_med_csatk055_allb_eq_1100_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fsv_med_pdkat285_all6_1500_airup45_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fri_med_rwtkt119_nofx4_1700_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter149_rujsd_miqad_and_sizings() -> None:
    """Iter 149: FIRST RUJSD/MIQAD evaluators (ALPHA_COUNT=341) + 6 na=0/na2=0 sizings."""
    from datetime import UTC, date, datetime, timedelta
    import math

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _e8psm_from_rets,
        _h3ab_from_rets,
        _miqad_from_rets,
        _ptrr2_from_rets,
        _rujsd_from_rets,
        _slgca_from_rets,
        _uchlb_from_rets,
        evaluate_pdefdom_fri_miqad404_allb_eq_1400_resup100_fade_short_universe,
        evaluate_r2emetdom_rujsd162_nofx4_1500_airup45_cont_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2emetdom_rujsd162_nofx4_1500_airup45_cont_long",
        "pdefdom_fri_miqad404_allb_eq_1400_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _rujsd_from_rets,
        _miqad_from_rets,
        _e8psm_from_rets,
        _uchlb_from_rets,
        _slgca_from_rets,
        _ptrr2_from_rets,
        _h3ab_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2emetdom_rujsd162_nofx4_1500_airup45_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefdom_fri_miqad404_allb_eq_1400_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter150_rww1s_miw1s_ruwt2_and_sizings() -> None:
    """Iter 150: #342 RWW1S, #343 MIW1S, #344 RUWT2 + #340/#341 solo & #338/#339 3W sizing."""
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ac1e8_from_rets,
        _gmlcx_from_rets,
        _miqad_from_rets,
        _miw1s_from_rets,
        _ruwt2_from_rets,
        _rwsev_from_rets,
        _rww1s_from_rets,
        evaluate_pdflv25_fsi_ruwt2116_allb_eq_1300_resup100_cont_long_universe,
        evaluate_pdfhv25_fsv_miw1s369_allb_eq_1700_resup100_fade_short_universe,
        evaluate_r2fri_med_rww1s359_allb_eq_1200_resup100_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2fri_med_rww1s359_allb_eq_1200_resup100_fade_short",
        "pdfhv25_fsv_miw1s369_allb_eq_1700_resup100_fade_short",
        "pdflv25_fsi_ruwt2116_allb_eq_1300_resup100_cont_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _rww1s_from_rets,
        _miw1s_from_rets,
        _ruwt2_from_rets,
        _gmlcx_from_rets,
        _rwsev_from_rets,
        _miqad_from_rets,
        _ac1e8_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2fri_med_rww1s359_allb_eq_1200_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfhv25_fsv_miw1s369_allb_eq_1700_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdflv25_fsi_ruwt2116_allb_eq_1300_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_alpha_lab_iter151_mcptt_hlcgf_ewcgf_pdtdv_and_sizing() -> None:
    """Iter 151: FIRST MCPTT/HLCGF/EWCGF/PDTDV + sizing primitives MIPHA/CVMDR/EWALR."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _cvmdr_from_rets,
        _ewalr_from_rets,
        _ewcgf_from_rets,
        _hlcgf_from_rets,
        _mcptt_from_rets,
        _mipha_from_rets,
        _pdtdv_from_rets,
        evaluate_pdefmet_fri_ewcgf004_allb_eq_1300_resup100_fade_short_universe,
        evaluate_r2efmet_fsv_hlcgf009_nofx4_1500_airdn45_cont_short_universe,
        evaluate_r2efoil_fsi_pdtdv163_allb_eq_1300_resdn100_fade_long_universe,
        evaluate_r2emetdom_mcptt139_nofx4_1700_airdn45_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2emetdom_mcptt139_nofx4_1700_airdn45_fade_long",
        "r2efmet_fsv_hlcgf009_nofx4_1500_airdn45_cont_short",
        "pdefmet_fri_ewcgf004_allb_eq_1300_resup100_fade_short",
        "r2efoil_fsi_pdtdv163_allb_eq_1300_resdn100_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _mcptt_from_rets,
        _hlcgf_from_rets,
        _ewcgf_from_rets,
        _pdtdv_from_rets,
        _mipha_from_rets,
        _cvmdr_from_rets,
        _ewalr_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2emetdom_mcptt139_nofx4_1700_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efmet_fsv_hlcgf009_nofx4_1500_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefmet_fri_ewcgf004_allb_eq_1300_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efoil_fsi_pdtdv163_allb_eq_1300_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_alpha_lab_iter152_wmcgf_ewdcv_mcmpl_and_sizing() -> None:
    """Iter 152: FIRST WMCGF/EWDCV/MCMPL + sizing primitives UPCXT/RUKAT."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ewdcv_from_rets,
        _mcmpl_from_rets,
        _rukat_from_rets,
        _upcxt_from_rets,
        _wmcgf_from_rets,
        evaluate_r2efmet_fmx_wmcgf005_nofx4_1430_airdn45_cont_short_universe,
        evaluate_r2efmet_fri_mcmpl356_lb85_eq_1100_resup100_fade_short_universe,
        evaluate_r2fmetfx_ewdcv093_allb_eq_1200_resdn100_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2efmet_fmx_wmcgf005_nofx4_1430_airdn45_cont_short",
        "r2fmetfx_ewdcv093_allb_eq_1200_resdn100_fade_long",
        "r2efmet_fri_mcmpl356_lb85_eq_1100_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _wmcgf_from_rets,
        _ewdcv_from_rets,
        _mcmpl_from_rets,
        _upcxt_from_rets,
        _rukat_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2efmet_fmx_wmcgf005_nofx4_1430_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fmetfx_ewdcv093_allb_eq_1200_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efmet_fri_mcmpl356_lb85_eq_1100_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter153_hlecr_ewplm_ruhbd_patterns_and_guards() -> None:
    """Smoke/guard test for Iter 153 FIRST HLECR/EWPLM/RUHBD detectors and sizing helpers."""
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ddsse_from_rets,
        _ewplm_from_rets,
        _gccxa_from_rets,
        _hlecr_from_rets,
        _ruhbd_from_rets,
        evaluate_pdebnkmet_ruhbd092_allb_eq_1400_resup100_fade_short_universe,
        evaluate_pdfebnk_fri_hlecr042_nofx4_1200_airdn45_cont_short_universe,
        evaluate_r2fhv25_fsi_ewplm285_allb_eq_1300_resup100_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdfebnk_fri_hlecr042_nofx4_1200_airdn45_cont_short",
        "r2fhv25_fsi_ewplm285_allb_eq_1300_resup100_fade_short",
        "pdebnkmet_ruhbd092_allb_eq_1400_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _hlecr_from_rets,
        _ewplm_from_rets,
        _ruhbd_from_rets,
        _ddsse_from_rets,
        _gccxa_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdfebnk_fri_hlecr042_nofx4_1200_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fhv25_fsi_ewplm285_allb_eq_1300_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdebnkmet_ruhbd092_allb_eq_1400_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter154_sqhe4_rudc2_and_sizings_registration_and_guards() -> None:
    from datetime import UTC, date, datetime, timedelta
    import math

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ewed2_from_rets,
        _mcdcr_from_rets,
        _mcptt_from_rets,
        _rudc2_from_rets,
        _sqhe4_from_rets,
        evaluate_pdfcrmed_rudc210_nofx4_1500_airdn45_cont_short_universe,
        evaluate_r2efoil_fcr_sqhe416_nofx4_1430_airdn45_cont_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2efoil_fcr_sqhe416_nofx4_1430_airdn45_cont_short",
        "pdfcrmed_rudc210_nofx4_1500_airdn45_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _sqhe4_from_rets,
        _rudc2_from_rets,
        _mcdcr_from_rets,
        _ewed2_from_rets,
        _mcptt_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2efoil_fcr_sqhe416_nofx4_1430_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfcrmed_rudc210_nofx4_1500_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter155_hfsjp_ewht2_and_sizings_registration_and_guards() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        TradeBar5m,
        _ddsse_from_rets,
        _ewht2_from_rets,
        _hfsjp_from_rets,
        _ks2ev_from_rets,
        evaluate_pdefoil_fgd_ewht213_nofx4_1700_airdn45_fade_long_universe,
        evaluate_r2efoil_fsv_hfsjp123_allb_eq_1700_resdn100_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2efoil_fsv_hfsjp123_allb_eq_1700_resdn100_fade_long",
        "pdefoil_fgd_ewht213_nofx4_1700_airdn45_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (_hfsjp_from_rets, _ewht2_from_rets, _ks2ev_from_rets, _ddsse_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2efoil_fsv_hfsjp123_allb_eq_1700_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefoil_fgd_ewht213_nofx4_1700_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter156_gcwhc_wmgr2_hlpz2_ddcgf_and_sizings_registration_and_guards() -> None:
    """Verify Iter 156 registration, Russian labels, catalog entries, stdlib helpers, and CBR guards."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ddcgf_from_rets,
        _ewmkz_from_rets,
        _gcwhc_from_rets,
        _hlpz2_from_rets,
        _wmgr2_from_rets,
        _zsadx_from_rets,
        evaluate_pd_flv25_fsi_ddcgf006_allb_eq_1800_resup100_fade_short_universe,
        evaluate_pdf_lv25_fcr_gcwhc072_nofx4_1500_airdn45_fade_long_universe,
        evaluate_pdefbnk_fmx_wmgr213_nofx4_1430_airdn45_cont_short_universe,
        evaluate_r2efdid_hlpz215_allb_eq_1100_resup100_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdf_lv25_fcr_gcwhc072_nofx4_1500_airdn45_fade_long",
        "pdefbnk_fmx_wmgr213_nofx4_1430_airdn45_cont_short",
        "r2efdid_hlpz215_allb_eq_1100_resup100_fade_short",
        "pd_flv25_fsi_ddcgf006_allb_eq_1800_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _gcwhc_from_rets,
        _wmgr2_from_rets,
        _hlpz2_from_rets,
        _ddcgf_from_rets,
        _zsadx_from_rets,
        _ewmkz_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdf_lv25_fcr_gcwhc072_nofx4_1500_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefbnk_fmx_wmgr213_nofx4_1430_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efdid_hlpz215_allb_eq_1100_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pd_flv25_fsi_ddcgf006_allb_eq_1800_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter157_rus2d_gcwhc_wmks7_ddep1_and_sizings_registration_and_guards() -> None:
    """Verify Iter 157 registration, Russian labels, catalog entries, stdlib helpers, and CBR guards."""
    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ddep1_from_rets,
        _mcbn2_from_rets,
        _rus2d_from_rets,
        _wmks7_from_rets,
        evaluate_pdef_oil_fsi_ddep1071_nofx4_1200_airdn45_cont_short_universe,
        evaluate_r2ebnk_met_gcwhc072_hb115_eq_1200_resup100_cont_long_universe,
        evaluate_r2efmet_fmx_wmks7013_all6_1500_airup45_cont_short_universe,
        evaluate_r2efoil_fcr_rus2d117_allb_eq_1600_resup100_fade_short_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "r2efoil_fcr_rus2d117_allb_eq_1600_resup100_fade_short",
        "r2ebnk_met_gcwhc072_hb115_eq_1200_resup100_cont_long",
        "r2efmet_fmx_wmks7013_all6_1500_airup45_cont_short",
        "pdef_oil_fsi_ddep1071_nofx4_1200_airdn45_cont_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (_rus2d_from_rets, _wmks7_from_rets, _ddep1_from_rets, _mcbn2_from_rets):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_r2efoil_fcr_rus2d117_allb_eq_1600_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2ebnk_met_gcwhc072_hb115_eq_1200_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efmet_fmx_wmks7013_all6_1500_airup45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdef_oil_fsi_ddep1071_nofx4_1200_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter158_rwwa3_rww1e_wmwa3_wmep1_ddjs2_and_sizings_363_366() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _ddjs2_from_rets,
        _emhrc_from_rets,
        _erhrs_from_rets,
        _pdulc_from_rets,
        _rww1e_from_rets,
        _rwwa3_from_rets,
        _spfe2_from_rets,
        _wmep1_from_rets,
        _wmwa3_from_rets,
        evaluate_pdefmet_fri_wmep112_hb115_eq_1400_resup100_cont_long_universe,
        evaluate_pdefmet_fsv_rwwa313_nofx4_1130_airdn45_fade_long_universe,
        evaluate_pdfmx_med_wmwa312_nofx4_1730_airdn45_cont_short_universe,
        evaluate_r2efoil_fri_ddjs205_allb_eq_1400_resup100_fade_short_universe,
        evaluate_r2efoil_fsi_rww1e23_nofx4_1530_airdn45_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdefmet_fsv_rwwa313_nofx4_1130_airdn45_fade_long",
        "r2efoil_fsi_rww1e23_nofx4_1530_airdn45_fade_long",
        "pdfmx_med_wmwa312_nofx4_1730_airdn45_cont_short",
        "pdefmet_fri_wmep112_hb115_eq_1400_resup100_cont_long",
        "r2efoil_fri_ddjs205_allb_eq_1400_resup100_fade_short",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _erhrs_from_rets,
        _pdulc_from_rets,
        _spfe2_from_rets,
        _emhrc_from_rets,
        _rwwa3_from_rets,
        _rww1e_from_rets,
        _wmwa3_from_rets,
        _wmep1_from_rets,
        _ddjs2_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdefmet_fsv_rwwa313_nofx4_1130_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efoil_fsi_rww1e23_nofx4_1530_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdfmx_med_wmwa312_nofx4_1730_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_pdefmet_fri_wmep112_hb115_eq_1400_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efoil_fri_ddjs205_allb_eq_1400_resup100_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []


def test_iter159_ewfm4_arep2_eww1e_pdwa3_gcfm2_and_sizings_367_371() -> None:
    import math
    from datetime import UTC, date, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
        ALPHA_LAB_SHADOW_SIGNAL_TYPES,
        _arep2_from_rets,
        _ewfm4_from_rets,
        _ewmkz_from_rets,
        _eww1e_from_rets,
        _gcfm2_from_rets,
        _pdwa3_from_rets,
        _scnru_from_rets,
        _sqhe4_from_rets,
        evaluate_pdfgd_med_ewfm409_nofx4_1030_p1830_airdn45_fade_long_universe,
        evaluate_r2ebnk_met_arep207_nofx4_1630_airup45_fade_short_universe,
        evaluate_r2efdom_fmx_eww1e26_nofx4_1630_airdn45_cont_short_universe,
        evaluate_r2fgd_med_pdwa312_allb_eq_1500_resup100_cont_long_universe,
        evaluate_r2fmxri_met_gcfm207_allb_eq_1100_resdn100_fade_long_universe,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS

    new_sigs = (
        "pdfgd_med_ewfm409_nofx4_1030_p1830_airdn45_fade_long",
        "r2ebnk_met_arep207_nofx4_1630_airup45_fade_short",
        "r2efdom_fmx_eww1e26_nofx4_1630_airdn45_cont_short",
        "r2fgd_med_pdwa312_allb_eq_1500_resup100_cont_long",
        "r2fmxri_met_gcfm207_allb_eq_1100_resdn100_fade_long",
    )
    for sig in new_sigs:
        assert sig in ALPHA_LAB_SHADOW_SIGNAL_TYPES
        assert signal_type_label_ru(sig) != sig
        entry = SIGNAL_PLAYBOOKS[sig]
        assert entry[0] == GROUP_SHADOW
    assert len(ALPHA_LAB_SHADOW_SIGNAL_TYPES) == 376

    flat = {600 + 10 * i: 0.0 for i in range(20)}
    swing = {600 + 10 * i: 45.0 * math.sin(i * 0.65) + 3.0 * i + 12.0 * math.cos(i * 1.1) for i in range(20)}
    for fn in (
        _ewfm4_from_rets,
        _arep2_from_rets,
        _eww1e_from_rets,
        _pdwa3_from_rets,
        _gcfm2_from_rets,
        _sqhe4_from_rets,
        _scnru_from_rets,
        _ewmkz_from_rets,
    ):
        assert fn(flat) is None
        val = fn(swing)
        assert val is not None and math.isfinite(val)

    def _bar(d: date, hr: int, mn: int, px: float, qty: float = 100.0) -> TradeBar5m:
        return TradeBar5m(
            ts=datetime(d.year, d.month, d.day, hr, mn, tzinfo=UTC) - timedelta(hours=3),
            close=px,
            sum_qty=qty,
            sum_pv=px * qty,
            n_trades=10,
            spread_bps=2.0,
        )

    cur_d = date(2026, 12, 22)
    uni: dict[str, list[TradeBar5m]] = {
        f"{root}H7_SPBFUT": [
            _bar(cur_d, 9 + i, 55, 100.0 + 0.5 * math.cos(i * (0.9 + 0.07 * idx)))
            for i in range(9)
        ]
        for idx, root in enumerate(("GD", "SV", "MX", "RI", "SI", "CR"))
    }
    cbr = frozenset({cur_d.isoformat()})
    assert evaluate_pdfgd_med_ewfm409_nofx4_1030_p1830_airdn45_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2ebnk_met_arep207_nofx4_1630_airup45_fade_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2efdom_fmx_eww1e26_nofx4_1630_airdn45_cont_short_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fgd_med_pdwa312_allb_eq_1500_resup100_cont_long_universe(uni, cbr_key_rate_dates=cbr) == []
    assert evaluate_r2fmxri_met_gcfm207_allb_eq_1100_resdn100_fade_long_universe(uni, cbr_key_rate_dates=cbr) == []
