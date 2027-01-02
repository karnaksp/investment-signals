"""Pure domain models, classification, and Intraday-aligned Telegram HTML cards for SWING horizon."""

from __future__ import annotations

import html
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from tinvest_signal_engine.domain.indicators.bond_lab_patterns import (
    BOND_LAB_SHADOW_SIGNAL_TYPES,
    BOND_SIGNAL_LABELS_RU,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import format_display_ticker


class SignalHorizon(StrEnum):
    """Explicit trading horizon separating fast intraday impulses from multi-day swings."""

    INTRADAY = "INTRADAY"
    SWING = "SWING"


SWING_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        # Legacy types kept for backward compatibility of existing Redis records
        "swing_volatility_squeeze_breakout_long",
        "swing_volatility_squeeze_breakout_short",
        "swing_daily_sfp_reversal_long",
        "swing_daily_sfp_reversal_short",
        "swing_pullback_trend_continuation_long",
        "swing_pullback_trend_continuation_short",
        "swing_positioning_crowding_reversal_long",
        "swing_positioning_crowding_reversal_short",
        "swing_relative_value_parity_long",
        "swing_relative_value_parity_short",
        # Modern non-EMA geometric, ICT, Wyckoff, VCP, and RS factor swing patterns
        "swing_vcp_breakout_long",
        "swing_vcp_breakout_short",
        "swing_wyckoff_spring_long",
        "swing_wyckoff_upthrust_short",
        "swing_double_bottom_breakout_long",
        "swing_double_top_breakdown_short",
        "swing_triangle_breakout_long",
        "swing_triangle_breakdown_short",
        "swing_daily_fvg_mss_long",
        "swing_daily_fvg_mss_short",
        "swing_failed_breakdown_long",
        "swing_failed_breakout_short",
        "swing_nr7_mother_expansion_long",
        "swing_nr7_mother_expansion_short",
        "swing_rs_leader_breakout_long",
        "swing_rs_laggard_breakdown_short",
        # TradingView / Quant composite Trend Impulse Channels (Zeiierman) & multi-layer setups
        "swing_tic_flip_long",
        "swing_tic_flip_short",
        "swing_tic_retest_long",
        "swing_tic_retest_short",
        "swing_tic_step_momentum_long",
        "swing_tic_step_momentum_short",
        "swing_avwap_pinch_breakout_long",
        "swing_avwap_pinch_breakout_short",
        "swing_squeeze_fire_composite_long",
        "swing_squeeze_fire_composite_short",
        "swing_vixfix_panic_reclaim_long",
        "swing_lorentzian_channel_long",
        "swing_lorentzian_channel_short",
        "swing_vp_poc_reclaim_long",
        "swing_vp_poc_rejection_short",
        # Swing Pattern Lab discovered multi-day detectors (Track 1 + Track 3)
        "swing_tight_3bar_coil_short",
        "swing_sym_triangle_breakout_long",
        "swing_nr7_context_break_short",
        "swing_id_nr4_expansion_short",
        # Swing Pattern Lab discovered multi-day detectors (Track 2 + Track 4)
        "swing_linreg_chan_rev_short",
        "swing_clenow_r2_pb_short",
        "swing_donchian_pb_short",
        "swing_rs_pb_cont_short",
        # Swing Pattern Lab discovered multi-day detectors (Track 5 + Track 2 bonus)
        "swing_pb_below_mid_short",
        "swing_oi_crowd_z_rev_short",
        "swing_oi_djur_surge_short",
        "swing_oi_retail_trap_short",
        # Swing Pattern Lab discovered multi-day detectors (Track 7 ML pure-stdlib)
        "swing_ml_exhaustion_lr_short",
        "swing_ml_confluence5_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 5: VSA / Connors / BB-KC)
        "swing_vsa_effort_no_res_short",
        "swing_connors_rsi3_ob_short",
        "swing_bb_kc_squeeze_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 6: SuperTrend / Hurst / Connors RSI2)
        "swing_supertrend_pb_short",
        "swing_hurst_pb_down_short",
        "swing_connors_rsi2_90_prevconf_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 7: OBV / ADX-DI)
        "swing_obv_brk20_mid_short",
        "swing_adx_comp_diflip_short",
        "swing_adx_comp_diflip_mid_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 8: Mass Index / VPT / EFI / ER / Ichimoku)
        "swing_mass_bulge_efi_short",
        "swing_vpt_brk20_mid_short",
        "swing_efi13_zero_cross_short",
        "swing_er20_crypto_brk_short",
        "swing_ichi_cloud_brk_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 9: Vortex / CVI / Inverse Fisher RSI LONGs)
        "swing_vortex14_brk15_long",
        "swing_cvi_exp_brk_crypto_long",
        "swing_ifish5_os_ols_crypto_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 10: BoP / Awesome Oscillator / VWAP10)
        "swing_bop_shift_short",
        "swing_ao_saucer_crypto_short",
        "swing_ao_twin_peaks_short",
        "swing_vwap10_pb_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 11: Williams Alligator+Fractal / KVO)
        "swing_allig_mouth_short",
        "swing_kvo_sig_dn_ols_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 12: Volume-Weighted RSI(10) gap)
        "swing_vwrsi10_gap_m8_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 13: TSI-RMA(30,13) zero-cross)
        "swing_tsi_rma30_zero_dn_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 14: Wilder-ATR STARC20 LONG)
        "swing_starc20_up_brk_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 15: Fosback NVI/PVI dual breakdown)
        "swing_nvi_pvi_conf_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 16: STARC squeeze LONG / Woodies CCI / Ehlers ITrend)
        "swing_starc_sqz_up_long",
        "swing_wcci14_zlr_short",
        "swing_itrend_pb_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 17: Arnaud Legoux MA Gaussian cross)
        "swing_alma_x10_30_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 18: Chande Kroll Stop breakdown)
        "swing_cks8_brk_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 19: Schwager Volatility Ratio & Gann HiLo Activator)
        "swing_svr5_20_lo70_dn_short",
        "swing_gann3_sma50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 20: VCP ADR(5<10<20) crypto breakdown)
        "swing_vcp_adr_crypto_brk_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 21: Ulcer Index(14) 30d Q3 crypto breakout down)
        "swing_ui14_q3_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 22: 20-weekday negative return skewness breakdown)
        "swing_skew20_neg_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 23: 30-weekday excess kurtosis >= +2.0 breakdown)
        "swing_kurt30_hi2_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 24: Lo-MacKinlay VR(10,40) > VR(2,40) >= 1.05)
        "swing_vr2_10_exp_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 25: Kaufman ER(28) >= 0.35 3d bounce rejection)
        "swing_er28_pb3_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 26: VSA Hidden Supply crypto & Parkinson PK(5)/PK(20))
        "swing_vsa_hidsup_crypto_short",
        "swing_pk5_20_lo75_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 27: causal 5-weekday Darvas Box breakdown)
        "swing_darvas5_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 28: dry-volume 6-weekday flat shelf below SMA50)
        "swing_shelf6_dry_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 29: dry-vol 6d crypto shelf > SMA75 LONG & 3d VDU short)
        "swing_shelf6_dry_s75_crypto_long",
        "swing_vdu3_dry80_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 30: 6-weekday close-body shelf below SMA50)
        "swing_clshelf6_dry100_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 31: close-POC VA20 crypto LONG & Kendall tau(20) 5d close-shelf)
        "swing_cpoc_va20_mig_crypto_long",
        "swing_kt20_m35_clsh5_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 32: Dow/Fib 50% failed bounce & close-POC VA20 dn lag8 + KT20)
        "swing_fib50_fail_d90_short",
        "swing_cpoc_va20_dn_l8_kt35_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 33: W double-bottom close neckline LONG & high-vol 5d coil LH short)
        "swing_wbot_neck_dry_long",
        "swing_hvcoil5_lh_s50_short",
        "swing_hv_bnc2_trig120_s50_short",
        "swing_hv_brk5_v18_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 35: Bulkowski close-only TFP & Descending Triangle HV)
        "swing_tfp_cl_hv120_short",
        "swing_dtri_cl_hv120_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 36: Measured Move Down HV & OBV bullish div crypto LONG)
        "swing_mmd_cl_hv120_short",
        "swing_obv_div_hv120_crypto_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 37: IQR10+MFI14 HV short & close-only Rectangle breakout LONG)
        "swing_iqr10_mfi14_hv120_short",
        "swing_rect_bot_hv120_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 38: MAD10+CMF20 HV short & tight Rectangle breakdown)
        "swing_mad10_cmf20_m05_hv120_short",
        "swing_rect_top_tol06_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 39: MAD10+DI- HV short & VW-ROC10 HV short)
        "swing_mad10_dim_hv120_short",
        "swing_vwroc10_dn_hv120_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 40: close-only CRR expansion crypto & Aroon20 SPBFUT)
        "swing_crr15_comp_crypto_short",
        "swing_aroon20_dn_hv120_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 41: body compression expansion & CMO20 cross TQBR)
        "swing_body_comp5_exp15_short",
        "swing_cmo20_xm20_hv120_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 42: VDU->40d high crypto LONG & DeMarker14 TQBR short)
        "swing_hi40_vdu5_crypto_long",
        "swing_dem14_x45_hv120_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 43: 20d VDU floor->40d high LONG & Coppock-WMA rollover TQBR)
        "swing_vdu20_hi40_hv120_long",
        "swing_copp5_turn_dn_hv120_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 44: NR4+VDU SPBFUT LONG & NR4+absorption TQBR LONG)
        "swing_nr4_vdu85_s50_long",
        "swing_nr4_churn_s50_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 45: High-Tight Flag LONG & OLS(20) rebound snap-back SHORT TQBR)
        "swing_htf_p25_f10_long",
        "swing_ols20_snap_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 46: rolling Inside-Week breakdown below SMA(50) TQBR)
        "swing_iw5_brk_s50_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 47: Measured Move Down VDU TQBR & Kendall regime flip SPBFUT LONG)
        "swing_mmd_20_10_vdu_short",
        "swing_kflip40_10_vr08_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 48: RCR(5/5)<=0.65 & Kendall tau(20)+7d pause TQBR SHORT)
        "swing_rcr_hl_5_65_short",
        "swing_kpause20_7_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 49: CC-vol/Parkinson-MAD crypto 24/7 SHORT)
        "swing_cc_park15_r115_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 50: lag-1 autocorrelation persistence SPBFUT LONG)
        "swing_ac1_20_15_h20_s50_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 51: Wald-Wolfowitz runs persistence SPBFUT LONG)
        "swing_runs25_m08_h15_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 52: bullish-trap bearish engulfing < prev.low crypto 24/7 SHORT)
        "swing_ben_prevl_s50_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 53: failed HV 5d Wyckoff spring bounce fade crypto 24/7 SHORT)
        "swing_spring5_hv13_fade_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 54: SMA20 kiss & 6d/10d low-sweep HV bounce fade crypto 24/7 SHORT)
        "swing_sma20_kiss_hv10_crypto_short",
        "swing_sw10_6_hv12_s50_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 55: Fib 61.8% kiss crypto SHORT & red lower-wick 20d sweep SPBFUT SHORT)
        "swing_fib618_30_hv10_crypto_short",
        "swing_bear_wick20_hv10_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 56: Spearman rho(40) coiled inside-bar mother breakout SPBFUT LONG)
        "swing_spear40_coiled2_s50_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 57: causal t-1 FUTOI jur-net Z60 coiled inside-bar mother breakout SPBFUT LONG)
        "swing_oi_jnz_coiled2_s50_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 58: FUTOI retail-long Z60 red lower-wick 10d sweep SPBFUT SHORT & 2-red HV reclaim fade crypto SHORT)
        "swing_oi_rlz10_bwick10_short",
        "swing_pb2_hv10_s50_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 59: FUTOI jur-long-share Z60 bwick10 SPBFUT SHORT, MOEX tax-period bwick20 TQBR SHORT, crypto 2-green upper-wick40 fade SHORT)
        "swing_oi_jlsz_m10_bwick10_short",
        "swing_tax_bwick20_short",
        "swing_g2_uwick40_vr08_s50_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 60: FUTOI jur-long-share Z60 NR7 breakdown SPBFUT SHORT, green hammer trap at 20d low TQBR SHORT)
        "swing_oi_jlsz_m10_nr7dn_short",
        "swing_bwick20_grn_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 61: FUTOI jur-net Z60 red inside bar < SMA50 & pure Dark Cloud Cover SPBFUT SHORT, non-hammer green reclaim 20d low TQBR SHORT)
        "swing_oi_jnz_m10_ib_red_s50_short",
        "swing_oi_jnz_m10_dc_pure_short",
        "swing_grn_lo20_cp60_nolw_hv08_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 62: FUTOI jur-net Z60 2-red + green bounce cp>=0.50 SPBFUT SHORT)
        "swing_oi_jnz_m10_2red_grn_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 63: FUTOI jls Z60 2-red doji / red inside bar SPBFUT SHORT + 5d jur-net & OI inflow 2-green red pullback SPBFUT LONG)
        "swing_oi_jlsz_m10_2red_doji_short",
        "swing_oi_jlsz_m10_2red_ib_red_short",
        "swing_oi_djnz5_p10_doip_2grn_red_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 64: 7d FUTOI fresh short buildup inside-doji SHORT + 5d long-liquidation exhaustion green break LONG)
        "swing_oi_fsb_jn7_inside_doji_short",
        "swing_oi_lliq_jn5_grn_brk_long",
        "swing_oi_dspread7_coiled2_doji_short",
        "swing_oi_djnz7_inside_red_hi_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 66: TQBR volume gap-down bounce trap + FUTOI level-spread VSA no-demand SHORT + 5d dspread upper-wick sweep LONG)
        "swing_gap_dn_hv15_grn_short",
        "swing_oi_lspread20_vsa_no_dem_short",
        "swing_oi_dspread5_uwick10_red_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 67: 4-tuple FUTOI retail-long Z60 NR7 green & level-spread VSA no-supply SHORT SPBFUT)
        "swing_oi_rlz10_nr7_grn_short",
        "swing_oi_lspread20_vsa_no_sup_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 68: low-ATR inside-bar breakdown TQBR SHORT + 4-tuple FUTOI gap-down reclaim LONG & lo20 trap SHORT SPBFUT)
        "swing_ib_dn_atr_lo_short",
        "swing_oi_jnz_p10_gd04_recl_long",
        "swing_oi_rlz10_lo20_fail_grn_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 69: low-ATR bearish engulfing HV TQBR SHORT + 4-tuple FUTOI high-TR doji SHORT & 5d dspread green marubozu LONG SPBFUT)
        "swing_atrl80_bear_eng_hv10_short",
        "swing_oi_rlz10_tr15_doji_short",
        "swing_oi_dspread5_maru_grn_tr12_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 70: low-ATR high-vol red TQBR+SPBDMFUT SHORT, green->red HV TQBR SHORT, 4-tuple FUTOI gap-up HV SPBFUT SHORT)
        "swing_atrl80_red_hv15_short",
        "swing_atrl80_grn_red_hv12_short",
        "swing_oi_rlz10_gap_up04_hv10_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 71: Parkinson compression outside red TQBR, dry gap-up FUTOI SPBFUT, low-ATR TR expansion & TTM squeeze 3-green->red SPBDMFUT)
        "swing_prkl80_out_red_hv10_short",
        "swing_oi_rlz10_gap_up04_dry80_short",
        "swing_atrl80_tr13_crypto_short",
        "swing_ttm15_3grn_red_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 72: dual PK+TTM TR expansion red TQBR, 5d jur-net outflow dry gap-up FUTOI SPBFUT, TTM squeeze 2-green->red HV SPBDMFUT)
        "swing_prkl80_ttm15_tr13_red_short",
        "swing_oi_djnz5_m10_gap_up04_dry80_short",
        "swing_ttm15_2grn_red_hv12_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 73: dual YZ+TTM grn->red HV TQBR, jur-net Z60 dry red & gap-up doji FUTOI SPBFUT, GK compression 2grn->red dry crypto-only SPBDMFUT)
        "swing_yzttm15_grn_red_hv10_short",
        "swing_oi_jnz_m10_dry70_red_short",
        "swing_oi_jnz_m10_gu04_doji_short",
        "swing_gk80_2grn_red_dry80_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 74: GK vol-of-vol + TTM 5d low breakdown TQBR, drift-free RS vol-of-vol TR>=1.5x crypto-only SPBDMFUT)
        "swing_vovgk70_ttm15_brk_lo5_red_short",
        "swing_vovrs70_tr15_red_crypto_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 75: drift-free RS compression green inside bar without prior panic crypto-only SPBDMFUT LONG)
        "swing_rs80_ib_grn_np04_crypto_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 76: 4-tuple FUTOI 6d OI outflow Z60 <= -0.50 + PK vol-of-vol <= 0.75 red inside bar SPBFUT SHORT)
        "swing_oi_doi6_m05_vovpk75_ib_red_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 77: non-vol-compression upper-wick Z90>=1.50 subavg green after 3d rally crypto-only SPBDMFUT SHORT; 4-tuple FUTOI 6d OI outflow + PK VoV<=0.75 hammer trap SPBFUT SHORT)
        "swing_uwz90_r3_subavg_crypto_short",
        "swing_oi_doi6_m05_vovpk75_hammer_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 78: 4-tuple FUTOI 7d OI outflow + GK VoV<=0.75 Dark Cloud Cover SPBFUT SHORT)
        "swing_oi_doi7_m06_vovgk75_dark_cloud_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 79: 2d ATR-norm close-to-low Z90>=0.75 green after 2d dip crypto-only SPBDMFUT LONG; 5d/20d body/range compression bearish engulfing TQBR SHORT)
        "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long",
        "swing_bf_comp80_hv10_bear_eng_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 80: body/range compression hanging-man TQBR SHORT; first +dOI blow-off body/range compression shooting-star SPBFUT SHORT)
        "swing_bf_comp80_hv15_hang_man_short",
        "swing_oi_doi7_p05_bf80_shoot_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 81: CLV variance coiling hi5_fail TQBR SHORT; 2d CLV Z60 exhaustion crypto-only SPBDMFUT SHORT; +dOI5 bf_comp80 NR7 red SPBFUT SHORT)
        "swing_clvc80_hv15_hi5_fail_short",
        "swing_clv2_w60_z125_r3p_red_crypto_short",
        "swing_oi_doi5_w60_p075_bf80_nr7_red_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 82: dual CLV/body comp r2p red & dry CLV15 NR7 red crypto-only SPBDMFUT SHORTs; +dOI5 CLV comp green marubozu SPBFUT LONG)
        "swing_cb20_85_80_hv10_r2p_red_crypto_short",
        "swing_clvc15_75_dry80_nr7_red_crypto_short",
        "swing_oi_doi5_w45_p075_clvc80_maru_grn_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 83: VSA churn+bf_comp morning star TQBR LONG; dual 15d CLV/body comp red-green reversal crypto-only SPBDMFUT LONG; -dOI7 dual CLV/body comp doji r3p SPBFUT SHORT)
        "swing_ch160_bfc20_85_mstar_long",
        "swing_cb15_75_90_hv10_red_grn_crypto_long",
        "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 84: dual 20d CLV/range comp piercing line TQBR LONG; VSA churn+range comp hanging man TQBR SHORT; dry-vol dual 20d body/range comp bearish engulfing crypto-only SPBDMFUT SHORT)
        "swing_cr20_90_70_piercing_long",
        "swing_ch175_rngc20_85_hang_man_short",
        "swing_br20_90_90_dry80_bear_eng_crypto_short",
        "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long",
        "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 86: gap+body comp hanging man TQBR SHORT; platykurtic 20d tail red IB crypto-only SPBDMFUT SHORT; non-dOI jur_net Z60 + signed vol imb bullish engulfing SPBFUT LONG)
        "swing_gapc20_80_bf90_hv10_hang_man_short",
        "swing_kul20_m02_hv10_ib_red_crypto_short",
        "swing_oi_jn60_p100_svip20_bull_eng_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 87: dry SVI10 piercing TQBR LONG; platykurtic body-comp grn-red & positive AC1 dry marubozu crypto-only SPBDMFUT SHORT; non-dOI jur_net Z60 + up/down vol ratio shooting star SPBFUT SHORT)
        "swing_svi10_p35_dry85_piercing_long",
        "swing_kul20_m04_bf90_dry90_grn_red_crypto_short",
        "swing_acp05_20_dry90_maru_red_crypto_short",
        "swing_oi_jn60_p075_ud10_ge125_shoot_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 88: SVI20 dry CLV-coil bear eng TQBR SHORT; CLV-skew25 doji crypto LONG, platykurtic<=0 CLV-coil doji25 & AC1>=+0.10 rc90 dry hanging man crypto SHORT; non-dOI lspread60<=-1.50 udvr20>=1.35 maru grn SPBFUT LONG)
        "swing_svi20_p45_dry95_cc90_bear_eng_short",
        "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long",
        "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short",
        "swing_acp10_20_rc90_dry90_hang_man_crypto_short",
        "swing_oi_ls60_m150_ud20_ge135_maru_grn_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 89: 10d depressed CLV mean + CLV-coil hv10 brk5 TQBR LONG; SVI25 dry gap-comp dark cloud TQBR SHORT; AC1(30)>=+0.20 doji & AC1(30)>=+0.15 bf90 dry red-green crypto-only SPBDMFUT LONG; non-dOI lspread60>=+1.00 udvr20>=1.35 outside green SPBFUT LONG)
        "swing_clvs10_m20_hv10_cc90_brk5_grn_long",
        "swing_svi25_p30_dry80_gc85_dc_short",
        "swing_acp20_30_doji_r3n_crypto_long",
        "swing_acp15_30_dry95_bf90_red_grn_crypto_long",
        "swing_oi_ls60_p100_ud20_ge135_out_grn_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 90: 10d depressed CLV mean + range-coil dry DC TQBR SHORT; Kendall tau-b(15)<=-0.50 CLV-coil dry outside green TQBR LONG; 2-factor CLV-mean(10) range-coil doji25 crypto-only SPBDMFUT LONG; non-dOI jur_net Z60>=+1.00 udvr20<=0.80 hi5_fail SPBFUT SHORT)
        "swing_clvs10_m20_dry80_rc90_dc_short",
        "swing_kt15_m50_dry80_cc90_out_grn_long",
        "swing_clvs10_m20_rc90_doji25_r3n_crypto_long",
        "swing_oi_jn60_p100_ud20_le80_hi5_fail_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 91: SVI25 gap-coil hi5_fail & up-day frac15 dry range-coil hi10_fail TQBR SHORT; Spearman rho(20) doji25 crypto LONG & 2-factor runs_z(20) hanging-man crypto SHORT; non-dOI lspread60<=-1.50 SVI15<=-0.30 red marubozu SPBFUT SHORT)
        "swing_svi25_p40_hv09_gc80_hi5_fail_short",
        "swing_pf15_ge65_dry80_rc90_hi10_fail_short",
        "swing_sr20_p75_hv10_doji25_r3n_crypto_long",
        "swing_rz20_m10_hang_man_crypto_short",
        "swing_oi_ls60_m150_svi15_m30_maru_red_short",
        # Swing Pattern Lab discovered multi-day detectors (Iter 92: log-Amihud Z30 gap-coil DC, pf20<=30% dry range-coil shooting star & alt_rate15>=65% CLV-coil red IB TQBR SHORT; 2-factor Spearman rho(20) out_grn, runs_z(25)>=+1.20 dry doji25 & Amihud5/20>=1.25 dry bull_eng crypto-only SPBDMFUT LONG)
        "swing_amiz30_ge15_gc80_dc_short",
        "swing_pf20_le30_dry80_rc90_shoot_short",
        "swing_alt15_ge65_hv09_cc90_ib_red_short",
        "swing_sr20_p75_out_grn_crypto_long",
        "swing_rz25_p12_dry95_doji25_r3n_crypto_long",
        "swing_ami_ge125_dry95_bull_eng_crypto_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 93: SVI30 range-coil hanging man, Amihud5/20 CLV-coil piercing LONG & Amihud5/20 range-coil doji25 TQBR SHORT [ALL 3 RAW_BR PA|AP!]; wick-asym15 dry red->grn, runs_z30 dry evening star SHORT & signed-range-imbalance15 dry hammer crypto-only SPBDMFUT [ALL AP730+AP1200!])
        "swing_svi30_p25_hv09_rc90_hang_man_short",
        "swing_amir20_ge120_cc90_piercing_long",
        "swing_amir20_ge135_hv09_rc90_doji25_r3p_short",
        "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long",
        "swing_rz30_p08_dry95_evstar_crypto_short",
        "swing_srngi15_m20_dry95_hammer_crypto_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 94: Campbell-Grossman-Wang rv_corr15 dry 2grn->red SHORT & hv 2red->grn LONG [OV=0.000], 2-factor SVI30 body-coil green inside bar TQBR LONG [OV=0.029]; wick-asym25 body-coil dry doji25 SHORT, signed-range-imb15 hv red marubozu SHORT [PLAT 20/27] & wick-asym15 hv doji25 crypto-only SPBDMFUT LONG [ALL AP730+AP1200!])
        "swing_rvc15_m45_dry85_rc90_2grn_red_short",
        "swing_rvc15_m45_hv09_rc90_2red_grn_long",
        "swing_svi30_p35_bf90_ib_grn_long",
        "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short",
        "swing_srngi15_p15_hv10_maru_red_crypto_short",
        "swing_wka15_p06_hv09_doji25_r3n_crypto_long",
        # Swing Pattern Lab discovered multi-day detectors (Iter 95: rv_corr20 gap-coil dry green inside bar LONG, 2-factor signed-body-imb25 CLV-coil green NR7 LONG & 2-factor semivariance-imb20 dry dark cloud TQBR SHORT; downside-dominated UDVR15 body-coil red inside bar SHORT & vol-weighted CLV15 dry bull engulfing crypto-only SPBDMFUT LONG [ALL AP730+AP1200!]; non-dOI ls60 retail-jur + vwclv10 red marubozu SPBFUT SHORT [LOSO 4/4, 6/6 ctrl!])
        "swing_rvc20_p55_dry80_gc85_ib_grn_long",
        "swing_sbim25_p40_cc90_nr7_grn_long",
        "swing_svim20_m35_dry85_dc_short",
        "swing_udvr15_le80_bf90_ib_red_crypto_short",
        "swing_vwclv15_m10_dry95_bull_eng_crypto_long",
        "swing_oi_ls60_m125_vwclv10_p15_maru_red_short",
        "swing_vwclv25_p15_hv09_cc90_shoot_short",
        "swing_svim25_p50_hv10_rc90_2red_grn_long",
        "swing_er20_ge45_dry80_cc90_out_grn_long",
        "swing_svim20_p20_dry85_brk5_grn_crypto_long",
        "swing_svim20_p35_dry95_rc90_ib_red_crypto_short",
        "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short",
        "swing_preff15_ge35_bf90_grn_red_short",
        "swing_cvc25_p25_hv10_cc90_dc_short",
        "swing_er25_ge40_hv09_bf90_nr7_red_short",
        "swing_ulasym20_p45_dry95_hang_man_crypto_short",
        "swing_svim15_p20_hv09_doji_r2n_crypto_long",
        "swing_rskew15_p40_hv09_rc90_ib_red_short",
        "swing_cvc25_p25_dry85_piercing_long",
        "swing_rskew20_m40_dry80_bf90_bull_eng_long",
        "swing_preff12_le12_hv10_gc80_nr7_red_short",
        "swing_preff12_le20_dry85_cc90_shoot_crypto_short",
        "swing_er20_le25_hv10_bf90_hang_man_crypto_short",
        "swing_ulv20_p22_dry80_rc90_hi5_fail_short",
        "swing_vslp20_p40_dry85_gc80_maru_grn_long",
        "swing_vslp20_p25_dry85_rc90_bull_eng_long",
        "swing_rskew15_m40_dry85_cc90_hi5_fail_short",
        "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long",
        "swing_ulv15_p12_dry95_bear_eng_crypto_short",
        "swing_vcv15_ge105_dry80_evstar_short",
        "swing_clvac20_ge15_hv09_rc90_shoot_short",
        "swing_clvac15_ge30_dry85_bf90_nr7_grn_long",
        "swing_rskew15_m40_hv10_gc80_shoot_short",
        "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long",
        "swing_vslp25_m40_dry95_doji_r2n_crypto_long",
        "swing_clvac25_ge30_rc90_ib_grn_long",
        "swing_retac20_le25_dry80_gc85_shoot_short",
        "swing_vwsk20_p40_dry80_bf90_out_grn_long",
        "swing_retac20_ge25_rc90_out_grn_long",
        "swing_retac20_le25_nr7_red_crypto_short",
        "swing_retac15_ge10_dry95_mstar_crypto_long",
        "swing_srun20_p110_rc90_nr7_red_short",
        "swing_retac15_le25_dry80_gc80_piercing_long",
        "swing_gkp20_ge120_dry80_hi5_fail_short",
        "swing_vac25_ge15_dry105_rc90_piercing_crypto_long",
        "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short",
        "swing_gkp15_le94_hv10_cc90_ib_grn_long",
        "swing_vac15_le30_gc80_ib_grn_long",
        "swing_srun25_m110_hv09_gc80_brk5_grn_long",
        "swing_imp20_m30_dry85_gc80_hammer_long",
        "swing_imp15_p10_hv10_ib_grn_crypto_long",
        "swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long",
        "swing_vwz20_p130_dry95_mstar_crypto_long",
        "swing_imp25_p15_hv09_nr7_red_short",
        "swing_vr3_20_ge135_hv09_shoot_short",
        "swing_vr3_15_ge135_dry80_cc90_shoot_short",
        "swing_gkpr15_le92_dry80_bf90_grn_red_short",
        "swing_vr3_15_le65_hv10_rc90_hammer_long",
        "swing_rvc15_le05_dry95_bf90_hang_man_crypto_short",
        "swing_vrc20_le72_dry95_rc90_red_grn_crypto_long",
        "swing_bvc20_le20_hv10_cc90_bull_eng_long",
        "swing_bvc15_le15_dry80_cc90_bull_eng_long",
        "swing_ocgap15_ge35_hv10_gc85_red_grn_long",
        "swing_rsk15_le20_hv10_cc90_mstar_long",
        "swing_hlac15_ge20_hv09_bf90_mstar_crypto_long",
        "swing_rsk20_ge180_hv09_ib_grn_crypto_long",
        "swing_brc15_ge48_hv09_gc85_hang_man_short",
        "swing_gds15_ge68_dry85_bf90_dc_short",
        "swing_brc15_ge45_hv10_shoot_crypto_short",
        "swing_brc20_le00_hv10_rc90_doji25_r3p_short",
        "swing_brc20_lem10_hv09_cc90_2red_grn_long",
        "swing_riqr20_ge90_dry80_gc80_nr7_red_short",
        "swing_pccz15_lem140_dry85_cc90_nr7_grn_long",
        "swing_rac2_20_lem25_dry85_cc90_nr7_grn_long",
        "swing_sbvs15_lem60_dry85_bf90_bear_harami_short",
        "swing_vr3q20_le20_hv10_doji30_r5p_crypto_short",
        "swing_brc25_ge30_hv09_rc90_hammer_crypto_long",
        "swing_rac2_20_ge30_hv09_hammer_crypto_long",
        "swing_bva15_ge20_dry80_rc90_maru_grn_long",
        "swing_drs20_le42_hv10_cc90_out_grn_long",
        "swing_rac2_25_ge25_hv10_rc90_maru_grn_long",
        "swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short",
        "swing_clva2_25_lem20_dry85_rc90_hi10_fail_short",
        "swing_hlmm25_le76_dry80_grn_red_short",
        "swing_riqr20_ge95_dry85_rc90_hang_man_short",
        "swing_bva18_lem25_dry95_maru_red_crypto_short",
        "swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long",
        "swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long",
        "swing_oi_ls60_m075_drs25_ge60_maru_grn_long",
        "swing_oi_ls60_m100_clvs12_ge50_maru_grn_long",
        "swing_clvmm20_lem22_dry85_cc90_ib_grn_long",
        "swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long",
        "swing_bva15_ge20_cc90_nr7_grn_long",
        "swing_bva15_ge32_bf90_out_grn_long",
        "swing_clvmm25_ge22_dry80_rc90_hang_man_short",
        "swing_clvmm15_ge22_dry80_rc90_ib_red_short",
        "swing_rkurt25_lem80_dry85_rc90_hang_man_short",
        "swing_drs25_le34_hv09_rc90_doji30_r5p_short",
        "swing_bva20_lem32_dry80_cc90_twzr_top_short",
        "swing_rcv20_ge55_evstar_crypto_short",
        "swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long",
        "swing_oi_jn60_m075_hlmm25_le76_grn_red_short",
        "swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long",
        "swing_oi_rl60_m100_drs25_ge58_shoot_short",
        "swing_clvmm25_lem22_rc90_out_grn_long",
        "swing_arac2_15_ge22_hv10_rc90_twzr_bot_long",
        "swing_urask20_ge25_dry85_gc80_brk5_grn_long",
        "swing_gvc25_lem20_cc90_mstar_long",
        "swing_bsent20_le78_rc90_maru_grn_long",
        "swing_urask15_lem25_hv10_dc_short",
        "swing_wis15_ge38_dc_short",
        "swing_wis25_le22_dry85_gc80_hang_man_short",
        "swing_wis15_ge38_dry80_bf90_bear_eng_short",
        "swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short",
        "swing_hiqrs12_ge140_hv09_bear_harami_crypto_short",
        "swing_lws20_ge90_rc90_doji30_r5n_crypto_long",
        "swing_rcv15_le38_rc90_nr7_red_crypto_short",
        "swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short",
        "swing_oi_jn60_p125_pgkd25_le05_maru_red_short",
        "swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short",
        "swing_bsent20_ge99_hv10_out_grn_long",
        "swing_baac2_20_lem30_dry85_rc90_maru_grn_long",
        "swing_vwclv25_ge66_piercing_long",
        "swing_hiqrs20_ge152_dry85_cc90_brk5_grn_long",
        "swing_rmadz15_lem67_dry85_bf90_maru_grn_long",
        "swing_lws15_le06_hv10_cc90_evstar_short",
        "swing_urask25_lem15_dry85_rc90_ib_red_short",
        "swing_wis20_le25_hv09_cc90_hi5_fail_short",
        "swing_uwsk25_ge95_dry85_bf90_out_red_short",
        "swing_dbs20_ge72_bf90_shoot_short",
        "swing_baac2_15_lem36_dry85_gc85_evstar_short",
        "swing_hiqrs20_ge146_dry90_twzr_top_crypto_short",
        "swing_cvc15_ge16_dry80_twzr_bot_crypto_long",
        "swing_gvc20_ge19_dry105_bear_harami_crypto_short",
        "swing_oi_rl60_p100_arac2_20_gem01_nr7_red_short",
        "swing_oi_jn60_p075_gvc25_lem14_mstar_long",
        "swing_brsk20_ge31_hv09_piercing_long",
        "swing_trmz20_ge85_cc90_hv10_ib_grn_long",
        "swing_hiqrs25_le85_cc90_dry85_maru_red_short",
        "swing_baac2_15_ge21_dry85_hi5_fail_short",
        "swing_cgc15_ge38_gc85_dry85_out_red_short",
        "swing_ubs20_le12_rc90_dry85_ib_red_short",
        "swing_vwclv25_le43_bf90_evstar_short",
        "swing_udvr12_ge33_gc85_nr7_grn_crypto_long",
        "swing_oi_lsp60_m150_uwsk15_ge69_bull_eng_long",
        "swing_oi_rl60_m100_brsk25_lem05_nr7_red_short",
        "swing_oi_lsp60_p100_rmadz20_lem73_doji30_r5p_short",
        "swing_pyzr15_ge102_rc90_dry85_bull_harami_long",
        "swing_trcv25_le36_cc90_dry85_bull_harami_long",
        "swing_ulwc20_lem36_cc90_hv09_mstar_long",
        "swing_crac2_20_lem21_rc90_dry85_maru_red_short",
        "swing_hla2_15_ge15_hv09_nr7_red_short",
        "swing_ulwc20_lem29_bf90_dry85_shoot_short",
        "swing_trcv20_le34_dry85_hang_man_short",
        "swing_vbl1_15_lem14_bf90_dry85_brk5_red_short",
        "swing_bkurt15_gem77_dry85_hi10_fail_short",
        "swing_ubs20_le12_rc90_doji30_r5p_short",
        "swing_pyzr15_le88_cc90_dry85_2grn_red_short",
        "swing_trcv20_le40_dry95_bull_harami_crypto_long",
        "swing_oi_rl60_p075_ulwc20_lem18_hang_man_short",
        "swing_oi_jn60_m075_wis15_ge33_brk5_grn_long",
        "swing_rvl1_20_ge21_gc85_dry85_ib_grn_long",
        "swing_gbrs20_le37_cc90_hv09_hammer_long",
        "swing_rvl1_25_ge18_hv09_mstar_long",
        "swing_vbl1_15_lem03_cc90_hv09_bear_harami_short",
        "swing_bkurt20_gem81_cc90_hv09_hang_man_short",
        "swing_crac2_25_ge17_gc85_hv09_dc_short",
        "swing_rvl1_25_lem26_hv09_ib_red_short",
        "swing_hlsl15_le40_rc90_bear_harami_short",
        "swing_gbrs25_le40_rc90_hv09_shoot_short",
        "swing_vbl1_12_ge36_cc90_dry90_doji30_r5p_crypto_short",
        "swing_be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short",
        "swing_oi_jn60_m075_gbrs20_ge71_doji30_r5p_short",
        "swing_oi_lsp60_m150_udwd15_lem07_nr7_grn_long",
        "swing_gabsa1_25_lem20_gc85_dry85_out_grn_long",
        "swing_pe3_25_le83_rc90_dry85_bull_harami_long",
        "swing_wasc_25_lem21_rc90_dry85_lo5_fail_grn_long",
        "swing_be4b_25_ge98_hv09_nr7_red_short",
        "swing_lvsk_25_lem18_bf90_dry85_bear_eng_short",
        "swing_amiha1_20_lem25_cc90_ib_red_short",
        "swing_be4b_20_ge97_gc85_hang_man_short",
        "swing_dp5vc_25_ge34_cc90_evstar_short",
        "swing_pe3_25_le83_bf90_dry85_bear_harami_short",
        "swing_oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short",
        "swing_oi_rl60_m125_gabsa1_20_lem14_doji30_r5p_short",
        "swing_oi_rl60_m125_amiha1_20_gem01_nr7_red_short",
        "swing_amsk_12_le29_bc90_dry80_sweep10_grn_long",
        "swing_gabsa1_25_lem18_bc90_dry80_brk5_grn_long",
        "swing_clvrac1_20_lem27_cc90_dry80_piercing_long",
        "swing_bvl2_25_ge21_rc90_dry85_hang_man_short",
        "swing_amsk_20_ge118_gc85_dry85_bear_harami_short",
        "swing_gbrs_20_ge84_bf90_dry85_shoot_short",
        "swing_wasc_15_ge19_rc90_nr4_grn_crypto_long",
        "swing_wasc_30_ge12_dry105_out_grn_crypto_long",
        "swing_wrac1_10_ge20_dry105_hang_man_crypto_short",
        "swing_oi_jn60_p125_lvac2_15_lem07_nr4_grn_long",
        "swing_oi_rl60_m125_clvrac1_25_ge08_twzr_bot_long",
        "swing_oi_jn60_m075_rtr_15_le60_out_grn_long",
        "swing_oi_jn60_p075_lvac2_20_ge28_hang_man_short",
        "swing_oi_lsp60_m100_amiha1_20_ge07_shoot_short",
        "swing_vrl2_15_ge20_bc90_hv09_maru_grn_long",
        "swing_clvrac1_12_lem38_bc90_hv10_nr4_grn_long",
        "swing_vtsk_25_ge60_cc90_hv09_shoot_short",
        "swing_crl1_15_lem35_gc85_dry85_hang_man_short",
        "swing_rdsk_12_ge82_gc85_hv10_bear_harami_short",
        "swing_wdac2_20_ge11_gc85_dry80_evstar_short",
        "swing_bakurt_25_gem64_bc90_hv09_hi5_fail_short",
        "swing_bvl2_12_ge28_cc90_hv09_nr4_red_short",
        "swing_gabsa1_25_ge13_dry90_bear_eng_short",
        "swing_wasc_25_ge12_hv09_nr4_grn_crypto_long",
        "swing_lvac2_30_ge30_hv10_maru_grn_crypto_long",
        "swing_clvrac1_10_lem41_dry90_shoot_crypto_short",
        "swing_vtsk_15_lem26_hv09_nr4_red_crypto_short",
        "swing_oi_jn60_p100_wrac1_20_lem13_hammer_long",
        "swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long",
        "swing_oi_jn60_m100_amsk_15_ge110_ib_red_short",
        "swing_dvkrt_25_lem79_hv10_out_grn_long",
        "swing_drdvl1_25_ge06_gc85_dry80_twzr_bot_long",
        "swing_bfsk_12_lem19_rc90_hv10_bull_harami_long",
        "swing_bftsl_25_lem16_gc85_hv10_mstar_long",
        "swing_dvkrt_25_ge172_gc85_dry85_nr7_red_short",
        "swing_bftsl_20_ge11_gc85_hv09_hang_man_short",
        "swing_arpos_12_le33_gc85_dry85_shoot_short",
        "swing_vfr_12_ge75_rc90_hv09_bear_harami_short",
        "swing_cssk_15_ge148_cc90_dry80_brk5_red_short",
        "swing_lwuul1_25_lem19_cc90_nr7_grn_crypto_long",
        "swing_midvr2_10_le64_dry80_nr4_grn_crypto_long",
        "swing_bftsl_25_ge17_dry90_ib_grn_crypto_long",
        "swing_wasc_20_ge14_dry90_bull_eng_crypto_long",
        "swing_drdvl1_10_lem42_cc90_hv10_bear_eng_crypto_short",
        "swing_drdvl1_25_lem21_bc90_hv09_hang_man_crypto_short",
        "swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long",
        "swing_inphl_25_le40_hv10_bull_eng_long",
        "swing_cstsl_20_lem23_rc90_dry80_out_grn_long",
        "swing_clvkrt_12_gem62_hv10_twzr_bot_long",
        "swing_clvtsl_12_ge44_gc85_hv10_nr7_grn_long",
        "swing_csac1_20_ge11_cc90_hv10_twzr_top_short",
        "swing_vqtail_25_ge207_rc90_hv09_hang_man_short",
        "swing_dvasy_20_lem31_hv09_shoot_short",
        "swing_inphl_15_ge60_bc90_hv09_dc_short",
        "swing_cstsl_12_ge21_gc85_hv10_evstar_short",
        "swing_cpe3_12_ge975_cc90_dry85_nr7_red_short",
        "swing_bdvt_20_ge70_bc90_dry80_sweep10_red_short",
        "swing_crl1_12_ge20_dry80_bear_harami_short",
        "swing_hlbfl1_15_lem35_hv09_bull_eng_crypto_long",
        "swing_dvasy_25_ge24_rc90_dry105_doji30_r5n_crypto_long",
        "swing_arac1_30_ge16_dry105_hammer_crypto_long",
        "swing_clvtsl_30_lem03_hv10_nr4_grn_crypto_long",
        "swing_bpe3_10_le74_dry90_brk5_red_crypto_short",
        "swing_uwlwl1_30_lem23_hv09_nr4_red_crypto_short",
        "swing_oi_rl60_m075_bdvt_25_le40_nr4_red_short",
        "swing_lv_se1_15_le121_bc90_dry80_mstar_long",
        "swing_uw_clv_l1_15_lem20_cc90_dry80_twzr_bot_long",
        "swing_lw_clv_l1_12_lem36_rc90_dry85_ib_grn_long",
        "swing_cs_spen_25_le79_cc90_dry85_sweep10_grn_long",
        "swing_uwpe3_12_le76_bc90_hv09_nr4_red_short",
        "swing_cs_clvl1_25_lem21_bc90_dry80_hang_man_short",
        "swing_cs_dvl1_25_lem23_rc90_dry80_doji30_r5p_short",
        "swing_cs_spen_25_ge91_dry85_bear_harami_short",
        "swing_bf_tp_12_le50_dry80_dc_short",
        "swing_uw_tp_15_ge77_bc90_hv09_hammer_crypto_long",
        "swing_jac_sk_15_ge64_dry105_brk5_grn_crypto_long",
        "swing_roc_spen_10_ge91_dry105_doji30_r5n_crypto_long",
        "swing_lr_ac3_15_lem19_bc90_hv09_shoot_crypto_short",
        "swing_oi_lsp60_p125_clv_ac3_25_lem093_hang_man_short",
        "swing_ar_dvl1_15_ge34_gc85_hv10_nr4_grn_long",
        "swing_clv_de_15_le78_cc90_dry85_bull_eng_long",
        "swing_cs_gzk_25_le44_gc85_hv09_brk5_grn_long",
        "swing_uw_clv_l1_12_lem15_bc90_dry80_mstar_long",
        "swing_bf_tke_25_ge90_cc90_hv09_maru_grn_long",
        "swing_uw_dvl1_25_ge22_hv09_bear_harami_short",
        "swing_clv_se1_20_ge214_gc85_dry85_dc_short",
        "swing_lw_ccm_20_lem135_bc90_dry80_doji30_r5p_short",
        "swing_bf_sfl_12_ge80_cc90_dry80_hang_man_short",
        "swing_ar_se1_12_le62_cc90_dry80_nr7_red_short",
        "swing_lw_sle_25_le76_cc90_dry80_out_red_short",
        "swing_cs_ben_12_le25_dry80_shoot_short",
        "swing_bf_de_20_ge96_hv09_twzr_top_short",
        "swing_lw_ccm_10_gem79_rc90_brk5_grn_crypto_long",
        "swing_clv_se1_12_le00_out_grn_crypto_long",
        "swing_bf_lz_25_le131_hv10_dc_crypto_short",
        "swing_oi_rl60_m075_bf_de_15_ge91_sweep10_grn_long",
        "swing_ar_cir_20_lem97_gc85_hv10_brk5_grn_long",
        "swing_cs_hva_15_ge13_cc90_hv10_nr4_grn_long",
        "swing_cs_hva_25_ge16_cc90_dry85_bull_harami_long",
        "swing_ar_cir_25_lem66_gc85_dry80_bull_eng_long",
        "swing_cs_ph_12_le68_gc85_dry80_out_grn_long",
        "swing_lw_att_20_ge43_gc85_hv10_nr7_grn_long",
        "swing_roc_de_25_le89_rc90_dry85_mstar_long",
        "swing_uw_hir_12_ge08_cc90_hv10_hang_man_short",
        "swing_lr_ph_15_ge94_hv09_dc_short",
        "swing_ami_se1_12_le69_rc90_hv09_nr4_red_short",
        "swing_lw_lrl1_12_ge26_hv10_hammer_crypto_long",
        "swing_cs_dco_30_le17_hv09_twzr_bot_crypto_long",
        "swing_lw_dvl1_30_ge19_hv10_bull_harami_crypto_long",
        "swing_roc_hir_12_lem16_dry105_hang_man_crypto_short",
        "swing_oi_jn60_p075_clv_lam_20_le47_brk5_grn_long",
        "swing_lw_bow_12_ge38_gc85_dry80_maru_grn_long",
        "swing_cs_mor_15_le56_bc90_hv09_brk5_grn_long",
        "swing_cs_mor_12_le56_gc85_mstar_long",
        "swing_clv_ren_15_le14_cc90_dry85_lo5_fail_grn_long",
        "swing_lw_ren_15_le14_rc90_hv09_twzr_bot_long",
        "swing_uw_div_20_le83_rc90_dry80_bull_harami_long",
        "swing_jac_mcr_12_le37_gc85_dry85_hang_man_short",
        "swing_roc_div_25_le86_bc90_dry80_evstar_short",
        "swing_uw_bow_15_ge47_dry85_nr7_red_short",
        "swing_bf_div_25_ge97_hv10_nr4_red_short",
        "swing_lw_scr_10_le192_cc90_hv10_brk5_grn_crypto_long",
        "swing_lw_div_30_le90_bc90_dry90_doji30_r5n_crypto_long",
        "swing_clv_tt_12_le17_rc90_dry80_twzr_bot_crypto_long",
        "swing_uw_mcr_15_ge57_dry105_sweep10_red_crypto_short",
        "swing_roc_inc_30_le81_dry105_bear_harami_crypto_short",
        "swing_clv_ren_10_ge33_dry105_hi5_fail_crypto_short",
        "swing_oi_jn60_p075_clv_inc_15_le88_lo5_fail_grn_long",
        "swing_cs_bim_15_le57_cc90_hv10_ib_grn_long",
        "swing_lw_mddp_12_lem55_cc90_hv10_brk5_grn_long",
        "swing_roc_chf_25_ge37_cc90_hv10_twzr_bot_long",
        "swing_uw_qchi_25_ge26_hv10_nr4_grn_long",
        "swing_wrat_dcor_12_ge57_hv10_mstar_long",
        "swing_mw_dcor_12_ge53_hv10_piercing_long",
        "swing_au_dcor_12_ge53_hv10_hang_man_short",
        "swing_uw_mddp_12_lem36_dry80_doji30_r5p_short",
        "swing_roc_avr_25_le132_dry80_nr4_red_short",
        "swing_lw_avr_10_ge170_hv10_doji30_r5n_crypto_long",
        "swing_dc_clvlr_25_ge41_rc90_dry95_bull_harami_crypto_long",
        "swing_cs_bim_30_le60_hv09_shoot_crypto_short",
        "swing_dc_csbf_10_le38_hv10_hang_man_crypto_short",
        "swing_lw_spku_10_ge304_cc90_brk5_red_crypto_short",
        "swing_oi_rl60_p075_wrat_dcor_15_le36_shoot_short",
        "swing_bf_mood_12_ge56_bc90_hv10_doji30_r5n_long",
        "swing_roc_tmmg_15_ge13_cc90_dry85_maru_grn_long",
        "swing_cs_petp_15_le27_gc85_hv10_ib_grn_long",
        "swing_roc_gdif_15_le32_rc90_dry85_twzr_bot_long",
        "swing_lwuw_dc2_12_le41_rc90_dry95_hang_man_crypto_short",
        "swing_bf_scr_20_ge410_dry90_shoot_crypto_short",
        "swing_clv_spku_15_ge270_rc90_hv09_doji30_r5n_crypto_long",
        "swing_oh_ks2_20_ge50_gc85_dry80_sweep10_grn_long",
        "swing_rasy_chx1_25_ge12_gc85_dry85_brk5_grn_long",
        "swing_lw_ks2_12_ge66_cc90_dry80_doji30_r5n_long",
        "swing_bpr_hcos_30_lem31_cc90_dry105_nr4_red_crypto_short",
        "swing_bpr_hcos_25_lem33_bc90_nr7_grn_crypto_long",
        "swing_uw_spfx_15_ge74_dry90_maru_red_crypto_short",
        "swing_rsdr_iqrr_12_ge102_cc90_dry90_mstar_long",
        "swing_rsdr_was1_20_le27_dry90_twzr_bot_long",
        "swing_wsq_lpg_12_ge196_gc85_dry85_brk5_grn_long",
        "swing_rasy_lskw_20_ge12_rc90_dry85_piercing_long",
        "swing_bf_spfx_12_le22_rc90_dry90_brk5_grn_long",
        "swing_shrt_kfd_10_le206_cc90_dry95_doji30_r5n_crypto_long",
        "swing_cs_kt2_12_lem25_cc90_brk5_grn_crypto_long",
        "swing_ocmd_tkr_25_ge02_cc90_dry90_sweep10_red_short",
        "swing_abdr_hfd4_12_le176_gc85_dry90_brk5_red_short",
        "swing_clmd_kel_12_lem41_gc85_dry90_sweep10_red_short",
        "swing_wsq_lkrt_20_lem11_dry95_out_grn_crypto_long",
        "swing_shrt_ktcv_12_ge90_out_red_short",
        "swing_clmd_lcv_12_le21_rc90_dry90_mstar_long",
        "swing_shrt_d2rf_8_le25_dry105_out_red_crypto_short",
        "swing_hlmx_d2rf_25_ge79_rc90_dry90_nr7_grn_long",
        "swing_oi_lsp60_p100_bpr_spcv_20_lem135_2grn_red_short",
        "swing_bpr_blsr_12_ge59_dry80_mstar_long",
        "swing_swk_racd_12_ge64_dry85_doji30_r5p_crypto_short",
        "swing_bf_racd_12_lem74_cc90_dry90_bear_eng_short",
        "swing_wker_tkrh_12_lem120_rc90_dry90_sweep10_grn_long",
        "swing_ocmd_tskh_25_ge80_gc85_dry90_evstar_short",
        "swing_abdr_m3mh_20_lem380_dry85_maru_grn_long",
        "swing_clmd_qskh_20_lem50_cc90_dry85_brk5_grn_long",
        "swing_rsdr_qsks_12_lem60_dry95_maru_grn_crypto_long",
        "swing_clmd_qsks_20_ge44_dry90_ib_red_crypto_short",
        "swing_owsp_qskh_20_ge60_bc90_dry80_nr7_grn_long",
        "swing_hlmx_wskh_20_lem69_gc85_dry90_mstar_long",
        "swing_bpr_idsk_24_lem78_dry90_hammer_crypto_long",
        "swing_cs_mdah_12_lem198_bc90_dry90_bull_eng_long",
        "swing_rsdr_lch4_24_ge170_bbex_dry95_nr4_red_crypto_short",
        "swing_abdr_sm1h_12_lem117_bbq45_dry90_bull_harami_crypto_long",
        "swing_shrt_hbah_25_ge1253_bb5ex_dry90_brk5_red_short",
        "swing_rsdr_wmad_20_lem1237_bbex_dry90_twzr_top_short",
        "swing_brsk_iqah_25_ge1119_bb5fl_dry90_out_red_short",
        "swing_abdr_lch3_15_lem0498_gkq45_piercing_long",
        "swing_rasy_qdma_15_lem1457_abw_hi_dry85_twzr_bot_long",
        "swing_brsk_ktcv_16_ge0717_bbex_brk5_grn_crypto_long",
        "swing_lmxb_ktcv_24_lem0528_bbq45_nr4_red_crypto_short",
        "swing_brsk_racd_20_lem0441_abw_lo_dry85_evstar_short",
        "swing_swk_idsk_15_ge1366_bbex_dry85_brk5_red_short",
        "swing_owsp_ktcv_25_lem0402_bbfl_sweep10_red_short",
        "swing_rsdr_iqah_15_lem0966_atgk_lo_dry90_hang_man_short",
        "swing_rsdr_wmad_15_lem1445_atgk_lo_dry85_shoot_short",
        "swing_rasy_iqah_15_ge1087_bbwa_up_dry90_brk5_grn_long",
        "swing_hlmx_md3s_15_lem1348_atgk_lo_dry90_ib_grn_long",
        "swing_wsq_lch4_15_ge1540_atq60h_dry85_mstar_long",
        "swing_hlmx_md3s_25_ge0811_bbex_dry90_out_grn_long",
        "swing_rsdr_hbah_12_ge1475_gkbw_hi_dry85_maru_grn_long",
        "swing_abdr_ktcv_10_lem0577_rsq55h_dry95_doji30_r5n_crypto_long",
        "swing_lmxb_wskh_20_ge0783_rsgk_lo_brk5_grn_long",
        "swing_cs_ktcv_25_ge0357_bbwa_up_dry85_bull_eng_long",
        "swing_swk_qsks_20_lem0476_rsgk_lo_dry85_nr7_grn_long",
        "swing_rsdr_md3s_20_ge1451_pkgk_hi_twzr_bot_long",
        "swing_ocmd_tskh_20_ge0994_bb5ex_dry90_bull_harami_long",
        "swing_owsp_tskh_20_ge0870_pkgk_hi_dry85_hang_man_short",
        "swing_brsk_m3mh_15_lem5672_atgk_lo_maru_red_short",
        "swing_rasy_md3s_24_ge0887_rsgk_hi_dry95_nr4_grn_crypto_long",
        "swing_wker_lch4_24_lem0253_pkgk_lo_bull_eng_crypto_long",
        "swing_swk_hbah_20_ge1115_onsh_hi_dry90_out_grn_long",
        "swing_swk_gadh_15_ge1273_yzrs_hi_dry90_nr4_grn_long",
        "swing_shrt_iqah_25_lem0994_yzrs_hi_dry85_bull_harami_long",
        "swing_rsdr_iqah_20_lem1125_yzgk_lo_dry85_brk5_grn_long",
        "swing_swk_sm3h_12_ge3119_yzrs_hi_dry85_bull_eng_long",
        "swing_rsdr_lch4_15_lem4427_onsh_hi_evstar_short",
        "swing_rsdr_qdma_12_lem1543_yzrs_hi_dry90_shoot_short",
        "swing_bpr_qsks_25_ge0384_yzrs_lo_maru_grn_long",
        "swing_abdr_ktcv_25_ge0289_yzgk_hi_brk5_grn_long",
        "swing_cs_m3mh_25_ge4889_yzrs_hi_bull_harami_long",
        "swing_bpr_qsks_15_ge0436_yzrs_lo_dry85_bull_eng_long",
        "swing_clmd_lcv_12_ge0437_yzrs_lo_dry90_doji30_r5p_short",
        "swing_shrt_ktcv_15_lem0647_onsh_hi_dry85_ib_red_short",
        "swing_bpr_qskh_20_ge0531_onsh_lo_dry85_twzr_top_short",
        "swing_cs_idsk_10_lem2715_bbwa_dn_dry90_doji30_r5p_crypto_short",
        "swing_swk_blsr_12_lem0528_pkgk_hi_brk5_grn_crypto_long",
        "swing_lmxb_idsk_20_lem1086_bbwa_up_maru_grn_crypto_long",
        "swing_clmd_md3s_20_ge1550_ocyz_lo_dry85_brk5_grn_long",
        "swing_rasy_md3s_12_lem1200_ocyz_hi_dry90_lo5_fail_grn_long",
        "swing_cs_md3s_25_ge1368_ocrs_lo_maru_grn_long",
        "swing_shrt_sm1h_25_lem0393_ocyz_hi_dry85_nr7_grn_long",
        "swing_brsk_sm3h_15_lem2157_ocrs_lo_dry90_evstar_short",
        "swing_cs_md3s_25_ge1491_bbwa_dn_dry90_brk5_red_short",
        "swing_clmd_md3s_25_lem1211_ocyz_hi_dc_short",
        "swing_lmxb_ktcv_16_lem0493_ocrs_okx_lo_brk5_grn_crypto_long",
        "swing_swk_blsr_20_lem0726_ocrs_lo_dry85_bull_eng_long",
        "swing_brsk_lcv_20_ge0770_ocrs_hi_dry85_doji30_r5n_long",
        "swing_brsk_tkrh_12_ge1065_onrs_hi_mstar_long",
        "swing_cs_qskh_20_ge0906_ocyz_lo_brk5_grn_long",
        "swing_ocmd_mdah_15_lem1471_ocrs_hi_dry90_dc_short",
        "swing_cs_m3mh_12_ge5371_ocrs_hi_evstar_short",
        "swing_rsdr_wskh_12_lem0673_bbw_s10_okx_hi_dry90_nr4_grn_crypto_long",
        "swing_shdw_tskh_24_lem0606_bbw_s10_okx_lo_dry90_doji30_r5p_crypto_short",
        "swing_abdr_lch4_15_ge0639_bbw_s10_lo_dry85_sweep10_grn_long",
        "swing_rasy_tskh_12_lem1007_bbw_curv10_hi_bull_eng_long",
        "swing_swk_qsks_15_ge0398_bbw_curv10_hi_dry90_nr7_grn_long",
        "swing_lmxb_qskh_12_lem0730_bbw_s10_lo_dry90_lo5_fail_grn_long",
        "swing_rsdr_mdah_25_lem1021_bbw_curv10_lo_sweep10_red_short",
        "swing_swk_wmad_15_ge1665_bbw_s10_hi_dry85_bear_harami_short",
        "swing_shrt_qdma_12_ge1847_bbw_curv10_hi_dry85_bear_eng_short",
        "swing_shrt_qdma_12_ge1876_bbw_s10_hi_shoot_short",
        "swing_brsk_blsr_20_lem0614_bbw_s10_hi_dry90_out_red_short",
        "swing_owsp_ktcv_12_lem0439_bbw_curv10_hi_doji30_r5n_crypto_long",
        "swing_rasy_ktcv_16_ge0626_chop14d5_lo_dry90_nr4_grn_crypto_long",
        "swing_cs_ktcv_24_ge0431_chop14d5_hi_2grn_red_crypto_short",
        "swing_rasy_tkrh_24_ge1061_chop14_lo_brk5_grn_crypto_long",
        "swing_rasy_lch4_15_lem1576_chop14d5_lo_dry90_doji30_r5n_long",
        "swing_owsp_tkrh_12_ge1282_chop14d5_lo_dry85_nr7_grn_long",
        "swing_wker_qskh_15_ge0609_chop14d5_lo_dry90_bull_eng_long",
        "swing_swk_md3s_15_ge1525_chop14d5_lo_ib_grn_long",
        "swing_shdw_hbah_20_ge1428_chop14d5_lo_brk5_grn_long",
        "swing_brsk_m3mh_12_lem2276_chop14d5_hi_dry90_sweep10_grn_long",
        "swing_swk_racd_15_ge0390_chop14_lo_dry90_brk5_red_short",
        "swing_rsdr_ktcv_24_lem0062_er14_okx_lo_hang_man_crypto_short",
        "swing_swk_wskh_12_lem0778_er14d5_okx_hi_doji30_r5p_crypto_short",
        "swing_bpr_qskh_16_lem0450_er14_okx_hi_nr4_grn_crypto_long",
        "swing_abdr_tkrh_24_ge1639_er14d5_okx_lo_dry85_nr4_red_crypto_short",
        "swing_cs_qskh_12_lem0966_er14_d5_tq_lo_out_grn_long",
        "swing_ocmd_m3mh_20_lem4068_er14_d5_tq_lo_dry90_ib_grn_long",
        "swing_shdw_qsks_20_lem0481_bbw_s20_tq_hi_dry85_bull_harami_long",
        "swing_abdr_racd_15_ge0437_bbw_curv20_tq_hi_dry85_bull_eng_long",
        "swing_rasy_lch4_12_ge1372_bbw_curv20_tq_hi_dry85_hammer_long",
        "swing_shdw_wmad_20_ge1249_er14_d5_tq_hi_dry90_doji30_r5n_long",
        "swing_shrt_hfd4_25_ge2171_bbw_curv20_tq_hi_dry85_twzr_top_short",
        "swing_rasy_tskh_12_ge1160_bbw_curv20_tq_hi_dry90_maru_red_short",
        "swing_shdw_hfd4_20_le1827_bbw_curv20_tq_hi_dry90_bear_eng_short",
        "swing_swk_wskh_15_lem0779_bbw_s20_tq_hi_dry90_brk5_red_short",
        "swing_shrt_tkrh_12_ge0958_er14_d5_tq_lo_dry85_out_red_short",
        "swing_bpr_idsk_24_ge0737_chop21_okx_lo_doji30_r5p_crypto_short",
        "swing_cs_mdah_15_lem1464_vr20_q5_tq_hi_dry85_hammer_long",
        "swing_bpr_tkrh_20_ge08239_er21_tq_hi_maru_grn_long",
        "swing_brsk_racd_12_ge05377_vr20_q5_tq_lo_brk5_grn_long",
        "swing_bf_lcv_12_le02724_vr20_q5_tq_lo_dry90_sweep10_red_short",
        "swing_rasy_md3s_20_lem1117_vr20_q5_tq_hi_dry85_maru_red_short",
        "swing_brsk_md3s_15_ge14832_chop21_tq_lo_dry90_evstar_short",
        "swing_swk_lch4_24_lem0160_aroon_osc25_okx_hi_dry90_doji30_r5n_crypto_long",
        "swing_swk_lcv_16_le06229_atr14_42_d5_okx_hi_brk5_grn_crypto_long",
        "swing_shdw_lch4_10_ge46451_er21_d5_okx_lo_doji30_r5p_crypto_short",
        "swing_brsk_sm3h_12_ge34805_er21_d5_tq_lo_dry90_hammer_long",
        "swing_shrt_sm3h_25_ge22506_er21_d5_tq_lo_dry90_doji30_r5n_long",
        "swing_cs_md3s_15_lem14841_chop21_d5_tq_lo_none_mstar_long",
        "swing_swk_m3mh_15_ge5491_chop14d5_hi_dry85_brk5_grn_long",
        "swing_rasy_lch4_20_lem10299_er21_d5_tq_hi_dry90_ib_red_short",
        "swing_cs_m3mh_12_lem29025_atr14_42_d5_tq_hi_dry90_hi5_fail_short",
        "swing_owsp_ktcv_20_lem05123_atr14_42_d5_tq_hi_dry90_twzr_top_short",
        "swing_swk_hbah_12_ge11946_vr20_q5_d5_okx_hi_none_brk5_red_crypto_short",
        "swing_bpr_qskh_24_lem04494_ret_ac1_20_okx_lo_none_doji30_r5n_crypto_long",
        "swing_rasy_racd_12_lem052121_rv10_30_tq_hi_dry90_shoot_short",
        "swing_abdr_lch3_15_lem055803_rv10_30_tq_hi_dry90_bull_harami_long",
        "swing_rsdr_sm3h_25_lem241123_rv10_30_tq_hi_dry90_maru_grn_long",
        "swing_swk_qskh_15_ge058285_vr20_q5_d5_tq_hi_dry85_mstar_long",
        "swing_brsk_lch4_20_ge076142_skew_r20_okx_lo_none_nr4_grn_crypto_long",
        "swing_abdr_lch4_25_lem989711_kurt_r20_tq_lo_none_piercing_long",
        "swing_abdr_sm1h_12_lem193033_aroon_osc25_d5_tq_lo_none_brk5_grn_long",
        "swing_rsdr_tskh_20_ge105157_kurt_r20_tq_lo_none_out_grn_long",
        "swing_clmd_lch4_12_ge162465_ulcer14_tq_lo_dry85_lo5_fail_grn_long",
        "swing_clmd_tkrh_20_ge052105_ulcer14_tq_lo_none_sweep10_grn_long",
        "swing_abdr_hfd4_24_le191588_skew_r20_d5_okx_lo_none_bear_eng_crypto_short",
        "swing_cs_mdah_12_ge133886_ret_ac2_20_tq_lo_dry90_brk5_red_short",
        "swing_abdr_qsks_15_lem094564_ret_ac2_20_tq_lo_dry85_bull_harami_long",
        "swing_brsk_mdah_20_ge120886_ret_ac2_20_tq_hi_dry90_ib_grn_long",
        "swing_brsk_idsk_20_lem088498_amihud_ratio_7_28_tq_lo_none_evstar_short",
        "swing_lmxb_idsk_20_lem106479_close_loc_mean14_tq_lo_dry90_hang_man_short",
        "swing_brsk_tkrh_15_ge125783_ret_ac2_20_tq_hi_dry90_doji30_r5n_long",
        "swing_brsk_lch4_16_lem047559_range_z20_d5_hi_none_hammer_crypto_long",
        "swing_rasy_lch4_15_ge154277_range_z20_d5_tq_hi_none_mstar_long",
        "swing_rsdr_m3mh_25_lem456478_range_z20_d5_tq_hi_dry85_doji30_r5n_long",
        "swing_abdr_trmh_25_lem058670_range_z20_d5_tq_lo_dry90_brk5_grn_long",
        "swing_owsp_idsk_25_ge067820_range_z20_d5_tq_hi_dry90_ib_red_short",
        "swing_clmd_lch4_20_ge077926_down_vol_share_20_tq_lo_dry85_brk5_red_short",
        "swing_shdw_wskh_20_ge077839_skew_r10_tq_lo_dry90_maru_red_short",
        "swing_clmd_lcv_25_ge039628_range_z20_d5_tq_hi_dry85_2grn_red_short",
        "swing_shrt_m3mh_20_ge372465_ret_ac3_20_tq_hi_none_bear_harami_short",
        "swing_rasy_lcv_12_ge075182_range_z20_d5_tq_hi_dry90_hang_man_short",
        "swing_hlmx_m3mh_20_ge414049_range_rel20_tq_hi_none_ib_grn_long",
        "swing_lmxb_lch4_25_ge040716_range_rel20_tq_hi_none_nr4_grn_long",
        "swing_lmxb_iqah_15_ge128025_abs_ret_z20_d5_tq_hi_dry85_ib_grn_long",
        "swing_ocmd_tkrh_12_lem093515_abs_ret_z20_d5_tq_hi_dry85_nr4_grn_long",
        "swing_swk_sm1h_25_ge031356_abs_ret_z20_d5_tq_hi_none_nr7_grn_long",
        "swing_rasy_md3s_15_lem085803_abs_ret_z20_d5_tq_hi_dry85_bull_harami_long",
        "swing_ocmd_m3mh_15_lem560266_abs_ret_z20_d5_tq_lo_dry85_brk5_red_short",
        "swing_cs_qsks_20_ge054730_abs_ret_z20_d5_tq_hi_none_doji30_r5p_short",
        "swing_bpos_lcv_15_le066395_abs_ret_z20_d5_tq_hi_none_hang_man_short",
        "swing_brsk_trmh_15_lem052199_abs_ret_z20_d5_tq_hi_none_dc_short",
        "swing_rsdr_md3s_16_lem102325_clv_autocorr1_20_okx_hi_dry90_doji30_r5n_crypto_long",
        "swing_shdw_qsks_12_lem039244_vol_range_corr_20_okx_hi_none_ib_grn_crypto_long",
        "swing_swk_iqah_25_lem088371_range_rel20_tq_hi_none_ib_grn_long",
        "swing_shrt_ktcv_12_ge090949_wick_asymmetry_mean_14_tq_hi_none_shoot_short",
        "swing_lmxb_idsk_24_lem043036_vol_z20_d5_okx_hi_none_lo5_fail_grn_crypto_long",
        "swing_rsdr_blsr_25_gem000037_up_bar_share_d5_20_tq_ge2_dry85_doji30_r5n_long",
        "swing_clmd_lcv_20_le026436_vol_z20_d5_tq_hi_dry90_bull_harami_long",
        "swing_brsk_hfd4_25_le193451_vol_z20_d5_tq_hi_dry90_maru_grn_long",
        "swing_shdw_lchd_15_lem044259_vol_z20_d5_tq_hi_dry90_ib_grn_long",
        "swing_clmd_lcv_20_le024920_vol_z20_d5_tq_hi_dry90_nr4_grn_long",
        "swing_shrt_tkrh_20_lem080628_vol_z20_d5_tq_hi_dry90_hang_man_short",
        "swing_shrt_lchd_12_lem039323_vol_z20_d5_tq_hi_dry85_brk5_red_short",
        "swing_brsk_tskh_12_ge092078_vol_z20_d5_tq_hi_dry90_nr4_red_short",
        "swing_cs_qsks_12_lem028350_hl_midpoint_z20_d5_okx_hi_dry90_nr4_grn_crypto_long",
        "swing_bpos_wskh_12_lem079968_hl_midpoint_z20_d5_okx_lo_none_ib_red_crypto_short",
        "swing_brsk_gadh_25_ge051881_clv_z20_d5_tq_lo_none_brk5_grn_long",
        "swing_shdw_wmad_25_lem110278_up_bar_share_d5_20_ex_tq_hi_dry90_doji30_r5n_long",
        "swing_swk_md3s_12_lem120320_clv_z20_d5_tq_hi_none_brk5_red_short",
        "swing_rsdr_sm1h_12_lem036561_clv_z20_d5_tq_hi_none_bear_eng_short",
        "swing_clmd_tkrh_12_lem094492_hl_midpoint_z20_d5_tq_lo_none_doji30_r5p_short",
        "swing_lmxb_lch4_25_lem059846_hl_midpoint_z20_d5_tq_lo_none_dc_short",
        "swing_shdw_blsr_12_ge024283_ret_q80_q20_skew_20_tq_hi_none_evstar_short",
        "swing_hlmx_qsks_15_lem037300_clv_z20_d5_tq_lo_none_brk5_grn_long",
        "swing_rsdr_lch4_15_lem481964_body_share_std_14_tq_lo_dry90_maru_grn_long",
        "swing_cs_mdah_25_lem097203_clv_z20_d5_tq_hi_none_brk5_red_short",
        "swing_rsdr_qsks_25_ge025526_clv_z20_d5_tq_hi_none_shoot_short",
        "swing_rasy_qsks_15_ge042540_clv_z20_d5_tq_hi_none_bear_eng_short",
        "swing_hlmx_ktcv_20_lem066532_clv_z20_d5_tq_hi_none_bear_harami_short",
        "swing_rasy_lcv_25_ge073933_park_cc_ratio_d5_20_tq_hi_dry85_ib_red_short",
        "swing_brsk_mdah_25_ge103362_cs_spread_z20_d5_tq_hi_none_brk5_grn_long",
        "swing_rsdr_ktcv_12_lem074162_cs_spread_z20_d5_tq_lo_dry90_ib_grn_long",
        "swing_brsk_qsks_25_lem031380_agap_z20_d5_tq_hi_dry85_out_grn_long",
        "swing_shrt_qsks_25_ge022975_cs_spread_z20_d5_tq_lo_dry90_mstar_long",
        "swing_shrt_hfd4_12_le180178_hl_midpoint_z20_d5_tq_hi_none_doji30_r5n_long",
        "swing_rasy_tkrh_20_ge122304_clv_z20_d5_tq_hi_none_brk5_red_short",
        "swing_cs_mdah_12_ge115185_park_cc_ratio_d5_20_tq_hi_dry90_hi5_fail_short",
        "swing_bf_lcv_12_le020559_body_share_std_14_tq_lo_dry90_bear_eng_short",
        "swing_rasy_md3s_15_ge163813_gap_z20_d5_tq_hi_none_bear_harami_short",
        "swing_wker_ktcv_25_lem053463_agap_z20_d5_tq_hi_none_evstar_short",
        "swing_cs_idsk_12_ge151947_signed_vol_z20_d10_tq_lo_dry90_nr4_grn_long",
        "swing_cs_idsk_20_ge139756_gap_z20_d10_tq_lo_dry90_brk5_grn_long",
        "swing_ocmd_hfd4_12_ge224653_amihud_z20_d10_tq_hi_dry85_doji30_r5n_long",
        "swing_shrt_hfd4_12_ge224066_gap_z20_d10_tq_hi_none_bull_eng_long",
        "swing_clmd_m3mh_15_lem513226_signed_vol_z20_d10_tq_lo_none_2red_grn_long",
        "swing_lmxb_ktcv_12_lem045926_signed_vol_z20_d10_tq_hi_dry90_ib_red_short",
        "swing_swk_qsks_12_ge030341_amihud_z20_d10_tq_hi_dry85_shoot_short",
        "swing_shrt_wskh_15_ge054403_amihud_z20_d10_tq_lo_dry90_maru_red_short",
        "swing_clmd_qskh_12_lem076625_signed_vol_z20_d10_tq_hi_none_hi5_fail_short",
        "swing_clmd_hfd4_15_ge222180_signed_vol_z20_d10_tq_hi_none_2grn_red_short",
    }
    | BOND_LAB_SHADOW_SIGNAL_TYPES
)

SWING_SIGNAL_LABELS_RU: dict[str, str] = {
    **BOND_SIGNAL_LABELS_RU,
    "swing_volatility_squeeze_breakout_long": "Сжатие волатильности → пробой вверх",
    "swing_volatility_squeeze_breakout_short": "Сжатие волатильности → пробой вниз",
    "swing_daily_sfp_reversal_long": "Ложный пробой 1D минимума (SFP лонг)",
    "swing_daily_sfp_reversal_short": "Ложный пробой 1D максимума (SFP шорт)",
    "swing_pullback_trend_continuation_long": "Откат по тренду вверх",
    "swing_pullback_trend_continuation_short": "Откат по тренду вниз",
    "swing_positioning_crowding_reversal_long": "Разворот против перевеса шортов толпы",
    "swing_positioning_crowding_reversal_short": "Разворот против перевеса лонгов толпы",
    "swing_relative_value_parity_long": "Догон / схождение спреда (лонг)",
    "swing_relative_value_parity_short": "Перекупленность / схождение спреда (шорт)",
    "swing_vcp_breakout_long": "VCP Минервини (пробой базы вверх)",
    "swing_vcp_breakout_short": "VCP распределение (пробой базы вниз)",
    "swing_wyckoff_spring_long": "Wyckoff Spring (сбор стопов и возврат)",
    "swing_wyckoff_upthrust_short": "Wyckoff Upthrust (ложный вынос вверх)",
    "swing_double_bottom_breakout_long": "Фигура «Двойное дно» (пробой шеи вверх)",
    "swing_double_top_breakdown_short": "Фигура «Двойная вершина» (пробой шеи вниз)",
    "swing_triangle_breakout_long": "Восходящий треугольник (пробой вверх)",
    "swing_triangle_breakdown_short": "Нисходящий треугольник (пробой вниз)",
    "swing_daily_fvg_mss_long": "ICT Daily FVG + BOS (ретест лонг)",
    "swing_daily_fvg_mss_short": "ICT Daily FVG + BOS (ретест шорт)",
    "swing_failed_breakdown_long": "Turtle Soup: ложный пробой диапазона вниз",
    "swing_failed_breakout_short": "Turtle Soup: ложный пробой диапазона вверх",
    "swing_nr7_mother_expansion_long": "NR7 + внутренний бар (выход вверх)",
    "swing_nr7_mother_expansion_short": "NR7 + внутренний бар (выход вниз)",
    "swing_rs_leader_breakout_long": "Лидер силы vs IMOEX (пробой вверх)",
    "swing_rs_laggard_breakdown_short": "Аутсайдер vs IMOEX (пробой вниз)",
    "swing_tic_flip_long": "Trend Impulse Channel: разворот вверх",
    "swing_tic_flip_short": "Trend Impulse Channel: разворот вниз",
    "swing_tic_retest_long": "Ретест полки Trend Impulse Channel (лонг)",
    "swing_tic_retest_short": "Ретест полки Trend Impulse Channel (шорт)",
    "swing_tic_step_momentum_long": "Импульсная ступень TIC вверх",
    "swing_tic_step_momentum_short": "Импульсная ступень TIC вниз",
    "swing_avwap_pinch_breakout_long": "Пробой узла Anchored VWAP вверх",
    "swing_avwap_pinch_breakout_short": "Пробой узла Anchored VWAP вниз",
    "swing_squeeze_fire_composite_long": "TTM Squeeze + канал TIC (лонг)",
    "swing_squeeze_fire_composite_short": "TTM Squeeze + канал TIC (шорт)",
    "swing_vixfix_panic_reclaim_long": "Выкуп паники VixFix (разворот в лонг)",
    "swing_lorentzian_channel_long": "Lorentzian kNN + канал TIC (лонг)",
    "swing_lorentzian_channel_short": "Lorentzian kNN + канал TIC (шорт)",
    "swing_vp_poc_reclaim_long": "Возврат выше Volume Profile POC (лонг)",
    "swing_vp_poc_rejection_short": "Уход под Volume Profile POC (шорт)",
    "swing_tight_3bar_coil_short": "Сжатие 3 баров → пробой вниз (будни)",
    "swing_sym_triangle_breakout_long": "Симметричный треугольник (пробой вверх)",
    "swing_nr7_context_break_short": "NR7 пробой вниз по контексту 20д",
    "swing_id_nr4_expansion_short": "ID/NR4 сжатие → выход вниз",
    "swing_linreg_chan_rev_short": "Регрессионный канал: отбой от +2σ вниз",
    "swing_clenow_r2_pb_short": "Clenow R² нисходящий тренд: откат вниз",
    "swing_donchian_pb_short": "Donchian 20д пробой + ретест вниз",
    "swing_rs_pb_cont_short": "Слабость к IMOEX: откат и продолжение вниз",
    "swing_pb_below_mid_short": "Слабый отскок под серединой 20д диапазона вниз",
    "swing_oi_crowd_z_rev_short": "Перекос физиков MOEX (Z₆₀/ранг 90%) → слом вниз",
    "swing_oi_djur_surge_short": "Приток шортов юрлиц MOEX (Δюр Z₆₀) → слом вниз",
    "swing_oi_retail_trap_short": "Ловушка физиков MOEX (добор в падение) → слом вниз",
    "swing_ml_exhaustion_lr_short": "ML-модель (8 не-EMA фич): истощение отскока в тренде вниз",
    "swing_ml_confluence5_short": "ML-скоринг 4/5 не-EMA факторов: шорт-конфлюэнс",
    "swing_vsa_effort_no_res_short": "VSA усилие без результата: поглощение отскока вниз",
    "swing_connors_rsi3_ob_short": "Connors RSI(3) ≥ 85 в OLS-тренде вниз",
    "swing_bb_kc_squeeze_short": "Сжатие BB/SMA-Keltner → выход вниз",
    "swing_supertrend_pb_short": "SuperTrend(10, 3×ATR): откат по медвежьему режиму вниз",
    "swing_hurst_pb_down_short": "Режим Хёрста (H₆₄ > 0.52): слабый отскок вниз",
    "swing_connors_rsi2_90_prevconf_short": "Connors RSI(2)[t-1] ≥ 90 + подтверждённый слом вниз",
    "swing_obv_brk20_mid_short": "Пробой 20д минимума OBV под серединой диапазона вниз",
    "swing_adx_comp_diflip_short": "Сжатие ADX(14) ≤ 20 + медвежий кросс -DI/+DI",
    "swing_adx_comp_diflip_mid_short": "Сжатие ADX(14) ≤ 22 + кросс -DI/+DI под серединой 20д",
    "swing_mass_bulge_efi_short": "Mass Index(9,25) всплеск + Elder Force Index(13) < 0 вниз",
    "swing_vpt_brk20_mid_short": "Пробой 20д минимума VPT под серединой диапазона вниз",
    "swing_efi13_zero_cross_short": "Elder Force Index(13): переход через 0 вниз со сломом мин.",
    "swing_er20_crypto_brk_short": "Kaufman ER(20) ≥ 0.35 + пробой 20д дна (крипто 24/7)",
    "swing_ichi_cloud_brk_crypto_short": "Пробой облака Ишимоку вниз с объёмом (крипто 24/7)",
    "swing_vortex14_brk15_long": "Vortex(14) бычий кросс + пробой 15д максимума (лонг)",
    "swing_cvi_exp_brk_crypto_long": "Chaikin Volatility(10,10): выход из сжатия + пробой 10д вверх (крипто 24/7)",
    "swing_ifish5_os_ols_crypto_long": "Inverse Fisher RSI(5) разворот вверх в OLS(40) тренде (крипто 24/7)",
    "swing_bop_shift_short": "Balance of Power: резкий разворот контроля продавцов вниз",
    "swing_ao_saucer_crypto_short": "Awesome Oscillator(5,34): медвежье блюдце ниже 0 (крипто 24/7)",
    "swing_ao_twin_peaks_short": "Awesome Oscillator(5,34): медвежьи двойные пики выше 0",
    "swing_vwap10_pb_short": "Возврат под 10д VWAP в нисходящем OLS(40) тренде",
    "swing_allig_mouth_short": "Alligator Williams (раскрытие вниз) + пробой нижнего фрактала",
    "swing_kvo_sig_dn_ols_short": "Klinger Volume Oscillator(34,55,13): кросс вниз в OLS(40) тренде",
    "swing_vwrsi10_gap_m8_short": "VW-RSI(10) − RSI(10) ≤ −8: объёмный отток со сломом мин.",
    "swing_tsi_rma30_zero_dn_short": "TSI-RMA(30,13): пересечение 0 вниз со сломом мин.",
    "swing_starc20_up_brk_long": "Wilder-ATR канал (SMA20 + 1.5×ATR14): пробой вверх с объёмом (лонг)",
    "swing_nvi_pvi_conf_short": "NVI и PVI (Fosback): оба индекса ниже SMA(30) вниз",
    "swing_starc_sqz_up_long": "Сжатие BBW(20) → пробой Wilder-ATR канала вверх (лонг)",
    "swing_wcci14_zlr_short": "Woodies CCI(14) Zero-Line Reject вниз",
    "swing_itrend_pb_short": "Ehlers Instantaneous Trendline: откат и слом вниз",
    "swing_alma_x10_30_short": "ALMA(10/30) гауссовый кросс вниз с объёмом ≥1.3×",
    "swing_cks8_brk_short": "Chande Kroll Stop(8,1.0,7): пробой поддержки вниз с объёмом",
    "swing_svr5_20_lo70_dn_short": "Schwager Volatility Ratio(5/20) ≤ 0.70: пробой 10д мин. вниз",
    "swing_gann3_sma50_short": "Gann HiLo Activator(3): разворот вниз ниже SMA(50)",
    "swing_vcp_adr_crypto_brk_short": "VCP-сжатие ADR(5<10<20, ≤0.80): пробой 10д мин. вниз с объёмом (крипто 24/7)",
    "swing_ui14_q3_crypto_short": "Ulcer Index(14) пробой 30д Q3 вверх ниже SMA(50) (крипто 24/7)",
    "swing_skew20_neg_short": "Асимметрия 20 раб. дн. Skew ≤ −0.70 ниже SMA(50) (пробой мин.)",
    "swing_kurt30_hi2_short": "Эксцесс 30 раб. дн. Kurt ≥ +2.0 ниже SMA(50) (пробой мин.)",
    "swing_vr2_10_exp_short": "Lo–MacKinlay VR(10,40) > VR(2,40) ≥ 1.05 ниже SMA(50) (пробой мин.)",
    "swing_er28_pb3_short": "Kaufman ER(28) ≥ 0.35 ниже SMA(50): отказ 3д отскока вниз",
    "swing_vsa_hidsup_crypto_short": "VSA скрытое предложение (объём ≥1.6×, закрытие ≤35%) ниже SMA(50) (крипто 24/7)",
    "swing_pk5_20_lo75_s50_short": "Сжатие Паркинсона PK(5)/PK(20) ≤ 0.75 ниже SMA(50) (пробой мин.)",
    "swing_darvas5_s50_short": "Коробка Дарваса 5 раб. дн. (пол ≥4 дн., ≤3 ATR14) ниже SMA(50) вниз",
    "swing_shelf6_dry_s50_short": "Сухая полка 6 раб. дн. (объём ≤0.90×, ≤2.8 ATR14) ниже SMA(50) вниз",
    "swing_shelf6_dry_s75_crypto_long": "Сухая полка 6д (объём ≤0.90×, ≤2.8 ATR14) выше SMA(75) вверх (крипто 24/7)",
    "swing_vdu3_dry80_s50_short": "Сухой 3-дневный микро-отскок (объём ≤0.80×) ниже SMA(50) вниз",
    "swing_clshelf6_dry100_s50_short": "Узкая полка по закрытиям 6 раб. дн. (объём ≤1.00×, ≤1.5 ATR14) ниже SMA(50) вниз",
    "swing_cpoc_va20_mig_crypto_long": "Миграция close-POC(20) вверх + пробой сжатой VA(70%) (крипто 24/7)",
    "swing_kt20_m35_clsh5_short": "Kendall τ(20) ≤ −0.35 + пробой узкой 5д полки закрытий вниз",
    "swing_fib50_fail_d90_short": "Неудачный отскок ≤50% от 20д снижения + сухой объём ≤0.90× вниз",
    "swing_cpoc_va20_dn_l8_kt35_short": "Миграция close-POC(20) вниз (lag=8) + Kendall τ(20) ≤ −0.35 ниже VA(70%)",
    "swing_wbot_neck_dry_long": "W-дно по закрытиям (сухой 2-й тест) + пробой шеи вверх (лонг)",
    "swing_hvcoil5_lh_s50_short": "Распределительная 5д полка закрытий (объём >1.00×) + пониж. хаи ниже SMA(50)",
    "swing_hv_bnc2_trig120_s50_short": "Отказ 2д отскока ниже SMA(50) на объёме ≥1.20× (пробой мин.)",
    "swing_hv_brk5_v18_s50_short": "Импульсный пробой 5д мин. закрытий ниже SMA(50) на объёме ≥1.80×",
    "swing_tfp_cl_hv120_short": "Три снижающихся пика по закрытиям (пробой на объёме ≥1.20×)",
    "swing_dtri_cl_hv120_short": "Нисходящий треугольник по закрытиям (пробой на объёме ≥1.20×)",
    "swing_mmd_cl_hv120_short": "Measured Move Down по закрытиям (пробой на объёме ≥1.20×)",
    "swing_obv_div_hv120_crypto_long": "Бычья дивергенция OBV + пробой 5д макс. на объёме ≥1.20× (крипто 24/7, лонг)",
    "swing_iqr10_mfi14_hv120_short": "Сжатие IQR(10) + падение MFI(14)<45 (пробой 5д мин. на объёме ≥1.20×)",
    "swing_rect_bot_hv120_long": "Прямоугольник по закрытиям (пробой вверх на объёме ≥1.20×, лонг)",
    "swing_mad10_cmf20_m05_hv120_short": "Сжатие MAD(10) + падение CMF(20)<−0.05 (пробой 5д мин. на объёме ≥1.20×)",
    "swing_rect_top_tol06_short": "Узкий прямоугольник по закрытиям (допуск 0.6 ATR14, пробой вниз)",
    "swing_mad10_dim_hv120_short": "Сжатие MAD(10) + Wilder −DI > +DI (пробой 5д мин. на объёме ≥1.20×)",
    "swing_vwroc10_dn_hv120_short": "Объёмный VW-ROC(10) < −0.3% (пробой 5д мин. на объёме ≥1.20×)",
    "swing_crr15_comp_crypto_short": "Close-only сжатие 5д → расширение ≥1.50× (пробой 5д мин. на объёме ≥1.20×, крипто 24/7)",
    "swing_aroon20_dn_hv120_short": "Aroon(20) Down≥80 / Up≤30 (пробой 5д мин. на объёме ≥1.20×, SPBFUT)",
    "swing_body_comp5_exp15_short": "Сжатие тел свечей 5д → медвежье расширение ≥1.50× (пробой 5д мин., объём ≥1.00×, TQBR)",
    "swing_cmo20_xm20_hv120_short": "Chande CMO(20) пересечение −20 вниз (пробой 5д мин. на объёме ≥1.20×, TQBR)",
    "swing_hi40_vdu5_crypto_long": "Затухание объёма 5д ≤0.85× → пробой 40д макс. закрытий (крипто 24/7, лонг)",
    "swing_dem14_x45_hv120_short": "DeMarker(14) пересечение 0.45 вниз (пробой 5д мин. на объёме ≥1.20×, TQBR)",
    "swing_vdu20_hi40_hv120_long": "Дно объёма 20д → пробой 40д макс. закрытий на объёме ≥1.20× (TQBR, лонг)",
    "swing_copp5_turn_dn_hv120_short": "Coppock-WMA(5,10,7) разворот вниз из >0 (пробой 5д мин. на объёме ≥1.20×, TQBR)",
    "swing_nr4_vdu85_s50_long": "NR4 + сухой объём ≤0.85× → пробой вверх выше SMA(50) (SPBFUT, лонг)",
    "swing_nr4_churn_s50_long": "NR4 + поглощение объёма ≥1.20× → пробой вверх выше SMA(50) (TQBR, лонг)",
    "swing_htf_p25_f10_long": "High-Tight Flag (флагшток ≥4×ATR, флаг 10д ≤3×ATR, откат ≤45%) пробой вверх (TQBR и крипто, лонг)",
    "swing_ols20_snap_short": "OLS(20) тренд вниз (R²≥0.45) + отскок +0.5σ → слом пред. мин. (TQBR, шорт)",
    "swing_iw5_brk_s50_short": "Rolling Inside-Week (5д внутри пред. 5д) пробой вниз ниже SMA(50) (TQBR, шорт)",
    "swing_mmd_20_10_vdu_short": "Measured Move Down (AB ≥3.5×ATR, откат BC 20–62% с сухим объёмом) пробой вниз (TQBR, шорт)",
    "swing_kflip40_10_vr08_long": "Kendall τ(40)≥0.30 + выход из паузы τ(10)→≥0.40 пробой 5д макс. (SPBFUT, лонг)",
    "swing_rcr_hl_5_65_short": "Сжатие диапазона RCR(5/5) ≤ 0.65 → пробой 5д мин. закрытий вниз (TQBR, шорт)",
    "swing_kpause20_7_short": "Kendall τ(20) ≤ −0.30 + 7д пауза |τ(7)| ≤ 0.35 → пробой 5д мин. вниз (TQBR, шорт)",
    "swing_cc_park15_r115_crypto_short": "CC-vol(15)/Parkinson-MAD(15) ≥ 1.15 ниже SMA(50) → пробой 5д мин. вниз (крипто 24/7, шорт)",
    "swing_ac1_20_15_h20_s50_long": "Автокорреляция AC1(20) ≥ +0.15 выше SMA(50) → пробой 20д макс. на объёме ≥1.20× (SPBFUT, лонг)",
    "swing_runs25_m08_h15_long": "Тест серий Вальда–Вольфовица Z(25) ≤ −0.80 выше SMA(50) → пробой 15д макс. (SPBFUT, лонг)",
    "swing_ben_prevl_s50_crypto_short": "Медвежье поглощение ниже пред. мин. и SMA(50) на объёме ≥1.00× (крипто 24/7, шорт)",
    "swing_spring5_hv13_fade_crypto_short": "Фейд ложного 5д спринга (отскок с cp≥0.65 на объёме ≥1.30×, крипто 24/7, шорт)",
    "swing_sma20_kiss_hv10_crypto_short": "Первый тест снизу SMA(20) < SMA(50) зелёной свечой на объёме ≥1.00× (крипто 24/7, шорт)",
    "swing_sw10_6_hv12_s50_crypto_short": "Ложный тест 10д мин. за 6д + отскок ниже SMA(50) на объёме ≥1.20× (крипто 24/7, шорт)",
    "swing_fib618_30_hv10_crypto_short": "Первый тест снизу 61.8% Fib (30д импульс) при SMA(20)<SMA(50) на объёме ≥1.00× (крипто 24/7, шорт)",
    "swing_bear_wick20_hv10_short": "Прокол 20д мин. с нижней тенью ≥50% и красным закрытием на объёме ≥1.00× (SPBFUT, шорт)",
    "swing_spear40_coiled2_s50_long": "Спирмен ρ(40) ≥ +0.40 выше SMA(50) + внутренний бар → пробой макс. материнской свечи (SPBFUT, лонг)",
    "swing_oi_jnz_coiled2_s50_long": "Юрлица MOEX FUTOI Z₆₀ ≥ +1.00 (t-1) выше SMA(50) + внутренний бар → пробой макс. материнской свечи (SPBFUT, лонг)",
    "swing_oi_rlz10_bwick10_short": "Физики MOEX FUTOI Z₆₀ ≥ +1.00 (t-1) + прокол 10д мин. с нижней тенью ≥45% и красным закрытием (SPBFUT, шорт)",
    "swing_oi_jlsz_m10_bwick10_short": "Юрлица MOEX FUTOI (доля лонгов Z₆₀ ≤ −1.00, t-1) + прокол 10д мин. с нижней тенью ≥45% и красным закрытием (SPBFUT, шорт)",
    "swing_oi_jlsz_m10_nr7dn_short": "Юрлица MOEX FUTOI (доля лонгов Z₆₀ ≤ −1.00, t-1) + NR7 красное закрытие ниже пред. мин. (SPBFUT, шорт)",
    "swing_oi_jnz_m10_ib_red_s50_short": "Юрлица MOEX FUTOI (нетто Z₆₀ ≤ −1.00, t-1) + красный внутренний бар ниже SMA(50) (SPBFUT, шорт)",
    "swing_oi_jnz_m10_dc_pure_short": "Юрлица MOEX FUTOI (нетто Z₆₀ ≤ −1.00, t-1) + чистая «Завеса из тёмных облаков» (SPBFUT, шорт)",
    "swing_oi_jnz_m10_2red_grn_short": "Юрлица MOEX FUTOI (нетто Z₆₀ ≤ −1.00, t-1) + зелёный отскок (cp ≥ 50%) после 2 красных свечей (SPBFUT, шорт)",
    "swing_oi_jlsz_m10_2red_doji_short": "Юрлица MOEX FUTOI (доля лонгов Z₆₀ ≤ −1.00, t-1) + доджи (|тело| ≤ 25%) после 2 красных свечей (SPBFUT, шорт)",
    "swing_oi_jlsz_m10_2red_ib_red_short": "Юрлица MOEX FUTOI (доля лонгов Z₆₀ ≤ −1.00, t-1) + красный внутренний бар после 2 красных свечей (SPBFUT, шорт)",
    "swing_oi_djnz5_p10_doip_2grn_red_long": "Приток юрлиц MOEX FUTOI за 5д (Δнетто Z₆₀ ≥ +1.00, ΔOI Z₆₀ ≥ +0.50, t-1) + красный откат после 2 зелёных свечей (SPBFUT, лонг)",
    "swing_oi_fsb_jn7_inside_doji_short": "Набор шортов юрлиц MOEX FUTOI за 7д (Δнетто Z₆₀ ≤ −1.00, ΔOI Z₆₀ ≥ +0.50, t-1) + внутренний доджи (SPBFUT, шорт)",
    "swing_oi_lliq_jn5_grn_brk_long": "Капитуляция лонгов юрлиц MOEX FUTOI за 5д (Δнетто Z₆₀ ≤ −1.00, ΔOI Z₆₀ ≤ −0.50, t-1) + зелёный пробой пред. макс. (SPBFUT, лонг)",
    "swing_oi_dspread7_coiled2_doji_short": "Расхождение потоков MOEX FUTOI за 7д (Δфиз% Z₆₀ − Δюр.нетто Z₆₀ ≥ +2.00, t-1) + доджи после внутреннего бара (SPBFUT, шорт)",
    "swing_oi_djnz7_inside_red_hi_short": "Отток юрлиц MOEX FUTOI за 7д (Δнетто Z₆₀ ≤ −1.00, t-1) + красный внутренний бар (cp ≥ 45%, SPBFUT, шорт)",
    "swing_gap_dn_hv15_grn_short": "Ловушка выкупа гэпа вниз ≥1.5% (зелёная свеча на объёме ≥1.5×, TQBR, шорт)",
    "swing_oi_lspread20_vsa_no_dem_short": "Перекос уровней MOEX FUTOI (физ% Z₆₀ − юр.нетто Z₆₀ ≥ +2.00, t-1) + VSA нет спроса (SPBFUT, шорт)",
    "swing_oi_dspread5_uwick10_red_long": "Приток юрлиц MOEX FUTOI за 5д (Δфиз% Z₆₀ − Δюр.нетто Z₆₀ ≤ −2.00, t-1) + красный тест 10д макс. с верхней тенью ≥45% (SPBFUT, лонг)",
    "swing_oi_rlz10_nr7_grn_short": "Перекос физиков MOEX FUTOI (доля лонгов Z₆₀ ≥ +1.00, t-1) + зелёная свеча NR7 (SPBFUT, шорт)",
    "swing_oi_lspread20_vsa_no_sup_short": "Перекос уровней MOEX FUTOI (физ% Z₆₀ − юр.нетто Z₆₀ ≥ +2.00, t-1) + VSA нет предложения (SPBFUT, шорт)",
    "swing_ib_dn_atr_lo_short": "Пробой материнского бара после внутреннего бара в сжатом ATR-режиме (TR₅/TR₂₀ ≤ 0.80, TQBR, шорт)",
    "swing_oi_jnz_p10_gd04_recl_long": "Поддержка юрлиц MOEX FUTOI (нетто Z₆₀ ≥ +1.00, t-1) + выкуп гэпа вниз ≥0.4% выше пред. закрытия (SPBFUT, лонг)",
    "swing_oi_rlz10_lo20_fail_grn_short": "Перекос физиков MOEX FUTOI (доля лонгов Z₆₀ ≥ +1.00, t-1) + ловушка зелёного выкупа 20д мин. (SPBFUT, шорт)",
    "swing_atrl80_bear_eng_hv10_short": "Медвежье поглощение на объёме ≥1.0× в сжатом ATR-режиме (TR₅/TR₂₀ ≤ 0.80, TQBR, шорт)",
    "swing_oi_rlz10_tr15_doji_short": "Перекос физиков MOEX FUTOI (доля лонгов Z₆₀ ≥ +1.00, t-1) + доджи на всплеске TR ≥ 1.50× (SPBFUT, шорт)",
    "swing_oi_dspread5_maru_grn_tr12_long": "Приток юрлиц MOEX FUTOI за 5д (Δфиз% Z₆₀ − Δюр.нетто Z₆₀ ≤ −2.00, t-1) + зелёный марубозу TR ≥ 1.20× (SPBFUT, лонг)",
    "swing_atrl80_red_hv15_short": "Красная свеча на объёме ≥1.50× в сжатом ATR-режиме (TR₅/TR₂₀ ≤ 0.80, TQBR/SPBDMFUT, шорт)",
    "swing_atrl80_grn_red_hv12_short": "Красный разворот ниже пред. закрытия после зелёной свечи на объёме ≥1.20× в сжатом ATR-режиме (TR₅/TR₂₀ ≤ 0.80, TQBR, шорт)",
    "swing_oi_rlz10_gap_up04_hv10_short": "Перекос физиков MOEX FUTOI (доля лонгов Z₆₀ ≥ +1.00, t-1) + гэп вверх ≥0.4% на объёме ≥1.00× (SPBFUT, шорт)",
    "swing_prkl80_out_red_hv10_short": "Сжатие Паркинсона (PK₅/PK₂₀ ≤ 0.80) + медвежий внешний бар на объёме ≥1.00× (TQBR, шорт)",
    "swing_oi_rlz10_gap_up04_dry80_short": "Перекос физиков MOEX FUTOI (доля лонгов Z₆₀ ≥ +1.00, t-1) + сухой гэп вверх ≥0.4% на объёме ≤0.80× (SPBFUT, шорт)",
    "swing_atrl80_tr13_crypto_short": "Расширение диапазона (TR/TR₂₀ ≥ 1.30×) из сжатого ATR (TR₅/TR₂₀ ≤ 0.80, SPBDMFUT, шорт)",
    "swing_ttm15_3grn_red_crypto_short": "TTM-сжатие (2σ₂₀ < 1.5×ATR₂₀) + красное истощение после 3 зелёных свечей (SPBDMFUT, шорт)",
    "swing_prkl80_ttm15_tr13_red_short": "Двойное сжатие Паркинсона (PK₅/PK₂₀ ≤ 0.80) + TTM (2σ₂₀ < 1.5×ATR₂₀) + красный импульс TR ≥ 1.30× (TQBR, шорт)",
    "swing_oi_djnz5_m10_gap_up04_dry80_short": "Отток юрлиц MOEX FUTOI за 5д (Δнетто Z₆₀ ≤ −1.00, t-1) + сухой гэп вверх ≥0.4% на объёме ≤0.80× (SPBFUT, шорт)",
    "swing_ttm15_2grn_red_hv12_crypto_short": "TTM-сжатие (2σ₂₀ < 1.5×ATR₂₀) + красный разворот после 2 зелёных свечей на объёме ≥1.20× (SPBDMFUT, шорт)",
    "swing_yzttm15_grn_red_hv10_short": "Двойное сжатие Yang-Zhang (YZ₅/YZ₂₀ ≤ 0.80) + TTM (2σ₂₀ < 1.5×ATR₂₀) + красный разворот на объёме ≥1.00× (TQBR, шорт)",
    "swing_oi_jnz_m10_dry70_red_short": "Медвежий перекос юрлиц MOEX FUTOI (нетто Z₆₀ ≤ −1.00, t-1) + сухая красная свеча ≤0.70× объёма (SPBFUT, шорт)",
    "swing_oi_jnz_m10_gu04_doji_short": "Медвежий перекос юрлиц MOEX FUTOI (нетто Z₆₀ ≤ −1.00, t-1) + доджи после гэпа вверх ≥0.4% (SPBFUT, шорт)",
    "swing_gk80_2grn_red_dry80_crypto_short": "Сжатие Garman-Klass (GK₅/GK₂₀ ≤ 0.80) + сухой красный разворот после 2 зелёных свечей ≤0.80× объёма (крипто 24/7, шорт)",
    "swing_vovgk70_ttm15_brk_lo5_red_short": "Сжатие vol-of-vol Garman-Klass (≤0.70) + TTM (2σ₂₀ < 1.5×ATR₂₀) + красный пробой 5д мин. (TQBR, шорт)",
    "swing_vovrs70_tr15_red_crypto_short": "Сжатие vol-of-vol Rogers-Satchell (≤0.70) + красный импульс TR ≥ 1.50× (крипто 24/7, шорт)",
    "swing_rs80_ib_grn_np04_crypto_long": "Сжатие Rogers-Satchell (RS₅/RS₂₀ ≤ 0.80) + зелёный внутренний бар без паники накануне (крипто 24/7, лонг)",
    "swing_oi_doi6_m05_vovpk75_ib_red_short": "Отток ОИ MOEX FUTOI за 6д (ΔОИ Z₆₀ ≤ −0.50, t-1) + сжатие vol-of-vol Parkinson (≤0.75) + красный внутренний бар (SPBFUT, шорт)",
    "swing_uwz90_r3_subavg_crypto_short": "Истощение верхней тени (Z₉₀ ≥ +1.50) на зелёной свече с низким объёмом (≤1.00×) после 3д роста (крипто 24/7, шорт)",
    "swing_oi_doi6_m05_vovpk75_hammer_short": "Отток ОИ MOEX FUTOI за 6д (ΔОИ Z₆₀ ≤ −0.50, t-1) + сжатие vol-of-vol Parkinson (≤0.75) + ловушка молота (SPBFUT, шорт)",
    "swing_oi_doi7_m06_vovgk75_dark_cloud_short": "Отток ОИ MOEX FUTOI за 7д (ΔОИ Z₆₀ ≤ −0.60, t-1) + сжатие vol-of-vol Garman-Klass (≤0.75) + завеса из тёмных облаков (SPBFUT, шорт)",
    "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long": "2д выкуп от минимумов в ATR (c2la2 Z₉₀ ≥ +0.75) после 2д отката на зелёной свече (≤1.50× объёма, крипто 24/7, лонг)",
    "swing_bf_comp80_hv10_bear_eng_short": "Сжатие тел свечей (body/range 5/20 ≤ 0.80) + медвежье поглощение на объёме ≥1.00× (TQBR, шорт)",
    "swing_bf_comp80_hv15_hang_man_short": "Сжатие тел свечей (body/range 5/20 ≤ 0.80) + повешенный после 5д роста на объёме ≥1.50× (TQBR, шорт)",
    "swing_oi_doi7_p05_bf80_shoot_short": "Приток ОИ MOEX FUTOI за 7д (ΔОИ Z₆₀ ≥ +0.50, t-1, blow-off) + сжатие тел (5/20 ≤ 0.80) + падающая звезда (SPBFUT, шорт)",
    "swing_clvc80_hv15_hi5_fail_short": "Сжатие разброса CLV (std₅/std₂₀ ≤ 0.80) + ложный пробой 5д макс. на объёме ≥1.50× (TQBR, шорт)",
    "swing_clv2_w60_z125_r3p_red_crypto_short": "Истощение 2д CLV (Z₆₀ ≥ +1.25) + красный разворот после 3д роста (крипто 24/7, шорт)",
    "swing_oi_doi5_w60_p075_bf80_nr7_red_short": "Приток ОИ MOEX FUTOI за 5д (ΔОИ Z₆₀ ≥ +0.75, t-1, blow-off) + сжатие тел (5/20 ≤ 0.80) + красная NR7 (SPBFUT, шорт)",
    "swing_cb20_85_80_hv10_r2p_red_crypto_short": "Двойное сжатие CLV (5/20 ≤ 0.85) и тел (5/20 ≤ 0.80) + красная свеча после 2д роста на объёме ≥1.00× (крипто 24/7, шорт)",
    "swing_clvc15_75_dry80_nr7_red_crypto_short": "Сжатие разброса CLV (std₅/std₁₅ ≤ 0.75) + сухая красная NR7 ≤0.80× объёма (крипто 24/7, шорт)",
    "swing_oi_doi5_w45_p075_clvc80_maru_grn_long": "Приток ОИ MOEX FUTOI за 5д (ΔОИ Z₄₅ ≥ +0.75, t-1, накопление) + сжатие CLV (5/20 ≤ 0.80) + зелёный марубозу (SPBFUT, лонг)",
    "swing_ch160_bfc20_85_mstar_long": "VSA-поглощение (churn ≥ 1.60) + сжатие тел свечей (5/20 ≤ 0.85) + утренняя звезда (TQBR, лонг)",
    "swing_cb15_75_90_hv10_red_grn_crypto_long": "Двойное сжатие 15д CLV (5/15 ≤ 0.75) и тел (5/15 ≤ 0.90) + зелёный разворот после красной на объёме ≥1.00× (крипто 24/7, лонг)",
    "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short": "Отток ОИ MOEX FUTOI за 7д (ΔОИ Z₆₀ ≤ −1.00, t-1, истощение) + двойное сжатие CLV/тел (5/20 ≤ 0.85) + доджи после 3д роста (SPBFUT, шорт)",
    "swing_cr20_90_70_piercing_long": "Двойное сжатие 20д CLV (5/20 ≤ 0.90) и диапазона (5/20 ≤ 0.70) + просвет в облаках (TQBR, лонг)",
    "swing_ch175_rngc20_85_hang_man_short": "VSA-поглощение (churn ≥ 1.75) + сжатие диапазона (5/20 ≤ 0.85) + повешенный после 5д роста (TQBR, шорт)",
    "swing_br20_90_90_dry80_bear_eng_crypto_short": "Двойное сжатие 20д тел (5/20 ≤ 0.90) и диапазона (5/20 ≤ 0.90) + сухое медвежье поглощение ≤0.80× объёма (крипто 24/7, шорт)",
    "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long": "Двойное сжатие 20д CLV (5/20 ≤ 0.85) и тел (5/20 ≤ 0.90) + ложный пробой 3д мин. зелёной свечой ≤1.80× объёма (крипто 24/7, лонг)",
    "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short": "Перегрев толпы MOEX FUTOI (Z₆₀ retail−jur ≥ +1.50, t−1) + двойное сжатие тел/диапазона (5/20 ≤ 0.85) + доджи после 3д роста (SPBFUT, шорт)",
    "swing_gapc20_80_bf90_hv10_hang_man_short": "Сжатие утренних гэпов (5/20 ≤ 0.80) и тел свечей (5/20 ≤ 0.90) + повешенный после 5д роста на объёме ≥1.00× (TQBR, шорт)",
    "swing_kul20_m02_hv10_ib_red_crypto_short": "Платикуртические 20д доходности (эксцесс ≤ −0.20) + красный внутренний бар на объёме ≥1.00× (крипто 24/7, шорт)",
    "swing_oi_jn60_p100_svip20_bull_eng_long": "Накопление юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +1.00, t−1) + перекос объёма вверх 5д (≥ +0.20) + бычье поглощение (SPBFUT, лонг)",
    "swing_svi10_p35_dry85_piercing_long": "Накопление по знаковому объёму 10д (SVI₁₀ ≥ +0.35) + сухой откат ≤0.85× + просвет в облаках (TQBR, лонг)",
    "swing_kul20_m04_bf90_dry90_grn_red_crypto_short": "Платикуртические 20д хвосты (эксцесс ≤ −0.40) и сжатие тел (5/20 ≤ 0.90) + сухой красный разворот ≤0.90× (крипто 24/7, шорт)",
    "swing_acp05_20_dry90_maru_red_crypto_short": "Автокорреляция 20д доходностей (AC₁ ≥ +0.05) + сухой красный марубозу ≤0.90× объёма (крипто 24/7, шорт)",
    "swing_oi_jn60_p075_ud10_ge125_shoot_short": "Истощение покупок MOEX FUTOI (Z₆₀ jur_net ≥ +0.75, t−1) + баланс объёма рост/падение 10д ≥1.25× + падающая звезда (SPBFUT, шорт)",
    "swing_svi20_p45_dry95_cc90_bear_eng_short": "Истощение покупок по знаковому объёму 20д (SVI₂₀ ≥ +0.45) + сжатие CLV (5/20 ≤ 0.90) + сухое медвежье поглощение ≤0.95× (TQBR, шорт)",
    "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long": "Положительная асимметрия CLV 25д (≥ +0.30) + сжатие тел (5/20 ≤ 0.90) + сухой доджи ≤0.85× после 3д отката (крипто 24/7, лонг)",
    "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short": "Платикуртические 20д доходности (эксцесс ≤ 0.00) + сжатие CLV (5/20 ≤ 0.90) + сухой доджи ≤0.80× после 3д роста (крипто 24/7, шорт)",
    "swing_acp10_20_rc90_dry90_hang_man_crypto_short": "Автокорреляция 20д доходностей (AC₁ ≥ +0.10) + сжатие диапазона (5/20 ≤ 0.90) + сухой повешенный ≤0.90× (крипто 24/7, шорт)",
    "swing_oi_ls60_m150_ud20_ge135_maru_grn_long": "Накопление юрлиц MOEX FUTOI (Z₆₀ retail−jur ≤ −1.50, t−1) + баланс объёма рост/падение 20д ≥1.35× + зелёный марубозу (SPBFUT, лонг)",
    "swing_clvs10_m20_hv10_cc90_brk5_grn_long": "Накопление после давления закрытий (mean CLV₁₀ ≤ −0.20) + сжатие CLV (5/20 ≤ 0.90) + зелёный пробой 5д макс. на объёме ≥1.00× (TQBR, лонг)",
    "swing_svi25_p30_dry80_gc85_dc_short": "Истощение 25д покупок (SVI₂₅ ≥ +0.30) + сжатие утренних гэпов (5/20 ≤ 0.85) + сухая завеса тёмных облаков ≤0.80× (TQBR, шорт)",
    "swing_acp20_30_doji_r3n_crypto_long": "Сильная автокорреляция 30д доходностей (AC₁ ≥ +0.20) + доджи после 3д отката (крипто 24/7, лонг)",
    "swing_acp15_30_dry95_bf90_red_grn_crypto_long": "Автокорреляция 30д доходностей (AC₁ ≥ +0.15) + сжатие тел (5/20 ≤ 0.90) + сухой зелёный разворот ≤0.95× (крипто 24/7, лонг)",
    "swing_oi_ls60_p100_ud20_ge135_out_grn_long": "Перевес покупок и сквиз MOEX FUTOI (Z₆₀ retail−jur ≥ +1.00, t−1) + баланс объёма рост/падение 20д ≥1.35× + зелёный внешний бар (SPBFUT, лонг)",
    "swing_clvs10_m20_dry80_rc90_dc_short": "Слабость закрытий 10д (mean CLV₁₀ ≤ −0.20) + сжатие диапазона (5/20 ≤ 0.90) + сухая завеса тёмных облаков ≤0.80× (TQBR, шорт)",
    "swing_kt15_m50_dry80_cc90_out_grn_long": "Монотонный 15д спад (Kendall τ₁₅ ≤ −0.50) + сжатие CLV (5/20 ≤ 0.90) + сухой зелёный внешний бар ≤0.80× (TQBR, лонг)",
    "swing_clvs10_m20_rc90_doji25_r3n_crypto_long": "Истощение продаж 10д (mean CLV₁₀ ≤ −0.20) + сжатие диапазона (5/20 ≤ 0.90) + доджи ≤25% после 3д отката (крипто 24/7, лонг)",
    "swing_oi_jn60_p100_ud20_le80_hi5_fail_short": "Перекупленность юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +1.00, t−1) + перевес объёма продаж 20д ≤0.80× + ложный пробой 5д макс. (SPBFUT, шорт)",
    "swing_svi25_p40_hv09_gc80_hi5_fail_short": "Истощение 25д покупок (SVI₂₅ ≥ +0.40) + сжатие утренних гэпов (5/20 ≤ 0.80) + ложный пробой 5д макс. на объёме ≥0.90× (TQBR, шорт)",
    "swing_pf15_ge65_dry80_rc90_hi10_fail_short": "Перегрев роста 15д (доля плюсов ≥65%) + сжатие диапазона (5/20 ≤ 0.90) + сухой ложный пробой 10д макс. ≤0.80× (TQBR, шорт)",
    "swing_sr20_p75_hv10_doji25_r3n_crypto_long": "Ранговый тренд вверх 20д (Spearman ρ₂₀ ≥ +0.75) + объём ≥1.00× + доджи ≤25% после 3д отката (крипто 24/7, лонг)",
    "swing_rz20_m10_hang_man_crypto_short": "Серийный трендовый режим 20д (runs_z₂₀ ≤ −1.00) + повешенный после 5д роста (крипто 24/7, шорт)",
    "swing_oi_ls60_m150_svi15_m30_maru_red_short": "Перекос MOEX FUTOI (Z₆₀ retail−jur ≤ −1.50, t−1) + отток объёма 15д (SVI₁₅ ≤ −0.30) + красный марубозу (SPBFUT, шорт)",
    "swing_amiz30_ge15_gc80_dc_short": "Всплеск неликвидности Amihud 30д (log-Z₃₀ ≥ +1.50) + сжатие гэпов (5/20 ≤ 0.80) + завеса тёмных облаков (TQBR, шорт)",
    "swing_pf20_le30_dry80_rc90_shoot_short": "Слабость роста 20д (доля плюсов ≤30%) + сжатие диапазона (5/20 ≤ 0.90) + сухая падающая звезда ≤0.80× (TQBR, шорт)",
    "swing_alt15_ge65_hv09_cc90_ib_red_short": "Пилообразный режим 15д (смена знака ≥65%) + сжатие CLV (5/20 ≤ 0.90) + красный внутренний бар ≥0.90× (TQBR, шорт)",
    "swing_sr20_p75_out_grn_crypto_long": "Ранговый тренд вверх 20д (Spearman ρ₂₀ ≥ +0.75) + зелёный внешний бар (крипто 24/7, лонг)",
    "swing_rz25_p12_dry95_doji25_r3n_crypto_long": "Чередующийся режим 25д (runs_z₂₅ ≥ +1.20) + объём ≤0.95× + доджи ≤25% после 3д отката (крипто 24/7, лонг)",
    "swing_ami_ge125_dry95_bull_eng_crypto_long": "Рост неликвидности Amihud (5/20 ≥ 1.25×) + объём ≤0.95× + бычье поглощение (крипто 24/7, лонг)",
    "swing_svi30_p25_hv09_rc90_hang_man_short": "Истощение покупок 30д (SVI₃₀ ≥ +0.25) + сжатие диапазона (5/20 ≤ 0.90) + повешенный ≥0.90× (TQBR, шорт)",
    "swing_amir20_ge120_cc90_piercing_long": "Всплеск неликвидности Amihud (5/20 ≥ 1.20×) + сжатие CLV (5/20 ≤ 0.90) + просвет в облаках (TQBR, лонг)",
    "swing_amir20_ge135_hv09_rc90_doji25_r3p_short": "Рост неликвидности Amihud (5/20 ≥ 1.35×) + сжатие диапазона (5/20 ≤ 0.90) + доджи ≤25% после 3д роста ≥0.90× (TQBR, шорт)",
    "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long": "Асимметрия теней 15д (uw−lw ≥ +0.08) + сжатие диапазона (5/20 ≤ 0.90) + сухой разворот красная→зелёная ≤0.95× (крипто 24/7, лонг)",
    "swing_rz30_p08_dry95_evstar_crypto_short": "Чередующийся режим 30д (runs_z₃₀ ≥ +0.80) + объём ≤0.95× + вечерняя звезда (крипто 24/7, шорт)",
    "swing_srngi15_m20_dry95_hammer_crypto_long": "Перевес медвежьих диапазонов 15д (srngi₁₅ ≤ −0.20) + объём ≤0.95× + сухой молот (крипто 24/7, лонг)",
    "swing_rvc15_m45_dry85_rc90_2grn_red_short": "Корреляция доходность–объём 15д (rvc₁₅ ≤ −0.45) + сжатие диапазона (5/20 ≤ 0.90) + сухой 2 зел.→кр. ≤0.85× (TQBR, шорт)",
    "swing_rvc15_m45_hv09_rc90_2red_grn_long": "Корреляция доходность–объём 15д (rvc₁₅ ≤ −0.45) + сжатие диапазона (5/20 ≤ 0.90) + 2 кр.→зел. ≥0.90× (TQBR, лонг)",
    "swing_svi30_p35_bf90_ib_grn_long": "Приток покупок 30д (SVI₃₀ ≥ +0.35) + сжатие тел (5/20 ≤ 0.90) + зелёный внутренний бар (TQBR, лонг)",
    "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short": "Перевес нижних теней 25д (uw−lw ≤ −0.08) + сжатие тел (5/20 ≤ 0.90) + сухой доджи ≤25% после 3д роста ≤0.95× (крипто 24/7, шорт)",
    "swing_srngi15_p15_hv10_maru_red_crypto_short": "Перевес бычьих диапазонов 15д (srngi₁₅ ≥ +0.15) + красный марубозу ≥1.00× (крипто 24/7, шорт)",
    "swing_wka15_p06_hv09_doji25_r3n_crypto_long": "Перевес верхних теней 15д (uw−lw ≥ +0.06) + доджи ≤25% после 3д отката ≥0.90× (крипто 24/7, лонг)",
    "swing_rvc20_p55_dry80_gc85_ib_grn_long": "Корреляция доходность–объём 20д (rvc₂₀ ≥ +0.55) + сжатие гэпов (5/20 ≤ 0.85) + сухой зелёный внутренний бар ≤0.80× (TQBR, лонг)",
    "swing_sbim25_p40_cc90_nr7_grn_long": "Перевес бычьих тел 25д (sbim₂₅ ≥ +0.40) + сжатие CLV (5/20 ≤ 0.90) + зелёный NR7-бар (TQBR, лонг)",
    "swing_svim20_m35_dry85_dc_short": "Перевес нисходящей семидисперсии 20д (svim₂₀ ≤ −0.35) + сухая завеса тёмных облаков ≤0.85× (TQBR, шорт)",
    "swing_udvr15_le80_bf90_ib_red_crypto_short": "Доминирование волатильности падения 15д (UDVR₁₅ ≤ 0.80) + сжатие тел (5/20 ≤ 0.90) + красный внутренний бар (крипто 24/7, шорт)",
    "swing_vwclv15_m10_dry95_bull_eng_crypto_long": "Отток по CLV×объём 15д (vwclv₁₅ ≤ −0.10) + сухое бычье поглощение ≤0.95× (крипто 24/7, лонг)",
    "swing_oi_ls60_m125_vwclv10_p15_maru_red_short": "Перекос MOEX FUTOI (Z₆₀ retail−jur ≤ −1.25, t−1) + бычий CLV×объём 10д (≥ +0.15) + красный марубозу (SPBFUT, шорт)",
    "swing_vwclv25_p15_hv09_cc90_shoot_short": "Перегрев покупок CLV×объём 25д (vwclv₂₅ ≥ +0.15) + сжатие CLV (5/20 ≤ 0.90) + падающая звезда ≥0.90× (TQBR, шорт)",
    "swing_svim25_p50_hv10_rc90_2red_grn_long": "Перевес восходящей семидисперсии 25д (svim₂₅ ≥ +0.50) + сжатие диапазона (5/20 ≤ 0.90) + 2 кр.→зел. ≥1.00× (TQBR, лонг)",
    "swing_er20_ge45_dry80_cc90_out_grn_long": "Эффективность тренда Kaufman ER₂₀ ≥ 0.45 + сжатие CLV (5/20 ≤ 0.90) + сухой зелёный внешний бар ≤0.80× (TQBR, лонг)",
    "swing_svim20_p20_dry85_brk5_grn_crypto_long": "Перевес восходящей семидисперсии 20д (svim₂₀ ≥ +0.20) + сухой зелёный пробой 5д макс. ≤0.85× (крипто 24/7, лонг)",
    "swing_svim20_p35_dry95_rc90_ib_red_crypto_short": "Перевес восходящей семидисперсии 20д (svim₂₀ ≥ +0.35) + сжатие диапазона (5/20 ≤ 0.90) + сухой красный IB ≤0.95× (крипто 24/7, шорт)",
    "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short": "Перекос MOEX FUTOI (Z₆₀ retail−jur ≤ −1.00, t−1) + слабый CLV×объём 12д (≤ −0.10) + ложный пробой 5д макс. (SPBFUT, шорт)",
    "swing_preff15_ge35_bf90_grn_red_short": "Эффективность диапазона 15д (preff₁₅ ≥ 0.35) + сжатие тел (5/20 ≤ 0.90) + разворот зелёная→красная (TQBR, шорт)",
    "swing_cvc25_p25_hv10_cc90_dc_short": "Корреляция CLV–log(объём) 25д (cvc₂₅ ≥ +0.25) + сжатие CLV (5/20 ≤ 0.90) + завеса тёмных облаков ≥1.00× (TQBR, шорт)",
    "swing_er25_ge40_hv09_bf90_nr7_red_short": "Эффективность тренда Kaufman ER₂₅ ≥ 0.40 + сжатие тел (5/20 ≤ 0.90) + красный NR7-бар ≥0.90× (TQBR, шорт)",
    "swing_ulasym20_p45_dry95_hang_man_crypto_short": "Асимметрия Ulcer 20д (ulasym₂₀ ≥ +0.45) + сухой повешенный после 5д роста ≤0.95× (крипто 24/7, шорт)",
    "swing_svim15_p20_hv09_doji_r2n_crypto_long": "Перевес восходящей семидисперсии 15д (svim₁₅ ≥ +0.20) + доджи ≤20% после 2д отката ≥0.90× (крипто 24/7, лонг)",
    "swing_rskew15_p40_hv09_rc90_ib_red_short": "Полож. асимметрия доходностей 15д (rskew₁₅ ≥ +0.40) + сжатие диапазона (5/20 ≤ 0.90) + красный IB ≥0.90× (TQBR, шорт)",
    "swing_cvc25_p25_dry85_piercing_long": "Корреляция CLV–log(объём) 25д (cvc₂₅ ≥ +0.25) + сухой просвет в облаках ≤0.85× (TQBR, лонг)",
    "swing_rskew20_m40_dry80_bf90_bull_eng_long": "Отриц. асимметрия доходностей 20д (rskew₂₀ ≤ −0.40) + сжатие тел (5/20 ≤ 0.90) + сухое бычье поглощение ≤0.80× (TQBR, лонг)",
    "swing_preff12_le12_hv10_gc80_nr7_red_short": "Низкая эффективность диапазона 12д (preff₁₂ ≤ 0.12) + сжатие гэпов (5/20 ≤ 0.80) + красный NR7 ≥1.00× (TQBR, шорт)",
    "swing_preff12_le20_dry85_cc90_shoot_crypto_short": "Низкая эффективность диапазона 12д (preff₁₂ ≤ 0.20) + сжатие CLV (5/20 ≤ 0.90) + сухая падающая звезда ≤0.85× (крипто 24/7, шорт)",
    "swing_er20_le25_hv10_bf90_hang_man_crypto_short": "Низкая эффективность Kaufman ER₂₀ ≤ 0.25 + сжатие тел (5/20 ≤ 0.90) + повешенный после 5д роста ≥1.00× (крипто 24/7, шорт)",
    "swing_ulv20_p22_dry80_rc90_hi5_fail_short": "Перевес верхней CLV-волатильности 20д (ulv₂₀ ≥ +0.22) + сжатие диапазона (5/20 ≤ 0.90) + сухой ложный пробой 5д макс. ≤0.80× (TQBR, шорт)",
    "swing_vslp20_p40_dry85_gc80_maru_grn_long": "Рост тренда log(объёма) 20д (vslp₂₀ ≥ +0.40) + сжатие гэпов (5/20 ≤ 0.80) + сухой зелёный марубозу ≤0.85× (TQBR, лонг)",
    "swing_vslp20_p25_dry85_rc90_bull_eng_long": "Рост тренда log(объёма) 20д (vslp₂₀ ≥ +0.25) + сжатие диапазона (5/20 ≤ 0.90) + сухое бычье поглощение ≤0.85× (TQBR, лонг)",
    "swing_rskew15_m40_dry85_cc90_hi5_fail_short": "Отриц. асимметрия доходностей 15д (rskew₁₅ ≤ −0.40) + сжатие CLV (5/20 ≤ 0.90) + сухой ложный пробой 5д макс. ≤0.85× (TQBR, шорт)",
    "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long": "Затухание тренда log(объёма) 15д (vslp₁₅ ≤ −0.25) + сжатие диапазона (5/20 ≤ 0.90) + красная→зелёная ≥0.90× (крипто 24/7, лонг)",
    "swing_ulv15_p12_dry95_bear_eng_crypto_short": "Перевес верхней CLV-волатильности 15д (ulv₁₅ ≥ +0.12) + сухое медвежье поглощение ≤0.95× (крипто 24/7, шорт)",
    "swing_vcv15_ge105_dry80_evstar_short": "Высокая дисперсия объёма 15д (CV объёма ≥ 1.05) + сухая вечерняя звезда ≤0.80× (TQBR, шорт)",
    "swing_clvac20_ge15_hv09_rc90_shoot_short": "Автокорреляция CLV(lag 1) 20д (clvac₂₀ ≥ +0.15) + сжатие диапазона (5/20 ≤ 0.90) + падающая звезда ≥0.90× (TQBR, шорт)",
    "swing_clvac15_ge30_dry85_bf90_nr7_grn_long": "Персистентность CLV(lag 1) 15д (clvac₁₅ ≥ +0.30) + сжатие тел (5/20 ≤ 0.90) + сухой зелёный NR7 ≤0.85× (TQBR, лонг)",
    "swing_rskew15_m40_hv10_gc80_shoot_short": "Отриц. асимметрия доходностей 15д (rskew₁₅ ≤ −0.40) + сжатие гэпов (5/20 ≤ 0.80) + падающая звезда ≥1.00× (TQBR, шорт)",
    "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long": "Доля объёма на росте 15д (upvol₁₅ ≥ 0.55) + сжатие CLV (5/20 ≤ 0.90) + сухой доджи после 2д отката ≤0.95× (крипто 24/7, лонг)",
    "swing_vslp25_m40_dry95_doji_r2n_crypto_long": "Затухание тренда log(объёма) 25д (vslp₂₅ ≤ −0.40) + сухой доджи после 2д отката ≤0.95× (крипто 24/7, лонг)",
    "swing_clvac25_ge30_rc90_ib_grn_long": "Персистентность CLV(lag 1) 25д (clvac₂₅ ≥ +0.30) + сжатие диапазона (5/20 ≤ 0.90) + зелёный IB (TQBR, лонг)",
    "swing_retac20_le25_dry80_gc85_shoot_short": "Возвратность доходностей 20д (ret_ac₂₀ ≤ −0.25) + сжатие гэпов (5/20 ≤ 0.85) + сухая падающая звезда ≤0.80× (TQBR, шорт)",
    "swing_vwsk20_p40_dry80_bf90_out_grn_long": "Полож. объёмно-взвеш. асимметрия доходностей 20д (vwsk₂₀ ≥ +0.40) + сжатие тел (5/20 ≤ 0.90) + сухой зелёный внешний бар ≤0.80× (TQBR, лонг)",
    "swing_retac20_ge25_rc90_out_grn_long": "Персистентность доходностей 20д (ret_ac₂₀ ≥ +0.25) + сжатие диапазона (5/20 ≤ 0.90) + зелёный внешний бар (TQBR, лонг)",
    "swing_retac20_le25_nr7_red_crypto_short": "Возвратность доходностей 20д (ret_ac₂₀ ≤ −0.25) + красный NR7 (крипто 24/7, шорт)",
    "swing_retac15_ge10_dry95_mstar_crypto_long": "Персистентность доходностей 15д (ret_ac₁₅ ≥ +0.10) + сухая утренняя звезда ≤0.95× (крипто 24/7, лонг)",
    "swing_srun20_p110_rc90_nr7_red_short": "Серийная персистентность роста 20д (srun₂₀ ≥ +1.10) + сжатие диапазона (5/20 ≤ 0.90) + красный NR7 (TQBR, шорт)",
    "swing_retac15_le25_dry80_gc80_piercing_long": "Возвратность доходностей 15д (ret_ac₁₅ ≤ −0.25) + сжатие гэпов (5/20 ≤ 0.80) + сухой просвет в облаках ≤0.80× (TQBR, лонг)",
    "swing_gkp20_ge120_dry80_hi5_fail_short": "Шум внутри дня 20д (GK/Parkinson ≥ 1.20) + сухой ложный пробой 5д макс. ≤0.80× (TQBR, шорт)",
    "swing_vac25_ge15_dry105_rc90_piercing_crypto_long": "Персистентность объёма 25д (vac₂₅ ≥ +0.15) + сжатие диапазона (5/20 ≤ 0.90) + просвет в облаках ≤1.05× (крипто 24/7, лонг)",
    "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short": "Рост внутридневного шума GK/Parkinson (5/20 ≥ 1.15) + доджи после 2д роста ≥1.00× (крипто 24/7, шорт)",
    "swing_gkp15_le94_hv10_cc90_ib_grn_long": "Низкий внутридневной шум 15д (GK/Parkinson ≤ 0.94) + сжатие CLV (5/20 ≤ 0.90) + зелёный IB ≥1.00× (TQBR, лонг)",
    "swing_vac15_le30_gc80_ib_grn_long": "Антикорреляция объёма 15д (vac₁₅ ≤ −0.30) + сжатие гэпов (5/20 ≤ 0.80) + зелёный IB (TQBR, лонг)",
    "swing_srun25_m110_hv09_gc80_brk5_grn_long": "Серийное истощение снижения 25д (srun₂₅ ≤ −1.10) + сжатие гэпов (5/20 ≤ 0.80) + пробой 5д макс. ≥0.90× (TQBR, лонг)",
    "swing_imp20_m30_dry85_gc80_hammer_long": "Перевес импакта падения 20д (imp_asym₂₀ ≤ −0.30) + сжатие гэпов (5/20 ≤ 0.80) + сухой молот ≤0.85× (TQBR, лонг)",
    "swing_imp15_p10_hv10_ib_grn_crypto_long": "Перевес импакта роста 15д (imp_asym₁₅ ≥ +0.10) + зелёный IB ≥1.00× (крипто 24/7, лонг)",
    "swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long": "Ровный объём 20д (mean/median ≤ 1.05) + сжатие CLV (5/20 ≤ 0.90) + зелёный марубозу ≥1.00× (крипто 24/7, лонг)",
    "swing_vwz20_p130_dry95_mstar_crypto_long": "Закрытие выше 20д VWAP (z ≥ +1.30σ) + сухая утренняя звезда ≤0.95× (крипто 24/7, лонг)",
    "swing_imp25_p15_hv09_nr7_red_short": "Перевес импакта роста 25д (imp_asym₂₅ ≥ +0.15) + красный NR7 ≥0.90× (TQBR, шорт)",
    "swing_vr3_20_ge135_hv09_shoot_short": "Трендовый перегрев 20д (Lo-MacKinlay VR(3) ≥ 1.35) + падающая звезда ≥0.90× (TQBR, шорт)",
    "swing_vr3_15_ge135_dry80_cc90_shoot_short": "Трендовый перегрев 15д (Lo-MacKinlay VR(3) ≥ 1.35) + сжатие CLV (5/20 ≤ 0.90) + сухая падающая звезда ≤0.80× (TQBR, шорт)",
    "swing_gkpr15_le92_dry80_bf90_grn_red_short": "Сжатие шума GK/Parkinson (5/15 ≤ 0.92) + сжатие тел (5/20 ≤ 0.90) + сухой красный разворот ≤0.80× (TQBR, шорт)",
    "swing_vr3_15_le65_hv10_rc90_hammer_long": "Возвратный режим 15д (Lo-MacKinlay VR(3) ≤ 0.65) + сжатие диапазона (5/20 ≤ 0.90) + молот ≥1.00× (TQBR, лонг)",
    "swing_rvc15_le05_dry95_bf90_hang_man_crypto_short": "Дивергенция доходность/объём 15д (rvc₁₅ ≤ −0.05) + сжатие тел (5/20 ≤ 0.90) + сухой повешенный ≤0.95× (крипто 24/7, шорт)",
    "swing_vrc20_le72_dry95_rc90_red_grn_crypto_long": "Слабая связь объём/диапазон 20д (vrc₂₀ ≤ 0.72) + сжатие диапазона (5/20 ≤ 0.90) + сухой зелёный разворот ≤0.95× (крипто 24/7, лонг)",
    "swing_bvc20_le20_hv10_cc90_bull_eng_long": "Слабая связь тело/объём 20д (bvc₂₀ ≤ 0.20) + сжатие CLV (5/20 ≤ 0.90) + бычье поглощение ≥1.00× (TQBR, лонг)",
    "swing_bvc15_le15_dry80_cc90_bull_eng_long": "Слабая связь тело/объём 15д (bvc₁₅ ≤ 0.15) + сжатие CLV (5/20 ≤ 0.90) + сухое бычье поглощение ≤0.80× (TQBR, лонг)",
    "swing_ocgap15_ge35_hv10_gc85_red_grn_long": "Высокая доля ночных гэпов 15д (oc_gap₁₅ ≥ 0.35) + сжатие гэпов (5/20 ≤ 0.85) + зелёный разворот ≥1.00× (TQBR, лонг)",
    "swing_rsk15_le20_hv10_cc90_mstar_long": "Низкая асимметрия диапазонов 15д (rsk₁₅ ≤ +0.20) + сжатие CLV (5/20 ≤ 0.90) + утренняя звезда ≥1.00× (TQBR, лонг)",
    "swing_hlac15_ge20_hv09_bf90_mstar_crypto_long": "Персистентность диапазона 15д (hl_ac₁₅ ≥ +0.20) + сжатие тел (5/20 ≤ 0.90) + утренняя звезда ≥0.90× (крипто 24/7, лонг)",
    "swing_rsk20_ge180_hv09_ib_grn_crypto_long": "Правый хвост диапазонов 20д (rsk₂₀ ≥ +1.80) + зелёный IB ≥0.90× (крипто 24/7, лонг)",
    "swing_brc15_ge48_hv09_gc85_hang_man_short": "Сильная связь тело/диапазон 15д (brc₁₅ ≥ +0.48) + сжатие гэпов (5/20 ≤ 0.85) + повешенный ≥0.90× (TQBR, шорт)",
    "swing_gds15_ge68_dry85_bf90_dc_short": "Перекос гэпов вверх 15д (gds₁₅ ≥ +0.68) + сжатие тел (5/20 ≤ 0.90) + сухая завеса тёмных облаков ≤0.85× (TQBR, шорт)",
    "swing_brc15_ge45_hv10_shoot_crypto_short": "Сильная связь тело/диапазон 15д (brc₁₅ ≥ +0.45) + падающая звезда ≥1.00× (крипто 24/7, шорт)",
    "swing_brc20_le00_hv10_rc90_doji25_r3p_short": "Слабая/отриц. связь тело/диапазон 20д (brc₂₀ ≤ 0.00) + сжатие диапазона (5/20 ≤ 0.90) + доджи после 3д роста ≥1.00× (TQBR, шорт)",
    "swing_brc20_lem10_hv09_cc90_2red_grn_long": "Отриц. связь тело/диапазон 20д (brc₂₀ ≤ −0.10) + сжатие CLV (5/20 ≤ 0.90) + зелёный разворот после 2 красных ≥0.90× (TQBR, лонг)",
    "swing_riqr20_ge90_dry80_gc80_nr7_red_short": "Широкий разброс диапазонов IQR 20д (riqr₂₀ ≥ 0.90) + сжатие гэпов (5/20 ≤ 0.80) + сухой красный NR7 ≤0.80× (TQBR, шорт)",
    "swing_pccz15_lem140_dry85_cc90_nr7_grn_long": "Низкое отношение Паркинсон/CC 15д (pccz₁₅ ≤ −1.40σ) + сжатие CLV (5/20 ≤ 0.90) + сухой зелёный NR7 ≤0.85× (TQBR, лонг)",
    "swing_rac2_20_lem25_dry85_cc90_nr7_grn_long": "Чередование диапазона 20д (lag-2 rac₂ ≤ −0.25) + сжатие CLV (5/20 ≤ 0.90) + сухой зелёный NR7 ≤0.85× (TQBR, лонг)",
    "swing_sbvs15_lem60_dry85_bf90_bear_harami_short": "Левый скос объёмно-взвеш. тела 15д (sbvs₁₅ ≤ −0.60) + сжатие тел (5/20 ≤ 0.90) + сухое медвежье харами ≤0.85× (TQBR, шорт)",
    "swing_vr3q20_le20_hv10_doji30_r5p_crypto_short": "Низкий 60д перцентиль VR(3,20) ≤ 0.20 + доджи после 5д роста ≥1.00× (крипто 24/7, шорт)",
    "swing_brc25_ge30_hv09_rc90_hammer_crypto_long": "Положит. связь тело/диапазон 25д (brc₂₅ ≥ +0.30) + сжатие диапазона (5/20 ≤ 0.90) + молот ≥0.90× (крипто 24/7, лонг)",
    "swing_rac2_20_ge30_hv09_hammer_crypto_long": "Персистентность диапазона 20д (lag-2 rac₂ ≥ +0.30) + молот ≥0.90× (крипто 24/7, лонг)",
    "swing_bva15_ge20_dry80_rc90_maru_grn_long": "Персистентность потока тело×объём 15д (bva₁₅ ≥ +0.20) + сжатие диапазона (5/20 ≤ 0.90) + сухой зелёный марубозу ≤0.80× (TQBR, лонг)",
    "swing_drs20_le42_hv10_cc90_out_grn_long": "Низкая доля красных диапазонов 20д (drs₂₀ ≤ 0.42) + сжатие CLV (5/20 ≤ 0.90) + зелёный внешний бар ≥1.00× (TQBR, лонг)",
    "swing_rac2_25_ge25_hv10_rc90_maru_grn_long": "Персистентность диапазона 25д (lag-2 rac₂ ≥ +0.25) + сжатие диапазона (5/20 ≤ 0.90) + зелёный марубозу ≥1.00× (TQBR, лонг)",
    "swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short": "Широкий IQR/std доходностей 25д (riqrr₂₅ ≥ 1.65) + сжатие гэпов (5/20 ≤ 0.80) + сухой доджи после 3д роста ≤0.85× (TQBR, шорт)",
    "swing_clva2_25_lem20_dry85_rc90_hi10_fail_short": "Чередование CLV 25д (lag-2 clva₂ ≤ −0.20) + сжатие диапазона (5/20 ≤ 0.90) + сухой ложный пробой 10д макс. ≤0.85× (TQBR, шорт)",
    "swing_hlmm25_le76_dry80_grn_red_short": "Хвостовые всплески диапазона 25д (med/mean log(H/L) ≤ 0.76) + сухой красный разворот после зелёной ≤0.80× (TQBR, шорт)",
    "swing_riqr20_ge95_dry85_rc90_hang_man_short": "Широкий разброс диапазонов IQR 20д (riqr₂₀ ≥ 0.95) + сжатие диапазона (5/20 ≤ 0.90) + сухой повешенный ≤0.85× (TQBR, шорт)",
    "swing_bva18_lem25_dry95_maru_red_crypto_short": "Чередование импульса |тело|×logV 18д (bva₁₈ ≤ −0.25) + сухой красный марубозу ≤0.95× (крипто 24/7, шорт)",
    "swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long": "Низкий 60д перцентиль VR(3,25) ≤ 0.25 + сжатие CLV (5/20 ≤ 0.90) + доджи после 5д падения ≥1.00× (крипто 24/7, лонг)",
    "swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long": "Персистентность CLV 12д (lag-2 clva₂ ≥ +0.30) + доджи после 5д падения ≥0.90× (крипто 24/7, лонг)",
    "swing_oi_ls60_m075_drs25_ge60_maru_grn_long": "Перекос MOEX FUTOI (Z₆₀ retail−jur ≤ −0.75, t−1) + доля красного диапазона 25д ≥ 0.60 + зелёный марубозу (SPBFUT, лонг)",
    "swing_oi_ls60_m100_clvs12_ge50_maru_grn_long": "Перекос MOEX FUTOI (Z₆₀ retail−jur ≤ −1.00, t−1) + правый скос CLV 12д ≥ +0.50 + зелёный марубозу (SPBFUT, лонг)",
    "swing_clvmm20_lem22_dry85_cc90_ib_grn_long": "Левый сдвиг медианы CLV 20д (med−mean ≤ −0.22) + сжатие CLV (5/20 ≤ 0.90) + сухой зелёный IB ≤0.85× (TQBR, лонг)",
    "swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long": "Платикуртический диапазон 25д (эксцесс ≤ −0.80) + сжатие диапазона (5/20 ≤ 0.90) + сухой ложный пробой 5д мин. ≤0.85× (TQBR, лонг)",
    "swing_bva15_ge20_cc90_nr7_grn_long": "Персистентность потока тело×объём 15д (bva₁₅ ≥ +0.20) + сжатие CLV (5/20 ≤ 0.90) + зелёный NR7 (TQBR, лонг)",
    "swing_bva15_ge32_bf90_out_grn_long": "Сильная персистентность тело×объём 15д (bva₁₅ ≥ +0.32) + сжатие тел (5/20 ≤ 0.90) + зелёный внешний бар (TQBR, лонг)",
    "swing_clvmm25_ge22_dry80_rc90_hang_man_short": "Правый сдвиг медианы CLV 25д (med−mean ≥ +0.22) + сжатие диапазона (5/20 ≤ 0.90) + сухой повешенный ≤0.80× (TQBR, шорт)",
    "swing_clvmm15_ge22_dry80_rc90_ib_red_short": "Правый сдвиг медианы CLV 15д (med−mean ≥ +0.22) + сжатие диапазона (5/20 ≤ 0.90) + сухой красный IB ≤0.80× (TQBR, шорт)",
    "swing_rkurt25_lem80_dry85_rc90_hang_man_short": "Платикуртический диапазон 25д (эксцесс ≤ −0.80) + сжатие диапазона (5/20 ≤ 0.90) + сухой повешенный ≤0.85× (TQBR, шорт)",
    "swing_drs25_le34_hv09_rc90_doji30_r5p_short": "Низкая доля красных диапазонов 25д (drs₂₅ ≤ 0.34) + сжатие диапазона (5/20 ≤ 0.90) + доджи после 5д роста ≥0.90× (TQBR, шорт)",
    "swing_bva20_lem32_dry80_cc90_twzr_top_short": "Чередование потока тело×объём 20д (bva₂₀ ≤ −0.32) + сжатие CLV (5/20 ≤ 0.90) + сухой пинцет на вершине ≤0.80× (TQBR, шорт)",
    "swing_rcv20_ge55_evstar_crypto_short": "Высокая вариация диапазонов 20д (CV log(H/L) ≥ 0.55) + вечерняя звезда (крипто 24/7, шорт)",
    "swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long": "Ровный диапазон 18д (med/mean log(H/L) ≥ 1.02) + сухой доджи после 5д падения ≤0.95× (крипто 24/7, лонг)",
    "swing_oi_jn60_m075_hlmm25_le76_grn_red_short": "Слабая позиция юрлиц MOEX FUTOI (Z₆₀ jur_net ≤ −0.75, t−1) + всплески диапазона 25д (med/mean ≤ 0.76) + красный разворот (SPBFUT, шорт)",
    "swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long": "Импульс физлиц MOEX FUTOI (Z₆₀ retail_long_pct ≥ +1.25, t−1) + ровный диапазон 12д (эксцесс ≤ −0.70) + зелёный марубозу (SPBFUT, лонг)",
    "swing_oi_rl60_m100_drs25_ge58_shoot_short": "Медвежий сдвиг MOEX FUTOI (Z₆₀ retail_long_pct ≤ −1.00, t−1) + доля красных диапазонов 25д ≥ 0.58 + падающая звезда (SPBFUT, шорт)",
    "swing_clvmm25_lem22_rc90_out_grn_long": "Левый сдвиг медианы CLV 25д (med−mean ≤ −0.22) + сжатие диапазона (5/20 ≤ 0.90) + зелёный внешний бар (TQBR, лонг)",
    "swing_arac2_15_ge22_hv10_rc90_twzr_bot_long": "Кластеризация волатильности |ret| lag-2 15д (≥ +0.22) + сжатие диапазона (5/20 ≤ 0.90) + пинцет на дне ≥1.00× (TQBR, лонг)",
    "swing_urask20_ge25_dry85_gc80_brk5_grn_long": "Широкие бычьи диапазоны 20д (up−dn/mean ≥ +0.25) + сжатие гэпов (5/20 ≤ 0.80) + сухой зелёный пробой 5д макс. ≤0.85× (TQBR, лонг)",
    "swing_gvc25_lem20_cc90_mstar_long": "Расхождение ночных гэпов и объёма 25д (corr ≤ −0.20) + сжатие CLV (5/20 ≤ 0.90) + утренняя звезда (TQBR, лонг)",
    "swing_bsent20_le78_rc90_maru_grn_long": "Упорядоченные серии знаков свечей 20д (энтропия биграмм ≤ 0.78) + сжатие диапазона (5/20 ≤ 0.90) + зелёный марубозу (TQBR, лонг)",
    "swing_urask15_lem25_hv10_dc_short": "Широкие медвежьи диапазоны 15д (up−dn/mean ≤ −0.25) + завеса тёмных облаков ≥1.00× (TQBR, шорт)",
    "swing_wis15_ge38_dc_short": "Высокий разброс дисбаланса теней 15д (σ ≥ 0.38) + завеса тёмных облаков (TQBR, шорт)",
    "swing_wis25_le22_dry85_gc80_hang_man_short": "Ровный дисбаланс теней 25д (σ ≤ 0.22) + сжатие гэпов (5/20 ≤ 0.80) + сухой повешенный ≤0.85× (TQBR, шорт)",
    "swing_wis15_ge38_dry80_bf90_bear_eng_short": "Высокий разброс дисбаланса теней 15д (σ ≥ 0.38) + сжатие тел (5/20 ≤ 0.90) + сухое медвежье поглощение ≤0.80× (TQBR, шорт)",
    "swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short": "Дивергенция CLV и объёма 12д (corr ≤ −0.25) + сжатие CLV (5/20 ≤ 0.90) + тихий красный IB ≤1.05× (крипто 24/7, шорт)",
    "swing_hiqrs12_ge140_hv09_bear_harami_crypto_short": "Широкое ядро диапазонов 12д (IQR/σ log(H/L) ≥ 1.40) + медвежье харами ≥0.90× (крипто 24/7, шорт)",
    "swing_lws20_ge90_rc90_doji30_r5n_crypto_long": "Правая асимметрия нижних теней 20д (skew ≥ +0.90) + сжатие диапазона (5/20 ≤ 0.90) + доджи после 5д падения (крипто 24/7, лонг)",
    "swing_rcv15_le38_rc90_nr7_red_crypto_short": "Низкая вариация диапазонов 15д (CV log(H/L) ≤ 0.38) + сжатие диапазона (5/20 ≤ 0.90) + красный NR7 (крипто 24/7, шорт)",
    "swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short": "Перекос физлиц в лонг MOEX FUTOI (Z₆₀ retail_long_pct ≥ +0.75, t−1) + кластеризация |ret| lag-2 25д (≥ +0.20) + доджи после 5д роста (SPBFUT, шорт)",
    "swing_oi_jn60_p125_pgkd25_le05_maru_red_short": "Нетто-лонг юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +1.25, t−1) + доля GK/Parkinson 25д (≤ 0.05) + красный марубозу (SPBFUT, шорт)",
    "swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≤ −1.00, t−1) + платикуртический диапазон 15д (эксцесс ≤ −0.55) + красный NR7 (SPBFUT, шорт)",
    "swing_bsent20_ge99_hv10_out_grn_long": "Высокая энтропия чередования свечей 20д (H ≥ 0.99) + зелёный внешний бар ≥1.00× (TQBR, лонг)",
    "swing_baac2_20_lem30_dry85_rc90_maru_grn_long": "Чередование амплитуд тел lag-2 20д (≤ −0.30) + сжатие диапазона (5/20 ≤ 0.90) + сухой зелёный марубозу ≤0.85× (TQBR, лонг)",
    "swing_vwclv25_ge66_piercing_long": "Связь отклонения от VWAP5 и CLV 25д (corr ≥ +0.66) + просвет в облаках (TQBR, лонг)",
    "swing_hiqrs20_ge152_dry85_cc90_brk5_grn_long": "Широкое ядро диапазонов 20д (IQR/σ ≥ 1.52) + сжатие CLV (5/20 ≤ 0.90) + сухой пробой 5д макс. ≤0.85× (TQBR, лонг)",
    "swing_rmadz15_lem67_dry85_bf90_maru_grn_long": "Робастное сжатие диапазона 15д (MAD-z ≤ −0.67) + сжатие тел (5/20 ≤ 0.90) + сухой зелёный марубозу ≤0.85× (TQBR, лонг)",
    "swing_lws15_le06_hv10_cc90_evstar_short": "Низкая асимметрия нижних теней 15д (skew ≤ +0.06) + сжатие CLV (5/20 ≤ 0.90) + вечерняя звезда ≥1.00× (TQBR, шорт)",
    "swing_urask25_lem15_dry85_rc90_ib_red_short": "Широкие медвежьи диапазоны 25д (urask ≤ −0.15) + сжатие диапазона (5/20 ≤ 0.90) + сухой красный IB ≤0.85× (TQBR, шорт)",
    "swing_wis20_le25_hv09_cc90_hi5_fail_short": "Ровный дисбаланс теней 20д (σ ≤ 0.25) + сжатие CLV (5/20 ≤ 0.90) + ложный пробой 5д макс. ≥0.90× (TQBR, шорт)",
    "swing_uwsk25_ge95_dry85_bf90_out_red_short": "Правая асимметрия верхних теней 25д (skew ≥ +0.95) + сжатие тел (5/20 ≤ 0.90) + сухой красный внешний бар ≤0.85× (TQBR, шорт)",
    "swing_dbs20_ge72_bf90_shoot_short": "Доминирование медвежьих тел 20д (доля ≥ 0.72) + сжатие тел (5/20 ≤ 0.90) + падающая звезда после 3д роста (TQBR, шорт)",
    "swing_baac2_15_lem36_dry85_gc85_evstar_short": "Чередование амплитуд тел lag-2 15д (≤ −0.36) + сжатие гэпов (5/20 ≤ 0.85) + сухая вечерняя звезда ≤0.85× (TQBR, шорт)",
    "swing_hiqrs20_ge146_dry90_twzr_top_crypto_short": "Широкое ядро диапазонов 20д (IQR/σ ≥ 1.46) + сухой пинцет на вершине ≤0.90× (крипто 24/7, шорт)",
    "swing_cvc15_ge16_dry80_twzr_bot_crypto_long": "Связь CLV и объёма 15д (corr ≥ +0.16) + сухой пинцет на дне ≤0.80× (крипто 24/7, лонг)",
    "swing_gvc20_ge19_dry105_bear_harami_crypto_short": "Связь |гэпа| и объёма 20д (corr ≥ +0.19) + тихое медвежье харами ≤1.05× (крипто 24/7, шорт)",
    "swing_oi_rl60_p100_arac2_20_gem01_nr7_red_short": "Перекос физлиц в лонг MOEX FUTOI (Z₆₀ retail_long_pct ≥ +1.00, t−1) + |ret| lag-2 20д (≥ −0.01) + красный NR7 (SPBFUT, шорт)",
    "swing_oi_jn60_p075_gvc25_lem14_mstar_long": "Нетто-лонг юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +0.75, t−1) + связь |гэпа|/объёма 25д (≤ −0.14) + утренняя звезда (SPBFUT, лонг)",
    "swing_brsk20_ge31_hv09_piercing_long": "Связь знака тела и диапазона 20д (brsk ≥ +0.31) + просвет в облаках ≥0.90× (TQBR, лонг)",
    "swing_trmz20_ge85_cc90_hv10_ib_grn_long": "Импульс True Range 20д (MAD-z ≥ +0.85) + сжатие CLV (5/20 ≤ 0.90) + зелёный IB ≥1.00× (TQBR, лонг)",
    "swing_hiqrs25_le85_cc90_dry85_maru_red_short": "Хвостатые диапазоны 25д (IQR/σ ≤ 0.85) + сжатие CLV (5/20 ≤ 0.90) + сухой красный марубозу ≤0.85× (TQBR, шорт)",
    "swing_baac2_15_ge21_dry85_hi5_fail_short": "Кластеризация амплитуд тел lag-2 15д (≥ +0.21) + сухой ложный пробой 5д макс. ≤0.85× (TQBR, шорт)",
    "swing_cgc15_ge38_gc85_dry85_out_red_short": "Продолжение дня в гэп 15д (corr ≥ +0.38) + сжатие гэпов (5/20 ≤ 0.85) + сухой красный внешний бар ≤0.85× (TQBR, шорт)",
    "swing_ubs20_le12_rc90_dry85_ib_red_short": "Слабая доля бычьих тел 20д (ubs ≤ 0.12) + сжатие диапазона (5/20 ≤ 0.90) + сухой красный IB ≤0.85× (TQBR, шорт)",
    "swing_vwclv25_le43_bf90_evstar_short": "Низкая связь отклонения от VWAP5 и CLV 25д (corr ≤ +0.43) + сжатие тел (5/20 ≤ 0.90) + вечерняя звезда (TQBR, шорт)",
    "swing_udvr12_ge33_gc85_nr7_grn_crypto_long": "Преобладание бычьего объёма 12д (log U/D ≥ +0.33) + сжатие гэпов (5/20 ≤ 0.85) + зелёный NR7 (крипто 24/7, лонг)",
    "swing_oi_lsp60_m150_uwsk15_ge69_bull_eng_long": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≤ −1.50, t−1) + асимметрия верхних теней 15д (≥ +0.69) + бычье поглощение (SPBFUT, лонг)",
    "swing_oi_rl60_m100_brsk25_lem05_nr7_red_short": "Низкий лонг физлиц MOEX FUTOI (Z₆₀ retail_long_pct ≤ −1.00, t−1) + медвежий brsk 25д (≤ −0.05) + красный NR7 (SPBFUT, шорт)",
    "swing_oi_lsp60_p100_rmadz20_lem73_doji30_r5p_short": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≥ +1.00, t−1) + сжатие диапазона MAD-z 20д (≤ −0.73) + доджи после 5д роста (SPBFUT, шорт)",
    "swing_pyzr15_ge102_rc90_dry85_bull_harami_long": "Паркинсон/Янг-Жанг 15д (pyzr ≥ 1.02) + сжатие диапазона (5/20 ≤ 0.90) + сухое бычье харами ≤0.85× (TQBR, лонг)",
    "swing_trcv25_le36_cc90_dry85_bull_harami_long": "Низкая вариация True Range 25д (CV ≤ 0.36) + сжатие CLV (5/20 ≤ 0.90) + сухое бычье харами ≤0.85× (TQBR, лонг)",
    "swing_ulwc20_lem36_cc90_hv09_mstar_long": "Направленное отторжение теней 20д (corr UW/LW ≤ −0.36) + сжатие CLV (5/20 ≤ 0.90) + утренняя звезда ≥0.90× (TQBR, лонг)",
    "swing_crac2_20_lem21_rc90_dry85_maru_red_short": "Чередование ΔC/TR lag-2 20д (crac₂ ≤ −0.21) + сжатие диапазона (5/20 ≤ 0.90) + сухой красный марубозу ≤0.85× (TQBR, шорт)",
    "swing_hla2_15_ge15_hv09_nr7_red_short": "Персистентность середины диапазона lag-2 15д (hla₂ ≥ +0.15) + красный NR7 ≥0.90× (TQBR, шорт)",
    "swing_ulwc20_lem29_bf90_dry85_shoot_short": "Направленное отторжение теней 20д (corr UW/LW ≤ −0.29) + сжатие тел (5/20 ≤ 0.90) + сухая падающая звезда ≤0.85× (TQBR, шорт)",
    "swing_trcv20_le34_dry85_hang_man_short": "Низкая вариация True Range 20д (CV ≤ 0.34) + сухой повешенный ≤0.85× (TQBR, шорт)",
    "swing_vbl1_15_lem14_bf90_dry85_brk5_red_short": "Обратная реакция объёма на тело t−1 15д (vbl₁ ≤ −0.14) + сжатие тел (5/20 ≤ 0.90) + сухой красный пробой 5д мин. ≤0.85× (TQBR, шорт)",
    "swing_bkurt15_gem77_dry85_hi10_fail_short": "Тяжёлые хвосты тел 15д (excess kurtosis ≥ −0.77) + сухой ложный пробой 10д макс. ≤0.85× (TQBR, шорт)",
    "swing_ubs20_le12_rc90_doji30_r5p_short": "Слабая доля бычьих тел 20д (ubs ≤ 0.12) + сжатие диапазона (5/20 ≤ 0.90) + доджи после 5д роста (TQBR, шорт)",
    "swing_pyzr15_le88_cc90_dry85_2grn_red_short": "Доминирование ночных гэпов 15д (pyzr ≤ 0.88) + сжатие CLV (5/20 ≤ 0.90) + сухой разворот 2 зел.→красная ≤0.85× (TQBR, шорт)",
    "swing_trcv20_le40_dry95_bull_harami_crypto_long": "Низкая вариация диапазона True Range 20д (CV ≤ 0.40) + тихое бычье харами ≤0.95× (крипто 24/7, лонг)",
    "swing_oi_rl60_p075_ulwc20_lem18_hang_man_short": "Перекос физлиц в лонг MOEX FUTOI (Z₆₀ retail_long_pct ≥ +0.75, t−1) + отторжение теней 20д (corr UW/LW ≤ −0.18) + повешенный (SPBFUT, шорт)",
    "swing_oi_jn60_m075_wis15_ge33_brk5_grn_long": "Шорт юрлиц MOEX FUTOI (Z₆₀ jur_net ≤ −0.75, t−1) + разброс баланса теней 15д (wis ≥ 0.33) + зелёный пробой 5д макс. (SPBFUT, лонг)",
    "swing_rvl1_20_ge21_gc85_dry85_ib_grn_long": "Корреляция доходности тела с объёмом t−1 20д (rvl₁ ≥ +0.21) + сжатие гэпов (5/20 ≤ 0.85) + сухой зелёный IB ≤0.85× (TQBR, лонг)",
    "swing_gbrs20_le37_cc90_hv09_hammer_long": "Низкий разброс гэп/тело 20д (gbrs ≤ 0.37) + сжатие CLV (5/20 ≤ 0.90) + молот после 3д снижения ≥0.90× (TQBR, лонг)",
    "swing_rvl1_25_ge18_hv09_mstar_long": "Корреляция доходности тела с объёмом t−1 25д (rvl₁ ≥ +0.18) + утренняя звезда ≥0.90× без сжатия (TQBR, лонг)",
    "swing_vbl1_15_lem03_cc90_hv09_bear_harami_short": "Обратная реакция объёма на тело t−1 15д (vbl₁ ≤ −0.03) + сжатие CLV (5/20 ≤ 0.90) + медвежье харами ≥0.90× (TQBR, шорт)",
    "swing_bkurt20_gem81_cc90_hv09_hang_man_short": "Тяжёлые хвосты тел 20д (excess kurtosis ≥ −0.81) + сжатие CLV (5/20 ≤ 0.90) + повешенный ≥0.90× (TQBR, шорт)",
    "swing_crac2_25_ge17_gc85_hv09_dc_short": "Инерция ΔC/TR lag-2 25д (crac₂ ≥ +0.17) + сжатие гэпов (5/20 ≤ 0.85) + завеса из тёмных облаков ≥0.90× (TQBR, шорт)",
    "swing_rvl1_25_lem26_hv09_ib_red_short": "Обратная корреляция доходности тела с объёмом t−1 25д (rvl₁ ≤ −0.26) + красный IB ≥0.90× без сжатия (TQBR, шорт)",
    "swing_hlsl15_le40_rc90_bear_harami_short": "Низкая асимметрия log(H/L) 15д (hlsl ≤ +0.40) + сжатие диапазона (5/20 ≤ 0.90) + медвежье харами (TQBR, шорт)",
    "swing_gbrs25_le40_rc90_hv09_shoot_short": "Низкий разброс гэп/тело 25д (gbrs ≤ 0.40) + сжатие диапазона (5/20 ≤ 0.90) + падающая звезда ≥0.90× (TQBR, шорт)",
    "swing_vbl1_12_ge36_cc90_dry90_doji30_r5p_crypto_short": "Сильная реакция объёма на тело t−1 12д (vbl₁ ≥ +0.36) + сжатие CLV (5/20 ≤ 0.90) + тихий доджи после 5д роста ≤0.90× (крипто 24/7, шорт)",
    "swing_be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short": "Низкая энтропия тел 15д (be4b ≤ 0.84) + сжатие диапазона (5/20 ≤ 0.90) + тихий доджи после 5д роста ≤0.90× (крипто 24/7, шорт)",
    "swing_oi_jn60_m075_gbrs20_ge71_doji30_r5p_short": "Шорт юрлиц MOEX FUTOI (Z₆₀ jur_net ≤ −0.75, t−1) + разброс гэп/тело 20д (gbrs ≥ 0.71) + доджи после 5д роста (SPBFUT, шорт)",
    "swing_oi_lsp60_m150_udwd15_lem07_nr7_grn_long": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≤ −1.50, t−1) + нижние тени 15д (udwd ≤ −0.07) + зелёный NR7 (SPBFUT, лонг)",
    "swing_gabsa1_25_lem20_gc85_dry85_out_grn_long": "Чередование амплитуды гэпов 25д (gabsa₁ ≤ −0.20) + сжатие гэпов (5/20 ≤ 0.85) + сухой зелёный внешний бар ≤0.85× (TQBR, лонг)",
    "swing_pe3_25_le83_rc90_dry85_bull_harami_long": "Низкая перестановочная энтропия 25д (PE₃ ≤ 0.83) + сжатие диапазона (5/20 ≤ 0.90) + сухое бычье харами ≤0.85× (TQBR, лонг)",
    "swing_wasc_25_lem21_rc90_dry85_lo5_fail_grn_long": "Выкуп нижних теней на объёме 25д (wasc ≤ −0.21) + сжатие диапазона (5/20 ≤ 0.90) + сухой ложный пробой 5д мин. ≤0.85× (TQBR, лонг)",
    "swing_be4b_25_ge98_hv09_nr7_red_short": "Максимальная энтропия тел 25д (be4b ≥ 0.98) + красный NR7 ≥0.90× без сжатия (TQBR, шорт)",
    "swing_lvsk_25_lem18_bf90_dry85_bear_eng_short": "Отрицательная асимметрия log-объёма 25д (lvsk ≤ −0.18) + сжатие тел (5/20 ≤ 0.90) + сухое медвежье поглощение ≤0.85× (TQBR, шорт)",
    "swing_amiha1_20_lem25_cc90_ib_red_short": "Чередование неликвидности Амихуда 20д (amiha₁ ≤ −0.25) + сжатие CLV (5/20 ≤ 0.90) + красный IB (TQBR, шорт)",
    "swing_be4b_20_ge97_gc85_hang_man_short": "Высокая энтропия тел 20д (be4b ≥ 0.97) + сжатие гэпов (5/20 ≤ 0.85) + повешенный после 5д роста (TQBR, шорт)",
    "swing_dp5vc_25_ge34_cc90_evstar_short": "Объём у 5д максимумов 25д (dp5vc ≥ +0.34) + сжатие CLV (5/20 ≤ 0.90) + вечерняя звезда (TQBR, шорт)",
    "swing_pe3_25_le83_bf90_dry85_bear_harami_short": "Низкая перестановочная энтропия 25д (PE₃ ≤ 0.83) + сжатие тел (5/20 ≤ 0.90) + сухое медвежье харами ≤0.85× (TQBR, шорт)",
    "swing_oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short": "Лонг юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +0.75, t−1) + персистентность Амихуда 20д (amiha₁ ≥ +0.12) + доджи после 5д роста (SPBFUT, шорт)",
    "swing_oi_rl60_m125_gabsa1_20_lem14_doji30_r5p_short": "Перекос физлиц в шорт MOEX FUTOI (Z₆₀ retail_long_pct ≤ −1.25, t−1) + чередование гэпов 20д (gabsa₁ ≤ −0.14) + доджи после 5д роста (SPBFUT, шорт)",
    "swing_oi_rl60_m125_amiha1_20_gem01_nr7_red_short": "Перекос физлиц в шорт MOEX FUTOI (Z₆₀ retail_long_pct ≤ −1.25, t−1) + устойчивость Амихуда 20д (amiha₁ ≥ −0.01) + красный NR7 (SPBFUT, шорт)",
    "swing_amsk_12_le29_bc90_dry80_sweep10_grn_long": "Ровная ликвидность Амихуда 12д (amsk ≤ +0.29) + сжатие тел (5/20 ≤ 0.90) + сухой зелёный выкуп 10д мин. ≤0.80× (TQBR, лонг)",
    "swing_gabsa1_25_lem18_bc90_dry80_brk5_grn_long": "Чередование амплитуды гэпов 25д (gabsa₁ ≤ −0.18) + сжатие тел (5/20 ≤ 0.90) + сухой зелёный пробой 5д макс. ≤0.80× (TQBR, лонг)",
    "swing_clvrac1_20_lem27_cc90_dry80_piercing_long": "Ранговое чередование CLV 20д (clvrac₁ ≤ −0.27) + сжатие CLV (5/20 ≤ 0.90) + сухой просвет в облаках ≤0.80× (TQBR, лонг)",
    "swing_bvl2_25_ge21_rc90_dry85_hang_man_short": "Лаг-2 импульс объёма 25д (bvl₂ ≥ +0.21) + сжатие диапазона (5/20 ≤ 0.90) + сухой повешенный ≤0.85× (TQBR, шорт)",
    "swing_amsk_20_ge118_gc85_dry85_bear_harami_short": "Эпизодическая неликвидность Амихуда 20д (amsk ≥ +1.18) + сжатие гэпов (5/20 ≤ 0.85) + сухое медвежье харами ≤0.85× (TQBR, шорт)",
    "swing_gbrs_20_ge84_bf90_dry85_shoot_short": "Разброс отношения гэп/тело 20д (gbrs ≥ 0.84) + сжатие тел (5/20 ≤ 0.90) + сухая падающая звезда ≤0.85× (TQBR, шорт)",
    "swing_wasc_15_ge19_rc90_nr4_grn_crypto_long": "Рост верхних теней на объёме 15д (wasc ≥ +0.19) + сжатие диапазона (5/20 ≤ 0.90) + зелёный NR4 (крипто 24/7, лонг)",
    "swing_wasc_30_ge12_dry105_out_grn_crypto_long": "Рост верхних теней на объёме 30д (wasc ≥ +0.12) + тихий зелёный внешний бар ≤1.05× (крипто 24/7, лонг)",
    "swing_wrac1_10_ge20_dry105_hang_man_crypto_short": "Персистентность асимметрии теней 10д (wrac₁ ≥ +0.20) + тихий повешенный ≤1.05× (крипто 24/7, шорт)",
    "swing_oi_jn60_p125_lvac2_15_lem07_nr4_grn_long": "Лонг юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +1.25, t−1) + чередование log-объёма 15д (lvac₂ ≤ −0.07) + зелёный NR4 (SPBFUT, лонг)",
    "swing_oi_rl60_m125_clvrac1_25_ge08_twzr_bot_long": "Перекос физлиц в шорт MOEX FUTOI (Z₆₀ retail_long_pct ≤ −1.25, t−1) + ранговая инерция CLV 25д (clvrac₁ ≥ +0.08) + пинцет-дно (SPBFUT, лонг)",
    "swing_oi_jn60_m075_rtr_15_le60_out_grn_long": "Шорт юрлиц MOEX FUTOI (Z₆₀ jur_net ≤ −0.75, t−1) + плавный диапазон 15д (rtr ≤ 0.60) + зелёный внешний бар (SPBFUT, лонг)",
    "swing_oi_jn60_p075_lvac2_20_ge28_hang_man_short": "Лонг юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +0.75, t−1) + устойчивость log-объёма 20д (lvac₂ ≥ +0.28) + повешенный (SPBFUT, шорт)",
    "swing_oi_lsp60_m100_amiha1_20_ge07_shoot_short": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≤ −1.00, t−1) + персистентность Амихуда 20д (amiha₁ ≥ +0.07) + падающая звезда (SPBFUT, шорт)",
    "swing_vrl2_15_ge20_bc90_hv09_maru_grn_long": "Лаг-2 отклик объёма на |тело| 15д (vrl₂ ≥ +0.20) + сжатие тел (5/20 ≤ 0.90) + зелёный марубозу ≥0.90× (TQBR, лонг)",
    "swing_clvrac1_12_lem38_bc90_hv10_nr4_grn_long": "Ранговое чередование CLV 12д (clvrac₁ ≤ −0.38) + сжатие тел (5/20 ≤ 0.90) + зелёный NR4 ≥1.00× (TQBR, лонг)",
    "swing_vtsk_25_ge60_cc90_hv09_shoot_short": "Асимметрия всплесков log-объёма 25д (vtsk ≥ +0.60) + сжатие CLV (5/20 ≤ 0.90) + падающая звезда ≥0.90× (TQBR, шорт)",
    "swing_crl1_15_lem35_gc85_dry85_hang_man_short": "Обратная связь CLV(t−1)→диапазон 15д (crl₁ ≤ −0.35) + сжатие гэпов (5/20 ≤ 0.85) + сухой повешенный ≤0.85× (TQBR, шорт)",
    "swing_rdsk_12_ge82_gc85_hv10_bear_harami_short": "Резкие расширения диапазона 12д (rdsk ≥ +0.82) + сжатие гэпов (5/20 ≤ 0.85) + медвежье харами ≥1.00× (TQBR, шорт)",
    "swing_wdac2_20_ge11_gc85_dry80_evstar_short": "Лаг-2 персистентность теней 20д (wdac₂ ≥ +0.11) + сжатие гэпов (5/20 ≤ 0.85) + сухая вечерняя звезда ≤0.80× (TQBR, шорт)",
    "swing_bakurt_25_gem64_bc90_hv09_hi5_fail_short": "Хвосты заполнения тел 25д (bakurt ≥ −0.64) + сжатие тел (5/20 ≤ 0.90) + ложный пробой 5д макс. ≥0.90× (TQBR, шорт)",
    "swing_bvl2_12_ge28_cc90_hv09_nr4_red_short": "Лаг-2 импульс объёма 12д (bvl₂ ≥ +0.28) + сжатие CLV (5/20 ≤ 0.90) + красный NR4 ≥0.90× (TQBR, шорт)",
    "swing_gabsa1_25_ge13_dry90_bear_eng_short": "Кластеризация амплитуды гэпов 25д (gabsa₁ ≥ +0.13) + сухое медвежье поглощение ≤0.90× (TQBR, шорт)",
    "swing_wasc_25_ge12_hv09_nr4_grn_crypto_long": "Рост верхних теней на объёме 25д (wasc ≥ +0.12) + зелёный NR4 ≥0.90× (крипто 24/7, лонг)",
    "swing_lvac2_30_ge30_hv10_maru_grn_crypto_long": "Устойчивость цикла log-объёма 30д (lvac₂ ≥ +0.30) + зелёный марубозу ≥1.00× (крипто 24/7, лонг)",
    "swing_clvrac1_10_lem41_dry90_shoot_crypto_short": "Ранговое чередование CLV 10д (clvrac₁ ≤ −0.41) + тихая падающая звезда ≤0.90× (крипто 24/7, шорт)",
    "swing_vtsk_15_lem26_hv09_nr4_red_crypto_short": "Затухание всплесков log-объёма 15д (vtsk ≤ −0.26) + красный NR4 ≥0.90× (крипто 24/7, шорт)",
    "swing_oi_jn60_p100_wrac1_20_lem13_hammer_long": "Лонг юрлиц MOEX FUTOI (Z₆₀ jur_net ≥ +1.00, t−1) + чередование теней 20д (wrac₁ ≤ −0.13) + молот (SPBFUT, лонг)",
    "swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long": "Перекос физлиц в шорт MOEX FUTOI (Z₆₀ retail_long_pct ≤ −1.50, t−1) + CLV→диапазон 20д (crl₁ ≤ −0.12) + зелёный пробой 5д макс. (SPBFUT, лонг)",
    "swing_oi_jn60_m100_amsk_15_ge110_ib_red_short": "Шорт юрлиц MOEX FUTOI (Z₆₀ jur_net ≤ −1.00, t−1) + всплески неликвидности 15д (amsk ≥ +1.10) + красный внутренний бар (SPBFUT, шорт)",
    "swing_dvkrt_25_lem79_hv10_out_grn_long": "Ровный эксцесс Δlog-объёма 25д (dvkrt ≤ −0.79) + зелёный внешний бар ≥1.00× (TQBR, лонг)",
    "swing_drdvl1_25_ge06_gc85_dry80_twzr_bot_long": "Отклик Δобъёма на Δдиапазон 25д (drdvl₁ ≥ +0.06) + сжатие гэпов (5/20 ≤ 0.85) + сухое пинцет-дно ≤0.80× (TQBR, лонг)",
    "swing_bfsk_12_lem19_rc90_hv10_bull_harami_long": "Левый скос заполнения тел 12д (bfsk ≤ −0.19) + сжатие диапазона (5/20 ≤ 0.90) + бычье харами ≥1.00× (TQBR, лонг)",
    "swing_bftsl_25_lem16_gc85_hv10_mstar_long": "Сужение тел 25д (bftsl ≤ −0.16) + сжатие гэпов (5/20 ≤ 0.85) + утренняя звезда ≥1.00× (TQBR, лонг)",
    "swing_dvkrt_25_ge172_gc85_dry85_nr7_red_short": "Импульсный эксцесс Δlog-объёма 25д (dvkrt ≥ +1.72) + сжатие гэпов (5/20 ≤ 0.85) + сухой красный NR7 ≤0.85× (TQBR, шорт)",
    "swing_bftsl_20_ge11_gc85_hv09_hang_man_short": "Рост заполнения тел 20д (bftsl ≥ +0.11) + сжатие гэпов (5/20 ≤ 0.85) + повешенный ≥0.90× (TQBR, шорт)",
    "swing_arpos_12_le33_gc85_dry85_shoot_short": "Низкий отскок Абди–Ранальдо 12д (arpos ≤ 0.334) + сжатие гэпов (5/20 ≤ 0.85) + сухая падающая звезда ≤0.85× (TQBR, шорт)",
    "swing_vfr_12_ge75_rc90_hv09_bear_harami_short": "Пилообразный разворот объёма 12д (vfr ≥ 0.75) + сжатие диапазона (5/20 ≤ 0.90) + медвежье харами ≥0.90× (TQBR, шорт)",
    "swing_cssk_15_ge148_cc90_dry80_brk5_red_short": "Всплески спреда Корвина–Шульца 15д (cssk ≥ +1.48) + сжатие CLV (5/20 ≤ 0.90) + сухой красный пробой 5д мин. ≤0.80× (TQBR, шорт)",
    "swing_lwuul1_25_lem19_cc90_nr7_grn_crypto_long": "Поглощение нижних теней 25д (lwuw₁ ≤ −0.19) + сжатие CLV (5/20 ≤ 0.90) + зелёный NR7 (крипто 24/7, лонг)",
    "swing_midvr2_10_le64_dry80_nr4_grn_crypto_long": "Сжатая пила середины диапазона 10д (midvr₂ ≤ 0.64) + тихий зелёный NR4 ≤0.80× (крипто 24/7, лонг)",
    "swing_bftsl_25_ge17_dry90_ib_grn_crypto_long": "Рост заполнения тел 25д (bftsl ≥ +0.17) + тихий зелёный внутренний бар ≤0.90× (крипто 24/7, лонг)",
    "swing_wasc_20_ge14_dry90_bull_eng_crypto_long": "Рост верхних теней на объёме 20д (wasc ≥ +0.14) + тихое бычье поглощение ≤0.90× (крипто 24/7, лонг)",
    "swing_drdvl1_10_lem42_cc90_hv10_bear_eng_crypto_short": "Обратный отклик Δобъёма на Δдиапазон 10д (drdvl₁ ≤ −0.42) + сжатие CLV (5/20 ≤ 0.90) + медвежье поглощение ≥1.00× (крипто 24/7, шорт)",
    "swing_drdvl1_25_lem21_bc90_hv09_hang_man_crypto_short": "Обратный отклик Δобъёма на Δдиапазон 25д (drdvl₁ ≤ −0.21) + сжатие тел (5/20 ≤ 0.90) + повешенный ≥0.90× (крипто 24/7, шорт)",
    "swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≤ −1.25, t−1) + отклик Δдиапазона на Δобъём 20д (dvdrl₁ ≥ −0.08) + доджи после 5д снижения (SPBFUT, лонг)",
    "swing_inphl_25_le40_hv10_bull_eng_long": "Закрытия вне пред. диапазона 25д (inphl ≤ 0.40) + бычье поглощение ≥1.00× (TQBR, лонг)",
    "swing_cstsl_20_lem23_rc90_dry80_out_grn_long": "Сужение спреда Корвина–Шульца 20д (cstsl ≤ −0.23) × rc90 + тихий зелёный внешний бар ≤0.80× (TQBR, лонг)",
    "swing_clvkrt_12_gem62_hv10_twzr_bot_long": "Эксцесс CLV 12д (clvkrt ≥ −0.62) + пинцет-дно ≥1.00× (TQBR, лонг)",
    "swing_clvtsl_12_ge44_gc85_hv10_nr7_grn_long": "Рост наклона CLV 12д (clvtsl ≥ +0.44) × gc85 + зелёный NR7 ≥1.00× (TQBR, лонг)",
    "swing_csac1_20_ge11_cc90_hv10_twzr_top_short": "Персистентность спреда Корвина–Шульца 20д (csac₁ ≥ +0.11) × cc90 + пинцет-вершина ≥1.00× (TQBR, шорт)",
    "swing_vqtail_25_ge207_rc90_hv09_hang_man_short": "Тяжёлые хвосты лог-объёма 25д (vqtail ≥ 2.07) × rc90 + повешенный ≥0.90× (TQBR, шорт)",
    "swing_dvasy_20_lem31_hv09_shoot_short": "Асимметрия отклика объёма 20д (dvasy ≤ −0.31) + падающая звезда ≥0.90× (TQBR, шорт)",
    "swing_inphl_15_ge60_bc90_hv09_dc_short": "Закрытия внутри пред. бара 15д (inphl ≥ 0.60) × bc90 + завеса из тёмных облаков ≥0.90× (TQBR, шорт)",
    "swing_cstsl_12_ge21_gc85_hv10_evstar_short": "Расширение спреда Корвина–Шульца 12д (cstsl ≥ +0.21) × gc85 + вечерняя звезда ≥1.00× (TQBR, шорт)",
    "swing_cpe3_12_ge975_cc90_dry85_nr7_red_short": "Энтропия перестановок CLV 12д (cpe₃ ≥ 0.975) × cc90 + тихий красный NR7 ≤0.85× (TQBR, шорт)",
    "swing_bdvt_20_ge70_bc90_dry80_sweep10_red_short": "Согласованность тела и Δобъёма 20д (bdvt ≥ 0.70) × bc90 + тихий ложный вынос 10д макс. ≤0.80× (TQBR, шорт)",
    "swing_crl1_12_ge20_dry80_bear_harami_short": "Связь CLV(t−1)→диапазон(t) 12д (crl₁ ≥ +0.20) + тихое медвежье харами ≤0.80× (TQBR, шорт)",
    "swing_hlbfl1_15_lem35_hv09_bull_eng_crypto_long": "Обратный отклик тела на диапазон 15д (hlbfl₁ ≤ −0.35) + бычье поглощение ≥0.90× (крипто 24/7, лонг)",
    "swing_dvasy_25_ge24_rc90_dry105_doji30_r5n_crypto_long": "Рост объёма после красных дней 25д (dvasy ≥ +0.24) × rc90 + доджи после 5д падения ≤1.05× (крипто 24/7, лонг)",
    "swing_arac1_30_ge16_dry105_hammer_crypto_long": "Автокорреляция отскока Абди–Ранальдо 30д (arbac₁ ≥ +0.16) + молот ≤1.05× (крипто 24/7, лонг)",
    "swing_clvtsl_30_lem03_hv10_nr4_grn_crypto_long": "Отрицательный наклон CLV 30д (clvtsl ≤ −0.026) + зелёный NR4 ≥1.00× (крипто 24/7, лонг)",
    "swing_bpe3_10_le74_dry90_brk5_red_crypto_short": "Низкая энтропия перестановок доли тела 10д (bpe₃ ≤ 0.74) + тихий красный пробой 5д мин. ≤0.90× (крипто 24/7, шорт)",
    "swing_uwlwl1_30_lem23_hv09_nr4_red_crypto_short": "Обратная связь верхней→нижней тени 30д (uwlwl₁ ≤ −0.23) + красный NR4 ≥0.90× (крипто 24/7, шорт)",
    "swing_oi_rl60_m075_bdvt_25_le40_nr4_red_short": "Низкая доля лонгов физлиц MOEX FUTOI (Z₆₀ rl ≤ −0.75, t−1) + рассогласование тела и Δобъёма 25д (bdvt ≤ 0.40) + красный NR4 (SPBFUT, шорт)",
    "swing_lv_se1_15_le121_bc90_dry80_mstar_long": "Низкая выборочная энтропия объёма 15д (SampEn₁ ≤ 1.21) × bc90 + тихая утренняя звезда ≤0.80× (TQBR, лонг)",
    "swing_uw_clv_l1_15_lem20_cc90_dry80_twzr_bot_long": "Обратный отклик CLV(t) на верхнюю тень(t−1) 15д (r ≤ −0.20) × cc90 + тихое пинцет-дно ≤0.80× (TQBR, лонг)",
    "swing_lw_clv_l1_12_lem36_rc90_dry85_ib_grn_long": "Обратный отклик CLV(t) на нижнюю тень(t−1) 12д (r ≤ −0.36) × rc90 + тихий зелёный IB ≤0.85× (TQBR, лонг)",
    "swing_cs_spen_25_le79_cc90_dry85_sweep10_grn_long": "Низкая спектральная энтропия спреда Корвина–Шульца 25д (H ≤ 0.79) × cc90 + тихий выкуп 10д мин. ≤0.85× (TQBR, лонг)",
    "swing_uwpe3_12_le76_bc90_hv09_nr4_red_short": "Низкая энтропия перестановок верхней тени 12д (uwpe₃ ≤ 0.76) × bc90 + красный NR4 ≥0.90× (TQBR, шорт)",
    "swing_cs_clvl1_25_lem21_bc90_dry80_hang_man_short": "Обратный отклик CLV(t) на спред Корвина–Шульца(t−1) 25д (r ≤ −0.21) × bc90 + тихий повешенный ≤0.80× (TQBR, шорт)",
    "swing_cs_dvl1_25_lem23_rc90_dry80_doji30_r5p_short": "Обратный отклик Δобъёма(t) на спред Корвина–Шульца(t−1) 25д (r ≤ −0.23) × rc90 + тихий доджи после 5д роста ≤0.80× (TQBR, шорт)",
    "swing_cs_spen_25_ge91_dry85_bear_harami_short": "Высокая спектральная энтропия спреда Корвина–Шульца 25д (H ≥ 0.91) + тихое медвежье харами ≤0.85× (TQBR, шорт)",
    "swing_bf_tp_12_le50_dry80_dc_short": "Низкая частота разворотов доли тела 12д (bf_tp ≤ 0.50) + тихая завеса из тёмных облаков ≤0.80× (TQBR, шорт)",
    "swing_uw_tp_15_ge77_bc90_hv09_hammer_crypto_long": "Высокая частота разворотов верхней тени 15д (uw_tp ≥ 0.77) × bc90 + молот ≥0.90× (крипто 24/7, лонг)",
    "swing_jac_sk_15_ge64_dry105_brk5_grn_crypto_long": "Правая асимметрия перекрытий Жаккара 15д (jac_sk ≥ +0.64) + зелёный пробой 5д макс. ≤1.05× (крипто 24/7, лонг)",
    "swing_roc_spen_10_ge91_dry105_doji30_r5n_crypto_long": "Высокая спектральная энтропия доходности 10д (H ≥ 0.91) + доджи после 5д падения ≤1.05× (крипто 24/7, лонг)",
    "swing_lr_ac3_15_lem19_bc90_hv09_shoot_crypto_short": "Отрицательная лаг-3 автокорреляция диапазона 15д (lr_ac₃ ≤ −0.19) × bc90 + падающая звезда ≥0.90× (крипто 24/7, шорт)",
    "swing_oi_lsp60_p125_clv_ac3_25_lem093_hang_man_short": "Расхождение MOEX FUTOI (Z₆₀ rl−jn ≥ +1.25, t−1) + отрицательная лаг-3 автокорр. CLV 25д (clv_ac₃ ≤ −0.093) + повешенный (SPBFUT, шорт)",
    "swing_ar_dvl1_15_ge34_gc85_hv10_nr4_grn_long": "AR-dVol лаг-1 ≥ +0.34 (15д) + сжатие гэпов + зелёный NR4 (TQBR, лонг)",
    "swing_clv_de_15_le78_cc90_dry85_bull_eng_long": "Энтропия дисперсии CLV ≤ 0.78 (15д) + сжатие CLV + тихое бычье поглощение (TQBR, лонг)",
    "swing_cs_gzk_25_le44_gc85_hv09_brk5_grn_long": "Индекс Гузика CS-спреда ≤ 0.44 (25д) + сжатие гэпов + зелёный пробой 5д (TQBR, лонг)",
    "swing_uw_clv_l1_12_lem15_bc90_dry80_mstar_long": "UW–CLV лаг-1 ≤ −0.15 (12д) + сжатие тел + тихая утренняя звезда (TQBR, лонг)",
    "swing_bf_tke_25_ge90_cc90_hv09_maru_grn_long": "Асимметрия TKEO тела ≥ +0.90 (25д) + сжатие CLV + зелёный марубозу (TQBR, лонг)",
    "swing_uw_dvl1_25_ge22_hv09_bear_harami_short": "UW–dVol лаг-1 ≥ +0.22 (25д) + медвежье харами на объёме (TQBR, шорт)",
    "swing_clv_se1_20_ge214_gc85_dry85_dc_short": "Выборочная энтропия CLV ≥ 2.14 (20д) + сжатие гэпов + тихая завеса (TQBR, шорт)",
    "swing_lw_ccm_20_lem135_bc90_dry80_doji30_r5p_short": "Мера Пуанкаре нижней тени ≤ −1.35 (20д) + сжатие тел + тихий доджи 5д+ (TQBR, шорт)",
    "swing_bf_sfl_12_ge80_cc90_dry80_hang_man_short": "Спектр. плоскостность Винера тела ≥ 0.80 (12д) + сжатие CLV + тихий повешенный (TQBR, шорт)",
    "swing_ar_se1_12_le62_cc90_dry80_nr7_red_short": "Выборочная энтропия AR ≤ 0.62 (12д) + сжатие CLV + тихий красный NR7 (TQBR, шорт)",
    "swing_lw_sle_25_le76_cc90_dry80_out_red_short": "Энтропия наклона нижней тени ≤ 0.76 (25д) + сжатие CLV + тихий красный внешний бар (TQBR, шорт)",
    "swing_cs_ben_12_le25_dry80_shoot_short": "Пузырьковая энтропия CS-спреда ≤ 0.25 (12д) + тихая падающая звезда (TQBR, шорт)",
    "swing_bf_de_20_ge96_hv09_twzr_top_short": "Энтропия дисперсии тела ≥ 0.96 (20д) + пинцет-вершина на объёме (TQBR, шорт)",
    "swing_lw_ccm_10_gem79_rc90_brk5_grn_crypto_long": "Мера Пуанкаре нижней тени ≥ −0.79 (10д) + сжатие диапазона + зелёный пробой 5д (крипто 24/7, лонг)",
    "swing_clv_se1_12_le00_out_grn_crypto_long": "Выборочная энтропия CLV ≤ 0.00 (12д) + зелёный внешний бар (крипто 24/7, лонг)",
    "swing_bf_lz_25_le131_hv10_dc_crypto_short": "Сложность LZ76 тела ≤ 1.31 (25д) + тёмная завеса на объёме (крипто 24/7, шорт)",
    "swing_oi_rl60_m075_bf_de_15_ge91_sweep10_grn_long": "Пессимизм розницы MOEX FUTOI (Z₆₀ rl ≤ −0.75, t−1) + энтропия дисперсии тела ≥ 0.91 (15д) + выкуп 10д мин. (SPBFUT, лонг)",
    "swing_ar_cir_20_lem97_gc85_hv10_brk5_grn_long": "Необратимость Косты AR ≤ −0.97 (20д) + сжатие гэпов + зелёный пробой 5д (TQBR, лонг)",
    "swing_cs_hva_15_ge13_cc90_hv10_nr4_grn_long": "Асимметрия HVG CS-спреда ≥ +0.13 (15д) + сжатие CLV + зелёный NR4 (TQBR, лонг)",
    "swing_cs_hva_25_ge16_cc90_dry85_bull_harami_long": "Асимметрия HVG CS-спреда ≥ +0.16 (25д) + сжатие CLV + тихое бычье харами (TQBR, лонг)",
    "swing_ar_cir_25_lem66_gc85_dry80_bull_eng_long": "Необратимость Косты AR ≤ −0.66 (25д) + сжатие гэпов + тихое бычье поглощение (TQBR, лонг)",
    "swing_cs_ph_12_le68_gc85_dry80_out_grn_long": "Фазовая энтропия CS-спреда ≤ 0.68 (12д) + сжатие гэпов + тихий зелёный внешний бар (TQBR, лонг)",
    "swing_lw_att_20_ge43_gc85_hv10_nr7_grn_long": "Энтропия внимания нижней тени ≥ 0.43 (20д) + сжатие гэпов + зелёный NR7 (TQBR, лонг)",
    "swing_roc_de_25_le89_rc90_dry85_mstar_long": "Энтропия дисперсии доходности ≤ 0.89 (25д) + сжатие диапазона + тихая утренняя звезда (TQBR, лонг)",
    "swing_uw_hir_12_ge08_cc90_hv10_hang_man_short": "Необратимость HVG верхней тени ≥ +0.08 (12д) + сжатие CLV + повешенный (TQBR, шорт)",
    "swing_lr_ph_15_ge94_hv09_dc_short": "Фазовая энтропия log(H/L) ≥ 0.94 (15д) + тёмная завеса на объёме (TQBR, шорт)",
    "swing_ami_se1_12_le69_rc90_hv09_nr4_red_short": "Выборочная энтропия Amihud ≤ 0.69 (12д) + сжатие диапазона + красный NR4 (TQBR, шорт)",
    "swing_lw_lrl1_12_ge26_hv10_hammer_crypto_long": "LW–log(H/L) лаг-1 ≥ +0.26 (12д) + бычий молот на объёме (крипто 24/7, лонг)",
    "swing_cs_dco_30_le17_hv09_twzr_bot_crypto_long": "Вылет DC CS-спреда ≤ 0.17 (30д) + пинцет-дно на объёме (крипто 24/7, лонг)",
    "swing_lw_dvl1_30_ge19_hv10_bull_harami_crypto_long": "LW–ΔlogV лаг-1 ≥ +0.19 (30д) + бычье харами на объёме (крипто 24/7, лонг)",
    "swing_roc_hir_12_lem16_dry105_hang_man_crypto_short": "Необратимость HVG доходности ≤ −0.16 (12д) + повешенный (крипто 24/7, шорт)",
    "swing_oi_jn60_p075_clv_lam_20_le47_brk5_grn_long": "Лонг юрлиц MOEX FUTOI (Z₆₀ jn ≥ +0.75, t−1) + ламинарность RQA CLV ≤ 0.47 (20д) + пробой 5д (SPBFUT, лонг)",
    "swing_lw_bow_12_ge38_gc85_dry80_maru_grn_long": "Асимметрия Боули нижней тени ≥ +0.38 (12д) + сжатие гэпов + тихий зелёный марубозу (TQBR, лонг)",
    "swing_cs_mor_15_le56_bc90_hv09_brk5_grn_long": "Эксцесс Мурса CS-спреда ≤ 0.56 (15д) + сжатие тел + зелёный пробой 5д (TQBR, лонг)",
    "swing_cs_mor_12_le56_gc85_mstar_long": "Эксцесс Мурса CS-спреда ≤ 0.56 (12д) + сжатие гэпов + утренняя звезда (TQBR, лонг)",
    "swing_clv_ren_15_le14_cc90_dry85_lo5_fail_grn_long": "Энтропия диагоналей RQA CLV ≤ 0.14 (15д) + сжатие CLV + тихий ложный пробой 5д мин. (TQBR, лонг)",
    "swing_lw_ren_15_le14_rc90_hv09_twzr_bot_long": "Энтропия диагоналей RQA нижней тени ≤ 0.14 (15д) + сжатие диапазона + пинцет-дно (TQBR, лонг)",
    "swing_uw_div_20_le83_rc90_dry80_bull_harami_long": "Энтропия разнообразия верхней тени ≤ 0.83 (20д) + сжатие диапазона + тихое бычье харами (TQBR, лонг)",
    "swing_jac_mcr_12_le37_gc85_dry85_hang_man_short": "Пересечение медианы Жаккара ≤ 0.37 (12д) + сжатие гэпов + тихий повешенный (TQBR, шорт)",
    "swing_roc_div_25_le86_bc90_dry80_evstar_short": "Энтропия разнообразия доходности ≤ 0.86 (25д) + сжатие тел + тихая вечерняя звезда (TQBR, шорт)",
    "swing_uw_bow_15_ge47_dry85_nr7_red_short": "Асимметрия Боули верхней тени ≥ +0.47 (15д) + тихий красный NR7 (TQBR, шорт)",
    "swing_bf_div_25_ge97_hv10_nr4_red_short": "Энтропия разнообразия тела ≥ 0.97 (25д) + красный NR4 на объёме (TQBR, шорт)",
    "swing_lw_scr_10_le192_cc90_hv10_brk5_grn_crypto_long": "Спектральный крест нижней тени ≤ 1.92 (10д) + сжатие CLV + пробой 5д на объёме (крипто 24/7, лонг)",
    "swing_lw_div_30_le90_bc90_dry90_doji30_r5n_crypto_long": "Энтропия разнообразия нижней тени ≤ 0.90 (30д) + сжатие тел + доджи 5д падения (крипто 24/7, лонг)",
    "swing_clv_tt_12_le17_rc90_dry80_twzr_bot_crypto_long": "Время захвата RQA CLV ≤ 0.17 (12д) + сжатие диапазона + пинцет-дно (крипто 24/7, лонг)",
    "swing_uw_mcr_15_ge57_dry105_sweep10_red_crypto_short": "Пересечение медианы верхней тени ≥ 0.57 (15д) + красный вынос 10д макс. (крипто 24/7, шорт)",
    "swing_roc_inc_30_le81_dry105_bear_harami_crypto_short": "Энтропия приращений доходности ≤ 0.81 (30д) + медвежье харами (крипто 24/7, шорт)",
    "swing_clv_ren_10_ge33_dry105_hi5_fail_crypto_short": "Энтропия диагоналей RQA CLV ≥ 0.33 (10д) + ложный пробой 5д макс. (крипто 24/7, шорт)",
    "swing_oi_jn60_p075_clv_inc_15_le88_lo5_fail_grn_long": "Лонг юрлиц MOEX FUTOI (Z₆₀ jn ≥ +0.75, t−1) + энтропия приращений CLV ≤ 0.88 (15д) + возврат выше 5д мин. (SPBFUT, лонг)",
    "swing_cs_bim_15_le57_cc90_hv10_ib_grn_long": "Бимодальность спреда CS ≤ 0.57 (15д) + CLV-сжатие + зел. IB на объёме (TQBR, лонг)",
    "swing_lw_mddp_12_lem55_cc90_hv10_brk5_grn_long": "Позиция экстремумов нижней тени ≤ −0.55 (12д) + CLV-сжатие + пробой 5д (TQBR, лонг)",
    "swing_roc_chf_25_ge37_cc90_hv10_twzr_bot_long": "Корр. половин доходности ≥ +0.37 (25д) + CLV-сжатие + пинцет-дно (TQBR, лонг)",
    "swing_uw_qchi_25_ge26_hv10_nr4_grn_long": "Квантильная χ²-связь верхней тени ≥ 0.26 (25д) + зел. NR4 на объёме (TQBR, лонг)",
    "swing_wrat_dcor_12_ge57_hv10_mstar_long": "Дист. автокорр. баланса теней ≥ 0.57 (12д) + утренняя звезда (TQBR, лонг)",
    "swing_mw_dcor_12_ge53_hv10_piercing_long": "Дист. автокорр. мин. тени ≥ 0.53 (12д) + просвет в облаках (TQBR, лонг)",
    "swing_au_dcor_12_ge53_hv10_hang_man_short": "Дист. автокорр. асимметрии теней ≥ 0.53 (12д) + повешенный (TQBR, шорт)",
    "swing_uw_mddp_12_lem36_dry80_doji30_r5p_short": "Позиция экстремумов верхней тени ≤ −0.36 (12д) + тихий доджи 5д+ (TQBR, шорт)",
    "swing_roc_avr_25_le132_dry80_nr4_red_short": "Дисперсия Аллана доходности ≤ 1.32 (25д) + тихий кр. NR4 (TQBR, шорт)",
    "swing_lw_avr_10_ge170_hv10_doji30_r5n_crypto_long": "Коэф. Аллана нижней тени ≥ 1.70 (10д) + доджи 5д− на объёме (крипто, лонг)",
    "swing_dc_clvlr_25_ge41_rc90_dry95_bull_harami_crypto_long": "Дист. корр. CLV×размах ≥ 0.41 (25д) + сжатие + тихое быч. харами (крипто, лонг)",
    "swing_cs_bim_30_le60_hv09_shoot_crypto_short": "Бимодальность спреда CS ≤ 0.60 (30д) + падающая звезда (крипто, шорт)",
    "swing_dc_csbf_10_le38_hv10_hang_man_crypto_short": "Дист. корр. CS×тело ≤ 0.38 (10д) + повешенный на объёме (крипто, шорт)",
    "swing_lw_spku_10_ge304_cc90_brk5_red_crypto_short": "Спектр. эксцесс нижней тени ≥ 3.04 (10д) + CLV-сжатие + пробой 5д (крипто, шорт)",
    "swing_oi_rl60_p075_wrat_dcor_15_le36_shoot_short": "Толпа в лонге FUTOI (Z₆₀ rl ≥ +0.75) + дист. автокорр. теней ≤ 0.36 + падающая звезда (шорт)",
    "swing_bf_mood_12_ge56_bc90_hv10_doji30_r5n_long": "Моод-дисперсия тел (12д, ≥+0.56) × BC90 + HV10 + доджи 5д падения (лонг)",
    "swing_roc_tmmg_15_ge13_cc90_dry85_maru_grn_long": "Усечённый разрыв ROC (15д, ≥+0.13) × CC90 + тихий марубозу (лонг)",
    "swing_cs_petp_15_le27_gc85_hv10_ib_grn_long": "Позиция Петтитта диапазона (15д, ≤0.27) × GC85 + HV10 + зелёный IB (лонг)",
    "swing_roc_gdif_15_le32_rc90_dry85_twzr_bot_long": "Джини шагов свечи ROC (15д, ≤0.32) × RC90 + тихое пинцет-дно (лонг)",
    "swing_lwuw_dc2_12_le41_rc90_dry95_hang_man_crypto_short": "dCor лаг-2 теней (12д, ≤0.41) × RC90 + тихий повешенный, крипто (шорт)",
    "swing_bf_scr_20_ge410_dry90_shoot_crypto_short": "Спектр. гребень тел (20д, ≥4.10) + тихая падающая звезда, крипто (шорт)",
    "swing_clv_spku_15_ge270_rc90_hv09_doji30_r5n_crypto_long": "Спектр. эксцесс CLV (15д, ≥2.70) × RC90 + HV09 + доджи 5д падения, крипто (лонг)",
    "swing_oh_ks2_20_ge50_gc85_dry80_sweep10_grn_long": "KS-2 сдвиг позиции открытия (20д, ≥0.50) × GC85 + DRY80 + выкуп 10д мин. (лонг)",
    "swing_rasy_chx1_25_ge12_gc85_dry85_brk5_grn_long": "Чаттерджи-ξ лаг-1 асимметрии откр. (25д, ≥+0.12) × GC85 + DRY85 + пробой 5д (лонг)",
    "swing_lw_ks2_12_ge66_cc90_dry80_doji30_r5n_long": "KS-2 сдвиг нижней тени (12д, ≥0.66) × CC90 + DRY80 + доджи 5д падения (лонг)",
    "swing_bpr_hcos_30_lem31_cc90_dry105_nr4_red_crypto_short": "Косинус половин центра тела (30д, ≤−0.31) × CC90 + DRY105 + красный NR4, крипто (шорт)",
    "swing_bpr_hcos_25_lem33_bc90_nr7_grn_crypto_long": "Косинус половин центра тела (25д, ≤−0.33) × BC90 + зелёный NR7, крипто (лонг)",
    "swing_uw_spfx_15_ge74_dry90_maru_red_crypto_short": "Спектр. поток DFT верхней тени (15д, ≥0.74) + DRY90 + красный марубозу, крипто (шорт)",
    "swing_rsdr_iqrr_12_ge102_cc90_dry90_mstar_long": "Лог-отношение IQR Rogers–Satchell тела (12д, ≥+1.02) × CC90 + DRY90 + утренняя звезда (лонг)",
    "swing_rsdr_was1_20_le27_dry90_twzr_bot_long": "Вассерштейн-1 сдвиг Rogers–Satchell тела (20д, ≤0.27) + DRY90 + пинцет-дно (лонг)",
    "swing_wsq_lpg_12_ge196_gc85_dry85_brk5_grn_long": "Омнибус-тест Лепажа доминир. теней² (12д, ≥1.96) × GC85 + DRY85 + пробой 5д (лонг)",
    "swing_rasy_lskw_20_ge12_rc90_dry85_piercing_long": "L-асимметрия открытия (20д, ≥+0.12) × RC90 + DRY85 + просвет в облаках (лонг)",
    "swing_bf_spfx_12_le22_rc90_dry90_brk5_grn_long": "Спектр. поток DFT заполнения тела (12д, ≤0.22) × RC90 + DRY90 + пробой 5д (лонг)",
    "swing_shrt_kfd_10_le206_cc90_dry95_doji30_r5n_crypto_long": "Фрактальная размерность Каца нижн. тени/тела (10д, ≤2.06) × CC90 + DRY95 + доджи 5д снижения, крипто (лонг)",
    "swing_cs_kt2_12_lem25_cc90_brk5_grn_crypto_long": "Кендалл-τ лаг-2 спреда Корвина–Шульца (12д, ≤−0.25) × CC90 + пробой 5д, крипто (лонг)",
    "swing_ocmd_tkr_25_ge02_cc90_dry90_sweep10_red_short": "Эксцентриситет тела (10%-усеч. эксцесс, 25д, ≥+0.02) × CC90 + DRY90 + ложный вынос 10д (TQBR, шорт)",
    "swing_abdr_hfd4_12_le176_gc85_dry90_brk5_red_short": "Спред Abdi–Ranaldo (фрактальная разм. Хигучи k=4, 12д, ≤1.76) × GC85 + DRY90 + пробой 5д мин. (TQBR, шорт)",
    "swing_clmd_kel_12_lem41_gc85_dry90_sweep10_red_short": "Эксцентриситет закрытия (асимметрия Келли, 12д, ≤−0.41) × GC85 + DRY90 + ложный вынос 10д (TQBR, шорт)",
    "swing_wsq_lkrt_20_lem11_dry95_out_grn_crypto_long": "L-эксцесс доминир. теней² (20д, ≤−0.11) + DRY95 + зелёный внешний бар, крипто (лонг)",
    "swing_shrt_ktcv_12_ge90_out_red_short": "Кривизна Кендалла–Тейла нижн. тени/тела (12д, ≥+0.90) + красный внешний бар (TQBR, шорт)",
    "swing_clmd_lcv_12_le21_rc90_dry90_mstar_long": "L-CV Хоскинга эксцентриситета закрытия (12д, ≤0.21) × RC90 + DRY90 + утренняя звезда (TQBR, лонг)",
    "swing_shrt_d2rf_8_le25_dry105_out_red_crypto_short": "Шероховатость 2-й разн. нижн. тени/тела (8д, ≤+0.25) + DRY105 + красный внешний бар, крипто (шорт)",
    "swing_hlmx_d2rf_25_ge79_rc90_dry90_nr7_grn_long": "Шероховатость 2-й разн. асимметрии охвата верх/низ (25д, ≥+0.79) × RC90 + DRY90 + зелёный NR7 (TQBR, лонг)",
    "swing_oi_lsp60_p100_bpr_spcv_20_lem135_2grn_red_short": "FUTOI перекос физ./юр. (Z₆₀ ≥ +1.00, t−1) × скорость центроида центра тела (20д, ≤−0.135) + красная после 2 зел. (SPBFUT, шорт)",
    "swing_bpr_blsr_12_ge59_dry80_mstar_long": "Асимметрия разброса Бикеля–Лемана центра тела (12д, ≥+0.59) + DRY80 + утренняя звезда (TQBR, лонг)",
    "swing_swk_racd_12_ge64_dry85_doji30_r5p_crypto_short": "Разность ранговых AC₁−AC₃ асимметрии теней (12д, ≥+0.64) + DRY85 + доджи после 5д роста, крипто (шорт)",
    "swing_bf_racd_12_lem74_cc90_dry90_bear_eng_short": "Разность ранговых AC₁−AC₃ доли тела свечи (12д, ≤−0.74) × CC90 + DRY90 + медвежье поглощение (TQBR, шорт)",
    "swing_wker_tkrh_12_lem120_rc90_dry90_sweep10_grn_long": "Сдвиг 10%-усеч. эксцесса доли теней (12д, ≤−1.20) × RC90 + DRY90 + зелёный выкуп 10д мин. (TQBR, лонг)",
    "swing_ocmd_tskh_25_ge80_gc85_dry90_evstar_short": "Сдвиг 10%-усеч. асимметрии эксцентриситета тела (25д, ≥+0.80) × GC85 + DRY90 + вечерняя звезда (TQBR, шорт)",
    "swing_abdr_m3mh_20_lem380_dry85_maru_grn_long": "Сдвиг медианно-центр. 3-го момента спреда Abdi–Ranaldo (20д, ≤−3.80) + DRY85 + зелёный марубозу (TQBR, лонг)",
    "swing_clmd_qskh_20_lem50_cc90_dry85_brk5_grn_long": "Сдвиг квартильной асимметрии отклонения закрытия (20д, ≤−0.50) × CC90 + DRY85 + пробой 5д макс. (TQBR, лонг)",
    "swing_rsdr_qsks_12_lem60_dry95_maru_grn_crypto_long": "Сдвиг квантильной хвостатости RS/диапазон (12д, ≤−0.60) + DRY95 + зелёный марубозу, крипто (лонг)",
    "swing_clmd_qsks_20_ge44_dry90_ib_red_crypto_short": "Сдвиг квантильной хвостатости отклонения закрытия (20д, ≥+0.44) + DRY90 + красный внутр. бар, крипто (шорт)",
    "swing_owsp_qskh_20_ge60_bc90_dry80_nr7_grn_long": "Сдвиг квартильной асимметрии сжатия тела (20д, ≥+0.60) × BC90 + DRY80 + зелёный NR7 (TQBR, лонг)",
    "swing_hlmx_wskh_20_lem69_gc85_dry90_mstar_long": "Сдвиг 10%-винзор. асимметрии отношения теней/размаха (20д, ≤−0.69) × GC85 + DRY90 + утренняя звезда (TQBR, лонг)",
    "swing_bpr_idsk_24_lem78_dry90_hammer_crypto_long": "Сдвиг междёц. лог-асимметрии позиции тела (24д, ≤−0.78) + DRY90 + молот, крипто (лонг)",
    "swing_cs_mdah_12_lem198_bc90_dry90_bull_eng_long": "Сдвиг одностор. MAD-асимметрии спреда CS (12д, ≤−1.98) × BC90 + DRY90 + бычье поглощение (TQBR, лонг)",
    "swing_rsdr_lch4_24_ge170_bbex_dry95_nr4_red_crypto_short": "Сдвиг log-cosh² хвостатости RS/диапазон (24д, ≥+1.70) × расширение BBW + DRY95 + красный NR4, крипто (шорт)",
    "swing_abdr_sm1h_12_lem117_bbq45_dry90_bull_harami_crypto_long": "Сдвиг sqrt-полумомента спреда Abdi–Ranaldo (12д, ≤−1.17) × BBW≤Q45 + DRY90 + бычье харами, крипто (лонг)",
    "swing_shrt_hbah_25_ge1253_bb5ex_dry90_brk5_red_short": "Сдвиг Huber-асимметрии нижней тени/тела (25д, ≥+1.25) × BBW 5д + DRY90 + красный пробой 5д мин. (TQBR, шорт)",
    "swing_rsdr_wmad_20_lem1237_bbex_dry90_twzr_top_short": "Сдвиг винзор. semi-MAD асимметрии RS/диапазон (20д, ≤−1.24) × BBW 3д + DRY90 + вершина пинцет (TQBR, шорт)",
    "swing_brsk_iqah_25_ge1119_bb5fl_dry90_out_red_short": "Сдвиг semi-IQR асимметрии перекоса тела (25д, ≥+1.12) × плоский BBW 5д + DRY90 + красный внешний бар (TQBR, шорт)",
    "swing_abdr_lch3_15_lem0498_gkq45_piercing_long": "Сдвиг log-cosh³ скора спреда Abdi–Ranaldo (15д, ≤−0.50) × Garman–Klass≤Q45 + просвет в облаках (TQBR, лонг)",
    "swing_rasy_qdma_15_lem1457_abw_hi_dry85_twzr_bot_long": "Сдвиг квантильного наклона асимметрии (15д, ≤−1.46) × ATR/BBW≥0.32 + DRY85 + основание пинцет (TQBR, лонг)",
    "swing_brsk_ktcv_16_ge0717_bbex_brk5_grn_crypto_long": "Кривизна Kendall–Theil перекоса тела (16д, ≥+0.72) × BBW 3д + зелёный пробой 5д макс., крипто (лонг)",
    "swing_lmxb_ktcv_24_lem0528_bbq45_nr4_red_crypto_short": "Кривизна Kendall–Theil макс-тень/тело (24д, ≤−0.53) × BBW≤Q45 + красный NR4, крипто (шорт)",
    "swing_brsk_racd_20_lem0441_abw_lo_dry85_evstar_short": "Разница ранговых AC перекоса тела (20д, ≤−0.44) × ATR/BBW≤0.22 + DRY85 + вечерняя звезда (TQBR, шорт)",
    "swing_swk_idsk_15_ge1366_bbex_dry85_brk5_red_short": "Междецильный сдвиг баланса теней (15д, ≥+1.37) × BBW 3д + DRY85 + красный пробой 5д мин. (TQBR, шорт)",
    "swing_owsp_ktcv_25_lem0402_bbfl_sweep10_red_short": "Кривизна Kendall–Theil сжатия тела (25д, ≤−0.40) × плоский BBW 3д + вынос 10д макс. (TQBR, шорт)",
    "swing_rsdr_iqah_15_lem0966_atgk_lo_dry90_hang_man_short": "Сдвиг semi-IQR RS/диапазон (15д, ≤−0.97) × ATR/GK≤1.40 + DRY90 + повешенный (TQBR, шорт)",
    "swing_rsdr_wmad_15_lem1445_atgk_lo_dry85_shoot_short": "Сдвиг винзор. semi-MAD RS/диапазон (15д, ≤−1.44) × ATR/GK≤1.40 + DRY85 + падающая звезда (TQBR, шорт)",
    "swing_rasy_iqah_15_ge1087_bbwa_up_dry90_brk5_grn_long": "Сдвиг semi-IQR асимметрии диапазона (15д, ≥+1.09) × ускорение BBW″ + DRY90 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_hlmx_md3s_15_lem1348_atgk_lo_dry90_ib_grn_long": "Сдвиг третей MAD-асимметрии размаха (15д, ≤−1.35) × ATR/GK≤1.40 + DRY90 + зелёный IB (TQBR, лонг)",
    "swing_wsq_lch4_15_ge1540_atq60h_dry85_mstar_long": "Сдвиг log-cosh² квадрата теней (15д, ≥+1.54) × ATR≥Q60 + DRY85 + утренняя звезда (TQBR, лонг)",
    "swing_hlmx_md3s_25_ge0811_bbex_dry90_out_grn_long": "Сдвиг третей MAD-асимметрии размаха (25д, ≥+0.81) × BBW 3д + DRY90 + зелёный внешний бар (TQBR, лонг)",
    "swing_rsdr_hbah_12_ge1475_gkbw_hi_dry85_maru_grn_long": "Сдвиг Huber RS/диапазон (12д, ≥+1.47) × GK/BBW≥0.21 + DRY85 + зелёное марубозу (TQBR, лонг)",
    "swing_abdr_ktcv_10_lem0577_rsq55h_dry95_doji30_r5n_crypto_long": "Кривизна Kendall–Theil спреда Abdi–Ranaldo (10д, ≤−0.58) × RS≥Q55 + DRY95 + доджи 5д падения, крипто (лонг)",
    "swing_lmxb_wskh_20_ge0783_rsgk_lo_brk5_grn_long": "Сдвиг винзор. асимметрии макс-тень/тело (20д, ≥+0.78) × RS/GK≤0.985 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_cs_ktcv_25_ge0357_bbwa_up_dry85_bull_eng_long": "Кривизна Kendall–Theil спреда Corwin–Schultz (25д, ≥+0.36) × ускорение BBW″ + DRY85 + бычье поглощение (TQBR, лонг)",
    "swing_swk_qsks_20_lem0476_rsgk_lo_dry85_nr7_grn_long": "Сдвиг лог-отношения хвостов баланса теней (20д, ≤−0.48) × RS/GK≤0.985 + DRY85 + зелёный NR7 (TQBR, лонг)",
    "swing_rsdr_md3s_20_ge1451_pkgk_hi_twzr_bot_long": "Сдвиг третей MAD-асимметрии RS/диапазон (20д, ≥+1.45) × PK/GK≥0.99 + основание пинцет (TQBR, лонг)",
    "swing_ocmd_tskh_20_ge0994_bb5ex_dry90_bull_harami_long": "Сдвиг усечён. асимметрии смещения тела (20д, ≥+0.99) × BBW 5д≥+8% + DRY90 + бычье харами (TQBR, лонг)",
    "swing_owsp_tskh_20_ge0870_pkgk_hi_dry85_hang_man_short": "Сдвиг усечён. асимметрии сжатия тела (20д, ≥+0.87) × PK/GK≥0.99 + DRY85 + повешенный (TQBR, шорт)",
    "swing_brsk_m3mh_15_lem5672_atgk_lo_maru_red_short": "Сдвиг медианного 3-го момента перекоса тела (15д, ≤−5.67) × ATR/GK≤1.40 + красное марубозу (TQBR, шорт)",
    "swing_rasy_md3s_24_ge0887_rsgk_hi_dry95_nr4_grn_crypto_long": "Сдвиг третей MAD-асимметрии диапазона (24д, ≥+0.89) × RS/GK≥1.025 + DRY95 + зелёный NR4, крипто (лонг)",
    "swing_wker_lch4_24_lem0253_pkgk_lo_bull_eng_crypto_long": "Сдвиг log-cosh² энергии теней (24д, ≤−0.25) × PK/GK≤0.945 + бычье поглощение, крипто (лонг)",
    "swing_swk_hbah_20_ge1115_onsh_hi_dry90_out_grn_long": "Сдвиг Huber-асимметрии баланса теней (20д, ≥+1.12) × доля ночных гэпов YZ≥8.8% + DRY90 + зелёный внешний бар (TQBR, лонг)",
    "swing_swk_gadh_15_ge1273_yzrs_hi_dry90_nr4_grn_long": "Сдвиг GMD-асимметрии баланса теней (15д, ≥+1.27) × YZ/RS≥1.055 + DRY90 + зелёный NR4 (TQBR, лонг)",
    "swing_shrt_iqah_25_lem0994_yzrs_hi_dry85_bull_harami_long": "Сдвиг IQR-асимметрии отношения тень/тело (25д, ≤−0.99) × YZ/RS≥1.055 + DRY85 + бычье харами (TQBR, лонг)",
    "swing_rsdr_iqah_20_lem1125_yzgk_lo_dry85_brk5_grn_long": "Сдвиг IQR-асимметрии RS/диапазон (20д, ≤−1.13) × YZ/GK≤1.000 + DRY85 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_swk_sm3h_12_ge3119_yzrs_hi_dry85_bull_eng_long": "Сдвиг кубич. полумомента баланса теней (12д, ≥+3.12) × YZ/RS≥1.055 + DRY85 + бычье поглощение (TQBR, лонг)",
    "swing_rsdr_lch4_15_lem4427_onsh_hi_evstar_short": "Сдвиг log-cosh² хвостатости RS/диапазон (15д, ≤−4.43) × доля ночных гэпов YZ≥8.8% + вечерняя звезда (TQBR, шорт)",
    "swing_rsdr_qdma_12_lem1543_yzrs_hi_dry90_shoot_short": "Сдвиг квантильной полуасимметрии RS/диапазон (12д, ≤−1.54) × YZ/RS≥1.055 + DRY90 + падающая звезда (TQBR, шорт)",
    "swing_bpr_qsks_25_ge0384_yzrs_lo_maru_grn_long": "Сдвиг хвостового спред-логотношения центра тела (25д, ≥+0.38) × YZ/RS≤0.990 + зелёный марубозу (TQBR, лонг)",
    "swing_abdr_ktcv_25_ge0289_yzgk_hi_brk5_grn_long": "Кривизна Kendall–Theil спреда Abdi–Ranaldo (25д, ≥+0.29) × YZ/GK≥1.050 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_cs_m3mh_25_ge4889_yzrs_hi_bull_harami_long": "Сдвиг 3-го момента спреда Corwin–Schultz (25д, ≥+4.89) × YZ/RS≥1.055 + бычье харами (TQBR, лонг)",
    "swing_bpr_qsks_15_ge0436_yzrs_lo_dry85_bull_eng_long": "Сдвиг хвостового спред-логотношения центра тела (15д, ≥+0.44) × YZ/RS≤0.990 + DRY85 + бычье поглощение (TQBR, лонг)",
    "swing_clmd_lcv_12_ge0437_yzrs_lo_dry90_doji30_r5p_short": "L-CV смещения закрытия от середины (12д, ≥+0.44) × YZ/RS≤0.990 + DRY90 + доджи после роста 5д (TQBR, шорт)",
    "swing_shrt_ktcv_15_lem0647_onsh_hi_dry85_ib_red_short": "Кривизна Kendall–Theil отношения тень/тело (15д, ≤−0.65) × доля ночных гэпов YZ≥8.8% + DRY85 + красный внутр. бар (TQBR, шорт)",
    "swing_bpr_qskh_20_ge0531_onsh_lo_dry85_twzr_top_short": "Сдвиг асимметрии Боули центра тела (20д, ≥+0.53) × доля ночных гэпов YZ≤2.1% + DRY85 + пинцет-вершина (TQBR, шорт)",
    "swing_cs_idsk_10_lem2715_bbwa_dn_dry90_doji30_r5p_crypto_short": "Сдвиг децильной асимметрии спреда Corwin–Schultz (10д, ≤−2.72) × BBW″≤−0.04 + DRY90 + доджи после роста 5д, крипто (шорт)",
    "swing_swk_blsr_12_lem0528_pkgk_hi_brk5_grn_crypto_long": "Отношение Бикеля–Лемана баланса теней (12д, ≤−0.53) × PK/GK≥0.990 + зелёный пробой 5д макс., крипто (лонг)",
    "swing_lmxb_idsk_20_lem1086_bbwa_up_maru_grn_crypto_long": "Сдвиг децильной асимметрии лог(тень/тело) (20д, ≤−1.09) × BBW″≥+0.04 + зелёный марубозу, крипто (лонг)",
    "swing_clmd_md3s_20_ge1550_ocyz_lo_dry85_brk5_grn_long": "Сдвиг 3-й моды смещения закрытия (20д, ≥+1.55) × OC/YZ≤0.732 + DRY85 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_rasy_md3s_12_lem1200_ocyz_hi_dry90_lo5_fail_grn_long": "Сдвиг 3-й моды асимметрии диапазона (12д, ≤−1.20) × OC/YZ≥1.003 + DRY90 + ложный пробой 5д мин. (TQBR, лонг)",
    "swing_cs_md3s_25_ge1368_ocrs_lo_maru_grn_long": "Сдвиг 3-й моды спреда Corwin–Schultz (25д, ≥+1.37) × non-gap OC-RS≤0.969 + зелёный марубозу (TQBR, лонг)",
    "swing_shrt_sm1h_25_lem0393_ocyz_hi_dry85_nr7_grn_long": "Сдвиг sqrt-полумомента тень/тело (25д, ≤−0.39) × OC/YZ≥1.003 + DRY85 + зелёный NR7 (TQBR, лонг)",
    "swing_brsk_sm3h_15_lem2157_ocrs_lo_dry90_evstar_short": "Сдвиг кубич. полумомента асимметрии тел (15д, ≤−2.16) × non-gap OC-RS≤0.969 + DRY90 + вечерняя звезда (TQBR, шорт)",
    "swing_cs_md3s_25_ge1491_bbwa_dn_dry90_brk5_red_short": "Сдвиг 3-й моды спреда Corwin–Schultz (25д, ≥+1.49) × BBW″≤−0.04 + DRY90 + красный пробой 5д мин. (TQBR, шорт)",
    "swing_clmd_md3s_25_lem1211_ocyz_hi_dc_short": "Сдвиг 3-й моды смещения закрытия (25д, ≤−1.21) × OC/YZ≥1.003 + завеса тёмных облаков (TQBR, шорт)",
    "swing_lmxb_ktcv_16_lem0493_ocrs_okx_lo_brk5_grn_crypto_long": "Кривизна Kendall–Theil лог(тень/тело) (16д, ≤−0.49) × non-gap OC-RS≤0.966 + зелёный пробой 5д макс., крипто (лонг)",
    "swing_swk_blsr_20_lem0726_ocrs_lo_dry85_bull_eng_long": "Лог-отношение квантилей тела/теней (20д, ≤−0.73) × non-gap OC-RS≤0.969 + DRY85 + бычье поглощение (TQBR, лонг)",
    "swing_brsk_lcv_20_ge0770_ocrs_hi_dry85_doji30_r5n_long": "L-коэффициент вариации асимметрии тел (20д, ≥+0.77) × non-gap OC-RS≥1.007 + DRY85 + доджи после падения (TQBR, лонг)",
    "swing_brsk_tkrh_12_ge1065_onrs_hi_mstar_long": "Сдвиг усеч. эксцесса асимметрии тел (12д, ≥+1.06) × ON/RS≥0.093 + утренняя звезда (TQBR, лонг)",
    "swing_cs_qskh_20_ge0906_ocyz_lo_brk5_grn_long": "Сдвиг асимметрии Боули спреда CS (20д, ≥+0.91) × OC/YZ≤0.732 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_ocmd_mdah_15_lem1471_ocrs_hi_dry90_dc_short": "Сдвиг MAD-асимметрии смещения середины тела (15д, ≤−1.47) × non-gap OC-RS≥1.007 + DRY90 + завеса тёмных облаков (TQBR, шорт)",
    "swing_cs_m3mh_12_ge5371_ocrs_hi_evstar_short": "Сдвиг 3-го мед. момента спреда CS (12д, ≥+5.37) × non-gap OC-RS≥1.007 + вечерняя звезда (TQBR, шорт)",
    "swing_rsdr_wskh_12_lem0673_bbw_s10_okx_hi_dry90_nr4_grn_crypto_long": "Сдвиг винз. асимметрии RS/диапазон (12д, ≤−0.67) × наклон ln(BBW20)≥+0.038 + DRY90 + зелёный NR4, крипто (лонг)",
    "swing_shdw_tskh_24_lem0606_bbw_s10_okx_lo_dry90_doji30_r5p_crypto_short": "Сдвиг усеч. асимметрии лог(теней) (24д, ≤−0.61) × наклон ln(BBW20)≤−0.040 + DRY90 + доджи после роста, крипто (шорт)",
    "swing_abdr_lch4_15_ge0639_bbw_s10_lo_dry85_sweep10_grn_long": "Сдвиг log-cosh² спреда Abdi–Ranaldo (15д, ≥+0.64) × наклон ln(BBW20)≤−0.040 + DRY85 + зелёный свип 10д мин. (TQBR, лонг)",
    "swing_rasy_tskh_12_lem1007_bbw_curv10_hi_bull_eng_long": "Сдвиг усеч. асимметрии размаха (12д, ≤−1.01) × кривизна ln(BBW20)≥+0.0056 + бычье поглощение (TQBR, лонг)",
    "swing_swk_qsks_15_ge0398_bbw_curv10_hi_dry90_nr7_grn_long": "Сдвиг хвостовой асимметрии тела/теней (15д, ≥+0.40) × кривизна ln(BBW20)≥+0.0056 + DRY90 + зелёный NR7 (TQBR, лонг)",
    "swing_lmxb_qskh_12_lem0730_bbw_s10_lo_dry90_lo5_fail_grn_long": "Сдвиг асимметрии Боули лог(тень/тело) (12д, ≤−0.73) × наклон ln(BBW20)≤−0.040 + DRY90 + ложный пробой 5д мин. (TQBR, лонг)",
    "swing_rsdr_mdah_25_lem1021_bbw_curv10_lo_sweep10_red_short": "Сдвиг MAD-асимметрии RS/диапазон (25д, ≤−1.02) × кривизна ln(BBW20)≤−0.0069 + красный свип 10д макс. (TQBR, шорт)",
    "swing_swk_wmad_15_ge1665_bbw_s10_hi_dry85_bear_harami_short": "Сдвиг винз. полу-MAD тела/теней (15д, ≥+1.67) × наклон ln(BBW20)≥+0.038 + DRY85 + медвежье харами (TQBR, шорт)",
    "swing_shrt_qdma_12_ge1847_bbw_curv10_hi_dry85_bear_eng_short": "Сдвиг квантильного наклона лог(ниж. тень/тело) (12д, ≥+1.85) × кривизна ln(BBW20)≥+0.0056 + DRY85 + медвежье поглощение (TQBR, шорт)",
    "swing_shrt_qdma_12_ge1876_bbw_s10_hi_shoot_short": "Сдвиг квантильного наклона лог(ниж. тень/тело) (12д, ≥+1.88) × наклон ln(BBW20)≥+0.038 + падающая звезда (TQBR, шорт)",
    "swing_brsk_blsr_20_lem0614_bbw_s10_hi_dry90_out_red_short": "Лог-отношение квантилей асимметрии тел (20д, ≤−0.61) × наклон ln(BBW20)≥+0.038 + DRY90 + красный внешний бар (TQBR, шорт)",
    "swing_owsp_ktcv_12_lem0439_bbw_curv10_hi_doji30_r5n_crypto_long": "Кривизна Тейла–Сена лог(1/тело) (12д, ≤−0.44) × кривизна ln(BBW20)≥+0.0055 + доджи после падения, крипто (лонг)",
    "swing_rasy_ktcv_16_ge0626_chop14d5_lo_dry90_nr4_grn_crypto_long": "Кривизна Тейла–Сена размаха (16д, ≥+0.63) × Δ5д CHOP14≤−5.91 + DRY90 + зелёный NR4, крипто (лонг)",
    "swing_cs_ktcv_24_ge0431_chop14d5_hi_2grn_red_crypto_short": "Кривизна Тейла–Сена спреда CS (24д, ≥+0.43) × Δ5д CHOP14≥+6.55 + красная после 2 зелёных, крипто (шорт)",
    "swing_rasy_tkrh_24_ge1061_chop14_lo_brk5_grn_crypto_long": "Сдвиг усеч. эксцесса размаха (24д, ≥+1.06) × CHOP14≤42.6 + зелёный пробой 5д макс., крипто (лонг)",
    "swing_rasy_lch4_15_lem1576_chop14d5_lo_dry90_doji30_r5n_long": "Сдвиг log-cosh² асимметрии размаха (15д, ≤−1.58) × Δ5д CHOP14≤−6.21 + DRY90 + доджи после снижения (TQBR, лонг)",
    "swing_owsp_tkrh_12_ge1282_chop14d5_lo_dry85_nr7_grn_long": "Сдвиг усеч. эксцесса лог(1/тело) (12д, ≥+1.28) × Δ5д CHOP14≤−6.21 + DRY85 + зелёный NR7 (TQBR, лонг)",
    "swing_wker_qskh_15_ge0609_chop14d5_lo_dry90_bull_eng_long": "Сдвиг асимметрии Боули энергии теней (15д, ≥+0.61) × Δ5д CHOP14≤−6.21 + DRY90 + бычье поглощение (TQBR, лонг)",
    "swing_swk_md3s_15_ge1525_chop14d5_lo_ib_grn_long": "Сдвиг MAD-асимметрии тела/теней (15д, ≥+1.52) × Δ5д CHOP14≤−6.21 + зелёный внутренний бар (TQBR, лонг)",
    "swing_shdw_hbah_20_ge1428_chop14d5_lo_brk5_grn_long": "Сдвиг Huber-отношения симметрии теней (20д, ≥+1.43) × Δ5д CHOP14≤−6.21 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_brsk_m3mh_12_lem2276_chop14d5_hi_dry90_sweep10_grn_long": "Сдвиг медианного 3-го момента асимметрии тел (12д, ≤−2.28) × Δ5д CHOP14≥+6.78 + DRY90 + зелёный свип 10д мин. (TQBR, лонг)",
    "swing_swk_racd_15_ge0390_chop14_lo_dry90_brk5_red_short": "Ранговая автокорреляция (AC1−AC3) тела/теней (15д, ≥+0.39) × CHOP14≤42.64 + DRY90 + красный пробой 5д мин. (TQBR, шорт)",
    "swing_rsdr_ktcv_24_lem0062_er14_okx_lo_hang_man_crypto_short": "Кривизна Тейла–Сена RS/диапазон (24д, ≤−0.06) × ER(14)≤0.1137 + повешенный, крипто (шорт)",
    "swing_swk_wskh_12_lem0778_er14d5_okx_hi_doji30_r5p_crypto_short": "Сдвиг винз. асимметрии тела/теней (12д, ≤−0.78) × Δ5д ER(14)≥+0.1404 + доджи после роста, крипто (шорт)",
    "swing_bpr_qskh_16_lem0450_er14_okx_hi_nr4_grn_crypto_long": "Сдвиг асимметрии Боули позиции тела (16д, ≤−0.45) × ER(14)≥0.42 + зелёный NR4, крипто (лонг)",
    "swing_abdr_tkrh_24_ge1639_er14d5_okx_lo_dry85_nr4_red_crypto_short": "Сдвиг усеч. эксцесса спреда Abdi–Ranaldo (24д, ≥+1.64) × Δ5д ER(14)≤−0.1471 + DRY85 + красный NR4, крипто (шорт)",
    "swing_cs_qskh_12_lem0966_er14_d5_tq_lo_out_grn_long": "Сдвиг асимметрии Боули спреда Corwin–Schultz (12д, ≤−0.97) × Δ5д ER(14)≤−0.1528 + зелёный внешний бар (TQBR, лонг)",
    "swing_ocmd_m3mh_20_lem4068_er14_d5_tq_lo_dry90_ib_grn_long": "Сдвиг медианного 3-го момента смещения тела (20д, ≤−4.07) × Δ5д ER(14)≤−0.1528 + DRY90 + зелёный внутр. бар (TQBR, лонг)",
    "swing_shdw_qsks_20_lem0481_bbw_s20_tq_hi_dry85_bull_harami_long": "Сдвиг квантильных хвостов симметрии теней (20д, ≤−0.48) × наклон BBW20≥+0.0285 + DRY85 + бычий харами (TQBR, лонг)",
    "swing_abdr_racd_15_ge0437_bbw_curv20_tq_hi_dry85_bull_eng_long": "Ранговая автокорреляция (AC1−AC3) спреда Abdi–Ranaldo (15д, ≥+0.44) × кривизна BBW20≥+0.00313 + DRY85 + бычье поглощение (TQBR, лонг)",
    "swing_rasy_lch4_12_ge1372_bbw_curv20_tq_hi_dry85_hammer_long": "Сдвиг log-cosh² асимметрии размаха (12д, ≥+1.37) × кривизна BBW20≥+0.00313 + DRY85 + молот (TQBR, лонг)",
    "swing_shdw_wmad_20_ge1249_er14_d5_tq_hi_dry90_doji30_r5n_long": "Сдвиг винз. semi-MAD симметрии теней (20д, ≥+1.25) × Δ5д ER(14)≥+0.1502 + DRY90 + доджи после снижения (TQBR, лонг)",
    "swing_shrt_hfd4_25_ge2171_bbw_curv20_tq_hi_dry85_twzr_top_short": "Фрактальная размерность Хигучи (k=4) нижн. тени/тела (25д, ≥2.17) × кривизна BBW20≥+0.00313 + DRY85 + вершина-пинцет (TQBR, шорт)",
    "swing_rasy_tskh_12_ge1160_bbw_curv20_tq_hi_dry90_maru_red_short": "Сдвиг усеч. асимметрии размаха (12д, ≥+1.16) × кривизна BBW20≥+0.00313 + DRY90 + красный марубодзу (TQBR, шорт)",
    "swing_shdw_hfd4_20_le1827_bbw_curv20_tq_hi_dry90_bear_eng_short": "Фрактальная размерность Хигучи (k=4) симметрии теней (20д, ≤1.83) × кривизна BBW20≥+0.00313 + DRY90 + медвежье поглощение (TQBR, шорт)",
    "swing_swk_wskh_15_lem0779_bbw_s20_tq_hi_dry90_brk5_red_short": "Сдвиг винз. асимметрии тела/теней (15д, ≤−0.78) × наклон BBW20≥+0.0285 + DRY90 + красный пробой 5д мин. (TQBR, шорт)",
    "swing_shrt_tkrh_12_ge0958_er14_d5_tq_lo_dry85_out_red_short": "Сдвиг усеч. эксцесса нижн. тени/тела (12д, ≥+0.96) × Δ5д ER(14)≤−0.1528 + DRY85 + красный внешний бар (TQBR, шорт)",
    "swing_bpr_idsk_24_ge0737_chop21_okx_lo_doji30_r5p_crypto_short": "Сдвиг межд. децильн. асимметрии позиции тела (24д, ≥+0.74) × CHOP(21)≤42.82 + доджи после роста, крипто (шорт)",
    "swing_cs_mdah_15_lem1464_vr20_q5_tq_hi_dry85_hammer_long": "Сдвиг асимметрии MAD спреда Corwin–Schultz (15д, ≤−1.46) × VR(20,q=5)≥0.995 + DRY85 + молот (TQBR, лонг)",
    "swing_bpr_tkrh_20_ge08239_er21_tq_hi_maru_grn_long": "Сдвиг усеч. эксцесса позиции тела (20д, ≥+0.82) × ER(21)≥0.3639 + зелёный марубодзу (TQBR, лонг)",
    "swing_brsk_racd_12_ge05377_vr20_q5_tq_lo_brk5_grn_long": "Ранговая автокорреляция (AC1−AC3) асимметрии тела/теней (12д, ≥+0.54) × VR(20,q=5)≤0.4844 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_bf_lcv_12_le02724_vr20_q5_tq_lo_dry90_sweep10_red_short": "L-коэффициент вариации доли тела (12д, ≤0.27) × VR(20,q=5)≤0.4844 + DRY90 + красный свип 10д макс. (TQBR, шорт)",
    "swing_rasy_md3s_20_lem1117_vr20_q5_tq_hi_dry85_maru_red_short": "Сдвиг терцильн. асимметрии MAD размаха (20д, ≤−1.12) × VR(20,q=5)≥0.995 + DRY85 + красный марубодзу (TQBR, шорт)",
    "swing_brsk_md3s_15_ge14832_chop21_tq_lo_dry90_evstar_short": "Сдвиг терцильн. асимметрии MAD тела/теней (15д, ≥+1.48) × CHOP(21)≤43.01 + DRY90 + вечерняя звезда (TQBR, шорт)",
    "swing_swk_lch4_24_lem0160_aroon_osc25_okx_hi_dry90_doji30_r5n_crypto_long": "Сдвиг log-cosh² асимметрии тела/теней (24д, ≤−0.16) × AroonOsc(25)≥+64 + DRY90 + доджи после снижения, крипто (лонг)",
    "swing_swk_lcv_16_le06229_atr14_42_d5_okx_hi_brk5_grn_crypto_long": "L-коэффициент вариации асимметрии тела/теней (16д, ≤0.62) × Δ5д ATR14/42≥+0.0896 + зелёный пробой 5д макс., крипто (лонг)",
    "swing_shdw_lch4_10_ge46451_er21_d5_okx_lo_doji30_r5p_crypto_short": "Сдвиг log-cosh² симметрии теней (10д, ≥+4.65) × Δ5д ER(21)≤−0.1059 + доджи после роста, крипто (шорт)",
    "swing_brsk_sm3h_12_ge34805_er21_d5_tq_lo_dry90_hammer_long": "Сдвиг терцильн. асимметрии ср. тела/теней (12д, ≥+3.48) × Δ5д ER(21)≤−0.1075 + DRY90 + молот (TQBR, лонг)",
    "swing_shrt_sm3h_25_ge22506_er21_d5_tq_lo_dry90_doji30_r5n_long": "Сдвиг терцильн. асимметрии доли теней (25д, ≥+2.25) × Δ5д ER(21)≤−0.1075 + DRY90 + доджи после снижения (TQBR, лонг)",
    "swing_cs_md3s_15_lem14841_chop21_d5_tq_lo_none_mstar_long": "Сдвиг терцильн. асимметрии MAD спреда Corwin–Schultz (15д, ≤−1.48) × Δ5д CHOP(21)≤−3.98 + утренняя звезда (TQBR, лонг)",
    "swing_swk_m3mh_15_ge5491_chop14d5_hi_dry85_brk5_grn_long": "Сдвиг 3-го момента асимметрии тела/теней (15д, ≥+5.49) × Δ5д CHOP(14)≥+6.78 + DRY85 + зелёный пробой 5д макс. (TQBR, лонг)",
    "swing_rasy_lch4_20_lem10299_er21_d5_tq_hi_dry90_ib_red_short": "Сдвиг log-cosh² асимметрии размаха (20д, ≤−1.03) × Δ5д ER(21)≥+0.108 + DRY90 + красный внутренний бар (TQBR, шорт)",
    "swing_cs_m3mh_12_lem29025_atr14_42_d5_tq_hi_dry90_hi5_fail_short": "Сдвиг 3-го момента спреда Corwin–Schultz (12д, ≤−2.90) × Δ5д ATR14/42≥+0.0907 + DRY90 + ложный пробой 5д макс. (TQBR, шорт)",
    "swing_owsp_ktcv_20_lem05123_atr14_42_d5_tq_hi_dry90_twzr_top_short": "Кривизна Кендалла/Тейла спреда открытия/тени (20д, ≤−0.51) × Δ5д ATR14/42≥+0.0907 + DRY90 + вершина пинцет (TQBR, шорт)",
    "swing_swk_hbah_12_ge11946_vr20_q5_d5_okx_hi_none_brk5_red_crypto_short": "Сдвиг асимметрии Huber асимметрии тела/теней (12д, ≥+1.19) × Δ5д VR(20,q=5)≥+0.1994 + красный пробой 5д мин., крипто (шорт)",
    "swing_bpr_qskh_24_lem04494_ret_ac1_20_okx_lo_none_doji30_r5n_crypto_long": "Сдвиг квартильн. асимметрии позиции тела (24д, ≤−0.45) × AC1(20)≤−0.1991 + доджи после снижения, крипто (лонг)",
    "swing_rasy_racd_12_lem052121_rv10_30_tq_hi_dry90_shoot_short": "ΔAC_rank(1−3) асимметрии размаха (12д, ≤−0.52) × RV(10/30)≥1.1676 + DRY90 + падающая звезда (TQBR, шорт)",
    "swing_abdr_lch3_15_lem055803_rv10_30_tq_hi_dry90_bull_harami_long": "Сдвиг tanh·log-cosh спреда Абди–Ранальдо (15д, ≤−0.56) × RV(10/30)≥1.1676 + DRY90 + бычье харами (TQBR, лонг)",
    "swing_rsdr_sm3h_25_lem241123_rv10_30_tq_hi_dry90_maru_grn_long": "Сдвиг терцильн. асимметрии RS/размах (25д, ≤−2.41) × RV(10/30)≥1.1676 + DRY90 + зелёное марубозу (TQBR, лонг)",
    "swing_swk_qskh_15_ge058285_vr20_q5_d5_tq_hi_dry85_mstar_long": "Сдвиг квартильн. асимметрии тела/теней (15д, ≥+0.58) × Δ5д VR(20,q=5)≥+0.2095 + DRY85 + утренняя звезда (TQBR, лонг)",
    "swing_brsk_lch4_20_ge076142_skew_r20_okx_lo_none_nr4_grn_crypto_long": "Сдвиг log-cosh² асимметрии тела/теней (20д, ≥+0.76) × Skew(r1,20)≤−0.409 + зелёный NR4, крипто (лонг)",
    "swing_abdr_lch4_25_lem989711_kurt_r20_tq_lo_none_piercing_long": "Сдвиг log-cosh² спреда Абди–Ранальдо (25д, ≤−9.90) × Kurt(r1,20)≤−0.5233 + просвет в облаках (TQBR, лонг)",
    "swing_abdr_sm1h_12_lem193033_aroon_osc25_d5_tq_lo_none_brk5_grn_long": "Сдвиг лог-отнош. полумоментов спреда Абди–Ранальдо (12д, ≤−1.93) × Δ5д AroonOsc(25)≤−20 + пробой 5д (TQBR, лонг)",
    "swing_rsdr_tskh_20_ge105157_kurt_r20_tq_lo_none_out_grn_long": "Сдвиг урезанной асимметрии RS/размах (20д, ≥+1.05) × Kurt(r1,20)≤−0.5233 + внешний зелёный бар (TQBR, лонг)",
    "swing_clmd_lch4_12_ge162465_ulcer14_tq_lo_dry85_lo5_fail_grn_long": "Сдвиг log-cosh² смещения закрытия от середины (12д, ≥+1.62) × Ulcer(14)≤2.6874 + DRY85 + ложн. пробой лоу 5д (TQBR, лонг)",
    "swing_clmd_tkrh_20_ge052105_ulcer14_tq_lo_none_sweep10_grn_long": "Сдвиг урезанного эксцесса смещения закрытия (20д, ≥+0.52) × Ulcer(14)≤2.6874 + вынос лоу 10д (TQBR, лонг)",
    "swing_abdr_hfd4_24_le191588_skew_r20_d5_okx_lo_none_bear_eng_crypto_short": "Фрактальная размерность Хигучи k=4 спреда Абди–Ранальдо (24д, ≤+1.92) × Δ5д Skew(r1,20)≤−0.2559 + медв. поглощение, крипто (шорт)",
    "swing_cs_mdah_12_ge133886_ret_ac2_20_tq_lo_dry90_brk5_red_short": "Сдвиг асимметрии спреда Корвина–Шульца (12д, ≥+1.34) × AC2(r1,20)≤−0.1915 + DRY90 + пробой лоу 5д (TQBR, шорт)",
    "swing_abdr_qsks_15_lem094564_ret_ac2_20_tq_lo_dry85_bull_harami_long": "Сдвиг хвостов спреда Абди–Ранальдо (15д, ≤−0.95) × AC2(r1,20)≤−0.1915 + DRY85 + бычье харами (TQBR, лонг)",
    "swing_brsk_mdah_20_ge120886_ret_ac2_20_tq_hi_dry90_ib_grn_long": "Сдвиг асимметрии тела/теней (20д, ≥+1.21) × AC2(r1,20)≥+0.0991 + DRY90 + внутр. зелёный бар (TQBR, лонг)",
    "swing_brsk_idsk_20_lem088498_amihud_ratio_7_28_tq_lo_none_evstar_short": "Сдвиг децильной асимметрии тела/теней (20д, ≤−0.88) × Amihud(7/28)≤0.7781 + вечерняя звезда (TQBR, шорт)",
    "swing_lmxb_idsk_20_lem106479_close_loc_mean14_tq_lo_dry90_hang_man_short": "Сдвиг децильной асимметрии крайних теней (20д, ≤−1.06) × CLV14≤−0.1623 + DRY90 + повешенный (TQBR, шорт)",
    "swing_brsk_tkrh_15_ge125783_ret_ac2_20_tq_hi_dry90_doji30_r5n_long": "Сдвиг урезанного эксцесса тела/теней (15д, ≥+1.26) × AC2(r1,20)≥+0.0991 + DRY90 + доджи после снижения 5д (TQBR, лонг)",
    "swing_brsk_lch4_16_lem047559_range_z20_d5_hi_none_hammer_crypto_long": "Сдвиг log-cosh² асимметрии тела/теней (16д, ≤−0.48) × Δ5д отн. размаха(20)≥+0.4039 + молот, крипто (лонг)",
    "swing_rasy_lch4_15_ge154277_range_z20_d5_tq_hi_none_mstar_long": "Сдвиг log-cosh² асимметрии размаха открытия (15д, ≥+1.54) × Δ5д отн. размаха(20)≥+0.3698 + утренняя звезда (TQBR, лонг)",
    "swing_rsdr_m3mh_25_lem456478_range_z20_d5_tq_hi_dry85_doji30_r5n_long": "Сдвиг медианного третьего момента волатильности Роджерса–Сэтчелла (25д, ≤−4.56) × Δ5д отн. размаха(20)≥+0.3698 + DRY85 + доджи после снижения 5д (TQBR, лонг)",
    "swing_abdr_trmh_25_lem058670_range_z20_d5_tq_lo_dry90_brk5_grn_long": "Сдвиг усечённого сдвига медианы спреда Абди–Ранальдо (25д, ≤−0.59) × Δ5д отн. размаха(20)≤−0.3709 + DRY90 + пробой хай 5д (TQBR, лонг)",
    "swing_owsp_idsk_25_ge067820_range_z20_d5_tq_hi_dry90_ib_red_short": "Сдвиг децильной асимметрии доли теней (25д, ≥+0.68) × Δ5д отн. размаха(20)≥+0.3698 + DRY90 + внутр. красный бар (TQBR, шорт)",
    "swing_clmd_lch4_20_ge077926_down_vol_share_20_tq_lo_dry85_brk5_red_short": "Сдвиг log-cosh² отклонения закрытия от середины (20д, ≥+0.78) × доля нисходящей дисперсии(20)≤0.3308 + DRY85 + пробой лоу 5д (TQBR, шорт)",
    "swing_shdw_wskh_20_ge077839_skew_r10_tq_lo_dry90_maru_red_short": "Сдвиг винзоризованной асимметрии соотношения теней (20д, ≥+0.78) × асимметрия доходностей(10)≤−0.2821 + DRY90 + красный марубозу (TQBR, шорт)",
    "swing_clmd_lcv_25_ge039628_range_z20_d5_tq_hi_dry85_2grn_red_short": "L-коэффициент вариации отклонения закрытия от середины (25д, ≥+0.40) × Δ5д отн. размаха(20)≥+0.3698 + DRY85 + разворот после 2 зелёных баров (TQBR, шорт)",
    "swing_shrt_m3mh_20_ge372465_ret_ac3_20_tq_hi_none_bear_harami_short": "Сдвиг медианного третьего момента нижней тени к телу (20д, ≥+3.72) × AC3(r1,20)≥+0.1057 + медвежье харами (TQBR, шорт)",
    "swing_rasy_lcv_12_ge075182_range_z20_d5_tq_hi_dry90_hang_man_short": "L-коэффициент вариации асимметрии размаха открытия (12д, ≥+0.75) × Δ5д отн. размаха(20)≥+0.3698 + DRY90 + повешенный (TQBR, шорт)",
    "swing_hlmx_m3mh_20_ge414049_range_rel20_tq_hi_none_ib_grn_long": "Сдвиг медианного третьего момента размаха к телу (20д, ≥+4.14) × отн. дневного размаха(20)≥1.2230 + внутр. зелёный бар (TQBR, лонг)",
    "swing_lmxb_lch4_25_ge040716_range_rel20_tq_hi_none_nr4_grn_long": "Сдвиг log-cosh² отношения теней к телу (25д, ≥+0.41) × отн. дневного размаха(20)≥1.2230 + узкий зелёный бар 4д (TQBR, лонг)",
    "swing_lmxb_iqah_15_ge128025_abs_ret_z20_d5_tq_hi_dry85_ib_grn_long": "Интерквартильный сдвиг лог-смещения тела к размаху (15д, ≥+1.28) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + низкий объём≤0.85 + внутр. зелёный бар (TQBR, лонг)",
    "swing_ocmd_tkrh_12_lem093515_abs_ret_z20_d5_tq_hi_dry85_nr4_grn_long": "Сдвиг усечённой асимметрии отклонения открытия от медианы (12д, ≤−0.94) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + низкий объём≤0.85 + узкий зелёный бар 4д (TQBR, лонг)",
    "swing_swk_sm1h_25_ge031356_abs_ret_z20_d5_tq_hi_none_nr7_grn_long": "Сглаженный сдвиг асимметрии теней (25д, ≥+0.31) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + узкий зелёный бар 7д (TQBR, лонг)",
    "swing_rasy_md3s_15_lem085803_abs_ret_z20_d5_tq_hi_dry85_bull_harami_long": "Сдвиг медианной асимметрии размаха открытия (15д, ≤−0.86) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + низкий объём≤0.85 + бычье харами (TQBR, лонг)",
    "swing_ocmd_m3mh_15_lem560266_abs_ret_z20_d5_tq_lo_dry85_brk5_red_short": "Сдвиг медианного третьего момента отклонения открытия (15д, ≤−5.60) × Δ5д ст. разброса модуля доходности(20)≤−0.81 + низкий объём≤0.85 + пробой 5д вниз (TQBR, шорт)",
    "swing_cs_qsks_20_ge054730_abs_ret_z20_d5_tq_hi_none_doji30_r5p_short": "Квантильная асимметрия спреда Корвина–Шульца (20д, ≥+0.55) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + дожи после роста 5д (TQBR, шорт)",
    "swing_bpos_lcv_15_le066395_abs_ret_z20_d5_tq_hi_none_hang_man_short": "L-коэффициент вариации баланса теней (15д, ≤+0.66) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + повешенный (TQBR, шорт)",
    "swing_brsk_trmh_15_lem052199_abs_ret_z20_d5_tq_hi_none_dc_short": "Сдвиг усечённого сдвига асимметрии тела и размаха (15д, ≤−0.52) × Δ5д ст. разброса модуля доходности(20)≥+0.80 + завеса тёмных облаков (TQBR, шорт)",
    "swing_rsdr_md3s_16_lem102325_clv_autocorr1_20_okx_hi_dry90_doji30_r5n_crypto_long": "Сдвиг медианной асимметрии направленного размаха (16д, ≤−1.02) × автокорреляция позиции закрытия(20)≥+0.047 + низкий объём≤0.90 + дожи после снижения 5д (OKX крипто, лонг)",
    "swing_shdw_qsks_12_lem039244_vol_range_corr_20_okx_hi_none_ib_grn_crypto_long": "Квантильная асимметрия доли теней (12д, ≤−0.39) × корреляция объёма и размаха(20)≥+0.8521 + внутр. зелёный бар (OKX крипто, лонг)",
    "swing_swk_iqah_25_lem088371_range_rel20_tq_hi_none_ib_grn_long": "Интерквартильный сдвиг асимметрии теней (25д, ≤−0.88) × отн. дневного размаха(20)≥1.2230 + внутр. зелёный бар (TQBR, лонг)",
    "swing_shrt_ktcv_12_ge090949_wick_asymmetry_mean_14_tq_hi_none_shoot_short": "Кривизна наклона Тейла–Сена доли короткой тени (12д, ≥+0.91) × ср. асимметрия теней(14)≥+0.1489 + падающая звезда (TQBR, шорт)",
    "swing_lmxb_idsk_24_lem043036_vol_z20_d5_okx_hi_none_lo5_fail_grn_crypto_long": "Междецильный сдвиг лог-смещения тела к размаху (24д, ≤−0.43) × Δ5д ст. разброса объёма(20)≥+1.0111 + ложный пробой 5д вниз (OKX крипто, лонг)",
    "swing_rsdr_blsr_25_gem000037_up_bar_share_d5_20_tq_ge2_dry85_doji30_r5n_long": "Отношение разбросов Бикеля–Лемана остаточной волатильности (25д, ≥−0.0004) × Δ5д числа растущих баров(20)≥+2 + доджи после снижения 5д при сухом объёме≤0.85 (TQBR, лонг)",
    "swing_clmd_lcv_20_le026436_vol_z20_d5_tq_hi_dry90_bull_harami_long": "L-коэффициент вариации смещения закрытия к середине (20д, ≤+0.26) × Δ5д ст. разброса объёма(20)≥+0.9378 + бычье харами при сухом объёме≤0.90 (TQBR, лонг)",
    "swing_brsk_hfd4_25_le193451_vol_z20_d5_tq_hi_dry90_maru_grn_long": "Фрактальная размерность Хигучи (k≤4) асимметрии тела и теней (25д, ≤+1.93) × Δ5д ст. разброса объёма(20)≥+0.9378 + сильная зелёная свеча при сухом объёме≤0.90 (TQBR, лонг)",
    "swing_shdw_lchd_15_lem044259_vol_z20_d5_tq_hi_dry90_ib_grn_long": "Сдвиг знакового лог-косинус-момента отношения теней (15д, ≤−0.44) × Δ5д ст. разброса объёма(20)≥+0.9378 + внутр. зелёный бар при сухом объёме≤0.90 (TQBR, лонг)",
    "swing_clmd_lcv_20_le024920_vol_z20_d5_tq_hi_dry90_nr4_grn_long": "L-коэффициент вариации смещения закрытия к середине (20д, ≤+0.25) × Δ5д ст. разброса объёма(20)≥+0.9378 + узкий зелёный бар 4д при сухом объёме≤0.90 (TQBR, лонг)",
    "swing_shrt_tkrh_20_lem080628_vol_z20_d5_tq_hi_dry90_hang_man_short": "Сдвиг усечённого эксцесса доли короткой тени (20д, ≤−0.81) × Δ5д ст. разброса объёма(20)≥+0.9378 + повешенный при сухом объёме≤0.90 (TQBR, шорт)",
    "swing_shrt_lchd_12_lem039323_vol_z20_d5_tq_hi_dry85_brk5_red_short": "Сдвиг знакового лог-косинус-момента доли короткой тени (12д, ≤−0.39) × Δ5д ст. разброса объёма(20)≥+0.9378 + пробой 5д вниз при сухом объёме≤0.85 (TQBR, шорт)",
    "swing_brsk_tskh_12_ge092078_vol_z20_d5_tq_hi_dry90_nr4_red_short": "Сдвиг усечённой асимметрии произведения тела и теней (12д, ≥+0.92) × Δ5д ст. разброса объёма(20)≥+0.9378 + узкий красный бар 4д при сухом объёме≤0.90 (TQBR, шорт)",
    "swing_cs_qsks_12_lem028350_hl_midpoint_z20_d5_okx_hi_dry90_nr4_grn_crypto_long": "Квантильный сдвиг хвостового разброса оценки спреда (12д, ≤−0.28) × Δ5д z-счёта середины диапазона(20)≥+0.8518 + узкий зелёный бар 4д при сухом объёме≤0.90 (OKX крипто, лонг)",
    "swing_bpos_wskh_12_lem079968_hl_midpoint_z20_d5_okx_lo_none_ib_red_crypto_short": "Сдвиг винзоризованной асимметрии баланса теней (12д, ≤−0.80) × Δ5д z-счёта середины диапазона(20)≤−0.8374 + внутр. красный бар (OKX крипто, шорт)",
    "swing_brsk_gadh_25_ge051881_clv_z20_d5_tq_lo_none_brk5_grn_long": "Сдвиг асимметрии Гиглии–Д’Агостино для баланса тела и теней (25д, ≥+0.52) × Δ5д ст. оценки положения закрытия(20)≤−1.0021 + пробой 5д вверх (TQBR, лонг)",
    "swing_shdw_wmad_25_lem110278_up_bar_share_d5_20_ex_tq_hi_dry90_doji30_r5n_long": "Сдвиг взвешенной асимметрии отношения теней (25д, ≤−1.10) × Δ5д числа растущих дней(20)≥+1 + доджи после снижения 5д при сухом объёме≤0.90 (TQBR, лонг)",
    "swing_swk_md3s_12_lem120320_clv_z20_d5_tq_hi_none_brk5_red_short": "Сдвиг нормированной асимметрии импульса и теней (12д, ≤−1.20) × Δ5д ст. оценки положения закрытия(20)≥+0.9942 + пробой 5д вниз (TQBR, шорт)",
    "swing_rsdr_sm1h_12_lem036561_clv_z20_d5_tq_hi_none_bear_eng_short": "Сдвиг гладкой асимметрии остаточной волатильности (12д, ≤−0.37) × Δ5д ст. оценки положения закрытия(20)≥+0.9942 + медвежье поглощение (TQBR, шорт)",
    "swing_clmd_tkrh_12_lem094492_hl_midpoint_z20_d5_tq_lo_none_doji30_r5p_short": "Сдвиг усечённого эксцесса смещения закрытия к середине (12д, ≤−0.94) × Δ5д ст. оценки середины диапазона(20)≤−0.8545 + доджи после роста 5д (TQBR, шорт)",
    "swing_lmxb_lch4_25_lem059846_hl_midpoint_z20_d5_tq_lo_none_dc_short": "Сдвиг гиперболического момента баланса тела и теней (25д, ≤−0.60) × Δ5д ст. оценки середины диапазона(20)≤−0.8545 + завеса из тёмных облаков (TQBR, шорт)",
    "swing_shdw_blsr_12_ge024283_ret_q80_q20_skew_20_tq_hi_none_evstar_short": "Отношение разбросов Бикеля–Лемана отношения теней (12д, ≥+0.24) × квантильная асимметрия доходностей(20)≥+0.2215 + вечерняя звезда (TQBR, шорт)",
    "swing_hlmx_qsks_15_lem037300_clv_z20_d5_tq_lo_none_brk5_grn_long": "Сдвиг квантильной асимметрии размаха теней (15д, ≤−0.37) × Δ5д оценки положения закрытия(20)≤−1.0021 + пробой 5д вверх (TQBR, лонг)",
    "swing_rsdr_lch4_15_lem481964_body_share_std_14_tq_lo_dry90_maru_grn_long": "Сдвиг тяжести хвостов отношения размаха (15д, ≤−4.82) × разброс доли тела свечи(14)≤0.2175 + зелёное марубозу при сухом объёме≤0.90 (TQBR, лонг)",
    "swing_cs_mdah_25_lem097203_clv_z20_d5_tq_hi_none_brk5_red_short": "Сдвиг односторонней асимметрии оценки спреда (25д, ≤−0.97) × Δ5д оценки положения закрытия(20)≥+0.9942 + пробой 5д вниз (TQBR, шорт)",
    "swing_rsdr_qsks_25_ge025526_clv_z20_d5_tq_hi_none_shoot_short": "Сдвиг квантильной асимметрии отношения размаха (25д, ≥+0.26) × Δ5д оценки положения закрытия(20)≥+0.9942 + падающая звезда (TQBR, шорт)",
    "swing_rasy_qsks_15_ge042540_clv_z20_d5_tq_hi_none_bear_eng_short": "Сдвиг квантильной асимметрии перекоса диапазона (15д, ≥+0.43) × Δ5д оценки положения закрытия(20)≥+0.9942 + медвежье поглощение (TQBR, шорт)",
    "swing_hlmx_ktcv_20_lem066532_clv_z20_d5_tq_hi_none_bear_harami_short": "Кривизна наклона размаха теней (20д, ≤−0.67) × Δ5д оценки положения закрытия(20)≥+0.9942 + медвежье харами (TQBR, шорт)",
    "swing_rasy_lcv_25_ge073933_park_cc_ratio_d5_20_tq_hi_dry85_ib_red_short": "Отношение разброса перекоса диапазона (25д, ≥+0.74) × Δ5д отношения волатильностей закрытий и диапазонов(20)≥+0.0977 + внутр. красный бар при объёме≤0.85 (TQBR, шорт)",
    "swing_brsk_mdah_25_ge103362_cs_spread_z20_d5_tq_hi_none_brk5_grn_long": "Сдвиг односторонней асимметрии тела и теней (25д, ≥+1.03) × Δ5д z20 спреда Корвина–Шульца≥+0.8713 + зелёный пробой 5д (TQBR, лонг)",
    "swing_rsdr_ktcv_12_lem074162_cs_spread_z20_d5_tq_lo_dry90_ib_grn_long": "Кривизна наклона Роджерса–Сатчелла (12д, ≤−0.74) × Δ5д z20 спреда Корвина–Шульца≤−0.8971 + внутр. зелёный бар при объёме≤0.90 (TQBR, лонг)",
    "swing_brsk_qsks_25_lem031380_agap_z20_d5_tq_hi_dry85_out_grn_long": "Сдвиг квантильной асимметрии тела и теней (25д, ≤−0.31) × Δ5д z20 амплитуды гэпа≥+0.5346 + внешний зелёный бар при объёме≤0.85 (TQBR, лонг)",
    "swing_shrt_qsks_25_ge022975_cs_spread_z20_d5_tq_lo_dry90_mstar_long": "Сдвиг квантильной асимметрии нижней тени к телу (25д, ≥+0.23) × Δ5д z20 спреда Корвина–Шульца≤−0.8971 + утренняя звезда при объёме≤0.90 (TQBR, лонг)",
    "swing_shrt_hfd4_12_le180178_hl_midpoint_z20_d5_tq_hi_none_doji30_r5n_long": "Фрактальная размерность Хигучи отношения тени к телу (12д, ≤1.80) × Δ5д z20 середины диапазона≥+0.8355 + доджи после снижения 5д (TQBR, лонг)",
    "swing_rasy_tkrh_20_ge122304_clv_z20_d5_tq_hi_none_brk5_red_short": "Сдвиг эксцесса перекоса диапазона (20д, ≥+1.22) × Δ5д оценки положения закрытия(20)≥+0.9942 + красный пробой 5д (TQBR, шорт)",
    "swing_cs_mdah_12_ge115185_park_cc_ratio_d5_20_tq_hi_dry90_hi5_fail_short": "Сдвиг односторонней асимметрии оценки спреда (12д, ≥+1.15) × Δ5д отношения волатильностей закрытий и диапазонов(20)≥+0.0977 + ложный пробой 5д вверх при объёме≤0.90 (TQBR, шорт)",
    "swing_bf_lcv_12_le020559_body_share_std_14_tq_lo_dry90_bear_eng_short": "Отношение разброса доли тела свечи (12д, ≤0.21) × разброс доли тела свечи(14)≤0.2175 + медвежье поглощение при объёме≤0.90 (TQBR, шорт)",
    "swing_rasy_md3s_15_ge163813_gap_z20_d5_tq_hi_none_bear_harami_short": "Трёхсекционный сдвиг асимметрии перекоса диапазона (15д, ≥+1.64) × Δ5д z20 знакового гэпа≥+0.5976 + медвежье харами (TQBR, шорт)",
    "swing_wker_ktcv_25_lem053463_agap_z20_d5_tq_hi_none_evstar_short": "Кривизна наклона доли энергии теней (25д, ≤−0.53) × Δ5д z20 амплитуды гэпа≥+0.5346 + вечерняя звезда (TQBR, шорт)",
    "swing_cs_idsk_12_ge151947_signed_vol_z20_d10_tq_lo_dry90_nr4_grn_long": "Сдвиг межквантильной асимметрии спреда Корвина–Шульца (12д, ≥+1.52) × Δ10д z20 знакового объёма≤−0.9807 + зелёный NR4 при объёме≤0.90 (TQBR, лонг)",
    "swing_cs_idsk_20_ge139756_gap_z20_d10_tq_lo_dry90_brk5_grn_long": "Сдвиг межквантильной асимметрии спреда Корвина–Шульца (20д, ≥+1.40) × Δ10д z20 знакового гэпа≤−0.6302 + зелёный пробой 5д при объёме≤0.90 (TQBR, лонг)",
    "swing_ocmd_hfd4_12_ge224653_amihud_z20_d10_tq_hi_dry85_doji30_r5n_long": "Фрактальная размерность Хигучи смещения середины тела (12д, ≥2.25) × Δ10д z20 неликвидности Амихуда≥+0.9456 + доджи после снижения 5д при объёме≤0.85 (TQBR, лонг)",
    "swing_shrt_hfd4_12_ge224066_gap_z20_d10_tq_hi_none_bull_eng_long": "Фрактальная размерность Хигучи отношения нижней тени к телу (12д, ≥2.24) × Δ10д z20 знакового гэпа≥+0.6392 + бычье поглощение (TQBR, лонг)",
    "swing_clmd_m3mh_15_lem513226_signed_vol_z20_d10_tq_lo_none_2red_grn_long": "Сдвиг медианной асимметрии положения закрытия (15д, ≤−5.13) × Δ10д z20 знакового объёма≤−0.9807 + зелёный разворот после двух красных (TQBR, лонг)",
    "swing_lmxb_ktcv_12_lem045926_signed_vol_z20_d10_tq_hi_dry90_ib_red_short": "Кривизна наклона максимальной тени к телу (12д, ≤−0.46) × Δ10д z20 знакового объёма≥+0.9090 + внутр. красный бар при объёме≤0.90 (TQBR, шорт)",
    "swing_swk_qsks_12_ge030341_amihud_z20_d10_tq_hi_dry85_shoot_short": "Сдвиг хвостовой асимметрии дисбаланса теней (12д, ≥+0.30) × Δ10д z20 неликвидности Амихуда≥+0.9456 + падающая звезда при объёме≤0.85 (TQBR, шорт)",
    "swing_shrt_wskh_15_ge054403_amihud_z20_d10_tq_lo_dry90_maru_red_short": "Сдвиг винзоризованной асимметрии нижней тени к телу (15д, ≥+0.54) × Δ10д z20 неликвидности Амихуда≤−0.9457 + красный марубозу при объёме≤0.90 (TQBR, шорт)",
    "swing_clmd_qskh_12_lem076625_signed_vol_z20_d10_tq_hi_none_hi5_fail_short": "Сдвиг квантильной асимметрии положения закрытия (12д, ≤−0.77) × Δ10д z20 знакового объёма≥+0.9090 + ложный пробой 5д вверх (TQBR, шорт)",
    "swing_clmd_hfd4_15_ge222180_signed_vol_z20_d10_tq_hi_none_2grn_red_short": "Фрактальная размерность Хигучи положения закрытия (15д, ≥2.22) × Δ10д z20 знакового объёма≥+0.9090 + красный разворот после двух зелёных (TQBR, шорт)",
    "swing_pb2_hv10_s50_crypto_short": "Фейд отскока после 2 красных свечей выше SMA(50) на объёме ≥1.00× (крипто 24/7, шорт)",
    "swing_tax_bwick20_short": "Налоговый период РФ (18–28 число) + прокол 20д мин. с нижней тенью ≥45% и красным закрытием (TQBR, шорт)",
    "swing_bwick20_grn_short": "Ловушка зелёного молота: прокол 20д мин. с нижней тенью ≥45% и зелёным закрытием (TQBR, шорт)",
    "swing_grn_lo20_cp60_nolw_hv08_short": "Ловушка зелёного выкупа 20д мин. без молота (cp ≥ 60%, тень < 45%, объём ≥ 0.80×, TQBR, шорт)",
    "swing_g2_uwick40_vr08_s50_crypto_short": "2 зелёные свечи ниже SMA(50) + верхняя тень ≥40% выше пред. макс. на объёме ≥0.80× (крипто 24/7, шорт)",
}

_DEFAULT_WEB_TERMINAL_URL = "https://www.tbank.ru/terminal/"


def classify_signal_horizon(signal_type: str) -> SignalHorizon:
    """Return SWING for multi-day swing strategies, INTRADAY otherwise."""
    return SignalHorizon.SWING if (signal_type or "").strip().lower() in SWING_SIGNAL_TYPES else SignalHorizon.INTRADAY


def canonical_swing_root(ticker: str) -> str:
    """Normalize contract or share ticker to its canonical root for cross-horizon synergy lookup."""
    clean = (ticker or "").upper().strip().split("_", maxsplit=1)[0]
    if not clean:
        return ""
    if len(clean) == 4 and clean[2] in "FGHJKMNQUVXZ" and clean[3].isdigit():
        return clean[:2]
    return clean


@dataclass(frozen=True, slots=True)
class SwingCandidate:
    """Multi-day swing setup candidate targeting >= 2% move (1–7 trading days)."""

    ticker: str
    instrument_id: str
    signal_type: str
    direction: str  # "long" | "short"
    entry_low: float
    entry_high: float
    entry_mid: float
    stop_price: float
    tp1_price: float
    tp2_price: float
    daily_atr_pct: float
    potential_pct: float
    risk_reward: float
    confluence_score: int
    confluence_reasons_ru: tuple[str, ...]
    carry_note_ru: str
    holding_window_ru: str
    detected_at: datetime
    horizon: SignalHorizon = SignalHorizon.SWING

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "instrument_id": self.instrument_id,
            "signal_type": self.signal_type,
            "direction": self.direction,
            "entry_low": round(self.entry_low, 6),
            "entry_high": round(self.entry_high, 6),
            "entry_mid": round(self.entry_mid, 6),
            "stop_price": round(self.stop_price, 6),
            "tp1_price": round(self.tp1_price, 6),
            "tp2_price": round(self.tp2_price, 6),
            "daily_atr_pct": round(self.daily_atr_pct, 2),
            "potential_pct": round(self.potential_pct, 2),
            "risk_reward": round(self.risk_reward, 2),
            "confluence_score": self.confluence_score,
            "confluence_reasons_ru": list(self.confluence_reasons_ru),
            "carry_note_ru": self.carry_note_ru,
            "holding_window_ru": self.holding_window_ru,
            "detected_at": self.detected_at.isoformat(),
            "horizon": self.horizon.value,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> SwingCandidate:
        raw_dt = str(data.get("detected_at") or "").strip()
        if raw_dt.endswith("Z"):
            raw_dt = raw_dt[:-1] + "+00:00"
        detected = datetime.fromisoformat(raw_dt) if raw_dt else datetime.now(tz=UTC)
        if detected.tzinfo is None:
            detected = detected.replace(tzinfo=UTC)
        reasons_raw = data.get("confluence_reasons_ru")
        reasons = (
            tuple(str(r) for r in reasons_raw)
            if isinstance(reasons_raw, (list, tuple))
            else ()
        )
        horizon_raw = str(data.get("horizon") or SignalHorizon.SWING.value).upper()
        horizon = SignalHorizon.INTRADAY if horizon_raw == SignalHorizon.INTRADAY.value else SignalHorizon.SWING
        return cls(
            ticker=str(data.get("ticker") or ""),
            instrument_id=str(data.get("instrument_id") or ""),
            signal_type=str(data.get("signal_type") or ""),
            direction=str(data.get("direction") or "long"),
            entry_low=float(data.get("entry_low") or 0.0),  # type: ignore[arg-type]
            entry_high=float(data.get("entry_high") or 0.0),  # type: ignore[arg-type]
            entry_mid=float(data.get("entry_mid") or 0.0),  # type: ignore[arg-type]
            stop_price=float(data.get("stop_price") or 0.0),  # type: ignore[arg-type]
            tp1_price=float(data.get("tp1_price") or 0.0),  # type: ignore[arg-type]
            tp2_price=float(data.get("tp2_price") or 0.0),  # type: ignore[arg-type]
            daily_atr_pct=float(data.get("daily_atr_pct") or 0.0),  # type: ignore[arg-type]
            potential_pct=float(data.get("potential_pct") or 0.0),  # type: ignore[arg-type]
            risk_reward=float(data.get("risk_reward") or 0.0),  # type: ignore[arg-type]
            confluence_score=int(data.get("confluence_score") or 0),  # type: ignore[arg-type]
            confluence_reasons_ru=reasons,
            carry_note_ru=str(data.get("carry_note_ru") or ""),
            holding_window_ru=str(data.get("holding_window_ru") or ""),
            detected_at=detected,
            horizon=horizon,
        )


@dataclass(frozen=True, slots=True)
class ActiveSwingState:
    """Compact active swing state cached in Redis for Intraday↔Swing synergy badges and lifecycle."""

    ticker: str
    root: str
    signal_type: str
    direction: str  # "long" | "short"
    entry_mid: float
    stop_price: float
    tp1_price: float
    tp2_price: float
    potential_pct: float
    confluence_score: int
    opened_at: datetime
    message_id: int | None = None
    signal_id: str = ""
    instrument_id: str = ""
    tp1_notified: bool = False
    trailing_stop_price: float = 0.0
    peak_price: float = 0.0
    mfe_pct: float = 0.0
    mae_pct: float = 0.0

    @property
    def canonical_signal_id(self) -> str:
        if self.signal_id:
            return self.signal_id
        return f"swing:{self.ticker}:{self.signal_type}:{int(self.opened_at.timestamp())}"

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "root": self.root,
            "signal_type": self.signal_type,
            "direction": self.direction,
            "entry_mid": round(self.entry_mid, 6),
            "stop_price": round(self.stop_price, 6),
            "tp1_price": round(self.tp1_price, 6),
            "tp2_price": round(self.tp2_price, 6),
            "potential_pct": round(self.potential_pct, 2),
            "confluence_score": self.confluence_score,
            "opened_at": self.opened_at.isoformat(),
            "message_id": self.message_id,
            "signal_id": self.canonical_signal_id,
            "instrument_id": self.instrument_id,
            "tp1_notified": self.tp1_notified,
            "trailing_stop_price": round(self.trailing_stop_price, 6),
            "peak_price": round(self.peak_price, 6),
            "mfe_pct": round(self.mfe_pct, 4),
            "mae_pct": round(self.mae_pct, 4),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ActiveSwingState:
        raw_mid = data.get("message_id")
        opened_raw = str(data.get("opened_at") or "")
        opened = datetime.fromisoformat(opened_raw) if opened_raw else datetime.now(tz=UTC)
        if opened.tzinfo is None:
            opened = opened.replace(tzinfo=UTC)
        ticker = str(data.get("ticker") or "")
        signal_type = str(data.get("signal_type") or "")
        entry_mid = float(data.get("entry_mid") or 0.0)  # type: ignore[arg-type]
        raw_peak = float(data.get("peak_price") or 0.0)  # type: ignore[arg-type]
        return cls(
            ticker=ticker,
            root=str(data.get("root") or canonical_swing_root(ticker)),
            signal_type=signal_type,
            direction=str(data.get("direction") or "long"),
            entry_mid=entry_mid,
            stop_price=float(data.get("stop_price") or 0.0),  # type: ignore[arg-type]
            tp1_price=float(data.get("tp1_price") or 0.0),  # type: ignore[arg-type]
            tp2_price=float(data.get("tp2_price") or 0.0),  # type: ignore[arg-type]
            potential_pct=float(data.get("potential_pct") or 0.0),  # type: ignore[arg-type]
            confluence_score=int(data.get("confluence_score") or 0),  # type: ignore[arg-type]
            opened_at=opened,
            message_id=int(raw_mid) if raw_mid is not None else None,  # type: ignore[arg-type]
            signal_id=str(data.get("signal_id") or ""),
            instrument_id=str(data.get("instrument_id") or ""),
            tp1_notified=bool(data.get("tp1_notified")),
            trailing_stop_price=float(data.get("trailing_stop_price") or 0.0),  # type: ignore[arg-type]
            peak_price=raw_peak if raw_peak > 0.0 else entry_mid,
            mfe_pct=float(data.get("mfe_pct") or 0.0),  # type: ignore[arg-type]
            mae_pct=float(data.get("mae_pct") or 0.0),  # type: ignore[arg-type]
        )


def compute_swing_confluence_score(
    *,
    has_structure: bool,
    has_volume_confirm: bool,
    positioning_aligned: bool,
    global_parity_aligned: bool,
    clean_calendar: bool,
) -> int:
    """Count independent confirmations (0..5) for a SWING setup."""
    return sum(
        (
            1 if has_structure else 0,
            1 if has_volume_confirm else 0,
            1 if positioning_aligned else 0,
            1 if global_parity_aligned else 0,
            1 if clean_calendar else 0,
        )
    )


def format_intraday_swing_alignment_badge(
    intraday_direction: str,
    active_swing: ActiveSwingState | None,
) -> str:
    """Format single-line Intraday↔Swing synergy hint without coupling lifecycles."""
    if active_swing is None:
        return ""
    dir_norm = (intraday_direction or "").strip().lower()
    if dir_norm not in {"long", "short"}:
        return ""
    sw_ru = "ЛОНГ" if active_swing.direction == "long" else "ШОРТ"
    if dir_norm == active_swing.direction:
        return f"🧭 В сторону старшего свинга ({sw_ru}, TP2 +{active_swing.potential_pct:.1f}%)"
    return f"⚠️ Против старшего свинга ({sw_ru}) — только короткий откат"


_MOEX_PERPETUAL_TICKERS: frozenset[str] = frozenset(
    {
        "USDRUBF",
        "EURRUBF",
        "CNYRUBF",
        "GLDRUBF",
        "IMOEXF",
        "BTCUSDF",
        "ETHUSDF",
        "SOLUSDF",
        "XRPUSDF",
        "TRXUSDF",
        "SP500F",
        "QQQF",
    }
)

_DEFAULT_SWING_CARRY_BOILERPLATES: frozenset[str] = frozenset(
    {
        "Без маржинального процента; следите за базисом к споту и экспирацией.",
        "Учитывайте фандинг вечного контракта (обычно каждые 8ч).",
        "Для лонга с плечом / шорта учитывайте овернайт-комиссию брокера.",
    }
)


def is_moex_perpetual_futures(ticker: str, instrument_id: str = "") -> bool:
    """Return True for MOEX auto-prolonging perpetual futures (no fixed expiry)."""
    del instrument_id
    clean = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    return clean in _MOEX_PERPETUAL_TICKERS or clean.endswith(("USDF", "RUBF"))


def humanize_swing_carry_note_ru(
    ticker: str,
    instrument_id: str,
    raw_note: str = "",
) -> str:
    """Return plain-Russian overnight/funding note accurate for perpetual vs dated futures."""
    note = (raw_note or "").strip()
    if note and note not in _DEFAULT_SWING_CARRY_BOILERPLATES:
        return note
    clean_t = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    iid = (instrument_id or "").upper()
    if is_moex_perpetual_futures(clean_t, iid):
        return "Вечный фьючерс без экспирации — учитывайте ежедневный фандинг (отклонение цены от спота)."
    if "SPBDMFUT" in iid or "PERP" in iid or clean_t.endswith("PERPA"):
        return "Вечный контракт без экспирации — учитывайте списание фандинга (обычно каждые 8 часов)."
    if "SPBFUT" in iid:
        return "Срочный фьючерс без платы за плечо — следите за датой экспирации контракта."
    return "По акциям учитывайте комиссию брокера за перенос шорта или плеча через ночь."


def sanitize_swing_prose_ru(text: str) -> str:
    """Strip accidental internal research tags from prose strings shown to end users."""
    out = (text or "").strip()
    if not out:
        return ""
    out = re.sub(r"\s*\(\s*без\s+EMA\s*\)", "", out, flags=re.IGNORECASE)
    out = re.sub(r"\s{2,}", " ", out)
    return out.strip()


def _infer_swing_is_long(signal_type: str, direction: str = "") -> bool:
    d_norm = (direction or "").strip().lower()
    if d_norm in {"long", "buy"}:
        return True
    if d_norm in {"short", "sell"}:
        return False
    st = (signal_type or "").strip().lower()
    return st.endswith("_long")


def humanize_swing_label_ru(signal_type: str, direction: str = "") -> str:
    """Map any SWING signal_type (including lab detectors) into a plain-Russian 3–7 word title."""
    st = (signal_type or "").strip().lower()
    is_long = _infer_swing_is_long(st, direction)

    if "_oi_" in st or "positioning_crowding" in st:
        if any(k in st for k in ("crowd", "retail_trap", "rlz", "rl60", "lspread", "ls60", "lsp60", "rl_")):
            return "Разворот против перегретой толпы"
        return "Движение вместе с крупными игроками"
    if "double_bottom" in st or "wbot" in st:
        return "Фигура разворота «Двойное дно»"
    if "double_top" in st:
        return "Фигура разворота «Двойная вершина»"
    if "triangle" in st or "dtri" in st:
        return "Выход цены из треугольника"
    if "htf" in st:
        return "Пробой фигуры «Флаг» по тренду"
    if any(k in st for k in ("darvas", "rect", "shelf", "clshelf")):
        return "Выход цены из плоской полки"
    if any(
        k in st
        for k in ("sfp", "spring", "upthrust", "failed_break", "bwick", "uwick", "_fail", "trap", "gap_dn_hv", "sweep")
    ):
        return "Ложный пробой минимума и выкуп" if is_long else "Ложный вынос вверх (ловушка покупателей)"
    if "rs_leader" in st:
        return "Лидер роста сильнее широкого рынка"
    if "rs_laggard" in st or "rs_pb" in st:
        return "Слабость бумаги к широкому рынку"
    if "relative_value_parity" in st:
        return "Схождение ценового расхождения в паре"
    if any(k in st for k in ("nvi_pvi", "obv", "vpt", "mfi", "cmf", "kvo", "efi", "vwrsi", "vwroc", "svi", "vsa", "svip", "svim")):
        return "Приток объёмов и возврат покупателей" if is_long else "Отток объёмов и давление продавцов"
    if any(
        k in st
        for k in (
            "bull_eng",
            "bear_eng",
            "hammer",
            "shoot",
            "hang_man",
            "mstar",
            "evstar",
            "piercing",
            "dark_cloud",
            "_dc_",
            "twzr",
            "harami",
            "doji",
        )
    ):
        return "Разворотная дневная свеча вверх" if is_long else "Разворотная дневная свеча вниз"
    if any(
        k in st
        for k in (
            "squeeze",
            "vcp",
            "nr7",
            "nr4",
            "_ib_",
            "inside",
            "coil",
            "atrl",
            "prkl",
            "gk",
            "yz",
            "vov",
            "crr",
            "comp",
            "clvc",
            "rcr",
            "iw5",
            "svr",
            "pk5",
        )
    ):
        return "Выход вверх из сжатия цены" if is_long else "Выход вниз из сжатия цены"
    return "Продолжение восходящего тренда" if is_long else "Развитие нисходящего тренда"


def humanize_swing_setup_ru(cand: SwingCandidate) -> str:
    """Build a natural, jargon-free 1–2 sentence Russian explanation of a daily SWING setup."""
    st = (cand.signal_type or "").strip().lower()
    is_long = _infer_swing_is_long(st, cand.direction)
    raw_blob = " ".join(
        (
            SWING_SIGNAL_LABELS_RU.get(cand.signal_type, ""),
            " ".join(cand.confluence_reasons_ru),
        )
    ).lower()

    if "nvi_pvi" in st:
        lead = (
            "На дневном графике ослабевает поддержка как в активные, так и в спокойные торговые дни — "
            "продажи усиливаются со стороны и крупных участников, и розничных трейдеров."
        )
    elif "_oi_" in st or "positioning_crowding" in st:
        if any(k in st for k in ("crowd", "retail_trap", "rlz", "rl60", "lspread", "ls60", "lsp60", "rl_")):
            lead = (
                "На срочном рынке накопился заметный перевес позиций частных трейдеров, "
                "а цена начала разворачиваться против толпы."
                if is_long
                else "На срочном рынке частные трейдеры слишком активно ставят на рост, "
                "а цена теряет импульс и разворачивается вниз."
            )
        else:
            lead = (
                "Крупные участники срочного рынка набирают позиции в рост, "
                "и дневная структура цены подтверждает выход вверх."
                if is_long
                else "Крупные участники срочного рынка смещаются в продажи, "
                "и дневной график подтверждает ослабление инструмента."
            )
    elif "double_bottom" in st or "wbot" in st:
        lead = "После двух тестов поддержки цена уверенно пробила линию шеи вверх — формируется разворот в рост."
    elif "double_top" in st:
        lead = "Покупатели дважды не смогли обновить максимум, и цена ушла ниже поддержки — формируется разворот вниз."
    elif "triangle" in st or "dtri" in st:
        lead = (
            "После длительного сужения диапазона покупатели прорвали верхнюю границу треугольника."
            if is_long
            else "После сужения колебаний продавцы продавили нижнюю границу треугольника."
        )
    elif "htf" in st:
        lead = "После сильного импульса вверх и короткой консолидации цена снова выходит на продолжение роста."
    elif any(k in st for k in ("darvas", "rect", "shelf", "clshelf")):
        lead = (
            "Инструмент долго держался в узком боковом коридоре и теперь выходит вверх к новым уровням."
            if is_long
            else "Инструмент не удержал нижнюю границу боковой полки — инициатива перешла к продавцам."
        )
    elif any(
        k in st
        for k in ("sfp", "spring", "upthrust", "failed_break", "bwick", "uwick", "_fail", "trap", "gap_dn_hv", "sweep")
    ):
        lead = (
            "Короткий прокол минимума быстро выкупили — продавцам не удалось закрепиться ниже, вероятен отскок вверх."
            if is_long
            else "Попытка пробить максимум не удержалась: цену быстро вернули вниз, что указывает на ловушку для покупателей."
        )
    elif "rs_leader" in st:
        lead = "Бумага выглядит заметно сильнее широкого рынка и пробивает локальные максимумы на опережение."
    elif "rs_laggard" in st or "rs_pb" in st:
        lead = "Бумага заметно отстаёт от широкого рынка: слабые попытки отскока снова выкупаются продавцами."
    elif "relative_value_parity" in st:
        lead = (
            "Цена сильно отстала от связанного ориентира — ожидается догоняющее движение вверх."
            if is_long
            else "Цена оторвалась слишком высоко от связанного ориентира — ожидается возвратное снижение."
        )
    elif any(k in st for k in ("nvi_pvi", "obv", "vpt", "mfi", "cmf", "kvo", "efi", "vwrsi", "vwroc", "svi", "vsa", "svip", "svim")):
        lead = (
            "Баланс объёмов разворачивается в пользу покупателей — спрос постепенно перехватывает контроль над ценой."
            if is_long
            else "Денежный поток и баланс объёмов смещаются к продавцам — давление на котировки усиливается."
        )
    elif any(
        k in st
        for k in (
            "bull_eng",
            "bear_eng",
            "hammer",
            "shoot",
            "hang_man",
            "mstar",
            "evstar",
            "piercing",
            "dark_cloud",
            "_dc_",
            "twzr",
            "harami",
            "doji",
        )
    ):
        lead = (
            "На дневном графике после снижения сформировалась разворотная свеча с признаками возврата покупателей."
            if is_long
            else "На дневном графике после подъёма сформировалась разворотная свеча с признаками фиксации и продаж."
        )
    elif any(
        k in st
        for k in (
            "squeeze",
            "vcp",
            "nr7",
            "nr4",
            "_ib_",
            "inside",
            "coil",
            "atrl",
            "prkl",
            "gk",
            "yz",
            "vov",
            "crr",
            "comp",
            "clvc",
            "rcr",
            "iw5",
            "svr",
            "pk5",
        )
    ):
        lead = (
            "После периода затишья и узких колебаний цена выходит вверх — волатильность начинает расширяться."
            if is_long
            else "После периода сжатия и узкого коридора цена пробивается вниз на растущей амплитуде."
        )
    else:
        lead = (
            "На дневном графике сохраняется восходящий тренд, и текущий импульс даёт точку входа по движению."
            if is_long
            else "На дневном графике сохраняется давление продавцов — структура подтверждает развитие снижения."
        )

    confirm = ""
    if "нижних" in raw_blob and "диапазон" in raw_blob:
        confirm = "День закрылся у нижнего края диапазона."
    elif "верхних" in raw_blob and "диапазон" in raw_blob:
        confirm = "День закрылся у верхнего края диапазона."
    elif any(k in raw_blob for k in ("сухой", "низким объём", "пониженн")):
        confirm = "Движение проходит на спокойных объёмах без заметного встречного сопротивления."
    elif any(k in raw_blob for k in ("объёме ≥", "объём ≥", "повышенн", "всплеск", "_hv")):
        confirm = "Сигнал подтверждён повышенным торговым объёмом."
    elif "⚠️ юрлица сокращают" not in raw_blob and "юрлица сокращают шорт" in raw_blob:
        confirm = "Крупные участники срочного рынка сокращают шорт относительно 60-дневной нормы."
    elif "⚠️ юрлица сокращают" not in raw_blob and "юрлица сокращают лонг" in raw_blob:
        confirm = "Крупные участники срочного рынка сокращают лонг относительно 60-дневной нормы."
    elif "по юрлицам" in raw_blob:
        confirm = "Крупные участники срочного рынка стоят в ту же сторону."

    return f"{lead} {confirm}".strip()


def humanize_swing_positioning_ru(raw_note: str, direction: str = "") -> str:
    """Convert raw MOEX positioning badge string into clear, jargon-free Russian prose."""
    text = (raw_note or "").strip()
    if not text:
        return ""
    m = re.search(
        r"физ\s+(\d+)%\s+лонг\s*·\s*юр\s+нетто\s+(лонг|шорт|нейтр\.?)",
        text,
        flags=re.IGNORECASE,
    )
    if not m:
        cleaned = re.sub(r"\s*\(?\s*Z[₆0]+\s*[+−-]?\d*(?:[.,]\d+)?\s*\)?", "", text)
        cleaned = cleaned.lstrip("👥 ").strip()
        return sanitize_swing_prose_ru(cleaned)

    retail_pct = int(m.group(1))
    jur_side = m.group(2).lower()
    if jur_side.startswith("лонг"):
        jur_phrase = "крупные участники (юрлица) держат чистый лонг"
    elif jur_side.startswith("шорт"):
        jur_phrase = "крупные участники (юрлица) держат чистый шорт"
    else:
        jur_phrase = "позиции крупных участников (юрлиц) близки к нейтральным"

    low = text.lower()
    dir_norm = (direction or "").strip().lower()
    has_dir = dir_norm in {"long", "buy", "short", "sell"}
    is_long = _infer_swing_is_long("", direction)
    abs_opposed = has_dir and (
        (is_long and jur_side.startswith("шорт"))
        or (not is_long and jur_side.startswith("лонг"))
    )
    abs_aligned = has_dir and (
        (is_long and jur_side.startswith("лонг"))
        or (not is_long and jur_side.startswith("шорт"))
    )

    if "⚠️ юрлица сокращают" in low or "против юрлиц" in low:
        if abs_aligned:
            tail = (
                "но юрлица сокращают длинные позиции относительно 60-дневной нормы — важно строго соблюдать стоп"
                if jur_side.startswith("лонг")
                else "но юрлица сокращают короткие позиции относительно 60-дневной нормы — важно строго соблюдать стоп"
            )
        else:
            tail = "сигнал идёт против позиции юрлиц — важно строго соблюдать стоп"
    elif "юрлица сокращают шорт" in low or (
        "по юрлицам" in low and abs_opposed and jur_side.startswith("шорт")
    ):
        tail = "но их шорт заметно ниже 60-дневной нормы (юрлица сокращают короткие позиции — сдвиг в пользу лонга)"
    elif "юрлица сокращают лонг" in low or (
        "по юрлицам" in low and abs_opposed and jur_side.startswith("лонг")
    ):
        tail = "но их лонг заметно ниже 60-дневной нормы (юрлица сокращают длинные позиции — сдвиг в пользу шорта)"
    elif "по юрлицам" in low:
        tail = "сигнал направлен в сторону крупного капитала"
    elif "против перевеса толпы" in low:
        tail = "сигнал направлен против перевеса розничных трейдеров"
    else:
        tail = (
            "учитывайте перевес участников при входе"
            if abs_opposed
            else "фон позиций поддерживает направление идеи"
        )
    sep = ", " if tail.startswith("но ") else " — "
    return f"На Мосбирже {jur_phrase}, а {retail_pct}% физлиц стоят в лонге{sep}{tail}."


def resolve_swing_win_rate_pct(
    stats_map: Mapping[str, object] | None,
    *,
    signal_type: str,
    instrument_id: str = "",
    min_class_samples: int = 5,
) -> float | None:
    """Resolve SWING win rate preferring class-scoped stats, then cross-class aggregate."""
    if not isinstance(stats_map, Mapping):
        return None
    st = (signal_type or "").strip()
    if not st:
        return None
    class_code = instrument_id.split("_", maxsplit=1)[1].upper() if "_" in instrument_id else ""
    cls_key = f"{st}@{class_code}" if class_code else ""

    def _parse(entry: object, *, min_n: int) -> float | None:
        if not isinstance(entry, Mapping):
            return None
        try:
            n = int(entry.get("n") or 0)  # type: ignore[arg-type]
            wr = float(entry.get("win_rate_pct"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return None
        if n < min_n or not (0.0 <= wr <= 100.0):
            return None
        return wr

    if cls_key:
        wr_cls = _parse(stats_map.get(cls_key), min_n=min_class_samples)
        if wr_cls is not None:
            return wr_cls
    wr_all = _parse(stats_map.get(st), min_n=1)
    if wr_all is not None:
        return wr_all
    if cls_key:
        return _parse(stats_map.get(cls_key), min_n=1)
    return None


def format_swing_signal_html(
    cand: SwingCandidate,
    *,
    ticker_terminal_url: str = "",
    instrument_page_url: str = "",
    web_terminal_url: str = _DEFAULT_WEB_TERMINAL_URL,
    llm_context_ru: str = "",
    positioning_note_ru: str = "",
    external_context_ru: str = "",
    idea_summary_ru: str = "",
    reasons_html: str = "",
    risk_summary_ru: str = "",
    win_rate_pct: float | None = None,
) -> str:
    """Render a clean, jargon-free SWING Telegram HTML card matching Intraday formatting."""
    t_esc = html.escape(format_display_ticker(cand.ticker))
    term_href = html.escape(ticker_terminal_url or web_terminal_url, quote=True)
    wterm_href = html.escape(web_terminal_url, quote=True)
    inv_href = html.escape(instrument_page_url or web_terminal_url, quote=True)

    is_long = cand.direction.strip().lower() == "long"
    dir_ru = "ЛОНГ" if is_long else "ШОРТ"
    win_ru = cand.holding_window_ru.strip()
    badge_ru = f"{dir_ru} · Свинг {win_ru}" if win_ru else f"{dir_ru} · Свинг"

    sign = 1.0 if is_long else -1.0
    base = cand.entry_mid if cand.entry_mid > 0 else 1.0
    tp1_pct = ((cand.tp1_price - base) / base) * 100.0 * sign
    tp2_pct = ((cand.tp2_price - base) / base) * 100.0 * sign
    stop_pct = ((cand.stop_price - base) / base) * 100.0 * sign

    header_block = (
        f'<a href="{term_href}"><b>{t_esc}</b></a> · <b>{html.escape(badge_ru)}</b>\n'
        f'<b>Терминал:</b> <a href="{wterm_href}">tbank.ru/terminal</a> · <a href="{inv_href}">карточка инструмента</a>'
    )

    idea_text = sanitize_swing_prose_ru(idea_summary_ru) or humanize_swing_setup_ru(cand)
    blocks: list[str] = [header_block, f"• <b>Суть:</b> {html.escape(idea_text)}"]

    if abs(cand.entry_high - cand.entry_low) < 1e-9:
        entry_line = f"• <b>Вход:</b> около <code>{cand.entry_mid:g}</code>"
    else:
        entry_line = (
            f"• <b>Вход:</b> <code>{cand.entry_low:g}–{cand.entry_high:g}</code> "
            f"(ориентир <code>{cand.entry_mid:g}</code>)"
        )
    levels_block = "\n".join(
        (
            entry_line,
            (
                f"• <b>Цели:</b> 1-я <code>{cand.tp1_price:g}</code> ({signed_float(tp1_pct, 1)}%, стоп в безубыток) "
                f"· 2-я <code>{cand.tp2_price:g}</code> ({signed_float(tp2_pct, 1)}%)"
            ),
            (
                f"• <b>Стоп:</b> <code>{cand.stop_price:g}</code> ({signed_float(stop_pct, 1)}%) "
                f"· потенциал/риск <b>{cand.risk_reward:.1f} : 1</b>"
            ),
        )
    )
    blocks.append(levels_block)

    if win_rate_pct is not None and 0.0 <= float(win_rate_pct) <= 100.0:
        blocks.append(f"📊 <b>Винрейт:</b> {float(win_rate_pct):.0f}%")

    if positioning_note_ru.strip():
        pos_human = humanize_swing_positioning_ru(positioning_note_ru, cand.direction)
        if pos_human:
            blocks.append(f"• <b>Крупные игроки:</b> {html.escape(pos_human)}")

    if external_context_ru.strip():
        ext_lines: list[str] = []
        for raw_ln in external_context_ru.splitlines():
            ln = raw_ln.strip()
            if not ln:
                continue
            if ":" in ln:
                head, rest = ln.split(":", 1)
                idx = 0
                while idx < len(head) and not head[idx].isalnum():
                    idx += 1
                prefix = head[:idx]
                label = head[idx:]
                if label.strip():
                    ext_lines.append(f"{html.escape(prefix)}<b>{html.escape(label)}:</b>{html.escape(rest)}")
                    continue
            ext_lines.append(html.escape(ln))
        if ext_lines:
            blocks.append("\n".join(ext_lines))

    if reasons_html.strip():
        blocks.append(f"• <b>Причины:</b> {reasons_html.strip()}")
    elif llm_context_ru.strip():
        blocks.append(f"• <b>Причины:</b> {html.escape(sanitize_swing_prose_ru(llm_context_ru))}")

    carry_clean = humanize_swing_carry_note_ru(cand.ticker, cand.instrument_id, cand.carry_note_ru)
    risk_clean = sanitize_swing_prose_ru(risk_summary_ru)
    if risk_clean and carry_clean:
        blocks.append(f"• <b>Риск:</b> {html.escape(risk_clean)} {html.escape(carry_clean)}")
    elif risk_clean:
        blocks.append(f"• <b>Риск:</b> {html.escape(risk_clean)}")
    elif carry_clean:
        blocks.append(f"• <b>Удержание:</b> {html.escape(carry_clean)}")

    return "\n\n".join(blocks)


def is_active_swing_realized(
    active: ActiveSwingState,
    *,
    current_price: float,
    followup_status: str = "",
) -> str | None:
    """Return terminal status ('WORKED_OUT' | 'INVALIDATED') if an active SWING finished, else None."""
    st_norm = (followup_status or "").strip().upper()
    if st_norm in {"WORKED_OUT", "INVALIDATED"}:
        return st_norm
    if current_price <= 0.0:
        return None
    if active.direction == "long":
        if active.tp2_price > 0.0 and current_price >= active.tp2_price:
            return "WORKED_OUT"
        if active.stop_price > 0.0 and current_price <= active.stop_price:
            return "INVALIDATED"
    elif active.direction == "short":
        if active.tp2_price > 0.0 and current_price <= active.tp2_price:
            return "WORKED_OUT"
        if active.stop_price > 0.0 and current_price >= active.stop_price:
            return "INVALIDATED"
    return None


def decide_swing_position_action(
    active: ActiveSwingState | None,
    candidate: SwingCandidate,
) -> str:
    """Decide whether a new SWING candidate should OPEN, SKIP_ACTIVE, or REVERSE an active setup."""
    if active is None:
        return "OPEN"
    if candidate.direction == active.direction:
        return "SKIP_ACTIVE"
    if candidate.confluence_score >= active.confluence_score:
        return "REVERSE"
    return "SKIP_ACTIVE"


def format_swing_reversal_close_html(
    active: ActiveSwingState,
    *,
    new_candidate: SwingCandidate,
    current_price: float,
) -> str:
    """Render concise Russian HTML reply closing an active SWING due to an opposite signal."""
    t_esc = html.escape(format_display_ticker(active.ticker))
    old_ru = "ЛОНГ" if active.direction == "long" else "ШОРТ"
    new_ru = "ЛОНГ" if new_candidate.direction == "long" else "ШОРТ"
    sign = 1.0 if active.direction == "long" else -1.0
    px = current_price if current_price > 0.0 else new_candidate.entry_mid
    pnl_pct = ((px - active.entry_mid) / active.entry_mid) * 100.0 * sign if active.entry_mid > 0.0 else 0.0
    return (
        f"🔁 <b>{t_esc} · {old_ru} закрыт по развороту</b>\n"
        f"Вход: <code>{active.entry_mid:g}</code> → текущая: <code>{px:g}</code> "
        f"(<b>{signed_float(pnl_pct, 2)}%</b>)\n"
        f"Причина: появился встречный SWING ({new_ru}) сопоставимой или большей силы."
    )
