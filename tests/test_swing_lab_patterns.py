"""Tests for Swing Pattern Lab detector registry and discovered Track 1+3 detectors."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import pairwise

import httpx

from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
    SWING_LAB_BENCHMARK_DETECTORS,
    SWING_LAB_DETECTORS,
    SWING_LAB_POSITIONING_DETECTORS,
    SWING_LAB_SHADOW_SIGNAL_TYPES,
    detect_swing_ac1_20_15_h20_s50_long,
    detect_swing_adx_comp_diflip_mid_short,
    detect_swing_adx_comp_diflip_short,
    detect_swing_allig_mouth_short,
    detect_swing_alma_x10_30_short,
    detect_swing_ao_saucer_crypto_short,
    detect_swing_ao_twin_peaks_short,
    detect_swing_aroon20_dn_hv120_short,
    detect_swing_atrl80_bear_eng_hv10_short,
    detect_swing_atrl80_grn_red_hv12_short,
    detect_swing_atrl80_red_hv15_short,
    detect_swing_atrl80_tr13_crypto_short,
    detect_swing_bb_kc_squeeze_short,
    detect_swing_bear_wick20_hv10_short,
    detect_swing_ben_prevl_s50_crypto_short,
    detect_swing_bf_comp80_hv10_bear_eng_short,
    detect_swing_bf_comp80_hv15_hang_man_short,
    detect_swing_body_comp5_exp15_short,
    detect_swing_bop_shift_short,
    detect_swing_bwick20_grn_short,
    detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long,
    detect_swing_cb20_85_80_hv10_r2p_red_crypto_short,
    detect_swing_cc_park15_r115_crypto_short,
    detect_swing_cks8_brk_short,
    detect_swing_clenow_r2_pb_short,
    detect_swing_clshelf6_dry100_s50_short,
    detect_swing_clv2_w60_z125_r3p_red_crypto_short,
    detect_swing_clvc15_75_dry80_nr7_red_crypto_short,
    detect_swing_clvc80_hv15_hi5_fail_short,
    detect_swing_cmo20_xm20_hv120_short,
    detect_swing_connors_rsi2_90_prevconf_short,
    detect_swing_connors_rsi3_ob_short,
    detect_swing_copp5_turn_dn_hv120_short,
    detect_swing_cpoc_va20_dn_l8_kt35_short,
    detect_swing_cpoc_va20_mig_crypto_long,
    detect_swing_crr15_comp_crypto_short,
    detect_swing_cvi_exp_brk_crypto_long,
    detect_swing_darvas5_s50_short,
    detect_swing_dem14_x45_hv120_short,
    detect_swing_donchian_pb_short,
    detect_swing_dtri_cl_hv120_short,
    detect_swing_efi13_zero_cross_short,
    detect_swing_er20_crypto_brk_short,
    detect_swing_er28_pb3_short,
    detect_swing_fib50_fail_d90_short,
    detect_swing_fib618_30_hv10_crypto_short,
    detect_swing_g2_uwick40_vr08_s50_crypto_short,
    detect_swing_gann3_sma50_short,
    detect_swing_gap_dn_hv15_grn_short,
    detect_swing_gk80_2grn_red_dry80_crypto_short,
    detect_swing_grn_lo20_cp60_nolw_hv08_short,
    detect_swing_hi40_vdu5_crypto_long,
    detect_swing_htf_p25_f10_long,
    detect_swing_hurst_pb_down_short,
    detect_swing_hv_bnc2_trig120_s50_short,
    detect_swing_hv_brk5_v18_s50_short,
    detect_swing_hvcoil5_lh_s50_short,
    detect_swing_ib_dn_atr_lo_short,
    detect_swing_ichi_cloud_brk_crypto_short,
    detect_swing_id_nr4_expansion_short,
    detect_swing_ifish5_os_ols_crypto_long,
    detect_swing_iqr10_mfi14_hv120_short,
    detect_swing_itrend_pb_short,
    detect_swing_iw5_brk_s50_short,
    detect_swing_kflip40_10_vr08_long,
    detect_swing_kpause20_7_short,
    detect_swing_kt20_m35_clsh5_short,
    detect_swing_kurt30_hi2_short,
    detect_swing_kvo_sig_dn_ols_short,
    detect_swing_lab_candidates,
    detect_swing_linreg_chan_rev_short,
    detect_swing_mad10_cmf20_m05_hv120_short,
    detect_swing_mad10_dim_hv120_short,
    detect_swing_mass_bulge_efi_short,
    detect_swing_ml_confluence5_short,
    detect_swing_ml_exhaustion_lr_short,
    detect_swing_mmd_20_10_vdu_short,
    detect_swing_mmd_cl_hv120_short,
    detect_swing_nr4_churn_s50_long,
    detect_swing_nr4_vdu85_s50_long,
    detect_swing_nr7_context_break_short,
    detect_swing_nvi_pvi_conf_short,
    detect_swing_obv_brk20_mid_short,
    detect_swing_obv_div_hv120_crypto_long,
    detect_swing_oi_crowd_z_rev_short,
    detect_swing_oi_djnz5_m10_gap_up04_dry80_short,
    detect_swing_oi_djnz5_p10_doip_2grn_red_long,
    detect_swing_oi_djnz7_inside_red_hi_short,
    detect_swing_oi_djur_surge_short,
    detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long,
    detect_swing_ch160_bfc20_85_mstar_long,
    detect_swing_cb15_75_90_hv10_red_grn_crypto_long,
    detect_swing_cr20_90_70_piercing_long,
    detect_swing_ch175_rngc20_85_hang_man_short,
    detect_swing_br20_90_90_dry80_bear_eng_crypto_short,
    detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long,
    detect_swing_gapc20_80_bf90_hv10_hang_man_short,
    detect_swing_kul20_m02_hv10_ib_red_crypto_short,
    detect_swing_svi10_p35_dry85_piercing_long,
    detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short,
    detect_swing_acp05_20_dry90_maru_red_crypto_short,
    detect_swing_svi20_p45_dry95_cc90_bear_eng_short,
    detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long,
    detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short,
    detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short,
    detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long,
    detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long,
    detect_swing_svi25_p30_dry80_gc85_dc_short,
    detect_swing_acp20_30_doji_r3n_crypto_long,
    detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long,
    detect_swing_clvs10_m20_dry80_rc90_dc_short,
    detect_swing_kt15_m50_dry80_cc90_out_grn_long,
    detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long,
    detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long,
    detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short,
    detect_swing_svi25_p40_hv09_gc80_hi5_fail_short,
    detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short,
    detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long,
    detect_swing_rz20_m10_hang_man_crypto_short,
    detect_swing_oi_ls60_m150_svi15_m30_maru_red_short,
    detect_swing_amiz30_ge15_gc80_dc_short,
    detect_swing_pf20_le30_dry80_rc90_shoot_short,
    detect_swing_alt15_ge65_hv09_cc90_ib_red_short,
    detect_swing_sr20_p75_out_grn_crypto_long,
    detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long,
    detect_swing_ami_ge125_dry95_bull_eng_crypto_long,
    detect_swing_amir20_ge120_cc90_piercing_long,
    detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short,
    detect_swing_rvc15_m45_dry85_rc90_2grn_red_short,
    detect_swing_rvc15_m45_hv09_rc90_2red_grn_long,
    detect_swing_rz30_p08_dry95_evstar_crypto_short,
    detect_swing_srngi15_m20_dry95_hammer_crypto_long,
    detect_swing_srngi15_p15_hv10_maru_red_crypto_short,
    detect_swing_svi30_p25_hv09_rc90_hang_man_short,
    detect_swing_svi30_p35_bf90_ib_grn_long,
    detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long,
    detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long,
    detect_swing_rvc20_p55_dry80_gc85_ib_grn_long,
    detect_swing_sbim25_p40_cc90_nr7_grn_long,
    detect_swing_svim20_m35_dry85_dc_short,
    detect_swing_udvr15_le80_bf90_ib_red_crypto_short,
    detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long,
    detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short,
    detect_swing_vwclv25_p15_hv09_cc90_shoot_short,
    detect_swing_svim25_p50_hv10_rc90_2red_grn_long,
    detect_swing_er20_ge45_dry80_cc90_out_grn_long,
    detect_swing_svim20_p20_dry85_brk5_grn_crypto_long,
    detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short,
    detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short,
    detect_swing_preff15_ge35_bf90_grn_red_short,
    detect_swing_cvc25_p25_hv10_cc90_dc_short,
    detect_swing_er25_ge40_hv09_bf90_nr7_red_short,
    detect_swing_ulasym20_p45_dry95_hang_man_crypto_short,
    detect_swing_svim15_p20_hv09_doji_r2n_crypto_long,
    detect_swing_rskew15_p40_hv09_rc90_ib_red_short,
    detect_swing_cvc25_p25_dry85_piercing_long,
    detect_swing_rskew20_m40_dry80_bf90_bull_eng_long,
    detect_swing_preff12_le12_hv10_gc80_nr7_red_short,
    detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short,
    detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short,
    detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short,
    detect_swing_vslp20_p40_dry85_gc80_maru_grn_long,
    detect_swing_vslp20_p25_dry85_rc90_bull_eng_long,
    detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short,
    detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long,
    detect_swing_ulv15_p12_dry95_bear_eng_crypto_short,
    detect_swing_vcv15_ge105_dry80_evstar_short,
    detect_swing_clvac20_ge15_hv09_rc90_shoot_short,
    detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long,
    detect_swing_rskew15_m40_hv10_gc80_shoot_short,
    detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long,
    detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long,
    detect_swing_clvac25_ge30_rc90_ib_grn_long,
    detect_swing_retac20_le25_dry80_gc85_shoot_short,
    detect_swing_vwsk20_p40_dry80_bf90_out_grn_long,
    detect_swing_retac20_ge25_rc90_out_grn_long,
    detect_swing_retac20_le25_nr7_red_crypto_short,
    detect_swing_retac15_ge10_dry95_mstar_crypto_long,
    detect_swing_srun20_p110_rc90_nr7_red_short,
    detect_swing_retac15_le25_dry80_gc80_piercing_long,
    detect_swing_gkp20_ge120_dry80_hi5_fail_short,
    detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long,
    detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short,
    detect_swing_gkp15_le94_hv10_cc90_ib_grn_long,
    detect_swing_vac15_le30_gc80_ib_grn_long,
    detect_swing_srun25_m110_hv09_gc80_brk5_grn_long,
    detect_swing_imp20_m30_dry85_gc80_hammer_long,
    detect_swing_imp15_p10_hv10_ib_grn_crypto_long,
    detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long,
    detect_swing_vwz20_p130_dry95_mstar_crypto_long,
    detect_swing_imp25_p15_hv09_nr7_red_short,
    detect_swing_vr3_20_ge135_hv09_shoot_short,
    detect_swing_vr3_15_ge135_dry80_cc90_shoot_short,
    detect_swing_gkpr15_le92_dry80_bf90_grn_red_short,
    detect_swing_vr3_15_le65_hv10_rc90_hammer_long,
    detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short,
    detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long,
    detect_swing_bvc20_le20_hv10_cc90_bull_eng_long,
    detect_swing_bvc15_le15_dry80_cc90_bull_eng_long,
    detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long,
    detect_swing_rsk15_le20_hv10_cc90_mstar_long,
    detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long,
    detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long,
    detect_swing_brc15_ge48_hv09_gc85_hang_man_short,
    detect_swing_gds15_ge68_dry85_bf90_dc_short,
    detect_swing_brc15_ge45_hv10_shoot_crypto_short,
    detect_swing_brc20_le00_hv10_rc90_doji25_r3p_short,
    detect_swing_brc20_lem10_hv09_cc90_2red_grn_long,
    detect_swing_riqr20_ge90_dry80_gc80_nr7_red_short,
    detect_swing_pccz15_lem140_dry85_cc90_nr7_grn_long,
    detect_swing_rac2_20_lem25_dry85_cc90_nr7_grn_long,
    detect_swing_sbvs15_lem60_dry85_bf90_bear_harami_short,
    detect_swing_vr3q20_le20_hv10_doji30_r5p_crypto_short,
    detect_swing_brc25_ge30_hv09_rc90_hammer_crypto_long,
    detect_swing_rac2_20_ge30_hv09_hammer_crypto_long,
    detect_swing_bva15_ge20_dry80_rc90_maru_grn_long,
    detect_swing_drs20_le42_hv10_cc90_out_grn_long,
    detect_swing_rac2_25_ge25_hv10_rc90_maru_grn_long,
    detect_swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short,
    detect_swing_clva2_25_lem20_dry85_rc90_hi10_fail_short,
    detect_swing_hlmm25_le76_dry80_grn_red_short,
    detect_swing_riqr20_ge95_dry85_rc90_hang_man_short,
    detect_swing_bva18_lem25_dry95_maru_red_crypto_short,
    detect_swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long,
    detect_swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long,
    detect_swing_oi_ls60_m075_drs25_ge60_maru_grn_long,
    detect_swing_oi_ls60_m100_clvs12_ge50_maru_grn_long,
    detect_swing_clvmm20_lem22_dry85_cc90_ib_grn_long,
    detect_swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long,
    detect_swing_bva15_ge20_cc90_nr7_grn_long,
    detect_swing_bva15_ge32_bf90_out_grn_long,
    detect_swing_clvmm25_ge22_dry80_rc90_hang_man_short,
    detect_swing_clvmm15_ge22_dry80_rc90_ib_red_short,
    detect_swing_rkurt25_lem80_dry85_rc90_hang_man_short,
    detect_swing_drs25_le34_hv09_rc90_doji30_r5p_short,
    detect_swing_bva20_lem32_dry80_cc90_twzr_top_short,
    detect_swing_rcv20_ge55_evstar_crypto_short,
    detect_swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long,
    detect_swing_oi_jn60_m075_hlmm25_le76_grn_red_short,
    detect_swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long,
    detect_swing_oi_rl60_m100_drs25_ge58_shoot_short,
    detect_swing_clvmm25_lem22_rc90_out_grn_long,
    detect_swing_arac2_15_ge22_hv10_rc90_twzr_bot_long,
    detect_swing_urask20_ge25_dry85_gc80_brk5_grn_long,
    detect_swing_gvc25_lem20_cc90_mstar_long,
    detect_swing_bsent20_le78_rc90_maru_grn_long,
    detect_swing_urask15_lem25_hv10_dc_short,
    detect_swing_wis15_ge38_dc_short,
    detect_swing_wis25_le22_dry85_gc80_hang_man_short,
    detect_swing_wis15_ge38_dry80_bf90_bear_eng_short,
    detect_swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short,
    detect_swing_hiqrs12_ge140_hv09_bear_harami_crypto_short,
    detect_swing_lws20_ge90_rc90_doji30_r5n_crypto_long,
    detect_swing_rcv15_le38_rc90_nr7_red_crypto_short,
    detect_swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short,
    detect_swing_oi_jn60_p125_pgkd25_le05_maru_red_short,
    detect_swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short,
    detect_swing_bsent20_ge99_hv10_out_grn_long,
    detect_swing_baac2_20_lem30_dry85_rc90_maru_grn_long,
    detect_swing_vwclv25_ge66_piercing_long,
    detect_swing_hiqrs20_ge152_dry85_cc90_brk5_grn_long,
    detect_swing_rmadz15_lem67_dry85_bf90_maru_grn_long,
    detect_swing_lws15_le06_hv10_cc90_evstar_short,
    detect_swing_urask25_lem15_dry85_rc90_ib_red_short,
    detect_swing_wis20_le25_hv09_cc90_hi5_fail_short,
    detect_swing_uwsk25_ge95_dry85_bf90_out_red_short,
    detect_swing_dbs20_ge72_bf90_shoot_short,
    detect_swing_baac2_15_lem36_dry85_gc85_evstar_short,
    detect_swing_hiqrs20_ge146_dry90_twzr_top_crypto_short,
    detect_swing_cvc15_ge16_dry80_twzr_bot_crypto_long,
    detect_swing_gvc20_ge19_dry105_bear_harami_crypto_short,
    detect_swing_oi_rl60_p100_arac2_20_gem01_nr7_red_short,
    detect_swing_oi_jn60_p075_gvc25_lem14_mstar_long,
    detect_swing_brsk20_ge31_hv09_piercing_long,
    detect_swing_trmz20_ge85_cc90_hv10_ib_grn_long,
    detect_swing_hiqrs25_le85_cc90_dry85_maru_red_short,
    detect_swing_baac2_15_ge21_dry85_hi5_fail_short,
    detect_swing_cgc15_ge38_gc85_dry85_out_red_short,
    detect_swing_ubs20_le12_rc90_dry85_ib_red_short,
    detect_swing_vwclv25_le43_bf90_evstar_short,
    detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long,
    detect_swing_oi_lsp60_m150_uwsk15_ge69_bull_eng_long,
    detect_swing_oi_rl60_m100_brsk25_lem05_nr7_red_short,
    detect_swing_oi_lsp60_p100_rmadz20_lem73_doji30_r5p_short,
    detect_swing_pyzr15_ge102_rc90_dry85_bull_harami_long,
    detect_swing_trcv25_le36_cc90_dry85_bull_harami_long,
    detect_swing_ulwc20_lem36_cc90_hv09_mstar_long,
    detect_swing_crac2_20_lem21_rc90_dry85_maru_red_short,
    detect_swing_hla2_15_ge15_hv09_nr7_red_short,
    detect_swing_ulwc20_lem29_bf90_dry85_shoot_short,
    detect_swing_trcv20_le34_dry85_hang_man_short,
    detect_swing_vbl1_15_lem14_bf90_dry85_brk5_red_short,
    detect_swing_bkurt15_gem77_dry85_hi10_fail_short,
    detect_swing_ubs20_le12_rc90_doji30_r5p_short,
    detect_swing_pyzr15_le88_cc90_dry85_2grn_red_short,
    detect_swing_trcv20_le40_dry95_bull_harami_crypto_long,
    detect_swing_oi_rl60_p075_ulwc20_lem18_hang_man_short,
    detect_swing_oi_jn60_m075_wis15_ge33_brk5_grn_long,
    detect_swing_rvl1_20_ge21_gc85_dry85_ib_grn_long,
    detect_swing_gbrs20_le37_cc90_hv09_hammer_long,
    detect_swing_rvl1_25_ge18_hv09_mstar_long,
    detect_swing_vbl1_15_lem03_cc90_hv09_bear_harami_short,
    detect_swing_bkurt20_gem81_cc90_hv09_hang_man_short,
    detect_swing_crac2_25_ge17_gc85_hv09_dc_short,
    detect_swing_rvl1_25_lem26_hv09_ib_red_short,
    detect_swing_hlsl15_le40_rc90_bear_harami_short,
    detect_swing_gbrs25_le40_rc90_hv09_shoot_short,
    detect_swing_vbl1_12_ge36_cc90_dry90_doji30_r5p_crypto_short,
    detect_swing_be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short,
    detect_swing_oi_jn60_m075_gbrs20_ge71_doji30_r5p_short,
    detect_swing_oi_lsp60_m150_udwd15_lem07_nr7_grn_long,
    detect_swing_gabsa1_25_lem20_gc85_dry85_out_grn_long,
    detect_swing_pe3_25_le83_rc90_dry85_bull_harami_long,
    detect_swing_wasc_25_lem21_rc90_dry85_lo5_fail_grn_long,
    detect_swing_be4b_25_ge98_hv09_nr7_red_short,
    detect_swing_lvsk_25_lem18_bf90_dry85_bear_eng_short,
    detect_swing_amiha1_20_lem25_cc90_ib_red_short,
    detect_swing_be4b_20_ge97_gc85_hang_man_short,
    detect_swing_dp5vc_25_ge34_cc90_evstar_short,
    detect_swing_pe3_25_le83_bf90_dry85_bear_harami_short,
    detect_swing_oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short,
    detect_swing_oi_rl60_m125_gabsa1_20_lem14_doji30_r5p_short,
    detect_swing_oi_rl60_m125_amiha1_20_gem01_nr7_red_short,
    detect_swing_amsk_12_le29_bc90_dry80_sweep10_grn_long,
    detect_swing_gabsa1_25_lem18_bc90_dry80_brk5_grn_long,
    detect_swing_clvrac1_20_lem27_cc90_dry80_piercing_long,
    detect_swing_bvl2_25_ge21_rc90_dry85_hang_man_short,
    detect_swing_amsk_20_ge118_gc85_dry85_bear_harami_short,
    detect_swing_gbrs_20_ge84_bf90_dry85_shoot_short,
    detect_swing_wasc_15_ge19_rc90_nr4_grn_crypto_long,
    detect_swing_wasc_30_ge12_dry105_out_grn_crypto_long,
    detect_swing_wrac1_10_ge20_dry105_hang_man_crypto_short,
    detect_swing_oi_jn60_p125_lvac2_15_lem07_nr4_grn_long,
    detect_swing_oi_rl60_m125_clvrac1_25_ge08_twzr_bot_long,
    detect_swing_oi_jn60_m075_rtr_15_le60_out_grn_long,
    detect_swing_oi_jn60_p075_lvac2_20_ge28_hang_man_short,
    detect_swing_oi_lsp60_m100_amiha1_20_ge07_shoot_short,
    detect_swing_vrl2_15_ge20_bc90_hv09_maru_grn_long,
    detect_swing_clvrac1_12_lem38_bc90_hv10_nr4_grn_long,
    detect_swing_vtsk_25_ge60_cc90_hv09_shoot_short,
    detect_swing_crl1_15_lem35_gc85_dry85_hang_man_short,
    detect_swing_rdsk_12_ge82_gc85_hv10_bear_harami_short,
    detect_swing_wdac2_20_ge11_gc85_dry80_evstar_short,
    detect_swing_dvkrt_25_lem79_hv10_out_grn_long,
    detect_swing_drdvl1_25_ge06_gc85_dry80_twzr_bot_long,
    detect_swing_bfsk_12_lem19_rc90_hv10_bull_harami_long,
    detect_swing_bftsl_25_lem16_gc85_hv10_mstar_long,
    detect_swing_dvkrt_25_ge172_gc85_dry85_nr7_red_short,
    detect_swing_bftsl_20_ge11_gc85_hv09_hang_man_short,
    detect_swing_arpos_12_le33_gc85_dry85_shoot_short,
    detect_swing_vfr_12_ge75_rc90_hv09_bear_harami_short,
    detect_swing_cssk_15_ge148_cc90_dry80_brk5_red_short,
    detect_swing_lwuul1_25_lem19_cc90_nr7_grn_crypto_long,
    detect_swing_midvr2_10_le64_dry80_nr4_grn_crypto_long,
    detect_swing_bftsl_25_ge17_dry90_ib_grn_crypto_long,
    detect_swing_wasc_20_ge14_dry90_bull_eng_crypto_long,
    detect_swing_drdvl1_10_lem42_cc90_hv10_bear_eng_crypto_short,
    detect_swing_drdvl1_25_lem21_bc90_hv09_hang_man_crypto_short,
    detect_swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long,
    detect_swing_bakurt_25_gem64_bc90_hv09_hi5_fail_short,
    detect_swing_inphl_25_le40_hv10_bull_eng_long,
    detect_swing_cstsl_20_lem23_rc90_dry80_out_grn_long,
    detect_swing_clvkrt_12_gem62_hv10_twzr_bot_long,
    detect_swing_clvtsl_12_ge44_gc85_hv10_nr7_grn_long,
    detect_swing_csac1_20_ge11_cc90_hv10_twzr_top_short,
    detect_swing_vqtail_25_ge207_rc90_hv09_hang_man_short,
    detect_swing_dvasy_20_lem31_hv09_shoot_short,
    detect_swing_inphl_15_ge60_bc90_hv09_dc_short,
    detect_swing_cstsl_12_ge21_gc85_hv10_evstar_short,
    detect_swing_cpe3_12_ge975_cc90_dry85_nr7_red_short,
    detect_swing_bdvt_20_ge70_bc90_dry80_sweep10_red_short,
    detect_swing_crl1_12_ge20_dry80_bear_harami_short,
    detect_swing_hlbfl1_15_lem35_hv09_bull_eng_crypto_long,
    detect_swing_dvasy_25_ge24_rc90_dry105_doji30_r5n_crypto_long,
    detect_swing_arac1_30_ge16_dry105_hammer_crypto_long,
    detect_swing_clvtsl_30_lem03_hv10_nr4_grn_crypto_long,
    detect_swing_bpe3_10_le74_dry90_brk5_red_crypto_short,
    detect_swing_uwlwl1_30_lem23_hv09_nr4_red_crypto_short,
    detect_swing_oi_rl60_m075_bdvt_25_le40_nr4_red_short,
    detect_swing_lv_se1_15_le121_bc90_dry80_mstar_long,
    detect_swing_uw_clv_l1_15_lem20_cc90_dry80_twzr_bot_long,
    detect_swing_lw_clv_l1_12_lem36_rc90_dry85_ib_grn_long,
    detect_swing_cs_spen_25_le79_cc90_dry85_sweep10_grn_long,
    detect_swing_uwpe3_12_le76_bc90_hv09_nr4_red_short,
    detect_swing_cs_clvl1_25_lem21_bc90_dry80_hang_man_short,
    detect_swing_cs_dvl1_25_lem23_rc90_dry80_doji30_r5p_short,
    detect_swing_cs_spen_25_ge91_dry85_bear_harami_short,
    detect_swing_bf_tp_12_le50_dry80_dc_short,
    detect_swing_uw_tp_15_ge77_bc90_hv09_hammer_crypto_long,
    detect_swing_jac_sk_15_ge64_dry105_brk5_grn_crypto_long,
    detect_swing_roc_spen_10_ge91_dry105_doji30_r5n_crypto_long,
    detect_swing_lr_ac3_15_lem19_bc90_hv09_shoot_crypto_short,
    detect_swing_oi_lsp60_p125_clv_ac3_25_lem093_hang_man_short,
    detect_swing_bvl2_12_ge28_cc90_hv09_nr4_red_short,
    detect_swing_gabsa1_25_ge13_dry90_bear_eng_short,
    detect_swing_wasc_25_ge12_hv09_nr4_grn_crypto_long,
    detect_swing_lvac2_30_ge30_hv10_maru_grn_crypto_long,
    detect_swing_clvrac1_10_lem41_dry90_shoot_crypto_short,
    detect_swing_vtsk_15_lem26_hv09_nr4_red_crypto_short,
    detect_swing_oi_jn60_p100_wrac1_20_lem13_hammer_long,
    detect_swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long,
    detect_swing_oi_jn60_m100_amsk_15_ge110_ib_red_short,
    detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short,
    detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short,
    detect_swing_oi_jn60_p100_svip20_bull_eng_long,
    detect_swing_oi_jn60_p075_ud10_ge125_shoot_short,
    detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short,
    detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short,
    detect_swing_oi_doi6_m05_vovpk75_hammer_short,
    detect_swing_oi_doi6_m05_vovpk75_ib_red_short,
    detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short,
    detect_swing_oi_doi7_p05_bf80_shoot_short,
    detect_swing_oi_dspread5_maru_grn_tr12_long,
    detect_swing_oi_dspread5_uwick10_red_long,
    detect_swing_oi_dspread7_coiled2_doji_short,
    detect_swing_oi_fsb_jn7_inside_doji_short,
    detect_swing_oi_jlsz_m10_2red_doji_short,
    detect_swing_oi_jlsz_m10_2red_ib_red_short,
    detect_swing_oi_jlsz_m10_bwick10_short,
    detect_swing_oi_jlsz_m10_nr7dn_short,
    detect_swing_oi_jnz_coiled2_s50_long,
    detect_swing_oi_jnz_m10_2red_grn_short,
    detect_swing_oi_jnz_m10_dc_pure_short,
    detect_swing_oi_jnz_m10_dry70_red_short,
    detect_swing_oi_jnz_m10_gu04_doji_short,
    detect_swing_oi_jnz_m10_ib_red_s50_short,
    detect_swing_oi_jnz_p10_gd04_recl_long,
    detect_swing_oi_lliq_jn5_grn_brk_long,
    detect_swing_oi_lspread20_vsa_no_dem_short,
    detect_swing_oi_lspread20_vsa_no_sup_short,
    detect_swing_oi_retail_trap_short,
    detect_swing_oi_rlz10_bwick10_short,
    detect_swing_oi_rlz10_gap_up04_dry80_short,
    detect_swing_oi_rlz10_gap_up04_hv10_short,
    detect_swing_oi_rlz10_lo20_fail_grn_short,
    detect_swing_oi_rlz10_nr7_grn_short,
    detect_swing_oi_rlz10_tr15_doji_short,
    detect_swing_ols20_snap_short,
    detect_swing_pb2_hv10_s50_crypto_short,
    detect_swing_pb_below_mid_short,
    detect_swing_pk5_20_lo75_s50_short,
    detect_swing_prkl80_out_red_hv10_short,
    detect_swing_prkl80_ttm15_tr13_red_short,
    detect_swing_rcr_hl_5_65_short,
    detect_swing_rect_bot_hv120_long,
    detect_swing_rect_top_tol06_short,
    detect_swing_rs80_ib_grn_np04_crypto_long,
    detect_swing_rs_pb_cont_short,
    detect_swing_runs25_m08_h15_long,
    detect_swing_shelf6_dry_s50_short,
    detect_swing_shelf6_dry_s75_crypto_long,
    detect_swing_skew20_neg_short,
    detect_swing_sma20_kiss_hv10_crypto_short,
    detect_swing_spear40_coiled2_s50_long,
    detect_swing_spring5_hv13_fade_crypto_short,
    detect_swing_starc20_up_brk_long,
    detect_swing_starc_sqz_up_long,
    detect_swing_supertrend_pb_short,
    detect_swing_svr5_20_lo70_dn_short,
    detect_swing_sw10_6_hv12_s50_crypto_short,
    detect_swing_sym_triangle_breakout_long,
    detect_swing_tax_bwick20_short,
    detect_swing_tfp_cl_hv120_short,
    detect_swing_tight_3bar_coil_short,
    detect_swing_tsi_rma30_zero_dn_short,
    detect_swing_ttm15_2grn_red_hv12_crypto_short,
    detect_swing_ttm15_3grn_red_crypto_short,
    detect_swing_ui14_q3_crypto_short,
    detect_swing_uwz90_r3_subavg_crypto_short,
    detect_swing_vcp_adr_crypto_brk_short,
    detect_swing_vdu3_dry80_s50_short,
    detect_swing_vdu20_hi40_hv120_long,
    detect_swing_vortex14_brk15_long,
    detect_swing_vovgk70_ttm15_brk_lo5_red_short,
    detect_swing_vovrs70_tr15_red_crypto_short,
    detect_swing_vpt_brk20_mid_short,
    detect_swing_vr2_10_exp_short,
    detect_swing_vsa_effort_no_res_short,
    detect_swing_vsa_hidsup_crypto_short,
    detect_swing_vwap10_pb_short,
    detect_swing_vwroc10_dn_hv120_short,
    detect_swing_vwrsi10_gap_m8_short,
    detect_swing_wbot_neck_dry_long,
    detect_swing_wcci14_zlr_short,
    detect_swing_yzttm15_grn_red_hv10_short,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
from tinvest_signal_engine.domain.signal_horizon import (
    SWING_SIGNAL_LABELS_RU,
    SWING_SIGNAL_TYPES,
)


def _weekdays(count: int, *, start: datetime | None = None) -> list[datetime]:
    cur = start or datetime(2026, 1, 5, 10, 0, tzinfo=UTC)  # Monday
    out: list[datetime] = []
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def _bars(n: int = 40) -> list[DailyBar]:
    dates = _weekdays(n)
    return [
        DailyBar(
            ts=dates[i],
            open=100.0 + i * 0.2,
            high=101.0 + i * 0.2,
            low=99.0 + i * 0.2,
            close=100.5 + i * 0.2,
            volume=1000.0,
        )
        for i in range(n)
    ]


def test_swing_lab_registry_metadata_and_monotonic_silence() -> None:
    expected = frozenset(
        {
            "swing_tight_3bar_coil_short",
            "swing_sym_triangle_breakout_long",
            "swing_nr7_context_break_short",
            "swing_id_nr4_expansion_short",
            "swing_linreg_chan_rev_short",
            "swing_clenow_r2_pb_short",
            "swing_donchian_pb_short",
            "swing_rs_pb_cont_short",
            "swing_pb_below_mid_short",
            "swing_oi_crowd_z_rev_short",
            "swing_oi_djur_surge_short",
            "swing_oi_retail_trap_short",
            "swing_ml_exhaustion_lr_short",
            "swing_ml_confluence5_short",
            "swing_vsa_effort_no_res_short",
            "swing_connors_rsi3_ob_short",
            "swing_bb_kc_squeeze_short",
            "swing_supertrend_pb_short",
            "swing_hurst_pb_down_short",
            "swing_connors_rsi2_90_prevconf_short",
            "swing_obv_brk20_mid_short",
            "swing_adx_comp_diflip_short",
            "swing_adx_comp_diflip_mid_short",
            "swing_mass_bulge_efi_short",
            "swing_vpt_brk20_mid_short",
            "swing_efi13_zero_cross_short",
            "swing_er20_crypto_brk_short",
            "swing_ichi_cloud_brk_crypto_short",
            "swing_vortex14_brk15_long",
            "swing_cvi_exp_brk_crypto_long",
            "swing_ifish5_os_ols_crypto_long",
            "swing_bop_shift_short",
            "swing_ao_saucer_crypto_short",
            "swing_ao_twin_peaks_short",
            "swing_vwap10_pb_short",
            "swing_allig_mouth_short",
            "swing_kvo_sig_dn_ols_short",
            "swing_vwrsi10_gap_m8_short",
            "swing_tsi_rma30_zero_dn_short",
            "swing_starc20_up_brk_long",
            "swing_nvi_pvi_conf_short",
            "swing_starc_sqz_up_long",
            "swing_wcci14_zlr_short",
            "swing_itrend_pb_short",
            "swing_alma_x10_30_short",
            "swing_cks8_brk_short",
            "swing_svr5_20_lo70_dn_short",
            "swing_gann3_sma50_short",
            "swing_vcp_adr_crypto_brk_short",
            "swing_ui14_q3_crypto_short",
            "swing_skew20_neg_short",
            "swing_kurt30_hi2_short",
            "swing_vr2_10_exp_short",
            "swing_er28_pb3_short",
            "swing_vsa_hidsup_crypto_short",
            "swing_pk5_20_lo75_s50_short",
            "swing_darvas5_s50_short",
            "swing_shelf6_dry_s50_short",
            "swing_shelf6_dry_s75_crypto_long",
            "swing_vdu3_dry80_s50_short",
            "swing_clshelf6_dry100_s50_short",
            "swing_cpoc_va20_mig_crypto_long",
            "swing_kt20_m35_clsh5_short",
            "swing_fib50_fail_d90_short",
            "swing_cpoc_va20_dn_l8_kt35_short",
            "swing_wbot_neck_dry_long",
            "swing_hvcoil5_lh_s50_short",
            "swing_hv_bnc2_trig120_s50_short",
            "swing_hv_brk5_v18_s50_short",
            "swing_tfp_cl_hv120_short",
            "swing_dtri_cl_hv120_short",
            "swing_mmd_cl_hv120_short",
            "swing_obv_div_hv120_crypto_long",
            "swing_iqr10_mfi14_hv120_short",
            "swing_rect_bot_hv120_long",
            "swing_mad10_cmf20_m05_hv120_short",
            "swing_rect_top_tol06_short",
            "swing_mad10_dim_hv120_short",
            "swing_vwroc10_dn_hv120_short",
            "swing_crr15_comp_crypto_short",
            "swing_aroon20_dn_hv120_short",
            "swing_body_comp5_exp15_short",
            "swing_cmo20_xm20_hv120_short",
            "swing_hi40_vdu5_crypto_long",
            "swing_dem14_x45_hv120_short",
            "swing_vdu20_hi40_hv120_long",
            "swing_copp5_turn_dn_hv120_short",
            "swing_nr4_vdu85_s50_long",
            "swing_nr4_churn_s50_long",
            "swing_htf_p25_f10_long",
            "swing_ols20_snap_short",
            "swing_iw5_brk_s50_short",
            "swing_mmd_20_10_vdu_short",
            "swing_kflip40_10_vr08_long",
            "swing_rcr_hl_5_65_short",
            "swing_kpause20_7_short",
            "swing_cc_park15_r115_crypto_short",
            "swing_ac1_20_15_h20_s50_long",
            "swing_runs25_m08_h15_long",
            "swing_ben_prevl_s50_crypto_short",
            "swing_spring5_hv13_fade_crypto_short",
            "swing_sma20_kiss_hv10_crypto_short",
            "swing_sw10_6_hv12_s50_crypto_short",
            "swing_fib618_30_hv10_crypto_short",
            "swing_bear_wick20_hv10_short",
            "swing_spear40_coiled2_s50_long",
            "swing_oi_jnz_coiled2_s50_long",
            "swing_oi_rlz10_bwick10_short",
            "swing_oi_jlsz_m10_bwick10_short",
            "swing_oi_jlsz_m10_nr7dn_short",
            "swing_oi_jnz_m10_ib_red_s50_short",
            "swing_oi_jnz_m10_dc_pure_short",
            "swing_oi_jnz_m10_2red_grn_short",
            "swing_oi_jlsz_m10_2red_doji_short",
            "swing_oi_jlsz_m10_2red_ib_red_short",
            "swing_oi_djnz5_p10_doip_2grn_red_long",
            "swing_oi_fsb_jn7_inside_doji_short",
            "swing_oi_lliq_jn5_grn_brk_long",
            "swing_oi_dspread7_coiled2_doji_short",
            "swing_oi_djnz7_inside_red_hi_short",
            "swing_gap_dn_hv15_grn_short",
            "swing_oi_lspread20_vsa_no_dem_short",
            "swing_oi_dspread5_uwick10_red_long",
            "swing_oi_rlz10_nr7_grn_short",
            "swing_oi_lspread20_vsa_no_sup_short",
            "swing_ib_dn_atr_lo_short",
            "swing_oi_jnz_p10_gd04_recl_long",
            "swing_oi_rlz10_lo20_fail_grn_short",
            "swing_pb2_hv10_s50_crypto_short",
            "swing_tax_bwick20_short",
            "swing_bwick20_grn_short",
            "swing_grn_lo20_cp60_nolw_hv08_short",
            "swing_atrl80_bear_eng_hv10_short",
            "swing_oi_rlz10_tr15_doji_short",
            "swing_oi_dspread5_maru_grn_tr12_long",
            "swing_atrl80_red_hv15_short",
            "swing_atrl80_grn_red_hv12_short",
            "swing_oi_rlz10_gap_up04_hv10_short",
            "swing_prkl80_out_red_hv10_short",
            "swing_oi_rlz10_gap_up04_dry80_short",
            "swing_atrl80_tr13_crypto_short",
            "swing_ttm15_3grn_red_crypto_short",
            "swing_prkl80_ttm15_tr13_red_short",
            "swing_oi_djnz5_m10_gap_up04_dry80_short",
            "swing_ttm15_2grn_red_hv12_crypto_short",
            "swing_yzttm15_grn_red_hv10_short",
            "swing_oi_jnz_m10_dry70_red_short",
            "swing_oi_jnz_m10_gu04_doji_short",
            "swing_gk80_2grn_red_dry80_crypto_short",
            "swing_vovgk70_ttm15_brk_lo5_red_short",
            "swing_vovrs70_tr15_red_crypto_short",
            "swing_rs80_ib_grn_np04_crypto_long",
            "swing_oi_doi6_m05_vovpk75_ib_red_short",
            "swing_uwz90_r3_subavg_crypto_short",
            "swing_oi_doi6_m05_vovpk75_hammer_short",
            "swing_oi_doi7_m06_vovgk75_dark_cloud_short",
            "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long",
            "swing_bf_comp80_hv10_bear_eng_short",
            "swing_bf_comp80_hv15_hang_man_short",
            "swing_oi_doi7_p05_bf80_shoot_short",
            "swing_clvc80_hv15_hi5_fail_short",
            "swing_clv2_w60_z125_r3p_red_crypto_short",
            "swing_oi_doi5_w60_p075_bf80_nr7_red_short",
            "swing_cb20_85_80_hv10_r2p_red_crypto_short",
            "swing_clvc15_75_dry80_nr7_red_crypto_short",
            "swing_oi_doi5_w45_p075_clvc80_maru_grn_long",
            "swing_ch160_bfc20_85_mstar_long",
            "swing_cb15_75_90_hv10_red_grn_crypto_long",
            "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short",
            "swing_cr20_90_70_piercing_long",
            "swing_ch175_rngc20_85_hang_man_short",
            "swing_br20_90_90_dry80_bear_eng_crypto_short",
            "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long",
            "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short",
            "swing_gapc20_80_bf90_hv10_hang_man_short",
            "swing_kul20_m02_hv10_ib_red_crypto_short",
            "swing_oi_jn60_p100_svip20_bull_eng_long",
            "swing_svi10_p35_dry85_piercing_long",
            "swing_kul20_m04_bf90_dry90_grn_red_crypto_short",
            "swing_acp05_20_dry90_maru_red_crypto_short",
            "swing_oi_jn60_p075_ud10_ge125_shoot_short",
            "swing_svi20_p45_dry95_cc90_bear_eng_short",
            "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long",
            "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short",
            "swing_acp10_20_rc90_dry90_hang_man_crypto_short",
            "swing_oi_ls60_m150_ud20_ge135_maru_grn_long",
            "swing_clvs10_m20_hv10_cc90_brk5_grn_long",
            "swing_svi25_p30_dry80_gc85_dc_short",
            "swing_acp20_30_doji_r3n_crypto_long",
            "swing_acp15_30_dry95_bf90_red_grn_crypto_long",
            "swing_oi_ls60_p100_ud20_ge135_out_grn_long",
            "swing_clvs10_m20_dry80_rc90_dc_short",
            "swing_kt15_m50_dry80_cc90_out_grn_long",
            "swing_clvs10_m20_rc90_doji25_r3n_crypto_long",
            "swing_oi_jn60_p100_ud20_le80_hi5_fail_short",
            "swing_svi25_p40_hv09_gc80_hi5_fail_short",
            "swing_pf15_ge65_dry80_rc90_hi10_fail_short",
            "swing_sr20_p75_hv10_doji25_r3n_crypto_long",
            "swing_rz20_m10_hang_man_crypto_short",
            "swing_oi_ls60_m150_svi15_m30_maru_red_short",
            "swing_amiz30_ge15_gc80_dc_short",
            "swing_pf20_le30_dry80_rc90_shoot_short",
            "swing_alt15_ge65_hv09_cc90_ib_red_short",
            "swing_sr20_p75_out_grn_crypto_long",
            "swing_rz25_p12_dry95_doji25_r3n_crypto_long",
            "swing_ami_ge125_dry95_bull_eng_crypto_long",
            "swing_svi30_p25_hv09_rc90_hang_man_short",
            "swing_amir20_ge120_cc90_piercing_long",
            "swing_amir20_ge135_hv09_rc90_doji25_r3p_short",
            "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long",
            "swing_rz30_p08_dry95_evstar_crypto_short",
            "swing_srngi15_m20_dry95_hammer_crypto_long",
            "swing_rvc15_m45_dry85_rc90_2grn_red_short",
            "swing_rvc15_m45_hv09_rc90_2red_grn_long",
            "swing_svi30_p35_bf90_ib_grn_long",
            "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short",
            "swing_srngi15_p15_hv10_maru_red_crypto_short",
            "swing_wka15_p06_hv09_doji25_r3n_crypto_long",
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
            "swing_g2_uwick40_vr08_s50_crypto_short",
        }
    )
    assert expected == SWING_LAB_SHADOW_SIGNAL_TYPES
    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_BENCHMARK_DETECTORS) == 1
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig in expected:
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
    assert detect_swing_lab_candidates("SBER", "SBER_TQBR", _bars()) == []
    assert detect_swing_lab_candidates("SBER", "SBER_TQBR", _bars(), benchmark_bars=_bars()) == []


def test_tight_3bar_coil_short_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    for i in range(26):
        px = 100.0 + (2.0 if i % 2 == 0 else -2.0)
        bars.append(DailyBar(dates[i], px, px + 2.5, px - 2.5, px + 0.5, 1000.0))
    # Tight 3-bar coil (width 2.0 vs ATR20 ~5.0)
    bars.extend(DailyBar(dates[i], 100.0, 101.0, 99.0, 100.0, 800.0) for i in range(26, 29))
    # Expansion thrust breakdown with volume >= 1.25x and close near low
    bars.append(DailyBar(dates[29], 100.0, 100.5, 92.0, 92.5, 1600.0))

    cand = detect_swing_tight_3bar_coil_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_tight_3bar_coil_short"
    assert cand.direction == "short"

    # Weekend last bar must return None
    saturday = datetime(2026, 2, 14, 10, 0, tzinfo=UTC)
    assert saturday.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(saturday, 100.0, 100.5, 92.0, 92.5, 1600.0)]
    assert detect_swing_tight_3bar_coil_short("SBER", "SBER_TQBR", bars_sat) is None


def test_sym_triangle_breakout_long_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(35)
    # Piecewise-linear zigzag inside a 28-bar triangle window:
    # peaks at idx 3 (112), 11 (109.5), 19 (107); troughs at idx 7 (90), 15 (92.5), 23 (95)
    anchors = [(0, 101.0), (3, 112.0), (7, 90.0), (11, 109.5), (15, 92.5), (19, 107.0), (23, 95.0), (27, 102.0)]
    win_prices: list[tuple[float, float, float, float]] = []
    for i in range(28):
        val = 102.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_prices.append((val - 0.3, val + 0.5, val - 0.5, val))

    warmup = [DailyBar(dates[i], 100.0, 101.5, 98.5, 100.0, 1000.0) for i in range(6)]
    triangle = [
        DailyBar(dates[6 + i], o, h, lo, c, 1000.0) for i, (o, h, lo, c) in enumerate(win_prices)
    ]
    bars = [*warmup, *triangle]
    # Upside expansion breakout above projected upper ~104.69 with TR >= 1.05 * ATR14 and volume >= 1.15x
    bars.append(DailyBar(dates[34], 102.5, 112.0, 102.0, 111.0, 1500.0))

    cand = detect_swing_sym_triangle_breakout_long("LKOH", "LKOH_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_sym_triangle_breakout_long"
    assert cand.direction == "long"

    sunday = datetime(2026, 2, 22, 10, 0, tzinfo=UTC)
    assert sunday.weekday() == 6
    bars_sun = [*bars[:-1], DailyBar(sunday, 102.5, 112.0, 102.0, 111.0, 1500.0)]
    assert detect_swing_sym_triangle_breakout_long("LKOH", "LKOH_TQBR", bars_sun) is None


def test_nr7_context_break_short_triggers() -> None:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for i in range(23):
        px = 110.0 - i * 0.4
        bars.append(DailyBar(base + timedelta(days=i), px, px + 2.5, px - 2.5, px - 0.3, 1000.0))
    # NR7 bar (range 1.0 < prior 6 bars range 5.0)
    bars.append(DailyBar(base + timedelta(days=23), 100.0, 100.5, 99.5, 100.0, 900.0))
    # Breakdown bar below NR7 low and below 20d midpoint with volume >= 1.2x and close near low
    bars.append(DailyBar(base + timedelta(days=24), 99.8, 100.0, 94.0, 94.5, 1500.0))

    cand = detect_swing_nr7_context_break_short("SiH7", "SiH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_nr7_context_break_short"
    assert cand.direction == "short"


def test_id_nr4_expansion_short_triggers() -> None:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for i in range(18):
        px = 120.0 - i * 0.5
        bars.append(DailyBar(base + timedelta(days=i), px, px + 4.0, px - 4.0, px - 0.5, 1000.0))
    # Cooling ATR5 vs ATR20 with narrow bars
    for i in range(18, 22):
        px = 104.0 - (i - 18) * 0.2
        bars.append(DailyBar(base + timedelta(days=i), px, px + 1.8, px - 1.8, px, 900.0))
    # Mother bar
    bars.append(DailyBar(base + timedelta(days=22), 103.0, 105.0, 101.0, 102.5, 900.0))
    # Inside Day + NR4 bar
    bars.append(DailyBar(base + timedelta(days=23), 102.4, 102.9, 101.9, 102.1, 800.0))
    # Breakdown below ID/NR4 low and below 20d midpoint with close_pos <= 0.35
    bars.append(DailyBar(base + timedelta(days=24), 102.0, 102.2, 97.0, 97.5, 1000.0))

    cand = detect_swing_id_nr4_expansion_short("BRH7", "BRH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_id_nr4_expansion_short"
    assert cand.direction == "short"


def test_linreg_chan_rev_short_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(36)
    bars: list[DailyBar] = []
    # Smooth downward channel over 35 bars with oscillating residuals so R^2 >= 0.35 and sd > 0
    for i in range(35):
        trend = 130.0 - i * 0.7
        osc = 1.5 if i % 2 == 0 else -1.5
        px = trend + osc
        bars.append(DailyBar(dates[i], px, px + 1.0, px - 1.0, px, 1000.0))
    # Spike above projected upper +2 sigma rail (~105.5 + 3.0 = 108.5) then reject back below +1.5 sigma (~107.75)
    bars.append(DailyBar(dates[35], 106.5, 111.5, 104.0, 104.4, 1300.0))

    cand = detect_swing_linreg_chan_rev_short("ROSN", "ROSN_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_linreg_chan_rev_short"
    assert cand.direction == "short"

    saturday = datetime(2026, 2, 28, 10, 0, tzinfo=UTC)
    assert saturday.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(saturday, 106.5, 111.5, 104.0, 104.4, 1300.0)]
    assert detect_swing_linreg_chan_rev_short("ROSN", "ROSN_TQBR", bars_sat) is None


def test_clenow_r2_pb_short_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(46)
    bars: list[DailyBar] = []
    # Clean exponential downtrend over 42 bars (high R^2, negative slope)
    for i in range(42):
        px = 150.0 * (0.992**i)
        bars.append(DailyBar(dates[i], px + 0.3, px + 1.2, px - 1.2, px, 1000.0))
    # Small 3-bar bounce so prev.close > wb[-4].close
    base = bars[-1].close
    bars.append(DailyBar(dates[42], base, base + 1.5, base - 0.5, base + 1.0, 900.0))
    bars.append(DailyBar(dates[43], base + 1.0, base + 2.5, base + 0.5, base + 2.0, 900.0))
    bars.append(DailyBar(dates[44], base + 2.0, base + 3.2, base + 1.2, base + 2.8, 900.0))
    # Breakdown bar closing below prev.low with volume >= 1.15x and weak close_pos <= 0.40
    bars.append(DailyBar(dates[45], base + 2.6, base + 2.8, base - 2.5, base - 2.2, 1500.0))

    cand = detect_swing_clenow_r2_pb_short("GAZP", "GAZP_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_clenow_r2_pb_short"
    assert cand.direction == "short"

    sunday = datetime(2026, 3, 15, 10, 0, tzinfo=UTC)
    assert sunday.weekday() == 6
    bars_sun = [*bars[:-1], DailyBar(sunday, base + 2.6, base + 2.8, base - 2.5, base - 2.2, 1500.0)]
    assert detect_swing_clenow_r2_pb_short("GAZP", "GAZP_TQBR", bars_sun) is None


def test_donchian_pb_short_triggers_on_raw_24x7_bars() -> None:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # 26 bars forming a 20d Donchian low at 98.0 (including weekends for crypto perpetuals)
    bars = [
        DailyBar(base + timedelta(days=i), 100.0, 102.0, 98.0, 100.0, 1000.0)
        for i in range(26)
    ]
    # Breakdown bar (k=3 bars before trigger) closes at 94.0 < 98.0
    bars.append(DailyBar(base + timedelta(days=26), 99.0, 99.2, 93.5, 94.0, 1400.0))
    # Low-volume pullback bars retesting near 98.0 without closing above don_low + 1.2*ATR
    bars.append(DailyBar(base + timedelta(days=27), 94.0, 97.5, 93.8, 96.5, 800.0))
    bars.append(DailyBar(base + timedelta(days=28), 96.5, 98.2, 95.8, 97.0, 800.0))
    # Trigger bar breaks below prev.low and stays below 98.0 with close_pos <= 0.40
    last_dt = base + timedelta(days=29)
    bars.append(DailyBar(last_dt, 97.0, 97.2, 92.0, 92.5, 1300.0))

    cand = detect_swing_donchian_pb_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_donchian_pb_short"
    assert cand.direction == "short"


def test_rs_pb_cont_short_triggers_via_benchmark_registry() -> None:
    dates = _weekdays(30)
    # Benchmark (IMOEX) flat around 3000
    bench = [
        DailyBar(dates[i], 3000.0, 3015.0, 2985.0, 3000.0, 10000.0)
        for i in range(30)
    ]
    # Stock lags sharply over 20 weekdays (~-12% vs IMOEX) then bounces 3 bars and breaks down
    bars: list[DailyBar] = []
    for i in range(25):
        px = 100.0 * (0.994**i)
        bars.append(DailyBar(dates[i], px + 0.2, px + 1.0, px - 1.0, px, 1000.0))
    b0 = bars[-1].close
    bars.append(DailyBar(dates[25], b0, b0 + 0.8, b0 - 0.5, b0 + 0.4, 900.0))
    bars.append(DailyBar(dates[26], b0 + 0.4, b0 + 1.5, b0 + 0.1, b0 + 1.2, 900.0))
    bars.append(DailyBar(dates[27], b0 + 1.2, b0 + 2.2, b0 + 0.8, b0 + 1.8, 900.0))
    bars.append(DailyBar(dates[28], b0 + 1.8, b0 + 2.4, b0 + 1.0, b0 + 2.0, 900.0))
    bars.append(DailyBar(dates[29], b0 + 1.9, b0 + 2.1, b0 - 2.5, b0 - 2.2, 1400.0))

    cand = detect_swing_rs_pb_cont_short("MTLR", "MTLR_TQBR", bars, bench)
    assert cand is not None
    assert cand.signal_type == "swing_rs_pb_cont_short"
    assert cand.direction == "short"

    # Also verify registry wiring forwards benchmark_bars and stays silent when omitted
    found = detect_swing_lab_candidates("MTLR", "MTLR_TQBR", bars, benchmark_bars=bench)
    assert any(c.signal_type == "swing_rs_pb_cont_short" for c in found)
    found_no_bench = detect_swing_lab_candidates("MTLR", "MTLR_TQBR", bars)
    assert all(c.signal_type != "swing_rs_pb_cont_short" for c in found_no_bench)


def test_pb_below_mid_short_triggers() -> None:
    base = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = [
        DailyBar(base + timedelta(days=i), 110.0, 112.0, 90.0, 100.0, 1000.0)
        for i in range(18)
    ]
    # Stay below 20d midpoint (~101.0) while staging a mild 5d bounce (close > bars[-6].close)
    bars.append(DailyBar(base + timedelta(days=18), 94.0, 95.0, 92.0, 93.0, 900.0))
    bars.append(DailyBar(base + timedelta(days=19), 93.0, 95.0, 92.5, 94.5, 900.0))
    bars.append(DailyBar(base + timedelta(days=20), 94.5, 96.5, 94.0, 96.0, 900.0))
    bars.append(DailyBar(base + timedelta(days=21), 96.0, 98.0, 95.5, 97.5, 900.0))
    bars.append(DailyBar(base + timedelta(days=22), 97.5, 99.5, 97.0, 99.0, 900.0))
    bars.append(DailyBar(base + timedelta(days=23), 99.0, 100.5, 98.2, 100.0, 900.0))
    # Trigger bar breaks prev.low (98.2), stays > bars[-6].close (93.0) and < mid20 (~101.0), weak close_pos <= 0.35
    bars.append(DailyBar(base + timedelta(days=24), 99.5, 99.8, 95.0, 95.4, 1200.0))

    cand = detect_swing_pb_below_mid_short("SVH7", "SVH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_pb_below_mid_short"
    assert cand.direction == "short"


def _pos_history(
    bar_dates: list[datetime],
    *,
    last_rl: float = 55.0,
    prev5_rl: float = 55.0,
    last_djn: int = 0,
    jump_oi: bool = False,
) -> list[tuple[str, int, float, int]]:
    # Generate 65 weekday positioning points ending strictly on the prior weekday
    hist_dates: list[datetime] = []
    cur = bar_dates[-1] - timedelta(days=1)
    while len(hist_dates) < 65:
        if cur.weekday() < 5:
            hist_dates.append(cur)
        cur -= timedelta(days=1)
    hist_dates.reverse()
    out: list[tuple[str, int, float, int]] = []
    jn = 0
    for i, dt in enumerate(hist_dates):
        osc = 2.0 if i % 2 == 0 else -2.0
        rl = 55.0 + osc
        jn += 500 if i % 2 == 0 else -500
        oi = 100_000
        if i == len(hist_dates) - 6:
            rl = prev5_rl
        if i == len(hist_dates) - 1:
            rl = last_rl
            jn += last_djn
            if jump_oi:
                oi = 350_000
        out.append((dt.strftime("%Y-%m-%d"), oi, rl, jn))
    return out


def test_oi_positioning_detectors_causal_and_jump_guarded() -> None:
    dates = _weekdays(30, start=datetime(2026, 4, 1, 10, 0, tzinfo=UTC))
    bars = [
        DailyBar(dates[i], 100.0, 101.5, 99.0, 100.0 - i * 0.1, 1000.0)
        for i in range(29)
    ]
    # Breakdown bar closing below prev.low and below bars[-6].close with weak close_pos <= 0.35
    prev_lo = bars[-1].low
    bars.append(DailyBar(dates[29], prev_lo + 0.5, prev_lo + 0.8, prev_lo - 4.0, prev_lo - 3.6, 1300.0))

    # 1. Extreme retail crowding Z60/rank90 on weekday bar
    hist_crowd = _pos_history(dates, last_rl=72.0)
    c_crowd = detect_swing_oi_crowd_z_rev_short("SBER", "SBER_TQBR", bars, hist_crowd)
    assert c_crowd is not None
    assert c_crowd.signal_type == "swing_oi_crowd_z_rev_short"
    assert c_crowd.direction == "short"
    # Weekend bar suppressed for TQBR crowd detector
    sat = datetime(2026, 5, 16, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, prev_lo + 0.5, prev_lo + 0.8, prev_lo - 4.0, prev_lo - 3.6, 1300.0)]
    assert detect_swing_oi_crowd_z_rev_short("SBER", "SBER_TQBR", bars_sat, hist_crowd) is None

    # 2. Juridical short flow surge (Z60 <= -1.5), and jump guard suppresses contract-mix spike
    hist_djur = _pos_history(dates, last_djn=-5000)
    c_djur = detect_swing_oi_djur_surge_short("GDH7", "GDH7_SPBFUT", bars, hist_djur)
    assert c_djur is not None
    assert c_djur.signal_type == "swing_oi_djur_surge_short"
    assert c_djur.direction == "short"
    hist_jump = _pos_history(dates, last_djn=-5000, jump_oi=True)
    assert detect_swing_oi_djur_surge_short("GDH7", "GDH7_SPBFUT", bars, hist_jump) is None

    # 3. Retail trap (d_rl_5 >= +2.0pp into falling price)
    hist_trap = _pos_history(dates, prev5_rl=54.0, last_rl=57.0)
    c_trap = detect_swing_oi_retail_trap_short("SVH7", "SVH7_SPBFUT", bars, hist_trap)
    assert c_trap is not None
    assert c_trap.signal_type == "swing_oi_retail_trap_short"
    assert c_trap.direction == "short"

    # Registry forwarding works and stays silent when history is omitted
    found = detect_swing_lab_candidates("SBER", "SBER_TQBR", bars, positioning_history=hist_crowd)
    assert any(c.signal_type == "swing_oi_crowd_z_rev_short" for c in found)
    found_empty = detect_swing_lab_candidates("SBER", "SBER_TQBR", bars)
    assert all(not c.signal_type.startswith("swing_oi_") for c in found_empty)


def test_ml_exhaustion_lr_short_triggers_and_respects_crypto_weekends() -> None:
    dates = _weekdays(40, start=datetime(2026, 2, 2, 10, 0, tzinfo=UTC))
    # Clear 20-30d downtrend followed by high-volume exhaustion bounce + gap up closing at high
    bars = [
        DailyBar(
            dates[i],
            140.0 * (0.991**i),
            140.0 * (0.991**i) + 1.5,
            140.0 * (0.991**i) - 1.5,
            140.0 * (0.991**i),
            1000.0,
        )
        for i in range(34)
    ]
    base = bars[-1].close
    for j in range(5):
        px = base + (j + 1) * 1.4
        bars.append(DailyBar(dates[34 + j], px - 0.5, px + 0.8, px - 0.9, px, 1100.0))
    # Final bar: sharp gap up, huge volume spike (6x), high close_pos, modest net ret1 drop vs spike open
    last_open = bars[-1].close + 2.5
    bars.append(DailyBar(dates[39], last_open, last_open + 0.5, last_open - 4.0, last_open + 0.4, 6500.0))

    cand = detect_swing_ml_exhaustion_lr_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_ml_exhaustion_lr_short"
    assert cand.direction == "short"

    # MOEX equity ignores weekend trigger bars
    saturday = datetime(2026, 3, 28, 10, 0, tzinfo=UTC)
    assert saturday.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(saturday, last_open, last_open + 0.5, last_open - 4.0, last_open + 0.4, 6500.0)]
    assert detect_swing_ml_exhaustion_lr_short("SBER", "SBER_TQBR", bars_sat) is None

    # Crypto perpetual runs on raw 24/7 bars including weekends
    crypto_cand = detect_swing_ml_exhaustion_lr_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat)
    assert crypto_cand is not None
    assert crypto_cand.signal_type == "swing_ml_exhaustion_lr_short"


def test_ml_confluence5_short_triggers_on_raw_24x7_bars() -> None:
    base_dt = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    # 31-bar downward OLS channel (R^2 > 0.25) placing final close below 20d midpoint
    bars = [
        DailyBar(
            base_dt + timedelta(days=i),
            140.0 - i * 1.1,
            142.0 - i * 1.1,
            138.0 - i * 1.1,
            139.5 - i * 1.1,
            1000.0,
        )
        for i in range(30)
    ]
    base = bars[-1].close
    # 5-bar mild bounce below 20d midpoint
    bars.extend(
        [
            DailyBar(base_dt + timedelta(days=30), base - 1.0, base + 0.2, base - 2.0, base - 1.5, 900.0),
            DailyBar(base_dt + timedelta(days=31), base - 1.5, base + 0.5, base - 1.8, base - 0.5, 900.0),
            DailyBar(base_dt + timedelta(days=32), base - 0.5, base + 1.5, base - 0.8, base + 0.8, 900.0),
            DailyBar(base_dt + timedelta(days=33), base + 0.8, base + 2.5, base + 0.4, base + 1.8, 900.0),
            DailyBar(base_dt + timedelta(days=34), base + 1.8, base + 3.2, base + 1.2, base + 2.5, 900.0),
        ]
    )
    # Breakdown bar: breaks prev.low (base + 1.2), close_pos <= 0.35, volume >= 1.15x, still > bars[-6].close (base - 1.5)
    bars.append(DailyBar(base_dt + timedelta(days=35), base + 2.4, base + 2.6, base - 1.3, base - 1.0, 1400.0))

    cand = detect_swing_ml_confluence5_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_ml_confluence5_short"
    assert cand.direction == "short"
    assert cand.confluence_score >= 3


def test_vsa_effort_no_res_short_triggers_and_respects_weekends() -> None:
    dates = _weekdays(28, start=datetime(2026, 4, 1, 10, 0, tzinfo=UTC))
    bars = [
        DailyBar(dates[i], 100.0, 102.0, 98.0, 100.0, 1000.0)
        for i in range(22)
    ]
    # Mild 5-day bounce
    for j in range(5):
        px = 100.0 + j * 1.0
        bars.append(DailyBar(dates[22 + j], px - 0.5, px + 2.0, px - 2.0, px, 1000.0))
    # Narrow spread (2.0 vs avg ~4.0), high volume (1.9x), closing in lower 40%, close > fb[-6].close (100.0)
    bars.append(DailyBar(dates[27], 104.5, 105.0, 103.0, 103.4, 1900.0))

    cand = detect_swing_vsa_effort_no_res_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_vsa_effort_no_res_short"
    assert cand.direction == "short"

    # Ignored on MOEX weekend bar, active on 24/7 crypto perpetual
    sat = datetime(2026, 5, 16, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, 104.5, 105.0, 103.0, 103.4, 1900.0)]
    assert detect_swing_vsa_effort_no_res_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_vsa_effort_no_res_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_connors_rsi3_ob_short_triggers_on_raw_24x7_bars() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # 43-bar downward OLS channel (slope < 0)
    bars = [
        DailyBar(
            base_dt + timedelta(days=i),
            150.0 - i * 0.8,
            151.0 - i * 0.8,
            149.0 - i * 0.8,
            149.5 - i * 0.8,
            1000.0,
        )
        for i in range(43)
    ]
    # Sharp 4-bar rebound pushing Wilder RSI(3) >= 85 inside the 40-bar downtrend
    last_c = bars[-1].close
    for j in range(4):
        nxt = last_c + (j + 1) * 2.5
        bars.append(DailyBar(base_dt + timedelta(days=43 + j), nxt - 1.5, nxt + 0.5, nxt - 2.0, nxt, 1200.0))

    cand = detect_swing_connors_rsi3_ob_short("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_connors_rsi3_ob_short"
    assert cand.direction == "short"


def test_bb_kc_squeeze_short_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(42, start=datetime(2026, 1, 5, 10, 0, tzinfo=UTC))
    # First 22 bars: moderate range so prior ATR20 slightly exceeds tight BB std
    bars = [
        DailyBar(dates[i], 100.0, 102.0, 98.0, 100.0 + (0.1 if i % 2 == 0 else -0.1), 1000.0)
        for i in range(22)
    ]
    # Next 19 bars: tight clustering keeping BB(20, 2sd) inside SMA-Keltner(20, 1.5*ATR20)
    bars.extend(
        DailyBar(dates[22 + i], 100.0, 100.5, 99.5, 100.0 + (0.1 if i % 2 == 0 else -0.1), 900.0)
        for i in range(19)
    )
    # Breakout bar firing BB outside KC (2*sd ~ 4.4 > 1.5*ATR20 ~ 2.2) with negative momentum
    bars.append(DailyBar(dates[41], 99.5, 99.8, 89.5, 90.0, 1600.0))

    cand = detect_swing_bb_kc_squeeze_short("GAZP", "GAZP_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_bb_kc_squeeze_short"
    assert cand.direction == "short"

    sat = datetime(2026, 3, 7, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, 99.5, 99.8, 89.5, 90.0, 1600.0)]
    assert detect_swing_bb_kc_squeeze_short("GAZP", "GAZP_TQBR", bars_sat) is None


def test_supertrend_pb_short_and_us_equity_perp_weekend_filter() -> None:
    dates = _weekdays(42, start=datetime(2026, 2, 2, 10, 0, tzinfo=UTC))
    # Clear steady downtrend keeping SuperTrend(10, 3xATR) bearish
    bars = [
        DailyBar(
            dates[i],
            150.0 - i * 1.2,
            151.0 - i * 1.2,
            149.0 - i * 1.2,
            149.6 - i * 1.2,
            1000.0,
        )
        for i in range(36)
    ]
    base = bars[-1].close
    # Mild 5-day bounce below SuperTrend upper band
    for j in range(5):
        px = base + j * 0.5
        bars.append(DailyBar(dates[36 + j], px - 0.3, px + 0.8, px - 0.5, px, 1000.0))
    prev_lo = bars[-1].low
    # Breakdown bar: closes > fb[-6].close (base), < prev.low, close_pos <= 0.35
    bars.append(
        DailyBar(dates[41], prev_lo + 0.6, prev_lo + 0.7, base + 0.1, base + 0.2, 1300.0)
    )

    cand = detect_swing_supertrend_pb_short("SRH7", "SRH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_supertrend_pb_short"
    assert cand.direction == "short"

    # Weekend bar ignored for TQBR & US equity perps, active for crypto perps & SPBFUT
    sat = datetime(2026, 4, 4, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [
        *bars[:-1],
        DailyBar(sat, prev_lo + 0.6, prev_lo + 0.7, base + 0.1, base + 0.2, 1300.0),
    ]
    assert detect_swing_supertrend_pb_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_supertrend_pb_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_supertrend_pb_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None
    # Same weekend guard applies to Donchian & Connors RSI(3) on US equity perps
    assert detect_swing_donchian_pb_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_connors_rsi3_ob_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None


def test_hurst_pb_down_short_triggers_on_persistent_downtrend() -> None:
    dates = _weekdays(66, start=datetime(2026, 1, 5, 10, 0, tzinfo=UTC))
    # Persistent AR(1)-like downtrend gives Hurst scaling exponent > 0.52 (~0.72)
    bars: list[DailyBar] = []
    px = 200.0
    vel = 0.0
    for i in range(60):
        vel = 0.85 * vel + (-0.008 if (i // 12) % 2 == 0 else 0.002)
        px = max(20.0, px * (1.0 + vel))
        bars.append(DailyBar(dates[i], px + 0.4, px + 1.5, px - 1.5, px, 1000.0))
    base = bars[-1].close
    for j in range(5):
        bp = base + j * 0.4
        bars.append(DailyBar(dates[60 + j], bp - 0.2, bp + 0.8, bp - 0.4, bp, 1000.0))
    prev_lo = bars[-1].low
    bars.append(
        DailyBar(dates[65], prev_lo + 0.4, prev_lo + 0.6, base + 0.1, base + 0.2, 1200.0)
    )

    cand = detect_swing_hurst_pb_down_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_hurst_pb_down_short"
    assert cand.direction == "short"


def test_connors_rsi2_90_prevconf_short_triggers() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # 41-bar downward OLS channel (slope < 0)
    bars = [
        DailyBar(
            base_dt + timedelta(days=i),
            160.0 - i * 0.8,
            161.0 - i * 0.8,
            159.0 - i * 0.8,
            159.5 - i * 0.8,
            1000.0,
        )
        for i in range(41)
    ]
    # 4 sharp up bars so Wilder RSI(2)[t-1] >= 90
    last_c = bars[-1].close
    for j in range(4):
        nxt = last_c + (j + 1) * 2.5
        bars.append(
            DailyBar(base_dt + timedelta(days=41 + j), nxt - 1.5, nxt + 0.6, nxt - 1.8, nxt, 1100.0)
        )
    # Confirmation bar breaking prior bar low with weak close_pos <= 0.45
    prev_lo = bars[-1].low
    bars.append(
        DailyBar(base_dt + timedelta(days=45), prev_lo + 0.4, prev_lo + 0.6, prev_lo - 4.0, prev_lo - 3.6, 1400.0)
    )

    cand = detect_swing_connors_rsi2_90_prevconf_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_connors_rsi2_90_prevconf_short"
    assert cand.direction == "short"


def test_moex_iss_pagination_and_okx_equity_perp_mapping(monkeypatch) -> None:
    from tinvest_signal_engine.services import swing_scanner_service as svc

    calls: list[str] = []
    start_dt = datetime(2025, 1, 1, tzinfo=UTC)

    def _make_row(i: int) -> list:
        dt_s = (start_dt + timedelta(days=i)).strftime("%Y-%m-%d 00:00:00")
        return [100.0, 101.0, 102.0, 99.0, 1000.0, 0.0, dt_s, dt_s]

    cols = ["open", "close", "high", "low", "volume", "value", "begin", "end"]

    class _FakeHttp:
        def get(self, _url: str, *, params: dict[str, str]):
            st = params.get("start", "0")
            calls.append(st)
            if st == "0":
                rows = [_make_row(i) for i in range(500)]
            elif st == "500":
                # Include one overlapping boundary row to verify dedupe
                rows = [_make_row(499), *(_make_row(i) for i in range(500, 520))]
            else:
                rows = []
            return httpx.Response(
                200,
                json={"candles": {"columns": cols, "data": rows}},
                request=httpx.Request("GET", "https://iss.moex.com/test"),
            )

    bars = svc.fetch_moex_iss_daily_bars("SBER", "TQBR", days=730, client=_FakeHttp())
    assert calls == ["0", "500"]
    assert len(bars) == 520
    assert bars[0].ts < bars[-1].ts

    assert svc._OKX_PERP_INSTRUMENT_MAP["NVDAPERPA"] == "NVDA-USDT-SWAP"
    assert svc._OKX_PERP_INSTRUMENT_MAP["ANTPERPA"] == "ANTHROPIC-USDT-SWAP"
    assert len([k for k in svc._OKX_PERP_INSTRUMENT_MAP if k.endswith("PERPA")]) == 19

    # Verify OKX pagination hits candles then history-candles when limit > 300
    okx_urls: list[str] = []

    class _FakeOkxClient:
        def __init__(self, **_kw) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def get(self, url: str, *, params: dict[str, str]):
            okx_urls.append(url)
            base_ms = int(datetime(2026, 12, 25, tzinfo=UTC).timestamp() * 1000)
            if "history-candles" not in url:
                data = [[str(base_ms - i * 86_400_000), "100", "102", "99", "101", "500"] for i in range(300)]
            else:
                after_ms = int(params["after"])
                data = [[str(after_ms - (i + 1) * 86_400_000), "100", "102", "99", "101", "500"] for i in range(50)]
            return httpx.Response(200, json={"data": data}, request=httpx.Request("GET", url))

    monkeypatch.setattr(svc.httpx, "Client", _FakeOkxClient)
    okx_bars = svc.fetch_okx_daily_bars("NVDAPERPA", limit=350)
    assert len(okx_bars) == 350
    assert okx_urls[0].endswith("/candles")
    assert okx_urls[1].endswith("/history-candles")
    assert okx_bars[0].ts < okx_bars[-1].ts


def test_obv_brk20_mid_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    # Mild oscillation around 100 with normal volume
    for i in range(28):
        px = 100.0 + (2.0 if i % 2 == 0 else -1.5)
        bars.append(DailyBar(dates[i], px, px + 1.2, px - 1.2, px, 1000.0))
    # Weak down bar below 20d midpoint (~100.25) with heavy volume drives OBV to a new 20d low
    bars.append(DailyBar(dates[28], 99.5, 100.0, 96.5, 97.0, 2500.0))
    # Trigger bar breaks prev.low (96.5), stays below mid20, closes near low, OBV hits new low
    bars.append(DailyBar(dates[29], 96.8, 97.0, 92.0, 92.4, 2000.0))

    cand = detect_swing_obv_brk20_mid_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_obv_brk20_mid_short"
    assert cand.direction == "short"

    sat = datetime(2026, 2, 14, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, 96.8, 97.0, 92.0, 92.4, 2000.0)]
    assert detect_swing_obv_brk20_mid_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_obv_brk20_mid_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_obv_brk20_mid_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_adx_comp_diflip_short_variants_trigger_and_guard_weekends() -> None:
    dates = _weekdays(48)
    bars: list[DailyBar] = []
    # Sideways chop (low ADX <= 20) with a gentle up tilt on bars 44-46 so +DI > -DI
    for i in range(44):
        osc = 0.8 if i % 2 == 0 else -0.8
        px = 100.0 + osc
        bars.append(DailyBar(dates[i], px, px + 1.4, px - 1.4, px, 1000.0))
    # Mild upward drift so +DI sits slightly above -DI while ADX remains compressed (<= 20)
    for j in range(3):
        px = 100.2 + j * 1.1
        bars.append(DailyBar(dates[44 + j], px - 0.5, px + 1.2, px - 0.6, px + 0.6, 1000.0))
    # Sharp bearish breakdown below 20d midpoint (~100.9) flips -DI > +DI and curls ADX up
    bars.append(DailyBar(dates[47], 102.0, 102.2, 94.0, 94.4, 1500.0))

    c_flip = detect_swing_adx_comp_diflip_short("GAZP", "GAZP_TQBR", bars)
    assert c_flip is not None
    assert c_flip.signal_type == "swing_adx_comp_diflip_short"
    assert c_flip.direction == "short"

    c_mid = detect_swing_adx_comp_diflip_mid_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars)
    assert c_mid is not None
    assert c_mid.signal_type == "swing_adx_comp_diflip_mid_short"
    assert c_mid.direction == "short"

    sat = datetime(2026, 3, 14, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, 102.0, 102.2, 94.0, 94.4, 1500.0)]
    assert detect_swing_adx_comp_diflip_short("GAZP", "GAZP_TQBR", bars_sat) is None
    assert detect_swing_adx_comp_diflip_mid_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_adx_comp_diflip_mid_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_mass_bulge_efi_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(58)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 100.0, 100.5, 99.5, 100.0, 1000.0)
        for i in range(30)
    ]
    # Sustained range expansion pushes Mass Index(9,25) > 26.5
    bars.extend(
        DailyBar(dates[30 + j], 100.0, 106.0, 94.0, 100.0 + (0.5 if j % 2 == 0 else -0.5), 1100.0)
        for j in range(15)
    )
    # 12 narrow downward bars pull Mass Index < 26.0 while keeping EFI(13) < 0
    for j in range(12):
        px = 99.0 - j * 0.4
        bars.append(DailyBar(dates[45 + j], px + 0.1, px + 0.2, px - 0.2, px, 1400.0))
    bars.append(DailyBar(dates[57], 94.4, 94.5, 93.0, 93.2, 1800.0))

    cand = detect_swing_mass_bulge_efi_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_mass_bulge_efi_short"
    assert cand.direction == "short"

    sat = datetime(2026, 3, 28, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, 94.4, 94.5, 93.0, 93.2, 1800.0)]
    assert detect_swing_mass_bulge_efi_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_mass_bulge_efi_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_mass_bulge_efi_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_vpt_brk20_mid_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(30)
    bars = [
        DailyBar(
            dates[i],
            100.0 + (2.0 if i % 2 == 0 else -1.5),
            100.0 + (2.0 if i % 2 == 0 else -1.5) + 1.2,
            100.0 + (2.0 if i % 2 == 0 else -1.5) - 1.2,
            100.0 + (2.0 if i % 2 == 0 else -1.5),
            1000.0,
        )
        for i in range(28)
    ]
    bars.append(DailyBar(dates[28], 99.5, 100.0, 96.5, 97.0, 2500.0))
    bars.append(DailyBar(dates[29], 96.8, 97.0, 92.0, 92.4, 2000.0))

    cand = detect_swing_vpt_brk20_mid_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_vpt_brk20_mid_short"
    assert cand.direction == "short"

    sat = datetime(2026, 2, 14, 10, 0, tzinfo=UTC)
    bars_sat = [*bars[:-1], DailyBar(sat, 96.8, 97.0, 92.0, 92.4, 2000.0)]
    assert detect_swing_vpt_brk20_mid_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_vpt_brk20_mid_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_vpt_brk20_mid_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_efi13_zero_cross_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(25)
    # Slightly positive closes keep EFI(13) >= 0 on bar -2; sharp drop on last bar flips EFI(13) < 0
    bars = [
        DailyBar(dates[i], 100.0 + i * 0.2, 101.0 + i * 0.2, 99.5 + i * 0.2, 100.2 + i * 0.2, 1000.0)
        for i in range(24)
    ]
    prev_lo = bars[-1].low
    bars.append(DailyBar(dates[24], prev_lo + 0.5, prev_lo + 0.6, prev_lo - 4.5, prev_lo - 4.2, 3000.0))

    cand = detect_swing_efi13_zero_cross_short("SiH7", "SiH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_efi13_zero_cross_short"
    assert cand.direction == "short"

    sat = datetime(2026, 2, 7, 10, 0, tzinfo=UTC)
    bars_sat = [*bars[:-1], DailyBar(sat, prev_lo + 0.5, prev_lo + 0.6, prev_lo - 4.5, prev_lo - 4.2, 3000.0)]
    assert detect_swing_efi13_zero_cross_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_efi13_zero_cross_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_efi13_zero_cross_short("SiH7", "SiH7_SPBFUT", bars_sat) is not None


def test_er20_crypto_brk_short_is_crypto_scoped() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # Clean directional downtrend => Kaufman ER(20) close to 1.0
    bars = [
        DailyBar(base_dt + timedelta(days=i), 150.0 - i * 1.5, 150.5 - i * 1.5, 149.0 - i * 1.5, 149.2 - i * 1.5, 1000.0)
        for i in range(28)
    ]
    last_lo = bars[-1].low
    bars.append(DailyBar(base_dt + timedelta(days=28), last_lo - 0.1, last_lo, last_lo - 4.0, last_lo - 3.6, 1800.0))

    cand = detect_swing_er20_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_er20_crypto_brk_short"
    assert cand.direction == "short"
    # Strictly ignores US equity perpetuals, TQBR, and SPBFUT
    assert detect_swing_er20_crypto_brk_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars) is None
    assert detect_swing_er20_crypto_brk_short("SBER", "SBER_TQBR", bars) is None
    assert detect_swing_er20_crypto_brk_short("SiH7", "SiH7_SPBFUT", bars) is None


def test_ichi_cloud_brk_crypto_short_is_crypto_scoped() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # Flat base at 100 creates cloud bottom at 100 for bar idx 79 and 80
    bars = [
        DailyBar(base_dt + timedelta(days=i), 100.0, 102.0, 98.0, 100.0, 1000.0)
        for i in range(80)
    ]
    # Prev bar closes at 100 (>= cloud bottom 100); final bar breaks below cloud bottom 100 with vol >= 1.15x
    bars.append(DailyBar(base_dt + timedelta(days=80), 99.8, 100.0, 94.0, 94.6, 1500.0))

    cand = detect_swing_ichi_cloud_brk_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_ichi_cloud_brk_crypto_short"
    assert cand.direction == "short"
    assert detect_swing_ichi_cloud_brk_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars) is None
    assert detect_swing_ichi_cloud_brk_crypto_short("GAZP", "GAZP_TQBR", bars) is None
    assert detect_swing_ichi_cloud_brk_crypto_short("SRH7", "SRH7_SPBFUT", bars) is None


def test_vortex14_brk15_long_triggers_and_guards_weekends() -> None:
    dates = _weekdays(26)
    # Mild pullback creates VI- >= VI+, then two strong up bars flip VI+ > VI- and break 15d high
    bars = [
        DailyBar(dates[i], 105.0 - i * 0.4, 106.0 - i * 0.4, 104.0 - i * 0.4, 104.5 - i * 0.4, 1000.0)
        for i in range(22)
    ]
    bars.append(DailyBar(dates[22], 95.5, 98.5, 95.0, 98.0, 1000.0))
    bars.append(DailyBar(dates[23], 98.0, 102.0, 97.8, 101.5, 1100.0))
    bars.append(DailyBar(dates[24], 101.5, 106.5, 101.2, 106.0, 1200.0))
    bars.append(DailyBar(dates[25], 106.0, 111.0, 105.8, 110.5, 1800.0))

    cand = detect_swing_vortex14_brk15_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_vortex14_brk15_long"
    assert cand.direction == "long"

    sat = datetime(2026, 2, 14, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, 106.0, 111.0, 105.8, 110.5, 1800.0)]
    assert detect_swing_vortex14_brk15_long("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_vortex14_brk15_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_vortex14_brk15_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_cvi_exp_brk_crypto_long_is_crypto_scoped() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # Wide bars -> narrow compression (CVI <= -15%) -> expansion breakout above 10d high with volume
    bars: list[DailyBar] = [
        DailyBar(base_dt + timedelta(days=i), 100.0, 104.0, 96.0, 100.0, 1000.0)
        for i in range(18)
    ]
    bars.extend(
        DailyBar(base_dt + timedelta(days=18 + j), 100.0, 101.2, 98.8, 100.0, 1000.0)
        for j in range(15)
    )
    bars.extend(
        DailyBar(base_dt + timedelta(days=33 + j), 100.0, 108.0 + j, 99.0, 101.0, 1000.0)
        for j in range(4)
    )
    bars.append(DailyBar(base_dt + timedelta(days=37), 101.0, 115.0, 100.0, 114.2, 1800.0))

    cand = detect_swing_cvi_exp_brk_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_cvi_exp_brk_crypto_long"
    assert cand.direction == "long"
    assert detect_swing_cvi_exp_brk_crypto_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars) is None
    assert detect_swing_cvi_exp_brk_crypto_long("SBER", "SBER_TQBR", bars) is None
    assert detect_swing_cvi_exp_brk_crypto_long("SiH7", "SiH7_SPBFUT", bars) is None


def test_ifish5_os_ols_crypto_long_is_crypto_scoped() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # 41-bar uptrend keeps OLS(40) > 0 while mild pauses keep RSI(5) well below 100
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(41):
        step = 2.6 if i % 2 == 0 else -0.4
        px += step
        bars.append(
            DailyBar(
                base_dt + timedelta(days=i),
                px - 0.5,
                px + 1.0,
                px - 1.0,
                px,
                1000.0,
            )
        )
    # 7-bar pullback drives Inverse Fisher RSI(5, WMA9) <= -0.5 while OLS(40) stays > 0
    c = bars[-1].close
    for j in range(7):
        c -= 2.5
        bars.append(
            DailyBar(base_dt + timedelta(days=41 + j), c + 1.5, c + 2.0, c - 0.5, c, 1000.0)
        )
    # Turn-up bar closes above prior high in upper 40% of range
    prev_hi = bars[-1].high
    bars.append(
        DailyBar(base_dt + timedelta(days=48), c, prev_hi + 6.0, c - 0.3, prev_hi + 5.5, 1300.0)
    )

    cand = detect_swing_ifish5_os_ols_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_ifish5_os_ols_crypto_long"
    assert cand.direction == "long"
    assert detect_swing_ifish5_os_ols_crypto_long("TSLAPERPA", "TSLAPERPA_SPBDMFUT", bars) is None
    assert detect_swing_ifish5_os_ols_crypto_long("GAZP", "GAZP_TQBR", bars) is None
    assert detect_swing_ifish5_os_ols_crypto_long("SRH7", "SRH7_SPBFUT", bars) is None


def test_bop_shift_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(28)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 100.0, 102.0, 99.0, 100.5, 1000.0)
        for i in range(22)
    ]
    # 5 bullish bars push prior 5d avg BoP well above +0.15
    for j in range(5):
        px = 100.5 + j * 1.0
        bars.append(DailyBar(dates[22 + j], px - 0.5, px + 1.1, px - 0.6, px + 0.9, 1000.0))
    prev_lo = bars[-1].low
    # Sharp bearish bar: BoP <= -0.50, vol >= 1.2x, closes below prior low
    bars.append(
        DailyBar(dates[27], prev_lo + 2.5, prev_lo + 2.8, prev_lo - 4.0, prev_lo - 3.5, 1600.0)
    )

    cand = detect_swing_bop_shift_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_bop_shift_short"
    assert cand.direction == "short"

    sat = datetime(2026, 2, 14, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [
        *bars[:-1],
        DailyBar(sat, prev_lo + 2.5, prev_lo + 2.8, prev_lo - 4.0, prev_lo - 3.5, 1600.0),
    ]
    assert detect_swing_bop_shift_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_bop_shift_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_bop_shift_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_ao_saucer_crypto_short_is_crypto_scoped() -> None:
    base_dt = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    # Steep decline keeps AO(5,34) deeply negative; 5 flat bars set baseline so bounce lifts SMA5 monotonically
    bars: list[DailyBar] = [
        DailyBar(
            base_dt + timedelta(days=i),
            240.0 - i * 2.5,
            241.0 - i * 2.5,
            239.0 - i * 2.5,
            239.5 - i * 2.5,
            1000.0,
        )
        for i in range(32)
    ]
    tail_c = bars[-1].close
    bars.extend(
        DailyBar(base_dt + timedelta(days=32 + j), tail_c, tail_c + 1.0, tail_c - 1.0, tail_c, 1000.0)
        for j in range(5)
    )
    bars.append(DailyBar(base_dt + timedelta(days=37), tail_c, tail_c + 3.0, tail_c - 0.5, tail_c + 2.0, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=38), tail_c + 2.0, tail_c + 6.0, tail_c + 1.5, tail_c + 5.0, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=39), tail_c + 5.0, tail_c + 10.0, tail_c + 4.5, tail_c + 8.5, 1000.0))
    # Sharp turn-down bar breaks prior low while AO(5,34) remains deeply negative and turns down
    bars.append(DailyBar(base_dt + timedelta(days=40), tail_c + 5.0, tail_c + 5.5, tail_c - 40.0, tail_c - 38.0, 1300.0))

    cand = detect_swing_ao_saucer_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_ao_saucer_crypto_short"
    assert cand.direction == "short"
    assert detect_swing_ao_saucer_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars) is None
    assert detect_swing_ao_saucer_crypto_short("GAZP", "GAZP_TQBR", bars) is None
    assert detect_swing_ao_saucer_crypto_short("SRH7", "SRH7_SPBFUT", bars) is None


def test_ao_twin_peaks_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(64)
    # Build positive AO > 0 with first big surge, shallow dip, smaller second peak, and breakdown
    closes = [100.0 + i * 0.4 for i in range(34)]
    # First peak wave (idx 34..48): strong rally then pullback keeping AO > 0
    closes.extend([closes[-1] + j * 2.2 for j in range(1, 8)])
    closes.extend([closes[-1] - j * 1.4 for j in range(1, 8)])
    # Mild upward drift + smaller peak + turn-down bar
    closes.extend([closes[-1] + 0.6 for _ in range(10)])
    closes.extend([closes[-1] + 2.5, closes[-1] + 3.2, closes[-1] + 2.0, closes[-1] + 3.8, closes[-1] - 4.0])
    # Trim or adjust to exactly 64 bars
    closes = closes[:64]
    bars: list[DailyBar] = []
    for i, c in enumerate(closes):
        bars.append(DailyBar(dates[i], c - 0.2, c + 1.2, c - 1.2, c, 1000.0))

    # Search minimal synthetic profile verifying detector accepts exact twin-peak wave
    found = None
    for end in range(60, len(bars) + 1):
        cand = detect_swing_ao_twin_peaks_short("SBER", "SBER_TQBR", bars[:end])
        if cand is not None:
            found = (end, cand)
            break
    if found is None:
        # Use a cleaner controlled two-wave price path keeping AO strictly > 0
        c2: list[float] = [100.0 + i * 1.0 for i in range(36)]
        c2.extend([136.0, 141.0, 146.0, 151.0, 156.0, 161.0, 166.0, 164.0, 160.0, 156.0, 152.0, 150.0, 149.0])
        c2.extend([150.0, 152.0, 154.0, 156.0, 158.0, 160.0, 162.0, 163.0, 162.0, 161.0, 159.0, 156.0, 152.0, 147.0])
        bars = [
            DailyBar(dates[i], c - 0.3, c + 0.8, c - 0.8, c, 1000.0)
            for i, c in enumerate(c2[: len(dates)])
        ]
        for end in range(60, len(bars) + 1):
            cand = detect_swing_ao_twin_peaks_short("SBER", "SBER_TQBR", bars[:end])
            if cand is not None:
                found = (end, cand)
                break
    assert found is not None
    end, cand = found
    assert cand.signal_type == "swing_ao_twin_peaks_short"
    assert cand.direction == "short"

    sat = datetime(2026, 4, 4, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    last = bars[end - 1]
    bars_sat = [*bars[: end - 1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_ao_twin_peaks_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_ao_twin_peaks_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None


def test_vwap10_pb_short_triggers_and_guards_weekends() -> None:
    dates = _weekdays(48)
    # 41-bar downward OLS channel (slope < 0)
    bars: list[DailyBar] = [
        DailyBar(
            dates[i],
            180.0 - i * 1.0,
            181.0 - i * 1.0,
            179.0 - i * 1.0,
            179.5 - i * 1.0,
            1000.0,
        )
        for i in range(41)
    ]
    base = bars[-1].close
    # 6-bar bounce pushes close above rolling 10-bar VWAP
    for j in range(6):
        px = base + (j + 1) * 1.5
        bars.append(DailyBar(dates[41 + j], px - 0.5, px + 0.8, px - 0.6, px + 0.4, 1000.0))
    prev_lo = bars[-1].low
    # Breakdown closes below 10d VWAP, below prior low, and in lower 40% of range
    bars.append(
        DailyBar(dates[47], prev_lo + 0.3, prev_lo + 0.5, base - 2.0, base - 1.6, 1400.0)
    )

    cand = detect_swing_vwap10_pb_short("LKOH", "LKOH_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_vwap10_pb_short"
    assert cand.direction == "short"

    sat = datetime(2026, 3, 21, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(sat, prev_lo + 0.3, prev_lo + 0.5, base - 2.0, base - 1.6, 1400.0)]
    assert detect_swing_vwap10_pb_short("LKOH", "LKOH_TQBR", bars_sat) is None
    assert detect_swing_vwap10_pb_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_vwap10_pb_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_allig_mouth_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # Long gentle uptrend then steep accelerating downtrend opens bearish Alligator mouth
    bars: list[DailyBar] = [
        DailyBar(dates[i], 200.0 + i * 0.2, 201.0 + i * 0.2, 199.0 + i * 0.2, 200.2 + i * 0.2, 1000.0)
        for i in range(95)
    ]
    base = bars[-1].close
    for j in range(30):
        px = base - j * 1.4
        bars.append(DailyBar(dates[95 + j], px + 0.6, px + 1.0, px - 1.0, px, 1000.0))
    # Clear 5-bar down-fractal low at idx 127 (flanked by strictly higher lows on 125,126,128,129)
    low_ref = bars[-1].close
    bars.append(DailyBar(dates[125], low_ref - 1.0, low_ref, low_ref - 2.0, low_ref - 1.2, 1000.0))
    bars.append(DailyBar(dates[126], low_ref - 1.2, low_ref - 0.2, low_ref - 2.5, low_ref - 1.5, 1000.0))
    frac_low = low_ref - 6.0
    bars.append(DailyBar(dates[127], low_ref - 1.5, low_ref - 0.8, frac_low, low_ref - 3.0, 1000.0))
    bars.append(DailyBar(dates[128], low_ref - 3.0, low_ref - 1.5, low_ref - 4.0, low_ref - 3.5, 1000.0))
    bars.append(DailyBar(dates[129], low_ref - 3.5, low_ref - 2.0, low_ref - 4.5, low_ref - 4.0, 1000.0))
    # Steep accelerating leg expands (Jaw - Lips) while staying above frac_low on prev bar, then breaks frac_low
    bars.append(DailyBar(dates[130], low_ref - 4.0, low_ref - 3.2, frac_low + 0.3, frac_low + 0.5, 1000.0))
    bars.append(DailyBar(dates[131], frac_low + 0.4, frac_low + 0.8, frac_low - 8.0, frac_low - 7.5, 1400.0))
    sample = bars[:132]

    cand = detect_swing_allig_mouth_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_allig_mouth_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_allig_mouth_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    last = sample[-1]
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_allig_mouth_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_allig_mouth_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_allig_mouth_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_kvo_sig_dn_ols_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # 120-bar downward OLS(40) trend with a mid-section heavy-volume bounce pushing KVO above signal
    bars: list[DailyBar] = []
    px = 260.0
    for i in range(118):
        px -= 0.7
        bars.append(DailyBar(dates[i], px + 0.5, px + 1.2, px - 1.2, px, 1000.0))
    # 12-bar volume-heavy bounce lifts KVO above its 13-EMA signal while OLS(40) remains negative
    for j in range(12):
        px += 1.0
        bars.append(DailyBar(dates[118 + j], px - 0.5, px + 2.5, px - 1.0, px + 0.8, 3500.0))
    # Steep down bar reverses Volume Force negatively so KVO crosses below signal and breaks prior low
    prev_lo = bars[-1].low
    bars.append(
        DailyBar(dates[130], prev_lo + 1.5, prev_lo + 2.0, prev_lo - 12.0, prev_lo - 11.5, 9000.0)
    )
    bars.append(
        DailyBar(dates[131], prev_lo - 11.0, prev_lo - 10.5, prev_lo - 26.0, prev_lo - 25.0, 12000.0)
    )
    found_idx = None
    found_cand = None
    for end in range(125, len(bars) + 1):
        cand = detect_swing_kvo_sig_dn_ols_short("SiH7", "SiH7_SPBFUT", bars[:end])
        if cand is not None:
            found_idx = end
            found_cand = cand
            break
    assert found_idx is not None
    assert found_cand is not None
    assert found_cand.signal_type == "swing_kvo_sig_dn_ols_short"
    assert found_cand.direction == "short"

    sample = bars[:found_idx]
    cand_120 = detect_swing_kvo_sig_dn_ols_short("SiH7", "SiH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == found_cand.entry_mid

    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    last = sample[-1]
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_kvo_sig_dn_ols_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_kvo_sig_dn_ols_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_kvo_sig_dn_ols_short("SiH7", "SiH7_SPBFUT", bars_sat) is not None


def test_vwrsi10_gap_m8_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # Mild low-volume up-drift paired with heavier down-days creates VW-RSI(10) - RSI(10) <= -8
    bars: list[DailyBar] = []
    px = 120.0
    for i in range(130):
        if i % 3 == 0:
            nxt = px - 1.2
            bars.append(DailyBar(dates[i], px, px + 0.4, nxt - 0.3, nxt, 5000.0))
        else:
            nxt = px + 0.8
            bars.append(DailyBar(dates[i], px, nxt + 0.3, px - 0.3, nxt, 600.0))
        px = nxt
    prev_lo = bars[-1].low
    # Heavy-volume breakdown closing below prior low in lower 40% of range
    bars.append(
        DailyBar(dates[130], prev_lo + 0.3, prev_lo + 0.5, prev_lo - 4.0, prev_lo - 3.6, 8000.0)
    )
    sample = bars[:131]

    cand = detect_swing_vwrsi10_gap_m8_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vwrsi10_gap_m8_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_vwrsi10_gap_m8_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Close above upper 40% or equal volume must fail
    last = sample[-1]
    assert (
        detect_swing_vwrsi10_gap_m8_short(
            "SBER",
            "SBER_TQBR",
            [*sample[:-1], DailyBar(last.ts, last.open, last.high, last.low, last.low + 0.8 * (last.high - last.low), last.volume)],
        )
        is None
    )
    flat_vol = [DailyBar(b.ts, b.open, b.high, b.low, b.close, 1000.0) for b in sample]
    assert detect_swing_vwrsi10_gap_m8_short("SBER", "SBER_TQBR", flat_vol) is None

    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_vwrsi10_gap_m8_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_vwrsi10_gap_m8_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_vwrsi10_gap_m8_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_tsi_rma30_zero_dn_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(155)
    # Long gentle uptrend pushes double-RMA TSI(30,13) clearly above 0, then selloff crosses < 0
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(105):
        px += 1.0 if i % 4 != 0 else -0.2
        bars.append(DailyBar(dates[i], px - 0.3, px + 0.6, px - 0.6, px, 1000.0))
    for j in range(50):
        px -= 1.5
        bars.append(DailyBar(dates[105 + j], px + 0.8, px + 1.0, px - 1.2, px - 1.0, 1400.0))

    found_idx = None
    found_cand = None
    for end in range(121, len(bars) + 1):
        cand = detect_swing_tsi_rma30_zero_dn_short("SBER", "SBER_TQBR", bars[:end])
        if cand is not None:
            found_idx = end
            found_cand = cand
            break
    assert found_idx is not None
    assert found_cand is not None
    assert found_cand.signal_type == "swing_tsi_rma30_zero_dn_short"
    assert found_cand.direction == "short"

    sample = bars[:found_idx]
    cand_120 = detect_swing_tsi_rma30_zero_dn_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == found_cand.entry_mid

    # Close in upper 60% of range must be rejected
    last = sample[-1]
    assert (
        detect_swing_tsi_rma30_zero_dn_short(
            "SBER",
            "SBER_TQBR",
            [
                *sample[:-1],
                DailyBar(
                    last.ts,
                    last.open,
                    last.high,
                    last.low,
                    last.low + 0.8 * (last.high - last.low),
                    last.volume,
                ),
            ],
        )
        is None
    )

    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_tsi_rma30_zero_dn_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_tsi_rma30_zero_dn_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_tsi_rma30_zero_dn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_starc20_up_brk_long_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = [
        DailyBar(
            dates[i],
            100.0 + (0.6 if i % 2 == 0 else -0.6),
            101.5 + (0.6 if i % 2 == 0 else -0.6),
            98.5 + (0.6 if i % 2 == 0 else -0.6),
            100.0 + (0.5 if i % 2 == 0 else -0.5),
            1000.0,
        )
        for i in range(130)
    ]
    # Breakout bar clearly above SMA(20) + 1.5*Wilder_ATR(14), vol >= 1.15x, close in upper 35%
    bars.append(DailyBar(dates[130], 100.5, 110.5, 100.2, 109.8, 1600.0))
    sample = bars[:131]

    cand = detect_swing_starc20_up_brk_long("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_starc20_up_brk_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_starc20_up_brk_long("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume or weak close position must be rejected
    last = sample[-1]
    assert (
        detect_swing_starc20_up_brk_long(
            "MXH7",
            "MXH7_SPBFUT",
            [*sample[:-1], DailyBar(last.ts, last.open, last.high, last.low, last.close, 1000.0)],
        )
        is None
    )
    assert (
        detect_swing_starc20_up_brk_long(
            "MXH7",
            "MXH7_SPBFUT",
            [
                *sample[:-1],
                DailyBar(last.ts, last.open, last.high + 10.0, last.low, last.close, last.volume),
            ],
        )
        is None
    )

    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_starc20_up_brk_long("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_starc20_up_brk_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_starc20_up_brk_long("MXH7", "MXH7_SPBFUT", bars_sat) is not None


def test_nvi_pvi_conf_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # Build rising volume-up/volume-down bars so both NVI and PVI trend well above SMA(30)
    # then drop sharply on lower volume so NVI crosses below SMA(30) while PVI drops below SMA(30).
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(132):
        up_vol = i % 2 == 0
        vol = 1200.0 if up_vol else 800.0
        px = px + (0.2 if i < 120 else 0.0)
        bars.append(DailyBar(dates[i], px - 0.5, px + 1.0, px - 1.0, px, vol))
    # Force PVI below SMA(30) first via a sharp high-volume selloff bar
    bars.append(DailyBar(dates[132], px, px + 0.5, px - 6.0, px - 5.5, 1600.0))
    # Trigger bar: lower volume selloff pushes NVI below SMA(30) while PVI stays below SMA(30)
    bars.append(DailyBar(dates[133], px - 5.5, px - 5.0, px - 12.0, px - 11.5, 700.0))
    sample = bars[:134]

    cand = detect_swing_nvi_pvi_conf_short("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_nvi_pvi_conf_short"
    assert cand.direction == "short"

    # Scale-invariance / exact 120-bar trailing slice parity
    cand_120 = detect_swing_nvi_pvi_conf_short("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Continuing below SMA(30) on the next bar without a fresh cross must not re-fire
    last = sample[-1]
    extra = DailyBar(dates[134], last.close, last.close + 0.5, last.close - 2.0, last.close - 1.8, 600.0)
    assert detect_swing_nvi_pvi_conf_short("MXH7", "MXH7_SPBFUT", [*sample, extra]) is None

    # Weak close position (upper 60% of range) must be rejected
    assert (
        detect_swing_nvi_pvi_conf_short(
            "MXH7",
            "MXH7_SPBFUT",
            [
                *sample[:-1],
                DailyBar(
                    last.ts,
                    last.open,
                    last.high,
                    last.low,
                    last.low + 0.8 * (last.high - last.low),
                    last.volume,
                ),
            ],
        )
        is None
    )

    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_nvi_pvi_conf_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_nvi_pvi_conf_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_nvi_pvi_conf_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None


def test_starc_sqz_up_long_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    bars: list[DailyBar] = []
    # First 111 bars: wide oscillating swings so historical BBW(20) is large
    for i in range(111):
        px = 100.0 + (8.0 if (i // 5) % 2 == 0 else -8.0)
        bars.append(DailyBar(dates[i], px - 1.0, px + 3.0, px - 3.0, px, 1000.0))
    # Compression phase (22 bars > 20-bar BB window): tight BBW(20) well inside bottom 30%
    for i in range(111, 133):
        px = 100.0 + (0.05 if i % 2 == 0 else -0.05)
        bars.append(DailyBar(dates[i], px - 0.1, px + 0.3, px - 0.3, px, 1000.0))
    # Breakout bar: strong close above SMA20 + 1.5*Wilder_ATR14 on 2x volume, cp >= 0.65
    bars.append(DailyBar(dates[133], 100.0, 106.5, 99.8, 106.2, 2000.0))
    sample = bars[:134]

    cand = detect_swing_starc_sqz_up_long("SIH7", "SIH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_starc_sqz_up_long"
    assert cand.direction == "long"

    cand_120 = detect_swing_starc_sqz_up_long("SIH7", "SIH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume must reject
    last = sample[-1]
    low_vol = [*sample[:-1], DailyBar(last.ts, last.open, last.high, last.low, last.close, 900.0)]
    assert detect_swing_starc_sqz_up_long("SIH7", "SIH7_SPBFUT", low_vol) is None

    # Weak close position must reject
    weak_cp = [*sample[:-1], DailyBar(last.ts, last.open, 109.0, 99.8, 104.5, 2000.0)]
    assert detect_swing_starc_sqz_up_long("SIH7", "SIH7_SPBFUT", weak_cp) is None

    # Weekend filtering: TQBR / US eq perps blocked, SPBFUT allowed
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_starc_sqz_up_long("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_starc_sqz_up_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_starc_sqz_up_long("SIH7", "SIH7_SPBFUT", bars_sat) is not None


def test_wcci14_zlr_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # Prolonged steady decline pushes CCI(14) negative for >6 bars
    bars: list[DailyBar] = []
    px = 200.0
    for i in range(129):
        px -= 0.8
        bars.append(DailyBar(dates[i], px + 0.5, px + 1.0, px - 0.6, px, 1000.0))
    # Two-bar modest bounce lifts CCI(14) above -60 while staying < 0
    bars.append(DailyBar(dates[129], px, px + 3.5, px - 0.2, px + 3.2, 1000.0))
    bars.append(DailyBar(dates[130], px + 3.2, px + 5.2, px + 2.8, px + 4.8, 1000.0))
    # Rejection breakdown bar below prev.low with cp <= 0.40 and sharp CCI drop <= -15
    prev = bars[-1]
    bars.append(DailyBar(dates[131], prev.close, prev.close + 0.2, prev.low - 4.5, prev.low - 4.2, 1200.0))
    sample = bars[:132]

    cand = detect_swing_wcci14_zlr_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_wcci14_zlr_short"
    assert cand.direction == "short"

    cand_120 = detect_swing_wcci14_zlr_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Monotonically rising prices cannot trigger a bearish ZLR
    assert detect_swing_wcci14_zlr_short("SBER", "SBER_TQBR", _bars(132)) is None

    # Weekend filtering
    last = sample[-1]
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_wcci14_zlr_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_wcci14_zlr_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_wcci14_zlr_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None


def test_itrend_pb_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    bars: list[DailyBar] = []
    px = 200.0
    for i in range(126):
        px -= 0.7
        bars.append(DailyBar(dates[i], px + 0.4, px + 0.9, px - 0.5, px, 1000.0))
    # Weak 4-bar bounce below falling ITrend
    for j in range(4):
        px += 0.35
        bars.append(DailyBar(dates[126 + j], px - 0.2, px + 0.5, px - 0.3, px, 1000.0))
    prev = bars[-1]
    # Breakdown bar below prev.low and ITrend, cp <= 0.40
    bars.append(DailyBar(dates[130], prev.close, prev.close + 0.2, prev.low - 3.5, prev.low - 3.2, 1100.0))
    sample = bars[:131]

    cand = detect_swing_itrend_pb_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_itrend_pb_short"
    assert cand.direction == "short"

    cand_120 = detect_swing_itrend_pb_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Rising market must not trigger
    assert detect_swing_itrend_pb_short("SBER", "SBER_TQBR", _bars(131)) is None

    # Weekend filtering
    last = sample[-1]
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_itrend_pb_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_itrend_pb_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_itrend_pb_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None


def test_alma_x10_30_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    bars: list[DailyBar] = []
    # Gentle uptrend so ALMA(10) starts above ALMA(30)
    px = 100.0
    for i in range(118):
        px += 0.5
        bars.append(DailyBar(dates[i], px - 0.2, px + 0.6, px - 0.6, px, 1000.0))
    # Gradual roll-over so ALMA(10) converges toward ALMA(30)
    for j in range(12):
        px -= 0.45 if j < 8 else 1.2
        bars.append(DailyBar(dates[118 + j], px + 0.3, px + 0.8, px - 0.8, px - 0.1, 1000.0))
    # Find first bar where ALMA(10) crosses below ALMA(30) with elevated volume and low close
    sample: list[DailyBar] | None = None
    for end in range(122, len(dates)):
        cur_base = bars[:end]
        if end > len(bars):
            px -= 1.8
            bars.append(DailyBar(dates[end - 1], px + 1.0, px + 1.2, px - 1.5, px - 1.3, 1500.0))
            cur_base = bars[:end]
        else:
            last = cur_base[-1]
            cur_base = [
                *cur_base[:-1],
                DailyBar(last.ts, last.open, last.high, last.low, last.low + 0.1 * (last.high - last.low), 1500.0),
            ]
        if detect_swing_alma_x10_30_short("SBER", "SBER_TQBR", cur_base) is not None:
            sample = cur_base
            break
    assert sample is not None
    cand = detect_swing_alma_x10_30_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_alma_x10_30_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_alma_x10_30_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume must block trigger
    last = sample[-1]
    low_vol = [*sample[:-1], DailyBar(last.ts, last.open, last.high, last.low, last.close, 900.0)]
    assert detect_swing_alma_x10_30_short("SBER", "SBER_TQBR", low_vol) is None

    # Monotonic uptrend must never trigger
    assert detect_swing_alma_x10_30_short("SBER", "SBER_TQBR", _bars(130)) is None

    # Weekend filtering on TQBR and US eq perps, raw kept on SPBFUT
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_alma_x10_30_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_alma_x10_30_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_alma_x10_30_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None


def test_cks8_brk_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(124):
        px += 0.25 if i % 2 == 0 else 0.15
        bars.append(DailyBar(dates[i], px - 0.1, px + 0.5, px - 0.5, px, 1000.0))
    # Sharp drop breaking below Chande Kroll Stop(8, 1.0, 7) on elevated volume
    sample: list[DailyBar] | None = None
    for j in range(10):
        px -= 1.6 if j == 0 else 2.2
        bar = DailyBar(dates[124 + j], px + 1.2, px + 1.4, px - 1.0, px - 0.9, 1500.0)
        bars.append(bar)
        if detect_swing_cks8_brk_short("SBER", "SBER_TQBR", bars) is not None:
            sample = list(bars)
            break
    assert sample is not None
    cand = detect_swing_cks8_brk_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cks8_brk_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_cks8_brk_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume must block trigger
    last = sample[-1]
    low_vol = [*sample[:-1], DailyBar(last.ts, last.open, last.high, last.low, last.close, 900.0)]
    assert detect_swing_cks8_brk_short("SBER", "SBER_TQBR", low_vol) is None

    # Monotonic uptrend must never trigger
    assert detect_swing_cks8_brk_short("SBER", "SBER_TQBR", _bars(130)) is None

    # Weekend filtering on TQBR and US eq perps, raw kept on SPBFUT and crypto perps
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_cks8_brk_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_cks8_brk_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_cks8_brk_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None
    assert detect_swing_cks8_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_svr5_20_lo70_dn_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    bars: list[DailyBar] = []
    # High-volatility regime first so ATR(20) stays elevated (~4.0), then tight coil so ATR(5)/ATR(20) <= 0.70
    px = 120.0
    for i in range(118):
        amp = 3.0 if i % 2 == 0 else 2.5
        bars.append(DailyBar(dates[i], px, px + amp, px - amp, px + (0.4 if i % 2 == 0 else -0.4), 1000.0))
    for i in range(118, 128):
        bars.append(DailyBar(dates[i], px, px + 0.5, px - 0.5, px, 1000.0))
    # Breakdown below 10d low with weak close (<= 40% of range)
    brk = DailyBar(dates[128], px - 0.1, px, px - 2.0, px - 1.9, 1000.0)
    sample = [*bars, brk]
    cand = detect_swing_svr5_20_lo70_dn_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svr5_20_lo70_dn_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_svr5_20_lo70_dn_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 40% of range) must block trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.6 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_svr5_20_lo70_dn_short("SBER", "SBER_TQBR", hi_close) is None

    # Monotonic uptrend must never trigger
    assert detect_swing_svr5_20_lo70_dn_short("SBER", "SBER_TQBR", _bars(130)) is None

    # Weekend filtering on TQBR and US eq perps, raw kept on SPBFUT and crypto perps
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_svr5_20_lo70_dn_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_svr5_20_lo70_dn_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_svr5_20_lo70_dn_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None
    assert detect_swing_svr5_20_lo70_dn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_gann3_sma50_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    bars: list[DailyBar] = []
    px = 140.0
    # Gradual decline so last close sits well below SMA(50), then short bounce flipping Gann(3) bull
    for i in range(120):
        px -= 0.35
        bars.append(DailyBar(dates[i], px + 0.2, px + 0.6, px - 0.6, px, 1000.0))
    for i in range(120, 126):
        px += 0.9
        bars.append(DailyBar(dates[i], px - 0.4, px + 0.5, px - 0.5, px, 1000.0))
    # Bearish flip below 3-day SMA of lows while still below SMA(50)
    sample: list[DailyBar] | None = None
    for j in range(6):
        px -= 2.0
        bar = DailyBar(dates[126 + j], px + 1.4, px + 1.5, px - 1.0, px - 0.9, 1000.0)
        bars.append(bar)
        if detect_swing_gann3_sma50_short("SBER", "SBER_TQBR", bars) is not None:
            sample = list(bars)
            break
    assert sample is not None
    cand = detect_swing_gann3_sma50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_gann3_sma50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_gann3_sma50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Monotonic uptrend (above SMA50) must never trigger
    assert detect_swing_gann3_sma50_short("SBER", "SBER_TQBR", _bars(130)) is None

    # Weekend filtering on TQBR and US eq perps, raw kept on SPBFUT and crypto perps
    last = sample[-1]
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    bars_sat = [*sample[:-1], DailyBar(sat, last.open, last.high, last.low, last.close, last.volume)]
    assert detect_swing_gann3_sma50_short("SBER", "SBER_TQBR", bars_sat) is None
    assert detect_swing_gann3_sma50_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_sat) is None
    assert detect_swing_gann3_sma50_short("MXH7", "MXH7_SPBFUT", bars_sat) is not None
    assert detect_swing_gann3_sma50_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_sat) is not None


def test_vcp_adr_crypto_brk_short_is_crypto_scoped_and_checks_gates() -> None:
    base_dt = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    # Bars 0..104: steady range 4.0; 105..114: 10d window; 115..124: tighter 2.4 -> 1.6 -> 0.8
    # Build 130 bars with ADR5 < ADR10 < ADR20 and ADR5/ADR20 <= 0.80
    px = 100.0
    for i in range(130):
        if i < 120:
            amp = 3.0  # range 6.0
        elif i < 125:
            amp = 1.5  # range 3.0
        else:
            amp = 0.8  # range 1.6
        bars.append(DailyBar(base_dt + timedelta(days=i), px, px + amp, px - amp, px, 1000.0))
    # Breakdown bar below 10-day low (98.5 - tiny margin -> 97.0) with volume >= 1.15x and cp <= 0.40
    brk = DailyBar(base_dt + timedelta(days=130), 99.8, 100.0, 96.5, 96.8, 1400.0)
    sample = [*bars, brk]

    cand = detect_swing_vcp_adr_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vcp_adr_crypto_brk_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_vcp_adr_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-crypto instruments must be ignored
    assert detect_swing_vcp_adr_crypto_brk_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vcp_adr_crypto_brk_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_vcp_adr_crypto_brk_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume blocks trigger
    low_vol = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
    assert detect_swing_vcp_adr_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", low_vol) is None

    # Strong close (> 40% of range) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_vcp_adr_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", hi_close) is None

    # Flat uniform ranges (no ADR contraction) block trigger
    flat = [DailyBar(base_dt + timedelta(days=i), px, px + 2.0, px - 2.0, px, 1000.0) for i in range(130)]
    flat.append(DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, brk.volume))
    assert detect_swing_vcp_adr_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", flat) is None

    # Weekend crypto bar is allowed (24/7 market)
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_vcp_adr_crypto_brk_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", bars_sat) is not None

    # Monotonic uptrend never triggers
    assert detect_swing_vcp_adr_crypto_brk_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", _bars(130)) is None


def test_ui14_q3_crypto_short_is_crypto_scoped_and_checks_gates() -> None:
    base_dt = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    # 110 bars of gentle uptrend keep Ulcer Index(14) near zero, then shallow drift builds small Q3 baseline,
    # followed by a sharp drop below SMA(50) and prior low with weak close (<=40%).
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(125):
        if i < 90:
            px = 100.0 + i * 0.4
        else:
            # Small oscillation gives non-degenerate positive Q3 threshold without breaching SMA50
            px = 135.6 - (0.8 if (i % 4 in (1, 2)) else 0.0)
        bars.append(DailyBar(base_dt + timedelta(days=i), px, px + 1.0, px - 1.0, px, 1000.0))
    # One mild slip lifts UI lightly below Q3? Ensure prev bar is <= Q3_prev while final bar spikes sharply below SMA50.
    drop = DailyBar(base_dt + timedelta(days=125), 134.5, 134.8, 121.0, 121.5, 1200.0)
    sample = [*bars, drop]

    cand = detect_swing_ui14_q3_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ui14_q3_crypto_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_ui14_q3_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-crypto instruments must be ignored
    assert detect_swing_ui14_q3_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ui14_q3_crypto_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_ui14_q3_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Strong close (> 40% of range) blocks trigger
    hi_close = [*bars, DailyBar(drop.ts, drop.open, drop.high, drop.low, drop.low + 0.7 * (drop.high - drop.low), drop.volume)]
    assert detect_swing_ui14_q3_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", hi_close) is None

    # Weekend crypto bar is allowed (24/7 market)
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, drop.open, drop.high, drop.low, drop.close, drop.volume)]
    assert detect_swing_ui14_q3_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", bars_sat) is not None

    # Close above SMA(50) blocks trigger even with weak close below prior low
    lo_sma_bars = [
        DailyBar(b.ts, 120.0, 121.0, 119.0, 120.0, 1000.0) if 75 <= i < 90 else b
        for i, b in enumerate(bars)
    ]
    above_sma = [*lo_sma_bars, DailyBar(drop.ts, 136.0, 136.5, 134.0, 134.2, 1200.0)]
    assert detect_swing_ui14_q3_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", above_sma) is None

    # Monotonic uptrend never triggers
    assert detect_swing_ui14_q3_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", _bars(130)) is None

    # Short history (<52 bars) returns None
    assert detect_swing_ui14_q3_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_skew20_neg_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(130)
    # 105 gentle flat/rising bars, then 20-day return window with repeated small gains and 2 sharp downside spikes
    # -> strongly negative skewness (<= -0.70) while price trades below SMA(50).
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(105):
        px = 100.0 + (0.1 if i % 2 == 0 else -0.05)
        bars.append(DailyBar(dates[i], px, px + 0.5, px - 0.5, px, 1000.0))
    # Build 20 prior weekday returns (indices 105..124): mostly +0.4%, two sharp -6.0% crashes
    for j in range(20):
        ret = -0.06 if j in (6, 14) else 0.004
        nxt = px * (1.0 + ret)
        hi = max(px, nxt) + 0.3
        lo = min(px, nxt) - 0.3
        bars.append(DailyBar(dates[105 + j], px, hi, lo, nxt, 1000.0))
        px = nxt
    prev = bars[-1]
    drop = DailyBar(dates[125], prev.close, prev.close + 0.2, prev.low - 2.5, prev.low - 2.2, 1200.0)
    sample = [*bars, drop]

    cand = detect_swing_skew20_neg_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_skew20_neg_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_skew20_neg_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 40% of range) blocks trigger
    hi_close = [*bars, DailyBar(drop.ts, drop.open, drop.high, drop.low, drop.low + 0.7 * (drop.high - drop.low), drop.volume)]
    assert detect_swing_skew20_neg_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, drop.open, drop.high, drop.low, drop.close, drop.volume)]
    assert detect_swing_skew20_neg_short("SBER", "SBER_TQBR", bars_sat) is None

    # Positive skewness (two sharp upside spikes instead of crashes) must not trigger
    pos_bars = list(bars[:105])
    ppx = 100.0
    for j in range(20):
        ret = 0.06 if j in (6, 14) else -0.012
        nxt = ppx * (1.0 + ret)
        pos_bars.append(DailyBar(dates[105 + j], ppx, max(ppx, nxt) + 0.3, min(ppx, nxt) - 0.3, nxt, 1000.0))
        ppx = nxt
    p_prev = pos_bars[-1]
    p_drop = DailyBar(dates[125], p_prev.close, p_prev.close + 0.2, p_prev.low - 2.5, p_prev.low - 2.2, 1200.0)
    assert detect_swing_skew20_neg_short("SBER", "SBER_TQBR", [*pos_bars, p_drop]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_skew20_neg_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_skew20_neg_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_kurt30_hi2_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # 95 calm alternating bars, then 30-weekday return window with one extreme fat-tail drop -> Kurt >= +2.0
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(95):
        px = 100.0 + (0.15 if i % 2 == 0 else -0.10)
        bars.append(DailyBar(dates[i], px, px + 0.4, px - 0.4, px, 1000.0))
    for j in range(30):
        ret = -0.12 if j == 15 else (0.002 if j % 2 == 0 else -0.002)
        nxt = px * (1.0 + ret)
        bars.append(DailyBar(dates[95 + j], px, max(px, nxt) + 0.3, min(px, nxt) - 0.3, nxt, 1000.0))
        px = nxt
    prev = bars[-1]
    drop = DailyBar(dates[125], prev.close, prev.close + 0.2, prev.low - 2.2, prev.low - 2.0, 1200.0)
    sample = [*bars, drop]

    cand = detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kurt30_hi2_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 40% of range) blocks trigger
    hi_close = [*bars, DailyBar(drop.ts, drop.open, drop.high, drop.low, drop.low + 0.7 * (drop.high - drop.low), drop.volume)]
    assert detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, drop.open, drop.high, drop.low, drop.close, drop.volume)]
    assert detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", bars_sat) is None

    # Platykurtic (alternating uniform +/-1% returns, excess kurtosis ~ -2.0) must not trigger
    flat_bars = list(bars[:95])
    fpx = 100.0
    for j in range(30):
        ret = 0.01 if j % 2 == 0 else -0.011
        nxt = fpx * (1.0 + ret)
        flat_bars.append(DailyBar(dates[95 + j], fpx, max(fpx, nxt) + 0.3, min(fpx, nxt) - 0.3, nxt, 1000.0))
        fpx = nxt
    f_prev = flat_bars[-1]
    f_drop = DailyBar(dates[125], f_prev.close, f_prev.close + 0.2, f_prev.low - 2.2, f_prev.low - 2.0, 1200.0)
    assert detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", [*flat_bars, f_drop]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", _bars(135)) is None
    assert detect_swing_kurt30_hi2_short("SiH7", "SiH7_SPBFUT", sample[-40:]) is None


def test_vr2_10_exp_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # 75 flat bars then persistent multi-day trending waves -> VR(10,40) > VR(2,40) and VR(10,40) >= 1.05
    bars: list[DailyBar] = []
    px = 120.0
    for i in range(75):
        px = 120.0 + (0.2 if i % 2 == 0 else -0.2)
        bars.append(DailyBar(dates[i], px, px + 0.4, px - 0.4, px, 1000.0))
    wave_rets = [-0.015] * 12 + [0.006] * 10 + [-0.018] * 15 + [0.004] * 5 + [-0.012] * 8
    for j, step in enumerate(wave_rets):
        nxt = px * (1.0 + step)
        bars.append(DailyBar(dates[75 + j], px, max(px, nxt) + 0.25, min(px, nxt) - 0.25, nxt, 1100.0))
        px = nxt
    prev = bars[-1]
    drop = DailyBar(dates[125], prev.close, prev.close + 0.15, prev.low - 1.6, prev.low - 1.4, 1200.0)
    sample = [*bars, drop]

    cand = detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vr2_10_exp_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 40% of range) blocks trigger
    hi_close = [*bars, DailyBar(drop.ts, drop.open, drop.high, drop.low, drop.low + 0.7 * (drop.high - drop.low), drop.volume)]
    assert detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, drop.open, drop.high, drop.low, drop.close, drop.volume)]
    assert detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", bars_sat) is None

    # Alternating mean-reverting series (VR(10) < VR(2)) must not trigger
    chop_bars = list(bars[:75])
    cpx = 120.0
    for j in range(50):
        step = -0.025 if j % 2 == 0 else 0.022
        nxt = cpx * (1.0 + step)
        chop_bars.append(DailyBar(dates[75 + j], cpx, max(cpx, nxt) + 0.25, min(cpx, nxt) - 0.25, nxt, 1000.0))
        cpx = nxt
    c_prev = chop_bars[-1]
    c_drop = DailyBar(dates[125], c_prev.close, c_prev.close + 0.15, c_prev.low - 1.6, c_prev.low - 1.4, 1200.0)
    assert detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", [*chop_bars, c_drop]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", _bars(135)) is None
    assert detect_swing_vr2_10_exp_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_er28_pb3_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(135)
    # 90 flat bars then efficient downtrend (~-1.2%/day) followed by weak 3-day bounce & breakdown
    bars: list[DailyBar] = []
    px = 140.0
    for i in range(90):
        px = 140.0 + (0.2 if i % 2 == 0 else -0.2)
        bars.append(DailyBar(dates[i], px, px + 0.3, px - 0.3, px, 1000.0))
    for j in range(32):
        nxt = px * 0.988
        bars.append(DailyBar(dates[90 + j], px, px + 0.2, nxt - 0.2, nxt, 1050.0))
        px = nxt
    # 3-bar weak bounce (prev.close > wb[-4].close)
    for k, step in enumerate((0.008, 0.006, 0.005)):
        nxt = px * (1.0 + step)
        bars.append(DailyBar(dates[122 + k], px, nxt + 0.2, px - 0.2, nxt, 900.0))
        px = nxt
    prev = bars[-1]
    drop = DailyBar(dates[125], prev.close, prev.close + 0.15, prev.low - 1.5, prev.low - 1.3, 1200.0)
    sample = [*bars, drop]

    cand = detect_swing_er28_pb3_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_er28_pb3_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_er28_pb3_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 40% of range) blocks trigger
    hi_close = [*bars, DailyBar(drop.ts, drop.open, drop.high, drop.low, drop.low + 0.7 * (drop.high - drop.low), drop.volume)]
    assert detect_swing_er28_pb3_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, drop.open, drop.high, drop.low, drop.close, drop.volume)]
    assert detect_swing_er28_pb3_short("SBER", "SBER_TQBR", bars_sat) is None

    # Choppy alternating series (low ER(28)) must not trigger
    chop_bars = list(bars[:90])
    cpx = 140.0
    for j in range(32):
        step = -0.03 if j % 2 == 0 else 0.025
        nxt = cpx * (1.0 + step)
        chop_bars.append(DailyBar(dates[90 + j], cpx, max(cpx, nxt) + 0.2, min(cpx, nxt) - 0.2, nxt, 1000.0))
        cpx = nxt
    for k, step in enumerate((0.008, 0.006, 0.005)):
        nxt = cpx * (1.0 + step)
        chop_bars.append(DailyBar(dates[122 + k], cpx, nxt + 0.2, cpx - 0.2, nxt, 900.0))
        cpx = nxt
    c_prev = chop_bars[-1]
    c_drop = DailyBar(dates[125], c_prev.close, c_prev.close + 0.15, c_prev.low - 1.5, c_prev.low - 1.3, 1200.0)
    assert detect_swing_er28_pb3_short("SBER", "SBER_TQBR", [*chop_bars, c_drop]) is None

    # Without 3-day bounce (falling into breakdown) must not trigger
    nobnc = list(bars[:122])
    npx = nobnc[-1].close
    for k in range(3):
        nxt = npx * 0.992
        nobnc.append(DailyBar(dates[122 + k], npx, npx + 0.15, nxt - 0.15, nxt, 1000.0))
        npx = nxt
    n_prev = nobnc[-1]
    n_drop = DailyBar(dates[125], n_prev.close, n_prev.close + 0.15, n_prev.low - 1.5, n_prev.low - 1.3, 1200.0)
    assert detect_swing_er28_pb3_short("SBER", "SBER_TQBR", [*nobnc, n_drop]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_er28_pb3_short("SBER", "SBER_TQBR", _bars(135)) is None
    assert detect_swing_er28_pb3_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_vsa_hidsup_crypto_short_is_crypto_scoped_and_checks_guards() -> None:
    base_dt = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 140.0
    for i in range(120):
        px = 140.0 if i < 90 else px * 0.992
        bars.append(DailyBar(base_dt + timedelta(days=i), px, px + 0.6, px - 0.6, px, 1000.0))
    # 4-day bounce (prev.close > wb[-5].close) still below SMA(50)
    for step in (0.008, 0.007, 0.006, 0.005):
        nxt = px * (1.0 + step)
        bars.append(DailyBar(base_dt + timedelta(days=len(bars)), px, nxt + 0.4, px - 0.4, nxt, 1000.0))
        px = nxt
    prev = bars[-1]
    climax = DailyBar(base_dt + timedelta(days=len(bars)), prev.close + 0.5, prev.close + 2.5, prev.close - 1.5, prev.close - 1.2, 1800.0)
    sample = [*bars, climax]

    cand = detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vsa_hidsup_crypto_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-crypto instruments must be ignored
    assert detect_swing_vsa_hidsup_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vsa_hidsup_crypto_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_vsa_hidsup_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume (<1.6x) blocks trigger
    lo_vol = [*bars, DailyBar(climax.ts, climax.open, climax.high, climax.low, climax.close, 1200.0)]
    assert detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", lo_vol) is None

    # Strong close (>35% of range) blocks trigger
    hi_close = [*bars, DailyBar(climax.ts, climax.open, climax.high, climax.low, climax.low + 0.6 * (climax.high - climax.low), climax.volume)]
    assert detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", hi_close) is None

    # Weekend crypto bar is allowed (24/7 market)
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, climax.open, climax.high, climax.low, climax.close, climax.volume)]
    assert detect_swing_vsa_hidsup_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", bars_sat) is not None

    # Without 4-day bounce (falling) blocks trigger
    nobnc = list(bars[:120])
    npx = nobnc[-1].close
    for _ in range(4):
        nxt = npx * 0.992
        nobnc.append(DailyBar(base_dt + timedelta(days=len(nobnc)), npx, npx + 0.3, nxt - 0.3, nxt, 1000.0))
        npx = nxt
    np_ = nobnc[-1]
    n_climax = DailyBar(base_dt + timedelta(days=len(nobnc)), np_.close + 0.5, np_.close + 2.5, np_.close - 1.5, np_.close - 1.2, 1800.0)
    assert detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*nobnc, n_climax]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", _bars(130)) is None
    assert detect_swing_vsa_hidsup_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_pk5_20_lo75_s50_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(130)
    bars: list[DailyBar] = []
    px = 120.0
    for i in range(125):
        if i < 95:
            px = 120.0
            span = 4.0
        elif i < 120:
            px = 112.0
            span = 4.0
        else:
            # Trailing 4 bars compress sharply (PK5/PK20 <= 0.75) below SMA(50)
            px = 110.0
            span = 1.0
        bars.append(DailyBar(dates[i], px, px + span * 0.5, px - span * 0.5, px, 1000.0))
    prev = bars[-1]
    drop = DailyBar(dates[125], prev.close, prev.close + 0.1, prev.low - 0.8, prev.low - 0.7, 1100.0)
    sample = [*bars, drop]

    cand = detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_pk5_20_lo75_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (>40% of range) blocks trigger
    hi_close = [*bars, DailyBar(drop.ts, drop.open, drop.high, drop.low, drop.low + 0.7 * (drop.high - drop.low), drop.volume)]
    assert detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, drop.open, drop.high, drop.low, drop.close, drop.volume)]
    assert detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", bars_sat) is None

    # Expanding range (no Parkinson compression) blocks trigger
    wide_bars = [
        DailyBar(b.ts, b.open, b.close + 3.5, b.close - 3.5, b.close, b.volume) if i >= 120 else b
        for i, b in enumerate(bars)
    ]
    w_prev = wide_bars[-1]
    w_drop = DailyBar(dates[125], w_prev.close, w_prev.close + 0.1, w_prev.low - 0.8, w_prev.low - 0.7, 1100.0)
    assert detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", [*wide_bars, w_drop]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", _bars(130)) is None
    assert detect_swing_pk5_20_lo75_s50_short("MXH7", "MXH7_SPBFUT", sample[-40:]) is None


def test_darvas5_s50_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(130)
    bars: list[DailyBar] = []
    for i in range(120):
        px = 120.0 if i < 95 else 110.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    # 5-weekday consolidation box (wb[-6:-1]): floor 107.0 set on day 0 and held >= 4 days
    box_spec = (
        (110.0, 111.5, 107.0, 109.5),
        (109.5, 111.0, 108.0, 109.0),
        (109.0, 110.8, 107.8, 109.2),
        (109.2, 110.5, 107.5, 108.8),
        (108.8, 110.2, 107.6, 108.5),
    )
    for j, (op, hi, lo, cl) in enumerate(box_spec):
        bars.append(DailyBar(dates[120 + j], op, hi, lo, cl, 1000.0))
    brk = DailyBar(dates[125], 108.2, 108.4, 104.5, 105.0, 1000.0)
    sample = [*bars, brk]

    cand = detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_darvas5_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (>40% of range) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Late floor (lowest low only on last day of box, held < 4 days) blocks trigger
    late_floor = list(bars[:-1]) + [DailyBar(dates[124], 108.8, 110.2, 106.2, 108.5, 1000.0)]
    assert detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", [*late_floor, brk]) is None

    # Wide box (> 3.0 * ATR14) blocks trigger
    wide_box = list(bars[:-5]) + [
        DailyBar(dates[120], 110.0, 122.0, 107.0, 109.5, 1000.0),
        *bars[-4:],
    ]
    assert detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", [*wide_box, brk]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_darvas5_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_shelf6_dry_s50_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    for i in range(120):
        px = 120.0 if i < 95 else 109.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    # 6-weekday flat dry-volume shelf completely below SMA(50) with mean vol <= 0.90 * avg20_vol
    shelf_spec = (
        (109.0, 110.2, 107.6, 108.8),
        (108.8, 110.0, 107.8, 108.5),
        (108.5, 109.8, 107.7, 108.6),
        (108.6, 109.9, 107.9, 108.4),
        (108.4, 109.6, 107.6, 108.2),
        (108.2, 109.5, 107.8, 108.1),
    )
    for j, (op, hi, lo, cl) in enumerate(shelf_spec):
        bars.append(DailyBar(dates[120 + j], op, hi, lo, cl, 650.0))
    brk = DailyBar(dates[126], 108.0, 108.2, 104.5, 105.0, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_shelf6_dry_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Elevated shelf volume (> 0.90 * avg20_vol) blocks trigger
    wet_shelf = [
        *bars[:-6],
        *(DailyBar(b.ts, b.open, b.high, b.low, b.close, 1400.0) for b in bars[-6:]),
        brk,
    ]
    assert detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", wet_shelf) is None

    # Strong close (>40% of range) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Wide shelf (> 2.8 * ATR14) blocks trigger
    wide_shelf = [
        *bars[:-6],
        DailyBar(dates[120], 109.0, 118.0, 107.6, 108.8, 650.0),
        *bars[-5:],
        brk,
    ]
    assert detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", wide_shelf) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_shelf6_dry_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_shelf6_dry_s75_crypto_long_triggers_guards_scoping_and_slice_parity() -> None:
    start = datetime(2026, 7, 1, 0, 0, tzinfo=UTC)
    dates = [start + timedelta(days=i) for i in range(132)]
    bars: list[DailyBar] = []
    for i in range(120):
        px = 90.0 if i < 95 else 110.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    # 6-day flat dry-volume shelf completely above SMA(75) with mean vol <= 0.90 * avg20_vol
    shelf_spec = (
        (110.0, 111.5, 108.8, 110.2),
        (110.2, 111.2, 109.0, 110.5),
        (110.5, 111.4, 109.2, 110.4),
        (110.4, 111.3, 109.1, 110.6),
        (110.6, 111.6, 109.4, 110.8),
        (110.8, 111.5, 109.5, 111.0),
    )
    for j, (op, hi, lo, cl) in enumerate(shelf_spec):
        bars.append(DailyBar(dates[120 + j], op, hi, lo, cl, 650.0))
    brk = DailyBar(dates[126], 111.0, 115.0, 110.8, 114.6, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_shelf6_dry_s75_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_shelf6_dry_s75_crypto_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_shelf6_dry_s75_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strictly scoped to crypto perpetuals (TQBR & US eq perps return None)
    assert detect_swing_shelf6_dry_s75_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_shelf6_dry_s75_crypto_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", sample) is None

    # Elevated shelf volume (> 0.90 * avg20_vol) blocks trigger
    wet_shelf = [
        *bars[:-6],
        *(DailyBar(b.ts, b.open, b.high, b.low, b.close, 1400.0) for b in bars[-6:]),
        brk,
    ]
    assert detect_swing_shelf6_dry_s75_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", wet_shelf) is None

    # Weak close position (< 0.60) blocks trigger
    lo_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.3 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_shelf6_dry_s75_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", lo_close) is None

    # Wide shelf (> 2.8 * ATR14) blocks trigger
    wide_shelf = [
        *bars[:-6],
        DailyBar(dates[120], 110.0, 120.0, 108.8, 110.2, 650.0),
        *bars[-5:],
        brk,
    ]
    assert detect_swing_shelf6_dry_s75_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", wide_shelf) is None

    # Short history (< 77 bars) returns None
    assert detect_swing_shelf6_dry_s75_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-70:]) is None


def test_vdu3_dry80_s50_short_triggers_guards_weekends_and_slice_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    for i in range(120):
        px = 125.0 if i < 95 else 108.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    # wb[-5] anchor bar
    bars.append(DailyBar(dates[120], 108.0, 108.5, 106.0, 106.5, 1200.0))
    # 3-weekday weak bounce on dry volume (mean vol 600 <= 0.80 * avg20_vol)
    pb_spec = (
        (106.5, 107.8, 106.2, 107.2),
        (107.2, 108.4, 107.0, 107.8),
        (107.8, 108.9, 107.4, 108.2),
    )
    for j, (op, hi, lo, cl) in enumerate(pb_spec):
        bars.append(DailyBar(dates[121 + j], op, hi, lo, cl, 600.0))
    brk = DailyBar(dates[124], 108.0, 108.2, 104.2, 104.6, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vdu3_dry80_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # High bounce volume (> 0.80 * avg20_vol) blocks trigger
    wet_pb = [
        *bars[:-3],
        *(DailyBar(b.ts, b.open, b.high, b.low, b.close, 1200.0) for b in bars[-3:]),
        brk,
    ]
    assert detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", wet_pb) is None

    # No bounce (pb[-1].close <= wb[-5].close) blocks trigger
    no_bnc = [
        *bars[:-1],
        DailyBar(dates[123], 107.8, 108.0, 105.5, 106.0, 600.0),
        brk,
    ]
    assert detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", no_bnc) is None

    # Strong close (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_vdu3_dry80_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_clshelf6_dry100_s50_short_triggers_wick_immunity_guards_and_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    for i in range(120):
        px = 125.0 if i < 95 else 108.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    # 6-weekday tight close-body shelf (closes in 107.2..108.0) with large intraday wicks
    box_closes = (107.6, 107.2, 107.8, 107.5, 108.0, 107.4)
    for j, cl in enumerate(box_closes):
        bars.append(DailyBar(dates[120 + j], cl + 0.1, cl + 4.5, cl - 4.5, cl, 950.0))
    brk = DailyBar(dates[126], 107.4, 107.6, 104.2, 104.5, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clshelf6_dry100_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # High box volume (> 1.00 * avg20_vol) blocks trigger
    wet_box = [
        *bars[:-6],
        *(DailyBar(b.ts, b.open, b.high, b.low, b.close, 1500.0) for b in bars[-6:]),
        brk,
    ]
    assert detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", wet_box) is None

    # Wide close-body range (> 1.50 * ATR14) blocks trigger
    wide_closes = (102.0, 103.5, 105.0, 106.5, 108.0, 109.5)
    wide_box = [
        *bars[:-6],
        *(DailyBar(dates[120 + j], cl, cl + 0.8, cl - 0.8, cl, 900.0) for j, cl in enumerate(wide_closes)),
        DailyBar(dates[126], 107.0, 107.2, 100.0, 100.3, 1100.0),
    ]
    assert detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", wide_box) is None

    # Strong close (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_clshelf6_dry100_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_cpoc_va20_mig_crypto_long_triggers_guards_scoping_and_parity() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    dates = [start + timedelta(days=i) for i in range(132)]
    bars: list[DailyBar] = []
    # Older window concentrated near 96.0 (lower POC), recent 20d concentrated near 101.0 (higher POC)
    for i in range(126):
        if i < 113:
            px = 96.0 + (0.2 if i % 2 == 0 else -0.2)
            vol = 1200.0
        else:
            px = 101.0 + (0.15 if i % 2 == 0 else -0.15)
            vol = 1600.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, vol))
    # Ensure wb[-2] stayed inside/at VAH (~101.15) and breakout bar closes cleanly above VAH
    brk = DailyBar(dates[126], 101.0, 103.5, 100.8, 103.2, 1600.0)
    sample = [*bars, brk]

    cand = detect_swing_cpoc_va20_mig_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cpoc_va20_mig_crypto_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_cpoc_va20_mig_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-crypto tickers (TQBR, SPBFUT non-crypto, US equity perp) strictly return None
    assert detect_swing_cpoc_va20_mig_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_cpoc_va20_mig_crypto_long("SIH7", "SIH7_SPBFUT", sample) is None
    assert detect_swing_cpoc_va20_mig_crypto_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Weak close (< 0.60) blocks trigger
    weak = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.3 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_cpoc_va20_mig_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", weak) is None

    # Wide VA (> 2.0 * ATR14) blocks trigger
    wide_bars = [
        *(
            DailyBar(dates[i], 96.0 + (i % 5) * 4.0, 96.5 + (i % 5) * 4.0, 95.5 + (i % 5) * 4.0, 96.0 + (i % 5) * 4.0, 1000.0)
            for i in range(126)
        ),
        DailyBar(dates[126], 112.0, 114.0, 111.5, 113.8, 1200.0),
    ]
    assert detect_swing_cpoc_va20_mig_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", wide_bars) is None

    # Downward POC migration blocks trigger
    dn_bars: list[DailyBar] = []
    for i in range(126):
        px = (106.0 if i < 113 else 101.0) + (0.15 if i % 2 == 0 else -0.15)
        dn_bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1600.0))
    dn_bars.append(DailyBar(dates[126], 101.0, 103.5, 100.8, 103.2, 1600.0))
    assert detect_swing_cpoc_va20_mig_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", dn_bars) is None

    # Short history returns None
    assert detect_swing_cpoc_va20_mig_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-20:]) is None


def test_kt20_m35_clsh5_short_triggers_guards_and_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    # Smooth decline over 121 bars, then 5-bar tight close-body shelf
    for i in range(121):
        px = 140.0 - i * 0.3
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    shelf = (103.8, 103.5, 103.9, 103.6, 103.7)
    for j, cl in enumerate(shelf):
        bars.append(DailyBar(dates[121 + j], cl, cl + 2.5, cl - 2.5, cl, 950.0))
    brk = DailyBar(dates[126], 103.6, 103.8, 100.5, 100.8, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_kt20_m35_clsh5_short("SIH7", "SIH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kt20_m35_clsh5_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_kt20_m35_clsh5_short("SIH7", "SIH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_kt20_m35_clsh5_short("SIH7", "SIH7_SPBFUT", hi_close) is None

    # Wide 5-bar close-body box (> 1.50 * ATR14) blocks trigger
    wide_shelf = (110.0, 108.0, 106.0, 104.0, 102.0)
    wide_bars = [
        *bars[:-5],
        *(DailyBar(dates[121 + j], cl, cl + 0.5, cl - 0.5, cl, 950.0) for j, cl in enumerate(wide_shelf)),
        DailyBar(dates[126], 102.0, 102.2, 99.0, 99.2, 1100.0),
    ]
    assert detect_swing_kt20_m35_clsh5_short("SIH7", "SIH7_SPBFUT", wide_bars) is None

    # Monotonic uptrend (positive Kendall tau) and short history return None
    assert detect_swing_kt20_m35_clsh5_short("SIH7", "SIH7_SPBFUT", _bars(130)) is None
    assert detect_swing_kt20_m35_clsh5_short("SIH7", "SIH7_SPBFUT", sample[-15:]) is None


def test_fib50_fail_d90_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    # Flat history so avg20_vol=1000, then clear 20d down-leg (high at idx 106=130 -> low at idx 121=100)
    for i in range(106):
        bars.append(DailyBar(dates[i], 125.0, 126.5, 123.5, 125.0, 1000.0))
    for k in range(16):
        cl = 130.0 - k * 2.0
        bars.append(DailyBar(dates[106 + k], cl + 0.5, cl + 1.5, cl - 1.5, cl, 1000.0))
    # Weak dry 4-bar bounce capped below midpoint 115.0 (closes: 103, 106, 108, 107; vol=750 <= 0.90*1000)
    for j, cl in enumerate((103.0, 106.0, 108.0, 107.0)):
        bars.append(DailyBar(dates[122 + j], cl - 0.5, cl + 1.0, cl - 1.0, cl, 750.0))
    # Breakdown close below prev.low (106.0) with close_pos <= 0.40
    brk = DailyBar(dates[126], 106.5, 106.8, 102.0, 102.5, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_fib50_fail_d90_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # High bounce volume (> 0.90x) blocks trigger
    wet = [*bars[:-3], *(DailyBar(b.ts, b.open, b.high, b.low, b.close, 1200.0) for b in bars[-3:]), brk]
    assert detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", wet) is None

    # Bounce reclaiming > 50% midpoint (> 115.0) blocks trigger
    deep_bounce = [*bars[:-1], DailyBar(dates[125], 116.0, 118.0, 115.0, 117.0, 750.0), brk]
    assert detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", deep_bounce) is None

    # Strong close (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_fib50_fail_d90_short("SBER", "SBER_TQBR", sample[-15:]) is None


def test_cpoc_va20_dn_l8_kt35_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    # Older window concentrated near 108.0 (higher POC), recent 20d drifting down to 101.0 (lower POC, tau <= -0.35)
    for i in range(106):
        px = 108.0 + (0.2 if i % 2 == 0 else -0.2)
        bars.append(DailyBar(dates[i], px, px + 1.8, px - 1.8, px, 1500.0))
    for k in range(20):
        px = 103.0 - k * 0.10
        bars.append(DailyBar(dates[106 + k], px, px + 1.8, px - 1.8, px, 1600.0))
    # Fresh close breakdown below VAL (~101.1) with close_pos <= 0.40
    brk = DailyBar(dates[126], 101.2, 101.4, 98.0, 98.3, 1500.0)
    sample = [*bars, brk]

    cand = detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cpoc_va20_dn_l8_kt35_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strong close (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", hi_close) is None

    # Upward POC migration blocks trigger
    up_bars: list[DailyBar] = []
    for i in range(106):
        px = 95.0 + (0.2 if i % 2 == 0 else -0.2)
        up_bars.append(DailyBar(dates[i], px, px + 1.8, px - 1.8, px, 1500.0))
    for k in range(20):
        px = 103.0 - k * 0.10
        up_bars.append(DailyBar(dates[106 + k], px, px + 1.8, px - 1.8, px, 1600.0))
    up_bars.append(brk)
    assert detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", up_bars) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_cpoc_va20_dn_l8_kt35_short("SBER", "SBER_TQBR", sample[-20:]) is None


def test_wbot_neck_dry_long_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    # 80 flat weekdays around 110.0 so ATR14 ~ 1.6
    for i in range(80):
        px = 110.0 + (0.2 if i % 2 == 0 else -0.2)
        bars.append(DailyBar(dates[i], px, px + 0.8, px - 0.8, px, 1000.0))
    # 45-bar pattern window (wb[-46:-1]) with W-shape close lows at idx 15 (vol=1800) & idx 30 (vol=900)
    # and neckline close peak at idx 22 = 109.0 (depth >= 1.2 * ATR14 over bottoms ~104.0)
    pat_closes = (
        [109.0, 108.5, 108.0, 107.6, 107.2, 106.8, 106.5, 106.2, 105.9, 105.6]
        + [105.3, 105.0, 104.8, 104.6, 104.3, 103.8, 104.5, 105.2, 106.0, 106.8]
        + [107.6, 108.3, 109.0, 108.2, 107.4, 106.6, 105.8, 105.1, 104.6, 104.2]
        + [103.9, 104.5, 105.2, 105.9, 106.5, 107.0, 107.3, 107.6, 107.9, 108.1]
        + [108.3, 108.4, 108.5, 108.6, 108.7]
    )
    assert len(pat_closes) == 45
    for k, cl in enumerate(pat_closes):
        vol = 1800.0 if 14 <= k <= 16 else (900.0 if 29 <= k <= 31 else 1000.0)
        bars.append(DailyBar(dates[80 + k], cl, cl + 0.8, cl - 0.8, cl, vol))
    brk = DailyBar(dates[125], 108.8, 110.8, 108.5, 110.5, 1300.0)
    sample = [*bars, brk]

    cand = detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_wbot_neck_dry_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Higher volume on 2nd bottom (v2 > v1) blocks trigger
    wet_b2 = [
        DailyBar(b.ts, b.open, b.high, b.low, b.close, 2500.0) if 109 <= idx <= 111 else b
        for idx, b in enumerate(bars)
    ]
    assert detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", [*wet_b2, brk]) is None

    # Weak close position (< 0.60) blocks trigger
    lo_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.3 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", lo_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_wbot_neck_dry_long("SBER", "SBER_TQBR", sample[-40:]) is None


def test_hvcoil5_lh_s50_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(132)
    bars: list[DailyBar] = []
    # 100 bars elevated at 120.0, then descending 10d highs (112 -> 109) below SMA(50)
    for i in range(100):
        px = 120.0
        bars.append(DailyBar(dates[i], px, px + 1.5, px - 1.5, px, 1000.0))
    for i in range(10):
        px = 112.0 - 0.1 * i
        bars.append(DailyBar(dates[100 + i], px, px + 1.2, px - 1.2, px, 1000.0))
    for i in range(5):
        px = 109.5 - 0.1 * i
        bars.append(DailyBar(dates[110 + i], px, px + 1.2, px - 1.2, px, 1000.0))
    # 5-weekday tight distribution close-coil on elevated volume (1300 > 1.00 * avg20_vol)
    coil_closes = (108.6, 108.3, 108.8, 108.5, 108.4)
    for j, cl in enumerate(coil_closes):
        bars.append(DailyBar(dates[115 + j], cl, cl + 1.2, cl - 1.2, cl, 1300.0))
    brk = DailyBar(dates[120], 108.2, 108.4, 105.0, 105.3, 1400.0)
    sample = [*bars, brk]

    cand = detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_hvcoil5_lh_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Dry coil volume (<= 1.00 * avg20_vol) blocks trigger (orthogonal to dry shelves)
    dry_coil = [
        *bars[:-5],
        *(DailyBar(b.ts, b.open, b.high, b.low, b.close, 800.0) for b in bars[-5:]),
        brk,
    ]
    assert detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", dry_coil) is None

    # Rising 10d highs (no LH) blocks trigger
    no_lh = [
        DailyBar(b.ts, b.open, b.high + 6.0, b.low + 6.0, b.close + 6.0, b.volume) if 110 <= idx < 115 else b
        for idx, b in enumerate(bars)
    ]
    assert detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", [*no_lh, brk]) is None

    # Strong close (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_hvcoil5_lh_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_hv_bnc2_trig120_s50_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(130)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 120.0, 121.5, 118.5, 120.0, 1000.0) for i in range(116)
    ]
    # Drop below SMA(50), then 2-weekday bounce (wb[-4].close=106.0 -> wb[-2].close=108.5)
    bars.append(DailyBar(dates[116], 107.0, 108.0, 105.5, 106.0, 1000.0))
    bars.append(DailyBar(dates[117], 106.5, 108.2, 106.0, 107.5, 1000.0))
    bars.append(DailyBar(dates[118], 107.5, 109.0, 107.2, 108.5, 1000.0))
    brk = DailyBar(dates[119], 108.2, 108.5, 104.5, 104.8, 1300.0)
    sample = [*bars, brk]

    cand = detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_hv_bnc2_trig120_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low breakdown volume (< 1.20 * avg20_vol) blocks trigger
    low_vol = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1000.0)]
    assert detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", low_vol) is None

    # No 2-day bounce blocks trigger
    no_bnc = [
        *bars[:-3],
        DailyBar(dates[116], 110.0, 111.0, 108.5, 109.5, 1000.0),
        DailyBar(dates[117], 109.0, 109.5, 107.5, 108.2, 1000.0),
        DailyBar(dates[118], 108.5, 109.0, 107.2, 108.5, 1000.0),
        brk,
    ]
    assert detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", no_bnc) is None

    # Weak close position (> 0.40) blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_hv_bnc2_trig120_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_hv_brk5_v18_s50_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(130)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 120.0, 121.5, 118.5, 120.0, 1000.0) for i in range(114)
    ]
    # 5-weekday shelf below SMA(50)
    for j, cl in enumerate((109.0, 108.5, 109.2, 108.2, 108.6)):
        bars.append(DailyBar(dates[114 + j], cl, cl + 1.0, cl - 1.0, cl, 1000.0))
    brk = DailyBar(dates[119], 108.3, 108.5, 104.0, 104.3, 1900.0)
    sample = [*bars, brk]

    cand = detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_hv_brk5_v18_s50_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Volume below 1.80x blocks trigger
    low_vol = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1500.0)]
    assert detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", low_vol) is None

    # Close not strictly below 5d closing low blocks trigger
    no_brk = [*bars, DailyBar(brk.ts, brk.open, 109.5, 108.0, 108.3, brk.volume)]
    assert detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", no_brk) is None

    # Close position > 0.35 blocks trigger
    hi_close = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.6 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", hi_close) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    bars_sat = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", bars_sat) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_hv_brk5_v18_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_tfp_cl_hv120_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(130)
    # Build 119 weekday bars so win = wb[-50:-1] has 3 strictly descending close peaks (wing=2):
    # i1=12 (120), i2=24 (115), i3=38 (110) with troughs >= 104 around i1..i3, then breakdown below 104.
    win_closes = [106.0] * 49
    for idx, val in enumerate(win_closes):
        if idx == 12:
            win_closes[idx] = 120.0
        elif idx in (11, 13):
            win_closes[idx] = 114.0
        elif idx == 18:
            win_closes[idx] = 104.0
        elif idx == 24:
            win_closes[idx] = 115.0
        elif idx in (23, 25):
            win_closes[idx] = 110.0
        elif idx == 31:
            win_closes[idx] = 104.5
        elif idx == 38:
            win_closes[idx] = 110.0
        elif idx in (37, 39):
            win_closes[idx] = 107.5
        elif idx >= 40:
            win_closes[idx] = 105.0
    bars: list[DailyBar] = [
        DailyBar(dates[i], 106.0, 107.5, 104.5, 106.0, 1000.0) for i in range(70)
    ]
    for j, cl in enumerate(win_closes):
        bars.append(DailyBar(dates[70 + j], cl, cl + 1.5, cl - 1.5, cl, 1000.0))
    # Breakdown bar closes strictly below 104.0 with volume >= 1.20x and close_pos <= 0.40
    brk = DailyBar(dates[119], 104.8, 105.0, 100.5, 100.8, 1350.0)
    sample = [*bars, brk]

    cand = detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_tfp_cl_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume (< 1.20x) blocks trigger
    low_vol = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1000.0)]
    assert detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", low_vol) is None

    # Non-descending peaks (c2 >= c1) block trigger
    bad_pks = list(sample)
    bad_pks[70 + 24] = DailyBar(dates[70 + 24], 122.0, 123.5, 120.5, 122.0, 1000.0)
    assert detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", bad_pks) is None

    # High close_pos (> 0.40) blocks trigger
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", hi_cp) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    assert detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_tfp_cl_hv120_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_dtri_cl_hv120_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(130)
    # Build 45-bar window win = wb[-46:-1] as a clean descending triangle with
    # two lower highs (h1=8: 118, h2=26: 112) and two flat closing lows (l1=17: 100, l2=35: 100.3),
    # then a high-volume breakdown below 100.0.
    anchors = [(0, 106.0), (8, 118.0), (17, 100.0), (26, 112.0), (35, 100.3), (44, 101.0)]
    win_closes: list[float] = []
    for i in range(45):
        val = 101.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_closes.append(val)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 106.0, 107.5, 104.5, 106.0, 1000.0) for i in range(74)
    ]
    for j, cl in enumerate(win_closes):
        bars.append(DailyBar(dates[74 + j], cl, cl + 1.5, cl - 1.5, cl, 1000.0))
    brk = DailyBar(dates[119], 100.8, 101.0, 96.5, 96.8, 1350.0)
    sample = [*bars, brk]

    cand = detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_dtri_cl_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume (< 1.20x) blocks trigger
    low_vol = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1000.0)]
    assert detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", low_vol) is None

    # Rising highs (hc2 > hc1) block trigger
    bad_hs = list(sample)
    bad_hs[74 + 26] = DailyBar(dates[74 + 26], 122.0, 123.5, 120.5, 122.0, 1000.0)
    assert detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", bad_hs) is None

    # High close_pos (> 0.40) blocks trigger
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", hi_cp) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    assert detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_dtri_cl_hv120_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_mmd_cl_hv120_short_triggers_guards_weekends_and_parity() -> None:
    dates = _weekdays(130)
    # Build 44-bar window wb[-45:-1]: A(high=12: 120), B(low=24: 100), C(high=35: 110, 50% retrace).
    anchors = [(0, 110.0), (12, 120.0), (24, 100.0), (35, 110.0), (43, 101.0)]
    win_closes: list[float] = []
    for i in range(44):
        val = 101.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_closes.append(val)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 110.0, 111.5, 108.5, 110.0, 1000.0) for i in range(75)
    ]
    for j, cl in enumerate(win_closes):
        bars.append(DailyBar(dates[75 + j], cl, cl + 1.5, cl - 1.5, cl, 1000.0))
    brk = DailyBar(dates[119], 100.8, 101.0, 96.5, 96.8, 1350.0)
    sample = [*bars, brk]

    cand = detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_mmd_cl_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume (< 1.20x) blocks trigger
    assert detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1000.0)]) is None

    # High close_pos (> 0.40) blocks trigger
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", hi_cp) is None

    # Deep retracement (> 75%) blocks trigger
    deep_c = list(sample)
    deep_c[75 + 35] = DailyBar(dates[75 + 35], 118.0, 119.5, 116.5, 118.0, 1000.0)
    assert detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", deep_c) is None

    # Weekend trigger bar must be skipped
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    assert detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_mmd_cl_hv120_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_obv_div_hv120_crypto_long_triggers_guards_and_parity() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    dates = [start + timedelta(days=i) for i in range(130)]
    # Build 35-bar window wb[-36:-1] with two closing lows (i1=10: 100.0, i2=26: 99.5)
    # where down-move into i1 has heavy volume (lowering OBV), rebound up to i2 has heavy
    # up-bar volume and light down-bar volume so OBV[i2] > OBV[i1], then fresh 5d breakout.
    anchors = [(0, 108.0), (10, 100.0), (18, 106.0), (26, 99.5), (34, 102.0)]
    win_closes: list[float] = []
    for i in range(35):
        val = 102.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_closes.append(val)
    bars: list[DailyBar] = [
        DailyBar(dates[i], 108.0, 109.5, 106.5, 108.0, 1000.0) for i in range(94)
    ]
    for j, cl in enumerate(win_closes):
        # Heavy down volume into first low (j<=10), strong up volume (11..18), light down volume (19..26)
        if j <= 10:
            vol = 1800.0
        elif j <= 18:
            vol = 3000.0
        elif j <= 26:
            vol = 200.0
        else:
            vol = 800.0
        bars.append(DailyBar(dates[94 + j], cl, cl + 1.5, cl - 1.5, cl, vol))
    brk = DailyBar(dates[129], 102.0, 105.0, 101.8, 104.7, 2500.0)
    sample = [*bars, brk]

    cand = detect_swing_obv_div_hv120_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_obv_div_hv120_crypto_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_obv_div_hv120_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scoped strictly to crypto perpetuals (TQBR & US equity perps must return None)
    assert detect_swing_obv_div_hv120_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_obv_div_hv120_crypto_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume (< 1.20x) blocks trigger
    assert detect_swing_obv_div_hv120_crypto_long(
        "BTCUSDPERPA",
        "BTCUSDPERPA_SPBDMFUT",
        [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)],
    ) is None

    # Low close_pos (< 0.60) blocks trigger
    lo_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.3 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_obv_div_hv120_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", lo_cp) is None

    # Inverted OBV volume (heavy dump into second low -> no bullish divergence) blocks trigger
    bad_obv: list[DailyBar] = []
    for idx, b in enumerate(bars):
        if 94 + 19 <= idx <= 94 + 26:
            bad_obv.append(DailyBar(b.ts, b.open, b.high, b.low, b.close, 5000.0))
        elif 94 + 11 <= idx <= 94 + 18:
            bad_obv.append(DailyBar(b.ts, b.open, b.high, b.low, b.close, 200.0))
        else:
            bad_obv.append(b)
    assert detect_swing_obv_div_hv120_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bad_obv, brk]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_obv_div_hv120_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", _bars(130)) is None
    assert detect_swing_obv_div_hv120_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_iqr10_mfi14_hv120_short_triggers_guards_and_parity() -> None:
    # Build 130 weekday dates ending on a weekday
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for i in range(129):
        if i < 105:
            cl = 104.0 + (0.6 if i % 2 == 0 else -0.6)
            vol = 1000.0
        elif i < 119:
            # Sell-off phase to drive MFI(14) well below 45 before tight range
            cl = 104.0 - (i - 104) * 0.35
            vol = 1500.0
        else:
            # Tight 10-bar close shelf (IQR <= 1.0 * ATR14) with mild dip
            cl = 98.9 + (0.15 if i % 2 == 0 else -0.15)
            vol = 900.0
        bars.append(DailyBar(wd_dates[i], cl, cl + 1.1, cl - 1.1, cl, vol))
    brk = DailyBar(wd_dates[129], 98.8, 99.1, 96.4, 96.7, 2500.0)
    sample = [*bars, brk]

    cand = detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_iqr10_mfi14_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Crypto perpetuals allowed (raw 24/7) including on weekend timestamp
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    crypto_sample = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_iqr10_mfi14_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", crypto_sample) is not None
    # MOEX blocks weekend triggers
    assert detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", crypto_sample) is None
    # US equity perpetuals explicitly excluded
    assert detect_swing_iqr10_mfi14_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume (< 1.20x) blocks trigger
    assert detect_swing_iqr10_mfi14_hv120_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
    ) is None
    # High close_pos (> 0.40) blocks trigger
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", hi_cp) is None
    # Wide trailing IQR (> 1.0 * ATR14) blocks trigger
    wide_bars = list(bars)
    for j in range(119, 129):
        off = 4.0 if j % 2 == 0 else -4.0
        cl = 98.9 + off
        wide_bars[j] = DailyBar(wd_dates[j], cl, cl + 0.5, cl - 0.5, cl, 900.0)
    assert detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", [*wide_bars, brk]) is None
    # Short history and monotonic uptrend return None
    assert detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", sample[-30:]) is None
    assert detect_swing_iqr10_mfi14_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None


def test_rect_bot_hv120_long_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    anchors = [(0, 101.0), (6, 104.0), (12, 100.0), (18, 104.1), (24, 100.1), (30, 103.5), (34, 102.5)]
    win_closes: list[float] = []
    for i in range(35):
        val = 102.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_closes.append(val)

    bars: list[DailyBar] = [
        DailyBar(wd_dates[i], 102.0, 103.2, 100.8, 102.0, 1000.0) for i in range(94)
    ]
    for j, cl in enumerate(win_closes):
        bars.append(DailyBar(wd_dates[94 + j], cl, cl + 1.1, cl - 1.1, cl, 1000.0))
    brk = DailyBar(wd_dates[129], 102.6, 105.6, 102.4, 105.2, 2200.0)
    sample = [*bars, brk]

    cand = detect_swing_rect_bot_hv120_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rect_bot_hv120_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_rect_bot_hv120_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Low volume (< 1.20x) and low close_pos (< 0.60) block trigger
    assert detect_swing_rect_bot_hv120_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1000.0)]
    ) is None
    lo_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.3 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_rect_bot_hv120_long("SBER", "SBER_TQBR", lo_cp) is None

    # Weekend trigger blocked on MOEX, allowed on crypto perpetuals
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    wknd = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_rect_bot_hv120_long("SBER", "SBER_TQBR", wknd) is None
    assert detect_swing_rect_bot_hv120_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", wknd) is not None

    # Monotonic uptrend and short history return None
    assert detect_swing_rect_bot_hv120_long("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_rect_bot_hv120_long("SBER", "SBER_TQBR", sample[-40:]) is None


def test_mad10_cmf20_m05_hv120_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    # 109 stable bars, then 20 bars closing near lows (negative CMF) inside tight MAD(10)
    for i in range(109):
        bars.append(DailyBar(wd_dates[i], 100.0, 101.2, 98.8, 100.0, 900.0))
    for j in range(109, 129):
        # High=100.6, Low=98.6, Close=98.9 -> MFM=-0.70 (strong negative CMF(20))
        cl = 98.9 + (0.15 if j % 2 == 0 else -0.15)
        bars.append(DailyBar(wd_dates[j], 100.0, 100.6, 98.6, cl, 1000.0))
    brk = DailyBar(wd_dates[129], 99.0, 99.2, 96.4, 96.6, 1800.0)
    sample = [*bars, brk]

    cand = detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_mad10_cmf20_m05_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Crypto perpetuals allowed raw 24/7 including weekend timestamps; MOEX blocks weekends
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    wknd_sample = [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_mad10_cmf20_m05_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", wknd_sample) is not None
    assert detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", wknd_sample) is None
    # US equity perpetuals explicitly excluded
    assert detect_swing_mad10_cmf20_m05_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume (< 1.20x) and high close_pos (> 0.40) block trigger
    assert detect_swing_mad10_cmf20_m05_hv120_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 950.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", hi_cp) is None

    # Wide trailing MAD(10) (> 0.65 * ATR14) blocks trigger
    wide_bars = list(bars)
    for j in range(119, 129):
        off = 4.0 if j % 2 == 0 else -4.0
        cl = 98.9 + off
        wide_bars[j] = DailyBar(wd_dates[j], cl + 0.8, cl + 1.0, cl - 0.5, cl, 1000.0)
    assert detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", [*wide_bars, brk]) is None

    # Short history and monotonic uptrend return None
    assert detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", sample[-30:]) is None
    assert detect_swing_mad10_cmf20_m05_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None


def test_rect_top_tol06_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    anchors = [(0, 102.0), (6, 104.0), (12, 100.0), (18, 104.1), (24, 100.1), (30, 103.5), (34, 101.2)]
    win_closes: list[float] = []
    for i in range(35):
        val = 102.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_closes.append(val)

    bars: list[DailyBar] = [
        DailyBar(wd_dates[i], 102.0, 103.2, 100.8, 102.0, 1000.0) for i in range(94)
    ]
    for j, cl in enumerate(win_closes):
        bars.append(DailyBar(wd_dates[94 + j], cl, cl + 1.1, cl - 1.1, cl, 1000.0))
    # Any volume allowed (even low volume 600.0 < avg20 1000.0)
    brk = DailyBar(wd_dates[129], 101.1, 101.3, 98.4, 98.7, 600.0)
    sample = [*bars, brk]

    cand = detect_swing_rect_top_tol06_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rect_top_tol06_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_rect_top_tol06_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # High close_pos (> 0.40) and weekend timestamps block trigger
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_rect_top_tol06_short("SBER", "SBER_TQBR", hi_cp) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_rect_top_tol06_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_rect_top_tol06_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_rect_top_tol06_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_mad10_dim_hv120_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    px = 120.0
    # Gentle downward drift puts Wilder -DI > +DI while keeping trailing MAD(10) tight
    for i in range(118):
        px -= 0.15
        bars.append(DailyBar(wd_dates[i], px + 0.1, px + 1.0, px - 1.0, px, 1000.0))
    for j in range(118, 129):
        cl = px + (0.1 if j % 2 == 0 else -0.1)
        bars.append(DailyBar(wd_dates[j], cl, cl + 1.0, cl - 1.0, cl, 1000.0))
    brk = DailyBar(wd_dates[129], px - 0.1, px + 0.1, px - 3.2, px - 3.0, 1800.0)
    sample = [*bars, brk]

    cand = detect_swing_mad10_dim_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_mad10_dim_hv120_short"
    assert cand.direction == "short"

    cand_sp = detect_swing_mad10_dim_hv120_short("SRH7", "SRH7_SPBFUT", sample)
    assert cand_sp is not None

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_mad10_dim_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Crypto, US equity perpetuals, and weekend triggers explicitly excluded
    assert detect_swing_mad10_dim_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_mad10_dim_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_mad10_dim_hv120_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is None

    # Low volume (< 1.20x), high close_pos (> 0.40), and wide MAD(10) block trigger
    assert detect_swing_mad10_dim_hv120_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 950.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_mad10_dim_hv120_short("SBER", "SBER_TQBR", hi_cp) is None
    wide_bars = list(bars)
    for j in range(119, 129):
        off = 4.0 if j % 2 == 0 else -4.0
        cl = px + off
        wide_bars[j] = DailyBar(wd_dates[j], cl + 0.5, cl + 1.0, cl - 0.5, cl, 1000.0)
    assert detect_swing_mad10_dim_hv120_short("SBER", "SBER_TQBR", [*wide_bars, brk]) is None

    # Monotonic uptrend (+DI > -DI) and short history return None
    assert detect_swing_mad10_dim_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_mad10_dim_hv120_short("SBER", "SBER_TQBR", sample[-35:]) is None


def test_vwroc10_dn_hv120_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = [
        DailyBar(wd_dates[i], 100.0, 101.0, 99.0, 100.0, 1000.0) for i in range(129)
    ]
    # Fresh drop breaks 5d low closing near bottom on >= 1.20x volume, pushing VW-ROC(10) < -0.3%
    brk = DailyBar(wd_dates[129], 99.9, 100.1, 96.4, 96.6, 1800.0)
    sample = [*bars, brk]

    cand = detect_swing_vwroc10_dn_hv120_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vwroc10_dn_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_vwroc10_dn_hv120_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers explicitly excluded
    assert detect_swing_vwroc10_dn_hv120_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_vwroc10_dn_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vwroc10_dn_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_vwroc10_dn_hv120_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is None

    # Low volume (< 1.20x) and high close_pos (> 0.40) block trigger
    assert detect_swing_vwroc10_dn_hv120_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_vwroc10_dn_hv120_short("SBER", "SBER_TQBR", hi_cp) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_vwroc10_dn_hv120_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_vwroc10_dn_hv120_short("SBER", "SBER_TQBR", sample[-25:]) is None


def test_crr15_comp_crypto_short_triggers_guards_and_parity() -> None:
    base_dt = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    # 124 bars with oscillating |close_t - close_{t-1}| = 2.0, then 5 tight bars (|dc| = 0.5)
    for i in range(124):
        cl = 100.0 + (2.0 if i % 2 == 0 else 0.0)
        bars.append(DailyBar(base_dt + timedelta(days=i), cl, cl + 1.0, cl - 1.0, cl, 1000.0))
    for j in range(124, 129):
        cl = 101.0 + (0.5 if j % 2 == 0 else 0.0)
        bars.append(DailyBar(base_dt + timedelta(days=j), cl, cl + 0.8, cl - 0.8, cl, 1000.0))
    # Expansion breakdown bar: |dc| = 4.0 (>= 1.50 * avg20|dc|), breaks 5d low 101.0, vol = 1800 (>= 1.2x)
    brk = DailyBar(base_dt + timedelta(days=129), 100.9, 101.1, 96.8, 97.0, 1800.0)
    sample = [*bars, brk]

    cand = detect_swing_crr15_comp_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_crr15_comp_crypto_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_crr15_comp_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-crypto instruments explicitly excluded
    assert detect_swing_crr15_comp_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_crr15_comp_crypto_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_crr15_comp_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Weekend crypto bar is allowed (24/7)
    sat = datetime(2026, 7, 11, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    assert detect_swing_crr15_comp_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is not None

    # Low volume, high close_pos, and missing prior compression block trigger
    assert detect_swing_crr15_comp_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 950.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_crr15_comp_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", hi_cp) is None
    no_comp = list(bars)
    for j in range(124, 129):
        cl = 100.0 + (3.0 if j % 2 == 0 else 0.0)
        no_comp[j] = DailyBar(base_dt + timedelta(days=j), cl, cl + 1.0, cl - 1.0, cl, 1000.0)
    assert detect_swing_crr15_comp_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*no_comp, brk]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_crr15_comp_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", _bars(130)) is None
    assert detect_swing_crr15_comp_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-20:]) is None


def test_aroon20_dn_hv120_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    # Steady decline sets AroonUp(20)=0 (<=30) and AroonDn(20)=100 (>=80) on breakout bar
    bars: list[DailyBar] = []
    px = 140.0
    for i in range(129):
        px -= 0.25
        bars.append(DailyBar(wd_dates[i], px + 0.1, px + 0.8, px - 0.8, px, 1000.0))
    brk = DailyBar(wd_dates[129], px - 0.1, px + 0.1, px - 3.2, px - 3.0, 1800.0)
    sample = [*bars, brk]

    cand = detect_swing_aroon20_dn_hv120_short("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_aroon20_dn_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_aroon20_dn_hv120_short("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-SPBFUT classes and weekend triggers explicitly excluded
    assert detect_swing_aroon20_dn_hv120_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_aroon20_dn_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_aroon20_dn_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_aroon20_dn_hv120_short(
        "MXH7", "MXH7_SPBFUT", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is None

    # Low volume and high close_pos block trigger
    assert detect_swing_aroon20_dn_hv120_short(
        "MXH7", "MXH7_SPBFUT", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_aroon20_dn_hv120_short("MXH7", "MXH7_SPBFUT", hi_cp) is None

    # Recent spike high (AroonUp > 30) blocks trigger
    spiked = list(bars)
    spiked[-2] = DailyBar(wd_dates[127], px, px + 25.0, px - 0.5, px + 0.1, 1000.0)
    assert detect_swing_aroon20_dn_hv120_short("MXH7", "MXH7_SPBFUT", [*spiked, brk]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_aroon20_dn_hv120_short("MXH7", "MXH7_SPBFUT", _bars(130)) is None
    assert detect_swing_aroon20_dn_hv120_short("MXH7", "MXH7_SPBFUT", sample[-20:]) is None


def test_body_comp5_exp15_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    # 124 wide-body weekday bars (|close-open| = 2.0) establishing avg20 body
    for j in range(124):
        op = 100.0 if j % 2 == 0 else 102.0
        cl = 102.0 if j % 2 == 0 else 100.0
        bars.append(DailyBar(wd_dates[j], op, 102.5, 99.5, cl, 1000.0))
    # 5 tight-body compression bars (|close-open| = 0.2 <= 0.70 * avg20)
    for j in range(124, 129):
        op = 101.0
        cl = 101.2 if j % 2 == 0 else 100.8
        bars.append(DailyBar(wd_dates[j], op, 101.6, 100.4, cl, 1000.0))
    # Bearish expansion bar: open-close = 4.0 (>= 1.50 * avg20), breaks lo5=100.8, cp<=0.40, vol>=1.0x
    brk = DailyBar(wd_dates[129], 101.0, 101.2, 96.8, 97.0, 1050.0)
    sample = [*bars, brk]

    cand = detect_swing_body_comp5_exp15_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_body_comp5_exp15_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_body_comp5_exp15_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers explicitly excluded
    assert detect_swing_body_comp5_exp15_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_body_comp5_exp15_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_body_comp5_exp15_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_body_comp5_exp15_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is None

    # Low volume (<1.0x), high close_pos, and missing prior compression block trigger
    assert detect_swing_body_comp5_exp15_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 950.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_body_comp5_exp15_short("SBER", "SBER_TQBR", hi_cp) is None
    no_comp = list(bars)
    for j in range(124, 129):
        op = 100.0 if j % 2 == 0 else 104.0
        cl = 104.0 if j % 2 == 0 else 100.0
        no_comp[j] = DailyBar(wd_dates[j], op, 104.5, 99.5, cl, 1000.0)
    assert detect_swing_body_comp5_exp15_short("SBER", "SBER_TQBR", [*no_comp, brk]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_body_comp5_exp15_short("SBER", "SBER_TQBR", _bars(130)) is None
    assert detect_swing_body_comp5_exp15_short("SBER", "SBER_TQBR", sample[-20:]) is None


def test_cmo20_xm20_hv120_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    # Construct series where CMO(20) sits just above -20 on bar -2 and crosses <= -20 on bar -1
    closes: list[float] = [100.0]
    for j in range(1, 109):
        closes.append(closes[-1] + (0.2 if j % 2 == 0 else -0.2))
    # Trailing 20 prior deltas: sum_up = 8.0, sum_dn = 10.0 -> CMO(20) = -11.1 (>-20)
    deltas = [1.0, -1.0] * 8 + [0.0, 0.0, 0.0, -2.0]  # 20 deltas ending at idx 128
    # Actually tune so prev CMO > -20 and cur CMO <= -20, and cur close < lo5
    for k in range(20):
        closes.append(closes[-1] + deltas[k])
    # Bar 129 drops sharply by -4.0 so new 20-delta window has sum_up=7.0, sum_dn=14.0 -> CMO(20) = -33.3 (<= -20)
    assert len(closes) == 129
    bars = [
        DailyBar(wd_dates[j], closes[j] + 0.05, closes[j] + 0.8, closes[j] - 0.8, closes[j], 1000.0)
        for j in range(129)
    ]
    c_last = closes[-1] - 4.0
    brk = DailyBar(wd_dates[129], closes[-1] - 0.1, closes[-1] + 0.1, c_last - 0.2, c_last, 1500.0)
    sample = [*bars, brk]

    cand = detect_swing_cmo20_xm20_hv120_short("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cmo20_xm20_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_cmo20_xm20_hv120_short("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers explicitly excluded
    assert detect_swing_cmo20_xm20_hv120_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_cmo20_xm20_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_cmo20_xm20_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_cmo20_xm20_hv120_short(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    ) is None

    # Low volume (<1.2x) and high close_pos block trigger
    assert detect_swing_cmo20_xm20_hv120_short(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1100.0)]
    ) is None
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_cmo20_xm20_hv120_short("GAZP", "GAZP_TQBR", hi_cp) is None

    # Monotonic downtrend (prev CMO already <= -20) does not re-trigger cross
    dn_bars = [
        DailyBar(wd_dates[j], 200.0 - j * 0.5, 200.5 - j * 0.5, 199.5 - j * 0.5, 200.0 - j * 0.5, 1000.0)
        for j in range(129)
    ]
    dn_brk = DailyBar(wd_dates[129], 135.5, 135.6, 130.0, 130.2, 1600.0)
    assert detect_swing_cmo20_xm20_hv120_short("GAZP", "GAZP_TQBR", [*dn_bars, dn_brk]) is None

    # Monotonic uptrend and short history return None
    assert detect_swing_cmo20_xm20_hv120_short("GAZP", "GAZP_TQBR", _bars(130)) is None
    assert detect_swing_cmo20_xm20_hv120_short("GAZP", "GAZP_TQBR", sample[-20:]) is None


def test_hi40_vdu5_crypto_long_triggers_guards_and_parity() -> None:
    d0 = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(129):
        px = 100.0 + (j % 5) * 0.4
        vol = 1000.0 if j < 124 else 700.0  # trailing 5d VDU = 0.70 <= 0.85
        bars.append(DailyBar(d0 + timedelta(days=j), px - 0.1, px + 0.6, px - 0.6, px, vol))
    hi40 = max(b.close for b in bars[-40:])
    brk = DailyBar(d0 + timedelta(days=129), hi40 + 0.2, hi40 + 2.0, hi40 + 0.1, hi40 + 1.8, 900.0)
    sample = [*bars, brk]

    cand = detect_swing_hi40_vdu5_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_hi40_vdu5_crypto_long"
    assert cand.direction == "long"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_hi40_vdu5_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-crypto SPBDMFUT equity perps, SPBFUT crypto futures, and TQBR strictly excluded
    assert detect_swing_hi40_vdu5_crypto_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_hi40_vdu5_crypto_long("BTCUSDF", "BTCUSDF_SPBFUT", sample) is None
    assert detect_swing_hi40_vdu5_crypto_long("SBER", "SBER_TQBR", sample) is None

    # No dry-up prior volume blocks trigger
    no_vdu = list(bars)
    for j in range(124, 129):
        b = no_vdu[j]
        no_vdu[j] = DailyBar(b.ts, b.open, b.high, b.low, b.close, 1200.0)
    assert (
        detect_swing_hi40_vdu5_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*no_vdu, brk])
        is None
    )

    # Low close_pos and already-broken prev bar block trigger
    low_cp = DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.3 * (brk.high - brk.low), 900.0)
    assert (
        detect_swing_hi40_vdu5_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, low_cp])
        is None
    )
    # Short history returns None
    assert (
        detect_swing_hi40_vdu5_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-30:])
        is None
    )


def test_dem14_x45_hv120_short_triggers_guards_and_parity() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        base = 100.0 + (j % 2) * 0.6
        bars.append(DailyBar(wd_dates[j], base, base + 0.8, base - 0.8, base, 1000.0))
    # Force strong breakdown day dropping both close and low sharply so DeMarker(14) crosses <= 0.45
    brk = DailyBar(wd_dates[129], 99.8, 100.0, 95.0, 95.2, 1400.0)
    sample = [*bars, brk]

    cand = detect_swing_dem14_x45_hv120_short("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_dem14_x45_hv120_short"
    assert cand.direction == "short"

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_dem14_x45_hv120_short("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers excluded
    assert detect_swing_dem14_x45_hv120_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_dem14_x45_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_dem14_x45_hv120_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_dem14_x45_hv120_short(
            "LKOH", "LKOH_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Low volume (<1.2x) and high close_pos block trigger
    assert (
        detect_swing_dem14_x45_hv120_short(
            "LKOH", "LKOH_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1100.0)]
        )
        is None
    )
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_dem14_x45_hv120_short("LKOH", "LKOH_TQBR", hi_cp) is None

    # Monotonic downtrend (prev DeMarker already <= 0.45) does not re-trigger cross
    dn_bars = [
        DailyBar(wd_dates[j], 200.0 - j * 0.5, 200.5 - j * 0.5, 199.5 - j * 0.5, 200.0 - j * 0.5, 1000.0)
        for j in range(129)
    ]
    dn_brk = DailyBar(wd_dates[129], 135.5, 135.6, 130.0, 130.2, 1600.0)
    assert detect_swing_dem14_x45_hv120_short("LKOH", "LKOH_TQBR", [*dn_bars, dn_brk]) is None

    # Short history returns None
    assert detect_swing_dem14_x45_hv120_short("LKOH", "LKOH_TQBR", sample[-20:]) is None


def test_swing_vdu20_hi40_hv120_long_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        base = 100.0 + (j % 3) * 0.4
        vol = 1000.0
        # Place a fresh 20d volume floor inside wb[-6:-1] (at index 126)
        if j == 126:
            vol = 550.0
        bars.append(DailyBar(wd_dates[j], base, base + 0.8, base - 0.8, base, vol))
    brk = DailyBar(wd_dates[129], 100.6, 105.0, 100.2, 104.6, 1450.0)
    sample = [*bars, brk]

    cand = detect_swing_vdu20_hi40_hv120_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vdu20_hi40_hv120_long"
    assert cand.direction == "long"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_vdu20_hi40_hv120_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers excluded
    assert detect_swing_vdu20_hi40_hv120_long("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_vdu20_hi40_hv120_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_vdu20_hi40_hv120_long(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Without 20d volume floor (index 126 normal, earlier bar at 110 lower) returns None
    no_floor = list(bars)
    no_floor[126] = DailyBar(wd_dates[126], 100.0, 100.8, 99.2, 100.0, 1000.0)
    no_floor[110] = DailyBar(wd_dates[110], 100.0, 100.8, 99.2, 100.0, 500.0)
    assert detect_swing_vdu20_hi40_hv120_long("SBER", "SBER_TQBR", [*no_floor, brk]) is None

    # Low volume (<1.2x) and weak close_pos (<0.60) block trigger
    low_vol = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1100.0)]
    assert detect_swing_vdu20_hi40_hv120_long("SBER", "SBER_TQBR", low_vol) is None
    weak_cp = [*bars, DailyBar(brk.ts, brk.open, 110.0, brk.low, 104.6, brk.volume)]
    assert detect_swing_vdu20_hi40_hv120_long("SBER", "SBER_TQBR", weak_cp) is None

    # Short history returns None
    assert detect_swing_vdu20_hi40_hv120_long("SBER", "SBER_TQBR", sample[-35:]) is None


def test_swing_copp5_turn_dn_hv120_short_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    # Strong rally so Coppock-WMA(5,10,7) peaks > 0, then rollover breakdown below 5d closing low
    bars: list[DailyBar] = []
    for j in range(129):
        if j < 115:
            c = 100.0
        elif j < 127:
            c = 100.0 + (j - 114) * 1.0
        else:
            c = 112.0 + (j - 126) * 3.0
        bars.append(DailyBar(wd_dates[j], c, c + 0.8, c - 0.8, c, 1000.0))
    brk = DailyBar(wd_dates[129], 118.0, 118.4, 104.6, 105.0, 1450.0)
    sample = [*bars, brk]

    cand = detect_swing_copp5_turn_dn_hv120_short("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_copp5_turn_dn_hv120_short"
    assert cand.direction == "short"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_copp5_turn_dn_hv120_short("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers excluded
    assert detect_swing_copp5_turn_dn_hv120_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_copp5_turn_dn_hv120_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_copp5_turn_dn_hv120_short(
            "GAZP", "GAZP_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Low volume (<1.2x) and high close_pos (>0.40) block trigger
    assert (
        detect_swing_copp5_turn_dn_hv120_short(
            "GAZP", "GAZP_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1100.0)]
        )
        is None
    )
    hi_cp = [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.low + 0.7 * (brk.high - brk.low), brk.volume)]
    assert detect_swing_copp5_turn_dn_hv120_short("GAZP", "GAZP_TQBR", hi_cp) is None

    # Sustained downtrend (c1 <= 0) must NOT trigger
    dn_bars = [
        DailyBar(wd_dates[j], 200.0 - j * 0.6, 200.6 - j * 0.6, 199.4 - j * 0.6, 200.0 - j * 0.6, 1000.0)
        for j in range(129)
    ]
    dn_brk = DailyBar(wd_dates[129], 122.6, 122.8, 115.0, 115.2, 1600.0)
    assert detect_swing_copp5_turn_dn_hv120_short("GAZP", "GAZP_TQBR", [*dn_bars, dn_brk]) is None

    # Short history returns None
    assert detect_swing_copp5_turn_dn_hv120_short("GAZP", "GAZP_TQBR", sample[-15:]) is None


def test_swing_nr4_vdu85_s50_long_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        c = 100.0 + j * 0.25
        rng = 2.0
        vol = 1000.0
        if j == 128:
            # NR4 bar with dry volume (<= 0.85x)
            rng = 0.6
            vol = 700.0
        bars.append(DailyBar(wd_dates[j], c, c + rng * 0.5, c - rng * 0.5, c, vol))
    prev = bars[-1]
    brk = DailyBar(wd_dates[129], prev.close, prev.high + 2.4, prev.low, prev.high + 2.1, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_nr4_vdu85_s50_long"
    assert cand.direction == "long"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-SPBFUT classes and weekend triggers excluded
    assert detect_swing_nr4_vdu85_s50_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_nr4_vdu85_s50_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_nr4_vdu85_s50_long(
            "MXH7", "MXH7_SPBFUT", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # High previous volume (>0.85x) or zero previous volume blocks trigger
    hi_pv = list(bars)
    hi_pv[-1] = DailyBar(prev.ts, prev.open, prev.high, prev.low, prev.close, 1100.0)
    assert detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", [*hi_pv, brk]) is None
    zero_pv = list(bars)
    zero_pv[-1] = DailyBar(prev.ts, prev.open, prev.high, prev.low, prev.close, 0.0)
    assert detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", [*zero_pv, brk]) is None

    # Non-NR4 bar blocks trigger
    wide_pv = list(bars)
    wide_pv[-1] = DailyBar(prev.ts, prev.open, prev.high + 2.0, prev.low - 2.0, prev.close, 700.0)
    assert detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", [*wide_pv, brk]) is None

    # Weak breakout volume (<1.0x) or weak close_pos (<0.60) blocks trigger
    assert (
        detect_swing_nr4_vdu85_s50_long(
            "MXH7", "MXH7_SPBFUT", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high + 4.0, brk.low, brk.close, brk.volume)
    assert detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", [*bars, weak_cp]) is None

    # Below SMA(50) blocks trigger
    dn_bars = [
        DailyBar(wd_dates[j], 200.0 - j * 0.4, 201.0 - j * 0.4, 199.0 - j * 0.4, 200.0 - j * 0.4, 1000.0)
        for j in range(129)
    ]
    dn_prev = dn_bars[-1]
    dn_bars[-1] = DailyBar(dn_prev.ts, dn_prev.close, dn_prev.close + 0.3, dn_prev.close - 0.3, dn_prev.close, 700.0)
    dn_brk = DailyBar(wd_dates[129], dn_prev.close, dn_prev.close + 2.5, dn_prev.close - 0.3, dn_prev.close + 2.2, 1200.0)
    assert detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", [*dn_bars, dn_brk]) is None

    # Short history returns None
    assert detect_swing_nr4_vdu85_s50_long("MXH7", "MXH7_SPBFUT", sample[-40:]) is None


def test_swing_nr4_churn_s50_long_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        c = 100.0 + j * 0.25
        rng = 2.0
        vol = 1000.0
        if j == 128:
            # NR4 bar with heavy absorption volume (>= 1.20x)
            rng = 0.6
            vol = 1400.0
        bars.append(DailyBar(wd_dates[j], c, c + rng * 0.5, c - rng * 0.5, c, vol))
    prev = bars[-1]
    brk = DailyBar(wd_dates[129], prev.close, prev.high + 2.4, prev.low, prev.high + 2.1, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_nr4_churn_s50_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_nr4_churn_s50_long"
    assert cand.direction == "long"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_nr4_churn_s50_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers excluded
    assert detect_swing_nr4_churn_s50_long("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_nr4_churn_s50_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_nr4_churn_s50_long(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Low previous volume (<1.20x) blocks trigger
    lo_pv = list(bars)
    lo_pv[-1] = DailyBar(prev.ts, prev.open, prev.high, prev.low, prev.close, 800.0)
    assert detect_swing_nr4_churn_s50_long("SBER", "SBER_TQBR", [*lo_pv, brk]) is None

    # Non-NR4 bar blocks trigger
    wide_pv = list(bars)
    wide_pv[-1] = DailyBar(prev.ts, prev.open, prev.high + 2.0, prev.low - 2.0, prev.close, 1400.0)
    assert detect_swing_nr4_churn_s50_long("SBER", "SBER_TQBR", [*wide_pv, brk]) is None

    # Weak breakout volume (<1.0x) or weak close_pos (<0.60) blocks trigger
    assert (
        detect_swing_nr4_churn_s50_long(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 950.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high + 4.0, brk.low, brk.close, brk.volume)
    assert detect_swing_nr4_churn_s50_long("SBER", "SBER_TQBR", [*bars, weak_cp]) is None

    # Short history returns None
    assert detect_swing_nr4_churn_s50_long("SBER", "SBER_TQBR", sample[-40:]) is None


def test_swing_htf_p25_f10_long_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        if j < 94:
            c = 100.0
        elif j < 119:
            # 25d flagpole rallying smoothly by +12.0 (~6x ATR=2.0)
            c = 100.0 + (j - 93) * 0.48
        else:
            # 10d tight high flag oscillating within ~1.0 (<= 3.0*ATR) and <= 45% retracement
            c = 111.6 + (0.4 if (j % 2 == 0) else -0.4)
        bars.append(DailyBar(wd_dates[j], c, c + 1.0, c - 1.0, c, 1000.0))
    brk = DailyBar(wd_dates[129], 111.8, 114.2, 111.6, 114.0, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_htf_p25_f10_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_htf_p25_f10_long"
    assert cand.direction == "long"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_htf_p25_f10_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # SPBFUT (incl. BTCUSDF_SPBFUT) and US equity perps excluded; 24/7 crypto SPBDMFUT allowed (incl. weekends)
    assert detect_swing_htf_p25_f10_long("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_htf_p25_f10_long("BTCUSDF", "BTCUSDF_SPBFUT", sample) is None
    assert detect_swing_htf_p25_f10_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    crypto_cand = detect_swing_htf_p25_f10_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert crypto_cand is not None
    assert crypto_cand.signal_type == "swing_htf_p25_f10_long"
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_htf_p25_f10_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)],
        )
        is not None
    )
    assert (
        detect_swing_htf_p25_f10_long(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Weak breakout volume (<1.0x) or weak close_pos (<0.60) blocks trigger
    assert (
        detect_swing_htf_p25_f10_long(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high + 6.0, brk.low, brk.close, brk.volume)
    assert detect_swing_htf_p25_f10_long("SBER", "SBER_TQBR", [*bars, weak_cp]) is None

    # No flagpole (flat prior) blocks trigger
    flat = [DailyBar(wd_dates[j], 111.6, 112.6, 110.6, 111.6, 1000.0) for j in range(129)]
    assert detect_swing_htf_p25_f10_long("SBER", "SBER_TQBR", [*flat, brk]) is None

    # Deep retracement inside flag (>45% of flagpole gain) blocks trigger
    deep = list(bars)
    deep[124] = DailyBar(deep[124].ts, 105.0, 106.0, 104.0, 105.0, 1000.0)
    assert detect_swing_htf_p25_f10_long("SBER", "SBER_TQBR", [*deep, brk]) is None

    # Short history returns None
    assert detect_swing_htf_p25_f10_long("SBER", "SBER_TQBR", sample[-35:]) is None


def test_swing_ols20_snap_short_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        c = 150.0 - j * 0.35
        if 109 <= j < 128:
            # Smooth noisy downtrend (high R² > 0.45, non-zero residual std)
            c += 0.3 if (j % 2 == 0) else -0.3
        elif j == 128:
            # Rebound bar closing >= hat + 0.5*res_std while keeping R² >= 0.45
            c += 1.4
        bars.append(DailyBar(wd_dates[j], c, c + 1.0, c - 1.0, c, 1000.0))
    prev = bars[-1]
    brk = DailyBar(wd_dates[129], prev.close, prev.close + 0.2, prev.low - 2.2, prev.low - 1.8, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_ols20_snap_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ols20_snap_short"
    assert cand.direction == "short"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_ols20_snap_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers excluded
    assert detect_swing_ols20_snap_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_ols20_snap_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_ols20_snap_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # No rebound above OLS hat + 0.5*std blocks trigger
    no_reb = list(bars)
    c_dn = 150.0 - 128 * 0.35 - 0.8
    no_reb[-1] = DailyBar(prev.ts, c_dn, c_dn + 1.0, c_dn - 1.0, c_dn, 1000.0)
    brk_nr = DailyBar(wd_dates[129], c_dn, c_dn + 0.2, c_dn - 3.2, c_dn - 2.8, 1200.0)
    assert detect_swing_ols20_snap_short("SBER", "SBER_TQBR", [*no_reb, brk_nr]) is None

    # Uptrend blocks trigger
    up = [DailyBar(wd_dates[j], 100.0 + j * 0.4, 101.0 + j * 0.4, 99.0 + j * 0.4, 100.0 + j * 0.4, 1000.0) for j in range(129)]
    up[-1] = DailyBar(up[-1].ts, up[-1].close + 1.5, up[-1].close + 2.5, up[-1].close + 0.5, up[-1].close + 1.5, 1000.0)
    up_brk = DailyBar(wd_dates[129], up[-1].close, up[-1].close + 0.2, up[-1].low - 2.2, up[-1].low - 1.8, 1200.0)
    assert detect_swing_ols20_snap_short("SBER", "SBER_TQBR", [*up, up_brk]) is None

    # Weak volume (<1.0x) or weak close_pos (>0.40) blocks trigger
    assert (
        detect_swing_ols20_snap_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high, brk.low - 6.0, brk.close, brk.volume)
    assert detect_swing_ols20_snap_short("SBER", "SBER_TQBR", [*bars, weak_cp]) is None

    # Short history returns None
    assert detect_swing_ols20_snap_short("SBER", "SBER_TQBR", sample[-20:]) is None


def test_swing_iw5_brk_s50_short_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(129):
        c = 140.0 - j * 0.2
        hi, lo = c + 1.0, c - 1.0
        if 119 <= j < 124:
            # Outer prior 5d week (wide range)
            hi, lo = 122.0, 110.0
        elif 124 <= j < 129:
            # Inner 5d week completely inside prior 5d range
            hi, lo = 119.0, 112.0
            c = 114.0
        bars.append(DailyBar(wd_dates[j], c, hi, lo, c, 1000.0))
    brk = DailyBar(wd_dates[129], 113.5, 113.8, 109.5, 110.0, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_iw5_brk_s50_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_iw5_brk_s50_short"
    assert cand.direction == "short"

    # Trailing 120-bar slice parity
    cand_120 = detect_swing_iw5_brk_s50_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Non-TQBR classes and weekend triggers excluded
    assert detect_swing_iw5_brk_s50_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_iw5_brk_s50_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_iw5_brk_s50_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Not an inside week (inner high exceeds outer high) blocks trigger
    not_iw = list(bars)
    not_iw[126] = DailyBar(not_iw[126].ts, 118.0, 125.0, 112.0, 114.0, 1000.0)
    assert detect_swing_iw5_brk_s50_short("SBER", "SBER_TQBR", [*not_iw, brk]) is None

    # Above SMA(50) blocks trigger
    up = [DailyBar(wd_dates[j], 90.0, 91.0, 89.0, 90.0, 1000.0) for j in range(119)]
    for j in range(119, 124):
        up.append(DailyBar(wd_dates[j], 116.0, 122.0, 110.0, 116.0, 1000.0))
    for j in range(124, 129):
        up.append(DailyBar(wd_dates[j], 114.0, 119.0, 112.0, 114.0, 1000.0))
    assert detect_swing_iw5_brk_s50_short("SBER", "SBER_TQBR", [*up, brk]) is None

    # Weak volume (<1.0x) or weak close_pos (>0.40) blocks trigger
    assert (
        detect_swing_iw5_brk_s50_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high, 102.0, brk.close, brk.volume)
    assert detect_swing_iw5_brk_s50_short("SBER", "SBER_TQBR", [*bars, weak_cp]) is None

    # Short history returns None
    assert detect_swing_iw5_brk_s50_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_swing_mmd_20_10_vdu_short_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 135:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)
    # 98 quiet baseline bars around 120.0 (atr_pre ~ 2.0, avg vol ~ 1000)
    bars = [DailyBar(wd_dates[j], 120.0, 121.0, 119.0, 120.0, 1000.0) for j in range(98)]
    # AB leg (21 bars, indices 98..118): drop from 120 to 100 (leg = 20 >= 3.5*atr_pre ~ 7.0), heavy vol 1500
    for k in range(21):
        c = 120.0 - k * 1.0
        bars.append(DailyBar(wd_dates[98 + k], c + 0.5, c + 1.0, c - 1.0, c, 1500.0))
    # BC pullback (10 bars, indices 119..128): retrace ~40% (100 -> 108), dry vol 800 <= 0.90*1500
    bc_closes = [101.0, 102.0, 104.0, 105.0, 106.0, 108.0, 107.0, 105.0, 103.0, 102.0]
    for k, c in enumerate(bc_closes):
        bars.append(DailyBar(wd_dates[119 + k], c - 0.3, c + 1.0, c - 1.0, c, 800.0))
    brk = DailyBar(wd_dates[129], 102.0, 102.5, 99.0, 99.5, 1600.0)
    sample = [*bars, brk]

    cand = detect_swing_mmd_20_10_vdu_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_mmd_20_10_vdu_short"
    assert cand.direction == "short"

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_mmd_20_10_vdu_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict class gating and weekend guard
    assert detect_swing_mmd_20_10_vdu_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_mmd_20_10_vdu_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 12, 26, tzinfo=UTC)
    assert (
        detect_swing_mmd_20_10_vdu_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # High BC pullback volume fails VDU guard
    loud_bc = list(bars)
    for idx in range(119, 129):
        b = loud_bc[idx]
        loud_bc[idx] = DailyBar(b.ts, b.open, b.high, b.low, b.close, 1600.0)
    assert detect_swing_mmd_20_10_vdu_short("SBER", "SBER_TQBR", [*loud_bc, brk]) is None

    # Weak breakout volume (<1.0x avg20) or weak close_pos (>0.40) blocks trigger
    assert (
        detect_swing_mmd_20_10_vdu_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 700.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high, 95.0, brk.close, brk.volume)
    assert detect_swing_mmd_20_10_vdu_short("SBER", "SBER_TQBR", [*bars, weak_cp]) is None
    assert detect_swing_mmd_20_10_vdu_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_swing_kflip40_10_vr08_long_trigger_parity_and_guards() -> None:
    d = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 135:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)
    # Rising 40d macro trend followed by 10d chop consolidation (tau10_prev ~ +0.18), then breakout (tau10_now ~ +0.58)
    closes = [80.0 + j * 0.2 for j in range(90)]
    for j in range(90, 120):
        closes.append(98.0 + (j - 90) * 0.5)
    closes.extend([115.0, 110.0, 111.0, 110.2, 111.2, 110.4, 111.4, 110.6, 111.6, 111.0])
    bars = [DailyBar(wd_dates[j], c - 0.2, c + 1.0, c - 1.0, c, 1000.0) for j, c in enumerate(closes)]
    brk = DailyBar(wd_dates[130], 111.2, 116.2, 111.0, 116.0, 900.0)
    sample = [*bars, brk]

    cand = detect_swing_kflip40_10_vr08_long("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kflip40_10_vr08_long"
    assert cand.direction == "long"

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_kflip40_10_vr08_long("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict SPBFUT gating and weekend guard
    assert detect_swing_kflip40_10_vr08_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_kflip40_10_vr08_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 12, 26, tzinfo=UTC)
    assert (
        detect_swing_kflip40_10_vr08_long(
            "MXH7", "MXH7_SPBFUT", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Weak volume (<0.80x avg20) or weak close_pos (<0.60) blocks trigger
    assert (
        detect_swing_kflip40_10_vr08_long(
            "MXH7", "MXH7_SPBFUT", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 700.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, 122.0, brk.low, brk.close, brk.volume)
    assert detect_swing_kflip40_10_vr08_long("MXH7", "MXH7_SPBFUT", [*bars, weak_cp]) is None

    # Falling macro trend (tau40 < 0.30) blocks trigger
    down = [DailyBar(wd_dates[j], 150.0 - j * 0.4, 151.0 - j * 0.4, 149.0 - j * 0.4, 150.0 - j * 0.4, 1000.0) for j in range(130)]
    assert detect_swing_kflip40_10_vr08_long("MXH7", "MXH7_SPBFUT", [*down, brk]) is None
    assert detect_swing_kflip40_10_vr08_long("MXH7", "MXH7_SPBFUT", sample[-40:]) is None


def test_swing_rcr_hl_5_65_short_trigger_parity_and_guards() -> None:
    wd_dates = _weekdays(135)
    # 119 bars flat, then early 5d wide range (H-L=6.0), late 5d tight range (H-L=3.0 => RCR=0.50 <= 0.65)
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(120)]
    for k in range(5):
        bars.append(DailyBar(wd_dates[120 + k], 100.0, 103.0, 97.0, 100.0 + (k % 2) * 0.2, 1000.0))
    for k in range(5):
        bars.append(DailyBar(wd_dates[125 + k], 100.0, 101.5, 98.5, 100.0 - (k % 2) * 0.1, 1000.0))
    brk = DailyBar(wd_dates[130], 99.8, 100.2, 97.5, 98.0, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_rcr_hl_5_65_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rcr_hl_5_65_short"
    assert cand.direction == "short"
    assert "swing_rcr_hl_5_65_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rcr_hl_5_65_short" in SWING_SIGNAL_TYPES
    assert "swing_rcr_hl_5_65_short" in SWING_SIGNAL_LABELS_RU

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_rcr_hl_5_65_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict TQBR gating and weekend guard
    assert detect_swing_rcr_hl_5_65_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_rcr_hl_5_65_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 12, 26, tzinfo=UTC)
    assert (
        detect_swing_rcr_hl_5_65_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Expanding late range (RCR > 0.65) blocks trigger
    wide_late = list(bars)
    for idx in range(125, 130):
        b = wide_late[idx]
        wide_late[idx] = DailyBar(b.ts, b.open, 103.0, 97.0, b.close, b.volume)
    assert detect_swing_rcr_hl_5_65_short("SBER", "SBER_TQBR", [*wide_late, brk]) is None

    # Weak volume (<1.0x avg20) or weak close_pos (>0.40) or short history blocks trigger
    assert (
        detect_swing_rcr_hl_5_65_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 800.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high, 94.0, brk.close, brk.volume)
    assert detect_swing_rcr_hl_5_65_short("SBER", "SBER_TQBR", [*bars, weak_cp]) is None
    assert detect_swing_rcr_hl_5_65_short("SBER", "SBER_TQBR", sample[-20:]) is None


def test_swing_kpause20_7_short_trigger_parity_and_guards() -> None:
    wd_dates = _weekdays(135)
    # 123 falling bars so tau(20) <= -0.30, followed by 7 choppy sideways bars (|tau(7)| <= 0.35), then breakdown < lo5
    closes = [180.0 - j * 0.5 for j in range(123)]
    closes.extend([118.0, 120.0, 118.5, 120.2, 118.2, 120.0, 118.4])
    bars = [DailyBar(wd_dates[j], c + 0.3, c + 1.0, c - 1.0, c, 1000.0) for j, c in enumerate(closes)]
    brk = DailyBar(wd_dates[130], 118.5, 118.8, 116.0, 116.3, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_kpause20_7_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kpause20_7_short"
    assert cand.direction == "short"
    assert "swing_kpause20_7_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_kpause20_7_short" in SWING_SIGNAL_TYPES
    assert "swing_kpause20_7_short" in SWING_SIGNAL_LABELS_RU

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_kpause20_7_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict TQBR gating and weekend guard
    assert detect_swing_kpause20_7_short("MXH7", "MXH7_SPBFUT", sample) is None
    assert detect_swing_kpause20_7_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 12, 26, tzinfo=UTC)
    assert (
        detect_swing_kpause20_7_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
        )
        is None
    )

    # Rising 20d trend fails tau20 <= -0.30 guard
    up_closes = [100.0 + j * 0.5 for j in range(123)] + [161.0, 163.0, 161.5, 163.2, 161.2, 163.0, 161.4]
    up_bars = [DailyBar(wd_dates[j], c - 0.3, c + 1.0, c - 1.0, c, 1000.0) for j, c in enumerate(up_closes)]
    assert (
        detect_swing_kpause20_7_short(
            "SBER", "SBER_TQBR", [*up_bars, DailyBar(wd_dates[130], 161.5, 161.8, 158.0, 158.3, 1200.0)]
        )
        is None
    )

    # Steep monotonic 7d leg fails |tau7| <= 0.35 pause guard
    mono_closes = [180.0 - j * 0.5 for j in range(123)] + [125.0, 124.0, 123.0, 122.0, 121.0, 120.0, 119.0]
    mono_bars = [DailyBar(wd_dates[j], c + 0.3, c + 1.0, c - 1.0, c, 1000.0) for j, c in enumerate(mono_closes)]
    assert (
        detect_swing_kpause20_7_short(
            "SBER", "SBER_TQBR", [*mono_bars, DailyBar(wd_dates[130], 119.0, 119.2, 116.0, 116.3, 1200.0)]
        )
        is None
    )

    # Weak volume (<1.0x avg20) or weak close_pos (>0.40) or short history blocks trigger
    assert (
        detect_swing_kpause20_7_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 800.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high, 110.0, brk.close, brk.volume)
    assert detect_swing_kpause20_7_short("SBER", "SBER_TQBR", [*bars, weak_cp]) is None
    assert detect_swing_kpause20_7_short("SBER", "SBER_TQBR", sample[-20:]) is None


def test_swing_cc_park15_r115_crypto_short_trigger_parity_and_guards() -> None:
    start = datetime(2026, 8, 1, tzinfo=UTC)
    # 115 calm bars trending gently down + 15 alternating big-gap / narrow-range bars (high CC/Parkinson-MAD ratio)
    closes = [120.0 - j * 0.1 for j in range(115)]
    swing_vals = [108.0, 102.0, 107.5, 101.5, 107.0, 101.0, 106.5, 100.5, 106.0, 100.0, 105.5, 99.5, 105.0, 99.0, 104.5]
    closes.extend(swing_vals)
    bars = [
        DailyBar(start + timedelta(days=j), c, c + 0.15, c - 0.15, c, 1000.0)
        for j, c in enumerate(closes)
    ]
    brk = DailyBar(start + timedelta(days=len(closes)), 104.0, 104.2, 97.8, 98.0, 1200.0)
    sample = [*bars, brk]

    cand = detect_swing_cc_park15_r115_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cc_park15_r115_crypto_short"
    assert cand.direction == "short"
    assert "swing_cc_park15_r115_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cc_park15_r115_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_cc_park15_r115_crypto_short" in SWING_SIGNAL_LABELS_RU

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_cc_park15_r115_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict SPBDMFUT + _is_crypto_perp gating
    assert detect_swing_cc_park15_r115_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_cc_park15_r115_crypto_short("BTCUSDF", "BTCUSDF_SPBFUT", sample) is None
    assert (
        detect_swing_cc_park15_r115_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    )

    # Wide intraday ranges (low CC/Parkinson-MAD ratio) block trigger
    wide_bars = [
        DailyBar(b.ts, b.open, b.close + 8.0, b.close - 8.0, b.close, b.volume) for b in bars
    ]
    assert (
        detect_swing_cc_park15_r115_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*wide_bars, brk])
        is None
    )

    # Above SMA(50) blocks trigger
    up_closes = [80.0 + j * 0.1 for j in range(115)] + [x + 12.0 for x in swing_vals]
    up_bars = [
        DailyBar(start + timedelta(days=j), c, c + 0.15, c - 0.15, c, 1000.0)
        for j, c in enumerate(up_closes)
    ]
    up_brk = DailyBar(start + timedelta(days=len(up_closes)), 116.0, 116.2, 109.8, 110.0, 1200.0)
    assert (
        detect_swing_cc_park15_r115_crypto_short(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*up_bars, up_brk]
        )
        is None
    )

    # Low volume (<1.0x avg20), weak close_pos (>0.40), or short history block trigger
    assert (
        detect_swing_cc_park15_r115_crypto_short(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 800.0)],
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk.high, 90.0, brk.close, brk.volume)
    assert (
        detect_swing_cc_park15_r115_crypto_short(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, weak_cp]
        )
        is None
    )
    assert (
        detect_swing_cc_park15_r115_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:])
        is None
    )


def test_swing_ac1_20_15_h20_s50_long_trigger_parity_and_guards() -> None:
    dates = _weekdays(130)
    # Gentle drift followed by smooth trending wavelets whose lag-1 log returns are strongly positively correlated
    closes: list[float] = []
    c = 100.0
    for j in range(129):
        if j < 105:
            c *= 1.0005
        else:
            # Persistent runs of +1.5% / -0.8% produce strong positive lag-1 autocorrelation
            step = 0.015 if ((j - 105) // 4) % 2 == 0 else -0.008
            c *= 1.0 + step
        closes.append(c)
    bars = [
        DailyBar(dates[j], cl * 0.999, cl * 1.004, cl * 0.996, cl, 1000.0)
        for j, cl in enumerate(closes)
    ]
    hi20 = max(b.close for b in bars[-20:])
    brk_close = hi20 * 1.015
    brk = DailyBar(dates[129], hi20, brk_close * 1.002, hi20 * 0.998, brk_close, 1300.0)
    sample = [*bars, brk]

    cand = detect_swing_ac1_20_15_h20_s50_long("GDH7", "GDH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ac1_20_15_h20_s50_long"
    assert cand.direction == "long"
    assert "swing_ac1_20_15_h20_s50_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ac1_20_15_h20_s50_long" in SWING_SIGNAL_TYPES
    assert "swing_ac1_20_15_h20_s50_long" in SWING_SIGNAL_LABELS_RU

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_ac1_20_15_h20_s50_long("GDH7", "GDH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict _SPBFUT and weekday gating
    assert detect_swing_ac1_20_15_h20_s50_long("SBER", "SBER_TQBR", sample) is None
    assert (
        detect_swing_ac1_20_15_h20_s50_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    )
    sat = datetime(2026, 12, 26, tzinfo=UTC)
    assert (
        detect_swing_ac1_20_15_h20_s50_long(
            "GDH7", "GDH7_SPBFUT", [*bars, DailyBar(sat, hi20, brk_close * 1.002, hi20 * 0.998, brk_close, 1300.0)]
        )
        is None
    )

    # Alternating up/down returns (negative AC1) block trigger
    alt_bars: list[DailyBar] = []
    ac = 100.0
    for j in range(129):
        if j < 105:
            ac *= 1.0005
        else:
            ac *= 1.02 if j % 2 == 0 else 0.985
        alt_bars.append(DailyBar(dates[j], ac * 0.999, ac * 1.004, ac * 0.996, ac, 1000.0))
    alt_hi20 = max(b.close for b in alt_bars[-20:])
    alt_brk = DailyBar(dates[129], alt_hi20, alt_hi20 * 1.017, alt_hi20 * 0.998, alt_hi20 * 1.015, 1300.0)
    assert detect_swing_ac1_20_15_h20_s50_long("GDH7", "GDH7_SPBFUT", [*alt_bars, alt_brk]) is None

    # Low volume (<1.20x), weak close_pos (<0.60), or short history block trigger
    assert (
        detect_swing_ac1_20_15_h20_s50_long(
            "GDH7", "GDH7_SPBFUT", [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 1100.0)]
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk_close * 1.04, brk.low, brk_close, brk.volume)
    assert detect_swing_ac1_20_15_h20_s50_long("GDH7", "GDH7_SPBFUT", [*bars, weak_cp]) is None
    assert detect_swing_ac1_20_15_h20_s50_long("GDH7", "GDH7_SPBFUT", sample[-40:]) is None


def test_swing_runs25_m08_h15_long_trigger_parity_and_guards() -> None:
    dates = _weekdays(130)
    # Gentle drift then long same-sign runs (+/+.../-/-...) so Wald-Wolfowitz Z(25) <= -0.80
    closes: list[float] = []
    c = 100.0
    for j in range(129):
        if j < 104:
            c *= 1.0005
        else:
            step = 0.012 if ((j - 104) // 7) % 2 == 0 else -0.005
            c *= 1.0 + step
        closes.append(c)
    bars = [
        DailyBar(dates[j], cl * 0.999, cl * 1.004, cl * 0.996, cl, 1000.0)
        for j, cl in enumerate(closes)
    ]
    hi15 = max(b.close for b in bars[-15:])
    brk_close = hi15 * 1.015
    brk = DailyBar(dates[129], hi15, brk_close * 1.002, hi15 * 0.998, brk_close, 1100.0)
    sample = [*bars, brk]

    cand = detect_swing_runs25_m08_h15_long("GDH7", "GDH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_runs25_m08_h15_long"
    assert cand.direction == "long"
    assert "swing_runs25_m08_h15_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_runs25_m08_h15_long" in SWING_SIGNAL_TYPES
    assert "swing_runs25_m08_h15_long" in SWING_SIGNAL_LABELS_RU

    # Parity with trailing 120-bar live window
    cand_120 = detect_swing_runs25_m08_h15_long("GDH7", "GDH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict _SPBFUT and weekday gating
    assert detect_swing_runs25_m08_h15_long("SBER", "SBER_TQBR", sample) is None
    assert (
        detect_swing_runs25_m08_h15_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    )
    sat = datetime(2026, 12, 26, tzinfo=UTC)
    assert (
        detect_swing_runs25_m08_h15_long(
            "GDH7",
            "GDH7_SPBFUT",
            [*bars, DailyBar(sat, hi15, brk_close * 1.002, hi15 * 0.998, brk_close, 1100.0)],
        )
        is None
    )

    # Rapidly alternating signs (positive runs Z > 0) block trigger
    alt_bars: list[DailyBar] = []
    ac = 100.0
    for j in range(129):
        if j < 104:
            ac *= 1.0005
        else:
            ac *= 1.015 if j % 2 == 0 else 0.988
        alt_bars.append(DailyBar(dates[j], ac * 0.999, ac * 1.004, ac * 0.996, ac, 1000.0))
    alt_hi15 = max(b.close for b in alt_bars[-15:])
    alt_brk = DailyBar(dates[129], alt_hi15, alt_hi15 * 1.017, alt_hi15 * 0.998, alt_hi15 * 1.015, 1100.0)
    assert detect_swing_runs25_m08_h15_long("GDH7", "GDH7_SPBFUT", [*alt_bars, alt_brk]) is None

    # Low volume (<1.00x), weak close_pos (<0.60), or short history block trigger
    assert (
        detect_swing_runs25_m08_h15_long(
            "GDH7",
            "GDH7_SPBFUT",
            [*bars, DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 900.0)],
        )
        is None
    )
    weak_cp = DailyBar(brk.ts, brk.open, brk_close * 1.04, brk.low, brk_close, brk.volume)
    assert detect_swing_runs25_m08_h15_long("GDH7", "GDH7_SPBFUT", [*bars, weak_cp]) is None
    assert detect_swing_runs25_m08_h15_long("GDH7", "GDH7_SPBFUT", sample[-40:]) is None


def test_ben_prevl_s50_crypto_short_triggers_guards_and_parity() -> None:
    base_dt = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 120.0
    for j in range(128):
        px -= 0.15 if j % 3 != 0 else -0.05
        bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 1.0, px - 1.0, px - 0.1, 1000.0))
    # Preceding bullish candle below SMA(50)
    prev_bull = DailyBar(base_dt + timedelta(days=128), 106.0, 107.6, 105.7, 107.3, 1000.0)
    # Current bearish engulfing candle closing strictly below prev.open and prev.low on >=1.00x vol
    eng_bear = DailyBar(base_dt + timedelta(days=129), 107.2, 107.4, 104.8, 105.1, 1100.0)
    sample = [*bars, prev_bull, eng_bear]

    cand = detect_swing_ben_prevl_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ben_prevl_s50_crypto_short"
    assert cand.direction == "short"
    assert "swing_ben_prevl_s50_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ben_prevl_s50_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_ben_prevl_s50_crypto_short" in SWING_SIGNAL_LABELS_RU

    # Trailing 120-bar parity
    cand_120 = detect_swing_ben_prevl_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict crypto-perp _SPBDMFUT scoping (excludes TQBR, SPBFUT, and OKX US equity perps)
    assert detect_swing_ben_prevl_s50_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ben_prevl_s50_crypto_short("GDH7", "GDH7_SPBFUT", sample) is None
    assert detect_swing_ben_prevl_s50_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Preceding bearish candle blocks trigger
    prev_bear = DailyBar(prev_bull.ts, 107.3, 107.6, 105.7, 106.0, 1000.0)
    assert (
        detect_swing_ben_prevl_s50_crypto_short(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, prev_bear, eng_bear]
        )
        is None
    )

    # Close not strictly below prev.low blocks trigger
    shallow_bear = DailyBar(eng_bear.ts, 107.2, 107.4, 105.2, 105.8, 1100.0)
    assert (
        detect_swing_ben_prevl_s50_crypto_short(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, prev_bull, shallow_bear]
        )
        is None
    )

    # Low volume (<1.00x avg20) or short history block trigger
    low_vol = DailyBar(eng_bear.ts, eng_bear.open, eng_bear.high, eng_bear.low, eng_bear.close, 900.0)
    assert (
        detect_swing_ben_prevl_s50_crypto_short(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, prev_bull, low_vol]
        )
        is None
    )
    assert detect_swing_ben_prevl_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None

    # Above SMA(50) blocks trigger
    up_bars = [
        DailyBar(base_dt + timedelta(days=j), 100.0 + j * 0.2, 101.0 + j * 0.2, 99.5 + j * 0.2, 100.5 + j * 0.2, 1000.0)
        for j in range(128)
    ]
    up_prev = DailyBar(base_dt + timedelta(days=128), 126.0, 127.5, 125.8, 127.2, 1000.0)
    up_eng = DailyBar(base_dt + timedelta(days=129), 127.1, 127.3, 124.9, 125.1, 1200.0)
    assert (
        detect_swing_ben_prevl_s50_crypto_short(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*up_bars, up_prev, up_eng]
        )
        is None
    )


def test_spring5_hv13_fade_crypto_short_triggers_guards_and_parity() -> None:
    base_dt = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    bars = [
        DailyBar(base_dt + timedelta(days=j), 100.0, 102.0, 99.0, 100.2, 1000.0)
        for j in range(129)
    ]
    # Sweeps 5d low (99.0 -> 97.5), reclaims 5d min close (100.2 -> 101.6), > prev.close, cp>=0.65, vol>=1.30x
    spring_bar = DailyBar(base_dt + timedelta(days=129), 98.8, 102.0, 97.5, 101.6, 1400.0)
    sample = [*bars, spring_bar]

    cand = detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_spring5_hv13_fade_crypto_short"
    assert cand.direction == "short"
    assert "swing_spring5_hv13_fade_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_spring5_hv13_fade_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_spring5_hv13_fade_crypto_short" in SWING_SIGNAL_LABELS_RU

    # Trailing 120-bar parity
    cand_120 = detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict crypto-perp _SPBDMFUT scoping
    assert detect_swing_spring5_hv13_fade_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_spring5_hv13_fade_crypto_short("GDH7", "GDH7_SPBFUT", sample) is None
    assert detect_swing_spring5_hv13_fade_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # No sweep of 5d low blocks trigger
    no_sweep = DailyBar(spring_bar.ts, 99.5, 102.0, 99.1, 101.6, 1400.0)
    assert detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, no_sweep]) is None

    # Close not above 5d min close blocks trigger
    no_reclaim = DailyBar(spring_bar.ts, 98.8, 101.0, 97.5, 100.0, 1400.0)
    assert detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, no_reclaim]) is None

    # Low volume (<1.30x avg20), weak close_pos (<0.65), and short history block trigger
    low_vol = DailyBar(spring_bar.ts, 98.8, 102.0, 97.5, 101.6, 1250.0)
    assert detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, low_vol]) is None
    weak_cp = DailyBar(spring_bar.ts, 98.8, 106.0, 97.5, 101.6, 1400.0)
    assert detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, weak_cp]) is None
    assert detect_swing_spring5_hv13_fade_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-15:]) is None


def test_sma20_kiss_hv10_crypto_short_triggers_guards_and_parity() -> None:
    base_dt = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    # Bearish drift so SMA(20) < SMA(50); bars stay well below SMA(20) right before signal bar
    bars = [
        DailyBar(
            base_dt + timedelta(days=j),
            150.0 - j * 0.25,
            150.5 - j * 0.25,
            149.0 - j * 0.25,
            149.5 - j * 0.25,
            1000.0,
        )
        for j in range(126)
    ]
    # Push last 3 prior bars well below SMA(20) (~120.5) so prev.high < sma20_prev
    dip_bars = [
        DailyBar(base_dt + timedelta(days=126 + k), 114.0, 114.8, 113.0, 113.5, 1000.0)
        for k in range(3)
    ]
    hist = [*bars, *dip_bars]
    sma20_now = (sum(b.close for b in hist[-19:]) + 120.2) / 20.0
    kiss_bar = DailyBar(
        base_dt + timedelta(days=129),
        114.0,
        max(120.8, sma20_now + 0.5),
        113.8,
        120.2,
        1050.0,
    )
    sample = [*hist, kiss_bar]

    cand = detect_swing_sma20_kiss_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_sma20_kiss_hv10_crypto_short"
    assert cand.direction == "short"
    assert "swing_sma20_kiss_hv10_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_sma20_kiss_hv10_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_sma20_kiss_hv10_crypto_short" in SWING_SIGNAL_LABELS_RU

    # Trailing 120-bar parity
    cand_120 = detect_swing_sma20_kiss_hv10_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict crypto-perp _SPBDMFUT scoping
    assert detect_swing_sma20_kiss_hv10_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_sma20_kiss_hv10_crypto_short("GDH7", "GDH7_SPBFUT", sample) is None
    assert detect_swing_sma20_kiss_hv10_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume, weak close_pos, red candle, no touch, and short history block trigger
    low_vol = DailyBar(kiss_bar.ts, kiss_bar.open, kiss_bar.high, kiss_bar.low, kiss_bar.close, 950.0)
    assert detect_swing_sma20_kiss_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*hist, low_vol]) is None
    weak_cp = DailyBar(kiss_bar.ts, kiss_bar.open, kiss_bar.high + 10.0, kiss_bar.low, kiss_bar.close, 1100.0)
    assert detect_swing_sma20_kiss_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*hist, weak_cp]) is None
    no_touch = DailyBar(kiss_bar.ts, 113.0, 115.0, 112.8, 114.8, 1100.0)
    assert detect_swing_sma20_kiss_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*hist, no_touch]) is None
    assert detect_swing_sma20_kiss_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None

    # Bullish regime (SMA20 >= SMA50) blocks trigger
    up_bars = [
        DailyBar(base_dt + timedelta(days=j), 100.0 + j * 0.25, 100.8 + j * 0.25, 99.5 + j * 0.25, 100.2 + j * 0.25, 1000.0)
        for j in range(126)
    ]
    up_dip = [
        DailyBar(base_dt + timedelta(days=126 + k), 125.0, 125.5, 124.0, 124.5, 1000.0)
        for k in range(3)
    ]
    up_kiss = DailyBar(base_dt + timedelta(days=129), 124.5, 132.0, 124.0, 131.5, 1200.0)
    assert detect_swing_sma20_kiss_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*up_bars, *up_dip, up_kiss]) is None


def test_sw10_6_hv12_s50_crypto_short_triggers_guards_and_parity() -> None:
    base_dt = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    bars = [
        DailyBar(
            base_dt + timedelta(days=j),
            140.0 - j * 0.2,
            141.0 - j * 0.2,
            139.0 - j * 0.2,
            139.5 - j * 0.2,
            1000.0,
        )
        for j in range(128)
    ]
    # Sweep prior 10-day low inside the 6-bar window (penultimate bar), then HV green bounce below SMA(50)
    prior10_lo = min(b.low for b in bars[-15:-5])
    sweep_bar = DailyBar(
        base_dt + timedelta(days=128),
        prior10_lo + 0.5,
        prior10_lo + 1.0,
        prior10_lo - 1.5,
        prior10_lo - 0.5,
        1000.0,
    )
    bounce_bar = DailyBar(
        base_dt + timedelta(days=129),
        prior10_lo - 0.4,
        prior10_lo + 1.8,
        prior10_lo - 0.6,
        prior10_lo + 1.4,
        1300.0,
    )
    sample = [*bars, sweep_bar, bounce_bar]

    cand = detect_swing_sw10_6_hv12_s50_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_sw10_6_hv12_s50_crypto_short"
    assert cand.direction == "short"
    assert "swing_sw10_6_hv12_s50_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_sw10_6_hv12_s50_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_sw10_6_hv12_s50_crypto_short" in SWING_SIGNAL_LABELS_RU

    # Trailing 120-bar parity
    cand_120 = detect_swing_sw10_6_hv12_s50_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict crypto-perp _SPBDMFUT scoping
    assert detect_swing_sw10_6_hv12_s50_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_sw10_6_hv12_s50_crypto_short("GDH7", "GDH7_SPBFUT", sample) is None
    assert detect_swing_sw10_6_hv12_s50_crypto_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", sample) is None

    # No sweep (all 6 recent lows strictly above prior 10-day low) blocks trigger
    elevated_tail = [
        DailyBar(b.ts, prior10_lo + 1.0, prior10_lo + 2.0, prior10_lo + 0.5, prior10_lo + 1.2, 1000.0)
        for b in bars[-4:]
    ]
    no_sw1 = DailyBar(sweep_bar.ts, prior10_lo + 1.0, prior10_lo + 2.0, prior10_lo + 0.5, prior10_lo + 1.2, 1000.0)
    no_sw2 = DailyBar(bounce_bar.ts, prior10_lo + 1.0, prior10_lo + 2.8, prior10_lo + 0.8, prior10_lo + 2.4, 1300.0)
    assert (
        detect_swing_sw10_6_hv12_s50_crypto_short(
            "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars[:-4], *elevated_tail, no_sw1, no_sw2]
        )
        is None
    )

    # Low volume (<1.20x avg20), weak close_pos (<0.60), and short history block trigger
    low_vol = DailyBar(bounce_bar.ts, bounce_bar.open, bounce_bar.high, bounce_bar.low, bounce_bar.close, 1150.0)
    assert detect_swing_sw10_6_hv12_s50_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, sweep_bar, low_vol]) is None
    weak_cp = DailyBar(bounce_bar.ts, bounce_bar.open, bounce_bar.high + 5.0, bounce_bar.low, bounce_bar.close, 1300.0)
    assert detect_swing_sw10_6_hv12_s50_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, sweep_bar, weak_cp]) is None
    assert detect_swing_sw10_6_hv12_s50_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_fib618_30_hv10_crypto_short_triggers_guards_and_parity() -> None:
    base_dt = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    bars: list[DailyBar] = [
        DailyBar(base_dt + timedelta(days=j), 140.0, 141.0, 139.0, 140.0, 1000.0)
        for j in range(100)
    ]
    # 29-bar down-leg ending well below 61.8% Fib so SMA(20) < SMA(50) and prev.high < lvl
    # seg = wb[-31:-1] (indices 99..128): high=145 at idx 105, low=105 at idx 124 -> lvl = 105 + 0.618*40 = 129.72
    for j in range(100, 129):
        if j == 105:
            o, h, lo, c = 135.0, 145.0, 134.0, 136.0
        elif j == 124:
            o, h, lo, c = 112.0, 113.0, 105.0, 108.0
        elif j < 124:
            cl = 135.0 - (j - 105) * 1.3
            o, h, lo, c = cl + 0.5, cl + 1.5, cl - 1.5, cl
        else:
            cl = 110.0 + (j - 124) * 1.2
            o, h, lo, c = cl - 0.5, cl + 1.0, cl - 1.0, cl
        bars.append(DailyBar(base_dt + timedelta(days=j), o, h, lo, c, 1000.0))
    # First kiss from below of lvl (~129.72) with green close, cp>=0.60, vol>=1.00x
    kiss_bar = DailyBar(base_dt + timedelta(days=129), 115.0, 132.0, 114.5, 130.5, 1050.0)
    sample = [*bars, kiss_bar]

    cand = detect_swing_fib618_30_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_fib618_30_hv10_crypto_short"
    assert cand.direction == "short"
    assert "swing_fib618_30_hv10_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_fib618_30_hv10_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_fib618_30_hv10_crypto_short" in SWING_SIGNAL_LABELS_RU

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_fib618_30_hv10_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict crypto-perp _SPBDMFUT scoping
    assert detect_swing_fib618_30_hv10_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_fib618_30_hv10_crypto_short("GDH7", "GDH7_SPBFUT", sample) is None
    assert detect_swing_fib618_30_hv10_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None

    # Low volume, weak close_pos, red candle, no kiss, and short history block trigger
    low_vol = DailyBar(kiss_bar.ts, kiss_bar.open, kiss_bar.high, kiss_bar.low, kiss_bar.close, 900.0)
    assert detect_swing_fib618_30_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, low_vol]) is None
    weak_cp = DailyBar(kiss_bar.ts, kiss_bar.open, 145.0, kiss_bar.low, kiss_bar.close, 1100.0)
    assert detect_swing_fib618_30_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, weak_cp]) is None
    red_bar = DailyBar(kiss_bar.ts, 131.5, 132.0, 114.5, 130.5, 1100.0)
    assert detect_swing_fib618_30_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, red_bar]) is None
    no_kiss = DailyBar(kiss_bar.ts, 115.0, 125.0, 114.5, 124.0, 1100.0)
    assert detect_swing_fib618_30_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, no_kiss]) is None
    assert detect_swing_fib618_30_hv10_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_bear_wick20_hv10_short_triggers_guards_weekends_and_parity() -> None:
    d = datetime(2026, 5, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars = [
        DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0)
        for j in range(129)
    ]
    # Sweeps 20d low (98.0 -> 94.0), closes back above 98.0, red candle (open=100, close=98.6), lw=(98.6-94)/6.5=70.8% >= 50%
    wick_bar = DailyBar(wd_dates[129], 100.0, 100.5, 94.0, 98.6, 1100.0)
    sample = [*bars, wick_bar]

    cand = detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_bear_wick20_hv10_short"
    assert cand.direction == "short"
    assert "swing_bear_wick20_hv10_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_bear_wick20_hv10_short" in SWING_SIGNAL_TYPES
    assert "swing_bear_wick20_hv10_short" in SWING_SIGNAL_LABELS_RU

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict _SPBFUT scoping
    assert detect_swing_bear_wick20_hv10_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_bear_wick20_hv10_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None

    # Weekend trigger blocked
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    wknd = [*bars, DailyBar(sat, wick_bar.open, wick_bar.high, wick_bar.low, wick_bar.close, wick_bar.volume)]
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", wknd) is None

    # Green candle, short lower wick, no sweep, no reclaim, low volume, short history block trigger
    green_bar = DailyBar(wick_bar.ts, 98.6, 100.5, 94.0, 100.0, 1100.0)
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", [*bars, green_bar]) is None
    short_wick = DailyBar(wick_bar.ts, 104.0, 105.0, 97.0, 98.6, 1100.0)
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", [*bars, short_wick]) is None
    no_sweep = DailyBar(wick_bar.ts, 100.0, 100.5, 98.1, 98.6, 1100.0)
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", [*bars, no_sweep]) is None
    no_reclaim = DailyBar(wick_bar.ts, 98.0, 98.5, 94.0, 97.5, 1100.0)
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", [*bars, no_reclaim]) is None
    low_vol = DailyBar(wick_bar.ts, wick_bar.open, wick_bar.high, wick_bar.low, wick_bar.close, 950.0)
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", [*bars, low_vol]) is None
    assert detect_swing_bear_wick20_hv10_short("BRH7", "BRH7_SPBFUT", sample[-40:]) is None


def test_spear40_coiled2_s50_long_triggers_guards_weekends_and_parity() -> None:
    d = datetime(2026, 4, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    # Smooth rising weekday trend puts Spearman rho(40) ~ +1.0 and last.close > SMA(50)
    for j in range(127):
        px = 100.0 + j * 0.4
        bars.append(DailyBar(wd_dates[j], px - 0.1, px + 0.8, px - 0.8, px, 1000.0))
    px_m = 100.0 + 127 * 0.4
    mother = DailyBar(wd_dates[127], px_m - 0.5, px_m + 3.0, px_m - 2.0, px_m + 1.0, 1000.0)
    inside = DailyBar(wd_dates[128], px_m + 0.2, px_m + 2.2, px_m - 1.2, px_m + 0.6, 900.0)
    brk = DailyBar(wd_dates[129], px_m + 1.0, px_m + 4.5, px_m + 0.8, px_m + 4.2, 850.0)
    sample = [*bars, mother, inside, brk]

    cand = detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_spear40_coiled2_s50_long"
    assert cand.direction == "long"
    assert "swing_spear40_coiled2_s50_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_spear40_coiled2_s50_long" in SWING_SIGNAL_TYPES
    assert "swing_spear40_coiled2_s50_long" in SWING_SIGNAL_LABELS_RU

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict _SPBFUT scoping
    assert detect_swing_spear40_coiled2_s50_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_spear40_coiled2_s50_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None

    # Weekend trigger blocked
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    wknd = [*bars, mother, inside, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", wknd) is None

    # Non-inside bar, failure to break mother.high, weak cp, low volume, short history block trigger
    not_inside = DailyBar(inside.ts, px_m, px_m + 3.5, px_m - 1.0, px_m + 0.6, 900.0)
    assert detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", [*bars, mother, not_inside, brk]) is None
    no_brk = DailyBar(brk.ts, px_m + 1.0, px_m + 3.2, px_m + 0.8, px_m + 2.8, 900.0)
    assert detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", [*bars, mother, inside, no_brk]) is None
    weak_cp = DailyBar(brk.ts, px_m + 1.0, px_m + 12.0, px_m + 0.8, px_m + 4.2, 900.0)
    assert detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", [*bars, mother, inside, weak_cp]) is None
    low_vol = DailyBar(brk.ts, brk.open, brk.high, brk.low, brk.close, 750.0)
    assert detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", [*bars, mother, inside, low_vol]) is None
    assert detect_swing_spear40_coiled2_s50_long("MXH7", "MXH7_SPBFUT", sample[-40:]) is None


def test_oi_jnz_coiled2_s50_long_triggers_guards_causality_and_parity() -> None:
    d = datetime(2026, 4, 1, 0, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    while len(wd_dates) < 130:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)

    bars: list[DailyBar] = []
    for j in range(127):
        px = 100.0 + j * 0.2
        bars.append(DailyBar(wd_dates[j], px - 0.1, px + 0.8, px - 0.8, px, 1000.0))
    px_m = 100.0 + 127 * 0.2
    mother = DailyBar(wd_dates[127], px_m - 0.5, px_m + 3.0, px_m - 2.0, px_m + 1.0, 1000.0)
    inside = DailyBar(wd_dates[128], px_m + 0.2, px_m + 2.2, px_m - 1.2, px_m + 0.6, 900.0)
    brk = DailyBar(wd_dates[129], px_m + 1.0, px_m + 4.5, px_m + 0.8, px_m + 4.2, 950.0)
    sample = [*bars, mother, inside, brk]

    # Build strictly causal t-1 FUTOI history (60 prior weekdays alternating around 0,
    # jumping sharply to +5000 on t-1 -> Z60 >> +1.0)
    pos_hist: list[tuple[str, int, float, int]] = []
    for j in range(129):
        jn = 5000 if j == 128 else (100 if j % 2 == 0 else -100)
        pos_hist.append((wd_dates[j].strftime("%Y-%m-%d"), 100_000, 52.0, jn))
    # Same-day extreme row (must be ignored by strictly causal t-1 lookup)
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 52.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 52.0, 50_000),
    ]

    cand = detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_coiled2_s50_long"
    assert cand.direction == "long"
    assert any("FUTOI" in r for r in cand.confluence_reasons_ru)
    assert "swing_oi_jnz_coiled2_s50_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_jnz_coiled2_s50_long" in SWING_SIGNAL_TYPES
    assert "swing_oi_jnz_coiled2_s50_long" in SWING_SIGNAL_LABELS_RU

    # Exact 120-bar trailing slice parity
    cand_120 = detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict causality: same-day t spike must NOT trigger
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None

    # OI jump guard (total_oi ratio > 2.5x) must block trigger
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 52.0, 5000)]
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None

    # Low/negative Z-score blocks trigger
    low_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 52.0, -5000)]
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample, low_z_hist) is None

    # Strict _SPBFUT scoping and weekend guard
    assert detect_swing_oi_jnz_coiled2_s50_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jnz_coiled2_s50_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    wknd = [*bars, mother, inside, DailyBar(sat, brk.open, brk.high, brk.low, brk.close, brk.volume)]
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", wknd, pos_hist) is None

    # Non-inside bar, failure to break mother.high, weak cp, close <= SMA(50), empty/short history
    not_inside = DailyBar(inside.ts, px_m, px_m + 3.5, px_m - 1.0, px_m + 0.6, 900.0)
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", [*bars, mother, not_inside, brk], pos_hist) is None
    no_brk = DailyBar(brk.ts, px_m + 1.0, px_m + 3.2, px_m + 0.8, px_m + 2.8, 900.0)
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", [*bars, mother, inside, no_brk], pos_hist) is None
    weak_cp = DailyBar(brk.ts, px_m + 1.0, px_m + 12.0, px_m + 0.8, px_m + 4.2, 900.0)
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", [*bars, mother, inside, weak_cp], pos_hist) is None
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample, ()) is None
    assert detect_swing_oi_jnz_coiled2_s50_long("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_rlz10_bwick10_short_triggers_guards_causality_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 99.0, 100.5, 1000.0) for j in range(129)]
    # 10d low is 99.0; sweep below 99.0 to 94.0, close at 99.6 < open 100.0, lower wick = 5.6 / 6.2 = 90.3% >= 45%
    sig = DailyBar(wd_dates[129], 100.0, 100.2, 94.0, 99.6, 950.0)
    sample = [*bars, sig]

    # Strictly causal t-1 retail_long_pct history jumping from ~50% to 75% on t-1 -> Z60 >> +1.0
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 100_000, 75.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0), 0)
        for j in range(129)
    ]
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 90.0, 0),
    ]

    cand = detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_rlz10_bwick10_short"
    assert cand.direction == "short"
    assert any("FUTOI" in r for r in cand.confluence_reasons_ru)
    assert "swing_oi_rlz10_bwick10_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_rlz10_bwick10_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_rlz10_bwick10_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_rlz10_bwick10_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Causality, OI jump guard, low Z-score
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 75.0, 0)]
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None
    low_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 30.0, 0)]
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, low_z_hist) is None

    # Scoping & weekend guards
    assert detect_swing_oi_rlz10_bwick10_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_rlz10_bwick10_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 100.0, 100.2, 94.0, 99.6, 950.0)], pos_hist) is None

    # Candle structure guards: no sweep, no reclaim, green candle, short lower wick, short history
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sig.ts, 100.0, 100.2, 99.1, 99.6, 950.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sig.ts, 100.0, 100.2, 94.0, 98.5, 950.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sig.ts, 99.3, 100.2, 94.0, 99.6, 950.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sig.ts, 105.0, 105.2, 98.0, 99.6, 950.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, ()) is None
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_pb2_hv10_s50_crypto_short_triggers_guards_and_parity() -> None:
    start = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(127):
        px = 100.0 + j * 0.25
        bars.append(DailyBar(start + timedelta(days=j), px - 0.1, px + 0.8, px - 0.8, px, 1000.0))
    px_b = 100.0 + 127 * 0.25
    red1 = DailyBar(start + timedelta(days=127), px_b + 0.5, px_b + 0.7, px_b - 1.2, px_b - 0.8, 950.0)
    red2 = DailyBar(start + timedelta(days=128), px_b - 0.7, px_b - 0.2, px_b - 2.0, px_b - 1.5, 950.0)
    sig = DailyBar(start + timedelta(days=129), px_b - 1.4, px_b + 1.0, px_b - 1.5, px_b + 0.8, 1050.0)
    sample = [*bars, red1, red2, sig]

    cand = detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_pb2_hv10_s50_crypto_short"
    assert cand.direction == "short"
    assert any("2 красных" in r for r in cand.confluence_reasons_ru)
    assert "swing_pb2_hv10_s50_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_pb2_hv10_s50_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_pb2_hv10_s50_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_pb2_hv10_s50_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Crypto-only scoping (non-crypto SPBDMFUT, TQBR, SPBFUT rejected)
    assert detect_swing_pb2_hv10_s50_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_pb2_hv10_s50_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_pb2_hv10_s50_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None

    # Structure & volume guards: green prev2, no break above prev1.high, weak cp, low vol, below SMA50, short history
    grn_prev2 = DailyBar(red1.ts, px_b - 1.0, px_b + 0.5, px_b - 1.2, px_b + 0.1, 950.0)
    assert detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, grn_prev2, red2, sig]) is None
    no_brk = DailyBar(sig.ts, px_b - 1.4, px_b + 0.2, px_b - 1.5, px_b - 0.3, 1050.0)
    assert detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, red1, red2, no_brk]) is None
    weak_cp = DailyBar(sig.ts, px_b - 1.4, px_b + 5.0, px_b - 1.5, px_b + 0.2, 1050.0)
    assert detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, red1, red2, weak_cp]) is None
    low_vol = DailyBar(sig.ts, sig.open, sig.high, sig.low, sig.close, 900.0)
    assert detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, red1, red2, low_vol]) is None
    down_bars = [DailyBar(start + timedelta(days=j), 200.0 - j * 0.25, 200.8 - j * 0.25, 199.2 - j * 0.25, 200.0 - j * 0.25, 1000.0) for j in range(127)]
    assert detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*down_bars, red1, red2, sig]) is None
    assert detect_swing_pb2_hv10_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_oi_jlsz_m10_bwick10_short_triggers_guards_causality_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 99.0, 100.5, 1000.0) for j in range(129)]
    sig = DailyBar(wd_dates[129], 100.0, 100.2, 94.0, 99.6, 950.0)
    sample = [*bars, sig]

    # Strictly causal t-1 6-tuple history: jur_long_share oscillates ~0.50 then drops sharply to 0.20 on t-1
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000,
            50.0,
            0,
            200 if j == 128 else (510 if j % 2 == 0 else 490),
            800 if j == 128 else (490 if j % 2 == 0 else 510),
        )
        for j in range(129)
    ]
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 500, 500),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 100, 900),
    ]
    four_tuple_hist = [(r[0], r[1], r[2], r[3]) for r in pos_hist]

    cand = detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jlsz_m10_bwick10_short"
    assert cand.direction == "short"
    assert any("FUTOI" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_oi_jlsz_m10_bwick10_short in SWING_LAB_POSITIONING_DETECTORS

    # Backwards compatibility: existing 4-tuple detector works seamlessly on 6-tuple history!
    pos_hist_rl = [
        (wd_dates[j].strftime("%Y-%m-%d"), 100_000, 75.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0), 0, 500, 500)
        for j in range(129)
    ]
    assert detect_swing_oi_rlz10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, pos_hist_rl) is not None

    # tail120 parity
    cand_120 = detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Causality, 4-tuple graceful None, OI jump guard, high Z-score
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, four_tuple_hist) is None
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, 0, 200, 800)]
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None
    high_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 800, 200)]
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample, high_z_hist) is None

    # Scoping, weekend, and candle guards
    assert detect_swing_oi_jlsz_m10_bwick10_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jlsz_m10_bwick10_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 100.0, 100.2, 94.0, 99.6, 950.0)], pos_hist) is None
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sig.ts, 99.3, 100.2, 94.0, 99.6, 950.0)], pos_hist) is None
    assert detect_swing_oi_jlsz_m10_bwick10_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_tax_bwick20_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 1, 5, 0, 0, tzinfo=UTC))
    # Find a weekday index with day-of-month in 18..28 near end of sequence
    tax_idx = next(j for j in range(129, 99, -1) if 18 <= wd_dates[j].day <= 28)
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 99.0, 100.5, 1000.0) for j in range(tax_idx)]
    sig = DailyBar(wd_dates[tax_idx], 100.0, 100.2, 94.0, 99.6, 950.0)
    sample = [*bars, sig]

    cand = detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_tax_bwick20_short"
    assert cand.direction == "short"
    assert any("Налоговый период" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_tax_bwick20_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Outside tax window (day 1..17 or 29..31) rejected
    non_tax_idx = next(j for j in range(129, 99, -1) if wd_dates[j].day < 18 or wd_dates[j].day > 28)
    nt_bars = [DailyBar(wd_dates[j], 100.0, 102.0, 99.0, 100.5, 1000.0) for j in range(non_tax_idx)]
    nt_sig = DailyBar(wd_dates[non_tax_idx], 100.0, 100.2, 94.0, 99.6, 950.0)
    assert detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", [*nt_bars, nt_sig]) is None

    # Scoping, weekend, and candle guards
    assert detect_swing_tax_bwick20_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_tax_bwick20_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat_tax = datetime(2026, 6, 20, 0, 0, tzinfo=UTC)
    assert sat_tax.weekday() == 5 and 18 <= sat_tax.day <= 28
    assert detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat_tax, 100.0, 100.2, 94.0, 99.6, 950.0)]) is None
    assert detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 100.0, 100.2, 99.1, 99.6, 950.0)]) is None
    assert detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 99.3, 100.2, 94.0, 99.6, 950.0)]) is None
    assert detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 105.0, 105.2, 98.0, 99.6, 950.0)]) is None
    assert detect_swing_tax_bwick20_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_g2_uwick40_vr08_s50_crypto_short_triggers_guards_and_parity() -> None:
    start = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    bars = [
        DailyBar(start + timedelta(days=j), 200.0 - j * 0.25, 200.8 - j * 0.25, 199.2 - j * 0.25, 200.0 - j * 0.25, 1000.0)
        for j in range(127)
    ]
    px_b = 200.0 - 127 * 0.25
    grn1 = DailyBar(start + timedelta(days=127), px_b - 0.5, px_b + 0.8, px_b - 0.6, px_b + 0.6, 900.0)
    grn2 = DailyBar(start + timedelta(days=128), px_b + 0.5, px_b + 1.5, px_b + 0.4, px_b + 1.2, 900.0)
    # Pushes above prev1.high (px_b + 1.5) to px_b + 3.5; upper wick = 2.5 / 3.0 = 83% >= 40%; vol 0.90x >= 0.80x
    sig = DailyBar(start + timedelta(days=129), px_b + 0.8, px_b + 3.5, px_b + 0.5, px_b + 1.0, 900.0)
    sample = [*bars, grn1, grn2, sig]

    cand = detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_g2_uwick40_vr08_s50_crypto_short"
    assert cand.direction == "short"
    assert any("2 зелёных" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Crypto-only scoping
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None

    # Structure, wick, vol, and SMA50 guards
    red_prev2 = DailyBar(grn1.ts, px_b + 0.6, px_b + 0.8, px_b - 0.6, px_b - 0.2, 900.0)
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, red_prev2, grn2, sig]) is None
    no_hi = DailyBar(sig.ts, px_b + 0.8, px_b + 1.4, px_b + 0.5, px_b + 0.6, 900.0)
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, grn1, grn2, no_hi]) is None
    short_uw = DailyBar(sig.ts, px_b + 0.8, px_b + 3.5, px_b + 0.5, px_b + 3.2, 900.0)
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, grn1, grn2, short_uw]) is None
    low_vol = DailyBar(sig.ts, sig.open, sig.high, sig.low, sig.close, 700.0)
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, grn1, grn2, low_vol]) is None
    up_bars = [DailyBar(start + timedelta(days=j), 100.0 + j * 0.25, 100.8 + j * 0.25, 99.2 + j * 0.25, 100.0 + j * 0.25, 1000.0) for j in range(127)]
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*up_bars, grn1, grn2, sig]) is None
    assert detect_swing_g2_uwick40_vr08_s50_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-40:]) is None


def test_oi_jlsz_m10_nr7dn_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    # Wide range bars (range=4.0), then narrow NR7 red breakdown bar (range=1.5 < 4.0) closing below prev.low (98.0)
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.5, 1000.0) for j in range(129)]
    sig = DailyBar(wd_dates[129], 98.5, 98.7, 97.2, 97.4, 800.0)
    sample = [*bars, sig]

    # Build causal 6-tuple history: alternating jl/js around 0.50, then sharp drop to 0.20 at t-1 (index 128)
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000,
            50.0,
            0,
            200 if j == 128 else (510 if j % 2 == 0 else 490),
            800 if j == 128 else (490 if j % 2 == 0 else 510),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jlsz_m10_nr7dn_short"
    assert cand.direction == "short"
    assert any("NR7" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_oi_jlsz_m10_nr7dn_short in SWING_LAB_POSITIONING_DETECTORS

    # tail120 parity
    cand_120 = detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Causality, 4-tuple graceful None, OI jump guard, high Z-score
    # Neutralize index 127 (500/500) so Python 3.11/3.12 IEEE-754 variance math never hits z=-1.0
    same_day_only = [
        *pos_hist[:-2],
        (wd_dates[127].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 500, 500),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 200, 800),
    ]
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    four_tuple_hist = [(r[0], r[1], r[2], r[3]) for r in pos_hist]
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample, four_tuple_hist) is None
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, 0, 200, 800)]
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None
    high_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 800, 200)]
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample, high_z_hist) is None

    # Scoping, weekend, NR7, red-close, and prev.low breakdown guards
    assert detect_swing_oi_jlsz_m10_nr7dn_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 98.5, 98.7, 97.2, 97.4, 800.0)], pos_hist) is None
    wide_sig = DailyBar(sig.ts, 102.0, 102.5, 97.0, 97.4, 800.0)
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", [*bars, wide_sig], pos_hist) is None
    green_sig = DailyBar(sig.ts, 97.2, 98.7, 97.2, 97.8, 800.0)
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", [*bars, green_sig], pos_hist) is None
    no_brk_sig = DailyBar(sig.ts, 99.2, 99.4, 98.1, 98.2, 800.0)
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", [*bars, no_brk_sig], pos_hist) is None
    assert detect_swing_oi_jlsz_m10_nr7dn_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_bwick20_grn_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 1, 5, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 99.0, 100.5, 1000.0) for j in range(129)]
    # Sweeps below base_lo (99.0) to 94.0, green close at 100.0 > open 99.5 > base_lo 99.0; lower wick = 5.5/6.2 = 88.7%
    sig = DailyBar(wd_dates[129], 99.5, 100.2, 94.0, 100.0, 950.0)
    sample = [*bars, sig]

    cand = detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_bwick20_grn_short"
    assert cand.direction == "short"
    assert any("зелёного молота" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_bwick20_grn_short in SWING_LAB_DETECTORS

    # tail120 parity
    cand_120 = detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Scoping, weekend, sweep, green-close, and lower-wick guards
    assert detect_swing_bwick20_grn_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_bwick20_grn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    assert detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 99.5, 100.2, 94.0, 100.0, 950.0)]) is None
    assert detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 99.5, 100.2, 99.1, 100.0, 950.0)]) is None
    assert detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 100.0, 100.2, 94.0, 99.6, 950.0)]) is None
    assert detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 94.2, 100.2, 94.0, 100.0, 950.0)]) is None
    assert detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_oi_jnz_m10_ib_red_s50_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    # Downtrend below SMA(50): closes step down from 120 to 99; mother bar wide (97.5..102), inside bar red (100.2..99.0)
    bars = [DailyBar(wd_dates[j], 120.0 - 0.16 * j, 121.0 - 0.16 * j, 119.0 - 0.16 * j, 119.8 - 0.16 * j, 1000.0) for j in range(128)]
    mother = DailyBar(wd_dates[128], 100.0, 102.0, 97.5, 100.5, 1000.0)
    inside_red = DailyBar(wd_dates[129], 100.2, 100.4, 98.8, 99.0, 900.0)
    sample = [*bars, mother, inside_red]
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 100_000, 50.0, -5000 if j == 128 else (100 if j % 2 == 0 else -100))
        for j in range(129)
    ]

    cand = detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_m10_ib_red_s50_short"
    assert cand.direction == "short"
    assert any("внутренний бар" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_oi_jnz_m10_ib_red_s50_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Causality (neutralize j=127), OI jump, positive jnz, scoping, weekend, non-inside, green, above-SMA50
    same_day_only = [
        *pos_hist[:-2],
        (wd_dates[127].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, -5000),
    ]
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, -5000)]
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None
    high_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 5000)]
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", sample, high_z_hist) is None
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", [*bars, mother, DailyBar(sat, 100.2, 100.4, 98.8, 99.0, 900.0)], pos_hist) is None
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", [*bars, mother, DailyBar(inside_red.ts, 100.2, 102.5, 98.8, 99.0, 900.0)], pos_hist) is None
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", [*bars, mother, DailyBar(inside_red.ts, 99.0, 100.4, 98.8, 100.2, 900.0)], pos_hist) is None
    above_s50 = [DailyBar(wd_dates[j], 90.0 + 0.1 * j, 91.0 + 0.1 * j, 89.0 + 0.1 * j, 90.2 + 0.1 * j, 1000.0) for j in range(128)]
    m_up = DailyBar(wd_dates[128], 105.0, 108.0, 103.0, 106.0, 1000.0)
    i_up = DailyBar(wd_dates[129], 106.0, 106.5, 104.5, 105.0, 900.0)
    assert detect_swing_oi_jnz_m10_ib_red_s50_short("BRF7", "BRF7_SPBFUT", [*above_s50, m_up, i_up], pos_hist) is None


def test_oi_jnz_m10_dc_pure_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(128)]
    prev_green = DailyBar(wd_dates[128], 99.0, 102.0, 98.5, 101.0, 1000.0)  # mid = 100.0
    dc_red = DailyBar(wd_dates[129], 101.2, 101.8, 99.2, 99.6, 1000.0)  # open >= 101.0, 99.0 < close < 100.0
    sample = [*bars, prev_green, dc_red]
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 100_000, 50.0, -5000 if j == 128 else (100 if j % 2 == 0 else -100))
        for j in range(129)
    ]

    cand = detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_m10_dc_pure_short"
    assert cand.direction == "short"
    assert any("Завеса" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_oi_jnz_m10_dc_pure_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Excludes bearish engulfing (close <= prev.open), no gap-up open, close >= mid, wrong prev color, scoping, weekend, high Z
    engulf = DailyBar(dc_red.ts, 101.2, 101.8, 98.0, 98.8, 1000.0)
    assert detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", [*bars, prev_green, engulf], pos_hist) is None
    no_gap = DailyBar(dc_red.ts, 100.8, 101.8, 99.2, 99.6, 1000.0)
    assert detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", [*bars, prev_green, no_gap], pos_hist) is None
    shallow = DailyBar(dc_red.ts, 101.2, 101.8, 99.8, 100.2, 1000.0)
    assert detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", [*bars, prev_green, shallow], pos_hist) is None
    prev_red = DailyBar(wd_dates[128], 101.0, 102.0, 98.5, 99.0, 1000.0)
    assert detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", [*bars, prev_red, dc_red], pos_hist) is None
    assert detect_swing_oi_jnz_m10_dc_pure_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", [*bars, prev_green, DailyBar(sat, 101.2, 101.8, 99.2, 99.6, 1000.0)], pos_hist) is None
    high_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 5000)]
    assert detect_swing_oi_jnz_m10_dc_pure_short("BRF7", "BRF7_SPBFUT", sample, high_z_hist) is None


def test_grn_lo20_cp60_nolw_hv08_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 1, 5, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 99.0, 100.5, 1000.0) for j in range(129)]
    # lw = (99.0 - 98.2) / 3.0 = 26.7% (< 45%), cp = (100.8 - 98.2) / 3.0 = 86.7% (>= 60%), vol = 900 (>= 800)
    sig = DailyBar(wd_dates[129], 99.0, 101.2, 98.2, 100.8, 900.0)
    sample = [*bars, sig]

    cand = detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_grn_lo20_cp60_nolw_hv08_short"
    assert cand.direction == "short"
    assert any("без молота" in r for r in cand.confluence_reasons_ru)
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Mutually exclusive with bwick20_grn_short (lw >= 45% returns None!)
    hammer = DailyBar(sig.ts, 99.5, 100.2, 94.0, 100.0, 950.0)
    assert detect_swing_bwick20_grn_short("SBER", "SBER_TQBR", [*bars, hammer]) is not None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", [*bars, hammer]) is None

    # Guards: scoping, weekend, no sweep, red, low cp, low vol, short history
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 7, 4, 0, 0, tzinfo=UTC)
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 99.0, 101.2, 98.2, 100.8, 900.0)]) is None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 99.5, 101.2, 99.1, 100.8, 900.0)]) is None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 100.8, 101.2, 98.2, 99.2, 900.0)]) is None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 98.8, 102.0, 98.2, 99.6, 900.0)]) is None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", [*bars, DailyBar(sig.ts, 99.0, 101.2, 98.2, 100.8, 700.0)]) is None
    assert detect_swing_grn_lo20_cp60_nolw_hv08_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_oi_jnz_m10_2red_grn_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(127)]
    red1 = DailyBar(wd_dates[127], 101.0, 101.5, 98.5, 99.0, 1000.0)
    red2 = DailyBar(wd_dates[128], 99.2, 99.8, 97.0, 97.6, 1000.0)
    bounce = DailyBar(wd_dates[129], 97.8, 100.0, 97.4, 99.2, 1000.0)  # cp = 1.8 / 2.6 = 69.2%
    sample = [*bars, red1, red2, bounce]
    # 4-tuple CH-compatible positioning history; t-1 is wd_dates[128]
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 100_000, 50.0, -5000 if j == 128 else (100 if j % 2 == 0 else -100))
        for j in range(129)
    ]

    cand = detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_m10_2red_grn_short"
    assert cand.direction == "short"
    assert any("FUTOI" in r for r in cand.confluence_reasons_ru)
    assert any("2 красных" in r for r in cand.confluence_reasons_ru)
    assert "swing_oi_jnz_m10_2red_grn_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_jnz_m10_2red_grn_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality: neutralize wd_dates[128], put extreme only on same day wd_dates[129]
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, -5000),
    ]
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # OI jump guard, Z > -1.0 guard, scoping, weekend, 1-red only, red trigger, low cp (< 0.50)
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, -5000)]
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None
    high_z_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 5000)]
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", sample, high_z_hist) is None
    assert detect_swing_oi_jnz_m10_2red_grn_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jnz_m10_2red_grn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, DailyBar(sat, 97.8, 100.0, 97.4, 99.2, 1000.0)], pos_hist) is None
    green1 = DailyBar(wd_dates[127], 99.0, 101.5, 98.5, 101.0, 1000.0)
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", [*bars, green1, red2, bounce], pos_hist) is None
    red_bounce = DailyBar(wd_dates[129], 99.2, 100.0, 97.4, 97.8, 1000.0)
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, red_bounce], pos_hist) is None
    weak_cp = DailyBar(wd_dates[129], 97.8, 101.0, 97.4, 98.8, 1000.0)  # cp = 1.4 / 3.6 = 38.9%
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, weak_cp], pos_hist) is None
    assert detect_swing_oi_jnz_m10_2red_grn_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_jlsz_m10_2red_doji_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(127)]
    red1 = DailyBar(wd_dates[127], 101.0, 101.5, 98.5, 99.0, 1000.0)
    red2 = DailyBar(wd_dates[128], 99.2, 99.8, 97.0, 97.6, 1000.0)
    doji = DailyBar(wd_dates[129], 97.7, 99.0, 97.0, 97.9, 1000.0)  # |0.2|/2.0 = 10%
    sample = [*bars, red1, red2, doji]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000,
            50.0,
            0,
            30_000 if j == 128 else (52_000 if j % 2 == 0 else 48_000),
            70_000 if j == 128 else (48_000 if j % 2 == 0 else 52_000),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jlsz_m10_2red_doji_short"
    assert cand.direction == "short"
    assert "swing_oi_jlsz_m10_2red_doji_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_jlsz_m10_2red_doji_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality, 4-tuple rejection, OI jump guard, Z > -1.0, scope, weekend, big body, 1-red only
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 50_000, 50_000),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 30_000, 70_000),
    ]
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    four_tuple = [(r[0], r[1], r[2], r[3]) for r in pos_hist]
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample, four_tuple) is None
    jump_hist = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, 0, 30_000, 70_000)]
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample, jump_hist) is None
    high_z = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 70_000, 30_000)]
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample, high_z) is None
    assert detect_swing_oi_jlsz_m10_2red_doji_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, DailyBar(sat, 97.7, 99.0, 97.0, 97.9, 1000.0)], pos_hist) is None
    big_body = DailyBar(wd_dates[129], 97.5, 99.0, 97.0, 98.8, 1000.0)  # 65% body
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, big_body], pos_hist) is None
    green1 = DailyBar(wd_dates[127], 99.0, 101.5, 98.5, 101.0, 1000.0)
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", [*bars, green1, red2, doji], pos_hist) is None
    assert detect_swing_oi_jlsz_m10_2red_doji_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_jlsz_m10_2red_ib_red_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(127)]
    red1 = DailyBar(wd_dates[127], 101.0, 101.5, 98.5, 99.0, 1000.0)
    red2 = DailyBar(wd_dates[128], 99.2, 100.2, 96.8, 97.4, 1000.0)
    ib_red = DailyBar(wd_dates[129], 99.0, 99.8, 97.2, 98.0, 1000.0)  # inside red2, close < open
    sample = [*bars, red1, red2, ib_red]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000,
            50.0,
            0,
            30_000 if j == 128 else (52_000 if j % 2 == 0 else 48_000),
            70_000 if j == 128 else (48_000 if j % 2 == 0 else 52_000),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_jlsz_m10_2red_ib_red_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jlsz_m10_2red_ib_red_short"
    assert cand.direction == "short"
    assert "swing_oi_jlsz_m10_2red_ib_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jlsz_m10_2red_ib_red_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 50_000, 50_000),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, 0, 30_000, 70_000),
    ]
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    ib_green = DailyBar(wd_dates[129], 98.0, 99.8, 97.2, 99.0, 1000.0)
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, ib_green], pos_hist) is None
    outside = DailyBar(wd_dates[129], 99.0, 100.8, 97.2, 98.0, 1000.0)
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short("BRF7", "BRF7_SPBFUT", [*bars, red1, red2, outside], pos_hist) is None
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    assert detect_swing_oi_jlsz_m10_2red_ib_red_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_djnz5_p10_doip_2grn_red_long_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(127)]
    green1 = DailyBar(wd_dates[127], 99.0, 101.5, 98.5, 101.0, 1000.0)
    green2 = DailyBar(wd_dates[128], 100.8, 103.0, 100.2, 102.5, 1000.0)
    red_pb = DailyBar(wd_dates[129], 102.4, 102.8, 100.8, 101.2, 1000.0)
    sample = [*bars, green1, green2, red_pb]
    # 4-tuple CH-compatible; steady alternating small changes, big 5d surge at t-1 = wd_dates[128]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            135_000 if j == 128 else 100_000 + (500 if j % 2 == 0 else -500),
            50.0,
            15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_djnz5_p10_doip_2grn_red_long"
    assert cand.direction == "long"
    assert "swing_oi_djnz5_p10_doip_2grn_red_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality: neutralize wd_dates[128], put surge only on wd_dates[129]
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 135_000, 50.0, 15_000),
    ]
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Missing OI expansion, missing jur-net surge, OI jump guard (>2.5x), scope, weekend, pattern guards
    no_oi_exp = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 99_500, 50.0, 15_000)]
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample, no_oi_exp) is None
    no_jn_surge = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 135_000, 50.0, 0)]
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample, no_jn_surge) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, 15_000)]
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", [*bars, green1, green2, DailyBar(sat, 102.4, 102.8, 100.8, 101.2, 1000.0)], pos_hist) is None
    green_end = DailyBar(wd_dates[129], 101.2, 102.8, 100.8, 102.4, 1000.0)
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", [*bars, green1, green2, green_end], pos_hist) is None
    red1 = DailyBar(wd_dates[127], 101.0, 101.5, 98.5, 99.0, 1000.0)
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", [*bars, red1, green2, red_pb], pos_hist) is None
    assert detect_swing_oi_djnz5_p10_doip_2grn_red_long("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_fsb_jn7_inside_doji_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(128)]
    mother = DailyBar(wd_dates[128], 100.0, 104.0, 97.0, 101.0, 1000.0)
    doji_in = DailyBar(wd_dates[129], 100.5, 103.0, 98.0, 100.8, 1000.0)
    sample = [*bars, mother, doji_in]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            135_000 if j == 128 else 100_000 + (500 if j % 2 == 0 else -500),
            50.0,
            -15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_fsb_jn7_inside_doji_short"
    assert cand.direction == "short"
    assert "swing_oi_fsb_jn7_inside_doji_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_fsb_jn7_inside_doji_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 135_000, 50.0, -15_000),
    ]
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: no OI expansion, wrong jn sign, OI jump >2.5x, non-SPBFUT, weekend, non-inside, wide body
    no_oi_exp = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 99_500, 50.0, -15_000)]
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample, no_oi_exp) is None
    wrong_jn = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 135_000, 50.0, 15_000)]
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample, wrong_jn) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, -15_000)]
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_fsb_jn7_inside_doji_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", [*bars, mother, DailyBar(sat, 100.5, 103.0, 98.0, 100.8, 1000.0)], pos_hist) is None
    not_inside = DailyBar(wd_dates[129], 100.5, 105.0, 98.0, 100.8, 1000.0)
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", [*bars, mother, not_inside], pos_hist) is None
    wide_body = DailyBar(wd_dates[129], 99.0, 103.0, 98.0, 102.5, 1000.0)
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", [*bars, mother, wide_body], pos_hist) is None
    assert detect_swing_oi_fsb_jn7_inside_doji_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_lliq_jn5_grn_brk_long_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(128)]
    prev_bar = DailyBar(wd_dates[128], 100.0, 102.0, 98.5, 100.5, 1000.0)
    brk_bar = DailyBar(wd_dates[129], 100.6, 103.5, 100.2, 103.0, 1000.0)
    sample = [*bars, prev_bar, brk_bar]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            65_000 if j == 128 else 100_000 + (500 if j % 2 == 0 else -500),
            50.0,
            -15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_lliq_jn5_grn_brk_long"
    assert cand.direction == "long"
    assert "swing_oi_lliq_jn5_grn_brk_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_lliq_jn5_grn_brk_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 65_000, 50.0, -15_000),
    ]
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: OI expanding instead of dropping, wrong jn sign, OI drop guard (<0.4x), scope, weekend, no break, low cp
    oi_up = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 135_000, 50.0, -15_000)]
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample, oi_up) is None
    wrong_jn = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 65_000, 50.0, 15_000)]
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample, wrong_jn) is None
    crash_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 30_000, 50.0, -15_000)]
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample, crash_oi) is None
    assert detect_swing_oi_lliq_jn5_grn_brk_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, DailyBar(sat, 100.6, 103.5, 100.2, 103.0, 1000.0)], pos_hist) is None
    no_brk = DailyBar(wd_dates[129], 100.6, 102.5, 100.2, 101.8, 1000.0)
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, no_brk], pos_hist) is None
    low_cp = DailyBar(wd_dates[129], 100.6, 106.0, 100.2, 102.5, 1000.0)
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, low_cp], pos_hist) is None
    assert detect_swing_oi_lliq_jn5_grn_brk_long("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_dspread7_coiled2_doji_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(127)]
    mother = DailyBar(wd_dates[127], 100.0, 105.0, 96.0, 101.0, 1000.0)
    inside = DailyBar(wd_dates[128], 100.5, 104.0, 97.5, 100.8, 1000.0)
    doji = DailyBar(wd_dates[129], 100.5, 103.0, 98.0, 100.9, 1000.0)
    sample = [*bars, mother, inside, doji]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            65.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            -15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_dspread7_coiled2_doji_short"
    assert cand.direction == "short"
    assert "swing_oi_dspread7_coiled2_doji_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_dspread7_coiled2_doji_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality (same-day spike must not leak)
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 75.0, -25_000),
    ]
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: wrong divergence sign, OI jump >2.5x, non-SPBFUT, weekend, prev not inside, wide body
    inv_spread = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 35.0, 15_000)]
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", sample, inv_spread) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, -15_000)]
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_dspread7_coiled2_doji_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_dspread7_coiled2_doji_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", [*bars, mother, inside, DailyBar(sat, 100.5, 103.0, 98.0, 100.9, 1000.0)], pos_hist) is None
    not_inside = DailyBar(wd_dates[128], 100.5, 107.0, 97.5, 100.8, 1000.0)
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", [*bars, mother, not_inside, doji], pos_hist) is None
    wide_body = DailyBar(wd_dates[129], 98.5, 103.0, 98.0, 102.5, 1000.0)
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", [*bars, mother, inside, wide_body], pos_hist) is None
    assert detect_swing_oi_dspread7_coiled2_doji_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_djnz7_inside_red_hi_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(128)]
    mother = DailyBar(wd_dates[128], 100.0, 105.0, 96.0, 101.0, 1000.0)
    red_in = DailyBar(wd_dates[129], 103.0, 104.0, 97.0, 101.5, 1000.0)
    sample = [*bars, mother, red_in]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            50.0,
            -15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_djnz7_inside_red_hi_short"
    assert cand.direction == "short"
    assert "swing_oi_djnz7_inside_red_hi_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_djnz7_inside_red_hi_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, -25_000),
    ]
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: wrong jn sign, OI jump >2.5x, non-SPBFUT, weekend, green, non-inside, low cp
    wrong_jn = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 15_000)]
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", sample, wrong_jn) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, -15_000)]
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_djnz7_inside_red_hi_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_djnz7_inside_red_hi_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", [*bars, mother, DailyBar(sat, 103.0, 104.0, 97.0, 101.5, 1000.0)], pos_hist) is None
    grn_in = DailyBar(wd_dates[129], 100.0, 104.0, 97.0, 102.5, 1000.0)
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", [*bars, mother, grn_in], pos_hist) is None
    not_inside = DailyBar(wd_dates[129], 103.0, 107.0, 97.0, 101.5, 1000.0)
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", [*bars, mother, not_inside], pos_hist) is None
    low_cp = DailyBar(wd_dates[129], 103.0, 104.0, 97.0, 98.0, 1000.0)
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", [*bars, mother, low_cp], pos_hist) is None
    assert detect_swing_oi_djnz7_inside_red_hi_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_gap_dn_hv15_grn_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(129)]
    # Gap down -2.5% (open 97.5 vs prev close 100.0), green close 99.0, vol 1.6x
    gap_bar = DailyBar(wd_dates[129], 97.5, 99.5, 97.0, 99.0, 1600.0)
    sample = [*bars, gap_bar]

    cand = detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_gap_dn_hv15_grn_short"
    assert cand.direction == "short"
    assert "swing_gap_dn_hv15_grn_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_gap_dn_hv15_grn_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Guards: small gap, red candle, low volume, non-TQBR, weekend, short history
    small_gap = DailyBar(wd_dates[129], 99.0, 100.5, 98.5, 100.0, 1600.0)
    assert detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", [*bars, small_gap]) is None
    red_gap = DailyBar(wd_dates[129], 97.5, 98.0, 96.0, 96.5, 1600.0)
    assert detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", [*bars, red_gap]) is None
    low_vol = DailyBar(wd_dates[129], 97.5, 99.5, 97.0, 99.0, 1200.0)
    assert detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", [*bars, low_vol]) is None
    assert detect_swing_gap_dn_hv15_grn_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_gap_dn_hv15_grn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 97.5, 99.5, 97.0, 99.0, 1600.0)]) is None
    assert detect_swing_gap_dn_hv15_grn_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_oi_lspread20_vsa_no_dem_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(128)]
    prev_bar = DailyBar(wd_dates[128], 100.0, 103.0, 97.0, 99.0, 1000.0)
    # VSA no-demand green bar: narrow range (<= prev range 6.0), low vol (<= 0.70x avg20 1000)
    nodem_bar = DailyBar(wd_dates[129], 99.0, 101.0, 98.5, 100.2, 600.0)
    sample = [*bars, prev_bar, nodem_bar]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            65.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            -15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_lspread20_vsa_no_dem_short"
    assert cand.direction == "short"
    assert "swing_oi_lspread20_vsa_no_dem_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_lspread20_vsa_no_dem_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 75.0, -25_000),
    ]
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: inverted spread, OI jump >2.5x, non-SPBFUT, weekend, red bar, wide range, high vol
    inv_spread = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 35.0, 15_000)]
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", sample, inv_spread) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, -15_000)]
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_lspread20_vsa_no_dem_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, DailyBar(sat, 99.0, 101.0, 98.5, 100.2, 600.0)], pos_hist) is None
    red_bar = DailyBar(wd_dates[129], 100.2, 101.0, 98.5, 99.0, 600.0)
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, red_bar], pos_hist) is None
    wide_bar = DailyBar(wd_dates[129], 99.0, 105.0, 97.0, 100.2, 600.0)
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, wide_bar], pos_hist) is None
    hi_vol = DailyBar(wd_dates[129], 99.0, 101.0, 98.5, 100.2, 900.0)
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, hi_vol], pos_hist) is None
    assert detect_swing_oi_lspread20_vsa_no_dem_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_dspread5_uwick10_red_long_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(129)]
    # Sweeps 10d high (102.0) with high=105.0, red close=101.0 < open=101.5, upper_wick=(105-101.5)/6=0.583 >= 0.45
    sweep_bar = DailyBar(wd_dates[129], 101.5, 105.0, 99.0, 101.0, 1000.0)
    sample = [*bars, sweep_bar]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            35.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_dspread5_uwick10_red_long"
    assert cand.direction == "long"
    assert "swing_oi_dspread5_uwick10_red_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_dspread5_uwick10_red_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 25.0, 25_000),
    ]
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: inverted divergence, OI jump >2.5x, non-SPBFUT, weekend, green, no sweep, close>=hi10, short upper wick
    inv_spread = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 65.0, -15_000)]
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", sample, inv_spread) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 35.0, 15_000)]
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_dspread5_uwick10_red_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_dspread5_uwick10_red_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 101.5, 105.0, 99.0, 101.0, 1000.0)], pos_hist) is None
    grn_bar = DailyBar(wd_dates[129], 100.5, 105.0, 99.0, 101.5, 1000.0)
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", [*bars, grn_bar], pos_hist) is None
    no_sweep = DailyBar(wd_dates[129], 100.5, 101.8, 99.0, 100.0, 1000.0)
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", [*bars, no_sweep], pos_hist) is None
    close_above = DailyBar(wd_dates[129], 103.5, 105.0, 99.0, 102.5, 1000.0)
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", [*bars, close_above], pos_hist) is None
    small_wick = DailyBar(wd_dates[129], 101.9, 103.0, 97.0, 98.0, 1000.0)
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", [*bars, small_wick], pos_hist) is None
    assert detect_swing_oi_dspread5_uwick10_red_long("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_rlz10_nr7_grn_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(129)]
    # Green NR7 bar: range=1.0 <= 4.0 of prior 6 bars
    nr7_bar = DailyBar(wd_dates[129], 99.5, 100.5, 99.5, 100.3, 1000.0)
    sample = [*bars, nr7_bar]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            65.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            300 if j % 2 == 0 else -300,
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_rlz10_nr7_grn_short"
    assert cand.direction == "short"
    assert "swing_oi_rlz10_nr7_grn_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_rlz10_nr7_grn_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 75.0, 0),
    ]
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: low retail_long_pct, OI jump >2.5x, non-SPBFUT, weekend, red bar, wide range, short history
    low_rl = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 40.0, 0)]
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", sample, low_rl) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, 0)]
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_rlz10_nr7_grn_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_rlz10_nr7_grn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 99.5, 100.5, 99.5, 100.3, 1000.0)], pos_hist) is None
    red_nr7 = DailyBar(wd_dates[129], 100.3, 100.5, 99.5, 99.7, 1000.0)
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", [*bars, red_nr7], pos_hist) is None
    wide_grn = DailyBar(wd_dates[129], 98.0, 103.5, 97.5, 101.0, 1000.0)
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", [*bars, wide_grn], pos_hist) is None
    assert detect_swing_oi_rlz10_nr7_grn_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_lspread20_vsa_no_sup_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(128)]
    prev_bar = DailyBar(wd_dates[128], 100.0, 103.0, 97.0, 99.0, 1000.0)
    # VSA no-supply red bar: narrow range (<= prev range 6.0), low vol (<= 0.70x avg20 1000)
    nosup_bar = DailyBar(wd_dates[129], 100.2, 101.0, 98.5, 99.0, 600.0)
    sample = [*bars, prev_bar, nosup_bar]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            65.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            -15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_lspread20_vsa_no_sup_short"
    assert cand.direction == "short"
    assert "swing_oi_lspread20_vsa_no_sup_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_lspread20_vsa_no_sup_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 75.0, -25_000),
    ]
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: inverted spread, OI jump >2.5x, non-SPBFUT, weekend, green bar, wide range, high vol, short history
    inv_spread = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 35.0, 15_000)]
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", sample, inv_spread) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, -15_000)]
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_lspread20_vsa_no_sup_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, DailyBar(sat, 100.2, 101.0, 98.5, 99.0, 600.0)], pos_hist) is None
    grn_bar = DailyBar(wd_dates[129], 99.0, 101.0, 98.5, 100.2, 600.0)
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, grn_bar], pos_hist) is None
    wide_bar = DailyBar(wd_dates[129], 100.2, 105.0, 97.0, 99.0, 600.0)
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, wide_bar], pos_hist) is None
    hi_vol = DailyBar(wd_dates[129], 100.2, 101.0, 98.5, 99.0, 900.0)
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", [*bars, prev_bar, hi_vol], pos_hist) is None
    assert detect_swing_oi_lspread20_vsa_no_sup_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_ib_dn_atr_lo_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    # Prior bars: high TR (8.0) for first 122, compressed TR (2.0) for last 7 (TR5/TR20 ~= 0.57 <= 0.80)
    bars = [DailyBar(wd_dates[j], 100.0, 104.0, 96.0, 100.0, 1000.0) for j in range(122)]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(122, 127))
    mother = DailyBar(wd_dates[127], 100.0, 101.2, 98.8, 100.0, 1000.0)
    inside = DailyBar(wd_dates[128], 100.0, 100.8, 99.2, 99.8, 1000.0)
    brk = DailyBar(wd_dates[129], 99.6, 99.8, 98.0, 98.4, 1000.0)
    sample = [*bars, mother, inside, brk]

    cand = detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ib_dn_atr_lo_short"
    assert cand.direction == "short"
    assert "swing_ib_dn_atr_lo_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_ib_dn_atr_lo_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Guards: non-TQBR, weekend, no inside bar, close above mother low, expanded ATR, short history
    assert detect_swing_ib_dn_atr_lo_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_ib_dn_atr_lo_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", [*bars, mother, inside, DailyBar(sat, 99.6, 99.8, 98.0, 98.4, 1000.0)]) is None
    not_inside = DailyBar(wd_dates[128], 100.0, 102.0, 99.2, 99.8, 1000.0)
    assert detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", [*bars, mother, not_inside, brk]) is None
    no_brk = DailyBar(wd_dates[129], 99.6, 99.8, 98.8, 99.0, 1000.0)
    assert detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", [*bars, mother, inside, no_brk]) is None
    flat_bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(127)]
    assert detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", [*flat_bars, mother, inside, brk]) is None
    assert detect_swing_ib_dn_atr_lo_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_oi_jnz_p10_gd04_recl_long_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(129)]
    # Gap down <= -0.4% (99.2 / 100.0 - 1 = -0.8%), green reclaim > prev close 100.0
    recl = DailyBar(wd_dates[129], 99.2, 101.0, 99.0, 100.5, 1000.0)
    sample = [*bars, recl]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            51.0 if j % 2 == 0 else 49.0,
            15_000 if j == 128 else (300 if j % 2 == 0 else -300),
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_p10_gd04_recl_long"
    assert cand.direction == "long"
    assert "swing_oi_jnz_p10_gd04_recl_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_jnz_p10_gd04_recl_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 50.0, 20_000),
    ]
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: low jur_net, OI jump >2.5x, non-SPBFUT, weekend, no gap, no reclaim, red, short history
    low_jn = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, -5_000)]
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", sample, low_jn) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 50.0, 15_000)]
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_jnz_p10_gd04_recl_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 99.2, 101.0, 99.0, 100.5, 1000.0)], pos_hist) is None
    no_gap = DailyBar(wd_dates[129], 99.8, 101.0, 99.5, 100.5, 1000.0)
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", [*bars, no_gap], pos_hist) is None
    no_recl = DailyBar(wd_dates[129], 99.2, 100.2, 99.0, 99.9, 1000.0)
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", [*bars, no_recl], pos_hist) is None
    assert detect_swing_oi_jnz_p10_gd04_recl_long("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_oi_rlz10_lo20_fail_grn_short_triggers_guards_and_parity() -> None:
    wd_dates = _weekdays(130, start=datetime(2026, 5, 4, 0, 0, tzinfo=UTC))
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(129)]
    # Sweeps below lo20=98.0, closes green above lo20
    trap = DailyBar(wd_dates[129], 98.2, 99.5, 97.2, 98.9, 1000.0)
    sample = [*bars, trap]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            65.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            300 if j % 2 == 0 else -300,
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_rlz10_lo20_fail_grn_short"
    assert cand.direction == "short"
    assert "swing_oi_rlz10_lo20_fail_grn_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_rlz10_lo20_fail_grn_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Strict t-1 causality
    same_day_only = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 75.0, 0),
    ]
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", sample, same_day_only) is None
    # Guards: low retail_long_pct, OI jump >2.5x, non-SPBFUT, weekend, red, no sweep, close below lo20, short history
    low_rl = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 40.0, 0)]
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", sample, low_rl) is None
    jump_oi = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, 0)]
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", sample, jump_oi) is None
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 98.2, 99.5, 97.2, 98.9, 1000.0)], pos_hist) is None
    red_trap = DailyBar(wd_dates[129], 99.2, 99.5, 97.2, 98.5, 1000.0)
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", [*bars, red_trap], pos_hist) is None
    no_sweep = DailyBar(wd_dates[129], 98.2, 99.5, 98.1, 98.9, 1000.0)
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", [*bars, no_sweep], pos_hist) is None
    close_lo = DailyBar(wd_dates[129], 97.5, 98.2, 97.0, 97.8, 1000.0)
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", [*bars, close_lo], pos_hist) is None
    assert detect_swing_oi_rlz10_lo20_fail_grn_short("BRF7", "BRF7_SPBFUT", sample[-40:], pos_hist) is None


def test_swing_atrl80_bear_eng_hv10_short() -> None:
    wd_dates = _weekdays(130)
    bars: list[DailyBar] = []
    # First 123 bars with wide range ~6.0, last 5 prior bars compressed ~2.0 -> TR5/TR20 < 0.80
    for j in range(128):
        half = 3.0 if j < 123 else 1.0
        bars.append(DailyBar(wd_dates[j], 100.0, 100.0 + half, 100.0 - half, 100.2, 1000.0))
    prev_green = DailyBar(wd_dates[128], 99.6, 100.9, 99.4, 100.6, 1000.0)
    bear_eng = DailyBar(wd_dates[129], 100.8, 101.2, 99.0, 99.2, 1200.0)
    sample = [*bars, prev_green, bear_eng]

    cand = detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_atrl80_bear_eng_hv10_short"
    assert cand.direction == "short"
    assert "swing_atrl80_bear_eng_hv10_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_atrl80_bear_eng_hv10_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid
    assert cand_120.stop_price == cand.stop_price

    # Guards: non-TQBR, weekend, low volume, non-engulfing, high ATR ratio, short history
    assert detect_swing_atrl80_bear_eng_hv10_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_atrl80_bear_eng_hv10_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", [*bars, prev_green, DailyBar(sat, 100.8, 101.2, 99.0, 99.2, 1200.0)]) is None
    assert detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", [*bars, prev_green, DailyBar(wd_dates[129], 100.8, 101.2, 99.0, 99.2, 500.0)]) is None
    assert detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", [*bars, prev_green, DailyBar(wd_dates[129], 100.4, 101.2, 99.0, 99.2, 1200.0)]) is None
    assert detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", [*bars, prev_green, DailyBar(wd_dates[129], 100.8, 101.2, 99.0, 99.8, 1200.0)]) is None
    wide_bars = [DailyBar(wd_dates[j], 100.0, 100.0 + (1.0 if j < 123 else 5.0), 100.0 - (1.0 if j < 123 else 5.0), 100.2, 1000.0) for j in range(128)]
    assert detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", [*wide_bars, prev_green, bear_eng]) is None
    assert detect_swing_atrl80_bear_eng_hv10_short("SBER", "SBER_TQBR", sample[-40:]) is None


def test_swing_oi_rlz10_tr15_doji_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    # Wide range TR=4.0 >= 1.5 * mean_tr(2.0), doji body fraction = 0.2/4.0 = 0.05 <= 0.30
    doji = DailyBar(wd_dates[129], 100.0, 102.0, 98.0, 100.2, 1000.0)
    sample = [*bars, doji]
    pos_hist = [
        (
            wd_dates[j].strftime("%Y-%m-%d"),
            100_000 + (500 if j % 2 == 0 else -500),
            65.0 if j == 128 else (51.0 if j % 2 == 0 else 49.0),
            300 if j % 2 == 0 else -300,
        )
        for j in range(129)
    ]

    cand = detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_rlz10_tr15_doji_short"
    assert cand.direction == "short"
    assert "swing_oi_rlz10_tr15_doji_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_rlz10_tr15_doji_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strict t-1 causality
    same_day = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0), (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 75.0, 0)]
    assert detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", sample, same_day) is None
    # Guards: non-SPBFUT, weekend, wide body, narrow TR, low retail_long_pct, OI jump
    assert detect_swing_oi_rlz10_tr15_doji_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(datetime(2026, 10, 31, 0, 0, tzinfo=UTC), 100.0, 102.0, 98.0, 100.2, 1000.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 98.2, 102.0, 98.0, 101.8, 1000.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.0, 100.5, 99.5, 100.1, 1000.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", sample, [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 40.0, 0)]) is None
    assert detect_swing_oi_rlz10_tr15_doji_short("BRF7", "BRF7_SPBFUT", sample, [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, 0)]) is None


def test_swing_oi_dspread5_maru_grn_tr12_long() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    # Green marubozu: body=3.2/3.6=0.89>=0.70, TR=3.6/2.0=1.80>=1.20
    maru = DailyBar(wd_dates[129], 98.2, 101.6, 98.0, 101.4, 1000.0)
    sample = [*bars, maru]
    pos_hist = []
    for j in range(129):
        rl = 51.0 if j % 2 == 0 else 49.0
        jn = 300 if j % 2 == 0 else -300
        if j == 128:
            rl = 35.0  # drl5 deeply negative
            jn = 5000  # djn5 deeply positive -> drl_z - djn_z <= -2.0
        pos_hist.append((wd_dates[j].strftime("%Y-%m-%d"), 100_000 + (400 if j % 2 == 0 else -400), rl, jn))

    cand = detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_dspread5_maru_grn_tr12_long"
    assert cand.direction == "long"
    assert "swing_oi_dspread5_maru_grn_tr12_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_dspread5_maru_grn_tr12_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strict t-1 causality
    same_day = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 0),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 35.0, 5000),
    ]
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", sample, same_day) is None
    # Guards: non-SPBFUT, weekend, red candle, small body, low TR, inverted spread, OI jump
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(datetime(2026, 10, 31, 0, 0, tzinfo=UTC), 98.2, 101.6, 98.0, 101.4, 1000.0)], pos_hist) is None
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 101.4, 101.6, 98.0, 98.2, 1000.0)], pos_hist) is None
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 99.8, 101.6, 98.0, 100.2, 1000.0)], pos_hist) is None
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 99.5, 100.6, 99.4, 100.5, 1000.0)], pos_hist) is None
    inv_pos = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 65.0, -5000)]
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", sample, inv_pos) is None
    jump_pos = [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 35.0, 5000)]
    assert detect_swing_oi_dspread5_maru_grn_tr12_long("BRF7", "BRF7_SPBFUT", sample, jump_pos) is None


def test_swing_atrl80_red_hv15_short() -> None:
    wd_dates = _weekdays(130)
    # High prior TR (range=4.0) followed by quiet 5-day ATR compression (range=1.0)
    bars: list[DailyBar] = []
    for j in range(124):
        bars.append(DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0))
    for j in range(124, 129):
        bars.append(DailyBar(wd_dates[j], 100.0, 100.5, 99.5, 100.0, 1000.0))
    trig = DailyBar(wd_dates[129], 100.4, 100.5, 98.8, 99.0, 1600.0)
    sample = [*bars, trig]

    cand = detect_swing_atrl80_red_hv15_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_atrl80_red_hv15_short"
    assert cand.direction == "short"
    assert "swing_atrl80_red_hv15_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_atrl80_red_hv15_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_atrl80_red_hv15_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Allowed on SPBDMFUT (crypto uses raw 24/7 bars; equity perps skip weekends)
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert sat.weekday() == 5
    sat_trig = DailyBar(sat, 100.4, 100.5, 98.8, 99.0, 1600.0)
    crypto_cand = detect_swing_atrl80_red_hv15_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, sat_trig])
    assert crypto_cand is not None
    assert crypto_cand.direction == "short"
    assert detect_swing_atrl80_red_hv15_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", [*bars, sat_trig]) is None
    assert detect_swing_atrl80_red_hv15_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is not None

    # Guards: SPBFUT excluded, weekend TQBR, green bar, low vol, expanded ATR
    assert detect_swing_atrl80_red_hv15_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_atrl80_red_hv15_short("SBER", "SBER_TQBR", [*bars, sat_trig]) is None
    assert detect_swing_atrl80_red_hv15_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 99.0, 100.5, 98.8, 100.4, 1600.0)]) is None
    assert detect_swing_atrl80_red_hv15_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.4, 100.5, 98.8, 99.0, 1200.0)]) is None
    wide_last5 = [*bars[:-5], *(DailyBar(wd_dates[j], 100.0, 103.0, 97.0, 100.0, 1000.0) for j in range(124, 129)), trig]
    assert detect_swing_atrl80_red_hv15_short("SBER", "SBER_TQBR", wide_last5) is None


def test_swing_atrl80_grn_red_hv12_short() -> None:
    wd_dates = _weekdays(130)
    bars: list[DailyBar] = []
    for j in range(124):
        bars.append(DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0))
    for j in range(124, 128):
        bars.append(DailyBar(wd_dates[j], 100.0, 100.5, 99.5, 100.0, 1000.0))
    bars.append(DailyBar(wd_dates[128], 99.8, 100.5, 99.5, 100.3, 1000.0))  # green prev
    trig = DailyBar(wd_dates[129], 100.2, 100.4, 99.0, 99.3, 1300.0)  # red, close < prev.close, vol 1.3x
    sample = [*bars, trig]

    cand = detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_atrl80_grn_red_hv12_short"
    assert cand.direction == "short"
    assert "swing_atrl80_grn_red_hv12_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_atrl80_grn_red_hv12_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Guards: non-TQBR, weekend, red prev, close >= prev.close, low vol, expanded ATR
    assert detect_swing_atrl80_grn_red_hv12_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_atrl80_grn_red_hv12_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", [*bars, DailyBar(datetime(2026, 10, 31, 0, 0, tzinfo=UTC), 100.2, 100.4, 99.0, 99.3, 1300.0)]) is None
    assert detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", [*bars[:-1], DailyBar(wd_dates[128], 100.3, 100.5, 99.5, 99.8, 1000.0), trig]) is None
    assert detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.6, 100.7, 100.2, 100.4, 1300.0)]) is None
    assert detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.2, 100.4, 99.0, 99.3, 1100.0)]) is None
    wide_last5 = [*bars[:-5], *(DailyBar(wd_dates[j], 100.0, 103.0, 97.0, 100.0, 1000.0) for j in range(124, 128)), DailyBar(wd_dates[128], 99.0, 103.0, 97.0, 102.0, 1000.0), trig]
    assert detect_swing_atrl80_grn_red_hv12_short("SBER", "SBER_TQBR", wide_last5) is None


def test_swing_oi_rlz10_gap_up04_hv10_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    # Gap up +0.8% (>= +0.4%), vol 1.1x (>= 1.0x), works regardless of candle color
    trig = DailyBar(wd_dates[129], 100.8, 101.4, 100.2, 100.9, 1100.0)
    sample = [*bars, trig]
    pos_hist = []
    for j in range(129):
        rl = 51.0 if j % 2 == 0 else 49.0
        jn = 300 if j % 2 == 0 else -300
        if j == 128:
            rl = 65.0
        pos_hist.append((wd_dates[j].strftime("%Y-%m-%d"), 100_000 + (400 if j % 2 == 0 else -400), rl, jn))

    cand = detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_rlz10_gap_up04_hv10_short"
    assert cand.direction == "short"
    assert "swing_oi_rlz10_gap_up04_hv10_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_rlz10_gap_up04_hv10_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Strict t-1 causality
    same_day = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 300),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 65.0, -300),
    ]
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", sample, same_day) is None

    # Guards: non-SPBFUT, weekend, small gap, low vol, low rl_z, OI jump
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(datetime(2026, 10, 31, 0, 0, tzinfo=UTC), 100.8, 101.4, 100.2, 100.9, 1100.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.2, 101.4, 100.0, 100.9, 1100.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.8, 101.4, 100.2, 100.9, 900.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", sample, [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 40.0, 300)]) is None
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", sample, [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, 300)]) is None


def test_swing_prkl80_out_red_hv10_short() -> None:
    wd_dates = _weekdays(130)
    bars: list[DailyBar] = []
    for j in range(124):
        bars.append(DailyBar(wd_dates[j], 100.0, 104.0, 96.0, 100.0, 1000.0))
    for j in range(124, 128):
        bars.append(DailyBar(wd_dates[j], 100.0, 100.5, 99.5, 100.0, 1000.0))
    bars.append(DailyBar(wd_dates[128], 100.0, 100.6, 99.4, 100.2, 1000.0))  # prev bar
    trig = DailyBar(wd_dates[129], 100.5, 101.2, 98.8, 99.0, 1100.0)  # outside red, vol 1.1x
    sample = [*bars, trig]

    cand = detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_prkl80_out_red_hv10_short"
    assert cand.direction == "short"
    assert "swing_prkl80_out_red_hv10_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_prkl80_out_red_hv10_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Guards: non-TQBR, weekend, non-outside, green bar, low vol, expanded Parkinson vol
    assert detect_swing_prkl80_out_red_hv10_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_prkl80_out_red_hv10_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 100.5, 101.2, 98.8, 99.0, 1100.0)]) is None
    assert detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.5, 100.5, 98.8, 99.0, 1100.0)]) is None
    assert detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 99.0, 101.2, 98.8, 100.5, 1100.0)]) is None
    assert detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.5, 101.2, 98.8, 99.0, 900.0)]) is None
    wide_last5 = [*bars[:-5], *(DailyBar(wd_dates[j], 100.0, 106.0, 94.0, 100.0, 1000.0) for j in range(124, 128)), bars[128], trig]
    assert detect_swing_prkl80_out_red_hv10_short("SBER", "SBER_TQBR", wide_last5) is None


def test_swing_oi_rlz10_gap_up04_dry80_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    trig = DailyBar(wd_dates[129], 100.8, 101.4, 100.2, 100.6, 700.0)  # gap +0.8%, vol 0.7x <= 0.8x
    sample = [*bars, trig]
    pos_hist = []
    for j in range(129):
        rl = 51.0 if j % 2 == 0 else 49.0
        jn = 300 if j % 2 == 0 else -300
        if j == 128:
            rl = 65.0
        pos_hist.append((wd_dates[j].strftime("%Y-%m-%d"), 100_000 + (400 if j % 2 == 0 else -400), rl, jn))

    cand = detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_rlz10_gap_up04_dry80_short"
    assert cand.direction == "short"
    assert "swing_oi_rlz10_gap_up04_dry80_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_oi_rlz10_gap_up04_dry80_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Disjoint from hv10 version and enforces strict t-1 causality
    assert detect_swing_oi_rlz10_gap_up04_hv10_short("BRF7", "BRF7_SPBFUT", sample, pos_hist) is None
    same_day = [
        *pos_hist[:-1],
        (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 50.0, 300),
        (wd_dates[129].strftime("%Y-%m-%d"), 100_000, 65.0, -300),
    ]
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", sample, same_day) is None

    # Guards: non-SPBFUT, weekend, small gap, high vol, low rl_z, OI jump
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(sat, 100.8, 101.4, 100.2, 100.6, 700.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.2, 101.4, 100.0, 100.6, 700.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.8, 101.4, 100.2, 100.6, 900.0)], pos_hist) is None
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", sample, [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 100_000, 40.0, 300)]) is None
    assert detect_swing_oi_rlz10_gap_up04_dry80_short("BRF7", "BRF7_SPBFUT", sample, [*pos_hist[:-1], (wd_dates[128].strftime("%Y-%m-%d"), 300_000, 65.0, 300)]) is None


def test_swing_atrl80_tr13_crypto_short() -> None:
    wd_dates = _weekdays(130)
    bars: list[DailyBar] = []
    for j in range(124):
        bars.append(DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0))
    for j in range(124, 129):
        bars.append(DailyBar(wd_dates[j], 100.0, 100.5, 99.5, 100.0, 1000.0))
    trig = DailyBar(wd_dates[129], 100.0, 102.5, 97.5, 100.2, 1000.0)  # TR=5.0 vs avg20~3.25 (>1.3x)
    sample = [*bars, trig]

    cand = detect_swing_atrl80_tr13_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_atrl80_tr13_crypto_short"
    assert cand.direction == "short"
    assert "swing_atrl80_tr13_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_atrl80_tr13_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_atrl80_tr13_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Crypto uses raw 24/7 bars; equity perps skip weekends
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    sat_trig = DailyBar(sat, 100.0, 102.5, 97.5, 100.2, 1000.0)
    assert detect_swing_atrl80_tr13_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, sat_trig]) is not None
    assert detect_swing_atrl80_tr13_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", [*bars, sat_trig]) is None
    assert detect_swing_atrl80_tr13_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is not None

    # Guards: non-SPBDMFUT, small TR expansion, expanded ATR
    assert detect_swing_atrl80_tr13_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_atrl80_tr13_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_atrl80_tr13_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 100.0, 100.5, 99.5, 100.1, 1000.0)]) is None
    wide_last5 = [*bars[:-5], *(DailyBar(wd_dates[j], 100.0, 103.0, 97.0, 100.0, 1000.0) for j in range(124, 129)), trig]
    assert detect_swing_atrl80_tr13_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", wide_last5) is None


def test_swing_ttm15_3grn_red_crypto_short() -> None:
    wd_dates = _weekdays(130)
    bars: list[DailyBar] = []
    # Tight closes (std20 << atr20) so 2*std20 < 1.5*atr20 holds strictly
    for j in range(126):
        bars.append(DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0))
    for j in range(126, 129):
        bars.append(DailyBar(wd_dates[j], 99.8, 102.0, 98.0, 100.2, 1000.0))  # 3 green bars
    trig = DailyBar(wd_dates[129], 100.3, 102.0, 98.0, 99.6, 1000.0)  # red bar
    sample = [*bars, trig]

    cand = detect_swing_ttm15_3grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ttm15_3grn_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_ttm15_3grn_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_ttm15_3grn_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ttm15_3grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Crypto uses raw 24/7 bars; equity perps skip weekends
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    sat_trig = DailyBar(sat, 100.3, 102.0, 98.0, 99.6, 1000.0)
    assert detect_swing_ttm15_3grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, sat_trig]) is not None
    assert detect_swing_ttm15_3grn_red_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", [*bars, sat_trig]) is None
    assert detect_swing_ttm15_3grn_red_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is not None

    # Guards: non-SPBDMFUT, green trigger, broken 3-green streak, no squeeze (wide close std)
    assert detect_swing_ttm15_3grn_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ttm15_3grn_red_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_ttm15_3grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 99.6, 102.0, 98.0, 100.3, 1000.0)]) is None
    broken_streak = [*bars[:-1], DailyBar(wd_dates[128], 100.2, 102.0, 98.0, 99.8, 1000.0), trig]
    assert detect_swing_ttm15_3grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", broken_streak) is None
    no_squeeze = [
        *(DailyBar(wd_dates[j], 100.0 + j * 2.0, 101.0 + j * 2.0, 99.0 + j * 2.0, 100.0 + j * 2.0, 1000.0) for j in range(126)),
        *(DailyBar(wd_dates[j], 351.8, 353.0, 351.0, 352.2, 1000.0) for j in range(126, 129)),
        DailyBar(wd_dates[129], 352.3, 353.0, 351.0, 351.5, 1000.0),
    ]
    assert detect_swing_ttm15_3grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", no_squeeze) is None


def test_swing_prkl80_ttm15_tr13_red_short() -> None:
    wd_dates = _weekdays(130)
    # 124 wide-range flat-close bars -> PK20 high, TTM compressed (2*std20 << 1.5*ATR20)
    bars: list[DailyBar] = [
        DailyBar(wd_dates[j], 100.0, 103.0, 97.0, 100.0, 1000.0) for j in range(124)
    ]
    # Last 5 prior bars tightly compressed -> PK5/PK20 <= 0.80
    bars.extend(DailyBar(wd_dates[j], 100.0, 100.8, 99.2, 100.0, 1000.0) for j in range(124, 129))
    # Trigger: red TR expansion >= 1.30x mean TR20 (mean TR20 = (15*6 + 5*1.6)/20 = 4.9 -> TR=8.0)
    trig = DailyBar(wd_dates[129], 102.0, 103.0, 95.0, 96.0, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_prkl80_ttm15_tr13_red_short"
    assert cand.direction == "short"
    assert "swing_prkl80_ttm15_tr13_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_prkl80_ttm15_tr13_red_short" in SWING_SIGNAL_TYPES
    assert "swing_prkl80_ttm15_tr13_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_prkl80_ttm15_tr13_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Guards: non-TQBR, weekend, green bar, small TR, expanded PK5, no TTM squeeze
    assert detect_swing_prkl80_ttm15_tr13_red_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_prkl80_ttm15_tr13_red_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 102.0, 103.0, 95.0, 96.0, 1000.0)]) is None
    assert detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 96.0, 103.0, 95.0, 102.0, 1000.0)]) is None
    assert detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.5, 101.0, 99.0, 99.5, 1000.0)]) is None
    wide_last5 = [*bars[:-5], *(DailyBar(wd_dates[j], 100.0, 104.0, 96.0, 100.0, 1000.0) for j in range(124, 129)), trig]
    assert detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", wide_last5) is None
    no_ttm = [
        *(DailyBar(wd_dates[j], 100.0 + j * 4.0, 103.0 + j * 4.0, 97.0 + j * 4.0, 100.0 + j * 4.0, 1000.0) for j in range(124)),
        *(DailyBar(wd_dates[j], 596.0, 596.8, 595.2, 596.0, 1000.0) for j in range(124, 129)),
        DailyBar(wd_dates[129], 598.0, 599.0, 590.0, 591.0, 1000.0),
    ]
    assert detect_swing_prkl80_ttm15_tr13_red_short("SBER", "SBER_TQBR", no_ttm) is None


def test_swing_oi_djnz5_m10_gap_up04_dry80_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    # Dry-volume gap-up >= +0.4% (open 100.6 vs prev close 100.0) on volume 700 <= 0.80 * 1000
    trig = DailyBar(wd_dates[129], 100.6, 101.4, 100.2, 100.8, 700.0)
    sample = [*bars, trig]

    pos_hist = []
    for j in range(129):
        jn = 1000 + (j % 3) * 10
        if j == 128:
            jn = -500
        pos_hist.append((wd_dates[j].strftime("%Y-%m-%d"), 50000, 50.0 + (j % 3) * 0.2, jn))

    cand = detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_djnz5_m10_gap_up04_dry80_short"
    assert cand.direction == "short"
    assert "swing_oi_djnz5_m10_gap_up04_dry80_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_djnz5_m10_gap_up04_dry80_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_djnz5_m10_gap_up04_dry80_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_djnz5_m10_gap_up04_dry80_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.6, 101.4, 100.2, 100.8, 1200.0)], pos_hist) is None
    assert detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.1, 101.0, 99.8, 100.4, 700.0)], pos_hist) is None
    assert detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    flat_pos = [(wd_dates[j].strftime("%Y-%m-%d"), 50000, 50.0 + (j % 3) * 0.2, 1000 + (j % 3) * 10) for j in range(129)]
    assert detect_swing_oi_djnz5_m10_gap_up04_dry80_short("SRH7", "SRH7_SPBFUT", sample, flat_pos) is None


def test_swing_ttm15_2grn_red_hv12_crypto_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 102.0, 98.0, 100.0, 1000.0) for j in range(127)]
    bars.extend(DailyBar(wd_dates[j], 99.8, 102.0, 98.0, 100.2, 1000.0) for j in range(127, 129))
    trig = DailyBar(wd_dates[129], 100.3, 102.0, 98.0, 99.6, 1300.0)
    sample = [*bars, trig]

    cand = detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ttm15_2grn_red_hv12_crypto_short"
    assert cand.direction == "short"
    assert "swing_ttm15_2grn_red_hv12_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ttm15_2grn_red_hv12_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_ttm15_2grn_red_hv12_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    sat_trig = DailyBar(sat, 100.3, 102.0, 98.0, 99.6, 1300.0)
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, sat_trig]) is not None
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", [*bars, sat_trig]) is None
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is not None

    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 100.3, 102.0, 98.0, 99.6, 900.0)]) is None
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 99.6, 102.0, 98.0, 100.3, 1300.0)]) is None
    broken = [*bars[:-1], DailyBar(wd_dates[128], 100.2, 102.0, 98.0, 99.8, 1000.0), trig]
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", broken) is None
    no_squeeze = [
        *(DailyBar(wd_dates[j], 100.0 + j * 2.0, 101.0 + j * 2.0, 99.0 + j * 2.0, 100.0 + j * 2.0, 1000.0) for j in range(127)),
        *(DailyBar(wd_dates[j], 353.8, 355.0, 353.0, 354.2, 1000.0) for j in range(127, 129)),
        DailyBar(wd_dates[129], 354.3, 355.0, 353.0, 353.5, 1300.0),
    ]
    assert detect_swing_ttm15_2grn_red_hv12_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", no_squeeze) is None


def test_swing_yzttm15_grn_red_hv10_short() -> None:
    wd_dates = _weekdays(130)
    # 124 bars with wide H-L range (vol ~0.04) and tight close range (TTM squeeze), then 5 calm bars (YZ5/YZ20 <= 0.80)
    bars = [
        DailyBar(wd_dates[j], 100.0, 104.0, 96.0, 100.0 + (0.2 if j % 2 == 0 else -0.2), 1000.0)
        for j in range(124)
    ]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.2, 98.8, 100.0, 1000.0) for j in range(124, 128))
    # Green prev bar (idx 128) still narrow range so YZ5/YZ20 <= 0.80
    bars.append(DailyBar(wd_dates[128], 99.8, 101.2, 98.8, 100.4, 1000.0))
    # Red reversal closing below prev close (100.4) on volume >= 1.0x
    trig = DailyBar(wd_dates[129], 100.5, 101.2, 98.5, 99.5, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_yzttm15_grn_red_hv10_short"
    assert cand.direction == "short"
    assert "swing_yzttm15_grn_red_hv10_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_yzttm15_grn_red_hv10_short" in SWING_SIGNAL_TYPES
    assert "swing_yzttm15_grn_red_hv10_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_yzttm15_grn_red_hv10_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Guards: non-TQBR, weekend, low volume, green trigger, expanded YZ5, no TTM squeeze
    assert detect_swing_yzttm15_grn_red_hv10_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_yzttm15_grn_red_hv10_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 100.5, 101.2, 98.5, 99.5, 1100.0)]) is None
    assert detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 100.5, 101.2, 98.5, 99.5, 900.0)]) is None
    assert detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 99.5, 101.5, 99.0, 101.0, 1100.0)]) is None
    wide_last5 = [
        *bars[:-5],
        *(DailyBar(wd_dates[j], 100.0, 108.0, 92.0, 100.4 if j == 128 else 100.0, 1000.0) for j in range(124, 129)),
        trig,
    ]
    assert detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", wide_last5) is None
    no_ttm = [
        *(DailyBar(wd_dates[j], 100.0 + j * 4.0, 104.0 + j * 4.0, 96.0 + j * 4.0, 100.0 + j * 4.0, 1000.0) for j in range(124)),
        *(DailyBar(wd_dates[j], 596.0, 597.0, 595.0, 596.4 if j == 128 else 596.0, 1000.0) for j in range(124, 129)),
        DailyBar(wd_dates[129], 596.5, 597.0, 594.5, 595.5, 1100.0),
    ]
    assert detect_swing_yzttm15_grn_red_hv10_short("SBER", "SBER_TQBR", no_ttm) is None


def test_swing_oi_jnz_m10_dry70_red_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    trig = DailyBar(wd_dates[129], 100.2, 100.8, 99.2, 99.5, 650.0)
    sample = [*bars, trig]
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 50000, 50.0, -500 if j == 128 else 1000 + (j % 3) * 10)
        for j in range(129)
    ]

    cand = detect_swing_oi_jnz_m10_dry70_red_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_m10_dry70_red_short"
    assert cand.direction == "short"
    assert "swing_oi_jnz_m10_dry70_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_jnz_m10_dry70_red_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_jnz_m10_dry70_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_jnz_m10_dry70_red_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jnz_m10_dry70_red_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_jnz_m10_dry70_red_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jnz_m10_dry70_red_short("SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.2, 100.8, 99.2, 99.5, 850.0)], pos_hist) is None
    assert detect_swing_oi_jnz_m10_dry70_red_short("SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[129], 99.5, 100.8, 99.2, 100.2, 650.0)], pos_hist) is None
    assert detect_swing_oi_jnz_m10_dry70_red_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_hi = [(wd_dates[j].strftime("%Y-%m-%d"), 50000, 50.0, 2000 if j == 128 else 1000 + (j % 3) * 10) for j in range(129)]
    assert detect_swing_oi_jnz_m10_dry70_red_short("SRH7", "SRH7_SPBFUT", sample, pos_hi) is None


def test_swing_oi_jnz_m10_gu04_doji_short() -> None:
    wd_dates = _weekdays(130)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(129)]
    # Gap-up >= +0.4% (open 100.6 vs prev close 100.0), doji |100.8 - 100.6| / (101.6 - 99.6) = 0.10 <= 0.35
    trig = DailyBar(wd_dates[129], 100.6, 101.6, 99.6, 100.8, 1000.0)
    sample = [*bars, trig]
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 50000, 50.0, -500 if j == 128 else 1000 + (j % 3) * 10)
        for j in range(129)
    ]

    cand = detect_swing_oi_jnz_m10_gu04_doji_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jnz_m10_gu04_doji_short"
    assert cand.direction == "short"
    assert "swing_oi_jnz_m10_gu04_doji_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_jnz_m10_gu04_doji_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_jnz_m10_gu04_doji_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_jnz_m10_gu04_doji_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jnz_m10_gu04_doji_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_jnz_m10_gu04_doji_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jnz_m10_gu04_doji_short("SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.2, 101.2, 99.2, 100.4, 1000.0)], pos_hist) is None
    assert detect_swing_oi_jnz_m10_gu04_doji_short("SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[129], 100.6, 101.8, 100.5, 101.7, 1000.0)], pos_hist) is None
    assert detect_swing_oi_jnz_m10_gu04_doji_short("SRH7", "SRH7_SPBFUT", sample, []) is None


def test_swing_gk80_2grn_red_dry80_crypto_short() -> None:
    wd_dates = _weekdays(130)
    # 124 wide-range bars, then 5 narrow bars (GK5/GK20 <= 0.80) ending with 2 green bars
    bars = [DailyBar(wd_dates[j], 100.0, 104.0, 96.0, 100.0, 1000.0) for j in range(124)]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(124, 127))
    bars.extend(DailyBar(wd_dates[j], 99.8, 101.0, 99.0, 100.2, 1000.0) for j in range(127, 129))
    trig = DailyBar(wd_dates[129], 100.3, 101.0, 99.0, 99.7, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_gk80_2grn_red_dry80_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_gk80_2grn_red_dry80_crypto_short"
    assert cand.direction == "short"
    assert "swing_gk80_2grn_red_dry80_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_gk80_2grn_red_dry80_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_gk80_2grn_red_dry80_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_gk80_2grn_red_dry80_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_gk80_2grn_red_dry80_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    sat_trig = DailyBar(sat, 100.3, 101.0, 99.0, 99.7, 700.0)
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, sat_trig]) is not None
    # Strict crypto-only scope: equity perps, TQBR, SPBFUT must return None
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 100.3, 101.0, 99.0, 99.7, 1000.0)]) is None
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 99.7, 101.0, 99.0, 100.3, 700.0)]) is None
    wide_last5 = [
        *bars[:-5],
        *(DailyBar(wd_dates[j], 100.0, 108.0, 92.0, 100.2 if j >= 127 else 100.0, 1000.0) for j in range(124, 129)),
        trig,
    ]
    assert detect_swing_gk80_2grn_red_dry80_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", wide_last5) is None


def test_swing_vovgk70_ttm15_brk_lo5_red_short() -> None:
    wd_dates = _weekdays(130)
    # 124 bars alternating wide/narrow range for high GK vol-of-vol baseline while keeping close tight (TTM squeeze)
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            105.0 if j % 2 == 0 else 100.6,
            95.0 if j % 2 == 0 else 99.4,
            100.0 + (0.2 if j % 2 == 0 else -0.2),
            1000.0,
        )
        for j in range(124)
    ]
    # 5 calm uniform-range bars (low GK vol-of-vol <= 0.70), low >= 98.8
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.2, 98.8, 100.0, 1000.0) for j in range(124, 129))
    # Red breakdown closing below 5d low (98.8)
    trig = DailyBar(wd_dates[129], 99.5, 100.0, 97.5, 98.0, 900.0)
    sample = [*bars, trig]

    cand = detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vovgk70_ttm15_brk_lo5_red_short"
    assert cand.direction == "short"
    assert "swing_vovgk70_ttm15_brk_lo5_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vovgk70_ttm15_brk_lo5_red_short" in SWING_SIGNAL_TYPES
    assert "swing_vovgk70_ttm15_brk_lo5_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Guards: non-TQBR, weekend, green bar, close above 5d low, high GK vol-of-vol in last 5, no TTM squeeze
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", [*bars, DailyBar(sat, 99.5, 100.0, 97.5, 98.0, 900.0)]) is None
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 97.5, 98.6, 97.0, 98.2, 900.0)]) is None
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[129], 99.5, 100.0, 98.9, 99.0, 900.0)]) is None
    noisy_last5 = [
        *bars[:-5],
        *(
            DailyBar(wd_dates[j], 100.0, 110.0 if j % 2 == 0 else 100.5, 98.8, 100.0, 1000.0)
            for j in range(124, 129)
        ),
        trig,
    ]
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", noisy_last5) is None
    no_ttm = [
        *(
            DailyBar(
                wd_dates[j],
                100.0 + j * 4.0,
                (105.0 if j % 2 == 0 else 100.6) + j * 4.0,
                (95.0 if j % 2 == 0 else 99.4) + j * 4.0,
                100.0 + j * 4.0,
                1000.0,
            )
            for j in range(124)
        ),
        *(DailyBar(wd_dates[j], 596.0, 597.0, 595.0, 596.0, 1000.0) for j in range(124, 129)),
        DailyBar(wd_dates[129], 595.5, 596.0, 593.0, 593.5, 900.0),
    ]
    assert detect_swing_vovgk70_ttm15_brk_lo5_red_short("SBER", "SBER_TQBR", no_ttm) is None


def test_swing_vovrs70_tr15_red_crypto_short() -> None:
    wd_dates = _weekdays(130)
    # 124 bars alternating wide/narrow RS range (high RS vol-of-vol baseline)
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            105.0 if j % 2 == 0 else 100.6,
            95.0 if j % 2 == 0 else 99.4,
            100.0,
            1000.0,
        )
        for j in range(124)
    ]
    # 5 calm uniform bars (low RS vol-of-vol <= 0.70)
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0, 1000.0) for j in range(124, 129))
    # Red TR >= 1.50x expansion bar (ATR20 ~ 4.4, TR=10.0 -> 2.27x >= 1.50x)
    trig = DailyBar(wd_dates[129], 101.0, 102.0, 92.0, 93.0, 900.0)
    sample = [*bars, trig]

    cand = detect_swing_vovrs70_tr15_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vovrs70_tr15_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_vovrs70_tr15_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vovrs70_tr15_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_vovrs70_tr15_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vovrs70_tr15_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vovrs70_tr15_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Weekend trigger allowed on 24/7 crypto perps
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert detect_swing_vovrs70_tr15_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(sat, 101.0, 102.0, 92.0, 93.0, 900.0)]) is not None

    # Strict crypto-only scope + guards
    assert detect_swing_vovrs70_tr15_red_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vovrs70_tr15_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vovrs70_tr15_red_crypto_short("BRF7", "BRF7_SPBFUT", sample) is None
    assert detect_swing_vovrs70_tr15_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 93.0, 102.0, 92.0, 101.0, 900.0)]) is None
    assert detect_swing_vovrs70_tr15_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(wd_dates[129], 100.5, 101.0, 99.0, 99.5, 900.0)]) is None
    noisy_last5 = [
        *bars[:-5],
        *(
            DailyBar(wd_dates[j], 100.0, 110.0 if j % 2 == 0 else 100.5, 90.0 if j % 2 == 0 else 99.5, 100.0, 1000.0)
            for j in range(124, 129)
        ),
        trig,
    ]
    assert detect_swing_vovrs70_tr15_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", noisy_last5) is None


def test_swing_rs80_ib_grn_np04_crypto_long() -> None:
    wd_dates = _weekdays(130)
    # 124 wide-range bars (high RS baseline), then 5 narrow bars (RS5/RS20 <= 0.80)
    bars = [DailyBar(wd_dates[j], 100.0, 105.0, 95.0, 100.0, 1000.0) for j in range(124)]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.5, 98.5, 100.0, 1000.0) for j in range(124, 129))
    # Green inside bar within prev [98.5, 101.5]
    trig = DailyBar(wd_dates[129], 99.6, 101.0, 99.0, 100.4, 900.0)
    sample = [*bars, trig]

    cand = detect_swing_rs80_ib_grn_np04_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rs80_ib_grn_np04_crypto_long"
    assert cand.direction == "long"
    assert "swing_rs80_ib_grn_np04_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rs80_ib_grn_np04_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_rs80_ib_grn_np04_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rs80_ib_grn_np04_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rs80_ib_grn_np04_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Weekend trigger allowed on 24/7 crypto perps
    sat = datetime(2026, 10, 31, 0, 0, tzinfo=UTC)
    assert (
        detect_swing_rs80_ib_grn_np04_crypto_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(sat, 99.6, 101.0, 99.0, 100.4, 900.0)],
        )
        is not None
    )

    # Strict crypto-only scope + guards (red, not inside bar, prior panic <= -4%, high RS ratio)
    assert detect_swing_rs80_ib_grn_np04_crypto_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rs80_ib_grn_np04_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_rs80_ib_grn_np04_crypto_long("BRF7", "BRF7_SPBFUT", sample) is None
    assert (
        detect_swing_rs80_ib_grn_np04_crypto_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(wd_dates[129], 100.4, 101.0, 99.0, 99.6, 900.0)],
        )
        is None
    )
    assert (
        detect_swing_rs80_ib_grn_np04_crypto_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(wd_dates[129], 99.6, 102.0, 99.0, 100.4, 900.0)],
        )
        is None
    )
    panic_bars = [
        *bars[:-2],
        DailyBar(wd_dates[127], 100.0, 101.0, 99.0, 100.0, 1000.0),
        DailyBar(wd_dates[128], 100.0, 100.5, 94.0, 95.5, 1000.0),
        DailyBar(wd_dates[129], 95.6, 97.0, 95.0, 96.4, 900.0),
    ]
    assert detect_swing_rs80_ib_grn_np04_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", panic_bars) is None
    wide_last5 = [
        *bars[:-5],
        *(DailyBar(wd_dates[j], 100.0, 110.0, 90.0, 100.0, 1000.0) for j in range(124, 129)),
        DailyBar(wd_dates[129], 99.6, 101.0, 99.0, 100.4, 900.0),
    ]
    assert detect_swing_rs80_ib_grn_np04_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", wide_last5) is None


def test_swing_oi_doi6_m05_vovpk75_ib_red_short() -> None:
    wd_dates = _weekdays(130)
    # Alternating wide/narrow ranges (high PK VoV baseline), then 5 uniform calm bars (PK VoV <= 0.75)
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            105.0 if j % 2 == 0 else 100.6,
            95.0 if j % 2 == 0 else 99.4,
            100.0,
            1000.0,
        )
        for j in range(124)
    ]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.5, 98.5, 100.0, 1000.0) for j in range(124, 129))
    # Red inside bar within prev [98.5, 101.5]
    trig = DailyBar(wd_dates[129], 100.4, 101.0, 99.0, 99.6, 1000.0)
    sample = [*bars, trig]
    # 6-day relative OI outflow at t-1 (index 128) sharply below prior stable alternating baseline
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 42000 if j == 128 else 50000 + (j % 5) * 100, 50.0, 1000)
        for j in range(129)
    ]

    cand = detect_swing_oi_doi6_m05_vovpk75_ib_red_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi6_m05_vovpk75_ib_red_short"
    assert cand.direction == "short"
    assert "swing_oi_doi6_m05_vovpk75_ib_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi6_m05_vovpk75_ib_red_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi6_m05_vovpk75_ib_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi6_m05_vovpk75_ib_red_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_doi6_m05_vovpk75_ib_red_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards
    assert detect_swing_oi_doi6_m05_vovpk75_ib_red_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi6_m05_vovpk75_ib_red_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    assert (
        detect_swing_oi_doi6_m05_vovpk75_ib_red_short(
            "SRH7",
            "SRH7_SPBFUT",
            [*bars, DailyBar(wd_dates[129], 99.6, 101.0, 99.0, 100.4, 1000.0)],
            pos_hist,
        )
        is None
    )
    assert (
        detect_swing_oi_doi6_m05_vovpk75_ib_red_short(
            "SRH7",
            "SRH7_SPBFUT",
            [*bars, DailyBar(wd_dates[129], 100.4, 102.0, 99.0, 99.6, 1000.0)],
            pos_hist,
        )
        is None
    )
    noisy_last5 = [
        *bars[:-5],
        *(
            DailyBar(
                wd_dates[j],
                100.0,
                110.0 if j % 2 == 0 else 100.5,
                90.0 if j % 2 == 0 else 99.5,
                100.0,
                1000.0,
            )
            for j in range(124, 129)
        ),
        trig,
    ]
    assert detect_swing_oi_doi6_m05_vovpk75_ib_red_short("SRH7", "SRH7_SPBFUT", noisy_last5, pos_hist) is None
    pos_inflow = [
        (wd_dates[j].strftime("%Y-%m-%d"), 58000 if j == 128 else 50000 + (j % 5) * 100, 50.0, 1000)
        for j in range(129)
    ]
    assert detect_swing_oi_doi6_m05_vovpk75_ib_red_short("SRH7", "SRH7_SPBFUT", sample, pos_inflow) is None


def test_swing_uwz90_r3_subavg_crypto_short() -> None:
    wd_dates = _weekdays(130)
    # 129 bars with alternating small/moderate upper wicks (nonzero variance, mean ~0.18), vol=1000
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            101.2 if j % 2 == 0 else 100.8,
            99.0,
            100.4 if j % 2 == 0 else 100.2,
            1000.0,
        )
        for j in range(129)
    ]
    # Close at index 126 is 100.4; trigger bar at 129 is green, close 101.0 > 100.4, low vol 800 <= 1000, huge upper wick
    trig = DailyBar(wd_dates[129], 100.2, 105.0, 100.0, 101.0, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_uwz90_r3_subavg_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_uwz90_r3_subavg_crypto_short"
    assert cand.direction == "short"
    assert "swing_uwz90_r3_subavg_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_uwz90_r3_subavg_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_uwz90_r3_subavg_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_uwz90_r3_subavg_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_uwz90_r3_subavg_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards: crypto-only, green only, r3>0, subavg volume, high upper wick z-score
    assert detect_swing_uwz90_r3_subavg_crypto_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_uwz90_r3_subavg_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert (
        detect_swing_uwz90_r3_subavg_crypto_short(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(wd_dates[129], 101.0, 105.0, 100.0, 100.5, 800.0)],
        )
        is None
    )
    assert (
        detect_swing_uwz90_r3_subavg_crypto_short(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(wd_dates[129], 100.2, 105.0, 100.0, 101.0, 1200.0)],
        )
        is None
    )
    assert (
        detect_swing_uwz90_r3_subavg_crypto_short(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(wd_dates[129], 100.2, 101.2, 100.0, 101.0, 800.0)],
        )
        is None
    )
    assert (
        detect_swing_uwz90_r3_subavg_crypto_short(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, DailyBar(wd_dates[129], 99.6, 105.0, 99.5, 100.2, 800.0)],
        )
        is None
    )


def test_swing_oi_doi6_m05_vovpk75_hammer_short() -> None:
    wd_dates = _weekdays(130)
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            105.0 if j % 2 == 0 else 100.6,
            95.0 if j % 2 == 0 else 99.4,
            100.0,
            1000.0,
        )
        for j in range(124)
    ]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.5, 98.5, 100.0, 1000.0) for j in range(124, 129))
    # Hammer trap: low=97.0, high=101.0, open=100.2, close=100.6 => lw=3.2/4.0=0.80, bf=0.4/4.0=0.10
    trig = DailyBar(wd_dates[129], 100.2, 101.0, 97.0, 100.6, 1000.0)
    sample = [*bars, trig]
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 42000 if j == 128 else 50000 + (j % 5) * 100, 50.0, 1000)
        for j in range(129)
    ]

    cand = detect_swing_oi_doi6_m05_vovpk75_hammer_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi6_m05_vovpk75_hammer_short"
    assert cand.direction == "short"
    assert "swing_oi_doi6_m05_vovpk75_hammer_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi6_m05_vovpk75_hammer_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi6_m05_vovpk75_hammer_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi6_m05_vovpk75_hammer_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_doi6_m05_vovpk75_hammer_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards
    assert detect_swing_oi_doi6_m05_vovpk75_hammer_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi6_m05_vovpk75_hammer_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    assert (
        detect_swing_oi_doi6_m05_vovpk75_hammer_short(
            "SRH7",
            "SRH7_SPBFUT",
            [*bars, DailyBar(wd_dates[129], 99.0, 101.0, 98.5, 100.8, 1000.0)],
            pos_hist,
        )
        is None
    )
    pos_inflow = [
        (wd_dates[j].strftime("%Y-%m-%d"), 58000 if j == 128 else 50000 + (j % 5) * 100, 50.0, 1000)
        for j in range(129)
    ]
    assert detect_swing_oi_doi6_m05_vovpk75_hammer_short("SRH7", "SRH7_SPBFUT", sample, pos_inflow) is None


def test_swing_oi_doi7_m06_vovgk75_dark_cloud_short() -> None:
    wd_dates = _weekdays(130)
    # 124 alternating wide/narrow bars for high baseline GK variance, then 4 calm bars + green prev + dark cloud trig
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            106.0 if j % 2 == 0 else 100.6,
            94.0 if j % 2 == 0 else 99.4,
            100.0,
            1000.0,
        )
        for j in range(125)
    ]
    bars.extend(DailyBar(wd_dates[j], 100.0, 100.8, 99.2, 100.2, 1000.0) for j in range(125, 128))
    # Green prev: open=99.6, close=101.0 (midpoint=100.3), high=101.1, low=99.5
    prev = DailyBar(wd_dates[128], 99.6, 101.1, 99.5, 101.0, 1000.0)
    # Dark cloud trigger: open=101.4 > 101.0, close=99.9 < 100.3 (red), low=99.8, high=101.5
    trig = DailyBar(wd_dates[129], 101.4, 101.5, 99.8, 99.9, 1000.0)
    sample = [*bars, prev, trig]
    # 7d OI outflow at j=128 vs j=121 (42000 vs 50000 => -16% drop, well below Z60 <= -0.60)
    pos_hist = [
        (wd_dates[j].strftime("%Y-%m-%d"), 42000 if j == 128 else 50000 + (j % 5) * 100, 50.0, 1000)
        for j in range(129)
    ]

    cand = detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi7_m06_vovgk75_dark_cloud_short"
    assert cand.direction == "short"
    assert "swing_oi_doi7_m06_vovgk75_dark_cloud_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi7_m06_vovgk75_dark_cloud_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi7_m06_vovgk75_dark_cloud_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards: _SPBFUT only, positioning required, Dark Cloud required, OI outflow required
    assert detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    assert (
        detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short(
            "SRH7",
            "SRH7_SPBFUT",
            [*bars, prev, DailyBar(wd_dates[129], 100.8, 101.5, 99.8, 99.9, 1000.0)],
            pos_hist,
        )
        is None
    )
    assert (
        detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short(
            "SRH7",
            "SRH7_SPBFUT",
            [*bars, prev, DailyBar(wd_dates[129], 101.4, 101.5, 100.4, 100.6, 1000.0)],
            pos_hist,
        )
        is None
    )
    pos_inflow = [
        (wd_dates[j].strftime("%Y-%m-%d"), 58000 if j == 128 else 50000 + (j % 5) * 100, 50.0, 1000)
        for j in range(129)
    ]
    assert detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short("SRH7", "SRH7_SPBFUT", sample, pos_inflow) is None


def test_c2la2_w90_z075_r2n_vr150_grn_crypto_long_triggers_and_guards() -> None:
    """Iter 79 crypto-only 2d ATR-normalized close-to-low absorption LONG."""
    start = datetime(2026, 7, 1, tzinfo=UTC)
    bars = [
        DailyBar(
            start + timedelta(days=j),
            100.0 + (j % 3) * 0.1,
            100.6 + (j % 3) * 0.1,
            99.8 + (j % 2) * 0.2,
            100.1 + (j % 3) * 0.1,
            1000.0,
        )
        for j in range(117)
    ]
    # Build a 2-day dip ending with strong close-to-low recovery on green bar
    b_m2 = DailyBar(start + timedelta(days=117), 100.5, 100.8, 100.0, 100.6, 1000.0)
    b_m1 = DailyBar(start + timedelta(days=118), 100.4, 100.6, 98.0, 100.1, 1000.0)
    trig = DailyBar(start + timedelta(days=119), 99.6, 100.4, 97.4, 100.2, 1100.0)
    sample = [*bars, b_m2, b_m1, trig]

    cand = detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope guards: strictly crypto perps on _SPBDMFUT
    assert detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long("NVDAPERPA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    # Condition guards: red trigger, high volume (>1.5x), non-dip close >= close[-3]
    assert (
        detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, b_m2, b_m1, DailyBar(start + timedelta(days=119), 100.3, 100.4, 97.4, 100.2, 1100.0)],
        )
        is None
    )
    assert (
        detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, b_m2, b_m1, DailyBar(start + timedelta(days=119), 99.6, 100.4, 97.4, 100.2, 1800.0)],
        )
        is None
    )
    assert (
        detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long(
            "BTCUSDPERPA",
            "BTCUSDPERPA_SPBDMFUT",
            [*bars, b_m2, b_m1, DailyBar(start + timedelta(days=119), 99.6, 101.0, 97.4, 100.9, 1100.0)],
        )
        is None
    )


def test_bf_comp80_hv10_bear_eng_short_triggers_and_guards() -> None:
    """Iter 79 TQBR 5d/20d body/range compression bearish engulfing SHORT."""
    wd_dates = _weekdays(40)
    # Earlier 15 bars with large bodies (~0.80 body/range), last 5 compressed (~0.25)
    bars = [
        DailyBar(wd_dates[j], 100.0, 101.0, 99.9, 100.9, 1000.0)
        for j in range(35)
    ]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.1, 1000.0) for j in range(35, 38))
    prev = DailyBar(wd_dates[38], 100.0, 101.0, 99.5, 100.4, 1000.0)
    trig = DailyBar(wd_dates[39], 100.5, 101.1, 99.1, 99.9, 1200.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_bf_comp80_hv10_bear_eng_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_bf_comp80_hv10_bear_eng_short"
    assert cand.direction == "short"
    assert "swing_bf_comp80_hv10_bear_eng_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_bf_comp80_hv10_bear_eng_short" in SWING_SIGNAL_TYPES
    assert "swing_bf_comp80_hv10_bear_eng_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_bf_comp80_hv10_bear_eng_short in SWING_LAB_DETECTORS

    # Scope guard: _TQBR only
    assert detect_swing_bf_comp80_hv10_bear_eng_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_bf_comp80_hv10_bear_eng_short("SRH7", "SRH7_SPBFUT", sample) is None
    # Condition guards: low volume (<1.0x), non-engulfing close > prev.open
    assert (
        detect_swing_bf_comp80_hv10_bear_eng_short(
            "SBER", "SBER_TQBR", [*bars, prev, DailyBar(wd_dates[39], 100.5, 101.1, 99.1, 99.9, 800.0)]
        )
        is None
    )
    assert (
        detect_swing_bf_comp80_hv10_bear_eng_short(
            "SBER", "SBER_TQBR", [*bars, prev, DailyBar(wd_dates[39], 100.5, 101.1, 99.1, 100.2, 1200.0)]
        )
        is None
    )


def test_bf_comp80_hv15_hang_man_short_triggers_and_guards() -> None:
    """Iter 80 TQBR 5d/20d body/range compression hanging-man SHORT."""
    wd_dates = _weekdays(40)
    # Earlier 15 bars with large bodies (~0.82), last 5 compressed + slight 5d advance
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.9, 100.9, 1000.0) for j in range(34)]
    bars.append(DailyBar(wd_dates[34], 100.0, 101.0, 99.9, 100.9, 1000.0))
    bars.extend(DailyBar(wd_dates[j], 101.0, 102.0, 100.0, 101.1, 1000.0) for j in range(35, 39))
    # Hanging man: close > wb[-6].close (100.9), lw >= 0.50, bf <= 0.35, vol >= 1.50x
    trig = DailyBar(wd_dates[39], 101.5, 102.0, 99.5, 101.8, 1600.0)
    sample = [*bars, trig]

    cand = detect_swing_bf_comp80_hv15_hang_man_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_bf_comp80_hv15_hang_man_short"
    assert cand.direction == "short"
    assert "swing_bf_comp80_hv15_hang_man_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_bf_comp80_hv15_hang_man_short" in SWING_SIGNAL_TYPES
    assert "swing_bf_comp80_hv15_hang_man_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_bf_comp80_hv15_hang_man_short in SWING_LAB_DETECTORS

    # Scope guard: _TQBR only
    assert detect_swing_bf_comp80_hv15_hang_man_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_bf_comp80_hv15_hang_man_short("SRH7", "SRH7_SPBFUT", sample) is None
    # Condition guards: vol < 1.50x, no 5d advance (close <= wb[-6].close), small lower wick
    assert (
        detect_swing_bf_comp80_hv15_hang_man_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[39], 101.5, 102.0, 99.5, 101.8, 1200.0)]
        )
        is None
    )
    assert (
        detect_swing_bf_comp80_hv15_hang_man_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[39], 100.5, 101.0, 98.5, 100.7, 1600.0)]
        )
        is None
    )
    assert (
        detect_swing_bf_comp80_hv15_hang_man_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[39], 101.5, 103.5, 101.4, 101.8, 1600.0)]
        )
        is None
    )


def test_swing_oi_doi7_p05_bf80_shoot_short_triggers_and_guards() -> None:
    """Iter 80 SPBFUT positive-dOI blow-off + body/range compression shooting-star SHORT."""
    wd_dates = _weekdays(85)
    # Earlier 15 bars with large bodies (~0.82), last 5 compressed
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.9, 100.9, 1000.0) for j in range(80)]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.1, 1000.0) for j in range(80, 84))
    # Shooting star: uw >= 0.50, bf <= 0.35, lw <= 0.20
    trig = DailyBar(wd_dates[84], 100.2, 102.5, 100.0, 100.4, 1000.0)
    sample = [*bars, trig]

    # Build positive 7d OI surge at strictly prior dates (< trig date)
    pos_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (1.03 ** (j - 75))) if j >= 76 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]

    cand = detect_swing_oi_doi7_p05_bf80_shoot_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi7_p05_bf80_shoot_short"
    assert cand.direction == "short"
    assert "swing_oi_doi7_p05_bf80_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi7_p05_bf80_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi7_p05_bf80_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi7_p05_bf80_shoot_short in SWING_LAB_POSITIONING_DETECTORS

    # Tail parity (last 120 bars == full)
    cand_120 = detect_swing_oi_doi7_p05_bf80_shoot_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & empty positioning guards
    assert detect_swing_oi_doi7_p05_bf80_shoot_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi7_p05_bf80_shoot_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    # Negative OI outflow must NOT trigger
    neg_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (0.97 ** (j - 75))) if j >= 76 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]
    assert detect_swing_oi_doi7_p05_bf80_shoot_short("SRH7", "SRH7_SPBFUT", sample, neg_hist) is None
    # Hammer (opposite pattern) must NOT trigger
    hammer = DailyBar(wd_dates[84], 101.8, 102.0, 99.5, 101.9, 1000.0)
    assert detect_swing_oi_doi7_p05_bf80_shoot_short("SRH7", "SRH7_SPBFUT", [*bars, hammer], pos_hist) is None


def test_clvc80_hv15_hi5_fail_short_triggers_and_guards() -> None:
    """Iter 81 TQBR CLV variance coiling + high-vol failed 5d-high breakout SHORT."""
    wd_dates = _weekdays(40)
    # First 34 bars oscillate between close near high and close near low (high std(CLV))
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            101.0,
            99.0,
            100.9 if j % 2 == 0 else 99.1,
            1000.0,
        )
        for j in range(35)
    ]
    # Next 4 bars close near midpoint (tight CLV variance -> std5/std20 <= 0.80)
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.05, 1000.0) for j in range(35, 39))
    # Trigger bar: breaks above hi5 (101.0), closes red below hi5, near midpoint, vol >= 1.50x
    trig = DailyBar(wd_dates[39], 100.4, 101.6, 99.0, 100.1, 1600.0)
    sample = [*bars, trig]

    cand = detect_swing_clvc80_hv15_hi5_fail_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvc80_hv15_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_clvc80_hv15_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvc80_hv15_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_clvc80_hv15_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvc80_hv15_hi5_fail_short in SWING_LAB_DETECTORS

    # Scope & weekend guards
    assert detect_swing_clvc80_hv15_hi5_fail_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_clvc80_hv15_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample) is None
    sat = datetime(2026, 7, 11, 10, 0, tzinfo=UTC)
    assert detect_swing_clvc80_hv15_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(sat, trig.open, trig.high, trig.low, trig.close, trig.volume)]
    ) is None
    # Condition guards: low vol, close above hi5, green bar
    assert detect_swing_clvc80_hv15_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[39], 100.4, 101.6, 99.0, 100.1, 1200.0)]
    ) is None
    assert detect_swing_clvc80_hv15_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[39], 101.3, 101.6, 99.0, 101.2, 1600.0)]
    ) is None
    assert detect_swing_clvc80_hv15_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[39], 100.0, 101.6, 99.0, 100.2, 1600.0)]
    ) is None


def test_clv2_w60_z125_r3p_red_crypto_short_triggers_and_guards() -> None:
    """Iter 81 OKX3 2d CLV Z60 exhaustion red reversal after 3d rally (crypto-only)."""
    base_dt = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    # 122 alternating bars for stable CLV baseline (mean ~ 0), then sharp bullish CLV + red reversal > c[-4]
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(122):
        # Mildly oscillate CLV around 0
        c = px + (0.4 if j % 2 == 0 else -0.4)
        bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 1.0, px - 1.0, c, 1000.0))
    # Bar 122: strong close near high (CLV ~ +0.9), push close up slightly
    bars.append(DailyBar(base_dt + timedelta(days=122), 100.0, 102.0, 99.5, 101.9, 1000.0))
    # Bar 123: red bar that still closes near high of a lower-wick range (CLV > +0.6) and > bars[120].close
    trig = DailyBar(base_dt + timedelta(days=123), 102.1, 102.2, 99.0, 101.8, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_clv2_w60_z125_r3p_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clv2_w60_z125_r3p_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_clv2_w60_z125_r3p_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clv2_w60_z125_r3p_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_clv2_w60_z125_r3p_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clv2_w60_z125_r3p_red_crypto_short in SWING_LAB_DETECTORS

    # Tail parity (last 120 bars == full)
    cand_120 = detect_swing_clv2_w60_z125_r3p_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope guard: strictly crypto perp on _SPBDMFUT (OKXEQ blocked!)
    assert detect_swing_clv2_w60_z125_r3p_red_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_clv2_w60_z125_r3p_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_clv2_w60_z125_r3p_red_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    # Condition guards: green candle, no 3d gain
    assert detect_swing_clv2_w60_z125_r3p_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, 101.5, 102.2, 99.0, 101.8, 1000.0)]
    ) is None
    assert detect_swing_clv2_w60_z125_r3p_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, 100.0, 100.2, 97.0, 99.4, 1000.0)]
    ) is None


def test_swing_oi_doi5_w60_p075_bf80_nr7_red_short_triggers_and_guards() -> None:
    """Iter 81 SPBFUT +dOI5 Z60 >= +0.75 + bf_comp80 + red NR7 SHORT."""
    wd_dates = _weekdays(85)
    # Earlier 15 bars with large bodies (~0.82), last 5 compressed + last bar narrowest of 7 & red
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.9, 100.9, 1000.0) for j in range(80)]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.1, 1000.0) for j in range(80, 84))
    trig = DailyBar(wd_dates[84], 100.2, 100.5, 99.7, 100.1, 1000.0)
    sample = [*bars, trig]

    pos_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (1.03 ** (j - 77))) if j >= 78 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]

    cand = detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi5_w60_p075_bf80_nr7_red_short"
    assert cand.direction == "short"
    assert "swing_oi_doi5_w60_p075_bf80_nr7_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi5_w60_p075_bf80_nr7_red_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi5_w60_p075_bf80_nr7_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards
    assert detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    # Green NR7 must NOT trigger
    assert detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[84], 100.1, 100.5, 99.7, 100.2, 1000.0)], pos_hist
    ) is None
    # Wide (non-NR7) red bar must NOT trigger
    assert detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[84], 100.4, 102.0, 99.0, 100.0, 1000.0)], pos_hist
    ) is None
    # Negative OI outflow must NOT trigger
    neg_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (0.97 ** (j - 77))) if j >= 78 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]
    assert detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short("SRH7", "SRH7_SPBFUT", sample, neg_hist) is None


def test_cb20_85_80_hv10_r2p_red_crypto_short_triggers_and_guards() -> None:
    """Iter 82 OKX3 dual CLV/body compression + vol>=1.0x red after 2d rally (crypto-only)."""
    base_dt = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    bars = [
        DailyBar(
            base_dt + timedelta(days=j),
            100.0,
            101.0,
            99.0,
            100.9 if j % 2 == 0 else 99.1,
            1000.0,
        )
        for j in range(35)
    ]
    # Last 4 setup bars: compressed body & CLV near midpoint, rising close so wb[-2].close > wb[-4].close
    bars.append(DailyBar(base_dt + timedelta(days=35), 99.8, 100.8, 98.8, 99.9, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=36), 100.0, 101.0, 99.0, 100.1, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=37), 100.1, 101.1, 99.1, 100.2, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=38), 100.3, 101.3, 99.3, 100.4, 1000.0))
    # Trigger bar: red, small body/CLV near 0, volume >= 1.0x
    trig = DailyBar(base_dt + timedelta(days=39), 100.5, 101.5, 99.5, 100.4, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_cb20_85_80_hv10_r2p_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cb20_85_80_hv10_r2p_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_cb20_85_80_hv10_r2p_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cb20_85_80_hv10_r2p_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_cb20_85_80_hv10_r2p_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_cb20_85_80_hv10_r2p_red_crypto_short in SWING_LAB_DETECTORS

    # Scope guard: strictly crypto perp on _SPBDMFUT (OKXEQ blocked!)
    assert detect_swing_cb20_85_80_hv10_r2p_red_crypto_short("AAPLPERPA", "AAPLPERPA_SPBDMFUT", sample) is None
    assert detect_swing_cb20_85_80_hv10_r2p_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    # Condition guards: low volume, green candle, no 2d rally
    assert detect_swing_cb20_85_80_hv10_r2p_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, trig.open, trig.high, trig.low, trig.close, 800.0)]
    ) is None
    assert detect_swing_cb20_85_80_hv10_r2p_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, 100.3, 101.5, 99.5, 100.5, 1100.0)]
    ) is None
    no_rally = [*bars[:-3], DailyBar(bars[-3].ts, 101.0, 102.0, 100.0, 101.1, 1000.0), bars[-2], bars[-1], trig]
    assert detect_swing_cb20_85_80_hv10_r2p_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", no_rally) is None


def test_clvc15_75_dry80_nr7_red_crypto_short_triggers_and_guards() -> None:
    """Iter 82 OKX3 pure CLV 5/15 <= 0.75 + dry vol <= 0.80x + red NR7 (crypto-only)."""
    base_dt = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)
    bars = [
        DailyBar(
            base_dt + timedelta(days=j),
            100.0,
            101.0,
            99.0,
            100.9 if j % 2 == 0 else 99.1,
            1000.0,
        )
        for j in range(35)
    ]
    bars.extend(DailyBar(base_dt + timedelta(days=j), 100.0, 101.0, 99.0, 100.05, 1000.0) for j in range(35, 39))
    trig = DailyBar(base_dt + timedelta(days=39), 100.1, 100.5, 99.6, 100.0, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_clvc15_75_dry80_nr7_red_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvc15_75_dry80_nr7_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_clvc15_75_dry80_nr7_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvc15_75_dry80_nr7_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_clvc15_75_dry80_nr7_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvc15_75_dry80_nr7_red_crypto_short in SWING_LAB_DETECTORS

    # Scope guard: OKXEQ blocked!
    assert detect_swing_clvc15_75_dry80_nr7_red_crypto_short("NVDAPERPA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_clvc15_75_dry80_nr7_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    # Condition guards: high volume, green NR7, non-NR7 wide bar
    assert detect_swing_clvc15_75_dry80_nr7_red_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, trig.open, trig.high, trig.low, trig.close, 950.0)]
    ) is None
    assert detect_swing_clvc15_75_dry80_nr7_red_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, 100.0, 100.5, 99.6, 100.1, 700.0)]
    ) is None
    assert detect_swing_clvc15_75_dry80_nr7_red_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(trig.ts, 100.3, 101.8, 98.8, 100.0, 700.0)]
    ) is None


def test_swing_oi_doi5_w45_p075_clvc80_maru_grn_long_triggers_and_guards() -> None:
    """Iter 82 SPBFUT +dOI5 Z45 >= +0.75 + CLV comp <= 0.80 + green marubozu LONG."""
    wd_dates = _weekdays(65)
    # Alternating high-variance CLV baseline, then 4 midpoint bars -> tight CLV std5/std20 <= 0.80
    bars = [
        DailyBar(
            wd_dates[j],
            100.0,
            101.0,
            99.0,
            100.9 if j % 2 == 0 else 99.1,
            1000.0,
        )
        for j in range(60)
    ]
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.05, 1000.0) for j in range(60, 64))
    # Trigger bar: green marubozu (bf >= 0.70, CLV ~ +0.8, still compressed vs oscillating 20d baseline)
    trig = DailyBar(wd_dates[64], 99.2, 101.0, 99.0, 100.9, 1000.0)
    sample = [*bars, trig]

    pos_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (1.03 ** (j - 57))) if j >= 58 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]

    cand = detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi5_w45_p075_clvc80_maru_grn_long"
    assert cand.direction == "long"
    assert "swing_oi_doi5_w45_p075_clvc80_maru_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi5_w45_p075_clvc80_maru_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi5_w45_p075_clvc80_maru_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards
    assert detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long("SRH7", "SRH7_SPBFUT", sample, []) is None
    # Red marubozu must NOT trigger
    assert detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[64], 100.9, 101.0, 99.0, 99.2, 1000.0)], pos_hist
    ) is None
    # Negative OI outflow must NOT trigger
    neg_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (0.97 ** (j - 57))) if j >= 58 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]
    assert detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long("SRH7", "SRH7_SPBFUT", sample, neg_hist) is None


def test_swing_ch160_bfc20_85_mstar_long_guards_and_parity() -> None:
    """Iter 83: VSA churn >= 1.60 + body-fraction compression <= 0.85 + morning star (TQBR LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    # Wide body baseline bars (bf ~ 0.80, range = 2.0, volume = 1000)
    bars = [
        DailyBar(wd_dates[j], 99.2, 101.0, 99.0, 100.8, 1000.0)
        for j in range(30)
    ]
    # Narrow body bars (bf ~ 0.25) to push bf_comp(5/20) <= 0.85
    bars.append(DailyBar(wd_dates[30], 100.0, 101.0, 99.0, 100.1, 1000.0))
    bars.append(DailyBar(wd_dates[31], 100.0, 101.0, 99.0, 100.1, 1000.0))
    # b2: strong red candle (range=2.0, body=1.2 -> bf=0.60, mid=100.0)
    b2 = DailyBar(wd_dates[32], 100.6, 101.0, 99.0, 99.4, 1000.0)
    # b1: small body candle (bf=0.10 <= 0.35)
    b1 = DailyBar(wd_dates[33], 99.5, 100.5, 98.5, 99.7, 1000.0)
    # Trigger: green morning star reclaim with small range=1.0 and high vol=1000 (churn = 1.0 / 0.5 = 2.0 >= 1.60)
    trig = DailyBar(wd_dates[34], 99.8, 100.6, 99.6, 100.3, 1000.0)
    sample = [*bars, b2, b1, trig]

    cand = detect_swing_ch160_bfc20_85_mstar_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ch160_bfc20_85_mstar_long"
    assert cand.direction == "long"
    assert "swing_ch160_bfc20_85_mstar_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ch160_bfc20_85_mstar_long" in SWING_SIGNAL_TYPES
    assert "swing_ch160_bfc20_85_mstar_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ch160_bfc20_85_mstar_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ch160_bfc20_85_mstar_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards
    assert detect_swing_ch160_bfc20_85_mstar_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_ch160_bfc20_85_mstar_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    # Low churn (vol=400 -> churn=0.8) must NOT trigger
    assert detect_swing_ch160_bfc20_85_mstar_long(
        "SBER", "SBER_TQBR", [*bars, b2, b1, DailyBar(wd_dates[34], 99.8, 100.6, 99.6, 100.3, 400.0)]
    ) is None
    # Red trigger must NOT trigger
    assert detect_swing_ch160_bfc20_85_mstar_long(
        "SBER", "SBER_TQBR", [*bars, b2, b1, DailyBar(wd_dates[34], 100.3, 100.6, 99.6, 99.8, 1000.0)]
    ) is None


def test_swing_cb15_75_90_hv10_red_grn_crypto_long_guards_and_parity() -> None:
    """Iter 83: dual 15d CLV/body compression + red-green reversal hv10 (crypto-only SPBDMFUT LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    dates = [base_dt + timedelta(days=j) for j in range(30)]
    # Oscillating CLV (+/-0.8) and wide bodies (0.8) for first 25 bars
    bars = [
        DailyBar(dates[j], 99.2, 101.0, 99.0, 100.8, 1000.0)
        if j % 2 == 0
        else DailyBar(dates[j], 100.8, 101.0, 99.0, 99.2, 1000.0)
        for j in range(25)
    ]
    # Next 3 bars: tight CLV (~0.0) & small body (0.1)
    bars.extend(DailyBar(dates[j], 100.0, 101.0, 99.0, 100.1, 1000.0) for j in range(25, 28))
    # prev: tiny red bar closing near midpoint (CLV = -0.1, bf = 0.1)
    prev = DailyBar(dates[28], 100.1, 101.0, 99.0, 99.9, 1000.0)
    # trig: tiny green bar closing above prev.close with vol >= 1.0x (CLV = +0.1, bf = 0.1)
    trig = DailyBar(dates[29], 99.95, 101.0, 99.0, 100.15, 1100.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_cb15_75_90_hv10_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cb15_75_90_hv10_red_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_cb15_75_90_hv10_red_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cb15_75_90_hv10_red_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_cb15_75_90_hv10_red_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_cb15_75_90_hv10_red_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_cb15_75_90_hv10_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope guards: OKXEQ / TQBR / SPBFUT must be rejected
    assert detect_swing_cb15_75_90_hv10_red_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_cb15_75_90_hv10_red_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_cb15_75_90_hv10_red_grn_crypto_long("SRH7", "SRH7_SPBFUT", sample) is None
    # Low volume (<1.0x) must NOT trigger
    assert detect_swing_cb15_75_90_hv10_red_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, prev, DailyBar(dates[29], 99.95, 101.0, 99.0, 100.15, 500.0)]
    ) is None


def test_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short_guards_and_parity() -> None:
    """Iter 83: -dOI7 Z60 <= -1.00 + dual CLV/body comp <= 0.85 + doji after 3d rally (SPBFUT SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 70:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    # Oscillating CLV (+/-0.8) & wide bodies (bf=0.8) for first 65 bars
    bars = [
        DailyBar(wd_dates[j], 99.2, 101.0, 99.0, 100.8, 1000.0)
        if j % 2 == 0
        else DailyBar(wd_dates[j], 100.8, 101.0, 99.0, 99.2, 1000.0)
        for j in range(65)
    ]
    # Next 4 bars: tight CLV & small body (bf=0.1), wb[-5] close = 100.0
    bars.append(DailyBar(wd_dates[65], 99.9, 101.0, 99.0, 100.0, 1000.0))
    bars.extend(DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.1, 1000.0) for j in range(66, 69))
    # Trigger: doji (bf=0.05 <= 0.30) with close=100.2 > wb[-5].close=100.0
    trig = DailyBar(wd_dates[69], 100.1, 101.2, 99.2, 100.2, 1000.0)
    sample = [*bars, trig]

    # Causal positioning history ending at t-1 with sharp 7d OI outflow
    pos_hist = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (0.96 ** (j - 58))) if j >= 59 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]

    cand = detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short"
    assert cand.direction == "short"
    assert "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope & condition guards
    assert detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    # Positive OI inflow must NOT trigger
    pos_inflow = [
        (
            dt.strftime("%Y-%m-%d"),
            int(100000 * (1.04 ** (j - 58))) if j >= 59 else 100000 + (j % 3) * 500,
            50.0,
            0,
        )
        for j, dt in enumerate(wd_dates[:-1])
    ]
    assert detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample, pos_inflow) is None
    # Wide body (not doji) must NOT trigger
    assert detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[69], 99.4, 101.2, 99.2, 101.0, 1000.0)], pos_hist
    ) is None


def test_swing_cr20_90_70_piercing_long_guards_and_parity() -> None:
    """Iter 84: dual 20d CLV/range compression + piercing line (TQBR LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    d = base_dt
    while len(wd_dates) < 35:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)
    # Wide oscillating bars (range=4.0, CLV +/-0.8)
    bars = [
        DailyBar(wd_dates[j], 98.4, 102.0, 98.0, 101.6, 1000.0)
        if j % 2 == 0
        else DailyBar(wd_dates[j], 101.6, 102.0, 98.0, 98.4, 1000.0)
        for j in range(30)
    ]
    # Next 3 bars: compressed range=1.0 and tight CLV (~0.0)
    bars.extend(DailyBar(wd_dates[j], 100.0, 100.5, 99.5, 100.05, 1000.0) for j in range(30, 33))
    # prev: red bar (o=100.4, c=99.6, mid=100.0, range=1.0)
    prev = DailyBar(wd_dates[33], 100.4, 100.5, 99.5, 99.6, 1000.0)
    # trig: piercing green bar (o=99.5 < 99.6, c=100.2 > 100.0 and < 100.4, range=1.0)
    trig = DailyBar(wd_dates[34], 99.5, 100.4, 99.4, 100.2, 1000.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_cr20_90_70_piercing_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cr20_90_70_piercing_long"
    assert cand.direction == "long"
    assert "swing_cr20_90_70_piercing_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cr20_90_70_piercing_long" in SWING_SIGNAL_TYPES
    assert "swing_cr20_90_70_piercing_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_cr20_90_70_piercing_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_cr20_90_70_piercing_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_cr20_90_70_piercing_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_cr20_90_70_piercing_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    # Close below midpoint of prev must NOT trigger
    assert detect_swing_cr20_90_70_piercing_long(
        "SBER", "SBER_TQBR", [*bars, prev, DailyBar(wd_dates[34], 99.5, 100.4, 99.4, 99.9, 1000.0)]
    ) is None


def test_swing_ch175_rngc20_85_hang_man_short_guards_and_parity() -> None:
    """Iter 84: VSA churn >= 1.75 + range comp <= 0.85 + hanging man after 5d rise (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    d = base_dt
    while len(wd_dates) < 35:
        if d.weekday() < 5:
            wd_dates.append(d)
        d += timedelta(days=1)
    # Wide baseline bars (range=2.0, vol=1000) drifting up near end
    bars = [
        DailyBar(wd_dates[j], 99.0 + j * 0.05, 100.0 + j * 0.05, 98.0 + j * 0.05, 99.5 + j * 0.05, 1000.0)
        for j in range(30)
    ]
    # Narrower bars (range=1.0, vol=1000) to compress rng_comp(5/20) <= 0.85
    bars.extend(
        DailyBar(wd_dates[j], 101.0, 101.5, 100.5, 101.2, 1000.0)
        for j in range(30, 34)
    )
    # Trigger: hanging man (range=1.0, lw=0.70, bf=0.20, close=101.4 > bars[-7].close=100.85)
    # churn = (1000/1000) / (1.0/1.8) = 1.80 >= 1.75
    trig = DailyBar(wd_dates[34], 101.2, 101.5, 100.5, 101.4, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_ch175_rngc20_85_hang_man_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ch175_rngc20_85_hang_man_short"
    assert cand.direction == "short"
    assert "swing_ch175_rngc20_85_hang_man_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ch175_rngc20_85_hang_man_short" in SWING_SIGNAL_TYPES
    assert "swing_ch175_rngc20_85_hang_man_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ch175_rngc20_85_hang_man_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ch175_rngc20_85_hang_man_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_ch175_rngc20_85_hang_man_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_ch175_rngc20_85_hang_man_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    # Low churn (vol=500) must NOT trigger
    assert detect_swing_ch175_rngc20_85_hang_man_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[34], 101.2, 101.5, 100.5, 101.4, 500.0)]
    ) is None


def test_swing_br20_90_90_dry80_bear_eng_crypto_short_guards_and_parity() -> None:
    """Iter 84: dual 20d body/range comp + dry-vol bearish engulfing (crypto-only SPBDMFUT SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    dates = [base_dt + timedelta(days=j) for j in range(30)]
    # Wide baseline bars (range=4.0, body=3.2 -> bf=0.80, vol=1000)
    bars = [
        DailyBar(dates[j], 98.4, 102.0, 98.0, 101.6, 1000.0)
        for j in range(25)
    ]
    # Narrow small-body bars (range=2.0, body=0.4 -> bf=0.20)
    bars.extend(DailyBar(dates[j], 100.0, 101.0, 99.0, 100.4, 1000.0) for j in range(25, 28))
    # prev: green bar (o=100.0, c=100.4, range=2.0)
    prev = DailyBar(dates[28], 100.0, 101.0, 99.0, 100.4, 1000.0)
    # trig: dry-vol bearish engulfing (o=100.6 >= 100.4, c=99.6 <= 100.0, bf=1.0/2.0=0.50 >= 0.40, vol=700 <= 800)
    trig = DailyBar(dates[29], 100.6, 101.0, 99.0, 99.6, 700.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_br20_90_90_dry80_bear_eng_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_br20_90_90_dry80_bear_eng_crypto_short"
    assert cand.direction == "short"
    assert "swing_br20_90_90_dry80_bear_eng_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_br20_90_90_dry80_bear_eng_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_br20_90_90_dry80_bear_eng_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_br20_90_90_dry80_bear_eng_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_br20_90_90_dry80_bear_eng_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    # Scope guards: OKXEQ / TQBR / SPBFUT must be rejected
    assert detect_swing_br20_90_90_dry80_bear_eng_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_br20_90_90_dry80_bear_eng_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_br20_90_90_dry80_bear_eng_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    # High volume (>0.80x) must NOT trigger
    assert detect_swing_br20_90_90_dry80_bear_eng_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, prev, DailyBar(dates[29], 100.6, 101.0, 99.0, 99.6, 1200.0)]
    ) is None


def test_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long_guards_and_parity() -> None:
    """Iter 85: dual 20d CLV/body comp + failed 3d-low breakdown green bar (crypto-only SPBDMFUT LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    dates = [base_dt + timedelta(days=j) for j in range(30)]
    bars = [
        DailyBar(dates[j], 98.5, 102.0, 98.0, 101.5, 1000.0)
        if j % 2 == 0
        else DailyBar(dates[j], 101.5, 102.0, 98.0, 98.5, 1000.0)
        for j in range(25)
    ]
    bars.extend(DailyBar(dates[j], 100.0, 101.0, 99.5, 100.2, 1000.0) for j in range(25, 29))
    trig = DailyBar(dates[29], 99.8, 100.5, 99.2, 100.1, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(dates[29], 99.8, 100.5, 99.2, 100.1, 2500.0)]
    ) is None


def test_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short_guards_and_parity() -> None:
    """Iter 85: non-dOI retail-vs-jur Z60 spread >= +1.50 + body/range comp + doji_r3p (SPBFUT SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars = [DailyBar(wd_dates[j], 98.4, 102.0, 98.0, 101.6, 1000.0) for j in range(25)]
    for idx, (o_, c_) in enumerate([(99.0, 99.3), (99.4, 99.7), (99.8, 100.1), (100.2, 100.5)]):
        bars.append(DailyBar(wd_dates[25 + idx], o_, c_ + 0.6, o_ - 0.6, c_, 1000.0))
    trig = DailyBar(wd_dates[29], 100.5, 101.3, 99.7, 100.6, 1000.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd_dates[29] - timedelta(days=110)
    while pcur < wd_dates[29]:
        if pcur.weekday() < 5:
            d_s = pcur.date().isoformat()
            pos_hist.append((d_s, 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    pos_hist[-1] = (last_d, 100000, 75.0, -5000)

    cand = detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short"
    assert cand.direction == "short"
    assert "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short(
        "SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 30.0, 25000)]
    assert detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[29], 100.0, 101.2, 99.8, 101.1, 1000.0)], pos_hist
    ) is None


def test_swing_gapc20_80_bf90_hv10_hang_man_short_guards_and_parity() -> None:
    """Iter 86: gap/body compression + hanging man after 5d rise on >=1.00x vol (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    # First 20 bars: large overnight gaps and large bodies; last 5 before trigger: tiny gaps and small bodies.
    bars: list[DailyBar] = []
    for j in range(20):
        prev_c = bars[-1].close if bars else 100.0
        o_ = prev_c + (2.0 if j % 2 == 0 else -2.0)
        c_ = o_ + (1.8 if j % 2 == 0 else -1.8)
        bars.append(DailyBar(wd_dates[j], o_, max(o_, c_) + 0.1, min(o_, c_) - 0.1, c_, 1000.0))
    for j in range(20, 26):
        prev_c = bars[-1].close
        o_ = prev_c + 0.05
        c_ = o_ + 0.10
        bars.append(DailyBar(wd_dates[j], o_, c_ + 0.6, o_ - 0.6, c_, 1000.0))
    # Hanging man after 5d rise: lw >= 0.50, bf <= 0.35, close > wb[-6].close, vol >= 1.0x avg20
    pc = bars[-1].close
    trig = DailyBar(wd_dates[26], pc, pc + 0.1, pc - 1.2, pc + 0.1, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_gapc20_80_bf90_hv10_hang_man_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_gapc20_80_bf90_hv10_hang_man_short"
    assert cand.direction == "short"
    assert "swing_gapc20_80_bf90_hv10_hang_man_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_gapc20_80_bf90_hv10_hang_man_short" in SWING_SIGNAL_TYPES
    assert "swing_gapc20_80_bf90_hv10_hang_man_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_gapc20_80_bf90_hv10_hang_man_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_gapc20_80_bf90_hv10_hang_man_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_gapc20_80_bf90_hv10_hang_man_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_gapc20_80_bf90_hv10_hang_man_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_gapc20_80_bf90_hv10_hang_man_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[26], pc, pc + 0.1, pc - 1.2, pc + 0.1, 500.0)]
    ) is None


def test_swing_kul20_m02_hv10_ib_red_crypto_short_guards_and_parity() -> None:
    """Iter 86: platykurtic 20d excess kurtosis <= -0.20 + red IB >=1.00x vol (crypto-only SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    # Alternating +/-3% returns create a bimodal (platykurtic, excess kurtosis ~ -2.0) distribution.
    c_prev = 100.0
    for j in range(25):
        c_now = c_prev * (1.03 if j % 2 == 0 else 0.97)
        o_ = c_prev
        h_ = max(o_, c_now) + 1.0
        lo_ = min(o_, c_now) - 1.0
        bars.append(DailyBar(base_dt + timedelta(days=j), o_, h_, lo_, c_now, 1000.0))
        c_prev = c_now
    prev = bars[-1]
    mid = 0.5 * (prev.high + prev.low)
    trig = DailyBar(base_dt + timedelta(days=25), mid + 0.3, prev.high - 0.1, prev.low + 0.1, mid - 0.3, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_kul20_m02_hv10_ib_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kul20_m02_hv10_ib_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_kul20_m02_hv10_ib_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_kul20_m02_hv10_ib_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_kul20_m02_hv10_ib_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_kul20_m02_hv10_ib_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_kul20_m02_hv10_ib_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_kul20_m02_hv10_ib_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_kul20_m02_hv10_ib_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_kul20_m02_hv10_ib_red_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_kul20_m02_hv10_ib_red_crypto_short(
        "BTCUSDPERPA",
        "BTCUSDPERPA_SPBDMFUT",
        [*bars, DailyBar(base_dt + timedelta(days=25), mid - 0.3, prev.high - 0.1, prev.low + 0.1, mid + 0.3, 1100.0)],
    ) is None


def test_swing_oi_jn60_p100_svip20_bull_eng_long_guards_and_parity() -> None:
    """Iter 86: non-dOI jur_net Z60 >= +1.00 + 5d signed vol imb >= +0.20 + bull engulfing (SPBFUT LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars = [DailyBar(wd_dates[j], 100.0, 101.0, 99.0, 100.0 + (0.2 if j % 2 == 0 else -0.2), 1000.0) for j in range(24)]
    for idx, (o_, c_, v_) in enumerate([(100.0, 100.5, 2000.0), (100.5, 101.0, 2000.0), (101.0, 101.5, 2000.0), (101.4, 100.9, 500.0)]):
        bars.append(DailyBar(wd_dates[24 + idx], o_, max(o_, c_) + 0.2, min(o_, c_) - 0.2, c_, v_))
    trig = DailyBar(wd_dates[28], 100.8, 102.0, 100.7, 101.8, 2500.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd_dates[28] - timedelta(days=110)
    while pcur < wd_dates[28]:
        if pcur.weekday() < 5:
            d_s = pcur.date().isoformat()
            pos_hist.append((d_s, 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    pos_hist[-1] = (last_d, 100000, 50.0, 25000)

    cand = detect_swing_oi_jn60_p100_svip20_bull_eng_long("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jn60_p100_svip20_bull_eng_long"
    assert cand.direction == "long"
    assert "swing_oi_jn60_p100_svip20_bull_eng_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_jn60_p100_svip20_bull_eng_long" in SWING_SIGNAL_TYPES
    assert "swing_oi_jn60_p100_svip20_bull_eng_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_jn60_p100_svip20_bull_eng_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jn60_p100_svip20_bull_eng_long("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_jn60_p100_svip20_bull_eng_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jn60_p100_svip20_bull_eng_long("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 50.0, -25000)]
    assert detect_swing_oi_jn60_p100_svip20_bull_eng_long("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_jn60_p100_svip20_bull_eng_long(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[28], 101.5, 101.6, 100.2, 100.3, 2500.0)], pos_hist
    ) is None


def test_swing_svi10_p35_dry85_piercing_long_guards_and_parity() -> None:
    """Iter 87: SVI10 >= +0.35 + dry <=0.85x vol + piercing line (TQBR LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        vol = 1000.0 if j < 15 else 2000.0
        step = 0.0 if j < 15 else 0.5
        if j == 24:
            # Previous bar red with small volume
            bars.append(DailyBar(wd_dates[j], px + 0.6, px + 0.7, px - 0.6, px - 0.5, 200.0))
            px = px - 0.5
        else:
            nx = px + step
            bars.append(DailyBar(wd_dates[j], px, max(px, nx) + 0.3, min(px, nx) - 0.3, nx, vol))
            px = nx
    # Piercing line: open < prev.close (103.5), close > midpoint (104.05) and < prev.open (104.6), dry vol <= 0.85*avg20
    prev = bars[-1]
    mid = 0.5 * (prev.open + prev.close)
    trig = DailyBar(wd_dates[25], prev.close - 0.2, mid + 0.3, prev.close - 0.3, mid + 0.2, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_svi10_p35_dry85_piercing_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svi10_p35_dry85_piercing_long"
    assert cand.direction == "long"
    assert "swing_svi10_p35_dry85_piercing_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svi10_p35_dry85_piercing_long" in SWING_SIGNAL_TYPES
    assert "swing_svi10_p35_dry85_piercing_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svi10_p35_dry85_piercing_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svi10_p35_dry85_piercing_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_svi10_p35_dry85_piercing_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_svi10_p35_dry85_piercing_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svi10_p35_dry85_piercing_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[25], prev.close - 0.2, mid + 0.3, prev.close - 0.3, mid + 0.2, 3000.0)]
    ) is None


def test_swing_kul20_m04_bf90_dry90_grn_red_crypto_short_guards_and_parity() -> None:
    """Iter 87: platykurtic 20d excess kurtosis <= -0.40 + body comp <= 0.90 + dry grn-red (crypto-only SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    c_prev = 100.0
    for j in range(25):
        c_now = c_prev * (1.03 if j % 2 == 0 else 0.97)
        if j < 20:
            # Large body ratio (~0.9) in prior 15-20 window
            o_ = c_prev
            h_ = max(o_, c_now) + 0.1
            lo_ = min(o_, c_now) - 0.1
        else:
            # Small body ratio (~0.25) in recent 4 bars before trigger
            o_ = c_prev
            h_ = max(o_, c_now) + 4.0
            lo_ = min(o_, c_now) - 4.0
        bars.append(DailyBar(base_dt + timedelta(days=j), o_, h_, lo_, c_now, 1000.0))
        c_prev = c_now
    # Ensure prev bar is green and trigger is red with small body and dry volume <= 0.90x avg20
    last_p = bars[-1]
    if last_p.close <= last_p.open:
        bars[-1] = DailyBar(last_p.ts, last_p.close - 0.5, last_p.high, last_p.low, last_p.close, 1000.0)
    trig = DailyBar(base_dt + timedelta(days=25), c_prev, c_prev + 5.0, c_prev - 5.0, c_prev * 0.97, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kul20_m04_bf90_dry90_grn_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_kul20_m04_bf90_dry90_grn_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_kul20_m04_bf90_dry90_grn_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_kul20_m04_bf90_dry90_grn_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), c_prev, c_prev + 5.0, c_prev - 5.0, c_prev * 0.97, 1500.0)]
    ) is None


def test_swing_acp05_20_dry90_maru_red_crypto_short_guards_and_parity() -> None:
    """Iter 87: positive lag-1 return autocorrelation >= +0.05 + dry red marubozu (crypto-only SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    # Smooth trend wave (up 5, down 5) yields strong positive lag-1 return autocorrelation.
    c_prev = 100.0
    for j in range(25):
        mult = 1.02 if (j // 5) % 2 == 0 else 0.98
        c_now = c_prev * mult
        bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, max(c_prev, c_now) + 0.3, min(c_prev, c_now) - 0.3, c_now, 1000.0))
        c_prev = c_now
    trig = DailyBar(base_dt + timedelta(days=25), c_prev, c_prev + 0.1, c_prev * 0.97 - 0.1, c_prev * 0.97, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_acp05_20_dry90_maru_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_acp05_20_dry90_maru_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_acp05_20_dry90_maru_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_acp05_20_dry90_maru_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_acp05_20_dry90_maru_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_acp05_20_dry90_maru_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_acp05_20_dry90_maru_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:]
    )
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_acp05_20_dry90_maru_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_acp05_20_dry90_maru_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_acp05_20_dry90_maru_red_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_acp05_20_dry90_maru_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), c_prev, c_prev + 0.1, c_prev * 0.97 - 0.1, c_prev * 0.97, 1500.0)]
    ) is None


def test_swing_oi_jn60_p075_ud10_ge125_shoot_short_guards_and_parity() -> None:
    """Iter 87: non-dOI jur_net Z60 >= +0.75 + 10d up/down vol >= 1.25 + shooting star (SPBFUT SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j >= 16:
            # Mostly up-volume days so 10d up/down volume ratio >> 1.25
            vol = 2000.0 if j % 3 != 0 else 500.0
            nx = px + (0.4 if j % 3 != 0 else -0.2)
        else:
            vol = 1000.0
            nx = px + (0.1 if j % 2 == 0 else -0.1)
        bars.append(DailyBar(wd_dates[j], px, max(px, nx) + 0.2, min(px, nx) - 0.2, nx, vol))
        px = nx
    # Shooting star: uw >= 0.50, bf <= 0.35, lw <= 0.20
    trig = DailyBar(wd_dates[25], px, px + 2.0, px - 0.1, px + 0.2, 1000.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd_dates[25] - timedelta(days=110)
    while pcur < wd_dates[25]:
        if pcur.weekday() < 5:
            d_s = pcur.date().isoformat()
            pos_hist.append((d_s, 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    pos_hist[-1] = (last_d, 100000, 50.0, 25000)

    cand = detect_swing_oi_jn60_p075_ud10_ge125_shoot_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jn60_p075_ud10_ge125_shoot_short"
    assert cand.direction == "short"
    assert "swing_oi_jn60_p075_ud10_ge125_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_jn60_p075_ud10_ge125_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_jn60_p075_ud10_ge125_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_jn60_p075_ud10_ge125_shoot_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jn60_p075_ud10_ge125_shoot_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_jn60_p075_ud10_ge125_shoot_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jn60_p075_ud10_ge125_shoot_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 50.0, -25000)]
    assert detect_swing_oi_jn60_p075_ud10_ge125_shoot_short("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_jn60_p075_ud10_ge125_shoot_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[25], px, px + 0.1, px - 2.0, px - 0.1, 1000.0)], pos_hist
    ) is None


def test_swing_svi20_p45_dry95_cc90_bear_eng_short_guards_and_parity() -> None:
    """Iter 88: SVI20 >= +0.45 + CLV comp <= 0.90 + dry bearish engulfing (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            # High CLV variance (alternating close near high/low) with steady up-volume
            nx = px + 0.4
            if j % 2 == 0:
                bars.append(DailyBar(wd_dates[j], px, nx + 0.05, px - 2.0, nx, 2000.0))
            else:
                bars.append(DailyBar(wd_dates[j], px, nx + 2.0, px - 0.05, nx, 2000.0))
            px = nx
        else:
            # Tight CLV variance near midpoint on recent bars, last prior bar green
            nx = px + (0.6 if j == 24 else 0.3)
            bars.append(DailyBar(wd_dates[j], px, nx + 1.0, px - 1.0, nx, 2000.0))
            px = nx
    prev = bars[-1]
    # Dry bearish engulfing: open >= prev.close, close <= prev.open, vol <= 0.95*avg20
    trig = DailyBar(wd_dates[25], prev.close + 0.2, prev.close + 1.2, prev.open - 1.2, prev.open - 0.2, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_svi20_p45_dry95_cc90_bear_eng_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svi20_p45_dry95_cc90_bear_eng_short"
    assert cand.direction == "short"
    assert "swing_svi20_p45_dry95_cc90_bear_eng_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svi20_p45_dry95_cc90_bear_eng_short" in SWING_SIGNAL_TYPES
    assert "swing_svi20_p45_dry95_cc90_bear_eng_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svi20_p45_dry95_cc90_bear_eng_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svi20_p45_dry95_cc90_bear_eng_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_svi20_p45_dry95_cc90_bear_eng_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_svi20_p45_dry95_cc90_bear_eng_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svi20_p45_dry95_cc90_bear_eng_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[25], prev.close + 0.2, prev.close + 1.2, prev.open - 1.2, prev.open - 0.2, 4000.0)]
    ) is None


def test_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long_guards_and_parity() -> None:
    """Iter 88: 25d CLV skew >= +0.30 + body comp <= 0.90 + dry doji after 3d dip (crypto-only LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(30):
        if j < 25:
            # Mostly negative CLV (~-0.6) with periodic strong positive CLV (+1.0) => positive skewness!
            if j % 5 == 0:
                bars.append(DailyBar(base_dt + timedelta(days=j), px - 0.8, px, px - 1.0, px, 1000.0))
            else:
                bars.append(DailyBar(base_dt + timedelta(days=j), px + 0.8, px + 1.0, px, px + 0.2, 1000.0))
        else:
            # Smaller body ratio in last 4 prior bars + declining close so last.close < wb[-4].close
            px_n = px - 0.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 2.0, px_n - 2.0, px_n, 1000.0))
            px = px_n
    trig = DailyBar(base_dt + timedelta(days=30), px, px + 2.0, px - 0.1, px - 0.05, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long"
    assert cand.direction == "long"
    assert "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=30), px, px + 2.0, px - 0.1, px - 0.05, 2000.0)]
    ) is None


def test_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short_guards_and_parity() -> None:
    """Iter 88: platykurtic 20d excess kurtosis <= 0 + CLV comp <= 0.90 + dry doji25 after 3d rally (crypto-only SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    c_prev = 100.0
    for j in range(25):
        if j < 20:
            c_now = c_prev * (1.03 if j % 2 == 0 else 0.97)
            if j % 2 == 0:
                bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, c_now + 0.05, c_prev - 2.5, c_now, 1000.0))
            else:
                bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, c_prev + 2.5, c_now - 0.05, c_now, 1000.0))
        else:
            c_now = c_prev * 1.02
            bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, c_now + 2.0, c_prev - 2.0, c_now, 1000.0))
        c_prev = c_now
    trig = DailyBar(base_dt + timedelta(days=25), c_prev, c_prev + 2.5, c_prev - 2.5, c_prev + 0.5, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short"
    assert cand.direction == "short"
    assert "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), c_prev, c_prev + 2.5, c_prev - 2.5, c_prev + 0.5, 2000.0)]
    ) is None


def test_swing_acp10_20_rc90_dry90_hang_man_crypto_short_guards_and_parity() -> None:
    """Iter 88: AC1(20) >= +0.10 + rng comp <= 0.90 + dry hanging man after 5d rally (crypto-only SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    c_prev = 100.0
    for j in range(26):
        if j < 21:
            mult = 1.02 if (j // 5) % 2 == 0 else 0.98
            c_now = c_prev * mult
            bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, max(c_prev, c_now) + 2.5, min(c_prev, c_now) - 2.5, c_now, 1000.0))
        else:
            c_now = c_prev * 1.01
            bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, c_now + 0.6, c_prev - 0.6, c_now, 1000.0))
        c_prev = c_now
    trig = DailyBar(base_dt + timedelta(days=26), c_prev, c_prev + 0.3, c_prev - 2.5, c_prev + 0.2, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_acp10_20_rc90_dry90_hang_man_crypto_short"
    assert cand.direction == "short"
    assert "swing_acp10_20_rc90_dry90_hang_man_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_acp10_20_rc90_dry90_hang_man_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_acp10_20_rc90_dry90_hang_man_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=26), c_prev, c_prev + 0.3, c_prev - 2.5, c_prev + 0.2, 2000.0)]
    ) is None


def test_swing_oi_ls60_m150_ud20_ge135_maru_grn_long_guards_and_parity() -> None:
    """Iter 88: non-dOI lspread Z60 <= -1.50 + 20d up/down vol >= 1.35 + bullish marubozu (SPBFUT LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        vol = 2000.0 if j % 3 != 0 else 500.0
        nx = px + (0.4 if j % 3 != 0 else -0.2)
        bars.append(DailyBar(wd_dates[j], px, max(px, nx) + 0.2, min(px, nx) - 0.2, nx, vol))
        px = nx
    trig = DailyBar(wd_dates[25], px, px + 2.1, px - 0.05, px + 2.0, 2000.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd_dates[25] - timedelta(days=110)
    while pcur < wd_dates[25]:
        if pcur.weekday() < 5:
            d_s = pcur.date().isoformat()
            pos_hist.append((d_s, 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    # retail low (-Z), jur_net high (+Z) => lspread = rz - jz << -1.50
    pos_hist[-1] = (last_d, 100000, 40.0, 25000)

    cand = detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_ls60_m150_ud20_ge135_maru_grn_long"
    assert cand.direction == "long"
    assert "swing_oi_ls60_m150_ud20_ge135_maru_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_ls60_m150_ud20_ge135_maru_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_oi_ls60_m150_ud20_ge135_maru_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 60.0, -25000)]
    assert detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[25], px + 2.0, px + 2.1, px - 0.05, px, 2000.0)], pos_hist
    ) is None


def test_swing_clvs10_m20_hv10_cc90_brk5_grn_long_guards_and_parity() -> None:
    """Iter 89: 10d depressed CLV mean <= -0.20 + CLV comp <= 0.90 + hv10 green 5d breakout (TQBR LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 15:
            # High CLV variance (alternating close near high and near low)
            if j % 2 == 0:
                bars.append(DailyBar(wd_dates[j], px, px + 2.0, px - 0.05, px + 1.9, 1000.0))
            else:
                bars.append(DailyBar(wd_dates[j], px, px + 0.05, px - 2.0, px - 1.9, 1000.0))
        elif j < 20:
            # Negative CLV with spread so std20 stays high while mean CLV10 <= -0.20
            bars.append(DailyBar(wd_dates[j], px, px + 2.0, px - 0.5, px - 0.2, 1000.0))
        else:
            # Tight negative CLV (constant ~ -0.60) => low std5 & mean CLV10 <= -0.20
            bars.append(DailyBar(wd_dates[j], px, px + 1.6, px - 0.4, px - 0.0, 1000.0))
    # High-volume green breakout above max high of prior 5 bars (px + 1.6)
    trig = DailyBar(wd_dates[25], px + 0.5, px + 2.5, px + 0.4, px + 2.3, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvs10_m20_hv10_cc90_brk5_grn_long"
    assert cand.direction == "long"
    assert "swing_clvs10_m20_hv10_cc90_brk5_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvs10_m20_hv10_cc90_brk5_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_clvs10_m20_hv10_cc90_brk5_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[25], px + 0.5, px + 2.5, px + 0.4, px + 2.3, 500.0)]
    ) is None


def test_swing_svi25_p30_dry80_gc85_dc_short_guards_and_parity() -> None:
    """Iter 89: SVI25 >= +0.30 + gap compression <= 0.85 + dry dark cloud cover (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 40:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(30):
        # Earlier bars have larger open gaps, last 4 prior bars have near-zero gaps; steady up closes => SVI25 >> 0.30
        op = px + (2.0 if j < 25 else 0.0)
        cl = op + (0.6 if j == 29 else 0.3)
        bars.append(DailyBar(wd_dates[j], op, cl + 0.5, min(op, cl) - 0.5, cl, 2000.0))
        px = cl
    prev = bars[-1]
    mid_prev = (prev.open + prev.close) / 2.0
    # Dark cloud cover: open > prev.close (tiny gap to keep gc_ratio <= 0.85), close below midpoint & above prev.open, vol <= 0.80*avg20
    trig = DailyBar(wd_dates[30], prev.close + 0.1, prev.close + 0.8, prev.open - 0.2, (prev.open + mid_prev) / 2.0, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_svi25_p30_dry80_gc85_dc_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svi25_p30_dry80_gc85_dc_short"
    assert cand.direction == "short"
    assert "swing_svi25_p30_dry80_gc85_dc_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svi25_p30_dry80_gc85_dc_short" in SWING_SIGNAL_TYPES
    assert "swing_svi25_p30_dry80_gc85_dc_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svi25_p30_dry80_gc85_dc_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svi25_p30_dry80_gc85_dc_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_svi25_p30_dry80_gc85_dc_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_svi25_p30_dry80_gc85_dc_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svi25_p30_dry80_gc85_dc_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd_dates[30], prev.close + 0.1, prev.close + 0.8, prev.open - 0.2, (prev.open + mid_prev) / 2.0, 3000.0)]
    ) is None


def test_swing_acp20_30_doji_r3n_crypto_long_guards_and_parity() -> None:
    """Iter 89: AC1(30) >= +0.20 + doji after 3d dip (crypto-only LONG, no vol/comp filters)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    c_prev = 100.0
    for j in range(32):
        # Wave of 6 up / 6 down gives strong positive lag-1 autocorrelation; ends sloping down for 3d dip.
        mult = 1.02 if (j // 6) % 2 == 0 else 0.98
        c_now = c_prev * mult
        bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, max(c_prev, c_now) + 0.4, min(c_prev, c_now) - 0.4, c_now, 1000.0))
        c_prev = c_now
    trig = DailyBar(base_dt + timedelta(days=32), c_prev, c_prev + 1.5, c_prev - 1.5, c_prev - 0.1, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_acp20_30_doji_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_acp20_30_doji_r3n_crypto_long"
    assert cand.direction == "long"
    assert "swing_acp20_30_doji_r3n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_acp20_30_doji_r3n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_acp20_30_doji_r3n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_acp20_30_doji_r3n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_acp20_30_doji_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_acp20_30_doji_r3n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_acp20_30_doji_r3n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_acp20_30_doji_r3n_crypto_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_acp15_30_dry95_bf90_red_grn_crypto_long_guards_and_parity() -> None:
    """Iter 89: AC1(30) >= +0.15 + body comp <= 0.90 + dry green reversal after red (crypto-only LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    c_prev = 100.0
    for j in range(32):
        mult = 1.02 if (j // 6) % 2 == 0 else 0.98
        c_now = c_prev * mult
        # Earlier bars have full bodies, recent 4 prior bars have small bodies with larger wicks => bf_ratio <= 0.90
        pad = 0.05 if j < 28 else 3.0
        bars.append(DailyBar(base_dt + timedelta(days=j), c_prev, max(c_prev, c_now) + pad, min(c_prev, c_now) - pad, c_now, 1000.0))
        c_prev = c_now
    trig = DailyBar(base_dt + timedelta(days=32), c_prev, c_prev + 3.0, c_prev - 3.0, c_prev + 0.5, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_acp15_30_dry95_bf90_red_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_acp15_30_dry95_bf90_red_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_acp15_30_dry95_bf90_red_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_acp15_30_dry95_bf90_red_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=32), c_prev, c_prev + 3.0, c_prev - 3.0, c_prev + 0.5, 2000.0)]
    ) is None


def test_swing_oi_ls60_p100_ud20_ge135_out_grn_long_guards_and_parity() -> None:
    """Iter 89: non-dOI lspread Z60 >= +1.00 + 20d up/down vol >= 1.35 + green outside bar (SPBFUT LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        vol = 2000.0 if j % 3 != 0 else 500.0
        nx = px + (0.4 if j % 3 != 0 else -0.2)
        bars.append(DailyBar(wd_dates[j], px, max(px, nx) + 0.2, min(px, nx) - 0.2, nx, vol))
        px = nx
    prev = bars[-1]
    trig = DailyBar(wd_dates[25], prev.low + 0.1, prev.high + 0.8, prev.low - 0.8, prev.high + 0.5, 2000.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd_dates[25] - timedelta(days=110)
    while pcur < wd_dates[25]:
        if pcur.weekday() < 5:
            d_s = pcur.date().isoformat()
            pos_hist.append((d_s, 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    # retail high (+Z), jur_net low (-Z) => lspread = rz - jz >> +1.00
    pos_hist[-1] = (last_d, 100000, 60.0, -5000)

    cand = detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_ls60_p100_ud20_ge135_out_grn_long"
    assert cand.direction == "long"
    assert "swing_oi_ls60_p100_ud20_ge135_out_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_ls60_p100_ud20_ge135_out_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_oi_ls60_p100_ud20_ge135_out_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 40.0, 25000)]
    assert detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[25], prev.high + 0.5, prev.high + 0.8, prev.low - 0.8, prev.low + 0.1, 2000.0)], pos_hist
    ) is None


def test_swing_clvs10_m20_dry80_rc90_dc_short_guards_and_parity() -> None:
    """Iter 90: mean CLV(10) <= -0.20 + range comp <= 0.90 + dry Dark Cloud Cover (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd: list[datetime] = []
    cur = base_dt
    while len(wd) < 35:
        if cur.weekday() < 5:
            wd.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    for j in range(25):
        hi = 106.0 if j < 21 else 102.0
        lo = 98.0
        cl = 98.5 if j < 24 else 101.8
        op = 101.0 if j < 24 else 99.0
        bars.append(DailyBar(wd[j], op, hi, lo, cl, 1000.0))
    trig = DailyBar(wd[25], 102.1, 102.2, 99.1, 99.3, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_clvs10_m20_dry80_rc90_dc_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvs10_m20_dry80_rc90_dc_short"
    assert cand.direction == "short"
    assert "swing_clvs10_m20_dry80_rc90_dc_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvs10_m20_dry80_rc90_dc_short" in SWING_SIGNAL_TYPES
    assert "swing_clvs10_m20_dry80_rc90_dc_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvs10_m20_dry80_rc90_dc_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_clvs10_m20_dry80_rc90_dc_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_clvs10_m20_dry80_rc90_dc_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_clvs10_m20_dry80_rc90_dc_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_clvs10_m20_dry80_rc90_dc_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd[25], 102.1, 102.2, 99.1, 99.3, 1500.0)]
    ) is None
    sat_trig = DailyBar(datetime(2026, 7, 11, tzinfo=UTC), 102.1, 102.2, 99.1, 99.3, 600.0)
    assert detect_swing_clvs10_m20_dry80_rc90_dc_short("SBER", "SBER_TQBR", [*bars, sat_trig]) is None


def test_swing_kt15_m50_dry80_cc90_out_grn_long_guards_and_parity() -> None:
    """Iter 90: Kendall tau-b(15) <= -0.50 + CLV comp <= 0.90 + dry bullish outside bar (TQBR LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd: list[datetime] = []
    cur = base_dt
    while len(wd) < 35:
        if cur.weekday() < 5:
            wd.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    for j in range(25):
        c_now = 130.0 - j * 1.2
        if j < 21:
            hi, lo = c_now + 3.0, c_now - 0.5
            cl_off = 2.8 if j % 2 == 0 else -0.3
            c_use = c_now + cl_off - 1.0
            op = c_use - 0.1
            bars.append(DailyBar(wd[j], op, max(hi, c_use, op) + 0.1, min(lo, c_use, op) - 0.1, c_use, 1000.0))
        else:
            bars.append(DailyBar(wd[j], c_now - 0.2, c_now + 1.5, c_now - 1.5, c_now, 1000.0))
    prev = bars[-1]
    trig = DailyBar(wd[25], prev.low + 0.2, prev.high + 0.6, prev.low - 0.6, prev.low + 0.8, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_kt15_m50_dry80_cc90_out_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_kt15_m50_dry80_cc90_out_grn_long"
    assert cand.direction == "long"
    assert "swing_kt15_m50_dry80_cc90_out_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_kt15_m50_dry80_cc90_out_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_kt15_m50_dry80_cc90_out_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_kt15_m50_dry80_cc90_out_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_kt15_m50_dry80_cc90_out_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_kt15_m50_dry80_cc90_out_grn_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_kt15_m50_dry80_cc90_out_grn_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_kt15_m50_dry80_cc90_out_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd[25], prev.low + 0.2, prev.high + 0.6, prev.low - 0.6, prev.low + 0.8, 1500.0)]
    ) is None
    assert detect_swing_kt15_m50_dry80_cc90_out_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd[25], prev.low + 0.8, prev.high + 0.6, prev.low - 0.6, prev.low + 0.2, 600.0)]
    ) is None


def test_swing_clvs10_m20_rc90_doji25_r3n_crypto_long_guards_and_parity() -> None:
    """Iter 90: 2-factor mean CLV(10) <= -0.20 + range comp <= 0.90 + doji25 after 3d dip (crypto-only LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        hi = 112.0 if j < 21 else 104.0
        lo = 100.0 if j < 22 else 99.0 - (j - 22) * 0.5
        cl = lo + 0.6
        op = lo + 1.0
        bars.append(DailyBar(base_dt + timedelta(days=j), op, hi, lo, cl, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 97.5, 100.0, 96.0, 97.3, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvs10_m20_rc90_doji25_r3n_crypto_long"
    assert cand.direction == "long"
    assert "swing_clvs10_m20_rc90_doji25_r3n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvs10_m20_rc90_doji25_r3n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_clvs10_m20_rc90_doji25_r3n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), 99.5, 100.0, 96.0, 96.2, 1200.0)]
    ) is None


def test_swing_oi_jn60_p100_ud20_le80_hi5_fail_short_guards_and_parity() -> None:
    """Iter 90: non-dOI jur_net Z60 >= +1.00 + 20d up/down vol <= 0.80 + hi5_fail (SPBFUT SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = base_dt
    while len(wd_dates) < 35:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        is_up = j % 3 == 0
        vol = 500.0 if is_up else 2000.0
        nx = px + (0.2 if is_up else -0.3)
        bars.append(DailyBar(wd_dates[j], px, max(px, nx) + 0.3, min(px, nx) - 0.3, nx, vol))
        px = nx
    hi5 = max(b.high for b in bars[-5:])
    trig = DailyBar(wd_dates[25], hi5 - 0.1, hi5 + 0.6, hi5 - 0.8, hi5 - 0.5, 2000.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd_dates[25] - timedelta(days=130)
    while pcur < wd_dates[25]:
        if pcur.weekday() < 5:
            d_s = pcur.date().isoformat()
            pos_hist.append((d_s, 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    pos_hist[-1] = (last_d, 100000, 50.0, 25000)

    cand = detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_jn60_p100_ud20_le80_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_oi_jn60_p100_ud20_le80_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_jn60_p100_ud20_le80_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_jn60_p100_ud20_le80_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None
    assert cand_120.entry_mid == cand.entry_mid

    assert detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 50.0, -10000)]
    assert detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd_dates[25], hi5 - 0.1, hi5 + 0.6, hi5 - 0.8, hi5 + 0.4, 2000.0)], pos_hist
    ) is None


def test_swing_svi25_p40_hv09_gc80_hi5_fail_short_guards_and_parity() -> None:
    """Iter 91: SVI25 >= +0.40 + gap compression <= 0.80 + hv09 hi5_fail (TQBR SHORT)."""
    wd = _weekdays(36)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(30):
        # Big gaps early, tiny gaps in last 5 bars; steady up-closes for high SVI25
        gap = 3.0 if j < 24 else 0.0
        op = px + gap if j % 2 == 0 else px - gap
        cl = px + 0.5
        if j >= 25:
            op = px
            cl = px + 0.4
        hi = max(op, cl) + 0.6
        lo = min(op, cl) - 0.4
        bars.append(DailyBar(wd[j], op, hi, lo, cl, 1000.0))
        px = cl
    hi5 = max(b.high for b in bars[-5:])
    trig = DailyBar(wd[30], hi5 - 0.1, hi5 + 0.5, hi5 - 1.2, hi5 - 0.7, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_svi25_p40_hv09_gc80_hi5_fail_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svi25_p40_hv09_gc80_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_svi25_p40_hv09_gc80_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svi25_p40_hv09_gc80_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_svi25_p40_hv09_gc80_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svi25_p40_hv09_gc80_hi5_fail_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svi25_p40_hv09_gc80_hi5_fail_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svi25_p40_hv09_gc80_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_svi25_p40_hv09_gc80_hi5_fail_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svi25_p40_hv09_gc80_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd[30], hi5 - 0.1, hi5 + 0.5, hi5 - 1.2, hi5 - 0.7, 500.0)]
    ) is None
    sat = DailyBar(datetime(2026, 7, 11, tzinfo=UTC), hi5 - 0.1, hi5 + 0.5, hi5 - 1.2, hi5 - 0.7, 1100.0)
    assert detect_swing_svi25_p40_hv09_gc80_hi5_fail_short("SBER", "SBER_TQBR", [*bars, sat]) is None


def test_swing_pf15_ge65_dry80_rc90_hi10_fail_short_guards_and_parity() -> None:
    """Iter 91: up-day frac15 >= 0.65 + range coil <= 0.90 + dry hi10_fail (TQBR SHORT)."""
    wd = _weekdays(35)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(28):
        cl = px + 0.3
        spread = 3.0 if j < 22 else 0.8
        op = px
        bars.append(DailyBar(wd[j], op, cl + spread, px - spread, cl, 1000.0))
        px = cl
    hi10 = max(b.high for b in bars[-10:])
    trig = DailyBar(wd[28], hi10 - 0.1, hi10 + 0.4, hi10 - 1.2, hi10 - 0.8, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_pf15_ge65_dry80_rc90_hi10_fail_short"
    assert cand.direction == "short"
    assert "swing_pf15_ge65_dry80_rc90_hi10_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_pf15_ge65_dry80_rc90_hi10_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_pf15_ge65_dry80_rc90_hi10_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd[28], hi10 - 0.1, hi10 + 0.4, hi10 - 1.2, hi10 - 0.8, 1200.0)]
    ) is None
    sat = DailyBar(datetime(2026, 7, 11, tzinfo=UTC), hi10 - 0.1, hi10 + 0.4, hi10 - 1.2, hi10 - 0.8, 600.0)
    assert detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short("SBER", "SBER_TQBR", [*bars, sat]) is None


def test_swing_sr20_p75_hv10_doji25_r3n_crypto_long_guards_and_parity() -> None:
    """Iter 91: Spearman rho(20) >= +0.75 + hv10 + doji25 after 3d pullback (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        cl = 100.0 + j * 1.0 if j < 22 else 121.0 - (j - 21) * 0.4
        bars.append(DailyBar(base_dt + timedelta(days=j), cl - 0.3, cl + 1.0, cl - 1.0, cl, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 118.2, 119.5, 117.0, 118.4, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_sr20_p75_hv10_doji25_r3n_crypto_long"
    assert cand.direction == "long"
    assert "swing_sr20_p75_hv10_doji25_r3n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_sr20_p75_hv10_doji25_r3n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_sr20_p75_hv10_doji25_r3n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), 118.2, 119.5, 117.0, 118.4, 500.0)]
    ) is None


def test_swing_rz20_m10_hang_man_crypto_short_guards_and_parity() -> None:
    """Iter 91: runs_z(20) <= -1.00 + hanging man after 5d rise (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        step = -0.5 if j < 14 else 0.8
        cl = px + step
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.5, min(px, cl) - 0.5, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 0.3, px - 2.0, px + 0.2, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_rz20_m10_hang_man_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rz20_m10_hang_man_crypto_short"
    assert cand.direction == "short"
    assert "swing_rz20_m10_hang_man_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rz20_m10_hang_man_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_rz20_m10_hang_man_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rz20_m10_hang_man_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rz20_m10_hang_man_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rz20_m10_hang_man_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rz20_m10_hang_man_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_rz20_m10_hang_man_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 2.0, px - 0.2, px + 1.8, 1000.0)]
    ) is None


def test_swing_oi_ls60_m150_svi15_m30_maru_red_short_guards_and_parity() -> None:
    """Iter 91: non-dOI lspread60 <= -1.50 + SVI15 <= -0.30 + red marubozu (SPBFUT SHORT)."""
    wd = _weekdays(35)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        nx = px - 0.4
        bars.append(DailyBar(wd[j], px, px + 0.2, nx - 0.2, nx, 1000.0))
        px = nx
    trig = DailyBar(wd[25], px, px + 0.1, px - 2.1, px - 2.0, 1200.0)
    sample = [*bars, trig]

    pos_hist: list[tuple[str, int, float, int]] = []
    pcur = wd[25] - timedelta(days=130)
    while pcur < wd[25]:
        if pcur.weekday() < 5:
            pos_hist.append((pcur.date().isoformat(), 100000, 50.0 + (len(pos_hist) % 3 - 1) * 1.0, 10000 + (len(pos_hist) % 3 - 1) * 100))
        pcur += timedelta(days=1)
    last_d = pos_hist[-1][0]
    pos_hist[-1] = (last_d, 100000, 40.0, 25000)

    cand = detect_swing_oi_ls60_m150_svi15_m30_maru_red_short("SRH7", "SRH7_SPBFUT", sample, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_ls60_m150_svi15_m30_maru_red_short"
    assert cand.direction == "short"
    assert "swing_oi_ls60_m150_svi15_m30_maru_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_ls60_m150_svi15_m30_maru_red_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_ls60_m150_svi15_m30_maru_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_ls60_m150_svi15_m30_maru_red_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_ls60_m150_svi15_m30_maru_red_short("SRH7", "SRH7_SPBFUT", sample[-120:], pos_hist)
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_oi_ls60_m150_svi15_m30_maru_red_short("SBER", "SBER_TQBR", sample, pos_hist) is None
    assert detect_swing_oi_ls60_m150_svi15_m30_maru_red_short("SRH7", "SRH7_SPBFUT", sample, []) is None
    pos_opp = [*pos_hist[:-1], (last_d, 100000, 60.0, -10000)]
    assert detect_swing_oi_ls60_m150_svi15_m30_maru_red_short("SRH7", "SRH7_SPBFUT", sample, pos_opp) is None
    assert detect_swing_oi_ls60_m150_svi15_m30_maru_red_short(
        "SRH7", "SRH7_SPBFUT", [*bars, DailyBar(wd[25], px - 2.0, px + 0.1, px - 2.1, px, 1200.0)], pos_hist
    ) is None


def test_swing_amiz30_ge15_gc80_dc_short_guards_and_parity() -> None:
    """Iter 92: log-Amihud Z30 >= +1.50 + gap compression <= 0.80 + Dark Cloud Cover (TQBR SHORT)."""
    wd = _weekdays(42)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(34):
        op = px + (2.0 if j < 28 else 0.05) * (1.0 if j % 2 == 0 else -1.0)
        cl = op + 0.2
        vol = 10000.0
        bars.append(DailyBar(wd[j], op, max(op, cl) + 0.5, min(op, cl) - 0.5, cl, vol))
        px = cl
    prev = DailyBar(wd[34], px - 0.2, px + 1.2, px - 0.4, px + 1.0, 10000.0)
    trig = DailyBar(wd[35], px + 1.2, px + 1.4, px - 0.1, px + 0.1, 150.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_amiz30_ge15_gc80_dc_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_amiz30_ge15_gc80_dc_short"
    assert cand.direction == "short"
    assert "swing_amiz30_ge15_gc80_dc_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_amiz30_ge15_gc80_dc_short" in SWING_SIGNAL_TYPES
    assert "swing_amiz30_ge15_gc80_dc_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_amiz30_ge15_gc80_dc_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_amiz30_ge15_gc80_dc_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_amiz30_ge15_gc80_dc_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_amiz30_ge15_gc80_dc_short(
        "SBER", "SBER_TQBR", [*bars, prev, DailyBar(wd[35], px + 1.2, px + 1.4, px - 0.1, px + 0.1, 500000.0)]
    ) is None
    sat = DailyBar(datetime(2026, 7, 11, tzinfo=UTC), px + 1.2, px + 1.4, px - 0.1, px + 0.1, 150.0)
    assert detect_swing_amiz30_ge15_gc80_dc_short("SBER", "SBER_TQBR", [*bars, prev, sat]) is None


def test_swing_pf20_le30_dry80_rc90_shoot_short_guards_and_parity() -> None:
    """Iter 92: up-day fraction(20) <= 30% + dry vol <= 0.80x + range coil <= 0.90 + shooting star (TQBR SHORT)."""
    wd = _weekdays(35)
    bars: list[DailyBar] = []
    px = 120.0
    for j in range(25):
        rng_h = 3.0 if j < 20 else 1.0
        cl = px - 0.4
        bars.append(DailyBar(wd[j], px, px + rng_h * 0.5, cl - rng_h * 0.5, cl, 1000.0))
        px = cl
    trig = DailyBar(wd[25], px, px + 1.2, px - 0.1, px - 0.05, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_pf20_le30_dry80_rc90_shoot_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_pf20_le30_dry80_rc90_shoot_short"
    assert cand.direction == "short"
    assert "swing_pf20_le30_dry80_rc90_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_pf20_le30_dry80_rc90_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_pf20_le30_dry80_rc90_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_pf20_le30_dry80_rc90_shoot_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_pf20_le30_dry80_rc90_shoot_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_pf20_le30_dry80_rc90_shoot_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_pf20_le30_dry80_rc90_shoot_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(wd[25], px, px + 1.2, px - 0.1, px - 0.05, 1200.0)]
    ) is None
    sat = DailyBar(datetime(2026, 7, 11, tzinfo=UTC), px, px + 1.2, px - 0.1, px - 0.05, 600.0)
    assert detect_swing_pf20_le30_dry80_rc90_shoot_short("SBER", "SBER_TQBR", [*bars, sat]) is None


def test_swing_alt15_ge65_hv09_cc90_ib_red_short_guards_and_parity() -> None:
    """Iter 92: alt_rate(15) >= 65% + CLV coil <= 0.90 + vol >= 0.90x + red inside bar (TQBR SHORT)."""
    wd = _weekdays(35)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            cl = px + (0.6 if j % 2 == 0 else -0.5)
            bars.append(DailyBar(wd[j], px, max(px, cl) + 0.1, min(px, cl) - 0.1, cl, 1000.0))
        else:
            cl = px + (0.5 if j % 2 == 0 else -0.4)
            bars.append(DailyBar(wd[j], cl - 0.05, cl + 0.8, cl - 0.8, cl, 1000.0))
        px = cl
    mother = DailyBar(wd[25], px + 0.3, px + 1.5, px - 1.5, px - 0.3, 1000.0)
    trig = DailyBar(wd[26], px + 0.1, px + 0.9, px - 0.9, px - 0.1, 1100.0)
    sample = [*bars, mother, trig]

    cand = detect_swing_alt15_ge65_hv09_cc90_ib_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_alt15_ge65_hv09_cc90_ib_red_short"
    assert cand.direction == "short"
    assert "swing_alt15_ge65_hv09_cc90_ib_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_alt15_ge65_hv09_cc90_ib_red_short" in SWING_SIGNAL_TYPES
    assert "swing_alt15_ge65_hv09_cc90_ib_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_alt15_ge65_hv09_cc90_ib_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_alt15_ge65_hv09_cc90_ib_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_alt15_ge65_hv09_cc90_ib_red_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_alt15_ge65_hv09_cc90_ib_red_short(
        "SBER", "SBER_TQBR", [*bars, mother, DailyBar(wd[26], px + 0.1, px + 0.9, px - 0.9, px - 0.1, 500.0)]
    ) is None
    sat = DailyBar(datetime(2026, 7, 11, tzinfo=UTC), px + 0.1, px + 0.9, px - 0.9, px - 0.1, 1100.0)
    assert detect_swing_alt15_ge65_hv09_cc90_ib_red_short("SBER", "SBER_TQBR", [*bars, mother, sat]) is None


def test_swing_sr20_p75_out_grn_crypto_long_guards_and_parity() -> None:
    """Iter 92: 2-factor Spearman rho(20) >= +0.75 + green outside bar (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars = [
        DailyBar(base_dt + timedelta(days=j), 100.0 + j - 0.2, 100.0 + j + 0.8, 100.0 + j - 0.8, 100.0 + j, 1000.0)
        for j in range(25)
    ]
    trig = DailyBar(base_dt + timedelta(days=25), 123.0, 126.5, 122.0, 126.0, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_sr20_p75_out_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_sr20_p75_out_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_sr20_p75_out_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_sr20_p75_out_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_sr20_p75_out_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_sr20_p75_out_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_sr20_p75_out_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_sr20_p75_out_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_sr20_p75_out_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_sr20_p75_out_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), 126.0, 126.5, 122.0, 123.0, 1000.0)]
    ) is None


def test_swing_rz25_p12_dry95_doji25_r3n_crypto_long_guards_and_parity() -> None:
    """Iter 92: runs_z(25) >= +1.20 + vol <= 0.95x + doji25 after 3d pullback (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(30):
        step = (0.8 if j % 2 == 0 else -0.7) if j < 27 else -0.5
        cl = px + step
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.5, min(px, cl) - 0.5, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=30), px - 0.05, px + 1.0, px - 1.0, px + 0.05, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rz25_p12_dry95_doji25_r3n_crypto_long"
    assert cand.direction == "long"
    assert "swing_rz25_p12_dry95_doji25_r3n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rz25_p12_dry95_doji25_r3n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_rz25_p12_dry95_doji25_r3n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long(
        "SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=30), px - 0.05, px + 1.0, px - 1.0, px + 0.05, 1300.0)]
    ) is None


def test_swing_ami_ge125_dry95_bull_eng_crypto_long_guards_and_parity() -> None:
    """Iter 92: Amihud(5/20) >= 1.25x + vol <= 0.95x + bullish engulfing (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        step = 0.2 if j < 20 else (-1.8 if j % 2 == 0 else 1.8)
        vol = 1000.0 if j < 20 else 600.0
        cl = px + step
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.4, min(px, cl) - 0.4, cl, vol))
        px = cl
    prev = DailyBar(base_dt + timedelta(days=25), px + 0.6, px + 0.8, px - 0.5, px - 0.4, 600.0)
    trig = DailyBar(base_dt + timedelta(days=26), px - 0.5, px + 2.5, px - 0.6, px + 2.2, 700.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_ami_ge125_dry95_bull_eng_crypto_long("XRPUSDPERPA", "XRPUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ami_ge125_dry95_bull_eng_crypto_long"
    assert cand.direction == "long"
    assert "swing_ami_ge125_dry95_bull_eng_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ami_ge125_dry95_bull_eng_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_ami_ge125_dry95_bull_eng_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ami_ge125_dry95_bull_eng_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ami_ge125_dry95_bull_eng_crypto_long("XRPUSDPERPA", "XRPUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_ami_ge125_dry95_bull_eng_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_ami_ge125_dry95_bull_eng_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ami_ge125_dry95_bull_eng_crypto_long(
        "XRPUSDPERPA", "XRPUSDPERPA_SPBDMFUT", [*bars, prev, DailyBar(base_dt + timedelta(days=26), px - 0.5, px + 2.5, px - 0.6, px + 2.2, 1500.0)]
    ) is None


def test_swing_svi30_p25_hv09_rc90_hang_man_short_guards_and_parity() -> None:
    """Iter 93: SVI30 >= +0.25 + rng_comp(5/20) <= 0.90 + vol >= 0.90x + hanging man (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(56):
        dt = base_dt + timedelta(days=j)
        if dt.weekday() >= 5:
            continue
        idx = len(bars)
        rng = 3.0 if idx < 32 else 1.5
        vol = 1200.0 if idx % 3 != 0 else 500.0
        step = 0.5 if idx % 3 != 0 else -0.2
        cl = px + step
        bars.append(DailyBar(dt, px, max(px, cl) + rng * 0.4, min(px, cl) - rng * 0.4, cl, vol))
        px = cl
    last_dt = bars[-1].ts + timedelta(days=1)
    while last_dt.weekday() >= 5:
        last_dt += timedelta(days=1)
    trig = DailyBar(last_dt, px + 0.1, px + 0.3, px - 1.3, px + 0.2, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_svi30_p25_hv09_rc90_hang_man_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svi30_p25_hv09_rc90_hang_man_short"
    assert cand.direction == "short"
    assert "swing_svi30_p25_hv09_rc90_hang_man_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svi30_p25_hv09_rc90_hang_man_short" in SWING_SIGNAL_TYPES
    assert "swing_svi30_p25_hv09_rc90_hang_man_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svi30_p25_hv09_rc90_hang_man_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svi30_p25_hv09_rc90_hang_man_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svi30_p25_hv09_rc90_hang_man_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_svi30_p25_hv09_rc90_hang_man_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(last_dt, px + 0.1, px + 0.3, px - 1.3, px + 0.2, 100.0)]
    ) is None


def test_swing_amir20_ge120_cc90_piercing_long_guards_and_parity() -> None:
    """Iter 93: Amihud(5/20) >= 1.20x + clv_comp(5/20) <= 0.90 + piercing line (TQBR LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(38):
        dt = base_dt + timedelta(days=j)
        if dt.weekday() >= 5:
            continue
        idx = len(bars)
        step = 0.25 if idx < 22 else (-1.8 if idx % 2 == 0 else 1.8)
        vol = 1200.0 if idx < 22 else 500.0
        cl = px + step
        if idx < 22:
            hi, lo = (max(px, cl) + 0.05, min(px, cl) - 1.5) if idx % 2 == 0 else (max(px, cl) + 1.5, min(px, cl) - 0.05)
        else:
            hi, lo = max(px, cl) + 0.8, min(px, cl) - 0.8
        bars.append(DailyBar(dt, px, hi, lo, cl, vol))
        px = cl
    d1 = bars[-1].ts + timedelta(days=1)
    while d1.weekday() >= 5:
        d1 += timedelta(days=1)
    d2 = d1 + timedelta(days=1)
    while d2.weekday() >= 5:
        d2 += timedelta(days=1)
    prev = DailyBar(d1, px + 1.0, px + 1.1, px - 1.2, px - 0.2, 500.0)
    trig = DailyBar(d2, px - 0.5, px + 2.0, px - 0.6, px + 0.5, 500.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_amir20_ge120_cc90_piercing_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_amir20_ge120_cc90_piercing_long"
    assert cand.direction == "long"
    assert "swing_amir20_ge120_cc90_piercing_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_amir20_ge120_cc90_piercing_long" in SWING_SIGNAL_TYPES
    assert "swing_amir20_ge120_cc90_piercing_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_amir20_ge120_cc90_piercing_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_amir20_ge120_cc90_piercing_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_amir20_ge120_cc90_piercing_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_amir20_ge135_hv09_rc90_doji25_r3p_short_guards_and_parity() -> None:
    """Iter 93: Amihud(5/20) >= 1.35x + rng_comp(5/20) <= 0.90 + vol >= 0.90x + 3d-rally doji (TQBR SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(38):
        dt = base_dt + timedelta(days=j)
        if dt.weekday() >= 5:
            continue
        idx = len(bars)
        if idx < 22:
            step, vol, pad = 0.15, 1200.0, 2.0
        else:
            step, vol, pad = 1.6, 400.0, 0.3
        cl = px + step
        bars.append(DailyBar(dt, px, max(px, cl) + pad, min(px, cl) - pad, cl, vol))
        px = cl
    d1 = bars[-1].ts + timedelta(days=1)
    while d1.weekday() >= 5:
        d1 += timedelta(days=1)
    trig = DailyBar(d1, px + 0.0, px + 0.9, px - 0.9, px + 0.1, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_amir20_ge135_hv09_rc90_doji25_r3p_short"
    assert cand.direction == "short"
    assert "swing_amir20_ge135_hv09_rc90_doji25_r3p_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_amir20_ge135_hv09_rc90_doji25_r3p_short" in SWING_SIGNAL_TYPES
    assert "swing_amir20_ge135_hv09_rc90_doji25_r3p_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(d1, px, px + 0.9, px - 0.9, px + 0.1, 100.0)]
    ) is None


def test_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long_guards_and_parity() -> None:
    """Iter 93: wick asym 15d >= +0.08 + rng_comp(5/20) <= 0.90 + dry red->grn (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        rng = 4.0 if j < 20 else 1.6
        bars.append(DailyBar(base_dt + timedelta(days=j), px, px + rng * 0.75, px - rng * 0.25, px + 0.2, 1000.0))
        px += 0.2
    prev = DailyBar(base_dt + timedelta(days=25), px + 0.3, px + 1.1, px - 0.2, px - 0.1, 1000.0)
    trig = DailyBar(base_dt + timedelta(days=26), px - 0.2, px + 1.1, px - 0.3, px + 0.4, 700.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, prev, DailyBar(base_dt + timedelta(days=26), px - 0.2, px + 1.1, px - 0.3, px + 0.4, 1500.0)]
    ) is None


def test_swing_rz30_p08_dry95_evstar_crypto_short_guards_and_parity() -> None:
    """Iter 93: runs_z(30) >= +0.80 + vol <= 0.95x + evening star (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(32):
        step = 1.0 if j % 2 == 0 else -1.0
        cl = px + step
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.5, min(px, cl) - 0.5, cl, 1000.0))
        px = cl
    b0 = DailyBar(base_dt + timedelta(days=32), px, px + 2.2, px - 0.2, px + 2.0, 1000.0)
    mid = DailyBar(base_dt + timedelta(days=33), px + 2.0, px + 2.7, px + 1.5, px + 2.1, 1000.0)
    trig = DailyBar(base_dt + timedelta(days=34), px + 1.9, px + 2.1, px - 0.1, px + 0.2, 700.0)
    sample = [*bars, b0, mid, trig]

    cand = detect_swing_rz30_p08_dry95_evstar_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rz30_p08_dry95_evstar_crypto_short"
    assert cand.direction == "short"
    assert "swing_rz30_p08_dry95_evstar_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rz30_p08_dry95_evstar_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_rz30_p08_dry95_evstar_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rz30_p08_dry95_evstar_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rz30_p08_dry95_evstar_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rz30_p08_dry95_evstar_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rz30_p08_dry95_evstar_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_rz30_p08_dry95_evstar_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, b0, mid, DailyBar(base_dt + timedelta(days=34), px + 1.9, px + 2.1, px - 0.1, px + 0.2, 1500.0)]
    ) is None


def test_swing_srngi15_m20_dry95_hammer_crypto_long_guards_and_parity() -> None:
    """Iter 93: signed range imbalance 15d <= -0.20 + vol <= 0.95x + hammer (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        step = -0.8 if j % 3 != 0 else 0.2
        cl = px + step
        pad = 1.0 if step < 0 else 0.3
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + pad, min(px, cl) - pad, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px - 0.1, px + 0.2, px - 1.8, px + 0.1, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_srngi15_m20_dry95_hammer_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_srngi15_m20_dry95_hammer_crypto_long"
    assert cand.direction == "long"
    assert "swing_srngi15_m20_dry95_hammer_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_srngi15_m20_dry95_hammer_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_srngi15_m20_dry95_hammer_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_srngi15_m20_dry95_hammer_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_srngi15_m20_dry95_hammer_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_srngi15_m20_dry95_hammer_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_srngi15_m20_dry95_hammer_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_srngi15_m20_dry95_hammer_crypto_long(
        "SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px - 0.1, px + 0.2, px - 1.8, px + 0.1, 1500.0)]
    ) is None


def _weekday_seq(start: datetime, count: int) -> list[datetime]:
    out: list[datetime] = []
    cur = start
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def test_swing_rvc15_m45_dry85_rc90_2grn_red_short_guards_and_parity() -> None:
    """Iter 94: rv_corr(15) <= -0.45 + range coil + dry 2grn->red (TQBR SHORT)."""
    dts = _weekday_seq(datetime(2026, 5, 4, tzinfo=UTC), 26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(23):
        up = (j % 2 == 0)
        cl = px + (1.0 if up else -1.0)
        vol = 700.0 if up else 1500.0
        pad = 2.0 if j < 18 else 0.5
        bars.append(DailyBar(dts[j], px, max(px, cl) + pad, min(px, cl) - pad, cl, vol))
        px = cl
    b2 = DailyBar(dts[23], px, px + 0.6, px - 0.2, px + 0.4, 700.0)
    b1 = DailyBar(dts[24], px + 0.4, px + 1.0, px + 0.2, px + 0.8, 700.0)
    trig = DailyBar(dts[25], px + 0.8, px + 1.0, px + 0.1, px + 0.2, 650.0)
    sample = [*bars, b2, b1, trig]

    cand = detect_swing_rvc15_m45_dry85_rc90_2grn_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rvc15_m45_dry85_rc90_2grn_red_short"
    assert cand.direction == "short"
    assert "swing_rvc15_m45_dry85_rc90_2grn_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rvc15_m45_dry85_rc90_2grn_red_short" in SWING_SIGNAL_TYPES
    assert "swing_rvc15_m45_dry85_rc90_2grn_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rvc15_m45_dry85_rc90_2grn_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rvc15_m45_dry85_rc90_2grn_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rvc15_m45_dry85_rc90_2grn_red_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_rvc15_m45_dry85_rc90_2grn_red_short(
        "SBER", "SBER_TQBR", [*bars, b2, b1, DailyBar(dts[25], px + 0.8, px + 1.0, px + 0.1, px + 0.2, 1800.0)]
    ) is None


def test_swing_rvc15_m45_hv09_rc90_2red_grn_long_guards_and_parity() -> None:
    """Iter 94: rv_corr(15) <= -0.45 + range coil + hv 2red->grn (TQBR LONG)."""
    dts = _weekday_seq(datetime(2026, 5, 4, tzinfo=UTC), 26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(23):
        up = (j % 2 == 0)
        cl = px + (1.0 if up else -1.0)
        vol = 700.0 if up else 1500.0
        pad = 2.0 if j < 18 else 0.5
        bars.append(DailyBar(dts[j], px, max(px, cl) + pad, min(px, cl) - pad, cl, vol))
        px = cl
    b2 = DailyBar(dts[23], px, px + 0.2, px - 0.6, px - 0.4, 1500.0)
    b1 = DailyBar(dts[24], px - 0.4, px - 0.2, px - 1.0, px - 0.8, 1500.0)
    trig = DailyBar(dts[25], px - 0.8, px - 0.1, px - 1.0, px - 0.2, 1400.0)
    sample = [*bars, b2, b1, trig]

    cand = detect_swing_rvc15_m45_hv09_rc90_2red_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rvc15_m45_hv09_rc90_2red_grn_long"
    assert cand.direction == "long"
    assert "swing_rvc15_m45_hv09_rc90_2red_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rvc15_m45_hv09_rc90_2red_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_rvc15_m45_hv09_rc90_2red_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rvc15_m45_hv09_rc90_2red_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rvc15_m45_hv09_rc90_2red_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rvc15_m45_hv09_rc90_2red_grn_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_rvc15_m45_hv09_rc90_2red_grn_long(
        "SBER", "SBER_TQBR", [*bars, b2, b1, DailyBar(dts[25], px - 0.8, px - 0.1, px - 1.0, px - 0.2, 500.0)]
    ) is None


def test_swing_svi30_p35_bf90_ib_grn_long_guards_and_parity() -> None:
    """Iter 94: SVI(30) >= +0.35 + body coil + green inside bar (TQBR LONG)."""
    dts = _weekday_seq(datetime(2026, 5, 4, tzinfo=UTC), 36)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(34):
        up = (j % 4 != 0)
        cl = px + (0.6 if up else -0.3)
        pad = 0.2 if j < 28 else 1.5
        vol = 1200.0 if up else 600.0
        bars.append(DailyBar(dts[j], px, max(px, cl) + pad, min(px, cl) - pad, cl, vol))
        px = cl
    prev = DailyBar(dts[34], px, px + 2.5, px - 1.5, px + 0.5, 1100.0)
    trig = DailyBar(dts[35], px + 0.2, px + 1.8, px - 0.8, px + 0.4, 900.0)
    sample = [*bars, prev, trig]

    cand = detect_swing_svi30_p35_bf90_ib_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svi30_p35_bf90_ib_grn_long"
    assert cand.direction == "long"
    assert "swing_svi30_p35_bf90_ib_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svi30_p35_bf90_ib_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_svi30_p35_bf90_ib_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svi30_p35_bf90_ib_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svi30_p35_bf90_ib_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svi30_p35_bf90_ib_grn_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_svi30_p35_bf90_ib_grn_long(
        "SBER", "SBER_TQBR", [*bars, prev, DailyBar(dts[35], px + 0.2, px + 1.8, px - 0.8, px + 0.0, 900.0)]
    ) is None


def test_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short_guards_and_parity() -> None:
    """Iter 94: wkasym(25) <= -0.08 + body coil + dry doji25 after 3d rally (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(29):
        body = 1.0 if j < 24 else 0.1
        cl = px + (0.2 if j >= 25 else body)
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.1, min(px, cl) - 0.9, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=29), px, px + 0.2, px - 1.0, px + 0.1, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short"
    assert cand.direction == "short"
    assert "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=29), px, px + 0.2, px - 1.0, px + 0.1, 1500.0)]
    ) is None


def test_swing_srngi15_p15_hv10_maru_red_crypto_short_guards_and_parity() -> None:
    """Iter 94: srngi(15) >= +0.15 + hv red marubozu (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        up = (j % 3 != 0)
        cl = px + (0.8 if up else -0.2)
        pad = 1.0 if up else 0.3
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + pad, min(px, cl) - pad, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px + 0.8, px + 0.9, px - 0.1, px, 1300.0)
    sample = [*bars, trig]

    cand = detect_swing_srngi15_p15_hv10_maru_red_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_srngi15_p15_hv10_maru_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_srngi15_p15_hv10_maru_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_srngi15_p15_hv10_maru_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_srngi15_p15_hv10_maru_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_srngi15_p15_hv10_maru_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_srngi15_p15_hv10_maru_red_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_srngi15_p15_hv10_maru_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_srngi15_p15_hv10_maru_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_srngi15_p15_hv10_maru_red_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px + 0.8, px + 0.9, px - 0.1, px, 700.0)]
    ) is None


def test_swing_wka15_p06_hv09_doji25_r3n_crypto_long_guards_and_parity() -> None:
    """Iter 94: wkasym(15) >= +0.06 + hv doji25 after 3d pullback (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        cl = px - 0.3
        bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.9, cl - 0.1, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 1.0, px - 0.2, px - 0.1, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long("XRPUSDPERPA", "XRPUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_wka15_p06_hv09_doji25_r3n_crypto_long"
    assert cand.direction == "long"
    assert "swing_wka15_p06_hv09_doji25_r3n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_wka15_p06_hv09_doji25_r3n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_wka15_p06_hv09_doji25_r3n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long("XRPUSDPERPA", "XRPUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long(
        "XRPUSDPERPA", "XRPUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 1.0, px - 0.2, px - 0.1, 600.0)]
    ) is None


def _weekday_series(start: datetime, count: int) -> list[datetime]:
    out: list[datetime] = []
    cur = start
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def test_swing_rvc20_p55_dry80_gc85_ib_grn_long_guards_and_parity() -> None:
    """Iter 95: rv_corr(20) >= +0.55 + gap compression + dry green inside bar (TQBR LONG)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 27)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            gap = 2.0 if j % 2 == 0 else -2.0
            op = px + gap
        else:
            op = px
        up = (j % 3 == 0) or (j >= 20 and j % 2 == 0)
        delta = 1.2 if up else -0.8
        cl = op + delta
        vol = 3000.0 if cl > px else 400.0
        hi = max(op, cl) + 1.5
        lo = min(op, cl) - 1.5
        bars.append(DailyBar(dts[j], op, hi, lo, cl, vol))
        px = cl
    prev = bars[-1]
    trig = DailyBar(dts[25], prev.low + 0.4, prev.high - 0.3, prev.low + 0.3, prev.high - 0.4, 500.0)
    sample = [*bars, trig]

    cand = detect_swing_rvc20_p55_dry80_gc85_ib_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rvc20_p55_dry80_gc85_ib_grn_long"
    assert cand.direction == "long"
    assert "swing_rvc20_p55_dry80_gc85_ib_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rvc20_p55_dry80_gc85_ib_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_rvc20_p55_dry80_gc85_ib_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rvc20_p55_dry80_gc85_ib_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rvc20_p55_dry80_gc85_ib_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rvc20_p55_dry80_gc85_ib_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_rvc20_p55_dry80_gc85_ib_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dts[25], prev.low + 0.4, prev.high - 0.3, prev.low + 0.3, prev.high - 0.4, 3000.0)]
    ) is None


def test_swing_sbim25_p40_cc90_nr7_grn_long_guards_and_parity() -> None:
    """Iter 95: signed body imbalance 25d >= +0.40 + CLV coil + green NR7 (TQBR LONG)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 28)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(26):
        if j < 20:
            if j % 2 == 0:
                bars.append(DailyBar(dts[j], px, px + 2.5, px - 0.1, px + 2.4, 1000.0))
                px += 2.4
            else:
                bars.append(DailyBar(dts[j], px, px + 0.1, px - 2.5, px - 0.4, 1000.0))
                px -= 0.4
        else:
            bars.append(DailyBar(dts[j], px, px + 1.5, px - 0.2, px + 0.7, 1000.0))
            px += 0.7
    trig = DailyBar(dts[26], px, px + 0.5, px - 0.1, px + 0.4, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_sbim25_p40_cc90_nr7_grn_long("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_sbim25_p40_cc90_nr7_grn_long"
    assert cand.direction == "long"
    assert "swing_sbim25_p40_cc90_nr7_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_sbim25_p40_cc90_nr7_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_sbim25_p40_cc90_nr7_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_sbim25_p40_cc90_nr7_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_sbim25_p40_cc90_nr7_grn_long("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_sbim25_p40_cc90_nr7_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_sbim25_p40_cc90_nr7_grn_long(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dts[26], px, px + 0.5, px - 0.1, px - 0.05, 1000.0)]
    ) is None


def test_swing_svim20_m35_dry85_dc_short_guards_and_parity() -> None:
    """Iter 95: semivariance imbalance 20d <= -0.35 + dry dark cloud cover (TQBR SHORT)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 28)
    bars: list[DailyBar] = []
    px = 150.0
    for j in range(25):
        if j < 24:
            cl = px - 2.0 if j % 2 == 0 else px + 0.3
            bars.append(DailyBar(dts[j], px, max(px, cl) + 0.3, min(px, cl) - 0.3, cl, 1000.0))
            px = cl
        else:
            cl = px + 2.0
            bars.append(DailyBar(dts[j], px, cl + 0.2, px - 0.2, cl, 1000.0))
            px = cl
    prev = bars[-1]
    trig = DailyBar(dts[25], prev.close + 0.3, prev.close + 0.5, prev.open + 0.2, (prev.open + prev.close) / 2.0 - 0.3, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_svim20_m35_dry85_dc_short("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svim20_m35_dry85_dc_short"
    assert cand.direction == "short"
    assert "swing_svim20_m35_dry85_dc_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svim20_m35_dry85_dc_short" in SWING_SIGNAL_TYPES
    assert "swing_svim20_m35_dry85_dc_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svim20_m35_dry85_dc_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svim20_m35_dry85_dc_short("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svim20_m35_dry85_dc_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_svim20_m35_dry85_dc_short(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dts[25], prev.close + 0.3, prev.close + 0.5, prev.open + 0.2, (prev.open + prev.close) / 2.0 - 0.3, 1200.0)]
    ) is None


def test_swing_udvr15_le80_bf90_ib_red_crypto_short_guards_and_parity() -> None:
    """Iter 95: UDVR(15) <= 0.80 + body coil + red inside bar (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            delta = 0.5 if j % 2 == 0 else -1.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, px + delta) + 0.1, min(px, px + delta) - 0.1, px + delta, 1000.0))
        else:
            delta = 0.4 if j % 2 == 0 else -1.8
            hi = max(px, px + delta) + 1.5
            lo = min(px, px + delta) - 1.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, hi, lo, px + delta, 1000.0))
        px += delta
    prev = bars[-1]
    trig = DailyBar(base_dt + timedelta(days=25), prev.high - 0.5, prev.high - 0.2, prev.low + 0.2, prev.high - 0.7, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_udvr15_le80_bf90_ib_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_udvr15_le80_bf90_ib_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_udvr15_le80_bf90_ib_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_udvr15_le80_bf90_ib_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_udvr15_le80_bf90_ib_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_udvr15_le80_bf90_ib_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_udvr15_le80_bf90_ib_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_udvr15_le80_bf90_ib_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_udvr15_le80_bf90_ib_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_udvr15_le80_bf90_ib_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), prev.low + 0.4, prev.high - 0.2, prev.low + 0.2, prev.high - 0.4, 1000.0)]
    ) is None


def test_swing_vwclv15_m10_dry95_bull_eng_crypto_long_guards_and_parity() -> None:
    """Iter 95: volume-weighted CLV(15) <= -0.10 + dry bullish engulfing (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 120.0
    for j in range(25):
        op = px
        cl = op - 1.0
        bars.append(DailyBar(base_dt + timedelta(days=j), op, op + 1.0, cl - 0.1, cl, 1000.0))
        px = cl
    prev = bars[-1]
    trig = DailyBar(base_dt + timedelta(days=25), prev.close - 0.2, prev.open + 0.4, prev.close - 0.3, prev.open + 0.3, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vwclv15_m10_dry95_bull_eng_crypto_long"
    assert cand.direction == "long"
    assert "swing_vwclv15_m10_dry95_bull_eng_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vwclv15_m10_dry95_bull_eng_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_vwclv15_m10_dry95_bull_eng_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), prev.close - 0.2, prev.open + 0.4, prev.close - 0.3, prev.open + 0.3, 1200.0)]
    ) is None


def test_swing_oi_ls60_m125_vwclv10_p15_maru_red_short_guards_and_parity() -> None:
    """Iter 95: non-dOI ls60 <= -1.25 + vwclv(10) >= +0.15 + red marubozu (SPBFUT SHORT)."""
    dts = _weekday_series(datetime(2026, 3, 2, tzinfo=UTC), 90)
    bars: list[DailyBar] = []
    pos_hist: list[tuple[str, int, float, int]] = []
    px = 100.0
    for j, dt in enumerate(dts):
        if j < len(dts) - 1:
            op = px
            cl = op + 0.8
            bars.append(DailyBar(dt, op, cl + 0.1, op - 1.0, cl, 1000.0))
            px = cl
            rlp = 50.0 + (2.0 if j % 2 == 0 else -2.0)
            jnet = 100 + (50 if j % 2 == 0 else -50)
        else:
            op = px
            cl = op - 2.0
            bars.append(DailyBar(dt, op, op + 0.05, cl - 0.05, cl, 1000.0))
            px = cl
            rlp = 50.0
            jnet = 100
        # Override previous day to force retail-jur Z60 <= -1.25 causally at t-1
        if j == len(dts) - 2:
            rlp = 30.0
            jnet = 800
        pos_hist.append((dt.date().isoformat(), 10000, rlp, jnet))

    cand = detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short("SiH7", "SiH7_SPBFUT", bars, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_ls60_m125_vwclv10_p15_maru_red_short"
    assert cand.direction == "short"
    assert "swing_oi_ls60_m125_vwclv10_p15_maru_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_ls60_m125_vwclv10_p15_maru_red_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_ls60_m125_vwclv10_p15_maru_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short("SiH7", "SiH7_SPBFUT", bars[-120:], pos_hist)
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short("SBER", "SBER_TQBR", bars, pos_hist) is None
    assert detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short("SiH7", "SiH7_SPBFUT", bars, ()) is None


def test_swing_vwclv25_p15_hv09_cc90_shoot_short_guards_and_parity() -> None:
    """Iter 96: vwCLV(25) >= +0.15 + CLV coil + high-volume shooting star (TQBR SHORT)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 28)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 21:
            if j % 2 == 0:
                bars.append(DailyBar(dts[j], px, px + 1.0, px - 1.0, px + 0.9, 2000.0))
            else:
                bars.append(DailyBar(dts[j], px, px + 1.0, px - 1.0, px - 0.9, 500.0))
        else:
            bars.append(DailyBar(dts[j], px, px + 1.0, px - 1.0, px + 0.4, 1000.0))
        px += 0.2
    trig = DailyBar(dts[25], px, px + 2.0, px - 0.1, px + 0.1, 1800.0)
    sample = [*bars, trig]

    cand = detect_swing_vwclv25_p15_hv09_cc90_shoot_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vwclv25_p15_hv09_cc90_shoot_short"
    assert cand.direction == "short"
    assert "swing_vwclv25_p15_hv09_cc90_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vwclv25_p15_hv09_cc90_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_vwclv25_p15_hv09_cc90_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vwclv25_p15_hv09_cc90_shoot_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vwclv25_p15_hv09_cc90_shoot_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vwclv25_p15_hv09_cc90_shoot_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_vwclv25_p15_hv09_cc90_shoot_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dts[25], px, px + 2.0, px - 0.1, px + 0.1, 600.0)]
    ) is None


def test_swing_svim25_p50_hv10_rc90_2red_grn_long_guards_and_parity() -> None:
    """Iter 96: semivariance imbalance 25d >= +0.50 + range coil + HV 2-red->green (TQBR LONG)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(26):
        if j < 21:
            if j % 2 == 0:
                cl = px + 3.0
                bars.append(DailyBar(dts[j], px, cl + 0.2, px - 0.2, cl, 1000.0))
            else:
                cl = px - 0.4
                bars.append(DailyBar(dts[j], px, px + 1.0, cl - 1.0, cl, 1000.0))
        elif j < 24:
            cl = px + 1.0
            bars.append(DailyBar(dts[j], px, cl + 0.1, px - 0.1, cl, 1000.0))
        else:
            cl = px - 0.3
            bars.append(DailyBar(dts[j], px, px + 0.2, cl - 0.2, cl, 1000.0))
        px = cl
    trig = DailyBar(dts[26], px, px + 0.6, px - 0.1, px + 0.5, 1300.0)
    sample = [*bars, trig]

    cand = detect_swing_svim25_p50_hv10_rc90_2red_grn_long("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svim25_p50_hv10_rc90_2red_grn_long"
    assert cand.direction == "long"
    assert "swing_svim25_p50_hv10_rc90_2red_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svim25_p50_hv10_rc90_2red_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_svim25_p50_hv10_rc90_2red_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svim25_p50_hv10_rc90_2red_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svim25_p50_hv10_rc90_2red_grn_long("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svim25_p50_hv10_rc90_2red_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_svim25_p50_hv10_rc90_2red_grn_long(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dts[26], px, px + 0.6, px - 0.1, px + 0.5, 700.0)]
    ) is None


def test_swing_er20_ge45_dry80_cc90_out_grn_long_guards_and_parity() -> None:
    """Iter 96: Kaufman ER(20) >= 0.45 + CLV coil + dry green outside bar (TQBR LONG)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 28)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            cl = px + 1.0 if j % 2 == 0 else px + 0.3
            bars.append(DailyBar(dts[j], px, cl + 0.2, px - 1.2, cl, 1000.0))
        else:
            cl = px + 0.8
            bars.append(DailyBar(dts[j], px, cl + 0.5, px - 0.5, cl, 1000.0))
        px = cl
    prev = bars[-1]
    trig = DailyBar(dts[25], prev.low + 0.2, prev.high + 0.6, prev.low - 0.3, prev.high + 0.2, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_er20_ge45_dry80_cc90_out_grn_long("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_er20_ge45_dry80_cc90_out_grn_long"
    assert cand.direction == "long"
    assert "swing_er20_ge45_dry80_cc90_out_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_er20_ge45_dry80_cc90_out_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_er20_ge45_dry80_cc90_out_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_er20_ge45_dry80_cc90_out_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_er20_ge45_dry80_cc90_out_grn_long("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_er20_ge45_dry80_cc90_out_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_er20_ge45_dry80_cc90_out_grn_long(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dts[25], prev.low + 0.2, prev.high + 0.6, prev.low - 0.3, prev.high + 0.2, 1200.0)]
    ) is None


def test_swing_svim20_p20_dry85_brk5_grn_crypto_long_guards_and_parity() -> None:
    """Iter 96: semivariance imbalance 20d >= +0.20 + dry 5d high breakout (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        cl = px + 1.5 if j % 2 == 0 else px - 0.5
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.3, min(px, cl) - 0.3, cl, 1000.0))
        px = cl
    hi5 = max(b.high for b in bars[-5:])
    trig = DailyBar(base_dt + timedelta(days=25), px, hi5 + 1.0, px - 0.2, hi5 + 0.6, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_svim20_p20_dry85_brk5_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svim20_p20_dry85_brk5_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_svim20_p20_dry85_brk5_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svim20_p20_dry85_brk5_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_svim20_p20_dry85_brk5_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svim20_p20_dry85_brk5_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svim20_p20_dry85_brk5_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svim20_p20_dry85_brk5_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svim20_p20_dry85_brk5_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_svim20_p20_dry85_brk5_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, hi5 + 1.0, px - 0.2, hi5 + 0.6, 1200.0)]
    ) is None


def test_swing_svim20_p35_dry95_rc90_ib_red_crypto_short_guards_and_parity() -> None:
    """Iter 96: semivariance imbalance 20d >= +0.35 + range coil + dry red IB (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            cl = px + 2.0 if j % 2 == 0 else px - 0.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 1.0, min(px, cl) - 1.0, cl, 1000.0))
        else:
            cl = px + 0.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, cl + 0.4, px - 0.4, cl, 1000.0))
        px = cl
    prev = bars[-1]
    trig = DailyBar(base_dt + timedelta(days=25), prev.high - 0.2, prev.high - 0.1, prev.low + 0.1, prev.low + 0.2, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svim20_p35_dry95_rc90_ib_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_svim20_p35_dry95_rc90_ib_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svim20_p35_dry95_rc90_ib_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_svim20_p35_dry95_rc90_ib_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), prev.high - 0.2, prev.high - 0.1, prev.low + 0.1, prev.low + 0.2, 1200.0)]
    ) is None


def test_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short_guards_and_parity() -> None:
    """Iter 96: non-dOI ls60 <= -1.00 + vwclv(12) <= -0.10 + failed 5d high breakout (SPBFUT SHORT)."""
    dts = _weekday_series(datetime(2026, 3, 2, tzinfo=UTC), 90)
    bars: list[DailyBar] = []
    pos_hist: list[tuple[str, int, float, int]] = []
    px = 120.0
    for j, dt in enumerate(dts):
        if j < len(dts) - 1:
            op = px
            cl = op - 0.5
            bars.append(DailyBar(dt, op, op + 1.2, cl - 0.1, cl, 1000.0))
            px = cl
            rlp = 50.0 + (2.0 if j % 2 == 0 else -2.0)
            jnet = 100 + (50 if j % 2 == 0 else -50)
        else:
            hi5 = max(b.high for b in bars[-5:])
            bars.append(DailyBar(dt, hi5 - 0.3, hi5 + 0.8, hi5 - 1.2, hi5 - 0.8, 1000.0))
            rlp = 50.0
            jnet = 100
        if j == len(dts) - 2:
            rlp = 30.0
            jnet = 800
        pos_hist.append((dt.date().isoformat(), 10000, rlp, jnet))

    cand = detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short("MXH7", "MXH7_SPBFUT", bars, pos_hist)
    assert cand is not None
    assert cand.signal_type == "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short in SWING_LAB_POSITIONING_DETECTORS

    cand_120 = detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short("MXH7", "MXH7_SPBFUT", bars[-120:], pos_hist)
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short("SBER", "SBER_TQBR", bars, pos_hist) is None
    assert detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short("MXH7", "MXH7_SPBFUT", bars, ()) is None


def test_swing_preff15_ge35_bf90_grn_red_short_guards_and_parity() -> None:
    """Iter 97: price-range efficiency 15d >= 0.35 + body coil + green-to-red (TQBR SHORT)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 28)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            cl = px + 1.0
            bars.append(DailyBar(dts[j], px, cl + 0.05, px - 0.05, cl, 1000.0))
        else:
            cl = px + 1.0
            bars.append(DailyBar(dts[j], px, cl + 1.0, px - 1.0, cl, 1000.0))
        px = cl
    trig = DailyBar(dts[25], px, px + 0.2, px - 1.0, px - 0.8, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_preff15_ge35_bf90_grn_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_preff15_ge35_bf90_grn_red_short"
    assert cand.direction == "short"
    assert "swing_preff15_ge35_bf90_grn_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_preff15_ge35_bf90_grn_red_short" in SWING_SIGNAL_TYPES
    assert "swing_preff15_ge35_bf90_grn_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_preff15_ge35_bf90_grn_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_preff15_ge35_bf90_grn_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_preff15_ge35_bf90_grn_red_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_preff15_ge35_bf90_grn_red_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dts[25], px, px + 1.0, px - 0.2, px + 0.8, 1000.0)]
    ) is None


def test_swing_cvc25_p25_hv10_cc90_dc_short_guards_and_parity() -> None:
    """Iter 97: CLV-log(vol) corr 25d >= +0.25 + CLV coil + HV dark cloud cover (TQBR SHORT)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            if j % 2 == 0:
                bars.append(DailyBar(dts[j], px, px + 2.0, px - 0.1, px + 1.9, 2000.0))
                px += 1.0
            else:
                bars.append(DailyBar(dts[j], px, px + 0.1, px - 2.0, px - 1.9, 500.0))
                px -= 0.5
        elif j < 24:
            bars.append(DailyBar(dts[j], px, px + 1.0, px - 1.0, px + 0.4, 1500.0 if j % 2 == 0 else 800.0))
            px += 0.4
        else:
            bars.append(DailyBar(dts[j], px, px + 1.2, px - 0.2, px + 1.0, 1200.0))
            px += 1.0
    prev = bars[-1]
    trig = DailyBar(dts[25], prev.close + 0.3, prev.close + 0.4, prev.open + 0.1, prev.open + 0.2, 1600.0)
    sample = [*bars, trig]

    cand = detect_swing_cvc25_p25_hv10_cc90_dc_short("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cvc25_p25_hv10_cc90_dc_short"
    assert cand.direction == "short"
    assert "swing_cvc25_p25_hv10_cc90_dc_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cvc25_p25_hv10_cc90_dc_short" in SWING_SIGNAL_TYPES
    assert "swing_cvc25_p25_hv10_cc90_dc_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_cvc25_p25_hv10_cc90_dc_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_cvc25_p25_hv10_cc90_dc_short("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_cvc25_p25_hv10_cc90_dc_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_cvc25_p25_hv10_cc90_dc_short(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dts[25], prev.close + 0.3, prev.close + 0.4, prev.open + 0.1, prev.open + 0.2, 500.0)]
    ) is None


def test_swing_er25_ge40_hv09_bf90_nr7_red_short_guards_and_parity() -> None:
    """Iter 97: Kaufman ER(25) >= 0.40 + body coil + HV red NR7 bar (TQBR SHORT)."""
    dts = _weekday_series(datetime(2026, 6, 1, tzinfo=UTC), 30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(27):
        if j < 20:
            cl = px + 1.0
            bars.append(DailyBar(dts[j], px, cl + 0.05, px - 0.05, cl, 1000.0))
        else:
            cl = px + 0.8
            bars.append(DailyBar(dts[j], px, cl + 1.0, px - 1.0, cl, 1000.0))
        px = cl
    trig = DailyBar(dts[27], px, px + 0.1, px - 0.4, px - 0.3, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_er25_ge40_hv09_bf90_nr7_red_short("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_er25_ge40_hv09_bf90_nr7_red_short"
    assert cand.direction == "short"
    assert "swing_er25_ge40_hv09_bf90_nr7_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_er25_ge40_hv09_bf90_nr7_red_short" in SWING_SIGNAL_TYPES
    assert "swing_er25_ge40_hv09_bf90_nr7_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_er25_ge40_hv09_bf90_nr7_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_er25_ge40_hv09_bf90_nr7_red_short("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_er25_ge40_hv09_bf90_nr7_red_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_er25_ge40_hv09_bf90_nr7_red_short(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dts[27], px, px + 0.1, px - 0.4, px - 0.3, 600.0)]
    ) is None


def test_swing_ulasym20_p45_dry95_hang_man_crypto_short_guards_and_parity() -> None:
    """Iter 97: Ulcer asymmetry 20d >= +0.45 + dry hanging man (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        cl = px + 1.0
        bars.append(DailyBar(base_dt + timedelta(days=j), px, cl + 0.2, px - 0.2, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 0.1, px - 2.0, px - 0.3, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_ulasym20_p45_dry95_hang_man_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ulasym20_p45_dry95_hang_man_crypto_short"
    assert cand.direction == "short"
    assert "swing_ulasym20_p45_dry95_hang_man_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ulasym20_p45_dry95_hang_man_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_ulasym20_p45_dry95_hang_man_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ulasym20_p45_dry95_hang_man_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ulasym20_p45_dry95_hang_man_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_ulasym20_p45_dry95_hang_man_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_ulasym20_p45_dry95_hang_man_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ulasym20_p45_dry95_hang_man_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 0.1, px - 2.0, px - 0.3, 1200.0)]
    ) is None


def test_swing_svim15_p20_hv09_doji_r2n_crypto_long_guards_and_parity() -> None:
    """Iter 97: semivariance imbalance 15d >= +0.20 + HV doji after 2d pullback (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(23):
        cl = px + 2.5 if j % 2 == 0 else px - 0.4
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.2, min(px, cl) - 0.2, cl, 1000.0))
        px = cl
    for j in range(23, 25):
        cl = px - 0.4
        bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.1, cl - 0.1, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 0.8, px - 0.8, px + 0.1, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_svim15_p20_hv09_doji_r2n_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_svim15_p20_hv09_doji_r2n_crypto_long"
    assert cand.direction == "long"
    assert "swing_svim15_p20_hv09_doji_r2n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_svim15_p20_hv09_doji_r2n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_svim15_p20_hv09_doji_r2n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_svim15_p20_hv09_doji_r2n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_svim15_p20_hv09_doji_r2n_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_svim15_p20_hv09_doji_r2n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_svim15_p20_hv09_doji_r2n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_svim15_p20_hv09_doji_r2n_crypto_long(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 0.8, px - 0.8, px + 0.1, 600.0)]
    ) is None


def test_swing_rskew15_p40_hv09_rc90_ib_red_short_guards_and_parity() -> None:
    """Iter 98: positive 15d realized skewness + range compression + red IB >=0.90x (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(24):
        rng = 3.0 if j < 19 else 1.2
        cl = px + (4.5 if j == 18 else -0.2)
        hi = max(px, cl) + rng / 2.0
        lo = min(px, cl) - rng / 2.0
        bars.append(DailyBar(dates[j], px, hi, lo, cl, 1000.0))
        px = cl
    bars.append(DailyBar(dates[24], px, px + 1.5, px - 1.5, px + 0.2, 1000.0))
    trig = DailyBar(dates[25], px + 0.3, px + 1.0, px - 1.0, px - 0.2, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_rskew15_p40_hv09_rc90_ib_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rskew15_p40_hv09_rc90_ib_red_short"
    assert cand.direction == "short"
    assert "swing_rskew15_p40_hv09_rc90_ib_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rskew15_p40_hv09_rc90_ib_red_short" in SWING_SIGNAL_TYPES
    assert "swing_rskew15_p40_hv09_rc90_ib_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rskew15_p40_hv09_rc90_ib_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rskew15_p40_hv09_rc90_ib_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rskew15_p40_hv09_rc90_ib_red_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_rskew15_p40_hv09_rc90_ib_red_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], px + 0.3, px + 1.0, px - 1.0, px - 0.2, 500.0)]
    ) is None


def test_swing_cvc25_p25_dry85_piercing_long_guards_and_parity() -> None:
    """Iter 98: positive 25d CLV-log(vol) corr + dry piercing line <=0.85x (TQBR LONG)."""
    dates = _weekdays(35)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j % 2 == 0:
            bars.append(DailyBar(dates[j], px, px + 1.0, px - 1.0, px + 0.9, 2500.0))
            px += 0.5
        else:
            bars.append(DailyBar(dates[j], px, px + 1.0, px - 1.0, px - 0.9, 500.0))
            px -= 0.5
    bars.append(DailyBar(dates[25], px + 1.0, px + 1.2, px - 2.0, px - 1.8, 500.0))
    trig = DailyBar(dates[26], px - 2.3, px + 0.5, px - 2.5, px + 0.2, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_cvc25_p25_dry85_piercing_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_cvc25_p25_dry85_piercing_long"
    assert cand.direction == "long"
    assert "swing_cvc25_p25_dry85_piercing_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_cvc25_p25_dry85_piercing_long" in SWING_SIGNAL_TYPES
    assert "swing_cvc25_p25_dry85_piercing_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_cvc25_p25_dry85_piercing_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_cvc25_p25_dry85_piercing_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_cvc25_p25_dry85_piercing_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_cvc25_p25_dry85_piercing_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[26], px - 2.3, px + 0.5, px - 2.5, px + 0.2, 2000.0)]
    ) is None


def test_swing_rskew20_m40_dry80_bf90_bull_eng_long_guards_and_parity() -> None:
    """Iter 98: negative 20d realized skewness + body compression + dry bull engulfing (TQBR LONG)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        rng = 2.0
        body = 1.6 if j < 20 else 0.4
        if j == 15:
            cl = px - 5.0
            bars.append(DailyBar(dates[j], px, px + 0.2, cl - 0.2, cl, 1000.0))
        elif j % 2 == 0:
            cl = px + 0.3
            bars.append(DailyBar(dates[j], px, px + rng / 2.0, px - rng / 2.0, px + body / 2.0, 1000.0))
        else:
            cl = px - 0.1
            bars.append(DailyBar(dates[j], px, px + rng / 2.0, px - rng / 2.0, px - body / 2.0, 1000.0))
        px = cl
    bars.append(DailyBar(dates[25], px + 0.2, px + 1.0, px - 1.0, px - 0.2, 1000.0))
    trig = DailyBar(dates[26], px - 0.4, px + 1.0, px - 1.0, px + 0.5, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_rskew20_m40_dry80_bf90_bull_eng_long("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rskew20_m40_dry80_bf90_bull_eng_long"
    assert cand.direction == "long"
    assert "swing_rskew20_m40_dry80_bf90_bull_eng_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rskew20_m40_dry80_bf90_bull_eng_long" in SWING_SIGNAL_TYPES
    assert "swing_rskew20_m40_dry80_bf90_bull_eng_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rskew20_m40_dry80_bf90_bull_eng_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rskew20_m40_dry80_bf90_bull_eng_long("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rskew20_m40_dry80_bf90_bull_eng_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rskew20_m40_dry80_bf90_bull_eng_long(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dates[26], px - 0.4, px + 1.0, px - 1.0, px + 0.5, 1200.0)]
    ) is None


def test_swing_preff12_le12_hv10_gc80_nr7_red_short_guards_and_parity() -> None:
    """Iter 98: low 12d price-range efficiency + gap compression + HV red NR7 (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        gap = 2.0 if j < 20 else 0.1
        op = px + gap
        cl = px + (0.2 if j % 2 == 0 else -0.2)
        bars.append(DailyBar(dates[j], op, max(op, cl) + 2.0, min(op, cl) - 2.0, cl, 1000.0))
        px = cl
    trig = DailyBar(dates[25], px + 0.1, px + 0.4, px - 0.4, px - 0.1, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_preff12_le12_hv10_gc80_nr7_red_short("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_preff12_le12_hv10_gc80_nr7_red_short"
    assert cand.direction == "short"
    assert "swing_preff12_le12_hv10_gc80_nr7_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_preff12_le12_hv10_gc80_nr7_red_short" in SWING_SIGNAL_TYPES
    assert "swing_preff12_le12_hv10_gc80_nr7_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_preff12_le12_hv10_gc80_nr7_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_preff12_le12_hv10_gc80_nr7_red_short("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_preff12_le12_hv10_gc80_nr7_red_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_preff12_le12_hv10_gc80_nr7_red_short(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dates[25], px + 0.1, px + 0.4, px - 0.4, px - 0.1, 700.0)]
    ) is None


def test_swing_preff12_le20_dry85_cc90_shoot_crypto_short_guards_and_parity() -> None:
    """Iter 98: low 12d price-range efficiency + CLV compression + dry shooting star (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            cl = px + (0.9 if j % 2 == 0 else -0.9)
            bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.1, min(px, cl) - 0.1, cl, 1000.0))
        else:
            cl = px + 0.05
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 1.0, px - 1.0, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 2.0, px - 0.1, px - 0.2, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_preff12_le20_dry85_cc90_shoot_crypto_short"
    assert cand.direction == "short"
    assert "swing_preff12_le20_dry85_cc90_shoot_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_preff12_le20_dry85_cc90_shoot_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_preff12_le20_dry85_cc90_shoot_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 2.0, px - 0.1, px - 0.2, 1200.0)]
    ) is None


def test_swing_er20_le25_hv10_bf90_hang_man_crypto_short_guards_and_parity() -> None:
    """Iter 98: low 20d Kaufman ER + body compression + HV hanging man after 5d rise (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            cl = px + (2.0 if j % 2 == 0 else -1.9)
            bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.1, min(px, cl) - 0.1, cl, 1000.0))
        else:
            cl = px + 0.3
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 1.5, px - 1.5, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 0.1, px - 2.0, px - 0.2, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_er20_le25_hv10_bf90_hang_man_crypto_short"
    assert cand.direction == "short"
    assert "swing_er20_le25_hv10_bf90_hang_man_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_er20_le25_hv10_bf90_hang_man_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_er20_le25_hv10_bf90_hang_man_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short(
        "SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 0.1, px - 2.0, px - 0.2, 600.0)]
    ) is None


def test_swing_ulv20_p22_dry80_rc90_hi5_fail_short_guards_and_parity() -> None:
    """Iter 99: 20d upper-vs-lower CLV RMS asymmetry + range compression + dry hi5_fail (TQBR SHORT)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            bars.append(DailyBar(dates[j], px, px + 1.0, px - 1.0, px + 0.85, 1000.0))
            px += 0.2
        else:
            bars.append(DailyBar(dates[j], px, px + 0.45, px - 0.45, px + 0.35, 1000.0))
    trig = DailyBar(dates[25], px + 0.1, px + 0.8, px - 0.6, px - 0.2, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ulv20_p22_dry80_rc90_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_ulv20_p22_dry80_rc90_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ulv20_p22_dry80_rc90_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_ulv20_p22_dry80_rc90_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], px + 0.1, px + 0.8, px - 0.6, px - 0.2, 1200.0)]
    ) is None


def test_swing_vslp20_p40_dry85_gc80_maru_grn_long_guards_and_parity() -> None:
    """Iter 99: rising 20d log-volume slope + gap compression + dry green marubozu (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        op = px + (0.8 if (j < 20 and j % 2 == 0) else (-0.8 if j < 20 else 0.0))
        cl = op + 0.2
        bars.append(DailyBar(dates[j], op, max(op, cl) + 0.5, min(op, cl) - 0.5, cl, 100.0 + 200.0 * j))
        px = cl
    trig = DailyBar(dates[25], px, px + 1.0, px, px + 0.9, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_vslp20_p40_dry85_gc80_maru_grn_long("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vslp20_p40_dry85_gc80_maru_grn_long"
    assert cand.direction == "long"
    assert "swing_vslp20_p40_dry85_gc80_maru_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vslp20_p40_dry85_gc80_maru_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_vslp20_p40_dry85_gc80_maru_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vslp20_p40_dry85_gc80_maru_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vslp20_p40_dry85_gc80_maru_grn_long("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vslp20_p40_dry85_gc80_maru_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_vslp20_p40_dry85_gc80_maru_grn_long(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dates[25], px, px + 1.0, px, px + 0.9, 5000.0)]
    ) is None


def test_swing_vslp20_p25_dry85_rc90_bull_eng_long_guards_and_parity() -> None:
    """Iter 99: rising 20d log-volume slope + range compression + dry bull engulfing (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        vol = 100.0 + 200.0 * j
        if j < 20:
            bars.append(DailyBar(dates[j], px, px + 1.5, px - 1.5, px + 0.2, vol))
        elif j < 24:
            bars.append(DailyBar(dates[j], px, px + 0.6, px - 0.6, px + 0.1, vol))
        else:
            bars.append(DailyBar(dates[j], px + 0.4, px + 0.5, px - 0.5, px - 0.4, vol))
    trig = DailyBar(dates[25], px - 0.5, px + 0.6, px - 0.6, px + 0.5, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_vslp20_p25_dry85_rc90_bull_eng_long("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vslp20_p25_dry85_rc90_bull_eng_long"
    assert cand.direction == "long"
    assert "swing_vslp20_p25_dry85_rc90_bull_eng_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vslp20_p25_dry85_rc90_bull_eng_long" in SWING_SIGNAL_TYPES
    assert "swing_vslp20_p25_dry85_rc90_bull_eng_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vslp20_p25_dry85_rc90_bull_eng_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vslp20_p25_dry85_rc90_bull_eng_long("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vslp20_p25_dry85_rc90_bull_eng_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_vslp20_p25_dry85_rc90_bull_eng_long(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dates[25], px - 0.5, px + 0.6, px - 0.6, px + 0.5, 5000.0)]
    ) is None


def test_swing_rskew15_m40_dry85_cc90_hi5_fail_short_guards_and_parity() -> None:
    """Iter 99: negative 15d realized skewness + CLV compression + dry hi5_fail (TQBR SHORT)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            step = -5.0 if j == 15 else (0.6 if j % 2 == 0 else -0.4)
            cl = px + step
            hi = max(px, cl) + 0.1
            lo = min(px, cl) - 0.1
            bars.append(DailyBar(dates[j], px, hi, lo, cl, 1000.0))
            px = cl
        else:
            bars.append(DailyBar(dates[j], px, px + 0.5, px - 0.5, px + 0.05, 1000.0))
    trig = DailyBar(dates[25], px + 0.2, px + 0.9, px - 0.5, px - 0.2, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short("ROSN", "ROSN_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rskew15_m40_dry85_cc90_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_rskew15_m40_dry85_cc90_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rskew15_m40_dry85_cc90_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_rskew15_m40_dry85_cc90_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short("ROSN", "ROSN_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short(
        "ROSN", "ROSN_TQBR", [*bars, DailyBar(dates[25], px + 0.2, px + 0.9, px - 0.5, px - 0.2, 1200.0)]
    ) is None


def test_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long_guards_and_parity() -> None:
    """Iter 99: declining 15d log-volume slope + range compression + red->green (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        vol = 4000.0 if j < 15 else 1000.0
        if j < 20:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 1.5, px - 1.5, px + 0.1, vol))
        elif j < 24:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.6, px - 0.6, px + 0.1, vol))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), px + 0.3, px + 0.5, px - 0.5, px - 0.3, vol))
    trig = DailyBar(base_dt + timedelta(days=25), px - 0.2, px + 0.5, px - 0.5, px + 0.3, 2300.0)
    sample = [*bars, trig]

    cand = detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long"
    assert cand.direction == "long"
    assert "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px - 0.2, px + 0.5, px - 0.5, px + 0.3, 1200.0)]
    ) is None


def test_swing_ulv15_p12_dry95_bear_eng_crypto_short_guards_and_parity() -> None:
    """Iter 99: 15d upper-vs-lower CLV RMS asymmetry + dry bear engulfing (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 24:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 1.0, px - 1.0, px + 0.85, 1000.0))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), px - 0.3, px + 0.55, px - 0.4, px + 0.5, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), px + 0.55, px + 0.6, px - 0.45, px - 0.4, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_ulv15_p12_dry95_bear_eng_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_ulv15_p12_dry95_bear_eng_crypto_short"
    assert cand.direction == "short"
    assert "swing_ulv15_p12_dry95_bear_eng_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_ulv15_p12_dry95_bear_eng_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_ulv15_p12_dry95_bear_eng_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_ulv15_p12_dry95_bear_eng_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_ulv15_p12_dry95_bear_eng_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_ulv15_p12_dry95_bear_eng_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_ulv15_p12_dry95_bear_eng_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_ulv15_p12_dry95_bear_eng_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px + 0.55, px + 0.6, px - 0.45, px - 0.4, 1200.0)]
    ) is None


def test_swing_vcv15_ge105_dry80_evstar_short_guards_and_parity() -> None:
    """Iter 100: 15d volume CV >= 1.05 + dry evening star (TQBR SHORT)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(23):
        vol = 20000.0 if j == 15 else 1000.0
        bars.append(DailyBar(dates[j], px, px + 1.0, px - 1.0, px + 0.2, vol))
    b2 = DailyBar(dates[23], px, px + 1.2, px - 0.2, px + 1.0, 1000.0)
    b1 = DailyBar(dates[24], px + 1.0, px + 1.6, px + 0.4, px + 1.1, 1000.0)
    trig = DailyBar(dates[25], px + 1.0, px + 1.2, px - 0.2, px + 0.1, 1000.0)
    sample = [*bars, b2, b1, trig]

    cand = detect_swing_vcv15_ge105_dry80_evstar_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vcv15_ge105_dry80_evstar_short"
    assert cand.direction == "short"
    assert "swing_vcv15_ge105_dry80_evstar_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vcv15_ge105_dry80_evstar_short" in SWING_SIGNAL_TYPES
    assert "swing_vcv15_ge105_dry80_evstar_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vcv15_ge105_dry80_evstar_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vcv15_ge105_dry80_evstar_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vcv15_ge105_dry80_evstar_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_vcv15_ge105_dry80_evstar_short(
        "SBER", "SBER_TQBR", [*bars, b2, b1, DailyBar(dates[25], px + 1.0, px + 1.2, px - 0.2, px + 0.1, 3000.0)]
    ) is None


def test_swing_clvac20_ge15_hv09_rc90_shoot_short_guards_and_parity() -> None:
    """Iter 100: 20d CLV lag-1 autocorrelation >= +0.15 + range compression + shooting star (TQBR SHORT)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        clv_up = (j // 5) % 2 == 0
        if j < 20:
            cl = px + (0.8 if clv_up else -0.8)
            bars.append(DailyBar(dates[j], px, px + 1.0, px - 1.0, cl, 1000.0))
        else:
            cl = px + (0.35 if clv_up else -0.35)
            bars.append(DailyBar(dates[j], px, px + 0.5, px - 0.5, cl, 1000.0))
    trig = DailyBar(dates[25], px, px + 2.0, px - 0.1, px - 0.2, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_clvac20_ge15_hv09_rc90_shoot_short("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvac20_ge15_hv09_rc90_shoot_short"
    assert cand.direction == "short"
    assert "swing_clvac20_ge15_hv09_rc90_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvac20_ge15_hv09_rc90_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_clvac20_ge15_hv09_rc90_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvac20_ge15_hv09_rc90_shoot_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_clvac20_ge15_hv09_rc90_shoot_short("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_clvac20_ge15_hv09_rc90_shoot_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_clvac20_ge15_hv09_rc90_shoot_short(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dates[25], px, px + 2.0, px - 0.1, px - 0.2, 600.0)]
    ) is None


def test_swing_clvac15_ge30_dry85_bf90_nr7_grn_long_guards_and_parity() -> None:
    """Iter 100: 15d CLV lag-1 autocorrelation >= +0.30 + body compression + dry green NR7 (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        clv_up = (j // 4) % 2 == 0
        if j < 20:
            op = px - (0.6 if clv_up else -0.6)
            cl = px + (0.6 if clv_up else -0.6)
            bars.append(DailyBar(dates[j], op, px + 1.0, px - 1.0, cl, 1000.0))
        else:
            op = px - (0.15 if clv_up else -0.15)
            cl = px + (0.15 if clv_up else -0.15)
            bars.append(DailyBar(dates[j], op, px + 1.0, px - 1.0, cl, 1000.0))
    trig = DailyBar(dates[25], px - 0.05, px + 0.5, px - 0.1, px + 0.4, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvac15_ge30_dry85_bf90_nr7_grn_long"
    assert cand.direction == "long"
    assert "swing_clvac15_ge30_dry85_bf90_nr7_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvac15_ge30_dry85_bf90_nr7_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_clvac15_ge30_dry85_bf90_nr7_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dates[25], px - 0.05, px + 0.5, px - 0.1, px + 0.4, 1200.0)]
    ) is None


def test_swing_rskew15_m40_hv10_gc80_shoot_short_guards_and_parity() -> None:
    """Iter 100: negative 15d realized skewness + gap compression + HV shooting star (TQBR SHORT)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            op = px + (1.0 if j % 2 == 0 else -1.0)
            step = -5.0 if j == 15 else (0.5 if j % 2 == 0 else -0.3)
            cl = px + step
            bars.append(DailyBar(dates[j], op, max(op, cl) + 0.2, min(op, cl) - 0.2, cl, 1000.0))
            px = cl
        else:
            bars.append(DailyBar(dates[j], px, px + 0.4, px - 0.4, px + 0.1, 1000.0))
    trig = DailyBar(dates[25], px, px + 2.0, px - 0.1, px - 0.2, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_rskew15_m40_hv10_gc80_shoot_short("ROSN", "ROSN_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_rskew15_m40_hv10_gc80_shoot_short"
    assert cand.direction == "short"
    assert "swing_rskew15_m40_hv10_gc80_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_rskew15_m40_hv10_gc80_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_rskew15_m40_hv10_gc80_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_rskew15_m40_hv10_gc80_shoot_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_rskew15_m40_hv10_gc80_shoot_short("ROSN", "ROSN_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rskew15_m40_hv10_gc80_shoot_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_rskew15_m40_hv10_gc80_shoot_short(
        "ROSN", "ROSN_TQBR", [*bars, DailyBar(dates[25], px, px + 2.0, px - 0.1, px - 0.2, 600.0)]
    ) is None


def test_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long_guards_and_parity() -> None:
    """Iter 100: 15d up-day volume share >= 0.55 + CLV compression + dry doji after 2d dip (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            up = j % 2 == 0
            cl = px + (0.6 if up else -0.4)
            bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.1, min(px, cl) - 0.1, cl, 1500.0 if up else 700.0))
            px = cl
        elif j < 23:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.6, px - 0.6, px + 0.1, 1500.0))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.6, px - 0.6, px - 0.1, 700.0))
            px -= 0.1
    trig = DailyBar(base_dt + timedelta(days=25), px - 0.05, px + 0.5, px - 0.5, px - 0.02, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long"
    assert cand.direction == "long"
    assert "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px - 0.05, px + 0.5, px - 0.5, px - 0.02, 2000.0)]
    ) is None


def test_swing_vslp25_m40_dry95_doji_r2n_crypto_long_guards_and_parity() -> None:
    """Iter 100: declining 25d log-volume slope <= -0.40 + dry doji after 2d dip (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        vol = 4000.0 - 120.0 * j
        cl = px - (0.3 if j >= 22 else 0.0)
        bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.6, px - 0.6, cl, vol))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px - 0.05, px + 0.5, px - 0.5, px - 0.02, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vslp25_m40_dry95_doji_r2n_crypto_long"
    assert cand.direction == "long"
    assert "swing_vslp25_m40_dry95_doji_r2n_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vslp25_m40_dry95_doji_r2n_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_vslp25_m40_dry95_doji_r2n_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long(
        "SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px - 0.05, px + 0.5, px - 0.5, px - 0.02, 4000.0)]
    ) is None


def test_swing_clvac25_ge30_rc90_ib_grn_long_guards_and_parity() -> None:
    """Iter 101: 25d CLV lag-1 persistence >= +0.30 + range compression + green IB (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 13:
            bars.append(DailyBar(dates[j], px, px + 2.0, px - 0.2, px + 1.8, 1000.0))
        elif j < 20:
            bars.append(DailyBar(dates[j], px, px + 0.2, px - 2.0, px - 1.8, 1000.0))
        elif j < 24:
            bars.append(DailyBar(dates[j], px, px + 0.1, px - 0.7, px - 0.5, 1000.0))
        else:
            bars.append(DailyBar(dates[j], px, px + 0.6, px - 0.8, px - 0.2, 1000.0))
    trig = DailyBar(dates[25], px - 0.1, px + 0.4, px - 0.4, px + 0.1, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_clvac25_ge30_rc90_ib_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_clvac25_ge30_rc90_ib_grn_long"
    assert cand.direction == "long"
    assert "swing_clvac25_ge30_rc90_ib_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_clvac25_ge30_rc90_ib_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_clvac25_ge30_rc90_ib_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_clvac25_ge30_rc90_ib_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_clvac25_ge30_rc90_ib_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_clvac25_ge30_rc90_ib_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_clvac25_ge30_rc90_ib_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], px + 0.1, px + 0.4, px - 0.4, px - 0.1, 1000.0)]
    ) is None


def test_swing_retac20_le25_dry80_gc85_shoot_short_guards_and_parity() -> None:
    """Iter 101: negative 20d return lag-1 autocorr + gap compression + dry shooting star (TQBR SHORT)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            gap = 1.0 if j % 2 == 0 else -1.0
            op = px + gap
            cl = px + (1.5 if j % 2 == 0 else -1.5)
            bars.append(DailyBar(dates[j], op, max(op, cl) + 0.2, min(op, cl) - 0.2, cl, 1000.0))
            px = cl
        else:
            cl = px + (1.5 if j % 2 == 0 else -1.5)
            bars.append(DailyBar(dates[j], px, max(px, cl) + 0.2, min(px, cl) - 0.2, cl, 1000.0))
            px = cl
    trig = DailyBar(dates[25], px, px + 2.0, px - 0.1, px - 0.2, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_retac20_le25_dry80_gc85_shoot_short("GAZP", "GAZP_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_retac20_le25_dry80_gc85_shoot_short"
    assert cand.direction == "short"
    assert "swing_retac20_le25_dry80_gc85_shoot_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_retac20_le25_dry80_gc85_shoot_short" in SWING_SIGNAL_TYPES
    assert "swing_retac20_le25_dry80_gc85_shoot_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_retac20_le25_dry80_gc85_shoot_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_retac20_le25_dry80_gc85_shoot_short("GAZP", "GAZP_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_retac20_le25_dry80_gc85_shoot_short("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_retac20_le25_dry80_gc85_shoot_short(
        "GAZP", "GAZP_TQBR", [*bars, DailyBar(dates[25], px, px + 2.0, px - 0.1, px - 0.2, 1200.0)]
    ) is None


def test_swing_vwsk20_p40_dry80_bf90_out_grn_long_guards_and_parity() -> None:
    """Iter 101: positive 20d vol-weighted return skew + body compression + dry green outside bar (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            step = 5.0 if j == 14 else (-0.3 if j % 2 == 0 else 0.1)
            vol = 4000.0 if j == 14 else 1000.0
            op = px
            cl = px + step
            hi = max(op, cl) + 0.1
            lo = min(op, cl) - 0.1
            bars.append(DailyBar(dates[j], op, hi, lo, cl, vol))
            px = cl
        else:
            bars.append(DailyBar(dates[j], px, px + 0.5, px - 0.5, px + 0.05, 1000.0))
    trig = DailyBar(dates[25], px - 0.3, px + 0.9, px - 0.9, px + 0.3, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_vwsk20_p40_dry80_bf90_out_grn_long("LKOH", "LKOH_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vwsk20_p40_dry80_bf90_out_grn_long"
    assert cand.direction == "long"
    assert "swing_vwsk20_p40_dry80_bf90_out_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vwsk20_p40_dry80_bf90_out_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_vwsk20_p40_dry80_bf90_out_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vwsk20_p40_dry80_bf90_out_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vwsk20_p40_dry80_bf90_out_grn_long("LKOH", "LKOH_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vwsk20_p40_dry80_bf90_out_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_vwsk20_p40_dry80_bf90_out_grn_long(
        "LKOH", "LKOH_TQBR", [*bars, DailyBar(dates[25], px - 0.3, px + 0.9, px - 0.9, px + 0.3, 1500.0)]
    ) is None


def test_swing_retac20_ge25_rc90_out_grn_long_guards_and_parity() -> None:
    """Iter 101: positive 20d return lag-1 autocorr + range compression + green outside bar (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 15:
            cl = px + 2.0
            bars.append(DailyBar(dates[j], px, cl + 0.2, px - 0.2, cl, 1000.0))
            px = cl
        elif j < 20:
            cl = px - 2.0
            bars.append(DailyBar(dates[j], px, px + 0.2, cl - 0.2, cl, 1000.0))
            px = cl
        else:
            cl = px - 0.4
            bars.append(DailyBar(dates[j], px, px + 0.2, cl - 0.2, cl, 1000.0))
            px = cl
    trig = DailyBar(dates[25], px - 0.1, px + 0.7, px - 0.9, px + 0.2, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_retac20_ge25_rc90_out_grn_long("ROSN", "ROSN_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_retac20_ge25_rc90_out_grn_long"
    assert cand.direction == "long"
    assert "swing_retac20_ge25_rc90_out_grn_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_retac20_ge25_rc90_out_grn_long" in SWING_SIGNAL_TYPES
    assert "swing_retac20_ge25_rc90_out_grn_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_retac20_ge25_rc90_out_grn_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_retac20_ge25_rc90_out_grn_long("ROSN", "ROSN_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_retac20_ge25_rc90_out_grn_long("SiH7", "SiH7_SPBFUT", sample) is None
    assert detect_swing_retac20_ge25_rc90_out_grn_long(
        "ROSN", "ROSN_TQBR", [*bars, DailyBar(dates[25], px + 0.1, px + 0.7, px - 0.9, px - 0.2, 1000.0)]
    ) is None


def test_swing_retac20_le25_nr7_red_crypto_short_guards_and_parity() -> None:
    """Iter 101: negative 20d return lag-1 autocorr + red NR7 (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        cl = px + (1.5 if j % 2 == 0 else -1.5)
        bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, cl) + 0.3, min(px, cl) - 0.3, cl, 1000.0))
        px = cl
    trig = DailyBar(base_dt + timedelta(days=25), px + 0.1, px + 0.2, px - 0.2, px - 0.1, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_retac20_le25_nr7_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_retac20_le25_nr7_red_crypto_short"
    assert cand.direction == "short"
    assert "swing_retac20_le25_nr7_red_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_retac20_le25_nr7_red_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_retac20_le25_nr7_red_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_retac20_le25_nr7_red_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_retac20_le25_nr7_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_retac20_le25_nr7_red_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_retac20_le25_nr7_red_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_retac20_le25_nr7_red_crypto_short(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px - 0.1, px + 0.2, px - 0.2, px + 0.1, 1000.0)]
    ) is None


def test_swing_retac15_ge10_dry95_mstar_crypto_long_guards_and_parity() -> None:
    """Iter 101: positive 15d return lag-1 autocorr + dry morning star (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 18:
            cl = px + 1.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, cl + 0.2, px - 0.2, cl, 1000.0))
            px = cl
        elif j < 24:
            cl = px - 1.5
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.2, cl - 0.2, cl, 1000.0))
            px = cl
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 0.6, px - 0.6, px + 0.05, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 1.2, px - 0.1, px + 1.0, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_retac15_ge10_dry95_mstar_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_retac15_ge10_dry95_mstar_crypto_long"
    assert cand.direction == "long"
    assert "swing_retac15_ge10_dry95_mstar_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_retac15_ge10_dry95_mstar_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_retac15_ge10_dry95_mstar_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_retac15_ge10_dry95_mstar_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_retac15_ge10_dry95_mstar_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_retac15_ge10_dry95_mstar_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_retac15_ge10_dry95_mstar_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_retac15_ge10_dry95_mstar_crypto_long(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 1.2, px - 0.1, px + 1.0, 2000.0)]
    ) is None


def test_swing_srun20_p110_rc90_nr7_red_short_guards_and_parity() -> None:
    """Iter 102: 20d positive return sign-run streak + range coil + red NR7 (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        rng_half = 3.0 if j < 20 else 1.2
        bars.append(DailyBar(dates[j], px, px + rng_half, px - rng_half + 0.5, px + 0.6, 1000.0))
        px += 0.6
    trig = DailyBar(dates[25], px + 0.1, px + 0.25, px - 0.25, px - 0.1, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_srun20_p110_rc90_nr7_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_srun20_p110_rc90_nr7_red_short"
    assert cand.direction == "short"
    assert "swing_srun20_p110_rc90_nr7_red_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_srun20_p110_rc90_nr7_red_short" in SWING_SIGNAL_TYPES
    assert "swing_srun20_p110_rc90_nr7_red_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_srun20_p110_rc90_nr7_red_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_srun20_p110_rc90_nr7_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_srun20_p110_rc90_nr7_red_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_srun20_p110_rc90_nr7_red_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], px - 0.1, px + 0.25, px - 0.25, px + 0.1, 1000.0)]
    ) is None


def test_swing_retac15_le25_dry80_gc80_piercing_long_guards_and_parity() -> None:
    """Iter 102: negative 15d return lag-1 autocorr + gap coil + dry piercing (TQBR LONG)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        gap = 1.5 if j < 19 else 0.05
        op = px + (gap if j % 2 == 0 else -gap)
        if j == 24:
            bars.append(DailyBar(dates[j], op + 1.5, op + 1.8, op - 0.3, op - 0.2, 1000.0))
            px = op - 0.2
        else:
            cl = op + (1.4 if j % 2 == 0 else -1.4)
            bars.append(DailyBar(dates[j], op, max(op, cl) + 0.3, min(op, cl) - 0.3, cl, 1000.0))
            px = cl
    trig = DailyBar(dates[25], px - 0.1, px + 1.4, px - 0.2, px + 1.2, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_retac15_le25_dry80_gc80_piercing_long("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_retac15_le25_dry80_gc80_piercing_long"
    assert cand.direction == "long"
    assert "swing_retac15_le25_dry80_gc80_piercing_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_retac15_le25_dry80_gc80_piercing_long" in SWING_SIGNAL_TYPES
    assert "swing_retac15_le25_dry80_gc80_piercing_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_retac15_le25_dry80_gc80_piercing_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_retac15_le25_dry80_gc80_piercing_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_retac15_le25_dry80_gc80_piercing_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_retac15_le25_dry80_gc80_piercing_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], px - 0.1, px + 1.4, px - 0.2, px + 1.2, 1200.0)]
    ) is None


def test_swing_gkp20_ge120_dry80_hi5_fail_short_guards_and_parity() -> None:
    """Iter 102: high 20d GK/Parkinson churn + dry 5d failed-high reversal (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = [
        DailyBar(dates[j], 100.0, 102.0, 98.0, 100.05 if j % 2 == 0 else 99.95, 1000.0)
        for j in range(25)
    ]
    trig = DailyBar(dates[25], 101.8, 103.0, 100.2, 100.5, 650.0)
    sample = [*bars, trig]

    cand = detect_swing_gkp20_ge120_dry80_hi5_fail_short("SBER", "SBER_TQBR", sample)
    assert cand is not None
    assert cand.signal_type == "swing_gkp20_ge120_dry80_hi5_fail_short"
    assert cand.direction == "short"
    assert "swing_gkp20_ge120_dry80_hi5_fail_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_gkp20_ge120_dry80_hi5_fail_short" in SWING_SIGNAL_TYPES
    assert "swing_gkp20_ge120_dry80_hi5_fail_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_gkp20_ge120_dry80_hi5_fail_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_gkp20_ge120_dry80_hi5_fail_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_gkp20_ge120_dry80_hi5_fail_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_gkp20_ge120_dry80_hi5_fail_short(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], 101.8, 103.0, 100.2, 100.5, 1500.0)]
    ) is None


def test_swing_vac25_ge15_dry105_rc90_piercing_crypto_long_guards_and_parity() -> None:
    """Iter 102: 25d volume lag-1 autocorr + range coil + piercing (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(29):
        vol = 500.0 + 40.0 * j if j < 20 else 1300.0 + 40.0 * (j - 20)
        rh = 3.0 if j < 23 else 1.2
        if j == 28:
            bars.append(DailyBar(base_dt + timedelta(days=j), 101.5, 101.8, 99.7, 99.8, 1600.0))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.0 + rh, 100.0 - rh, 100.2, vol))
    trig = DailyBar(base_dt + timedelta(days=29), 99.6, 101.2, 99.5, 100.9, 1000.0)
    sample = [*bars, trig]

    cand = detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_vac25_ge15_dry105_rc90_piercing_crypto_long"
    assert cand.direction == "long"
    assert "swing_vac25_ge15_dry105_rc90_piercing_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_vac25_ge15_dry105_rc90_piercing_crypto_long" in SWING_SIGNAL_TYPES
    assert "swing_vac25_ge15_dry105_rc90_piercing_crypto_long" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long in SWING_LAB_DETECTORS

    cand_120 = detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=29), 99.6, 101.2, 99.5, 100.9, 2500.0)]
    ) is None


def test_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short_guards_and_parity() -> None:
    """Iter 102: expanding GK/Parkinson churn (5/20 >= 1.15) + doji after 2d rally (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        if j < 20:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 2.0, px - 0.1, px + 1.9, 1000.0))
            px += 0.5
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, px + 2.0, px - 2.0, px + 0.05, 1000.0))
            px += 0.5
    trig = DailyBar(base_dt + timedelta(days=25), px, px + 2.0, px - 2.0, px + 0.05, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None
    assert cand.signal_type == "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short"
    assert cand.direction == "short"
    assert "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short" in SWING_SIGNAL_TYPES
    assert "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short" in SWING_SIGNAL_LABELS_RU
    assert detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short in SWING_LAB_DETECTORS

    cand_120 = detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short("SBER", "SBER_TQBR", sample) is None
    assert detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short(
        "ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", [*bars, DailyBar(base_dt + timedelta(days=25), px, px + 2.0, px - 2.0, px + 0.05, 500.0)]
    ) is None


def test_swing_gkp15_le94_hv10_cc90_ib_grn_long_guards_and_parity() -> None:
    """Iter 103: low 15d GK/Parkinson churn + CLV coil + high-vol green inside bar (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    for j in range(25):
        if j < 20:
            if j % 2 == 0:
                bars.append(DailyBar(dates[j], 98.0, 102.0, 98.0, 102.0, 1000.0))
            else:
                bars.append(DailyBar(dates[j], 102.0, 102.0, 98.0, 98.0, 1000.0))
        elif j == 24:
            bars.append(DailyBar(dates[j], 98.0, 102.0, 98.0, 102.0, 1000.0))
        else:
            bars.append(DailyBar(dates[j], 98.0, 102.0, 98.0, 102.0, 1000.0))
    trig = DailyBar(dates[25], 99.0, 101.5, 98.5, 101.4, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_gkp15_le94_hv10_cc90_ib_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_gkp15_le94_hv10_cc90_ib_grn_long"
    assert detect_swing_gkp15_le94_hv10_cc90_ib_grn_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_gkp15_le94_hv10_cc90_ib_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_gkp15_le94_hv10_cc90_ib_grn_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_gkp15_le94_hv10_cc90_ib_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[25], 99.0, 101.5, 98.5, 101.4, 500.0)]
    ) is None


def test_swing_vac15_le30_gc80_ib_grn_long_guards_and_parity() -> None:
    """Iter 103: negative 15d volume lag-1 autocorr + gap coil + green inside bar (TQBR LONG)."""
    dates = _weekdays(26)
    bars: list[DailyBar] = []
    for j in range(25):
        v = 2000.0 if j % 2 == 0 else 400.0
        o = 102.0 if j < 20 else 100.0
        bars.append(DailyBar(dates[j], o, 104.0, 96.0, 100.0, v))
    trig = DailyBar(dates[25], 100.0, 103.0, 97.0, 101.0, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_vac15_le30_gc80_ib_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_vac15_le30_gc80_ib_grn_long"
    assert detect_swing_vac15_le30_gc80_ib_grn_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vac15_le30_gc80_ib_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vac15_le30_gc80_ib_grn_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_srun25_m110_hv09_gc80_brk5_grn_long_guards_and_parity() -> None:
    """Iter 103: bearish 25d sign-run streak + gap coil + 5d high green breakout (TQBR LONG)."""
    dates = _weekdays(27)
    bars: list[DailyBar] = []
    px = 130.0
    for j in range(26):
        o = px + (3.0 if j < 21 else 1.0)
        bars.append(DailyBar(dates[j], o, o + 1.0, px - 1.0, px, 1000.0))
        px -= 1.0
    trig = DailyBar(dates[26], px + 1.0, px + 10.0, px, px + 9.5, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_srun25_m110_hv09_gc80_brk5_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_srun25_m110_hv09_gc80_brk5_grn_long"
    assert detect_swing_srun25_m110_hv09_gc80_brk5_grn_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_srun25_m110_hv09_gc80_brk5_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_srun25_m110_hv09_gc80_brk5_grn_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_srun25_m110_hv09_gc80_brk5_grn_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[26], px + 1.0, px + 10.0, px, px + 9.5, 500.0)]
    ) is None


def test_swing_imp20_m30_dry85_gc80_hammer_long_guards_and_parity() -> None:
    """Iter 103: downside Amihud impact asymmetry + gap coil + dry hammer (TQBR LONG)."""
    dates = _weekdays(27)
    bars: list[DailyBar] = []
    prev_c = 100.0
    for j in range(26):
        o = (103.0 if j < 22 else prev_c)
        if j % 2 == 0:
            c = o + 0.5
            bars.append(DailyBar(dates[j], o, c + 0.5, o - 0.5, c, 3000.0))
        else:
            c = o - 3.5
            bars.append(DailyBar(dates[j], o, o + 0.5, c - 0.5, c, 500.0))
        prev_c = c
    trig = DailyBar(dates[26], prev_c, prev_c + 0.3, prev_c - 4.0, prev_c - 0.2, 400.0)
    sample = [*bars, trig]

    cand = detect_swing_imp20_m30_dry85_gc80_hammer_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_imp20_m30_dry85_gc80_hammer_long"
    assert detect_swing_imp20_m30_dry85_gc80_hammer_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_imp20_m30_dry85_gc80_hammer_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_imp20_m30_dry85_gc80_hammer_long("SRH7", "SRH7_SPBFUT", sample) is None
    assert detect_swing_imp20_m30_dry85_gc80_hammer_long(
        "SBER", "SBER_TQBR", [*bars, DailyBar(dates[26], prev_c, prev_c + 0.3, prev_c - 4.0, prev_c - 0.2, 4000.0)]
    ) is None


def test_swing_imp15_p10_hv10_ib_grn_crypto_long_guards_and_parity() -> None:
    """Iter 103: upside Amihud impact asymmetry + high-vol green inside bar (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        if j % 2 == 0:
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 105.0, 99.0, 104.0, 500.0))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 101.0, 98.0, 99.5, 3000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 100.0, 104.0, 99.5, 102.0, 2000.0)
    sample = [*bars, trig]

    cand = detect_swing_imp15_p10_hv10_ib_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_imp15_p10_hv10_ib_grn_crypto_long"
    assert detect_swing_imp15_p10_hv10_ib_grn_crypto_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_imp15_p10_hv10_ib_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_imp15_p10_hv10_ib_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_imp15_p10_hv10_ib_grn_crypto_long("SBER", "SBER_TQBR", sample) is None


def test_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long_guards_and_parity() -> None:
    """Iter 103: smooth volume (mean/median <= 1.05) + CLV coil + green marubozu (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        if j < 20:
            if j % 2 == 0:
                bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 102.0, 98.0, 102.0, 1000.0))
            else:
                bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 102.0, 98.0, 98.0, 1000.0))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 102.0, 98.0, 101.0, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 99.0, 102.0, 98.8, 101.9, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long"
    assert detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long("SBER", "SBER_TQBR", sample) is None


def test_swing_vwz20_p130_dry95_mstar_crypto_long_guards_and_parity() -> None:
    """Iter 103: close >= +1.30 sigma above 20d VWAP + dry morning star (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(23):
        bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 101.0, 99.0, 100.0, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=23), 105.0, 105.5, 102.0, 102.2, 1000.0))
    bars.append(DailyBar(base_dt + timedelta(days=24), 102.1, 104.0, 101.0, 102.2, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 102.5, 106.5, 102.2, 106.0, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_vwz20_p130_dry95_mstar_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_vwz20_p130_dry95_mstar_crypto_long"
    assert detect_swing_vwz20_p130_dry95_mstar_crypto_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vwz20_p130_dry95_mstar_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vwz20_p130_dry95_mstar_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vwz20_p130_dry95_mstar_crypto_long("SBER", "SBER_TQBR", sample) is None


def test_swing_imp25_p15_hv09_nr7_red_short_guards_and_parity() -> None:
    """Iter 104: upside Amihud impact asymmetry + high-vol red NR7 (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    for j in range(26):
        if j % 2 == 0:
            bars.append(DailyBar(dates[j], 100.0, 106.0, 99.0, 105.0, 500.0))
        else:
            bars.append(DailyBar(dates[j], 100.0, 101.0, 97.5, 99.5, 3000.0))
    trig = DailyBar(dates[26], 100.5, 100.7, 99.7, 99.8, 2200.0)
    sample = [*bars, trig]

    cand = detect_swing_imp25_p15_hv09_nr7_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_imp25_p15_hv09_nr7_red_short"
    assert detect_swing_imp25_p15_hv09_nr7_red_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_imp25_p15_hv09_nr7_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_imp25_p15_hv09_nr7_red_short("SRH7", "SRH7_SPBFUT", sample) is None
    assert (
        detect_swing_imp25_p15_hv09_nr7_red_short(
            "SBER", "SBER_TQBR", [*bars, DailyBar(dates[26], 100.5, 100.7, 99.7, 99.8, 500.0)]
        )
        is None
    )


def test_swing_vr3_20_ge135_hv09_shoot_short_guards_and_parity() -> None:
    """Iter 104: Lo-MacKinlay VR(3,20) >= 1.35 + shooting star >= 0.90x (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        nxt = px * (1.02 if (j // 4) % 2 == 0 else 0.98)
        bars.append(DailyBar(dates[j], px, max(px, nxt) + 0.5, min(px, nxt) - 0.5, nxt, 1000.0))
        px = nxt
    trig = DailyBar(dates[25], px, px + 4.0, px - 0.1, px + 0.2, 1100.0)
    sample = [*bars, trig]

    cand = detect_swing_vr3_20_ge135_hv09_shoot_short("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_vr3_20_ge135_hv09_shoot_short"
    assert detect_swing_vr3_20_ge135_hv09_shoot_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vr3_20_ge135_hv09_shoot_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vr3_20_ge135_hv09_shoot_short("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_vr3_15_ge135_dry80_cc90_shoot_short_guards_and_parity() -> None:
    """Iter 104: Lo-MacKinlay VR(3,15) >= 1.35 + CLV coil + dry shooting star (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        nxt = px * (1.025 if (j // 4) % 2 == 0 else 0.975)
        if j < 20:
            hi = nxt + (0.2 if j % 2 == 0 else 2.0)
            lo = nxt - (2.0 if j % 2 == 0 else 0.2)
            bars.append(DailyBar(dates[j], px, max(px, hi), min(px, lo), nxt, 1000.0))
            px = nxt
        else:
            hi = nxt + 2.0
            lo = nxt - 2.0
            bars.append(DailyBar(dates[j], px, max(px, hi), min(px, lo), nxt, 1000.0))
            px = nxt
    trig = DailyBar(dates[25], px, px + 4.0, px - 0.2, px + 0.1, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_vr3_15_ge135_dry80_cc90_shoot_short("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_vr3_15_ge135_dry80_cc90_shoot_short"
    assert detect_swing_vr3_15_ge135_dry80_cc90_shoot_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vr3_15_ge135_dry80_cc90_shoot_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vr3_15_ge135_dry80_cc90_shoot_short("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_gkpr15_le92_dry80_bf90_grn_red_short_guards_and_parity() -> None:
    """Iter 104: falling GK/Parkinson noise ratio + body coil + dry grn->red (TQBR SHORT)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    for j in range(25):
        if j < 21:
            if j % 2 == 0:
                bars.append(DailyBar(dates[j], 97.5, 105.0, 95.0, 102.5, 1000.0))
            else:
                bars.append(DailyBar(dates[j], 102.5, 105.0, 95.0, 97.5, 1000.0))
        elif j in (21, 22):
            bars.append(DailyBar(dates[j], 95.1, 105.0, 95.0, 104.9, 1000.0))
        elif j == 23:
            bars.append(DailyBar(dates[j], 100.0, 101.0, 99.0, 100.05, 1000.0))
        else:
            bars.append(DailyBar(dates[j], 100.0, 101.0, 99.0, 100.1, 1000.0))
    trig = DailyBar(dates[25], 100.1, 101.0, 99.0, 100.0, 600.0)
    sample = [*bars, trig]

    cand = detect_swing_gkpr15_le92_dry80_bf90_grn_red_short("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_gkpr15_le92_dry80_bf90_grn_red_short"
    assert detect_swing_gkpr15_le92_dry80_bf90_grn_red_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_gkpr15_le92_dry80_bf90_grn_red_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_gkpr15_le92_dry80_bf90_grn_red_short("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_vr3_15_le65_hv10_rc90_hammer_long_guards_and_parity() -> None:
    """Iter 104: Lo-MacKinlay VR(3,15) <= 0.65 + range coil + hammer >= 1.00x (TQBR LONG)."""
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        nxt = 104.0 if j % 2 == 0 else 96.0
        amp = 5.0 if j < 20 else 3.0
        bars.append(DailyBar(dates[j], px, max(px, nxt) + amp, min(px, nxt) - amp, nxt, 1000.0))
        px = nxt
    trig = DailyBar(dates[25], 97.5, 98.0, 93.0, 97.2, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_vr3_15_le65_hv10_rc90_hammer_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_vr3_15_le65_hv10_rc90_hammer_long"
    assert detect_swing_vr3_15_le65_hv10_rc90_hammer_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vr3_15_le65_hv10_rc90_hammer_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vr3_15_le65_hv10_rc90_hammer_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short_guards_and_parity() -> None:
    """Iter 104: negative return-volume corr + body coil + dry hanging man (crypto SHORT)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for j in range(25):
        nxt = px + (3.0 if j % 2 == 0 else -1.5)
        vol = 500.0 if j % 2 == 0 else 2500.0
        amp = 4.0 if j < 20 else 0.5
        if j < 20:
            bars.append(DailyBar(base_dt + timedelta(days=j), px, max(px, nxt) + 0.1, min(px, nxt) - 0.1, nxt, vol))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), nxt, nxt + amp, nxt - amp, nxt + 0.1, vol))
        px = nxt
    trig = DailyBar(base_dt + timedelta(days=25), px + 2.0, px + 2.5, px - 4.0, px + 2.2, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_rvc15_le05_dry95_bf90_hang_man_crypto_short"
    assert detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short("SBER", "SBER_TQBR", sample) is None


def test_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long_guards_and_parity() -> None:
    """Iter 104: weak volume-range corr + range coil + dry red->grn (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        rng = 6.0 if j < 20 else 3.0
        vol = 500.0 if j % 2 == 0 else 2500.0
        o = 100.0
        c = 99.0 if j == 24 else (101.0 if j % 2 == 0 else 99.0)
        bars.append(DailyBar(base_dt + timedelta(days=j), o, o + rng / 2.0, o - rng / 2.0, c, vol))
    trig = DailyBar(base_dt + timedelta(days=25), 99.5, 101.0, 98.5, 100.5, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_vrc20_le72_dry95_rc90_red_grn_crypto_long"
    assert detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long("ETHUSDPERPA", "ETHUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long("SBER", "SBER_TQBR", sample) is None


def _iter105_weekdays(count: int) -> list[datetime]:
    out: list[datetime] = []
    cur = datetime(2026, 5, 4, tzinfo=UTC)
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def test_swing_bvc20_le20_hv10_cc90_bull_eng_long_guards_and_parity() -> None:
    """Iter 105: weak 20d body-volume corr + CLV coil + high-vol bull engulfing (TQBR LONG)."""
    dts = _iter105_weekdays(26)
    bars: list[DailyBar] = []
    for j in range(25):
        vol = 500.0 if j % 2 == 0 else 2500.0
        if j < 20:
            # Large alternating body vs inverse volume -> negative bvc20; wide CLV swing
            o, c = (100.0, 104.0) if j % 2 == 0 else (104.0, 103.5)
            h, lo = (104.1, 99.9) if j % 2 == 0 else (108.0, 99.0)
        else:
            # Compressed CLV near 0.0 and red bar at j=24
            o, c = (102.0, 101.0) if j == 24 else (100.0, 100.5)
            h, lo = (103.0, 100.0) if j == 24 else (101.5, 99.0)
        bars.append(DailyBar(dts[j], o, h, lo, c, vol))
    trig = DailyBar(dts[25], 100.8, 102.6, 100.4, 102.4, 2400.0)
    sample = [*bars, trig]

    cand = detect_swing_bvc20_le20_hv10_cc90_bull_eng_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_bvc20_le20_hv10_cc90_bull_eng_long"
    assert detect_swing_bvc20_le20_hv10_cc90_bull_eng_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_bvc20_le20_hv10_cc90_bull_eng_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_bvc20_le20_hv10_cc90_bull_eng_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_bvc15_le15_dry80_cc90_bull_eng_long_guards_and_parity() -> None:
    """Iter 105: weak 15d body-volume corr + CLV coil + dry bull engulfing (TQBR LONG)."""
    dts = _iter105_weekdays(26)
    bars: list[DailyBar] = []
    for j in range(25):
        vol = 500.0 if j % 2 == 0 else 2500.0
        if j < 20:
            o, c = (100.0, 104.0) if j % 2 == 0 else (104.0, 103.5)
            h, lo = (104.1, 99.9) if j % 2 == 0 else (108.0, 99.0)
        else:
            o, c = (102.0, 101.0) if j == 24 else (100.0, 100.5)
            h, lo = (103.0, 100.0) if j == 24 else (101.5, 99.0)
        bars.append(DailyBar(dts[j], o, h, lo, c, vol))
    trig = DailyBar(dts[25], 100.8, 102.6, 100.4, 102.4, 800.0)
    sample = [*bars, trig]

    cand = detect_swing_bvc15_le15_dry80_cc90_bull_eng_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_bvc15_le15_dry80_cc90_bull_eng_long"
    assert detect_swing_bvc15_le15_dry80_cc90_bull_eng_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_bvc15_le15_dry80_cc90_bull_eng_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_bvc15_le15_dry80_cc90_bull_eng_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_ocgap15_ge35_hv10_gc85_red_grn_long_guards_and_parity() -> None:
    """Iter 105: elevated 15d overnight gap share + gap coil + high-vol red->grn (TQBR LONG)."""
    dts = _iter105_weekdays(26)
    bars: list[DailyBar] = []
    prev_c = 100.0
    for j in range(25):
        if j < 20:
            gap = 4.0 if j % 2 == 0 else -4.0
            o = prev_c + gap
            c = o + 0.5
        else:
            gap = 1.5 if j % 2 == 0 else -1.5
            o = prev_c + gap
            c = o - 0.5 if j == 24 else o + 0.3
        bars.append(DailyBar(dts[j], o, max(o, c) + 0.5, min(o, c) - 0.5, c, 1000.0))
        prev_c = c
    o_t = prev_c + 1.0
    trig = DailyBar(dts[25], o_t, o_t + 0.8, o_t - 0.3, o_t + 0.4, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_ocgap15_ge35_hv10_gc85_red_grn_long"
    assert detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_rsk15_le20_hv10_cc90_mstar_long_guards_and_parity() -> None:
    """Iter 105: low 15d range skewness + CLV coil + high-vol morning star (TQBR LONG)."""
    dts = _iter105_weekdays(26)
    bars: list[DailyBar] = []
    for j in range(25):
        if j < 20:
            # Uniform ranges with one small downside outlier -> negative range skew; wide CLV swing
            r = 1.0 if j == 14 else 4.0
            o = 100.0
            c = 101.9 if j % 2 == 0 else 98.1
            bars.append(DailyBar(dts[j], o, o + r / 2.0, o - r / 2.0, c, 1000.0))
        elif j == 23:
            bars.append(DailyBar(dts[j], 102.0, 102.5, 98.0, 98.5, 1000.0))
        elif j == 24:
            bars.append(DailyBar(dts[j], 99.0, 101.0, 97.0, 99.1, 1000.0))
        else:
            bars.append(DailyBar(dts[j], 100.0, 102.0, 98.0, 100.1, 1000.0))
    trig = DailyBar(dts[25], 99.5, 102.5, 98.5, 101.0, 1500.0)
    sample = [*bars, trig]

    cand = detect_swing_rsk15_le20_hv10_cc90_mstar_long("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_rsk15_le20_hv10_cc90_mstar_long"
    assert detect_swing_rsk15_le20_hv10_cc90_mstar_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_rsk15_le20_hv10_cc90_mstar_long("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rsk15_le20_hv10_cc90_mstar_long("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long_guards_and_parity() -> None:
    """Iter 105: persistent 15d log-range autocorr + body coil + morning star (crypto LONG)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        if j < 18:
            # Step-wise expanding/persistent range -> high positive lag-1 autocorr
            r = 1.0 + 0.4 * j
            o = 100.0
            c = o + 0.8 * r / 2.0
            bars.append(DailyBar(base_dt + timedelta(days=j), o, o + r / 2.0, o - r / 2.0, c, 1000.0))
        elif j == 23:
            bars.append(DailyBar(base_dt + timedelta(days=j), 104.0, 106.0, 96.0, 98.0, 1000.0))
        elif j == 24:
            bars.append(DailyBar(base_dt + timedelta(days=j), 99.0, 104.0, 94.0, 99.2, 1000.0))
        else:
            r = 8.0
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.0 + r / 2.0, 100.0 - r / 2.0, 100.5, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 99.5, 107.0, 95.0, 102.0, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_hlac15_ge20_hv09_bf90_mstar_crypto_long"
    assert detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long("SBER", "SBER_TQBR", sample) is None


def test_swing_rsk20_ge180_hv09_ib_grn_crypto_long_guards_and_parity() -> None:
    """Iter 105: high 20d range skewness + green inside bar (crypto LONG, 2-factor)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        r = 12.0 if j == 24 else 2.0
        bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.0 + r / 2.0, 100.0 - r / 2.0, 100.5, 1000.0))
    trig = DailyBar(base_dt + timedelta(days=25), 99.5, 103.0, 97.0, 100.8, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "long"
    assert cand.signal_type == "swing_rsk20_ge180_hv09_ib_grn_crypto_long"
    assert detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long in SWING_LAB_DETECTORS
    cand_120 = detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long("SOLUSDPERPA", "SOLUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long("SBER", "SBER_TQBR", sample) is None


def test_swing_brc15_ge48_hv09_gc85_hang_man_short_guards_and_parity() -> None:
    """Iter 106: high 15d body-range correlation + gap coil + hanging man (TQBR SHORT)."""
    dts = _iter105_weekdays(26)
    bars: list[DailyBar] = []
    prev_c = 100.0
    for j in range(25):
        # First 20 bars: large gaps so g20 is high; alternating small-range doji & wide-range full body -> high brc15
        gap = 2.0 if j < 20 else 0.0
        o = prev_c + (gap if j % 2 == 0 else -gap)
        if j % 2 == 0:
            # Small range, tiny body
            bars.append(DailyBar(dts[j], o, o + 0.5, o - 0.5, o + 0.05, 1000.0))
            prev_c = o + 0.05
        else:
            # Large range, huge body
            c = o + (3.6 if j < 20 else 2.8)
            bars.append(DailyBar(dts[j], o, c + 0.2, o - 0.2, c, 1000.0))
            prev_c = c
    # Ensure close > ws[-6].close and hanging man (lw>=0.50, bf<=0.35), volume >= 0.90x
    c_t = max(prev_c, bars[20].close + 0.5)
    trig = DailyBar(dts[25], c_t, c_t + 0.3, c_t - 4.0, c_t - 0.2, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_brc15_ge48_hv09_gc85_hang_man_short("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_brc15_ge48_hv09_gc85_hang_man_short"
    assert detect_swing_brc15_ge48_hv09_gc85_hang_man_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_brc15_ge48_hv09_gc85_hang_man_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_brc15_ge48_hv09_gc85_hang_man_short("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_gds15_ge68_dry85_bf90_dc_short_guards_and_parity() -> None:
    """Iter 106: persistent 15d gap-up imbalance + body coil + dry dark cloud cover (TQBR SHORT)."""
    dts = _iter105_weekdays(26)
    bars: list[DailyBar] = []
    prev_c = 100.0
    for j in range(25):
        o = prev_c + 1.0  # consistent positive overnight gaps -> gds15 = +1.0
        if j < 20:
            c = o + 3.0
            bars.append(DailyBar(dts[j], o, c + 0.2, o - 0.2, c, 1000.0))
        elif j < 24:
            # Small bodies so bf_comp(5/20) <= 0.90
            c = o + 0.1
            bars.append(DailyBar(dts[j], o, o + 2.0, o - 2.0, c, 1000.0))
        else:
            # Previous bar green with room for dark cloud cover
            c = o + 2.0
            bars.append(DailyBar(dts[j], o, c + 0.3, o - 0.3, c, 1000.0))
        prev_c = c
    # Dark cloud cover: open > prev.close, close < midpoint, close > prev.open; dry vol <= 0.85x
    prev = bars[24]
    trig = DailyBar(dts[25], prev.close + 0.8, prev.close + 1.2, prev.open + 0.2, prev.open + 0.5, 700.0)
    sample = [*bars, trig]

    cand = detect_swing_gds15_ge68_dry85_bf90_dc_short("SBER", "SBER_TQBR", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_gds15_ge68_dry85_bf90_dc_short"
    assert detect_swing_gds15_ge68_dry85_bf90_dc_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_gds15_ge68_dry85_bf90_dc_short("SBER", "SBER_TQBR", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_gds15_ge68_dry85_bf90_dc_short("SRH7", "SRH7_SPBFUT", sample) is None


def test_swing_brc15_ge45_hv10_shoot_crypto_short_guards_and_parity() -> None:
    """Iter 106: high 15d body-range correlation + shooting star (crypto SHORT, 2-factor)."""
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    for j in range(25):
        if j % 2 == 0:
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.5, 99.5, 100.05, 1000.0))
        else:
            bars.append(DailyBar(base_dt + timedelta(days=j), 100.0, 105.0, 99.8, 104.6, 1000.0))
    # Shooting star: uw>=0.50, bf<=0.35, lw<=0.20, high volume >= 1.00x
    trig = DailyBar(base_dt + timedelta(days=25), 104.0, 108.0, 103.5, 103.8, 1200.0)
    sample = [*bars, trig]

    cand = detect_swing_brc15_ge45_hv10_shoot_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample)
    assert cand is not None and cand.direction == "short"
    assert cand.signal_type == "swing_brc15_ge45_hv10_shoot_crypto_short"
    assert detect_swing_brc15_ge45_hv10_shoot_crypto_short in SWING_LAB_DETECTORS
    cand_120 = detect_swing_brc15_ge45_hv10_shoot_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", sample[-120:])
    assert cand_120 is not None and cand_120.entry_mid == cand.entry_mid
    assert detect_swing_brc15_ge45_hv10_shoot_crypto_short("NVDA", "NVDAPERPA_SPBDMFUT", sample) is None
    assert detect_swing_brc15_ge45_hv10_shoot_crypto_short("SBER", "SBER_TQBR", sample) is None


def test_iter107_new_detectors_registry_guards_and_parity() -> None:
    """Iter 107: verify class guards, crypto isolation (OKXEQ:0), and tail120 parity for all 9 detectors."""
    wds = _weekdays(95)
    tq_sample: list[DailyBar] = []
    for j, d in enumerate(wds):
        px = 100.0 + j * 0.1
        rng = 6.0 if j < 89 else 2.0
        tq_sample.append(DailyBar(d, px, px + rng * 0.6, px - rng * 0.4, px + (0.2 if j % 2 == 0 else -0.2), 1000.0))

    crypto_dt = datetime(2026, 6, 1, tzinfo=UTC)
    crypto_sample = [
        DailyBar(
            crypto_dt + timedelta(days=j),
            100.0,
            101.0 + (2.0 if j % 4 == 0 else 0.2),
            99.0 - (2.0 if j % 4 == 0 else 0.2),
            100.0 + (0.15 if j % 2 == 0 else -0.15),
            1000.0,
        )
        for j in range(125)
    ]

    tq_fns = (
        detect_swing_brc20_le00_hv10_rc90_doji25_r3p_short,
        detect_swing_brc20_lem10_hv09_cc90_2red_grn_long,
        detect_swing_riqr20_ge90_dry80_gc80_nr7_red_short,
        detect_swing_pccz15_lem140_dry85_cc90_nr7_grn_long,
        detect_swing_rac2_20_lem25_dry85_cc90_nr7_grn_long,
        detect_swing_sbvs15_lem60_dry85_bf90_bear_harami_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn("SRH7", "SRH7_SPBFUT", tq_sample) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", crypto_sample) is None
        c1 = fn("SBER", "SBER_TQBR", tq_sample)
        c2 = fn("SBER", "SBER_TQBR", tq_sample[-120:])
        assert (c1 is None) == (c2 is None)

    cr_fns = (
        detect_swing_vr3q20_le20_hv10_doji30_r5p_crypto_short,
        detect_swing_brc25_ge30_hv09_rc90_hammer_crypto_long,
        detect_swing_rac2_20_ge30_hv09_hammer_crypto_long,
    )
    for fn in cr_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn("NVDA", "NVDAPERPA_SPBDMFUT", crypto_sample) is None
        assert fn("SBER", "SBER_TQBR", tq_sample) is None
        c1 = fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", crypto_sample)
        c2 = fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", crypto_sample[-120:])
        assert (c1 is None) == (c2 is None)


def test_iter107_positive_triggers_and_parity() -> None:
    """Iter 107: construct deterministic synthetic bars firing the new helpers & detectors."""
    wds = _weekdays(85)
    # 1) brc20_le00_hv10_rc90_doji25_r3p_short: alternating big-range small-body & small-range full-body -> negative brc20
    bars_brc_s: list[DailyBar] = []
    for j, d in enumerate(wds[:84]):
        if j < 79:
            if j % 2 == 0:
                bars_brc_s.append(DailyBar(d, 100.0, 106.0, 94.0, 100.2, 1000.0))  # wide range, tiny body
            else:
                bars_brc_s.append(DailyBar(d, 100.0, 102.0, 99.8, 101.9, 1000.0))  # small range, full body
        else:
            # compressed last 5 bars, close rising before final doji
            c_ = 100.0 + (j - 79) * 0.2
            if j % 2 == 0:
                bars_brc_s.append(DailyBar(d, c_, c_ + 1.5, c_ - 1.5, c_ + 0.05, 1000.0))
            else:
                bars_brc_s.append(DailyBar(d, c_, c_ + 0.6, c_ - 0.1, c_ + 0.55, 1000.0))
    # final bar: doji (bf<=0.25), close > ws[-4].close, high vol >= 1.00x
    bars_brc_s.append(DailyBar(wds[84], 101.2, 102.2, 100.2, 101.25, 1300.0))
    c_brc_s = detect_swing_brc20_le00_hv10_rc90_doji25_r3p_short("SBER", "SBER_TQBR", bars_brc_s)
    assert c_brc_s is not None and c_brc_s.direction == "short"
    assert detect_swing_brc20_le00_hv10_rc90_doji25_r3p_short("SBER", "SBER_TQBR", bars_brc_s[-120:]) == c_brc_s

    # 2) riqr20_ge90_dry80_gc80_nr7_red_short: bimodal ranges (high IQR/median) + big earlier gaps + dry red NR7
    bars_riqr: list[DailyBar] = []
    for j, d in enumerate(wds[:84]):
        prev_c = bars_riqr[-1].close if bars_riqr else 100.0
        gap = 3.0 if j < 78 else 0.0
        o = prev_c + (gap if j % 2 == 0 else -gap)
        r = 6.0 if j % 2 == 0 else 1.2
        if j >= 78:
            r = 4.0 if j % 2 == 0 else 0.8
        bars_riqr.append(DailyBar(d, o, o + r * 0.5, o - r * 0.5, o + 0.1, 1000.0))
    # Make last bar dry red NR7 (rng=0.5 < 0.8) while keeping riqr20 high
    p_c = bars_riqr[-1].close
    bars_riqr.append(DailyBar(wds[84], p_c + 0.25, p_c + 0.3, p_c - 0.2, p_c - 0.1, 600.0))
    c_riqr = detect_swing_riqr20_ge90_dry80_gc80_nr7_red_short("SBER", "SBER_TQBR", bars_riqr)
    assert c_riqr is not None and c_riqr.direction == "short"
    assert detect_swing_riqr20_ge90_dry80_gc80_nr7_red_short("SBER", "SBER_TQBR", bars_riqr[-120:]) == c_riqr

    # 3) rac2_20_ge30_hv09_hammer_crypto_long: period-2 oscillating high/low range -> high lag-2 autocorr
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars_rac: list[DailyBar] = []
    for j in range(35):
        r = 8.0 if j % 2 == 0 else 1.5
        bars_rac.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.0 + r * 0.5, 100.0 - r * 0.5, 100.1, 1000.0))
    # Hammer on high volume >= 0.90x (lw>=0.50, bf<=0.35, uw<=0.20)
    bars_rac.append(DailyBar(base_dt + timedelta(days=35), 100.0, 100.2, 97.0, 100.1, 1200.0))
    c_rac = detect_swing_rac2_20_ge30_hv09_hammer_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_rac)
    assert c_rac is not None and c_rac.direction == "long"
    assert detect_swing_rac2_20_ge30_hv09_hammer_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_rac[-120:]) == c_rac


def test_iter108_class_guards_and_parity() -> None:
    """Iter 108: verify class guards, positioning guards, and metadata for all 12 new detectors."""
    wds = _weekdays(90)
    bars_tq = [DailyBar(d, 100.0, 102.0, 98.0, 101.0, 1000.0) for d in wds]
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars_cr = [DailyBar(base_dt + timedelta(days=j), 100.0, 103.0, 97.0, 101.0, 1000.0) for j in range(90)]
    pos_hist = tuple(
        (d.date().isoformat(), 100_000, 30.0 if j == len(wds) - 1 else 60.0 + (j % 5), 5000)
        for j, d in enumerate(wds)
    )
    tq_fns = (
        detect_swing_bva15_ge20_dry80_rc90_maru_grn_long,
        detect_swing_drs20_le42_hv10_cc90_out_grn_long,
        detect_swing_rac2_25_ge25_hv10_rc90_maru_grn_long,
        detect_swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short,
        detect_swing_clva2_25_lem20_dry85_rc90_hi10_fail_short,
        detect_swing_hlmm25_le76_dry80_grn_red_short,
        detect_swing_riqr20_ge95_dry85_rc90_hang_man_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_cr) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("SBER", "SBER_TQBR", bars_tq[:10]) is None
    cr_fns = (
        detect_swing_bva18_lem25_dry95_maru_red_crypto_short,
        detect_swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long,
        detect_swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long,
    )
    for fn in cr_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn("SBER", "SBER_TQBR", bars_tq) is None
        assert fn("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_cr) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_cr[:10]) is None
    oi_fns = (
        detect_swing_oi_ls60_m075_drs25_ge60_maru_grn_long,
        detect_swing_oi_ls60_m100_clvs12_ge50_maru_grn_long,
    )
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter108_positive_triggers_and_parity() -> None:
    """Iter 108: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) hlmm25_le76_dry80_grn_red_short: mostly small ranges + few wide spikes -> low med/mean log(H/L)
    bars_hl: list[DailyBar] = []
    for j, d in enumerate(wds[:84]):
        r = 14.0 if j % 5 == 0 else 1.0
        o = 100.0
        c = 100.4 if j == 83 else 100.1
        bars_hl.append(DailyBar(d, o, o + r * 0.5, o - r * 0.5, c, 1000.0))
    bars_hl.append(DailyBar(wds[84], 100.5, 100.8, 99.8, 99.9, 600.0))
    c_hl = detect_swing_hlmm25_le76_dry80_grn_red_short("SBER", "SBER_TQBR", bars_hl)
    assert c_hl is not None and c_hl.direction == "short"
    assert detect_swing_hlmm25_le76_dry80_grn_red_short("SBER", "SBER_TQBR", bars_hl[-120:]) == c_hl

    # 2) bva18_lem25_dry95_maru_red_crypto_short: alternating big-body high-vol and doji low-vol -> neg bva18
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars_bva: list[DailyBar] = []
    for j in range(35):
        if j % 2 == 0:
            bars_bva.append(DailyBar(base_dt + timedelta(days=j), 100.0, 102.0, 99.8, 101.9, 5000.0))
        else:
            bars_bva.append(DailyBar(base_dt + timedelta(days=j), 100.0, 104.0, 96.0, 100.05, 50.0))
    bars_bva.append(DailyBar(base_dt + timedelta(days=35), 102.0, 102.1, 98.9, 99.0, 1000.0))
    c_bva = detect_swing_bva18_lem25_dry95_maru_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_bva)
    assert c_bva is not None and c_bva.direction == "short"
    assert detect_swing_bva18_lem25_dry95_maru_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_bva[-120:]) == c_bva

    # 3) oi_ls60_m075_drs25_ge60_maru_grn_long: mostly wide red bars + institutional crowding (lspread60 <= -0.75)
    bars_oi: list[DailyBar] = []
    for j, d in enumerate(wds[:84]):
        if j % 5 != 0:
            bars_oi.append(DailyBar(d, 103.0, 103.5, 97.5, 98.0, 1000.0))
        else:
            bars_oi.append(DailyBar(d, 100.0, 100.5, 99.5, 100.4, 1000.0))
    bars_oi.append(DailyBar(wds[84], 98.0, 102.2, 97.8, 102.0, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 60.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 30.0, 5000))
    c_oi = detect_swing_oi_ls60_m075_drs25_ge60_maru_grn_long("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "long"
    assert detect_swing_oi_ls60_m075_drs25_ge60_maru_grn_long("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter109_class_guards_and_parity() -> None:
    """Iter 109: registry presence, class guards, OKXEQ rejection, and empty positioning gates."""
    tq_fns = (
        detect_swing_clvmm20_lem22_dry85_cc90_ib_grn_long,
        detect_swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long,
        detect_swing_bva15_ge20_cc90_nr7_grn_long,
        detect_swing_bva15_ge32_bf90_out_grn_long,
        detect_swing_clvmm25_ge22_dry80_rc90_hang_man_short,
        detect_swing_clvmm15_ge22_dry80_rc90_ib_red_short,
        detect_swing_rkurt25_lem80_dry85_rc90_hang_man_short,
        detect_swing_drs25_le34_hv09_rc90_doji30_r5p_short,
        detect_swing_bva20_lem32_dry80_cc90_twzr_top_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    crypto_fns = (
        detect_swing_rcv20_ge55_evstar_crypto_short,
        detect_swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long,
    )
    for fn in crypto_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_tq) is None
        assert fn("NVDA", "NVDAPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_jn60_m075_hlmm25_le76_grn_red_short,
        detect_swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long,
        detect_swing_oi_rl60_m100_drs25_ge58_shoot_short,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 55.0 + (j % 3), 1000 + (j % 3) * 100)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter109_positive_triggers_and_parity() -> None:
    """Iter 109: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) rcv20_ge55_evstar_crypto_short: alternating tiny and wide ranges -> high CV + evening star
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars_rcv: list[DailyBar] = []
    for j in range(32):
        r = 0.6 if j % 2 == 0 else 10.0
        bars_rcv.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.0 + r * 0.5, 100.0 - r * 0.5, 100.2, 1000.0))
    bars_rcv.append(DailyBar(base_dt + timedelta(days=32), 100.0, 104.0, 99.8, 103.6, 1000.0))
    bars_rcv.append(DailyBar(base_dt + timedelta(days=33), 103.6, 104.5, 103.0, 103.5, 1000.0))
    bars_rcv.append(DailyBar(base_dt + timedelta(days=34), 103.5, 103.7, 99.5, 100.2, 1000.0))
    c_rcv = detect_swing_rcv20_ge55_evstar_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_rcv)
    assert c_rcv is not None and c_rcv.direction == "short"
    assert detect_swing_rcv20_ge55_evstar_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_rcv[-120:]) == c_rcv

    # 2) clvmm20_lem22_dry85_cc90_ib_grn_long: med(CLV)-mean(CLV)=-0.40 <= -0.22, cc90=0.47 <= 0.90, dry green IB
    bars_clv: list[DailyBar] = []
    for j in range(84):
        if j < 73:
            bars_clv.append(DailyBar(wds[j], 100.0, 102.0, 98.0, 98.8, 1000.0))
        elif j < 80:
            bars_clv.append(DailyBar(wds[j], 100.0, 102.0, 98.0, 102.0, 1000.0))
        else:
            bars_clv.append(DailyBar(wds[j], 99.5, 102.0, 98.0, 99.3, 1000.0))
    bars_clv.append(DailyBar(wds[84], 99.2, 100.5, 98.8, 99.8, 600.0))
    c_clv = detect_swing_clvmm20_lem22_dry85_cc90_ib_grn_long("SBER", "SBER_TQBR", bars_clv)
    assert c_clv is not None and c_clv.direction == "long"
    assert detect_swing_clvmm20_lem22_dry85_cc90_ib_grn_long("SBER", "SBER_TQBR", bars_clv[-120:]) == c_clv

    # 3) oi_rl60_p125_rkurt12_lem70_maru_grn_long: bimodal ranges (low kurtosis <= -0.70) + high retail_long_pct Z60
    bars_oi: list[DailyBar] = []
    for j, d in enumerate(wds[:84]):
        r = 1.0 if j % 2 == 0 else 4.0
        bars_oi.append(DailyBar(d, 100.0, 100.0 + r * 0.5, 100.0 - r * 0.5, 100.1, 1000.0))
    bars_oi.append(DailyBar(wds[84], 99.0, 103.2, 98.8, 103.0, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 75.0, 1200))
    c_oi = detect_swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "long"
    assert detect_swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter110_registry_and_class_guards() -> None:
    """Iter 110: 16 new detectors registered with strict class and crypto-perp guards."""
    tq_fns = (
        detect_swing_clvmm25_lem22_rc90_out_grn_long,
        detect_swing_arac2_15_ge22_hv10_rc90_twzr_bot_long,
        detect_swing_urask20_ge25_dry85_gc80_brk5_grn_long,
        detect_swing_gvc25_lem20_cc90_mstar_long,
        detect_swing_bsent20_le78_rc90_maru_grn_long,
        detect_swing_urask15_lem25_hv10_dc_short,
        detect_swing_wis15_ge38_dc_short,
        detect_swing_wis25_le22_dry85_gc80_hang_man_short,
        detect_swing_wis15_ge38_dry80_bf90_bear_eng_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    crypto_fns = (
        detect_swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short,
        detect_swing_hiqrs12_ge140_hv09_bear_harami_crypto_short,
        detect_swing_lws20_ge90_rc90_doji30_r5n_crypto_long,
        detect_swing_rcv15_le38_rc90_nr7_red_crypto_short,
    )
    for fn in crypto_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_tq) is None
        assert fn("NVDA", "NVDAPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short,
        detect_swing_oi_jn60_p125_pgkd25_le05_maru_red_short,
        detect_swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 55.0 + (j % 3), 1000 + (j % 3) * 100)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter110_positive_triggers_and_parity() -> None:
    """Iter 110: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) wis15_ge38_dc_short: alternating pure upper/lower wicks (wi=+0.9/-0.9 -> std ~ 0.9 >= 0.38) + dark cloud
    bars_wis: list[DailyBar] = []
    for j in range(83):
        if j % 2 == 0:
            bars_wis.append(DailyBar(wds[j], 100.0, 110.0, 99.8, 100.2, 1000.0))
        else:
            bars_wis.append(DailyBar(wds[j], 100.0, 100.2, 90.0, 99.8, 1000.0))
    bars_wis.append(DailyBar(wds[83], 99.0, 104.0, 98.5, 103.5, 1000.0))
    bars_wis.append(DailyBar(wds[84], 104.2, 104.6, 100.0, 100.5, 1000.0))
    c_wis = detect_swing_wis15_ge38_dc_short("SBER", "SBER_TQBR", bars_wis)
    assert c_wis is not None and c_wis.direction == "short"
    assert detect_swing_wis15_ge38_dc_short("SBER", "SBER_TQBR", bars_wis[-120:]) == c_wis

    # 2) rcv15_le38_rc90_nr7_red_crypto_short: steady ranges (low CV <= 0.38) with coiled last 5d & red NR7
    base_dt = datetime(2026, 6, 1, tzinfo=UTC)
    bars_rcv: list[DailyBar] = []
    for j in range(34):
        r = 4.0 if j < 28 else 2.2
        bars_rcv.append(DailyBar(base_dt + timedelta(days=j), 100.0, 100.0 + r * 0.5, 100.0 - r * 0.5, 100.1, 1000.0))
    bars_rcv.append(DailyBar(base_dt + timedelta(days=34), 100.5, 100.6, 99.2, 99.4, 1000.0))
    c_rcv = detect_swing_rcv15_le38_rc90_nr7_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_rcv)
    assert c_rcv is not None and c_rcv.direction == "short"
    assert detect_swing_rcv15_le38_rc90_nr7_red_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_rcv[-120:]) == c_rcv

    # 3) oi_lsp60_m100_rkurt15_lem55_nr7_red_short: bimodal ranges + low retail_long_pct & high jur_net -> rl-jn <= -1.00
    bars_oi: list[DailyBar] = []
    for j, d in enumerate(wds[:84]):
        r = 1.6 if j % 2 == 0 else 4.0
        bars_oi.append(DailyBar(d, 100.0, 100.0 + r * 0.5, 100.0 - r * 0.5, 100.1, 1000.0))
    bars_oi.append(DailyBar(wds[84], 100.5, 100.6, 99.4, 99.5, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 35.0, 2800))
    c_oi = detect_swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "short"
    assert detect_swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter111_registry_and_class_guards() -> None:
    """Iter 111: 16 new detectors registered with strict class and crypto-perp guards."""
    tq_fns = (
        detect_swing_bsent20_ge99_hv10_out_grn_long,
        detect_swing_baac2_20_lem30_dry85_rc90_maru_grn_long,
        detect_swing_vwclv25_ge66_piercing_long,
        detect_swing_hiqrs20_ge152_dry85_cc90_brk5_grn_long,
        detect_swing_rmadz15_lem67_dry85_bf90_maru_grn_long,
        detect_swing_lws15_le06_hv10_cc90_evstar_short,
        detect_swing_urask25_lem15_dry85_rc90_ib_red_short,
        detect_swing_wis20_le25_hv09_cc90_hi5_fail_short,
        detect_swing_uwsk25_ge95_dry85_bf90_out_red_short,
        detect_swing_dbs20_ge72_bf90_shoot_short,
        detect_swing_baac2_15_lem36_dry85_gc85_evstar_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    crypto_fns = (
        detect_swing_hiqrs20_ge146_dry90_twzr_top_crypto_short,
        detect_swing_cvc15_ge16_dry80_twzr_bot_crypto_long,
        detect_swing_gvc20_ge19_dry105_bear_harami_crypto_short,
    )
    for fn in crypto_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_tq) is None
        assert fn("NVDA", "NVDAPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_rl60_p100_arac2_20_gem01_nr7_red_short,
        detect_swing_oi_jn60_p075_gvc25_lem14_mstar_long,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 55.0 + (j % 3), 1000 + (j % 3) * 100)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter111_positive_triggers_and_parity() -> None:
    """Iter 111: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) bsent20_ge99_hv10_out_grn_long: balanced 4-state bigram sign transitions (H ~ 1.0) + green outside bar HV
    pat4 = (1, 1, 0, 0)
    bars_bs: list[DailyBar] = []
    for j in range(83):
        up = pat4[j % 4] == 1
        bars_bs.append(DailyBar(wds[j], 100.0, 102.0, 98.0, 101.0 if up else 99.0, 1000.0))
    bars_bs.append(DailyBar(wds[83], 100.5, 101.5, 99.5, 99.8, 1000.0))
    bars_bs.append(DailyBar(wds[84], 99.6, 102.8, 99.0, 102.0, 1200.0))
    c_bs = detect_swing_bsent20_ge99_hv10_out_grn_long("SBER", "SBER_TQBR", bars_bs)
    assert c_bs is not None and c_bs.direction == "long"
    assert detect_swing_bsent20_ge99_hv10_out_grn_long("SBER", "SBER_TQBR", bars_bs[-120:]) == c_bs

    # 2) dbs20_ge72_bf90_shoot_short: mostly bearish bodies + coiled last 5d bodies + shooting star after 3d rally
    bars_db: list[DailyBar] = []
    for j in range(81):
        if j < 78:
            bars_db.append(DailyBar(wds[j], 102.0, 102.2, 97.8, 98.0, 1000.0))
        else:
            bars_db.append(DailyBar(wds[j], 100.0, 102.0, 98.0, 99.9, 1000.0))
    bars_db.append(DailyBar(wds[81], 99.0, 99.8, 98.8, 99.2, 1000.0))
    bars_db.append(DailyBar(wds[82], 99.2, 100.5, 99.0, 99.5, 1000.0))
    bars_db.append(DailyBar(wds[83], 99.5, 101.0, 99.3, 99.8, 1000.0))
    bars_db.append(DailyBar(wds[84], 100.0, 104.0, 99.8, 100.6, 1000.0))
    c_db = detect_swing_dbs20_ge72_bf90_shoot_short("SBER", "SBER_TQBR", bars_db)
    assert c_db is not None and c_db.direction == "short"
    assert detect_swing_dbs20_ge72_bf90_shoot_short("SBER", "SBER_TQBR", bars_db[-120:]) == c_db

    # 3) oi_rl60_p100_arac2_20_gem01_nr7_red_short: alternating |ret| amplitudes + crowded retail longs + red NR7
    bars_oi: list[DailyBar] = []
    px = 100.0
    for j, d in enumerate(wds[:84]):
        step = 2.0 if j % 2 == 0 else 0.4
        nxt = px + (step if (j // 2) % 2 == 0 else -step)
        bars_oi.append(DailyBar(d, px, max(px, nxt) + 0.8, min(px, nxt) - 0.8, nxt, 1000.0))
        px = nxt
    bars_oi.append(DailyBar(wds[84], px + 0.2, px + 0.3, px - 0.3, px - 0.2, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 75.0, 1200))
    c_oi = detect_swing_oi_rl60_p100_arac2_20_gem01_nr7_red_short("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "short"
    assert detect_swing_oi_rl60_p100_arac2_20_gem01_nr7_red_short("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter112_registry_and_class_guards() -> None:
    """Iter 112: 11 new detectors registered with strict class and crypto-perp guards."""
    tq_fns = (
        detect_swing_brsk20_ge31_hv09_piercing_long,
        detect_swing_trmz20_ge85_cc90_hv10_ib_grn_long,
        detect_swing_hiqrs25_le85_cc90_dry85_maru_red_short,
        detect_swing_baac2_15_ge21_dry85_hi5_fail_short,
        detect_swing_cgc15_ge38_gc85_dry85_out_red_short,
        detect_swing_ubs20_le12_rc90_dry85_ib_red_short,
        detect_swing_vwclv25_le43_bf90_evstar_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    assert detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long in SWING_LAB_DETECTORS
    assert "swing_udvr12_ge33_gc85_nr7_grn_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long("SBER", "SBER_TQBR", bars_tq) is None
    assert detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_tq) is None
    assert detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_lsp60_m150_uwsk15_ge69_bull_eng_long,
        detect_swing_oi_rl60_m100_brsk25_lem05_nr7_red_short,
        detect_swing_oi_lsp60_p100_rmadz20_lem73_doji30_r5p_short,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 55.0 + (j % 3), 1000 + (j % 3) * 100)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter112_positive_triggers_and_parity() -> None:
    """Iter 112: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) ubs20_le12_rc90_dry85_ib_red_short: mostly red bars + range coil + dry red inside bar
    bars_ub: list[DailyBar] = []
    for j in range(83):
        if j < 78:
            bars_ub.append(DailyBar(wds[j], 103.0, 103.5, 96.5, 97.0, 1000.0))
        else:
            bars_ub.append(DailyBar(wds[j], 101.0, 101.5, 98.5, 99.0, 1000.0))
    bars_ub.append(DailyBar(wds[83], 101.5, 102.5, 98.0, 99.0, 1000.0))
    bars_ub.append(DailyBar(wds[84], 101.0, 102.0, 98.8, 99.4, 700.0))
    c_ub = detect_swing_ubs20_le12_rc90_dry85_ib_red_short("SBER", "SBER_TQBR", bars_ub)
    assert c_ub is not None and c_ub.direction == "short"
    assert detect_swing_ubs20_le12_rc90_dry85_ib_red_short("SBER", "SBER_TQBR", bars_ub[-120:]) == c_ub

    # 2) udvr12_ge33_gc85_nr7_grn_crypto_long: high green vol + gap coil + green NR7 on BTC perp
    bars_cr: list[DailyBar] = []
    prev_c = 100.0
    for j in range(84):
        if j < 78:
            gap = 2.5 if j % 2 == 0 else -2.5
            op = prev_c + gap
            bars_cr.append(DailyBar(wds[j], op, op + 2.0, op - 2.0, op, 1000.0))
            prev_c = op
        else:
            up = j % 2 == 0
            cl = prev_c + (1.0 if up else -1.0)
            bars_cr.append(DailyBar(wds[j], prev_c, max(prev_c, cl) + 1.0, min(prev_c, cl) - 1.0, cl, 2000.0 if up else 400.0))
            prev_c = cl
    bars_cr.append(DailyBar(wds[84], prev_c, prev_c + 0.6, prev_c - 0.1, prev_c + 0.4, 1500.0))
    c_cr = detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_cr)
    assert c_cr is not None and c_cr.direction == "long"
    assert detect_swing_udvr12_ge33_gc85_nr7_grn_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_cr[-120:]) == c_cr

    # 3) oi_rl60_m100_brsk25_lem05_nr7_red_short: wide red + narrow green bars, low retail_long_pct Z60, red NR7
    bars_oi: list[DailyBar] = []
    for j in range(84):
        if j % 2 == 0:
            bars_oi.append(DailyBar(wds[j], 103.0, 103.2, 96.8, 97.0, 1000.0))
        else:
            bars_oi.append(DailyBar(wds[j], 99.0, 100.2, 98.8, 100.0, 1000.0))
    bars_oi.append(DailyBar(wds[84], 100.2, 100.3, 99.7, 99.8, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 25.0, 1000))
    c_oi = detect_swing_oi_rl60_m100_brsk25_lem05_nr7_red_short("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "short"
    assert detect_swing_oi_rl60_m100_brsk25_lem05_nr7_red_short("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter113_registry_and_class_guards() -> None:
    """Iter 113: 14 new detectors registered with strict class and crypto-perp guards."""
    tq_fns = (
        detect_swing_pyzr15_ge102_rc90_dry85_bull_harami_long,
        detect_swing_trcv25_le36_cc90_dry85_bull_harami_long,
        detect_swing_ulwc20_lem36_cc90_hv09_mstar_long,
        detect_swing_crac2_20_lem21_rc90_dry85_maru_red_short,
        detect_swing_hla2_15_ge15_hv09_nr7_red_short,
        detect_swing_ulwc20_lem29_bf90_dry85_shoot_short,
        detect_swing_trcv20_le34_dry85_hang_man_short,
        detect_swing_vbl1_15_lem14_bf90_dry85_brk5_red_short,
        detect_swing_bkurt15_gem77_dry85_hi10_fail_short,
        detect_swing_ubs20_le12_rc90_doji30_r5p_short,
        detect_swing_pyzr15_le88_cc90_dry85_2grn_red_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    assert detect_swing_trcv20_le40_dry95_bull_harami_crypto_long in SWING_LAB_DETECTORS
    assert "swing_trcv20_le40_dry95_bull_harami_crypto_long" in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert detect_swing_trcv20_le40_dry95_bull_harami_crypto_long("SBER", "SBER_TQBR", bars_tq) is None
    assert detect_swing_trcv20_le40_dry95_bull_harami_crypto_long("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_tq) is None
    assert detect_swing_trcv20_le40_dry95_bull_harami_crypto_long("NVDA", "NVDAPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_rl60_p075_ulwc20_lem18_hang_man_short,
        detect_swing_oi_jn60_m075_wis15_ge33_brk5_grn_long,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 55.0 + (j % 3), 1000 + (j % 3) * 100)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter113_positive_triggers_and_parity() -> None:
    """Iter 113: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) ubs20_le12_rc90_doji30_r5p_short: mostly red bars + range coil + doji after 5d rally
    bars_ub: list[DailyBar] = []
    for j in range(84):
        if j < 78:
            bars_ub.append(DailyBar(wds[j], 103.0, 103.5, 96.5, 97.0, 1000.0))
        elif j == 78:
            bars_ub.append(DailyBar(wds[j], 98.0, 99.5, 96.5, 97.5, 1000.0))
        else:
            bars_ub.append(DailyBar(wds[j], 99.0, 100.5, 97.5, 98.5, 1000.0))
    bars_ub.append(DailyBar(wds[84], 99.8, 101.2, 98.6, 99.9, 1000.0))
    c_ub = detect_swing_ubs20_le12_rc90_doji30_r5p_short("SBER", "SBER_TQBR", bars_ub)
    assert c_ub is not None and c_ub.direction == "short"
    assert detect_swing_ubs20_le12_rc90_doji30_r5p_short("SBER", "SBER_TQBR", bars_ub[-120:]) == c_ub

    # 2) trcv20_le40_dry95_bull_harami_crypto_long: uniform ranges + quiet bullish harami on BTC perp
    bars_cr: list[DailyBar] = []
    for j in range(83):
        bars_cr.append(DailyBar(wds[j], 100.0, 102.0, 98.0, 100.5 if j % 2 == 0 else 99.5, 1000.0))
    bars_cr.append(DailyBar(wds[83], 101.8, 102.2, 97.8, 98.2, 1000.0))
    bars_cr.append(DailyBar(wds[84], 99.2, 101.5, 98.5, 100.8, 800.0))
    c_cr = detect_swing_trcv20_le40_dry95_bull_harami_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_cr)
    assert c_cr is not None and c_cr.direction == "long"
    assert detect_swing_trcv20_le40_dry95_bull_harami_crypto_long("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_cr[-120:]) == c_cr

    # 3) oi_jn60_m075_wis15_ge33_brk5_grn_long: alternating extreme upper/lower wicks + short jur net + green 5d breakout
    bars_oi: list[DailyBar] = []
    for j in range(84):
        if j % 2 == 0:
            bars_oi.append(DailyBar(wds[j], 99.0, 104.0, 98.8, 99.2, 1000.0))
        else:
            bars_oi.append(DailyBar(wds[j], 100.8, 101.0, 95.8, 100.6, 1000.0))
    bars_oi.append(DailyBar(wds[84], 101.0, 105.0, 100.5, 104.5, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 52.0, -2000))
    c_oi = detect_swing_oi_jn60_m075_wis15_ge33_brk5_grn_long("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "long"
    assert detect_swing_oi_jn60_m075_wis15_ge33_brk5_grn_long("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter114_registry_and_class_guards() -> None:
    """Iter 114: 13 new detectors registered with strict class and crypto-perp guards."""
    tq_fns = (
        detect_swing_rvl1_20_ge21_gc85_dry85_ib_grn_long,
        detect_swing_gbrs20_le37_cc90_hv09_hammer_long,
        detect_swing_rvl1_25_ge18_hv09_mstar_long,
        detect_swing_vbl1_15_lem03_cc90_hv09_bear_harami_short,
        detect_swing_bkurt20_gem81_cc90_hv09_hang_man_short,
        detect_swing_crac2_25_ge17_gc85_hv09_dc_short,
        detect_swing_rvl1_25_lem26_hv09_ib_red_short,
        detect_swing_hlsl15_le40_rc90_bear_harami_short,
        detect_swing_gbrs25_le40_rc90_hv09_shoot_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    crypto_fns = (
        detect_swing_vbl1_12_ge36_cc90_dry90_doji30_r5p_crypto_short,
        detect_swing_be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short,
    )
    for fn in crypto_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_tq) is None
        assert fn("NVDA", "NVDAPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_jn60_m075_gbrs20_ge71_doji30_r5p_short,
        detect_swing_oi_lsp60_m150_udwd15_lem07_nr7_grn_long,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 55.0 + (j % 3), 1000 + (j % 3) * 100)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter114_positive_triggers_and_parity() -> None:
    """Iter 114: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) rvl1_25_lem26_hv09_ib_red_short: negative corr between log(C/O) and prior log1p(V) + red IB
    bars_rv: list[DailyBar] = []
    for j in range(84):
        vol = 2000.0 if (j % 2 == 0) else 500.0
        if j % 2 == 0:
            bars_rv.append(DailyBar(wds[j], 99.0, 102.0, 98.0, 101.0, vol))
        else:
            bars_rv.append(DailyBar(wds[j], 101.0, 102.0, 98.0, 99.0, vol))
    bars_rv.append(DailyBar(wds[84], 100.5, 101.5, 98.5, 99.5, 1500.0))
    c_rv = detect_swing_rvl1_25_lem26_hv09_ib_red_short("SBER", "SBER_TQBR", bars_rv)
    assert c_rv is not None and c_rv.direction == "short"
    assert detect_swing_rvl1_25_lem26_hv09_ib_red_short("SBER", "SBER_TQBR", bars_rv[-120:]) == c_rv

    # 2) be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short: uniform positive bodies (low entropy) + quiet doji after rally
    bars_be: list[DailyBar] = []
    for j in range(84):
        if j < 78:
            bars_be.append(DailyBar(wds[j], 96.0, 100.0, 95.8, 99.5, 1000.0))
        elif j == 78:
            bars_be.append(DailyBar(wds[j], 97.0, 99.0, 96.8, 98.5, 1000.0))
        else:
            bars_be.append(DailyBar(wds[j], 98.0, 100.0, 97.8, 99.5, 1000.0))
    bars_be.append(DailyBar(wds[84], 100.0, 101.0, 99.0, 100.1, 700.0))
    c_be = detect_swing_be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_be)
    assert c_be is not None and c_be.direction == "short"
    assert detect_swing_be4b_15_le84_rc90_dry90_doji30_r5p_crypto_short("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_be[-120:]) == c_be

    # 3) oi_lsp60_m150_udwd15_lem07_nr7_grn_long: lower-wick hammers + bullish FUTOI spread (rl-jn <= -1.50) + green NR7
    bars_oi: list[DailyBar] = []
    for j in range(84):
        bars_oi.append(DailyBar(wds[j], 100.0, 101.0, 96.0, 100.5, 1000.0))
    bars_oi.append(DailyBar(wds[84], 100.0, 101.0, 99.0, 100.8, 1000.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 44.0, 3000))
    c_oi = detect_swing_oi_lsp60_m150_udwd15_lem07_nr7_grn_long("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "long"
    assert detect_swing_oi_lsp60_m150_udwd15_lem07_nr7_grn_long("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter115_registry_and_class_guards() -> None:
    """Iter 115: 12 new detectors registered with strict TQBR/SPBFUT guards."""
    tq_fns = (
        detect_swing_gabsa1_25_lem20_gc85_dry85_out_grn_long,
        detect_swing_pe3_25_le83_rc90_dry85_bull_harami_long,
        detect_swing_wasc_25_lem21_rc90_dry85_lo5_fail_grn_long,
        detect_swing_be4b_25_ge98_hv09_nr7_red_short,
        detect_swing_lvsk_25_lem18_bf90_dry85_bear_eng_short,
        detect_swing_amiha1_20_lem25_cc90_ib_red_short,
        detect_swing_be4b_20_ge97_gc85_hang_man_short,
        detect_swing_dp5vc_25_ge34_cc90_evstar_short,
        detect_swing_pe3_25_le83_bf90_dry85_bear_harami_short,
    )
    wds = _weekdays(85)
    bars_tq = [DailyBar(d, 100.0, 101.0, 99.0, 100.5, 1000.0) for d in wds]
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq) is None

    oi_fns = (
        detect_swing_oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short,
        detect_swing_oi_rl60_m125_gabsa1_20_lem14_doji30_r5p_short,
        detect_swing_oi_rl60_m125_amiha1_20_gem01_nr7_red_short,
    )
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_tq, pos_hist) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_tq, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_tq, ()) is None


def test_iter115_positive_triggers_and_parity() -> None:
    """Iter 115: deterministic synthetic bars verifying positive triggers and raw[-120:] parity."""
    wds = _weekdays(85)
    # 1) pe3_25_le83_rc90_dry85_bull_harami_long: monotone uptrend (low PE3) + compressed range + dry bull harami
    bars_pe: list[DailyBar] = []
    for j in range(83):
        c0 = 100.0 + j * 0.5
        rng = 1.0 if j >= 79 else 4.0
        bars_pe.append(DailyBar(wds[j], c0, c0 + rng, c0 - 0.2, c0 + 0.4, 1000.0))
    # p1 red mother bar (j=83), last small green harami (j=84)
    bars_pe.append(DailyBar(wds[83], 143.0, 143.5, 141.5, 141.8, 1000.0))
    bars_pe.append(DailyBar(wds[84], 142.0, 142.6, 141.9, 142.5, 600.0))
    c_pe = detect_swing_pe3_25_le83_rc90_dry85_bull_harami_long("SBER", "SBER_TQBR", bars_pe)
    assert c_pe is not None and c_pe.direction == "long"
    assert detect_swing_pe3_25_le83_rc90_dry85_bull_harami_long("SBER", "SBER_TQBR", bars_pe[-120:]) == c_pe

    # 2) lvsk_25_lem18_bf90_dry85_bear_eng_short: mostly high vol with occasional low vol dips (neg logvol skew) + bf90 + dry bear_eng
    bars_lv: list[DailyBar] = []
    for j in range(83):
        vol = 500.0 if (j in (62, 68, 74, 80)) else 5000.0
        if j >= 79:
            bars_lv.append(DailyBar(wds[j], 100.0, 102.0, 99.0, 100.2, vol))
        else:
            bars_lv.append(DailyBar(wds[j], 100.0, 102.0, 99.0, 101.8, vol))
    bars_lv.append(DailyBar(wds[83], 100.0, 101.0, 99.8, 100.8, 5000.0))
    bars_lv.append(DailyBar(wds[84], 101.0, 101.2, 99.5, 99.7, 2000.0))
    c_lv = detect_swing_lvsk_25_lem18_bf90_dry85_bear_eng_short("SBER", "SBER_TQBR", bars_lv)
    assert c_lv is not None and c_lv.direction == "short"
    assert detect_swing_lvsk_25_lem18_bf90_dry85_bear_eng_short("SBER", "SBER_TQBR", bars_lv[-120:]) == c_lv

    # 3) oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short: clustered Amihud regime + long jur net (Z60>=+0.75) + doji after 5d rally
    bars_oi: list[DailyBar] = []
    for j in range(84):
        if j < 74:
            bars_oi.append(DailyBar(wds[j], 100.0, 101.0, 99.0, 100.1, 2000.0))
        else:
            base = 100.0 + (j - 74) * 0.6
            bars_oi.append(DailyBar(wds[j], base, base + 2.5, base - 0.5, base + 2.0, 500.0))
    bars_oi.append(DailyBar(wds[84], 107.0, 108.0, 106.0, 107.1, 500.0))
    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_hist.append((wds[83].date().isoformat(), 100_000, 52.0, 3000))
    c_oi = detect_swing_oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short("MXH7", "MXH7_SPBFUT", bars_oi, pos_hist)
    assert c_oi is not None and c_oi.direction == "short"
    assert detect_swing_oi_jn60_p075_amiha1_20_ge12_doji30_r5p_short("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hist) == c_oi


def test_iter116_detectors_guards_and_parity() -> None:
    """Iter 116: registration, strict class/OKXEQ/FUTOI guards, and 6 new pure-stdlib helpers."""
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        _amihud_skew,
        _body_vol_lag2_corr,
        _clv_rank_lag1_ac,
        _logvol_lag2_ac,
        _range_turn_rate,
        _wick_asym_lag1_ac,
    )

    wds = _weekdays(85)
    # Non-degenerate varying bars for helper sanity (and flat series -> None)
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            102.0 + (j % 3) * 1.1,
            98.5 - (j % 4) * 0.6,
            100.5 + ((j % 7) - 3) * 0.5,
            1000.0 + (j % 6) * 400.0,
        )
        for j in range(85)
    ]
    bars_flat = [DailyBar(wds[j], 100.0, 100.0, 100.0, 100.0, 1000.0) for j in range(40)]
    for hfn in (
        _amihud_skew,
        _wick_asym_lag1_ac,
        _body_vol_lag2_corr,
        _clv_rank_lag1_ac,
        _logvol_lag2_ac,
    ):
        val = hfn(bars_var, 20)
        assert val is not None and math.isfinite(val)
        assert hfn(bars_flat, 20) is None
    rtr_val = _range_turn_rate(bars_var, 15)
    assert rtr_val is not None and 0.0 <= rtr_val <= 1.0
    assert _range_turn_rate(bars_flat, 15) == 0.0

    tq_fns = (
        detect_swing_amsk_12_le29_bc90_dry80_sweep10_grn_long,
        detect_swing_gabsa1_25_lem18_bc90_dry80_brk5_grn_long,
        detect_swing_clvrac1_20_lem27_cc90_dry80_piercing_long,
        detect_swing_bvl2_25_ge21_rc90_dry85_hang_man_short,
        detect_swing_amsk_20_ge118_gc85_dry85_bear_harami_short,
        detect_swing_gbrs_20_ge84_bf90_dry85_shoot_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None

    okx_fns = (
        detect_swing_wasc_15_ge19_rc90_nr4_grn_crypto_long,
        detect_swing_wasc_30_ge12_dry105_out_grn_crypto_long,
        detect_swing_wrac1_10_ge20_dry105_hang_man_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        # OKXEQ: 0 + strict class isolation
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fns = (
        detect_swing_oi_jn60_p125_lvac2_15_lem07_nr4_grn_long,
        detect_swing_oi_rl60_m125_clvrac1_25_ge08_twzr_bot_long,
        detect_swing_oi_jn60_m075_rtr_15_le60_out_grn_long,
        detect_swing_oi_jn60_p075_lvac2_20_ge28_hang_man_short,
        detect_swing_oi_lsp60_m100_amiha1_20_ge07_shoot_short,
    )
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None

    # Positive parity smoke test: wasc_30_ge12_dry105_out_grn_crypto_long
    raw_okx = [
        DailyBar(
            wds[j],
            100.0,
            101.0 + (3.0 if j % 3 == 0 else 0.2),
            99.0 - (3.0 if j % 3 == 1 else 0.2),
            100.5 if j % 3 == 0 else 99.6,
            2500.0 if j % 3 == 0 else 500.0,
        )
        for j in range(83)
    ]
    raw_okx.append(DailyBar(wds[83], 100.0, 101.0, 99.5, 100.4, 1500.0))
    raw_okx.append(DailyBar(wds[84], 99.8, 101.5, 99.0, 101.2, 800.0))
    cand_ok = detect_swing_wasc_30_ge12_dry105_out_grn_crypto_long(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", raw_okx
    )
    assert cand_ok is not None and cand_ok.direction == "long"
    assert (
        detect_swing_wasc_30_ge12_dry105_out_grn_crypto_long(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", raw_okx[-120:]
        )
        == cand_ok
    )


def test_iter117_detectors_guards_and_parity() -> None:
    """Iter 117: registration, strict class/OKXEQ/FUTOI guards, and 6 new pure-stdlib helpers."""
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        _body_fill_kurtosis,
        _clv_range_lag1_corr,
        _logvol_delta_skew,
        _range_delta_skew,
        _vol_abs_body_lag2_corr,
        _wick_diff_lag2_ac,
    )

    wds = _weekdays(85)
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            102.0 + (j % 3) * 1.1,
            98.5 - (j % 4) * 0.6,
            100.5 + ((j % 7) - 3) * 0.5,
            1000.0 + (j % 6) * 400.0,
        )
        for j in range(85)
    ]
    bars_flat = [DailyBar(wds[j], 100.0, 100.0, 100.0, 100.0, 1000.0) for j in range(40)]
    for hfn in (
        _vol_abs_body_lag2_corr,
        _logvol_delta_skew,
        _clv_range_lag1_corr,
        _range_delta_skew,
        _wick_diff_lag2_ac,
        _body_fill_kurtosis,
    ):
        val = hfn(bars_var, 20)
        assert val is not None and math.isfinite(val)
        assert hfn(bars_flat, 20) is None

    tq_fns = (
        detect_swing_vrl2_15_ge20_bc90_hv09_maru_grn_long,
        detect_swing_clvrac1_12_lem38_bc90_hv10_nr4_grn_long,
        detect_swing_vtsk_25_ge60_cc90_hv09_shoot_short,
        detect_swing_crl1_15_lem35_gc85_dry85_hang_man_short,
        detect_swing_rdsk_12_ge82_gc85_hv10_bear_harami_short,
        detect_swing_wdac2_20_ge11_gc85_dry80_evstar_short,
        detect_swing_bakurt_25_gem64_bc90_hv09_hi5_fail_short,
        detect_swing_bvl2_12_ge28_cc90_hv09_nr4_red_short,
        detect_swing_gabsa1_25_ge13_dry90_bear_eng_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None

    okx_fns = (
        detect_swing_wasc_25_ge12_hv09_nr4_grn_crypto_long,
        detect_swing_lvac2_30_ge30_hv10_maru_grn_crypto_long,
        detect_swing_clvrac1_10_lem41_dry90_shoot_crypto_short,
        detect_swing_vtsk_15_lem26_hv09_nr4_red_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fns = (
        detect_swing_oi_jn60_p100_wrac1_20_lem13_hammer_long,
        detect_swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long,
        detect_swing_oi_jn60_m100_amsk_15_ge110_ib_red_short,
    )
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None

    # Positive parity smoke test: swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long
    bars_oi = [
        DailyBar(
            wds[j],
            100.0,
            100.4 if j % 2 == 0 else 102.0,
            99.6 if j % 2 == 0 else 99.0,
            99.7 if j % 2 == 0 else 101.8,
            1000.0,
        )
        for j in range(84)
    ]
    bars_oi.append(DailyBar(wds[84], 100.2, 102.5, 100.0, 102.4, 1500.0))
    pos_low_rl = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:83])
    ]
    pos_low_rl.append((wds[83].date().isoformat(), 100_000, 40.0, 1200))
    cand_oi = detect_swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long(
        "MXH7", "MXH7_SPBFUT", bars_oi, pos_low_rl
    )
    assert cand_oi is not None and cand_oi.direction == "long"
    assert (
        detect_swing_oi_rl60_m150_crl1_20_lem12_brk5_grn_long(
            "MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_low_rl
        )
        == cand_oi
    )


def test_iter118_detectors_isolation_and_parity() -> None:
    """Verify Iter 118 registry, class/crypto/FUTOI isolation, non-gap helpers, and parity."""
    from datetime import UTC, datetime, timedelta

    wds = []
    cur = datetime(2026, 6, 1, 18, 0, tzinfo=UTC)
    while len(wds) < 130:
        if cur.weekday() < 5:
            wds.append(cur)
        cur += timedelta(days=1)

    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 7) * 0.4,
            102.0 + (j % 5) * 0.7,
            98.0 - (j % 4) * 0.5,
            100.2 + ((j * 3) % 5 - 2) * 0.5,
            1000.0 + (j % 9) * 180.0,
        )
        for j in range(130)
    ]

    tq_fns = (
        detect_swing_dvkrt_25_lem79_hv10_out_grn_long,
        detect_swing_drdvl1_25_ge06_gc85_dry80_twzr_bot_long,
        detect_swing_bfsk_12_lem19_rc90_hv10_bull_harami_long,
        detect_swing_bftsl_25_lem16_gc85_hv10_mstar_long,
        detect_swing_dvkrt_25_ge172_gc85_dry85_nr7_red_short,
        detect_swing_bftsl_20_ge11_gc85_hv09_hang_man_short,
        detect_swing_arpos_12_le33_gc85_dry85_shoot_short,
        detect_swing_vfr_12_ge75_rc90_hv09_bear_harami_short,
        detect_swing_cssk_15_ge148_cc90_dry80_brk5_red_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None

    okx_fns = (
        detect_swing_lwuul1_25_lem19_cc90_nr7_grn_crypto_long,
        detect_swing_midvr2_10_le64_dry80_nr4_grn_crypto_long,
        detect_swing_bftsl_25_ge17_dry90_ib_grn_crypto_long,
        detect_swing_wasc_20_ge14_dry90_bull_eng_crypto_long,
        detect_swing_drdvl1_10_lem42_cc90_hv10_bear_eng_crypto_short,
        detect_swing_drdvl1_25_lem21_bc90_hv09_hang_man_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fns = (
        detect_swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long,
    )
    for fn in oi_fns:
        assert fn in SWING_LAB_POSITIONING_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None

    # Positive parity smoke test: swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long
    bars_oi = [
        DailyBar(
            wds[j],
            100.0,
            101.0 + (j % 4) * 0.5,
            99.0 - (j % 4) * 0.5,
            100.2,
            1000.0 + ((j + 1) % 4) * 200.0,
        )
        for j in range(125)
    ]
    bars_oi.append(DailyBar(wds[125], 98.5, 99.5, 97.5, 98.6, 1500.0))
    pos_lsp = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:124])
    ]
    pos_lsp.append((wds[124].date().isoformat(), 100_000, 42.0, 2600))
    cand_oi = detect_swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long(
        "MXH7", "MXH7_SPBFUT", bars_oi, pos_lsp
    )
    assert cand_oi is not None and cand_oi.direction == "long"
    assert (
        detect_swing_oi_lsp60_m125_dvdrl1_20_gem08_doji30_r5n_long(
            "MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_lsp
        )
        == cand_oi
    )


def test_iter119_detectors_registry_venue_guards_and_parity() -> None:
    """Verify Iter 119 registry membership, venue/OKXEQ=0/empty-OI guards, and slice parity."""
    wds = [
        datetime(2025, 1, 1, tzinfo=UTC) + timedelta(days=k)
        for k in range(220)
        if (datetime(2025, 1, 1, tzinfo=UTC) + timedelta(days=k)).weekday() < 5
    ]
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            102.0 + (j % 5) * 0.6,
            98.5 - (j % 3) * 0.5,
            100.5 + ((j + 1) % 5) * 0.3,
            1000.0 + (j % 4) * 300.0,
        )
        for j in range(130)
    ]
    tq_fns = (
        detect_swing_inphl_25_le40_hv10_bull_eng_long,
        detect_swing_cstsl_20_lem23_rc90_dry80_out_grn_long,
        detect_swing_clvkrt_12_gem62_hv10_twzr_bot_long,
        detect_swing_clvtsl_12_ge44_gc85_hv10_nr7_grn_long,
        detect_swing_csac1_20_ge11_cc90_hv10_twzr_top_short,
        detect_swing_vqtail_25_ge207_rc90_hv09_hang_man_short,
        detect_swing_dvasy_20_lem31_hv09_shoot_short,
        detect_swing_inphl_15_ge60_bc90_hv09_dc_short,
        detect_swing_cstsl_12_ge21_gc85_hv10_evstar_short,
        detect_swing_cpe3_12_ge975_cc90_dry85_nr7_red_short,
        detect_swing_bdvt_20_ge70_bc90_dry80_sweep10_red_short,
        detect_swing_crl1_12_ge20_dry80_bear_harami_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None

    okx_fns = (
        detect_swing_hlbfl1_15_lem35_hv09_bull_eng_crypto_long,
        detect_swing_dvasy_25_ge24_rc90_dry105_doji30_r5n_crypto_long,
        detect_swing_arac1_30_ge16_dry105_hammer_crypto_long,
        detect_swing_clvtsl_30_lem03_hv10_nr4_grn_crypto_long,
        detect_swing_bpe3_10_le74_dry90_brk5_red_crypto_short,
        detect_swing_uwlwl1_30_lem23_hv09_nr4_red_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fn = detect_swing_oi_rl60_m075_bdvt_25_le40_nr4_red_short
    assert oi_fn in SWING_LAB_POSITIONING_DETECTORS
    assert oi_fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert oi_fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
    assert oi_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None

    # Positive parity smoke test: alternating body/dV disagreement (bdvt <= 0.40) + red NR4 + low retail long Z60
    bars_oi = [
        DailyBar(
            wds[j],
            100.0,
            101.8,
            98.2,
            100.6 if j % 2 == 0 else 99.4,
            900.0 if j % 2 == 0 else 1500.0,
        )
        for j in range(125)
    ]
    bars_oi.append(DailyBar(wds[125], 100.3, 100.8, 99.8, 99.9, 1000.0))
    pos_lo_rl = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:124])
    ]
    pos_lo_rl.append((wds[124].date().isoformat(), 100_000, 42.0, 1200))
    cand_oi = oi_fn("MXH7", "MXH7_SPBFUT", bars_oi, pos_lo_rl)
    assert cand_oi is not None and cand_oi.direction == "short"
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_lo_rl) == cand_oi


def test_iter120_detectors_registry_venue_guards_and_parity() -> None:
    """Verify Iter 120 registry membership, venue/OKXEQ=0/empty-OI guards, and slice parity."""
    wds = [
        datetime(2025, 1, 1, tzinfo=UTC) + timedelta(days=k)
        for k in range(220)
        if (datetime(2025, 1, 1, tzinfo=UTC) + timedelta(days=k)).weekday() < 5
    ]
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            102.0 + (j % 5) * 0.6,
            98.5 - (j % 3) * 0.5,
            100.5 + ((j + 1) % 5) * 0.3,
            1000.0 + (j % 4) * 300.0,
        )
        for j in range(130)
    ]
    tq_fns = (
        detect_swing_lv_se1_15_le121_bc90_dry80_mstar_long,
        detect_swing_uw_clv_l1_15_lem20_cc90_dry80_twzr_bot_long,
        detect_swing_lw_clv_l1_12_lem36_rc90_dry85_ib_grn_long,
        detect_swing_cs_spen_25_le79_cc90_dry85_sweep10_grn_long,
        detect_swing_uwpe3_12_le76_bc90_hv09_nr4_red_short,
        detect_swing_cs_clvl1_25_lem21_bc90_dry80_hang_man_short,
        detect_swing_cs_dvl1_25_lem23_rc90_dry80_doji30_r5p_short,
        detect_swing_cs_spen_25_ge91_dry85_bear_harami_short,
        detect_swing_bf_tp_12_le50_dry80_dc_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None

    okx_fns = (
        detect_swing_uw_tp_15_ge77_bc90_hv09_hammer_crypto_long,
        detect_swing_jac_sk_15_ge64_dry105_brk5_grn_crypto_long,
        detect_swing_roc_spen_10_ge91_dry105_doji30_r5n_crypto_long,
        detect_swing_lr_ac3_15_lem19_bc90_hv09_shoot_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fn = detect_swing_oi_lsp60_p125_clv_ac3_25_lem093_hang_man_short
    assert oi_fn in SWING_LAB_POSITIONING_DETECTORS
    assert oi_fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert oi_fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
    assert oi_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None

    # Positive parity smoke test: period-6 alternating CLV (negative lag-3 ac) + hanging man + high lspread Z60
    bars_oi = [
        DailyBar(
            wds[j],
            100.0,
            102.0,
            98.0,
            101.6 if (j // 3) % 2 == 0 else 98.4,
            1000.0,
        )
        for j in range(125)
    ]
    bars_oi.append(DailyBar(wds[125], 101.6, 101.8, 98.0, 101.2, 1000.0))
    pos_hi_lsp = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:124])
    ]
    pos_hi_lsp.append((wds[124].date().isoformat(), 100_000, 62.0, 200))
    cand_oi = oi_fn("MXH7", "MXH7_SPBFUT", bars_oi, pos_hi_lsp)
    assert cand_oi is not None and cand_oi.direction == "short"
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_oi[-120:], pos_hi_lsp) == cand_oi


def test_iter121_detectors_registry_guards_and_parity() -> None:
    """Validate Iteration 121 registry wiring, strict class/OKXEQ guards, and slice parity."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_ar_dvl1_15_ge34_gc85_hv10_nr4_grn_long,
        detect_swing_ar_se1_12_le62_cc90_dry80_nr7_red_short,
        detect_swing_bf_de_20_ge96_hv09_twzr_top_short,
        detect_swing_bf_lz_25_le131_hv10_dc_crypto_short,
        detect_swing_bf_sfl_12_ge80_cc90_dry80_hang_man_short,
        detect_swing_bf_tke_25_ge90_cc90_hv09_maru_grn_long,
        detect_swing_clv_de_15_le78_cc90_dry85_bull_eng_long,
        detect_swing_clv_se1_12_le00_out_grn_crypto_long,
        detect_swing_clv_se1_20_ge214_gc85_dry85_dc_short,
        detect_swing_cs_ben_12_le25_dry80_shoot_short,
        detect_swing_cs_gzk_25_le44_gc85_hv09_brk5_grn_long,
        detect_swing_lw_ccm_10_gem79_rc90_brk5_grn_crypto_long,
        detect_swing_lw_ccm_20_lem135_bc90_dry80_doji30_r5p_short,
        detect_swing_lw_sle_25_le76_cc90_dry80_out_red_short,
        detect_swing_oi_rl60_m075_bf_de_15_ge91_sweep10_grn_long,
        detect_swing_uw_clv_l1_12_lem15_bc90_dry80_mstar_long,
        detect_swing_uw_dvl1_25_ge22_hv09_bear_harami_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    start = datetime(2026, 1, 5, tzinfo=UTC)
    wds = [start + timedelta(days=k) for k in range(210) if (start + timedelta(days=k)).weekday() < 5][:130]
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            103.0 + (j % 7) * 0.5,
            97.0 - (j % 3) * 0.4,
            100.5 + ((j % 4) - 1.5) * 0.8,
            1000.0 + (j % 6) * 150.0,
        )
        for j in range(130)
    ]

    tq_fns = (
        detect_swing_ar_dvl1_15_ge34_gc85_hv10_nr4_grn_long,
        detect_swing_clv_de_15_le78_cc90_dry85_bull_eng_long,
        detect_swing_cs_gzk_25_le44_gc85_hv09_brk5_grn_long,
        detect_swing_uw_clv_l1_12_lem15_bc90_dry80_mstar_long,
        detect_swing_bf_tke_25_ge90_cc90_hv09_maru_grn_long,
        detect_swing_uw_dvl1_25_ge22_hv09_bear_harami_short,
        detect_swing_clv_se1_20_ge214_gc85_dry85_dc_short,
        detect_swing_lw_ccm_20_lem135_bc90_dry80_doji30_r5p_short,
        detect_swing_bf_sfl_12_ge80_cc90_dry80_hang_man_short,
        detect_swing_ar_se1_12_le62_cc90_dry80_nr7_red_short,
        detect_swing_lw_sle_25_le76_cc90_dry80_out_red_short,
        detect_swing_cs_ben_12_le25_dry80_shoot_short,
        detect_swing_bf_de_20_ge96_hv09_twzr_top_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None

    okx_fns = (
        detect_swing_lw_ccm_10_gem79_rc90_brk5_grn_crypto_long,
        detect_swing_clv_se1_12_le00_out_grn_crypto_long,
        detect_swing_bf_lz_25_le131_hv10_dc_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fn = detect_swing_oi_rl60_m075_bf_de_15_ge91_sweep10_grn_long
    assert oi_fn in SWING_LAB_POSITIONING_DETECTORS
    assert oi_fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert oi_fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
    assert oi_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None


def test_iter122_detectors_registry_guards_and_parity() -> None:
    """Validate Iteration 122 registry wiring, strict class/OKXEQ guards, and slice parity."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_ami_se1_12_le69_rc90_hv09_nr4_red_short,
        detect_swing_ar_cir_20_lem97_gc85_hv10_brk5_grn_long,
        detect_swing_ar_cir_25_lem66_gc85_dry80_bull_eng_long,
        detect_swing_cs_dco_30_le17_hv09_twzr_bot_crypto_long,
        detect_swing_cs_hva_15_ge13_cc90_hv10_nr4_grn_long,
        detect_swing_cs_hva_25_ge16_cc90_dry85_bull_harami_long,
        detect_swing_cs_ph_12_le68_gc85_dry80_out_grn_long,
        detect_swing_lr_ph_15_ge94_hv09_dc_short,
        detect_swing_lw_att_20_ge43_gc85_hv10_nr7_grn_long,
        detect_swing_lw_dvl1_30_ge19_hv10_bull_harami_crypto_long,
        detect_swing_lw_lrl1_12_ge26_hv10_hammer_crypto_long,
        detect_swing_oi_jn60_p075_clv_lam_20_le47_brk5_grn_long,
        detect_swing_roc_de_25_le89_rc90_dry85_mstar_long,
        detect_swing_roc_hir_12_lem16_dry105_hang_man_crypto_short,
        detect_swing_uw_hir_12_ge08_cc90_hv10_hang_man_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    start = datetime(2026, 1, 5, tzinfo=UTC)
    wds = [start + timedelta(days=k) for k in range(210) if (start + timedelta(days=k)).weekday() < 5][:130]
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            103.0 + (j % 7) * 0.5,
            97.0 - (j % 3) * 0.4,
            100.5 + ((j % 4) - 1.5) * 0.8,
            1000.0 + (j % 6) * 150.0,
        )
        for j in range(130)
    ]

    tq_fns = (
        detect_swing_ar_cir_20_lem97_gc85_hv10_brk5_grn_long,
        detect_swing_cs_hva_15_ge13_cc90_hv10_nr4_grn_long,
        detect_swing_cs_hva_25_ge16_cc90_dry85_bull_harami_long,
        detect_swing_ar_cir_25_lem66_gc85_dry80_bull_eng_long,
        detect_swing_cs_ph_12_le68_gc85_dry80_out_grn_long,
        detect_swing_lw_att_20_ge43_gc85_hv10_nr7_grn_long,
        detect_swing_roc_de_25_le89_rc90_dry85_mstar_long,
        detect_swing_uw_hir_12_ge08_cc90_hv10_hang_man_short,
        detect_swing_lr_ph_15_ge94_hv09_dc_short,
        detect_swing_ami_se1_12_le69_rc90_hv09_nr4_red_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)

    okx_fns = (
        detect_swing_lw_lrl1_12_ge26_hv10_hammer_crypto_long,
        detect_swing_cs_dco_30_le17_hv09_twzr_bot_crypto_long,
        detect_swing_lw_dvl1_30_ge19_hv10_bull_harami_crypto_long,
        detect_swing_roc_hir_12_lem16_dry105_hang_man_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var[-120:]) == fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var)

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fn = detect_swing_oi_jn60_p075_clv_lam_20_le47_brk5_grn_long
    assert oi_fn in SWING_LAB_POSITIONING_DETECTORS
    assert oi_fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert oi_fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
    assert oi_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var[-120:], pos_hist) == oi_fn("MXH7", "MXH7_SPBFUT", bars_var, pos_hist)


def test_iter123_detectors_registry_guards_and_parity() -> None:
    """Validate Iteration 123 registry wiring, strict class/OKXEQ guards, and slice parity."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_bf_div_25_ge97_hv10_nr4_red_short,
        detect_swing_clv_ren_10_ge33_dry105_hi5_fail_crypto_short,
        detect_swing_clv_ren_15_le14_cc90_dry85_lo5_fail_grn_long,
        detect_swing_clv_tt_12_le17_rc90_dry80_twzr_bot_crypto_long,
        detect_swing_cs_mor_12_le56_gc85_mstar_long,
        detect_swing_cs_mor_15_le56_bc90_hv09_brk5_grn_long,
        detect_swing_jac_mcr_12_le37_gc85_dry85_hang_man_short,
        detect_swing_lw_bow_12_ge38_gc85_dry80_maru_grn_long,
        detect_swing_lw_div_30_le90_bc90_dry90_doji30_r5n_crypto_long,
        detect_swing_lw_ren_15_le14_rc90_hv09_twzr_bot_long,
        detect_swing_lw_scr_10_le192_cc90_hv10_brk5_grn_crypto_long,
        detect_swing_oi_jn60_p075_clv_inc_15_le88_lo5_fail_grn_long,
        detect_swing_roc_div_25_le86_bc90_dry80_evstar_short,
        detect_swing_roc_inc_30_le81_dry105_bear_harami_crypto_short,
        detect_swing_uw_bow_15_ge47_dry85_nr7_red_short,
        detect_swing_uw_div_20_le83_rc90_dry80_bull_harami_long,
        detect_swing_uw_mcr_15_ge57_dry105_sweep10_red_crypto_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    start = datetime(2026, 1, 5, tzinfo=UTC)
    wds = [start + timedelta(days=k) for k in range(210) if (start + timedelta(days=k)).weekday() < 5][:130]
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            103.0 + (j % 7) * 0.5,
            97.0 - (j % 3) * 0.4,
            100.5 + ((j % 4) - 1.5) * 0.8,
            1000.0 + (j % 6) * 150.0,
        )
        for j in range(130)
    ]

    tq_fns = (
        detect_swing_lw_bow_12_ge38_gc85_dry80_maru_grn_long,
        detect_swing_cs_mor_15_le56_bc90_hv09_brk5_grn_long,
        detect_swing_cs_mor_12_le56_gc85_mstar_long,
        detect_swing_clv_ren_15_le14_cc90_dry85_lo5_fail_grn_long,
        detect_swing_lw_ren_15_le14_rc90_hv09_twzr_bot_long,
        detect_swing_uw_div_20_le83_rc90_dry80_bull_harami_long,
        detect_swing_jac_mcr_12_le37_gc85_dry85_hang_man_short,
        detect_swing_roc_div_25_le86_bc90_dry80_evstar_short,
        detect_swing_uw_bow_15_ge47_dry85_nr7_red_short,
        detect_swing_bf_div_25_ge97_hv10_nr4_red_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)

    okx_fns = (
        detect_swing_lw_scr_10_le192_cc90_hv10_brk5_grn_crypto_long,
        detect_swing_lw_div_30_le90_bc90_dry90_doji30_r5n_crypto_long,
        detect_swing_clv_tt_12_le17_rc90_dry80_twzr_bot_crypto_long,
        detect_swing_uw_mcr_15_ge57_dry105_sweep10_red_crypto_short,
        detect_swing_roc_inc_30_le81_dry105_bear_harami_crypto_short,
        detect_swing_clv_ren_10_ge33_dry105_hi5_fail_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var[-120:]) == fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var)

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fn = detect_swing_oi_jn60_p075_clv_inc_15_le88_lo5_fail_grn_long
    assert oi_fn in SWING_LAB_POSITIONING_DETECTORS
    assert oi_fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert oi_fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
    assert oi_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var[-120:], pos_hist) == oi_fn("MXH7", "MXH7_SPBFUT", bars_var, pos_hist)


def test_iter124_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        detect_swing_cs_bim_15_le57_cc90_hv10_ib_grn_long,
        detect_swing_lw_mddp_12_lem55_cc90_hv10_brk5_grn_long,
        detect_swing_roc_chf_25_ge37_cc90_hv10_twzr_bot_long,
        detect_swing_uw_qchi_25_ge26_hv10_nr4_grn_long,
        detect_swing_wrat_dcor_12_ge57_hv10_mstar_long,
        detect_swing_mw_dcor_12_ge53_hv10_piercing_long,
        detect_swing_au_dcor_12_ge53_hv10_hang_man_short,
        detect_swing_uw_mddp_12_lem36_dry80_doji30_r5p_short,
        detect_swing_roc_avr_25_le132_dry80_nr4_red_short,
        detect_swing_lw_avr_10_ge170_hv10_doji30_r5n_crypto_long,
        detect_swing_dc_clvlr_25_ge41_rc90_dry95_bull_harami_crypto_long,
        detect_swing_cs_bim_30_le60_hv09_shoot_crypto_short,
        detect_swing_dc_csbf_10_le38_hv10_hang_man_crypto_short,
        detect_swing_lw_spku_10_ge304_cc90_brk5_red_crypto_short,
        detect_swing_oi_rl60_p075_wrat_dcor_15_le36_shoot_short,
    )

    start = datetime(2026, 1, 5, tzinfo=UTC)
    wds = [start + timedelta(days=k) for k in range(210) if (start + timedelta(days=k)).weekday() < 5][:130]
    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            103.0 + (j % 7) * 0.5,
            97.0 - (j % 3) * 0.4,
            100.5 + ((j % 4) - 1.5) * 0.8,
            1000.0 + (j % 6) * 150.0,
        )
        for j in range(130)
    ]

    tq_fns = (
        detect_swing_cs_bim_15_le57_cc90_hv10_ib_grn_long,
        detect_swing_lw_mddp_12_lem55_cc90_hv10_brk5_grn_long,
        detect_swing_roc_chf_25_ge37_cc90_hv10_twzr_bot_long,
        detect_swing_uw_qchi_25_ge26_hv10_nr4_grn_long,
        detect_swing_wrat_dcor_12_ge57_hv10_mstar_long,
        detect_swing_mw_dcor_12_ge53_hv10_piercing_long,
        detect_swing_au_dcor_12_ge53_hv10_hang_man_short,
        detect_swing_uw_mddp_12_lem36_dry80_doji30_r5p_short,
        detect_swing_roc_avr_25_le132_dry80_nr4_red_short,
    )
    for fn in tq_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)

    okx_fns = (
        detect_swing_lw_avr_10_ge170_hv10_doji30_r5n_crypto_long,
        detect_swing_dc_clvlr_25_ge41_rc90_dry95_bull_harami_crypto_long,
        detect_swing_cs_bim_30_le60_hv09_shoot_crypto_short,
        detect_swing_dc_csbf_10_le38_hv10_hang_man_crypto_short,
        detect_swing_lw_spku_10_ge304_cc90_brk5_red_crypto_short,
    )
    for fn in okx_fns:
        assert fn in SWING_LAB_DETECTORS
        assert fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var[-120:]) == fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var)

    pos_hist = [
        (d.date().isoformat(), 100_000, 50.0 + (j % 4) * 2.0, 1000 + (j % 4) * 200)
        for j, d in enumerate(wds[:84])
    ]
    oi_fn = detect_swing_oi_rl60_p075_wrat_dcor_15_le36_shoot_short
    assert oi_fn in SWING_LAB_POSITIONING_DETECTORS
    assert oi_fn.__name__.removeprefix("detect_") in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert oi_fn("SBER", "SBER_TQBR", bars_var, pos_hist) is None
    assert oi_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var, pos_hist) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var, ()) is None
    assert oi_fn("MXH7", "MXH7_SPBFUT", bars_var[-120:], pos_hist) == oi_fn("MXH7", "MXH7_SPBFUT", bars_var, pos_hist)


def test_iter125_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_bf_mood_12_ge56_bc90_hv10_doji30_r5n_long,
        detect_swing_bf_scr_20_ge410_dry90_shoot_crypto_short,
        detect_swing_clv_spku_15_ge270_rc90_hv09_doji30_r5n_crypto_long,
        detect_swing_cs_petp_15_le27_gc85_hv10_ib_grn_long,
        detect_swing_lwuw_dc2_12_le41_rc90_dry95_hang_man_crypto_short,
        detect_swing_roc_gdif_15_le32_rc90_dry85_twzr_bot_long,
        detect_swing_roc_tmmg_15_ge13_cc90_dry85_maru_grn_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    wds: list[datetime] = []
    cur = datetime(2026, 1, 5, tzinfo=UTC)
    while len(wds) < 130:
        if cur.weekday() < 5:
            wds.append(cur)
        cur += timedelta(days=1)

    bars_var = [
        DailyBar(
            wds[j],
            100.0 + (j % 5) * 0.4,
            103.0 + (j % 7) * 0.5,
            97.0 - (j % 3) * 0.4,
            100.5 + ((j % 4) - 1.5) * 0.8,
            1000.0 + (j % 6) * 150.0,
        )
        for j in range(130)
    ]

    tq_fns = (
        detect_swing_bf_mood_12_ge56_bc90_hv10_doji30_r5n_long,
        detect_swing_roc_tmmg_15_ge13_cc90_dry85_maru_grn_long,
        detect_swing_cs_petp_15_le27_gc85_hv10_ib_grn_long,
        detect_swing_roc_gdif_15_le32_rc90_dry85_twzr_bot_long,
    )
    for fn in tq_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)

    okx_fns = (
        detect_swing_lwuw_dc2_12_le41_rc90_dry95_hang_man_crypto_short,
        detect_swing_bf_scr_20_ge410_dry90_shoot_crypto_short,
        detect_swing_clv_spku_15_ge270_rc90_hv09_doji30_r5n_crypto_long,
    )
    for fn in okx_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var[-120:]) == fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var)


def test_iter126_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_bpr_hcos_25_lem33_bc90_nr7_grn_crypto_long,
        detect_swing_bpr_hcos_30_lem31_cc90_dry105_nr4_red_crypto_short,
        detect_swing_lw_ks2_12_ge66_cc90_dry80_doji30_r5n_long,
        detect_swing_oh_ks2_20_ge50_gc85_dry80_sweep10_grn_long,
        detect_swing_rasy_chx1_25_ge12_gc85_dry85_brk5_grn_long,
        detect_swing_uw_spfx_15_ge74_dry90_maru_red_crypto_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    wds: list[datetime] = []
    cur = datetime(2026, 1, 5, tzinfo=UTC)
    while len(wds) < 160:
        if cur.weekday() < 5:
            wds.append(cur)
        cur += timedelta(days=1)

    bars_var = [
        DailyBar(
            ts=dt,
            open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.4,
            high=102.0 + i * 0.1 + (i % 5) * 0.5,
            low=98.0 + i * 0.1 - (i % 4) * 0.4,
            close=100.2 + i * 0.1 + (((i * 3) % 7) - 3) * 0.35,
            volume=1000.0 + (i % 9) * 120.0,
        )
        for i, dt in enumerate(wds)
    ]

    tq_fns = (
        detect_swing_oh_ks2_20_ge50_gc85_dry80_sweep10_grn_long,
        detect_swing_rasy_chx1_25_ge12_gc85_dry85_brk5_grn_long,
        detect_swing_lw_ks2_12_ge66_cc90_dry80_doji30_r5n_long,
    )
    for fn in tq_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)

    okx_fns = (
        detect_swing_bpr_hcos_30_lem31_cc90_dry105_nr4_red_crypto_short,
        detect_swing_bpr_hcos_25_lem33_bc90_nr7_grn_crypto_long,
        detect_swing_uw_spfx_15_ge74_dry90_maru_red_crypto_short,
    )
    for fn in okx_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var[-120:]) == fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var)

def test_iter127_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_rsdr_iqrr_12_ge102_cc90_dry90_mstar_long,
        detect_swing_rsdr_was1_20_le27_dry90_twzr_bot_long,
        detect_swing_wsq_lpg_12_ge196_gc85_dry85_brk5_grn_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    wds: list[datetime] = []
    cur = datetime(2026, 1, 5, tzinfo=UTC)
    while len(wds) < 160:
        if cur.weekday() < 5:
            wds.append(cur)
        cur += timedelta(days=1)

    bars_var = [
        DailyBar(
            ts=dt,
            open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.4,
            high=102.0 + i * 0.1 + (i % 5) * 0.5,
            low=98.0 + i * 0.1 - (i % 4) * 0.4,
            close=100.2 + i * 0.1 + (((i * 3) % 7) - 3) * 0.35,
            volume=1000.0 + (i % 9) * 120.0,
        )
        for i, dt in enumerate(wds)
    ]

    tq_fns = (
        detect_swing_rsdr_iqrr_12_ge102_cc90_dry90_mstar_long,
        detect_swing_rsdr_was1_20_le27_dry90_twzr_bot_long,
        detect_swing_wsq_lpg_12_ge196_gc85_dry85_brk5_grn_long,
    )
    for fn in tq_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)


def test_iter128_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_bf_spfx_12_le22_rc90_dry90_brk5_grn_long,
        detect_swing_rasy_lskw_20_ge12_rc90_dry85_piercing_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    wds: list[datetime] = []
    cur = datetime(2026, 1, 5, tzinfo=UTC)
    while len(wds) < 160:
        if cur.weekday() < 5:
            wds.append(cur)
        cur += timedelta(days=1)

    bars_var = [
        DailyBar(
            ts=dt,
            open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.4,
            high=102.0 + i * 0.1 + (i % 5) * 0.5,
            low=98.0 + i * 0.1 - (i % 4) * 0.4,
            close=100.2 + i * 0.1 + (((i * 3) % 7) - 3) * 0.35,
            volume=1000.0 + (i % 9) * 120.0,
        )
        for i, dt in enumerate(wds)
    ]

    tq_fns = (
        detect_swing_rasy_lskw_20_ge12_rc90_dry85_piercing_long,
        detect_swing_bf_spfx_12_le22_rc90_dry90_brk5_grn_long,
    )
    for fn in tq_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("SBER", "SBER_TQBR", bars_var[-120:]) == fn("SBER", "SBER_TQBR", bars_var)


def test_iter129_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_cs_kt2_12_lem25_cc90_brk5_grn_crypto_long,
        detect_swing_shrt_kfd_10_le206_cc90_dry95_doji30_r5n_crypto_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    cur = datetime(2026, 1, 1, tzinfo=UTC)
    bars_var = [
        DailyBar(
            ts=cur + timedelta(days=i),
            open=100.0 + i * 0.2 + ((i % 7) - 3) * 0.6,
            high=103.0 + i * 0.2 + (i % 5) * 0.8,
            low=97.0 + i * 0.2 - (i % 4) * 0.7,
            close=100.4 + i * 0.2 + (((i * 3) % 7) - 3) * 0.5,
            volume=1000.0 + (i % 9) * 150.0,
        )
        for i in range(160)
    ]

    okx_fns = (
        detect_swing_shrt_kfd_10_le206_cc90_dry95_doji30_r5n_crypto_long,
        detect_swing_cs_kt2_12_lem25_cc90_brk5_grn_crypto_long,
    )
    for fn in okx_fns:
        sig = fn.__name__.removeprefix("detect_")
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert fn("SBER", "SBER_TQBR", bars_var) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_var) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_var) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var[-120:]) == fn(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_var
        )


def test_iter130_detector_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _ocmd_tkr_130,
        _ocmd_val_130,
        _trimmed_kurt_130,
        detect_swing_ocmd_tkr_25_ge02_cc90_dry90_sweep10_red_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    sig = "swing_ocmd_tkr_25_ge02_cc90_dry90_sweep10_red_short"
    assert detect_swing_ocmd_tkr_25_ge02_cc90_dry90_sweep10_red_short in SWING_LAB_DETECTORS
    assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU

    # Helper invariants
    assert _trimmed_kurt_130([1.0] * 9) is None
    assert _trimmed_kurt_130([2.0] * 12) == 0.0
    assert _ocmd_val_130(DailyBar(ts=datetime(2026, 1, 5, tzinfo=UTC), open=10.0, high=10.0, low=10.0, close=10.0, volume=100.0)) == 0.0
    assert _ocmd_tkr_130([], 25) is None

    # Weekday sequence (160 business days)
    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    fn = detect_swing_ocmd_tkr_25_ge02_cc90_dry90_sweep10_red_short
    assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=99.5, volume=500.0)
    assert fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn("SBER", "SBER_TQBR", bars_wd[-120:]) == fn("SBER", "SBER_TQBR", bars_wd)


def test_iter131_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _abdr_hfd4_131,
        _abdr_series_131,
        _clmd_kel_131,
        _clmd_val_131,
        _higuchi_fd4_131,
        _kelley_skew_131,
        _lkurt_131,
        _wsq_lkrt_131,
        detect_swing_abdr_hfd4_12_le176_gc85_dry90_brk5_red_short,
        detect_swing_clmd_kel_12_lem41_gc85_dry90_sweep10_red_short,
        detect_swing_wsq_lkrt_20_lem11_dry95_out_grn_crypto_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    items = (
        ("swing_abdr_hfd4_12_le176_gc85_dry90_brk5_red_short", detect_swing_abdr_hfd4_12_le176_gc85_dry90_brk5_red_short),
        ("swing_clmd_kel_12_lem41_gc85_dry90_sweep10_red_short", detect_swing_clmd_kel_12_lem41_gc85_dry90_sweep10_red_short),
        ("swing_wsq_lkrt_20_lem11_dry95_out_grn_crypto_long", detect_swing_wsq_lkrt_20_lem11_dry95_out_grn_crypto_long),
    )
    for sig, fn in items:
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    # Helper invariants
    flat_bar = DailyBar(ts=datetime(2026, 1, 5, tzinfo=UTC), open=10.0, high=10.0, low=10.0, close=10.0, volume=100.0)
    assert _clmd_val_131(flat_bar) == 0.0
    assert _abdr_series_131([], 12) is None
    assert _abdr_hfd4_131([], 12) is None
    assert _clmd_kel_131([], 12) is None
    assert _wsq_lkrt_131([], 20) is None
    assert _higuchi_fd4_131([1.0] * 9) is None
    assert _higuchi_fd4_131([2.0] * 12) == 1.0
    assert _kelley_skew_131([1.0] * 7) is None
    assert _kelley_skew_131([2.0] * 10) == 0.0
    assert _lkurt_131([1.0] * 7) is None
    assert _lkurt_131([2.0] * 10) == 0.0

    # Weekday sequence (160 business days)
    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=99.5, volume=500.0)
    for fn_tq in (
        detect_swing_abdr_hfd4_12_le176_gc85_dry90_brk5_red_short,
        detect_swing_clmd_kel_12_lem41_gc85_dry90_sweep10_red_short,
    ):
        assert fn_tq("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert fn_tq("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn_tq("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
        assert fn_tq("SBER", "SBER_TQBR", bars_wd[-120:]) == fn_tq("SBER", "SBER_TQBR", bars_wd)

    fn_ox = detect_swing_wsq_lkrt_20_lem11_dry95_out_grn_crypto_long
    assert fn_ox("SBER", "SBER_TQBR", bars_wd) is None
    assert fn_ox("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn_ox("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
    assert fn_ox("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-120:]) == fn_ox("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd)


def test_iter132_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _clmd_lcv_132,
        _d2_rough_132,
        _kt_curv_132,
        _lcv_132,
        _shrt_d2rf_132,
        _shrt_ktcv_132,
        detect_swing_clmd_lcv_12_le21_rc90_dry90_mstar_long,
        detect_swing_shrt_d2rf_8_le25_dry105_out_red_crypto_short,
        detect_swing_shrt_ktcv_12_ge90_out_red_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    items = (
        ("swing_shrt_ktcv_12_ge90_out_red_short", detect_swing_shrt_ktcv_12_ge90_out_red_short),
        ("swing_clmd_lcv_12_le21_rc90_dry90_mstar_long", detect_swing_clmd_lcv_12_le21_rc90_dry90_mstar_long),
        ("swing_shrt_d2rf_8_le25_dry105_out_red_crypto_short", detect_swing_shrt_d2rf_8_le25_dry105_out_red_crypto_short),
    )
    for sig, fn in items:
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    assert _shrt_ktcv_132([], 12) is None
    assert _clmd_lcv_132([], 12) is None
    assert _shrt_d2rf_132([], 8) is None
    assert _kt_curv_132([1.0] * 7) is None
    assert _kt_curv_132([2.0] * 12) == 0.0
    assert _lcv_132([1.0] * 5) is None
    assert _lcv_132([2.0] * 10) == 0.0
    assert _d2_rough_132([1.0] * 5) is None
    assert _d2_rough_132([2.0] * 8) == 0.0

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=99.5, volume=500.0)
    for fn_tq in (
        detect_swing_shrt_ktcv_12_ge90_out_red_short,
        detect_swing_clmd_lcv_12_le21_rc90_dry90_mstar_long,
    ):
        assert fn_tq("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert fn_tq("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn_tq("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
        assert fn_tq("SBER", "SBER_TQBR", bars_wd[-120:]) == fn_tq("SBER", "SBER_TQBR", bars_wd)

    fn_ox = detect_swing_shrt_d2rf_8_le25_dry105_out_red_crypto_short
    assert fn_ox("SBER", "SBER_TQBR", bars_wd) is None
    assert fn_ox("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn_ox("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
    assert fn_ox("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-120:]) == fn_ox("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd)


def test_iter133_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _bpr_spcv_133,
        _dft_norm_powers_133,
        _hlmx_d2rf_133,
        _spcv_133,
        detect_swing_hlmx_d2rf_25_ge79_rc90_dry90_nr7_grn_long,
        detect_swing_oi_lsp60_p100_bpr_spcv_20_lem135_2grn_red_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    tq_sig = "swing_hlmx_d2rf_25_ge79_rc90_dry90_nr7_grn_long"
    oi_sig = "swing_oi_lsp60_p100_bpr_spcv_20_lem135_2grn_red_short"
    assert detect_swing_hlmx_d2rf_25_ge79_rc90_dry90_nr7_grn_long in SWING_LAB_DETECTORS
    assert detect_swing_oi_lsp60_p100_bpr_spcv_20_lem135_2grn_red_short in SWING_LAB_POSITIONING_DETECTORS
    for sig in (tq_sig, oi_sig):
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    assert _hlmx_d2rf_133([], 25) is None
    assert _bpr_spcv_133([], 20) is None
    assert _dft_norm_powers_133([1.0, 2.0, 3.0]) is None
    assert _dft_norm_powers_133([2.0] * 10) is None
    assert _spcv_133([1.0] * 7) is None
    assert _spcv_133([2.0] * 10) is None

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=104.0, volume=500.0)
    fn_tq = detect_swing_hlmx_d2rf_25_ge79_rc90_dry90_nr7_grn_long
    assert fn_tq("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn_tq("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert fn_tq("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn_tq("SBER", "SBER_TQBR", bars_wd[-120:]) == fn_tq("SBER", "SBER_TQBR", bars_wd)

    pos_hist = [
        (b.ts.date().isoformat(), 30000, 50.0 + (k % 10), 500 + k * 5)
        for k, b in enumerate(bars_wd)
    ]
    fn_oi = detect_swing_oi_lsp60_p100_bpr_spcv_20_lem135_2grn_red_short
    assert fn_oi("SBER", "SBER_TQBR", bars_wd, pos_hist) is None
    assert fn_oi("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd, pos_hist) is None
    assert fn_oi("MXH7", "MXH7_SPBFUT", bars_wd, []) is None
    assert fn_oi("MXH7", "MXH7_SPBFUT", bars_wd + [wknd_bar], pos_hist) is None
    assert fn_oi("MXH7", "MXH7_SPBFUT", bars_wd[-120:], pos_hist) == fn_oi("MXH7", "MXH7_SPBFUT", bars_wd, pos_hist)


def test_iter134_detectors_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _blsr_134,
        _bpr_blsr_134,
        _racd_134,
        _spearman_corr_134,
        _swk_racd_134,
        detect_swing_bpr_blsr_12_ge59_dry80_mstar_long,
        detect_swing_swk_racd_12_ge64_dry85_doji30_r5p_crypto_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    items = (
        ("swing_bpr_blsr_12_ge59_dry80_mstar_long", detect_swing_bpr_blsr_12_ge59_dry80_mstar_long),
        ("swing_swk_racd_12_ge64_dry85_doji30_r5p_crypto_short", detect_swing_swk_racd_12_ge64_dry85_doji30_r5p_crypto_short),
    )
    for sig, fn in items:
        assert fn in SWING_LAB_DETECTORS
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    assert _bpr_blsr_134([], 12) is None
    assert _swk_racd_134([], 12) is None
    assert _blsr_134([1.0] * 7) is None
    assert _blsr_134([2.0] * 12) is None
    assert _spearman_corr_134([1.0, 2.0], [1.0, 2.0]) is None
    assert _spearman_corr_134([2.0] * 8, [3.0] * 8) is None
    assert _racd_134([1.0] * 7) is None

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=104.0, volume=500.0)
    fn_tq = detect_swing_bpr_blsr_12_ge59_dry80_mstar_long
    assert fn_tq("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn_tq("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert fn_tq("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn_tq("SBER", "SBER_TQBR", bars_wd[-120:]) == fn_tq("SBER", "SBER_TQBR", bars_wd)

    fn_ox = detect_swing_swk_racd_12_ge64_dry85_doji30_r5p_crypto_short
    assert fn_ox("SBER", "SBER_TQBR", bars_wd) is None
    assert fn_ox("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn_ox("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
    assert fn_ox("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-120:]) == fn_ox("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd)


def test_iter135_detector_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _bf_racd_135,
        detect_swing_bf_racd_12_lem74_cc90_dry90_bear_eng_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    sig = "swing_bf_racd_12_lem74_cc90_dry90_bear_eng_short"
    fn = detect_swing_bf_racd_12_lem74_cc90_dry90_bear_eng_short
    assert fn in SWING_LAB_DETECTORS
    assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert _bf_racd_135([], 12) is None

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=104.0, volume=500.0)
    assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn("SBER", "SBER_TQBR", bars_wd[-120:]) == fn("SBER", "SBER_TQBR", bars_wd)


def test_iter136_detector_registered_guarded_and_parity() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _wker_tkrh_136,
        detect_swing_wker_tkrh_12_lem120_rc90_dry90_sweep10_grn_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    sig = "swing_wker_tkrh_12_lem120_rc90_dry90_sweep10_grn_long"
    fn = detect_swing_wker_tkrh_12_lem120_rc90_dry90_sweep10_grn_long
    assert fn in SWING_LAB_DETECTORS
    assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert _wker_tkrh_136([], 12) is None
    assert _wker_tkrh_136([DailyBar(ts=datetime(2026, 1, 1, tzinfo=UTC), open=1.0, high=2.0, low=0.5, close=1.5, volume=10.0)] * 11, 12) is None

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    wknd_bar = DailyBar(ts=datetime(2026, 8, 15, tzinfo=UTC), open=100.0, high=105.0, low=99.0, close=104.0, volume=500.0)
    assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn("SBER", "SBER_TQBR", bars_wd[-120:]) == fn("SBER", "SBER_TQBR", bars_wd)



def test_iter137_detector_registered_guarded_and_parity() -> None:
    import math
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _ocmd_tskh_137,
        detect_swing_ocmd_tskh_25_ge80_gc85_dry90_evstar_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    sig = "swing_ocmd_tskh_25_ge80_gc85_dry90_evstar_short"
    fn = detect_swing_ocmd_tskh_25_ge80_gc85_dry90_evstar_short
    assert fn in SWING_LAB_DETECTORS
    assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert _ocmd_tskh_137([], 25) is None
    dummy = DailyBar(
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        open=1.0,
        high=2.0,
        low=0.5,
        close=1.5,
        volume=10.0,
    )
    assert _ocmd_tskh_137([dummy] * 24, 25) is None

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.0 + i * 0.1 + (i % 5) * 0.8,
                    low=97.0 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    val = _ocmd_tskh_137(bars_wd, 25)
    assert val is not None
    assert math.isfinite(val)
    assert -8.0 <= val <= 8.0

    wknd_bar = DailyBar(
        ts=datetime(2026, 8, 15, tzinfo=UTC),
        open=100.0,
        high=105.0,
        low=99.0,
        close=104.0,
        volume=500.0,
    )
    assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn("SBER", "SBER_TQBR", bars_wd[-120:]) == fn("SBER", "SBER_TQBR", bars_wd)


def test_iter138_m3mh_qskh_qsks_detectors_and_guards() -> None:
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _abdr_m3mh_138,
        _clmd_qskh_138,
        _clmd_qsks_138,
        _rsdr_qsks_138,
        detect_swing_abdr_m3mh_20_lem380_dry85_maru_grn_long,
        detect_swing_clmd_qskh_20_lem50_cc90_dry85_brk5_grn_long,
        detect_swing_clmd_qsks_20_ge44_dry90_ib_red_crypto_short,
        detect_swing_rsdr_qsks_12_lem60_dry95_maru_grn_crypto_long,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    sigs = (
        "swing_abdr_m3mh_20_lem380_dry85_maru_grn_long",
        "swing_clmd_qskh_20_lem50_cc90_dry85_brk5_grn_long",
        "swing_rsdr_qsks_12_lem60_dry95_maru_grn_crypto_long",
        "swing_clmd_qsks_20_ge44_dry90_ib_red_crypto_short",
    )
    for sig in sigs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.5 + i * 0.1 + (i % 5) * 0.9,
                    low=96.5 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    for v in (
        _abdr_m3mh_138(bars_wd, 20),
        _clmd_qskh_138(bars_wd, 20),
        _rsdr_qsks_138(bars_wd, 12),
        _clmd_qsks_138(bars_wd, 20),
    ):
        assert v is not None
        assert math.isfinite(v)

    wknd_bar = DailyBar(
        ts=datetime(2026, 8, 15, tzinfo=UTC),
        open=100.0,
        high=105.0,
        low=99.0,
        close=104.0,
        volume=500.0,
    )
    for tq_fn in (
        detect_swing_abdr_m3mh_20_lem380_dry85_maru_grn_long,
        detect_swing_clmd_qskh_20_lem50_cc90_dry85_brk5_grn_long,
    ):
        assert tq_fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert tq_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert tq_fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
        assert tq_fn("SBER", "SBER_TQBR", bars_wd[-120:]) == tq_fn("SBER", "SBER_TQBR", bars_wd)

    for ox_fn in (
        detect_swing_rsdr_qsks_12_lem60_dry95_maru_grn_crypto_long,
        detect_swing_clmd_qsks_20_ge44_dry90_ib_red_crypto_short,
    ):
        assert ox_fn("SBER", "SBER_TQBR", bars_wd) is None
        assert ox_fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert ox_fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_wd) is None
        assert ox_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-120:]) == ox_fn(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd
        )


def test_iter139_qskh_wskh_idsk_detectors_and_guards() -> None:
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _bpr_idsk_139,
        _hlmx_wskh_139,
        _owsp_qskh_139,
        detect_swing_bpr_idsk_24_lem78_dry90_hammer_crypto_long,
        detect_swing_hlmx_wskh_20_lem69_gc85_dry90_mstar_long,
        detect_swing_owsp_qskh_20_ge60_bc90_dry80_nr7_grn_long,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    sigs = (
        "swing_owsp_qskh_20_ge60_bc90_dry80_nr7_grn_long",
        "swing_hlmx_wskh_20_lem69_gc85_dry90_mstar_long",
        "swing_bpr_idsk_24_lem78_dry90_hammer_crypto_long",
    )
    for sig in sigs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.5 + i * 0.1 + (i % 5) * 0.9,
                    low=96.5 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    for v in (
        _owsp_qskh_139(bars_wd, 20),
        _hlmx_wskh_139(bars_wd, 20),
        _bpr_idsk_139(bars_wd, 24),
    ):
        assert v is not None
        assert math.isfinite(v)

    wknd_bar = DailyBar(
        ts=datetime(2026, 8, 15, tzinfo=UTC),
        open=100.0,
        high=105.0,
        low=99.0,
        close=104.0,
        volume=500.0,
    )
    for tq_fn in (
        detect_swing_owsp_qskh_20_ge60_bc90_dry80_nr7_grn_long,
        detect_swing_hlmx_wskh_20_lem69_gc85_dry90_mstar_long,
    ):
        assert tq_fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert tq_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert tq_fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
        assert tq_fn("SBER", "SBER_TQBR", bars_wd[-120:]) == tq_fn("SBER", "SBER_TQBR", bars_wd)

    ox_fn = detect_swing_bpr_idsk_24_lem78_dry90_hammer_crypto_long
    assert ox_fn("SBER", "SBER_TQBR", bars_wd) is None
    assert ox_fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert ox_fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_wd) is None
    assert ox_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-120:]) == ox_fn(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd
    )


def test_iter140_mdah_detector_and_guards() -> None:
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _cs_mdah_140,
        detect_swing_cs_mdah_12_lem198_bc90_dry90_bull_eng_long,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    sig = "swing_cs_mdah_12_lem198_bc90_dry90_bull_eng_long"
    assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU

    bars_wd: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    i = 0
    while len(bars_wd) < 160:
        if cur.weekday() < 5:
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.1 + ((i % 7) - 3) * 0.6,
                    high=103.5 + i * 0.1 + (i % 5) * 0.9,
                    low=96.5 + i * 0.1 - (i % 4) * 0.7,
                    close=100.4 + i * 0.1 + (((i * 3) % 7) - 3) * 0.5,
                    volume=1000.0 + (i % 9) * 150.0,
                )
            )
            i += 1
        cur += timedelta(days=1)

    assert _cs_mdah_140(bars_wd[:13], 12) is None
    v = _cs_mdah_140(bars_wd, 12)
    assert v is None or math.isfinite(v)

    wknd_bar = DailyBar(
        ts=datetime(2026, 8, 15, tzinfo=UTC),
        open=100.0,
        high=105.0,
        low=99.0,
        close=104.0,
        volume=500.0,
    )
    fn = detect_swing_cs_mdah_12_lem198_bc90_dry90_bull_eng_long
    assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert fn("SBER", "SBER_TQBR", bars_wd + [wknd_bar]) is None
    assert fn("SBER", "SBER_TQBR", bars_wd[-120:]) == fn("SBER", "SBER_TQBR", bars_wd)


def test_iter141_lch4_sm1h_crypto_detectors_and_guards() -> None:
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _abdr_sm1h_141,
        _crypto_bbw_regime_141,
        _rsdr_lch4_141,
        detect_swing_abdr_sm1h_12_lem117_bbq45_dry90_bull_harami_crypto_long,
        detect_swing_rsdr_lch4_24_ge170_bbex_dry95_nr4_red_crypto_short,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    sigs = (
        "swing_rsdr_lch4_24_ge170_bbex_dry95_nr4_red_crypto_short",
        "swing_abdr_sm1h_12_lem117_bbq45_dry90_bull_harami_crypto_long",
    )
    for sig in sigs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    bars: list[DailyBar] = []
    cur = datetime(2026, 1, 1, tzinfo=UTC)
    for i in range(160):
        bars.append(
            DailyBar(
                ts=cur + timedelta(days=i),
                open=100.0 + i * 0.2 + ((i % 7) - 3) * 0.7,
                high=104.0 + i * 0.2 + (i % 5) * 1.1,
                low=96.0 + i * 0.2 - (i % 4) * 0.8,
                close=100.5 + i * 0.2 + (((i * 3) % 7) - 3) * 0.6,
                volume=1000.0 + (i % 9) * 120.0,
            )
        )

    assert _rsdr_lch4_141(bars[:23], 24) is None
    assert _abdr_sm1h_141(bars[:13], 12) is None
    assert _crypto_bbw_regime_141(bars[:34]) is None
    v1 = _rsdr_lch4_141(bars, 24)
    v2 = _abdr_sm1h_141(bars, 12)
    reg = _crypto_bbw_regime_141(bars)
    assert v1 is None or math.isfinite(v1)
    assert v2 is None or math.isfinite(v2)
    assert reg is not None and 0.0 <= reg[0] <= 1.0 and math.isfinite(reg[1])

    for fn in (
        detect_swing_rsdr_lch4_24_ge170_bbex_dry95_nr4_red_crypto_short,
        detect_swing_abdr_sm1h_12_lem117_bbq45_dry90_bull_harami_crypto_long,
    ):
        assert fn("SBER", "SBER_TQBR", bars) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars) is None
        assert fn("AAPLUSDPERPA", "AAPLUSDPERPA_SPBDMFUT", bars) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars[-120:]) == fn(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars
        )


def test_iter142_vq_regime_and_ktcv_detectors_and_guards() -> None:
    import math

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        _abdr_lch3_142,
        _brsk_iqah_142,
        _brsk_ktcv_142,
        _lmxb_ktcv_142,
        _rasy_qdma_142,
        _rsdr_wmad_142,
        _shrt_hbah_142,
        _vol_regime_142,
        detect_swing_abdr_lch3_15_lem0498_gkq45_piercing_long,
        detect_swing_brsk_iqah_25_ge1119_bb5fl_dry90_out_red_short,
        detect_swing_brsk_ktcv_16_ge0717_bbex_brk5_grn_crypto_long,
        detect_swing_lmxb_ktcv_24_lem0528_bbq45_nr4_red_crypto_short,
        detect_swing_rasy_qdma_15_lem1457_abw_hi_dry85_twzr_bot_long,
        detect_swing_rsdr_wmad_20_lem1237_bbex_dry90_twzr_top_short,
        detect_swing_shrt_hbah_25_ge1253_bb5ex_dry90_brk5_red_short,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    sigs = (
        "swing_shrt_hbah_25_ge1253_bb5ex_dry90_brk5_red_short",
        "swing_rsdr_wmad_20_lem1237_bbex_dry90_twzr_top_short",
        "swing_brsk_iqah_25_ge1119_bb5fl_dry90_out_red_short",
        "swing_abdr_lch3_15_lem0498_gkq45_piercing_long",
        "swing_rasy_qdma_15_lem1457_abw_hi_dry85_twzr_bot_long",
        "swing_brsk_ktcv_16_ge0717_bbex_brk5_grn_crypto_long",
        "swing_lmxb_ktcv_24_lem0528_bbq45_nr4_red_crypto_short",
    )
    for sig in sigs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    bars_wd: list[DailyBar] = []
    cur = datetime(2025, 11, 3, tzinfo=UTC)
    while len(bars_wd) < 200:
        if cur.weekday() < 5:
            i = len(bars_wd)
            bars_wd.append(
                DailyBar(
                    ts=cur,
                    open=100.0 + i * 0.2 + ((i % 7) - 3) * 0.7,
                    high=104.0 + i * 0.2 + (i % 5) * 1.1,
                    low=96.0 + i * 0.2 - (i % 4) * 0.8,
                    close=100.5 + i * 0.2 + (((i * 3) % 7) - 3) * 0.6,
                    volume=1000.0 + (i % 9) * 120.0,
                )
            )
        cur += timedelta(days=1)

    wknd_bar = DailyBar(
        ts=datetime(2026, 8, 8, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=103.0,
        close=104.0,
        volume=500.0,
    )

    assert _vol_regime_142(bars_wd[:34]) is None
    assert _shrt_hbah_142(bars_wd[:24], 25) is None
    assert _rsdr_wmad_142(bars_wd[:19], 20) is None
    assert _brsk_iqah_142(bars_wd[:24], 25) is None
    assert _abdr_lch3_142(bars_wd[:16], 15) is None
    assert _rasy_qdma_142(bars_wd[:14], 15) is None
    assert _brsk_ktcv_142(bars_wd[:15], 16) is None
    assert _lmxb_ktcv_142(bars_wd[:23], 24) is None

    reg = _vol_regime_142(bars_wd)
    assert reg is not None and 0.0 <= reg[0] <= 1.0 and 0.0 <= reg[1] <= 1.0 and 0.0 <= reg[3] <= 1.0
    for val in (
        _shrt_hbah_142(bars_wd, 25),
        _rsdr_wmad_142(bars_wd, 20),
        _brsk_iqah_142(bars_wd, 25),
        _abdr_lch3_142(bars_wd, 15),
        _rasy_qdma_142(bars_wd, 15),
        _brsk_ktcv_142(bars_wd, 16),
        _lmxb_ktcv_142(bars_wd, 24),
    ):
        assert val is None or math.isfinite(val)

    for fn in (
        detect_swing_shrt_hbah_25_ge1253_bb5ex_dry90_brk5_red_short,
        detect_swing_rsdr_wmad_20_lem1237_bbex_dry90_twzr_top_short,
        detect_swing_brsk_iqah_25_ge1119_bb5fl_dry90_out_red_short,
        detect_swing_rasy_qdma_15_lem1457_abw_hi_dry85_twzr_bot_long,
    ):
        assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, wknd_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[-120:]) == fn("SBER", "SBER_TQBR", bars_wd)

    gk_fn = detect_swing_abdr_lch3_15_lem0498_gkq45_piercing_long
    assert gk_fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert gk_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
    assert gk_fn("SBER", "SBER_TQBR", [*bars_wd, wknd_bar]) is None
    assert gk_fn("SBER", "SBER_TQBR", bars_wd[-170:]) == gk_fn("SBER", "SBER_TQBR", bars_wd)

    for fn in (
        detect_swing_brsk_ktcv_16_ge0717_bbex_brk5_grn_crypto_long,
        detect_swing_lmxb_ktcv_24_lem0528_bbq45_nr4_red_crypto_short,
    ):
        assert fn("SBER", "SBER_TQBR", bars_wd) is None
        assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert fn("AAPLUSDPERPA", "AAPLUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-120:]) == fn(
            "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd
        )


def test_iter143_vq13_and_smooth_detectors_guards_and_tail_parity() -> None:
    import math
    from datetime import UTC

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        _abdr_ktcv_143,
        _brsk_racd_143,
        _hlmx_md3s_143,
        _owsp_ktcv_143,
        _rasy_iqah_143,
        _rsdr_hbah_143,
        _rsdr_iqah_143,
        _rsdr_wmad_143,
        _swk_idsk_143,
        _vol_regime_143,
        _wsq_lch4_143,
        detect_swing_abdr_ktcv_10_lem0577_rsq55h_dry95_doji30_r5n_crypto_long,
        detect_swing_brsk_racd_20_lem0441_abw_lo_dry85_evstar_short,
        detect_swing_hlmx_md3s_15_lem1348_atgk_lo_dry90_ib_grn_long,
        detect_swing_hlmx_md3s_25_ge0811_bbex_dry90_out_grn_long,
        detect_swing_owsp_ktcv_25_lem0402_bbfl_sweep10_red_short,
        detect_swing_rasy_iqah_15_ge1087_bbwa_up_dry90_brk5_grn_long,
        detect_swing_rsdr_hbah_12_ge1475_gkbw_hi_dry85_maru_grn_long,
        detect_swing_rsdr_iqah_15_lem0966_atgk_lo_dry90_hang_man_short,
        detect_swing_rsdr_wmad_15_lem1445_atgk_lo_dry85_shoot_short,
        detect_swing_swk_idsk_15_ge1366_bbex_dry85_brk5_red_short,
        detect_swing_wsq_lch4_15_ge1540_atq60h_dry85_mstar_long,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82
    iter143_sigs = (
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
    )
    for sig in iter143_sigs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU

    start_d = datetime(2025, 1, 6, 10, 0, tzinfo=UTC)
    wd_dates: list[datetime] = []
    cur = start_d
    while len(wd_dates) < 190:
        if cur.weekday() < 5:
            wd_dates.append(cur)
        cur += timedelta(days=1)
    bars_wd = [
        DailyBar(
            wd_dates[i],
            100.0 + 0.1 * i + math.sin(i * 0.4),
            102.0 + 0.1 * i + math.sin(i * 0.4) + (i % 4) * 0.5,
            98.5 + 0.1 * i + math.sin(i * 0.4) - (i % 3) * 0.4,
            100.5 + 0.1 * i + math.cos(i * 0.3),
            1000.0 + (i % 7) * 80.0,
        )
        for i in range(190)
    ]
    wknd_bar = DailyBar(
        datetime(2025, 10, 4, 10, 0, tzinfo=UTC),
        105.0,
        106.0,
        103.0,
        104.0,
        500.0,
    )

    assert _vol_regime_143(bars_wd[:34]) is None
    assert _brsk_racd_143(bars_wd[:19], 20) is None
    assert _swk_idsk_143(bars_wd[:14], 15) is None
    assert _owsp_ktcv_143(bars_wd[:24], 25) is None
    assert _rsdr_iqah_143(bars_wd[:14], 15) is None
    assert _rsdr_wmad_143(bars_wd[:14], 15) is None
    assert _rasy_iqah_143(bars_wd[:14], 15) is None
    assert _hlmx_md3s_143(bars_wd[:14], 15) is None
    assert _wsq_lch4_143(bars_wd[:14], 15) is None
    assert _rsdr_hbah_143(bars_wd[:11], 12) is None
    assert _abdr_ktcv_143(bars_wd[:11], 10) is None

    reg = _vol_regime_143(bars_wd)
    assert reg is not None and 0.0 <= reg[0] <= 1.0 and reg[1] >= 0.0 and reg[3] >= 0.0
    for val in (
        _brsk_racd_143(bars_wd, 20),
        _swk_idsk_143(bars_wd, 15),
        _owsp_ktcv_143(bars_wd, 25),
        _rsdr_iqah_143(bars_wd, 15),
        _rsdr_wmad_143(bars_wd, 15),
        _rasy_iqah_143(bars_wd, 15),
        _hlmx_md3s_143(bars_wd, 15),
        _wsq_lch4_143(bars_wd, 15),
        _rsdr_hbah_143(bars_wd, 12),
        _abdr_ktcv_143(bars_wd, 10),
    ):
        assert val is None or math.isfinite(val)

    for fn in (
        detect_swing_brsk_racd_20_lem0441_abw_lo_dry85_evstar_short,
        detect_swing_swk_idsk_15_ge1366_bbex_dry85_brk5_red_short,
        detect_swing_owsp_ktcv_25_lem0402_bbfl_sweep10_red_short,
        detect_swing_rsdr_iqah_15_lem0966_atgk_lo_dry90_hang_man_short,
        detect_swing_rsdr_wmad_15_lem1445_atgk_lo_dry85_shoot_short,
        detect_swing_rasy_iqah_15_ge1087_bbwa_up_dry90_brk5_grn_long,
        detect_swing_hlmx_md3s_15_lem1348_atgk_lo_dry90_ib_grn_long,
        detect_swing_wsq_lch4_15_ge1540_atq60h_dry85_mstar_long,
        detect_swing_hlmx_md3s_25_ge0811_bbex_dry90_out_grn_long,
        detect_swing_rsdr_hbah_12_ge1475_gkbw_hi_dry85_maru_grn_long,
    ):
        assert fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, wknd_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[-170:]) == fn("SBER", "SBER_TQBR", bars_wd)

    okx_fn = detect_swing_abdr_ktcv_10_lem0577_rsq55h_dry95_doji30_r5n_crypto_long
    assert okx_fn("SBER", "SBER_TQBR", bars_wd) is None
    assert okx_fn("MXH7", "MXH7_SPBFUT", bars_wd) is None
    assert okx_fn("AAPLUSDPERPA", "AAPLUSDPERPA_SPBDMFUT", bars_wd) is None
    assert okx_fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[-170:]) == okx_fn(
        "BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd
    )


def test_iter144_rsgk_and_old178_detectors_and_guards() -> None:
    """Iter 144 registry, class/perp/weekend guards, and pure-stdlib sanity for 9 new detectors."""
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_abdr_ktcv_10_lem0577_rsq55h_dry95_doji30_r5n_crypto_long,
        detect_swing_brsk_m3mh_15_lem5672_atgk_lo_maru_red_short,
        detect_swing_cs_ktcv_25_ge0357_bbwa_up_dry85_bull_eng_long,
        detect_swing_lmxb_wskh_20_ge0783_rsgk_lo_brk5_grn_long,
        detect_swing_ocmd_tskh_20_ge0994_bb5ex_dry90_bull_harami_long,
        detect_swing_owsp_tskh_20_ge0870_pkgk_hi_dry85_hang_man_short,
        detect_swing_rasy_md3s_24_ge0887_rsgk_hi_dry95_nr4_grn_crypto_long,
        detect_swing_rsdr_md3s_20_ge1451_pkgk_hi_twzr_bot_long,
        detect_swing_swk_qsks_20_lem0476_rsgk_lo_dry85_nr7_grn_long,
        detect_swing_wker_lch4_24_lem0253_pkgk_lo_bull_eng_crypto_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82
    assert callable(detect_swing_abdr_ktcv_10_lem0577_rsq55h_dry95_doji30_r5n_crypto_long)

    pairs = [
        ("swing_lmxb_wskh_20_ge0783_rsgk_lo_brk5_grn_long", "TQBR", detect_swing_lmxb_wskh_20_ge0783_rsgk_lo_brk5_grn_long),
        ("swing_cs_ktcv_25_ge0357_bbwa_up_dry85_bull_eng_long", "TQBR", detect_swing_cs_ktcv_25_ge0357_bbwa_up_dry85_bull_eng_long),
        ("swing_swk_qsks_20_lem0476_rsgk_lo_dry85_nr7_grn_long", "TQBR", detect_swing_swk_qsks_20_lem0476_rsgk_lo_dry85_nr7_grn_long),
        ("swing_rsdr_md3s_20_ge1451_pkgk_hi_twzr_bot_long", "TQBR", detect_swing_rsdr_md3s_20_ge1451_pkgk_hi_twzr_bot_long),
        ("swing_ocmd_tskh_20_ge0994_bb5ex_dry90_bull_harami_long", "TQBR", detect_swing_ocmd_tskh_20_ge0994_bb5ex_dry90_bull_harami_long),
        ("swing_owsp_tskh_20_ge0870_pkgk_hi_dry85_hang_man_short", "TQBR", detect_swing_owsp_tskh_20_ge0870_pkgk_hi_dry85_hang_man_short),
        ("swing_brsk_m3mh_15_lem5672_atgk_lo_maru_red_short", "TQBR", detect_swing_brsk_m3mh_15_lem5672_atgk_lo_maru_red_short),
        ("swing_rasy_md3s_24_ge0887_rsgk_hi_dry95_nr4_grn_crypto_long", "SPBDMFUT", detect_swing_rasy_md3s_24_ge0887_rsgk_hi_dry95_nr4_grn_crypto_long),
        ("swing_wker_lch4_24_lem0253_pkgk_lo_bull_eng_crypto_long", "SPBDMFUT", detect_swing_wker_lch4_24_lem0253_pkgk_lo_bull_eng_crypto_long),
    ]

    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(60)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 7, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    for sig, cls, fn in pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        if cls == "TQBR":
            assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
            assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
            assert fn("SBER", "SBER_TQBR", bars_wd[:10]) is None
        else:
            assert fn("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
            assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
            assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:10]) is None


def test_iter145_yz_onsh_f141_detectors_and_guards() -> None:
    """Iter 145 registry, class/weekend guards, and pure-stdlib sanity for 7 new TQBR detectors."""
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_rsdr_iqah_20_lem1125_yzgk_lo_dry85_brk5_grn_long,
        detect_swing_rsdr_lch4_15_lem4427_onsh_hi_evstar_short,
        detect_swing_rsdr_qdma_12_lem1543_yzrs_hi_dry90_shoot_short,
        detect_swing_shrt_iqah_25_lem0994_yzrs_hi_dry85_bull_harami_long,
        detect_swing_swk_gadh_15_ge1273_yzrs_hi_dry90_nr4_grn_long,
        detect_swing_swk_hbah_20_ge1115_onsh_hi_dry90_out_grn_long,
        detect_swing_swk_sm3h_12_ge3119_yzrs_hi_dry85_bull_eng_long,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    pairs = [
        ("swing_swk_hbah_20_ge1115_onsh_hi_dry90_out_grn_long", detect_swing_swk_hbah_20_ge1115_onsh_hi_dry90_out_grn_long),
        ("swing_swk_gadh_15_ge1273_yzrs_hi_dry90_nr4_grn_long", detect_swing_swk_gadh_15_ge1273_yzrs_hi_dry90_nr4_grn_long),
        ("swing_shrt_iqah_25_lem0994_yzrs_hi_dry85_bull_harami_long", detect_swing_shrt_iqah_25_lem0994_yzrs_hi_dry85_bull_harami_long),
        ("swing_rsdr_iqah_20_lem1125_yzgk_lo_dry85_brk5_grn_long", detect_swing_rsdr_iqah_20_lem1125_yzgk_lo_dry85_brk5_grn_long),
        ("swing_swk_sm3h_12_ge3119_yzrs_hi_dry85_bull_eng_long", detect_swing_swk_sm3h_12_ge3119_yzrs_hi_dry85_bull_eng_long),
        ("swing_rsdr_lch4_15_lem4427_onsh_hi_evstar_short", detect_swing_rsdr_lch4_15_lem4427_onsh_hi_evstar_short),
        ("swing_rsdr_qdma_12_lem1543_yzrs_hi_dry90_shoot_short", detect_swing_rsdr_qdma_12_lem1543_yzrs_hi_dry90_shoot_short),
    ]

    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(60)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 7, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    for sig, fn in pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:10]) is None


def test_iter146_yz_old178_and_okx_rem73_detectors_registered_and_guarded() -> None:
    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    tqbr_pairs = [
        ("swing_bpr_qsks_25_ge0384_yzrs_lo_maru_grn_long", slp.detect_swing_bpr_qsks_25_ge0384_yzrs_lo_maru_grn_long),
        ("swing_abdr_ktcv_25_ge0289_yzgk_hi_brk5_grn_long", slp.detect_swing_abdr_ktcv_25_ge0289_yzgk_hi_brk5_grn_long),
        ("swing_cs_m3mh_25_ge4889_yzrs_hi_bull_harami_long", slp.detect_swing_cs_m3mh_25_ge4889_yzrs_hi_bull_harami_long),
        ("swing_bpr_qsks_15_ge0436_yzrs_lo_dry85_bull_eng_long", slp.detect_swing_bpr_qsks_15_ge0436_yzrs_lo_dry85_bull_eng_long),
        ("swing_clmd_lcv_12_ge0437_yzrs_lo_dry90_doji30_r5p_short", slp.detect_swing_clmd_lcv_12_ge0437_yzrs_lo_dry90_doji30_r5p_short),
        ("swing_shrt_ktcv_15_lem0647_onsh_hi_dry85_ib_red_short", slp.detect_swing_shrt_ktcv_15_lem0647_onsh_hi_dry85_ib_red_short),
        ("swing_bpr_qskh_20_ge0531_onsh_lo_dry85_twzr_top_short", slp.detect_swing_bpr_qskh_20_ge0531_onsh_lo_dry85_twzr_top_short),
    ]
    crypto_pairs = [
        ("swing_cs_idsk_10_lem2715_bbwa_dn_dry90_doji30_r5p_crypto_short", slp.detect_swing_cs_idsk_10_lem2715_bbwa_dn_dry90_doji30_r5p_crypto_short),
        ("swing_swk_blsr_12_lem0528_pkgk_hi_brk5_grn_crypto_long", slp.detect_swing_swk_blsr_12_lem0528_pkgk_hi_brk5_grn_crypto_long),
        ("swing_lmxb_idsk_20_lem1086_bbwa_up_maru_grn_crypto_long", slp.detect_swing_lmxb_idsk_20_lem1086_bbwa_up_maru_grn_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(60)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 7, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:10]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:10]) is None


def test_iter147_ocrs_ocyz_and_okx_ocrs_detectors_registered_and_guarded() -> None:
    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82

    tqbr_pairs = [
        ("swing_clmd_md3s_20_ge1550_ocyz_lo_dry85_brk5_grn_long", slp.detect_swing_clmd_md3s_20_ge1550_ocyz_lo_dry85_brk5_grn_long),
        ("swing_rasy_md3s_12_lem1200_ocyz_hi_dry90_lo5_fail_grn_long", slp.detect_swing_rasy_md3s_12_lem1200_ocyz_hi_dry90_lo5_fail_grn_long),
        ("swing_cs_md3s_25_ge1368_ocrs_lo_maru_grn_long", slp.detect_swing_cs_md3s_25_ge1368_ocrs_lo_maru_grn_long),
        ("swing_shrt_sm1h_25_lem0393_ocyz_hi_dry85_nr7_grn_long", slp.detect_swing_shrt_sm1h_25_lem0393_ocyz_hi_dry85_nr7_grn_long),
        ("swing_brsk_sm3h_15_lem2157_ocrs_lo_dry90_evstar_short", slp.detect_swing_brsk_sm3h_15_lem2157_ocrs_lo_dry90_evstar_short),
        ("swing_cs_md3s_25_ge1491_bbwa_dn_dry90_brk5_red_short", slp.detect_swing_cs_md3s_25_ge1491_bbwa_dn_dry90_brk5_red_short),
        ("swing_clmd_md3s_25_lem1211_ocyz_hi_dc_short", slp.detect_swing_clmd_md3s_25_lem1211_ocyz_hi_dc_short),
    ]
    crypto_pairs = [
        ("swing_lmxb_ktcv_16_lem0493_ocrs_okx_lo_brk5_grn_crypto_long", slp.detect_swing_lmxb_ktcv_16_lem0493_ocrs_okx_lo_brk5_grn_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(60)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 7, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:10]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:10]) is None


def test_iter148_detectors_guards() -> None:
    """Iter 148: 6 TQBR (old178 x ocrs/ocyz/onrs) + 2 OKX3 (old178 x bbw_s10) class/weekend/perp guards."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_swk_blsr_20_lem0726_ocrs_lo_dry85_bull_eng_long", slp.detect_swing_swk_blsr_20_lem0726_ocrs_lo_dry85_bull_eng_long),
        ("swing_brsk_lcv_20_ge0770_ocrs_hi_dry85_doji30_r5n_long", slp.detect_swing_brsk_lcv_20_ge0770_ocrs_hi_dry85_doji30_r5n_long),
        ("swing_brsk_tkrh_12_ge1065_onrs_hi_mstar_long", slp.detect_swing_brsk_tkrh_12_ge1065_onrs_hi_mstar_long),
        ("swing_cs_qskh_20_ge0906_ocyz_lo_brk5_grn_long", slp.detect_swing_cs_qskh_20_ge0906_ocyz_lo_brk5_grn_long),
        ("swing_ocmd_mdah_15_lem1471_ocrs_hi_dry90_dc_short", slp.detect_swing_ocmd_mdah_15_lem1471_ocrs_hi_dry90_dc_short),
        ("swing_cs_m3mh_12_ge5371_ocrs_hi_evstar_short", slp.detect_swing_cs_m3mh_12_ge5371_ocrs_hi_evstar_short),
    ]
    crypto_pairs = [
        ("swing_rsdr_wskh_12_lem0673_bbw_s10_okx_hi_dry90_nr4_grn_crypto_long", slp.detect_swing_rsdr_wskh_12_lem0673_bbw_s10_okx_hi_dry90_nr4_grn_crypto_long),
        ("swing_shdw_tskh_24_lem0606_bbw_s10_okx_lo_dry90_doji30_r5p_crypto_short", slp.detect_swing_shdw_tskh_24_lem0606_bbw_s10_okx_lo_dry90_doji30_r5p_crypto_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(60)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 7, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:10]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:10]) is None


def test_iter149_detectors_guards() -> None:
    """Iter 149: 9 TQBR (bbw_s10/bbw_curv10) + 4 OKX3 (bbw_curv10/chop14/chop14_d5) guards."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_abdr_lch4_15_ge0639_bbw_s10_lo_dry85_sweep10_grn_long", slp.detect_swing_abdr_lch4_15_ge0639_bbw_s10_lo_dry85_sweep10_grn_long),
        ("swing_rasy_tskh_12_lem1007_bbw_curv10_hi_bull_eng_long", slp.detect_swing_rasy_tskh_12_lem1007_bbw_curv10_hi_bull_eng_long),
        ("swing_swk_qsks_15_ge0398_bbw_curv10_hi_dry90_nr7_grn_long", slp.detect_swing_swk_qsks_15_ge0398_bbw_curv10_hi_dry90_nr7_grn_long),
        ("swing_lmxb_qskh_12_lem0730_bbw_s10_lo_dry90_lo5_fail_grn_long", slp.detect_swing_lmxb_qskh_12_lem0730_bbw_s10_lo_dry90_lo5_fail_grn_long),
        ("swing_rsdr_mdah_25_lem1021_bbw_curv10_lo_sweep10_red_short", slp.detect_swing_rsdr_mdah_25_lem1021_bbw_curv10_lo_sweep10_red_short),
        ("swing_swk_wmad_15_ge1665_bbw_s10_hi_dry85_bear_harami_short", slp.detect_swing_swk_wmad_15_ge1665_bbw_s10_hi_dry85_bear_harami_short),
        ("swing_shrt_qdma_12_ge1847_bbw_curv10_hi_dry85_bear_eng_short", slp.detect_swing_shrt_qdma_12_ge1847_bbw_curv10_hi_dry85_bear_eng_short),
        ("swing_shrt_qdma_12_ge1876_bbw_s10_hi_shoot_short", slp.detect_swing_shrt_qdma_12_ge1876_bbw_s10_hi_shoot_short),
        ("swing_brsk_blsr_20_lem0614_bbw_s10_hi_dry90_out_red_short", slp.detect_swing_brsk_blsr_20_lem0614_bbw_s10_hi_dry90_out_red_short),
    ]
    crypto_pairs = [
        ("swing_owsp_ktcv_12_lem0439_bbw_curv10_hi_doji30_r5n_crypto_long", slp.detect_swing_owsp_ktcv_12_lem0439_bbw_curv10_hi_doji30_r5n_crypto_long),
        ("swing_rasy_ktcv_16_ge0626_chop14d5_lo_dry90_nr4_grn_crypto_long", slp.detect_swing_rasy_ktcv_16_ge0626_chop14d5_lo_dry90_nr4_grn_crypto_long),
        ("swing_cs_ktcv_24_ge0431_chop14d5_hi_2grn_red_crypto_short", slp.detect_swing_cs_ktcv_24_ge0431_chop14d5_hi_2grn_red_crypto_short),
        ("swing_rasy_tkrh_24_ge1061_chop14_lo_brk5_grn_crypto_long", slp.detect_swing_rasy_tkrh_24_ge1061_chop14_lo_brk5_grn_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(60)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 7, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:10]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:10]) is None


def test_iter150_detectors_guards() -> None:
    """Iter 150: 7 TQBR (chop14/chop14_d5) + 4 OKX3 (er14/er14_d5) guards."""
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_rasy_lch4_15_lem1576_chop14d5_lo_dry90_doji30_r5n_long", slp.detect_swing_rasy_lch4_15_lem1576_chop14d5_lo_dry90_doji30_r5n_long),
        ("swing_owsp_tkrh_12_ge1282_chop14d5_lo_dry85_nr7_grn_long", slp.detect_swing_owsp_tkrh_12_ge1282_chop14d5_lo_dry85_nr7_grn_long),
        ("swing_wker_qskh_15_ge0609_chop14d5_lo_dry90_bull_eng_long", slp.detect_swing_wker_qskh_15_ge0609_chop14d5_lo_dry90_bull_eng_long),
        ("swing_swk_md3s_15_ge1525_chop14d5_lo_ib_grn_long", slp.detect_swing_swk_md3s_15_ge1525_chop14d5_lo_ib_grn_long),
        ("swing_shdw_hbah_20_ge1428_chop14d5_lo_brk5_grn_long", slp.detect_swing_shdw_hbah_20_ge1428_chop14d5_lo_brk5_grn_long),
        ("swing_brsk_m3mh_12_lem2276_chop14d5_hi_dry90_sweep10_grn_long", slp.detect_swing_brsk_m3mh_12_lem2276_chop14d5_hi_dry90_sweep10_grn_long),
        ("swing_swk_racd_15_ge0390_chop14_lo_dry90_brk5_red_short", slp.detect_swing_swk_racd_15_ge0390_chop14_lo_dry90_brk5_red_short),
    ]
    crypto_pairs = [
        ("swing_rsdr_ktcv_24_lem0062_er14_okx_lo_hang_man_crypto_short", slp.detect_swing_rsdr_ktcv_24_lem0062_er14_okx_lo_hang_man_crypto_short),
        ("swing_swk_wskh_12_lem0778_er14d5_okx_hi_doji30_r5p_crypto_short", slp.detect_swing_swk_wskh_12_lem0778_er14d5_okx_hi_doji30_r5p_crypto_short),
        ("swing_bpr_qskh_16_lem0450_er14_okx_hi_nr4_grn_crypto_long", slp.detect_swing_bpr_qskh_16_lem0450_er14_okx_hi_nr4_grn_crypto_long),
        ("swing_abdr_tkrh_24_ge1639_er14d5_okx_lo_dry85_nr4_red_crypto_short", slp.detect_swing_abdr_tkrh_24_ge1639_er14d5_okx_lo_dry85_nr4_red_crypto_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(65)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 14, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:15]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:15]) is None


def test_iter151_er14_bbw20_tqbr_and_chop21_okx_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_cs_qskh_12_lem0966_er14_d5_tq_lo_out_grn_long", slp.detect_swing_cs_qskh_12_lem0966_er14_d5_tq_lo_out_grn_long),
        ("swing_ocmd_m3mh_20_lem4068_er14_d5_tq_lo_dry90_ib_grn_long", slp.detect_swing_ocmd_m3mh_20_lem4068_er14_d5_tq_lo_dry90_ib_grn_long),
        ("swing_shdw_qsks_20_lem0481_bbw_s20_tq_hi_dry85_bull_harami_long", slp.detect_swing_shdw_qsks_20_lem0481_bbw_s20_tq_hi_dry85_bull_harami_long),
        ("swing_abdr_racd_15_ge0437_bbw_curv20_tq_hi_dry85_bull_eng_long", slp.detect_swing_abdr_racd_15_ge0437_bbw_curv20_tq_hi_dry85_bull_eng_long),
        ("swing_rasy_lch4_12_ge1372_bbw_curv20_tq_hi_dry85_hammer_long", slp.detect_swing_rasy_lch4_12_ge1372_bbw_curv20_tq_hi_dry85_hammer_long),
        ("swing_shdw_wmad_20_ge1249_er14_d5_tq_hi_dry90_doji30_r5n_long", slp.detect_swing_shdw_wmad_20_ge1249_er14_d5_tq_hi_dry90_doji30_r5n_long),
        ("swing_shrt_hfd4_25_ge2171_bbw_curv20_tq_hi_dry85_twzr_top_short", slp.detect_swing_shrt_hfd4_25_ge2171_bbw_curv20_tq_hi_dry85_twzr_top_short),
        ("swing_rasy_tskh_12_ge1160_bbw_curv20_tq_hi_dry90_maru_red_short", slp.detect_swing_rasy_tskh_12_ge1160_bbw_curv20_tq_hi_dry90_maru_red_short),
        ("swing_shdw_hfd4_20_le1827_bbw_curv20_tq_hi_dry90_bear_eng_short", slp.detect_swing_shdw_hfd4_20_le1827_bbw_curv20_tq_hi_dry90_bear_eng_short),
        ("swing_swk_wskh_15_lem0779_bbw_s20_tq_hi_dry90_brk5_red_short", slp.detect_swing_swk_wskh_15_lem0779_bbw_s20_tq_hi_dry90_brk5_red_short),
        ("swing_shrt_tkrh_12_ge0958_er14_d5_tq_lo_dry85_out_red_short", slp.detect_swing_shrt_tkrh_12_ge0958_er14_d5_tq_lo_dry85_out_red_short),
    ]
    crypto_pairs = [
        ("swing_bpr_idsk_24_ge0737_chop21_okx_lo_doji30_r5p_crypto_short", slp.detect_swing_bpr_idsk_24_ge0737_chop21_okx_lo_doji30_r5p_crypto_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(70)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 21, tzinfo=UTC),
        open=105.0,
        high=106.0,
        low=104.0,
        close=105.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter152_vq35_tqbr_and_vq40_okx_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_cs_mdah_15_lem1464_vr20_q5_tq_hi_dry85_hammer_long", slp.detect_swing_cs_mdah_15_lem1464_vr20_q5_tq_hi_dry85_hammer_long),
        ("swing_bpr_tkrh_20_ge08239_er21_tq_hi_maru_grn_long", slp.detect_swing_bpr_tkrh_20_ge08239_er21_tq_hi_maru_grn_long),
        ("swing_brsk_racd_12_ge05377_vr20_q5_tq_lo_brk5_grn_long", slp.detect_swing_brsk_racd_12_ge05377_vr20_q5_tq_lo_brk5_grn_long),
        ("swing_bf_lcv_12_le02724_vr20_q5_tq_lo_dry90_sweep10_red_short", slp.detect_swing_bf_lcv_12_le02724_vr20_q5_tq_lo_dry90_sweep10_red_short),
        ("swing_rasy_md3s_20_lem1117_vr20_q5_tq_hi_dry85_maru_red_short", slp.detect_swing_rasy_md3s_20_lem1117_vr20_q5_tq_hi_dry85_maru_red_short),
        ("swing_brsk_md3s_15_ge14832_chop21_tq_lo_dry90_evstar_short", slp.detect_swing_brsk_md3s_15_ge14832_chop21_tq_lo_dry90_evstar_short),
    ]
    crypto_pairs = [
        ("swing_swk_lch4_24_lem0160_aroon_osc25_okx_hi_dry90_doji30_r5n_crypto_long", slp.detect_swing_swk_lch4_24_lem0160_aroon_osc25_okx_hi_dry90_doji30_r5n_crypto_long),
        ("swing_swk_lcv_16_le06229_atr14_42_d5_okx_hi_brk5_grn_crypto_long", slp.detect_swing_swk_lcv_16_le06229_atr14_42_d5_okx_hi_brk5_grn_crypto_long),
        ("swing_shdw_lch4_10_ge46451_er21_d5_okx_lo_doji30_r5p_crypto_short", slp.detect_swing_shdw_lch4_10_ge46451_er21_d5_okx_lo_doji30_r5p_crypto_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter153_vq40_tqbr_and_vq45_okx_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_brsk_sm3h_12_ge34805_er21_d5_tq_lo_dry90_hammer_long", slp.detect_swing_brsk_sm3h_12_ge34805_er21_d5_tq_lo_dry90_hammer_long),
        ("swing_shrt_sm3h_25_ge22506_er21_d5_tq_lo_dry90_doji30_r5n_long", slp.detect_swing_shrt_sm3h_25_ge22506_er21_d5_tq_lo_dry90_doji30_r5n_long),
        ("swing_cs_md3s_15_lem14841_chop21_d5_tq_lo_none_mstar_long", slp.detect_swing_cs_md3s_15_lem14841_chop21_d5_tq_lo_none_mstar_long),
        ("swing_swk_m3mh_15_ge5491_chop14d5_hi_dry85_brk5_grn_long", slp.detect_swing_swk_m3mh_15_ge5491_chop14d5_hi_dry85_brk5_grn_long),
        ("swing_rasy_lch4_20_lem10299_er21_d5_tq_hi_dry90_ib_red_short", slp.detect_swing_rasy_lch4_20_lem10299_er21_d5_tq_hi_dry90_ib_red_short),
        ("swing_cs_m3mh_12_lem29025_atr14_42_d5_tq_hi_dry90_hi5_fail_short", slp.detect_swing_cs_m3mh_12_lem29025_atr14_42_d5_tq_hi_dry90_hi5_fail_short),
        ("swing_owsp_ktcv_20_lem05123_atr14_42_d5_tq_hi_dry90_twzr_top_short", slp.detect_swing_owsp_ktcv_20_lem05123_atr14_42_d5_tq_hi_dry90_twzr_top_short),
    ]
    crypto_pairs = [
        ("swing_swk_hbah_12_ge11946_vr20_q5_d5_okx_hi_none_brk5_red_crypto_short", slp.detect_swing_swk_hbah_12_ge11946_vr20_q5_d5_okx_hi_none_brk5_red_crypto_short),
        ("swing_bpr_qskh_24_lem04494_ret_ac1_20_okx_lo_none_doji30_r5n_crypto_long", slp.detect_swing_bpr_qskh_24_lem04494_ret_ac1_20_okx_lo_none_doji30_r5n_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter154_vq45_tqbr_and_vq50_okx_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_rasy_racd_12_lem052121_rv10_30_tq_hi_dry90_shoot_short", slp.detect_swing_rasy_racd_12_lem052121_rv10_30_tq_hi_dry90_shoot_short),
        ("swing_abdr_lch3_15_lem055803_rv10_30_tq_hi_dry90_bull_harami_long", slp.detect_swing_abdr_lch3_15_lem055803_rv10_30_tq_hi_dry90_bull_harami_long),
        ("swing_rsdr_sm3h_25_lem241123_rv10_30_tq_hi_dry90_maru_grn_long", slp.detect_swing_rsdr_sm3h_25_lem241123_rv10_30_tq_hi_dry90_maru_grn_long),
        ("swing_swk_qskh_15_ge058285_vr20_q5_d5_tq_hi_dry85_mstar_long", slp.detect_swing_swk_qskh_15_ge058285_vr20_q5_d5_tq_hi_dry85_mstar_long),
    ]
    crypto_pairs = [
        ("swing_brsk_lch4_20_ge076142_skew_r20_okx_lo_none_nr4_grn_crypto_long", slp.detect_swing_brsk_lch4_20_ge076142_skew_r20_okx_lo_none_nr4_grn_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter155_vq50_tqbr_and_vq55_okx_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_abdr_lch4_25_lem989711_kurt_r20_tq_lo_none_piercing_long", slp.detect_swing_abdr_lch4_25_lem989711_kurt_r20_tq_lo_none_piercing_long),
        ("swing_abdr_sm1h_12_lem193033_aroon_osc25_d5_tq_lo_none_brk5_grn_long", slp.detect_swing_abdr_sm1h_12_lem193033_aroon_osc25_d5_tq_lo_none_brk5_grn_long),
        ("swing_rsdr_tskh_20_ge105157_kurt_r20_tq_lo_none_out_grn_long", slp.detect_swing_rsdr_tskh_20_ge105157_kurt_r20_tq_lo_none_out_grn_long),
        ("swing_clmd_lch4_12_ge162465_ulcer14_tq_lo_dry85_lo5_fail_grn_long", slp.detect_swing_clmd_lch4_12_ge162465_ulcer14_tq_lo_dry85_lo5_fail_grn_long),
        ("swing_clmd_tkrh_20_ge052105_ulcer14_tq_lo_none_sweep10_grn_long", slp.detect_swing_clmd_tkrh_20_ge052105_ulcer14_tq_lo_none_sweep10_grn_long),
    ]
    crypto_pairs = [
        ("swing_abdr_hfd4_24_le191588_skew_r20_d5_okx_lo_none_bear_eng_crypto_short", slp.detect_swing_abdr_hfd4_24_le191588_skew_r20_d5_okx_lo_none_bear_eng_crypto_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter156_vq55_tqbr_and_vq60_okx_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_cs_mdah_12_ge133886_ret_ac2_20_tq_lo_dry90_brk5_red_short", slp.detect_swing_cs_mdah_12_ge133886_ret_ac2_20_tq_lo_dry90_brk5_red_short),
        ("swing_abdr_qsks_15_lem094564_ret_ac2_20_tq_lo_dry85_bull_harami_long", slp.detect_swing_abdr_qsks_15_lem094564_ret_ac2_20_tq_lo_dry85_bull_harami_long),
        ("swing_brsk_mdah_20_ge120886_ret_ac2_20_tq_hi_dry90_ib_grn_long", slp.detect_swing_brsk_mdah_20_ge120886_ret_ac2_20_tq_hi_dry90_ib_grn_long),
        ("swing_brsk_idsk_20_lem088498_amihud_ratio_7_28_tq_lo_none_evstar_short", slp.detect_swing_brsk_idsk_20_lem088498_amihud_ratio_7_28_tq_lo_none_evstar_short),
        ("swing_lmxb_idsk_20_lem106479_close_loc_mean14_tq_lo_dry90_hang_man_short", slp.detect_swing_lmxb_idsk_20_lem106479_close_loc_mean14_tq_lo_dry90_hang_man_short),
        ("swing_brsk_tkrh_15_ge125783_ret_ac2_20_tq_hi_dry90_doji30_r5n_long", slp.detect_swing_brsk_tkrh_15_ge125783_ret_ac2_20_tq_hi_dry90_doji30_r5n_long),
    ]
    crypto_pairs = [
        ("swing_brsk_lch4_16_lem047559_range_z20_d5_hi_none_hammer_crypto_long", slp.detect_swing_brsk_lch4_16_lem047559_range_z20_d5_hi_none_hammer_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in crypto_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDA", "NVDA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter157_vq60_tqbr_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tqbr_pairs = [
        ("swing_rasy_lch4_15_ge154277_range_z20_d5_tq_hi_none_mstar_long", slp.detect_swing_rasy_lch4_15_ge154277_range_z20_d5_tq_hi_none_mstar_long),
        ("swing_rsdr_m3mh_25_lem456478_range_z20_d5_tq_hi_dry85_doji30_r5n_long", slp.detect_swing_rsdr_m3mh_25_lem456478_range_z20_d5_tq_hi_dry85_doji30_r5n_long),
        ("swing_abdr_trmh_25_lem058670_range_z20_d5_tq_lo_dry90_brk5_grn_long", slp.detect_swing_abdr_trmh_25_lem058670_range_z20_d5_tq_lo_dry90_brk5_grn_long),
        ("swing_owsp_idsk_25_ge067820_range_z20_d5_tq_hi_dry90_ib_red_short", slp.detect_swing_owsp_idsk_25_ge067820_range_z20_d5_tq_hi_dry90_ib_red_short),
        ("swing_clmd_lch4_20_ge077926_down_vol_share_20_tq_lo_dry85_brk5_red_short", slp.detect_swing_clmd_lch4_20_ge077926_down_vol_share_20_tq_lo_dry85_brk5_red_short),
        ("swing_shdw_wskh_20_ge077839_skew_r10_tq_lo_dry90_maru_red_short", slp.detect_swing_shdw_wskh_20_ge077839_skew_r10_tq_lo_dry90_maru_red_short),
        ("swing_clmd_lcv_25_ge039628_range_z20_d5_tq_hi_dry85_2grn_red_short", slp.detect_swing_clmd_lcv_25_ge039628_range_z20_d5_tq_hi_dry85_2grn_red_short),
        ("swing_shrt_m3mh_20_ge372465_ret_ac3_20_tq_hi_none_bear_harami_short", slp.detect_swing_shrt_m3mh_20_ge372465_ret_ac3_20_tq_hi_none_bear_harami_short),
        ("swing_rasy_lcv_12_ge075182_range_z20_d5_tq_hi_dry90_hang_man_short", slp.detect_swing_rasy_lcv_12_ge075182_range_z20_d5_tq_hi_dry90_hang_man_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None


def test_iter158_vq65_tqbr_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import SWING_LAB_SHADOW_SIGNAL_TYPES
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SWING_SIGNAL_LABELS_RU, SWING_SIGNAL_TYPES

    tqbr_pairs = [
        ("swing_hlmx_m3mh_20_ge414049_range_rel20_tq_hi_none_ib_grn_long", slp.detect_swing_hlmx_m3mh_20_ge414049_range_rel20_tq_hi_none_ib_grn_long),
        ("swing_lmxb_lch4_25_ge040716_range_rel20_tq_hi_none_nr4_grn_long", slp.detect_swing_lmxb_lch4_25_ge040716_range_rel20_tq_hi_none_nr4_grn_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None


def test_iter159_vq70_tqbr_and_vq75_okx3_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import SWING_LAB_SHADOW_SIGNAL_TYPES
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SWING_SIGNAL_LABELS_RU, SWING_SIGNAL_TYPES

    tqbr_pairs = [
        ("swing_lmxb_iqah_15_ge128025_abs_ret_z20_d5_tq_hi_dry85_ib_grn_long", slp.detect_swing_lmxb_iqah_15_ge128025_abs_ret_z20_d5_tq_hi_dry85_ib_grn_long),
        ("swing_ocmd_tkrh_12_lem093515_abs_ret_z20_d5_tq_hi_dry85_nr4_grn_long", slp.detect_swing_ocmd_tkrh_12_lem093515_abs_ret_z20_d5_tq_hi_dry85_nr4_grn_long),
        ("swing_swk_sm1h_25_ge031356_abs_ret_z20_d5_tq_hi_none_nr7_grn_long", slp.detect_swing_swk_sm1h_25_ge031356_abs_ret_z20_d5_tq_hi_none_nr7_grn_long),
        ("swing_rasy_md3s_15_lem085803_abs_ret_z20_d5_tq_hi_dry85_bull_harami_long", slp.detect_swing_rasy_md3s_15_lem085803_abs_ret_z20_d5_tq_hi_dry85_bull_harami_long),
        ("swing_ocmd_m3mh_15_lem560266_abs_ret_z20_d5_tq_lo_dry85_brk5_red_short", slp.detect_swing_ocmd_m3mh_15_lem560266_abs_ret_z20_d5_tq_lo_dry85_brk5_red_short),
        ("swing_cs_qsks_20_ge054730_abs_ret_z20_d5_tq_hi_none_doji30_r5p_short", slp.detect_swing_cs_qsks_20_ge054730_abs_ret_z20_d5_tq_hi_none_doji30_r5p_short),
        ("swing_bpos_lcv_15_le066395_abs_ret_z20_d5_tq_hi_none_hang_man_short", slp.detect_swing_bpos_lcv_15_le066395_abs_ret_z20_d5_tq_hi_none_hang_man_short),
        ("swing_brsk_trmh_15_lem052199_abs_ret_z20_d5_tq_hi_none_dc_short", slp.detect_swing_brsk_trmh_15_lem052199_abs_ret_z20_d5_tq_hi_none_dc_short),
    ]
    okx_pairs = [
        ("swing_rsdr_md3s_16_lem102325_clv_autocorr1_20_okx_hi_dry90_doji30_r5n_crypto_long", slp.detect_swing_rsdr_md3s_16_lem102325_clv_autocorr1_20_okx_hi_dry90_doji30_r5n_crypto_long),
        ("swing_shdw_qsks_12_lem039244_vol_range_corr_20_okx_hi_none_ib_grn_crypto_long", slp.detect_swing_shdw_qsks_12_lem039244_vol_range_corr_20_okx_hi_none_ib_grn_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in okx_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter160_vq75_tqbr_and_vq80_okx3_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import SWING_LAB_SHADOW_SIGNAL_TYPES
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SWING_SIGNAL_LABELS_RU, SWING_SIGNAL_TYPES

    tqbr_pairs = [
        ("swing_swk_iqah_25_lem088371_range_rel20_tq_hi_none_ib_grn_long", slp.detect_swing_swk_iqah_25_lem088371_range_rel20_tq_hi_none_ib_grn_long),
        ("swing_shrt_ktcv_12_ge090949_wick_asymmetry_mean_14_tq_hi_none_shoot_short", slp.detect_swing_shrt_ktcv_12_ge090949_wick_asymmetry_mean_14_tq_hi_none_shoot_short),
    ]
    okx_pairs = [
        ("swing_lmxb_idsk_24_lem043036_vol_z20_d5_okx_hi_none_lo5_fail_grn_crypto_long", slp.detect_swing_lmxb_idsk_24_lem043036_vol_z20_d5_okx_hi_none_lo5_fail_grn_crypto_long),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in okx_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter161_vq80_tqbr_and_vq85_okx3_guards() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators import swing_lab_patterns as slp
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import SWING_LAB_SHADOW_SIGNAL_TYPES
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SWING_SIGNAL_LABELS_RU, SWING_SIGNAL_TYPES

    tqbr_pairs = [
        ("swing_rsdr_blsr_25_gem000037_up_bar_share_d5_20_tq_ge2_dry85_doji30_r5n_long", slp.detect_swing_rsdr_blsr_25_gem000037_up_bar_share_d5_20_tq_ge2_dry85_doji30_r5n_long),
        ("swing_clmd_lcv_20_le026436_vol_z20_d5_tq_hi_dry90_bull_harami_long", slp.detect_swing_clmd_lcv_20_le026436_vol_z20_d5_tq_hi_dry90_bull_harami_long),
        ("swing_brsk_hfd4_25_le193451_vol_z20_d5_tq_hi_dry90_maru_grn_long", slp.detect_swing_brsk_hfd4_25_le193451_vol_z20_d5_tq_hi_dry90_maru_grn_long),
        ("swing_shdw_lchd_15_lem044259_vol_z20_d5_tq_hi_dry90_ib_grn_long", slp.detect_swing_shdw_lchd_15_lem044259_vol_z20_d5_tq_hi_dry90_ib_grn_long),
        ("swing_clmd_lcv_20_le024920_vol_z20_d5_tq_hi_dry90_nr4_grn_long", slp.detect_swing_clmd_lcv_20_le024920_vol_z20_d5_tq_hi_dry90_nr4_grn_long),
        ("swing_shrt_tkrh_20_lem080628_vol_z20_d5_tq_hi_dry90_hang_man_short", slp.detect_swing_shrt_tkrh_20_lem080628_vol_z20_d5_tq_hi_dry90_hang_man_short),
        ("swing_shrt_lchd_12_lem039323_vol_z20_d5_tq_hi_dry85_brk5_red_short", slp.detect_swing_shrt_lchd_12_lem039323_vol_z20_d5_tq_hi_dry85_brk5_red_short),
        ("swing_brsk_tskh_12_ge092078_vol_z20_d5_tq_hi_dry90_nr4_red_short", slp.detect_swing_brsk_tskh_12_ge092078_vol_z20_d5_tq_hi_dry90_nr4_red_short),
    ]
    okx_pairs = [
        ("swing_cs_qsks_12_lem028350_hl_midpoint_z20_d5_okx_hi_dry90_nr4_grn_crypto_long", slp.detect_swing_cs_qsks_12_lem028350_hl_midpoint_z20_d5_okx_hi_dry90_nr4_grn_crypto_long),
        ("swing_bpos_wskh_12_lem079968_hl_midpoint_z20_d5_okx_lo_none_ib_red_crypto_short", slp.detect_swing_bpos_wskh_12_lem079968_hl_midpoint_z20_d5_okx_lo_none_ib_red_crypto_short),
    ]
    start = datetime(2026, 1, 5, tzinfo=UTC)
    bars_wd = [
        DailyBar(
            ts=start + timedelta(days=i),
            open=100.0 + i * 0.1,
            high=101.5 + i * 0.1,
            low=99.0 + i * 0.1,
            close=100.5 + i * 0.1,
            volume=1000.0,
        )
        for i in range(80)
        if (start + timedelta(days=i)).weekday() < 5
    ]
    sat_bar = DailyBar(
        ts=datetime(2026, 3, 28, tzinfo=UTC),
        open=106.0,
        high=107.0,
        low=105.0,
        close=106.8,
        volume=200.0,
    )
    assert len(slp.SWING_LAB_DETECTORS) == 709
    assert len(slp.SWING_LAB_POSITIONING_DETECTORS) == 82
    for sig, fn in tqbr_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None
    for sig, fn in okx_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_TQBR", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBFUT", bars_wd) is None
        assert fn("NVDAPERPA", "NVDAPERPA_SPBDMFUT", bars_wd) is None
        assert fn("AAPLPERPA", "AAPLPERPA_SPBDMFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd[:20]) is None


def test_iter162_vq90_and_vq85_tqbr_guards() -> None:
    from datetime import datetime, timedelta, timezone

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_brsk_gadh_25_ge051881_clv_z20_d5_tq_lo_none_brk5_grn_long,
        detect_swing_clmd_tkrh_12_lem094492_hl_midpoint_z20_d5_tq_lo_none_doji30_r5p_short,
        detect_swing_lmxb_lch4_25_lem059846_hl_midpoint_z20_d5_tq_lo_none_dc_short,
        detect_swing_rsdr_sm1h_12_lem036561_clv_z20_d5_tq_hi_none_bear_eng_short,
        detect_swing_shdw_blsr_12_ge024283_ret_q80_q20_skew_20_tq_hi_none_evstar_short,
        detect_swing_shdw_wmad_25_lem110278_up_bar_share_d5_20_ex_tq_hi_dry90_doji30_r5n_long,
        detect_swing_swk_md3s_12_lem120320_clv_z20_d5_tq_hi_none_brk5_red_short,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    bars_wd: list[DailyBar] = []
    dt = datetime(2026, 1, 5, 10, 0, tzinfo=timezone.utc)
    while len(bars_wd) < 60:
        if dt.weekday() < 5:
            p = 100.0 + len(bars_wd) * 0.25
            bars_wd.append(
                DailyBar(ts=dt, open=p, high=p + 1.5, low=p - 1.2, close=p + 0.3, volume=1000.0)
            )
        dt += timedelta(days=1)
    sat_bar = DailyBar(
        ts=datetime(2026, 4, 4, 10, 0, tzinfo=timezone.utc),
        open=115.0,
        high=116.5,
        low=114.0,
        close=115.2,
        volume=500.0,
    )
    tq_pairs = [
        ("swing_brsk_gadh_25_ge051881_clv_z20_d5_tq_lo_none_brk5_grn_long", detect_swing_brsk_gadh_25_ge051881_clv_z20_d5_tq_lo_none_brk5_grn_long),
        ("swing_shdw_wmad_25_lem110278_up_bar_share_d5_20_ex_tq_hi_dry90_doji30_r5n_long", detect_swing_shdw_wmad_25_lem110278_up_bar_share_d5_20_ex_tq_hi_dry90_doji30_r5n_long),
        ("swing_swk_md3s_12_lem120320_clv_z20_d5_tq_hi_none_brk5_red_short", detect_swing_swk_md3s_12_lem120320_clv_z20_d5_tq_hi_none_brk5_red_short),
        ("swing_rsdr_sm1h_12_lem036561_clv_z20_d5_tq_hi_none_bear_eng_short", detect_swing_rsdr_sm1h_12_lem036561_clv_z20_d5_tq_hi_none_bear_eng_short),
        ("swing_clmd_tkrh_12_lem094492_hl_midpoint_z20_d5_tq_lo_none_doji30_r5p_short", detect_swing_clmd_tkrh_12_lem094492_hl_midpoint_z20_d5_tq_lo_none_doji30_r5p_short),
        ("swing_lmxb_lch4_25_lem059846_hl_midpoint_z20_d5_tq_lo_none_dc_short", detect_swing_lmxb_lch4_25_lem059846_hl_midpoint_z20_d5_tq_lo_none_dc_short),
        ("swing_shdw_blsr_12_ge024283_ret_q80_q20_skew_20_tq_hi_none_evstar_short", detect_swing_shdw_blsr_12_ge024283_ret_q80_q20_skew_20_tq_hi_none_evstar_short),
    ]
    for sig, fn in tq_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None


def test_iter163_vq90_old178_and_vq95_tqbr_guards() -> None:
    from datetime import datetime, timedelta, timezone

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_cs_mdah_25_lem097203_clv_z20_d5_tq_hi_none_brk5_red_short,
        detect_swing_hlmx_ktcv_20_lem066532_clv_z20_d5_tq_hi_none_bear_harami_short,
        detect_swing_hlmx_qsks_15_lem037300_clv_z20_d5_tq_lo_none_brk5_grn_long,
        detect_swing_rasy_lcv_25_ge073933_park_cc_ratio_d5_20_tq_hi_dry85_ib_red_short,
        detect_swing_rasy_qsks_15_ge042540_clv_z20_d5_tq_hi_none_bear_eng_short,
        detect_swing_rsdr_lch4_15_lem481964_body_share_std_14_tq_lo_dry90_maru_grn_long,
        detect_swing_rsdr_qsks_25_ge025526_clv_z20_d5_tq_hi_none_shoot_short,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82

    bars_wd: list[DailyBar] = []
    dt = datetime(2026, 1, 5, 10, 0, tzinfo=timezone.utc)
    while len(bars_wd) < 60:
        if dt.weekday() < 5:
            p = 100.0 + len(bars_wd) * 0.25
            bars_wd.append(
                DailyBar(ts=dt, open=p, high=p + 1.5, low=p - 1.2, close=p + 0.3, volume=1000.0)
            )
        dt += timedelta(days=1)
    sat_bar = DailyBar(
        ts=datetime(2026, 4, 4, 10, 0, tzinfo=timezone.utc),
        open=115.0,
        high=116.5,
        low=114.0,
        close=115.2,
        volume=500.0,
    )
    tq_pairs = [
        ("swing_hlmx_qsks_15_lem037300_clv_z20_d5_tq_lo_none_brk5_grn_long", detect_swing_hlmx_qsks_15_lem037300_clv_z20_d5_tq_lo_none_brk5_grn_long),
        ("swing_rsdr_lch4_15_lem481964_body_share_std_14_tq_lo_dry90_maru_grn_long", detect_swing_rsdr_lch4_15_lem481964_body_share_std_14_tq_lo_dry90_maru_grn_long),
        ("swing_cs_mdah_25_lem097203_clv_z20_d5_tq_hi_none_brk5_red_short", detect_swing_cs_mdah_25_lem097203_clv_z20_d5_tq_hi_none_brk5_red_short),
        ("swing_rsdr_qsks_25_ge025526_clv_z20_d5_tq_hi_none_shoot_short", detect_swing_rsdr_qsks_25_ge025526_clv_z20_d5_tq_hi_none_shoot_short),
        ("swing_rasy_qsks_15_ge042540_clv_z20_d5_tq_hi_none_bear_eng_short", detect_swing_rasy_qsks_15_ge042540_clv_z20_d5_tq_hi_none_bear_eng_short),
        ("swing_hlmx_ktcv_20_lem066532_clv_z20_d5_tq_hi_none_bear_harami_short", detect_swing_hlmx_ktcv_20_lem066532_clv_z20_d5_tq_hi_none_bear_harami_short),
        ("swing_rasy_lcv_25_ge073933_park_cc_ratio_d5_20_tq_hi_dry85_ib_red_short", detect_swing_rasy_lcv_25_ge073933_park_cc_ratio_d5_20_tq_hi_dry85_ib_red_short),
    ]
    for sig, fn in tq_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None


def test_iter164_z5_vq95_wl_tqbr_detectors() -> None:
    from datetime import datetime, timedelta, timezone

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_bf_lcv_12_le020559_body_share_std_14_tq_lo_dry90_bear_eng_short,
        detect_swing_brsk_mdah_25_ge103362_cs_spread_z20_d5_tq_hi_none_brk5_grn_long,
        detect_swing_brsk_qsks_25_lem031380_agap_z20_d5_tq_hi_dry85_out_grn_long,
        detect_swing_cs_mdah_12_ge115185_park_cc_ratio_d5_20_tq_hi_dry90_hi5_fail_short,
        detect_swing_rasy_md3s_15_ge163813_gap_z20_d5_tq_hi_none_bear_harami_short,
        detect_swing_rasy_tkrh_20_ge122304_clv_z20_d5_tq_hi_none_brk5_red_short,
        detect_swing_rsdr_ktcv_12_lem074162_cs_spread_z20_d5_tq_lo_dry90_ib_grn_long,
        detect_swing_shrt_hfd4_12_le180178_hl_midpoint_z20_d5_tq_hi_none_doji30_r5n_long,
        detect_swing_shrt_qsks_25_ge022975_cs_spread_z20_d5_tq_lo_dry90_mstar_long,
        detect_swing_wker_ktcv_25_lem053463_agap_z20_d5_tq_hi_none_evstar_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    bars_wd: list[DailyBar] = []
    dt = datetime(2026, 1, 5, 10, 0, tzinfo=timezone.utc)
    while len(bars_wd) < 60:
        if dt.weekday() < 5:
            p = 100.0 + len(bars_wd) * 0.25
            bars_wd.append(
                DailyBar(ts=dt, open=p, high=p + 1.5, low=p - 1.2, close=p + 0.3, volume=1000.0)
            )
        dt += timedelta(days=1)
    sat_bar = DailyBar(
        ts=datetime(2026, 4, 4, 10, 0, tzinfo=timezone.utc),
        open=115.0,
        high=116.5,
        low=114.0,
        close=115.2,
        volume=500.0,
    )
    tq_pairs = [
        ("swing_brsk_mdah_25_ge103362_cs_spread_z20_d5_tq_hi_none_brk5_grn_long", detect_swing_brsk_mdah_25_ge103362_cs_spread_z20_d5_tq_hi_none_brk5_grn_long),
        ("swing_rsdr_ktcv_12_lem074162_cs_spread_z20_d5_tq_lo_dry90_ib_grn_long", detect_swing_rsdr_ktcv_12_lem074162_cs_spread_z20_d5_tq_lo_dry90_ib_grn_long),
        ("swing_brsk_qsks_25_lem031380_agap_z20_d5_tq_hi_dry85_out_grn_long", detect_swing_brsk_qsks_25_lem031380_agap_z20_d5_tq_hi_dry85_out_grn_long),
        ("swing_shrt_qsks_25_ge022975_cs_spread_z20_d5_tq_lo_dry90_mstar_long", detect_swing_shrt_qsks_25_ge022975_cs_spread_z20_d5_tq_lo_dry90_mstar_long),
        ("swing_shrt_hfd4_12_le180178_hl_midpoint_z20_d5_tq_hi_none_doji30_r5n_long", detect_swing_shrt_hfd4_12_le180178_hl_midpoint_z20_d5_tq_hi_none_doji30_r5n_long),
        ("swing_rasy_tkrh_20_ge122304_clv_z20_d5_tq_hi_none_brk5_red_short", detect_swing_rasy_tkrh_20_ge122304_clv_z20_d5_tq_hi_none_brk5_red_short),
        ("swing_cs_mdah_12_ge115185_park_cc_ratio_d5_20_tq_hi_dry90_hi5_fail_short", detect_swing_cs_mdah_12_ge115185_park_cc_ratio_d5_20_tq_hi_dry90_hi5_fail_short),
        ("swing_bf_lcv_12_le020559_body_share_std_14_tq_lo_dry90_bear_eng_short", detect_swing_bf_lcv_12_le020559_body_share_std_14_tq_lo_dry90_bear_eng_short),
        ("swing_rasy_md3s_15_ge163813_gap_z20_d5_tq_hi_none_bear_harami_short", detect_swing_rasy_md3s_15_ge163813_gap_z20_d5_tq_hi_none_bear_harami_short),
        ("swing_wker_ktcv_25_lem053463_agap_z20_d5_tq_hi_none_evstar_short", detect_swing_wker_ktcv_25_lem053463_agap_z20_d5_tq_hi_none_evstar_short),
    ]
    for sig, fn in tq_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:20]) is None


def test_iter165_z6_tqbr_detectors() -> None:
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        SWING_LAB_DETECTORS,
        SWING_LAB_POSITIONING_DETECTORS,
        SWING_LAB_SHADOW_SIGNAL_TYPES,
        detect_swing_clmd_hfd4_15_ge222180_signed_vol_z20_d10_tq_hi_none_2grn_red_short,
        detect_swing_clmd_m3mh_15_lem513226_signed_vol_z20_d10_tq_lo_none_2red_grn_long,
        detect_swing_clmd_qskh_12_lem076625_signed_vol_z20_d10_tq_hi_none_hi5_fail_short,
        detect_swing_cs_idsk_12_ge151947_signed_vol_z20_d10_tq_lo_dry90_nr4_grn_long,
        detect_swing_cs_idsk_20_ge139756_gap_z20_d10_tq_lo_dry90_brk5_grn_long,
        detect_swing_lmxb_ktcv_12_lem045926_signed_vol_z20_d10_tq_hi_dry90_ib_red_short,
        detect_swing_ocmd_hfd4_12_ge224653_amihud_z20_d10_tq_hi_dry85_doji30_r5n_long,
        detect_swing_shrt_hfd4_12_ge224066_gap_z20_d10_tq_hi_none_bull_eng_long,
        detect_swing_shrt_wskh_15_ge054403_amihud_z20_d10_tq_lo_dry90_maru_red_short,
        detect_swing_swk_qsks_12_ge030341_amihud_z20_d10_tq_hi_dry85_shoot_short,
    )
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_LABELS_RU,
        SWING_SIGNAL_TYPES,
    )

    assert len(SWING_LAB_DETECTORS) == 709
    assert len(SWING_LAB_POSITIONING_DETECTORS) == 82
    bars_wd: list[DailyBar] = []
    dt = datetime(2026, 1, 5, 10, 0, tzinfo=UTC)
    while len(bars_wd) < 60:
        if dt.weekday() < 5:
            p = 100.0 + len(bars_wd) * 0.25
            bars_wd.append(
                DailyBar(ts=dt, open=p, high=p + 1.5, low=p - 1.2, close=p + 0.3, volume=1000.0)
            )
        dt += timedelta(days=1)
    sat_bar = DailyBar(
        ts=datetime(2026, 4, 4, 10, 0, tzinfo=UTC),
        open=115.0,
        high=116.5,
        low=114.0,
        close=115.2,
        volume=500.0,
    )
    tq_pairs = [
        ("swing_cs_idsk_12_ge151947_signed_vol_z20_d10_tq_lo_dry90_nr4_grn_long", detect_swing_cs_idsk_12_ge151947_signed_vol_z20_d10_tq_lo_dry90_nr4_grn_long),
        ("swing_cs_idsk_20_ge139756_gap_z20_d10_tq_lo_dry90_brk5_grn_long", detect_swing_cs_idsk_20_ge139756_gap_z20_d10_tq_lo_dry90_brk5_grn_long),
        ("swing_ocmd_hfd4_12_ge224653_amihud_z20_d10_tq_hi_dry85_doji30_r5n_long", detect_swing_ocmd_hfd4_12_ge224653_amihud_z20_d10_tq_hi_dry85_doji30_r5n_long),
        ("swing_shrt_hfd4_12_ge224066_gap_z20_d10_tq_hi_none_bull_eng_long", detect_swing_shrt_hfd4_12_ge224066_gap_z20_d10_tq_hi_none_bull_eng_long),
        ("swing_clmd_m3mh_15_lem513226_signed_vol_z20_d10_tq_lo_none_2red_grn_long", detect_swing_clmd_m3mh_15_lem513226_signed_vol_z20_d10_tq_lo_none_2red_grn_long),
        ("swing_lmxb_ktcv_12_lem045926_signed_vol_z20_d10_tq_hi_dry90_ib_red_short", detect_swing_lmxb_ktcv_12_lem045926_signed_vol_z20_d10_tq_hi_dry90_ib_red_short),
        ("swing_swk_qsks_12_ge030341_amihud_z20_d10_tq_hi_dry85_shoot_short", detect_swing_swk_qsks_12_ge030341_amihud_z20_d10_tq_hi_dry85_shoot_short),
        ("swing_shrt_wskh_15_ge054403_amihud_z20_d10_tq_lo_dry90_maru_red_short", detect_swing_shrt_wskh_15_ge054403_amihud_z20_d10_tq_lo_dry90_maru_red_short),
        ("swing_clmd_qskh_12_lem076625_signed_vol_z20_d10_tq_hi_none_hi5_fail_short", detect_swing_clmd_qskh_12_lem076625_signed_vol_z20_d10_tq_hi_none_hi5_fail_short),
        ("swing_clmd_hfd4_15_ge222180_signed_vol_z20_d10_tq_hi_none_2grn_red_short", detect_swing_clmd_hfd4_15_ge222180_signed_vol_z20_d10_tq_hi_none_2grn_red_short),
    ]
    for sig, fn in tq_pairs:
        assert sig in SWING_LAB_SHADOW_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU and len(SWING_SIGNAL_LABELS_RU[sig]) > 10
        assert fn("SBER", "SBER_SPBFUT", bars_wd) is None
        assert fn("BTCUSDPERPA", "BTCUSDPERPA_SPBDMFUT", bars_wd) is None
        assert fn("SBER", "SBER_TQBR", [*bars_wd, sat_bar]) is None
        assert fn("SBER", "SBER_TQBR", bars_wd[:40]) is None
