"""Pure domain dynamic signal catalog, Russian trading playbooks, and formatters."""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.recent_signals_view import (
    INFORMATIONAL_SIGNAL_TYPES,
    signal_type_label_ru,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

GROUP_PATTERNS = "Паттерны и ловушки"
GROUP_LEVELS = "Уровни и импульс"
GROUP_ORDERFLOW = "Стакан и лента"
GROUP_CROSS = "Фьючерсы и кросс-рынок"
GROUP_SHADOW = "Shadow Lab (кандидаты)"

_GROUP_ORDER: tuple[str, ...] = (
    GROUP_PATTERNS,
    GROUP_LEVELS,
    GROUP_ORDERFLOW,
    GROUP_CROSS,
    GROUP_SHADOW,
)

# signal_type -> (group_ru, direction_ru, meaning_ru, how_to_trade_ru)
SIGNAL_PLAYBOOKS: dict[str, tuple[str, str, str, str]] = {
    "bull_trap_short": (
        GROUP_PATTERNS,
        "Шорт",
        "Ложный выход вверх из консолидации с резким возвратом внутрь диапазона.",
        "Вход в шорт на возврате под верхнюю границу, стоп за вершину выноса, цель — нижняя граница боковика.",
    ),
    "bear_trap_long": (
        GROUP_PATTERNS,
        "Лонг",
        "Ложный пробой поддержки вниз с быстрым выкупом обратно в диапазон.",
        "Вход в лонг после закрепления выше пробитого уровня, стоп под минимум прокола, цель — верх диапазона.",
    ),
    "absorption_pinbar_long": (
        GROUP_PATTERNS,
        "Лонг",
        "Длинная нижняя тень на повышенном объёме — лимитный покупатель поглотил продажи.",
        "Ждите подтверждения следующей свечой вверх; стоп за лоу пин-бара, фиксация частями у ближайшего сопротивления.",
    ),
    "absorption_pinbar_short": (
        GROUP_PATTERNS,
        "Шорт",
        "Длинная верхняя тень на высоком объёме — продавец остановил импульс вверх.",
        "Вход в шорт на сломе минимума пин-бара; стоп за хай тени, цель — ближайшая поддержка / VWAP.",
    ),
    "trapped_aggressor_long": (
        GROUP_PATTERNS,
        "Лонг",
        "Агрессивные продажи в ленте не смогли продавить цену ниже — продавцы заперты.",
        "Отработка вверх на закрытии коротких стопов; стоп за минимум свечи поглощения.",
    ),
    "trapped_aggressor_short": (
        GROUP_PATTERNS,
        "Шорт",
        "Агрессивные покупки не сдвинули цену выше — покупатели заперты вверху.",
        "Короткая позиция при отходе вниз от уровня; стоп сразу за локальным максимумом.",
    ),
    "us_judas_long": (
        GROUP_PATTERNS,
        "Лонг",
        "Ложный пролив вниз перед/на открытии США со снятием стопов и быстрым разворотом.",
        "Искать лонг после возврата выше пре-США диапазона; стоп за экстремум выноса.",
    ),
    "us_judas_short": (
        GROUP_PATTERNS,
        "Шорт",
        "Ложный вынос вверх на открытии американской сессии с быстрой сдачей назад.",
        "Шорт на возврате под границу пре-США диапазона; стоп за пик выноса.",
    ),
    "fvg_retest_long": (
        GROUP_PATTERNS,
        "Лонг",
        "Возврат цены в ценовой разрыв (FVG) после сильного импульса вверх.",
        "Вход от зоны имбаланса по тренду; стоп под основание импульсной свечи.",
    ),
    "fvg_retest_short": (
        GROUP_PATTERNS,
        "Шорт",
        "Тест медвежьего разрыва (FVG) после импульсного снижения.",
        "Шорт от границы разрыва по направлению импульса; стоп над вершиной свечи импульса.",
    ),
    "confirmed_impulse_long": (
        GROUP_LEVELS,
        "Лонг",
        "Ускорение цены вверх, подтверждённое направленной дельтой сделок.",
        "Работать по движению на откате к VWAP или пробитому уровню; не догонять на пике свечи.",
    ),
    "confirmed_impulse_short": (
        GROUP_LEVELS,
        "Шорт",
        "Снижение цены, подтверждённое агрессивными продажами в ленте.",
        "Шорт на слабом откате к ближайшему сопротивлению; стоп за точку начала импульса.",
    ),
    "pdh_sweep_short": (
        GROUP_LEVELS,
        "Шорт",
        "Прокол максимума предыдущего дня (PDH) с отходом обратно ниже уровня.",
        "Контртрендовый шорт при закреплении под PDH; стоп над хаем прокола, цель — Pivot / VWAP.",
    ),
    "pdh_sweep_long": (
        GROUP_LEVELS,
        "Лонг",
        "Уверенный пробой и удержание выше максимума предыдущего дня (PDH).",
        "Вход на ре-тесте PDH сверху; стоп при возврате обратно внутрь диапазона предыдущего дня.",
    ),
    "pdl_sweep_long": (
        GROUP_LEVELS,
        "Лонг",
        "Снятие стопов под минимумом предыдущего дня (PDL) с возвратом вверх.",
        "Лонг при возврате выше PDL; стоп за минимум выноса, цель — Pivot / VWAP.",
    ),
    "pdl_sweep_short": (
        GROUP_LEVELS,
        "Шорт",
        "Пробой минимума предыдущего дня (PDL) без быстрого выкупа.",
        "Шорт на ре-тесте PDL снизу; стоп при возврате выше PDL.",
    ),
    "ib_sweep_short": (
        GROUP_LEVELS,
        "Шорт",
        "Ложный выход выше границы первого часа торгов (Initial Balance).",
        "Шорт при возврате внутрь IB; стоп за хай выноса, цель — середина/низ первого часа.",
    ),
    "ib_sweep_long": (
        GROUP_LEVELS,
        "Лонг",
        "Снятие стопов под минимумом первого часа с выкупом обратно в диапазон.",
        "Лонг на закреплении выше минимума IB; стоп под минимум прокола.",
    ),
    "impulse_shelf_long": (
        GROUP_LEVELS,
        "Лонг",
        "Пробой узкой полки/накопления вверх после предварительного импульса.",
        "Вход на выходе из полки по тренду; стоп под нижнюю границу полки.",
    ),
    "impulse_shelf_short": (
        GROUP_LEVELS,
        "Шорт",
        "Пробой полки консолидации вниз с продолжением импульса продавцов.",
        "Шорт на выходе под полку; стоп над верхней границей полки.",
    ),
    "price_jump": (
        GROUP_LEVELS,
        "Оба направления",
        "Аномально быстрый скачок цены относительно недавней истории (высокий z-score).",
        "Не входить вслепую — сначала проверьте /news и подтверждение объёмом/лентой; часто нужен откат.",
    ),
    "microstructure_combo_long": (
        GROUP_ORDERFLOW,
        "Лонг",
        "Совпадение сразу нескольких факторов спроса: стакан, спред, темп сделок и дельта.",
        "Один из самых сильных краткосрочных сигналов: искать лонг с коротким стопом за локальный лоу.",
    ),
    "microstructure_combo_short": (
        GROUP_ORDERFLOW,
        "Шорт",
        "Комплексный перевес продавцов в стакане, спреде, частоте сделок и дельте.",
        "Краткосрочный шорт по импульсу; стоп за локальный максимум до расширения спреда.",
    ),
    "aggressive_trade_burst": (
        GROUP_ORDERFLOW,
        "Оба направления",
        "Серия крупных рыночных сделок за доли секунды (всплеск активности).",
        "Используйте как фильтр: входите только если цена удерживает направление всплеска и нет новости-ловушки.",
    ),
    "volume_spike": (
        GROUP_ORDERFLOW,
        "Оба направления",
        "Резкий всплеск проторгованного объёма относительно скользящей базы.",
        "Самостоятельно не указывает сторону: смотрите, пробивает ли цена PDH/PDL или разворачивается на объёме.",
    ),
    "trade_rate_spike": (
        GROUP_ORDERFLOW,
        "Оба направления",
        "Всплеск числа сделок в единицу времени — приход алгоритмов или реакции на новость.",
        "Повышает риск шума: проверяйте /news и направление цены после первых 1–3 минут.",
    ),
    "orderbook_imbalance": (
        GROUP_ORDERFLOW,
        "Контекст",
        "Сильный перекос объёма лимитных заявок между бидами и офферами.",
        "Работает лучше у уровней; в пустом стакане (вечер/выходной) может быть ложным — требуйте подтверждения сделками.",
    ),
    "obi_dynamics": (
        GROUP_ORDERFLOW,
        "Контекст",
        "Резкое изменение дисбаланса стакана (OBI) — быстрый приток или снятие заявок.",
        "Предупреждение о возможном рывке цены; не торгуйте в одиночку без пробоя/объёма.",
    ),
    "spread_widening": (
        GROUP_ORDERFLOW,
        "Контекст",
        "Резкое расширение спреда bid–ask — маркетмейкеры снизили ликвидность.",
        "Повод НЕ входить рыночными ордерами и снизить размер позиции; ждите нормализации спреда.",
    ),
    "liquidity_vacuum": (
        GROUP_ORDERFLOW,
        "Контекст",
        "Резкое истончение глубины стакана при росте спреда.",
        "Высокий риск проскальзывания и прострелов: торгуйте только лимитными заявками или пропустите.",
    ),
    "oi_squeeze_breakout_long": (
        GROUP_CROSS,
        "Лонг",
        "Пробой вверх на фоне сжатия и резкого изменения открытого интереса (FORTS).",
        "Движение часто ускоряется закрытием шортов; стоп за точку выхода из консолидации.",
    ),
    "oi_squeeze_breakout_short": (
        GROUP_CROSS,
        "Шорт",
        "Пробой вниз со сжатием и перераспределением открытого интереса (FORTS).",
        "Работает на срыве длинных стопов; фиксируйте часть прибыли импульсами.",
    ),
    "cross_metal_lead_lag_long": (
        GROUP_CROSS,
        "Лонг",
        "Глобальный металл вырос, а фьючерс/бумага на MOEX заметно отстаёт.",
        "Тактический лонг на догон с проверкой валютного курса (/fx, /parity); стоп при развороте лидера.",
    ),
    "cross_metal_lead_lag_short": (
        GROUP_CROSS,
        "Шорт",
        "Глобальный металл снизился быстрее локального инструмента MOEX.",
        "Шорт на догоняющее снижение при стабильном рубле; проверяйте /parity и /metals.",
    ),
    "futures_positioning": (
        GROUP_CROSS,
        "Контекст",
        "Существенный сдвиг соотношения позиций физлиц и юрлиц на срочном рынке.",
        "Контекстный фильтр против перегретой толпы: не лезьте в тренд без подтверждения цены.",
    ),
    "open_interest_spike": (
        GROUP_CROSS,
        "Контекст",
        "Аномальный скачок открытого интереса на FORTS.",
        "Рост ОИ вместе с ценой подтверждает приток новых денег; рост цены при падении ОИ — закрытие шортов.",
    ),
    "futures_basis_momentum": (
        GROUP_CROSS,
        "Контекст",
        "Резкое расширение или сжатие базиса между фьючерсом и базовым активом.",
        "Проверьте /basis и /curve перед сделкой — возможен арбитраж или корпоративное событие.",
    ),
    "futures_curve_kink": (
        GROUP_CROSS,
        "Контекст",
        "Излом кривой ближний/дальний контракт на FORTS.",
        "Ищите искажение календарного спреда через /curve и /exp; избегайте сделок в неликвидных сериях.",
    ),
    "calendar_spread_dislocation": (
        GROUP_CROSS,
        "Контекст",
        "Перекос цены между соседними сроками экспирации одного фьючерса.",
        "Среднесрочный возврат спреда к норме; учитывайте даты экспирации (/exp) и дивидендные отсечки.",
    ),
    "roll_migration_anomaly": (
        GROUP_CROSS,
        "Контекст",
        "Необычно быстрый переток открытого интереса из ближнего контракта в следующий.",
        "Время переключать анализ и торговлю на следующий контракт; проверьте /exp.",
    ),
    "term_premium_shock": (
        GROUP_CROSS,
        "Контекст",
        "Скачок заложенной ставки/кэри в срочных контрактах MOEX.",
        "Сопоставьте со ставкой ЦБ (/cbr) и валютным контуром (/fx) перед входом.",
    ),
    "candle_range_spike": (
        GROUP_LEVELS,
        "Оба направления",
        "Резкое расширение диапазона закрытой свечи относительно среднего.",
        "Высокая волатильность: уменьшите лотность (/atr) и не ставьте слишком узкий стоп.",
    ),
    "price_near_limit_band": (
        GROUP_LEVELS,
        "Контекст",
        "Цена приблизилась к биржевой планке ограничения движения.",
        "Осторожно: исполнение может быть ограничено; не шортите/не покупайте против жёсткого импульса.",
    ),
    "ml_vwap_regime_rsj_long": (
        GROUP_SHADOW,
        "Лонг",
        "Нелинейная interaction L2-модель (Итерация 5→7 crossing k=12): свежий пробой +60 б.п. над VWAP (1ч гистерезис) с учётом Kaufman ER, сжатия волатильности, RSJ-12 и Kalman-резидуала (MOEX-33, горизонт 2ч; 100% live==backtest, OOS +44.1 б.п., WF3 3/3, 4/5 мес. +).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: вход от свежего пробоя над VWAP, цель +0.6%, стоп -0.5%.",
    ),
    "ml_vwap_regime_rsj_short": (
        GROUP_SHADOW,
        "Шорт",
        "Нелинейная interaction L2-модель (Итерация 5→7 crossing k=12): свежий пробой -60 б.п. под VWAP (1ч гистерезис) с учётом Kaufman ER, сжатия волатильности, RSJ-12 и Kalman-резидуала (MOEX-33, горизонт 2ч; 100% live==backtest, OOS +44.1 б.п., WF3 3/3, 4/5 мес. +).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: вход от свежего пробоя под VWAP, цель -0.6%, стоп +0.5%.",
    ),
    "ml_cusum_regime_rsj_long": (
        GROUP_SHADOW,
        "Лонг",
        "Событийная ML-модель (Итерация 7→8, Lopez de Prado Symmetric CUSUM m=0.8 + reg10 L2, p≥0.475): дневной CUSUM-импульс вверх с фильтром RSJ-12/24, сжатия волатильности, Kaufman ER и Kalman-резидуала (MOEX-33, горизонт 2ч; 100% live==backtest, ALL +26.1 б.п., OOS +37.9 б.п., WR 71.4%, WF_refit 3/3, 4.0/нед.).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: продолжение вверх после CUSUM-пробоя, цель +0.6%, стоп -0.5%.",
    ),
    "ml_cusum_regime_rsj_short": (
        GROUP_SHADOW,
        "Шорт",
        "Событийная ML-модель (Итерация 7→8, Lopez de Prado Symmetric CUSUM m=0.8 + reg10 L2, p≥0.475): дневной CUSUM-импульс вниз с фильтром RSJ-12/24, сжатия волатильности, Kaufman ER и Kalman-резидуала (MOEX-33, горизонт 2ч; 100% live==backtest, ALL +26.1 б.п., OOS +37.9 б.п., WR 71.4%, WF_refit 3/3, 4.0/нед.).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: продолжение вниз после CUSUM-пробоя, цель -0.6%, стоп +0.5%.",
    ),
    "ml_zkf_sb_rsj_short": (
        GROUP_SHADOW,
        "Шорт",
        "Ортогональная ML-модель (Итерация 8→11, Track ③+④+⑤): возврат Kalman-резидуала (z_kf≥+2.0, k=6) с учётом реализованных семибет Bollerslev-Patton-Quaedvlieg (2022) и RSJ-24 (MOEX-33, горизонт 2ч; перекрытие 0.0–0.6%, live VWAP: ALL +29.1..+33.0 б.п., OOS +40.4..+54.4 б.п., WR 72–79%, PF 3.5–5.9, real sp +30.7..+34.3). Лонг-сторона выведена в архив в Итерации 11.",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: возврат к фактору рынка после перегрева z_kf≥+2.0, цель -0.6%, стоп +0.5%.",
    ),
    "vwap_pm_rsj_pullback_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрическое crossing-правило (Итерация 5→7 v3, Gao et al. 2018 + Bollerslev-Li-Zhao 2020): свежий пробой +60 б.п. над VWAP (k=1) в окно США 15:30–16:30 МСК после 2ч отката (s_RSJ_24≤-0.25, CORE-25, горизонт 2ч; 100% live==backtest, 10.5 мес.: ALL +39.3, OOS +20.6, WR 66.7%, 8/10 мес. +).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: продолжение вверх к закрытию основной сессии, цель +0.6%, стоп -0.5%.",
    ),
    "vwap_pm_rsj_pullback_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрическое crossing-правило (Итерация 5→7 v3, Gao et al. 2018 + Bollerslev-Li-Zhao 2020): свежий пробой -60 б.п. под VWAP (k=1) в окно США 15:30–16:30 МСК после 2ч отскока (s_RSJ_24≤-0.25, CORE-25, горизонт 2ч; 100% live==backtest, 10.5 мес.: ALL +39.3, OOS +20.6, WR 66.7%, 8/10 мес. +).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: продолжение вниз к закрытию основной сессии, цель -0.6%, стоп +0.5%.",
    ),
    "gap_sbn_fade_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрическое once-per-day правило (Итерация 9→13 v2, BPQ 2022 + Lou–Polk–Skouras 2019): фейд ночного гэпа вниз (-500..-80 б.п. от 18:45 к 10:00 МСК) в 10:45 МСК после дня с β_N≥0.8 и при 5-дневном LPS id-ov против гэпа (CORE-25, 2ч, 0 весов; 10.5 мес.: ALL +34.8 t=+3.03, OOS +40.9 WR 81.0% PF 4.25, WF5 5/5, 10/11 мес. +, 2x +20.8, LONG +39.9 OOS +23.8, MIC35d +30.6 WR 87.5%).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: отскок вверх после оверреакции открытия против дневного тренда, цель +0.6%, стоп -0.5%.",
    ),
    "gap_sbn_fade_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрическое once-per-day правило (Итерация 9→13 v2, BPQ 2022 + Lou–Polk–Skouras 2019): фейд ночного гэпа вверх (+80..+500 б.п. от 18:45 к 10:00 МСК) в 10:45 МСК после дня с β_N≥0.8 и при 5-дневном LPS id-ov против гэпа (CORE-25, 2ч, 0 весов; 10.5 мес.: ALL +34.8 t=+3.03, OOS +40.9 WR 81.0% PF 4.25, WF5 5/5, 10/11 мес. +, 2x +20.8, SHORT +31.7 OOS +70.8 WR 96.2%, MIC35d +30.6 WR 87.5%).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: возврат вниз после оверреакции открытия против дневного тренда, цель -0.6%, стоп +0.5%.",
    ),
    "gap_id_ov10_fade_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрическое once-per-day правило (Итерация 14, Lou–Polk–Skouras 2019): фейд ночного гэпа вверх (+80..+500 б.п. от 18:45 к 10:00 МСК) в 11:30 МСК при 10-дневном LPS id-ov≤-80 б.п. (CORE-25, 2ч, 0 весов; 10.5 мес.: ALL +43.6 t=+2.12, OOS +45.8 WR 67.5% PF 4.38, WF5 5/5, 10/10 мес. + net и EXC_g +27.0, 2x +29.6, SC +58.0 / FTB +45.8, MIC35d +15.7; 78.6% ортогонален gap_sbn_fade v2).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: шорт после утренней оверреакции вверх в бумаге с устойчивым дневным оттоком, цель -0.6%, стоп +0.5%.",
    ),
    "eve_cont_morn_fade_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрическое once-per-day правило (Итерация 15, униф. граница вечера 23:00 МСК, 0 весов): продолжение вечернего роста (+80..+500 б.п., 18:45→23:00) против тонкого утреннего отката 07:00→10:00 (-50..-500 б.п.) на входе 10:10 МСК (CORE-25, 2ч; 10.5 мес.: ALL +37.3, OOS +57.2 WR 62.5% PF 2.47, EX-JULY +19.2 PASS; пара BOTH +53.0 t=+2.34, OOS +72.6 WR 70.0% PF 4.01, WF5 5/5, 9/10 мес. +, 12/12 2D плато PASS).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: возврат вверх после тонкого утреннего пролива против вечернего тренда, цель +0.6%, стоп -0.5%.",
    ),
    "eve_cont_morn_fade_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрическое once-per-day правило (Итерация 15, униф. граница вечера 23:00 МСК, 0 весов): продолжение вечернего снижения (-80..-500 б.п., 18:45→23:00) против тонкого утреннего отскока 07:00→10:00 (+50..+500 б.п.) на входе 10:10 МСК (CORE-25, 2ч; 10.5 мес.: ALL +73.9, OOS +108.6 WR 85.3% WF5 5/5, 8/9 мес. +; пара BOTH +53.0 t=+2.34, 94.7% ортогональна gap_sbn_fade v2 и gap_id_ov10_fade_short).",
        "Находится в Shadow Lab (live предохранитель 0/5). Базовый план: шорт после тонкого утреннего отскока против вечернего снижения, цель -0.6%, стоп +0.5%.",
    ),
    "okx_moex_basis_z_mr_long": (
        GROUP_SHADOW,
        "Лонг",
        "Кросс-площадочный возврат базиса OKX USDT-SWAP ↔ MOEX криптофьючерсы (BTCUSDF/ETHUSDF/SOLUSDF, Ит. 4+12): дисконт Z≤-2.5, откл. ≤-18 б.п. от 24ч нормы OKX, спокойный фильтр |OKX Δ1ч|≤1.2% (120м OOS +49.1 б.п., WR 57.1%, WF3 3/3 +).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: покупка MOEX при дисконте к OKX, цель +0.5%, стоп -0.6%.",
    ),
    "okx_moex_basis_z_mr_short": (
        GROUP_SHADOW,
        "Шорт",
        "Кросс-площадочный возврат базиса OKX USDT-SWAP ↔ MOEX криптофьючерсы (BTCUSDF/ETHUSDF/SOLUSDF, Ит. 4+12): премия Z≥+2.5, откл. ≥+18 б.п. от 24ч нормы OKX, спокойный фильтр |OKX Δ1ч|≤1.2% (120м OOS +37.8 б.п., WR 63.3%, WF3 3/3 +).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: шорт MOEX при премии к OKX, цель -0.5%, стоп +0.6%.",
    ),
    "okx_moex_fast_basis_rsj_long": (
        GROUP_SHADOW,
        "Лонг",
        "Быстрый кросс-площадочный возврат базиса OKX↔MOEX (Итерация 15, окно 12ч, 0 весов): дисконт Z≤-2.5, откл. ≤-18 б.п., спокойный фильтр |OKX Δ1ч|≤1.2% и истощение по MOEX 10м s_RSJ_12≤0 (30м: ALL +40.7, OOS +48.8 WR 84.2% PF 9.79, WF3 3/3; пара 30м/60м/120м ALL +36.1/+28.7/+45.3, 4/4 мес. +, 24/24 плато PASS).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: быстрый отскок MOEX вверх при дисконте к OKX и истощении продаж, цель +0.4%, стоп -0.5%.",
    ),
    "okx_moex_fast_basis_rsj_short": (
        GROUP_SHADOW,
        "Шорт",
        "Быстрый кросс-площадочный возврат базиса OKX↔MOEX (Итерация 15, окно 12ч, 0 весов): премия Z≥+2.5, откл. ≥+18 б.п., спокойный фильтр |OKX Δ1ч|≤1.2% и истощение по MOEX 10м s_RSJ_12≤0 (30м: ALL +30.7, OOS +19.6 WR 70.6% PF 3.65, WF3 3/3; пара 30м/60м/120м ALL +36.1/+28.7/+45.3, NOOV±2ч +34.5 б.п.).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: быстрый откат MOEX вниз при премии к OKX и истощении покупок, цель -0.4%, стоп +0.5%.",
    ),
    "okx_moex_basis_jump_mr_long": (
        GROUP_SHADOW,
        "Лонг",
        "Возврат после 10м скачка базиса OKX↔MOEX вниз от 24ч нормы (Итерация 16+19, без Z-score, 0 весов): Δбазис≤-25 б.п. ниже среднего 144×10м при спокойном OKX |Δ1ч|≤1.2% + аннотация уверенности 1.4x/0.6x по сонаправленности OKX Δ1ч (60м BOTH: n=255, ALL +22.5 t=+4.10, OOS +22.5 WR 64.7% PF 2.03, WF3 3/3, 4/4 мес. +, BC +24.7 б.п., 58.4% орт. к PRIOR144+FAST72; s_or1h 1.4/0.6 на n=244: +21.8→+25.7, P=0.9515, WF3Δ 3/3).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: возврат вверх после резкого 10м дисконта MOEX к OKX, цель +0.4%, стоп -0.5%.",
    ),
    "okx_moex_basis_jump_mr_short": (
        GROUP_SHADOW,
        "Шорт",
        "Возврат после 10м скачка базиса OKX↔MOEX вверх от 24ч нормы (Итерация 16+19, без Z-score, 0 весов): Δбазис≥+25 б.п. выше среднего 144×10м при спокойном OKX |Δ1ч|≤1.2% + аннотация уверенности 1.4x/0.6x по сонаправленности OKX Δ1ч (60м BOTH: n=255, ALL +22.5 t=+4.10, OOS +22.5 WR 64.7% PF 2.03, WF3 3/3, 4/4 мес. +, BC +24.7 б.п., 58.4% орт. к PRIOR144+FAST72; s_or1h 1.4/0.6 на n=244: +21.8→+25.7, P=0.9515, WF3Δ 3/3).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: возврат вниз после резкого 10м выноса премии MOEX к OKX, цель -0.4%, стоп +0.5%.",
    ),
    "okx_moex_multicoin_basis_mr_long": (
        GROUP_SHADOW,
        "Лонг",
        "Синхронный кросс-монетный дисконт базиса OKX↔MOEX (Итерация 17, 0 весов, вне зоны PRIOR144): |Z|≥1.8 и |откл.|≥12 б.п. (исключая |Z|≥2.5 и |откл.|≥18 б.п.) при подтверждении ≥1 другой монетой (BTC/ETH/SOL) в ту же сторону |Z_peer|≥1.5 и спокойном OKX |Δ1ч|≤1.2% (120м: n=77, ALL +31.0 t=+2.94, TR +35.5, OOS +27.3 WR 58.1% PF 2.18, WF3 3/3, BC +24.0, noSOL +25.6, плато 15/16 PASS; 30м OOS LONG +25.6).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: возврат вверх при системном дисконте MOEX к OKX, цель +0.5%, стоп -0.6%.",
    ),
    "okx_moex_multicoin_basis_mr_short": (
        GROUP_SHADOW,
        "Шорт",
        "Синхронная кросс-монетная премия базиса OKX↔MOEX (Итерация 17, 0 весов, вне зоны PRIOR144): |Z|≥1.8 и |откл.|≥12 б.п. (исключая |Z|≥2.5 и |откл.|≥18 б.п.) при подтверждении ≥1 другой монетой (BTC/ETH/SOL) в ту же сторону |Z_peer|≥1.5 и спокойном OKX |Δ1ч|≤1.2% (120м: n=77, ALL +31.0 t=+2.94, TR +35.5, OOS +27.3 WR 58.1% PF 2.18, WF3 3/3, BC +24.0, noSOL +25.6, плато 15/16 PASS; 120м OOS SHORT +49.8 WR 68.4%).",
        "Находится в Shadow Lab (live предохранитель 0/5, шаг проверки 15с). Базовый план: возврат вниз при системной премии MOEX к OKX, цель -0.5%, стоп +0.6%.",
    ),
    "ng_thu_1730_mom_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрический сезонный импульс природного газа FORTS NG по четвергам (Итерация 18, 0 весов, 0% overlap, фронт-контракт): рост +50..+800 б.п. за 16:00→17:30 МСК в окно EIA/NYMEX (3 полных года 2024–2026, 837 дн., 2024–2025 слепой тест, издержки 11.6 б.п.: n=90, ALL +55.6 t=+2.85, OOS +48.4 WR 63.9% PF 1.90, WF5 5/5, 25/35 мес. +, 2024 +59.2 / 2025 +62.1 / 2026 +45.9, d+10м +32.7, плато 21/21 PASS; LONG ALL +35.0, OOS +7.2 — высокая волатильность газа).",
        "Находится в Shadow Lab (live предохранитель 0/5, раз в четверг 17:30 МСК). Базовый план: лонг по тренду газа, повышенная волатильность — цель +1.0%, стоп -0.8%.",
    ),
    "ng_thu_1730_mom_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрический сезонный импульс природного газа FORTS NG по четвергам (Итерация 18, 0 весов, 0% overlap, фронт-контракт): снижение -50..-800 б.п. за 16:00→17:30 МСК в окно EIA/NYMEX (3 полных года 2024–2026, 837 дн., 2024–2025 слепой тест, издержки 11.6 б.п.: n=90, ALL +55.6 t=+2.85, OOS +48.4 WR 63.9% PF 1.90, WF5 5/5, 25/35 мес. +, 2024 +59.2 / 2025 +62.1 / 2026 +45.9, d+10м +32.7, плато 21/21 PASS; SHORT ALL +74.6, OOS +92.3 WR 73.7% PF 5.33 — высокая волатильность газа).",
        "Находится в Shadow Lab (live предохранитель 0/5, раз в четверг 17:30 МСК). Базовый план: шорт по тренду газа, повышенная волатильность — цель -1.0%, стоп +0.8%.",
    ),
    "mx_thu_1630_mom_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрический импульс индекса МосБиржи FORTS MX по четвергам (Итерация 19, 0 весов, 0% overlap, фронт-контракт): рост +30..+500 б.п. за 15:30→16:30 МСК (3 полных года 2024–2026, 874 дн., 2024–2025 слепой тест, реальный спред MXH7 p50=1.12 б.п. → 10.6 б.п.: n=47, ALL +20.5 t=+2.51, OOS +17.5 WR 57.9% PF 2.56, WF5 5/5, 2024 +30.5 / 2025 +16.4 / 2026 +15.3, d+10м +20.2, MaxDD 133 б.п., 180м ALL +31.3; подтверждено на CORE-25 EW IC=+0.458 и GZ IC=+0.42; LONG ALL +21.9 OOS +31.6 WR 80.0%).",
        "Находится в Shadow Lab (live предохранитель 0/5, раз в четверг 16:30 МСК). Базовый план: лонг по импульсу индекса MX перед открытием США, цель +0.6%, стоп -0.5%.",
    ),
    "mx_thu_1630_mom_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрический импульс индекса МосБиржи FORTS MX по четвергам (Итерация 19, 0 весов, 0% overlap, фронт-контракт): снижение -30..-500 б.п. за 15:30→16:30 МСК (3 полных года 2024–2026, 874 дн., 2024–2025 слепой тест, реальный спред MXH7 p50=1.12 б.п. → 10.6 б.п.: n=47, ALL +20.5 t=+2.51, OOS +17.5 WR 57.9% PF 2.56, WF5 5/5, 2024 +30.5 / 2025 +16.4 / 2026 +15.3, d+10м +20.2, MaxDD 133 б.п., 180м ALL +31.3; подтверждено на CORE-25 EW IC=+0.458 и GZ IC=+0.42; SHORT ALL +19.2 OOS +7.5 WF5 5/5).",
        "Находится в Shadow Lab (live предохранитель 0/5, раз в четверг 16:30 МСК). Базовый план: шорт по импульсу индекса MX перед открытием США, цель -0.6%, стоп +0.5%.",
    ),
    "mx_eve_cont_morn_fade_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрическое продолжение вечерней сессии против отката утра 09:00→10:00 МСК на фронте индекса МосБиржи FORTS MX (Итерация 25, 0 весов, 0% overlap с mx_thu_1630_mom): вечер +40..+500 б.п. (18:40/18:45→22:55/23:00 МСК) и встречное утро -30..-500 б.п. (3 года 2024–2026, 540 дн., реальный спред MXH7 p50=1.12 б.п. → 10.57 б.п.: n=34, ALL +20.6 t=+1.56, OOS +13.6 WR 71.4% PF 1.79 D=0.22, WF5 5/5, 24:+117/25:+18.4/26:+16.4, EX-JUL +20.2, d+10м +33.7, 2x +10.1 WF5 5/5, 180м +29.9 WF5 5/5, плато 20/20 >; плацебо SAME -15.1..-35.4, Si/CR/GD/SV -14.2..-16.1; LONG +19.0 OOS +37.2 WR 75.0%).",
        "Находится в Shadow Lab (live предохранитель 0/5, раз в день в 10:10 МСК). Базовый план: лонг по индексу MX на 120–180м, цель +0.6%, стоп -0.5%.",
    ),
    "mx_eve_cont_morn_fade_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрическое продолжение вечерней сессии против отскока утра 09:00→10:00 МСК на фронте индекса МосБиржи FORTS MX (Итерация 25, 0 весов, 0% overlap с mx_thu_1630_mom): вечер -40..-500 б.п. (18:40/18:45→22:55/23:00 МСК) и встречное утро +30..+500 б.п. (3 года 2024–2026, 540 дн., реальный спред MXH7 p50=1.12 б.п. → 10.57 б.п.: n=34, ALL +20.6 t=+1.56, OOS +13.6 WR 71.4% PF 1.79 D=0.22, WF5 5/5, 24:+117/25:+18.4/26:+16.4, EX-JUL +20.2, d+10м +33.7, 2x +10.1 WF5 5/5, 180м +29.9 WF5 5/5, плато 20/20 >; плацебо SAME -15.1..-35.4, Si/CR/GD/SV -14.2..-16.1; SHORT +22.4 OOS +10.8 WF5 4/5).",
        "Находится в Shadow Lab (live предохранитель 0/5, раз в день в 10:10 МСК). Базовый план: шорт по индексу MX на 120–180м, цель -0.6%, стоп +0.5%.",
    ),
    "cbr_presser_1600_mom_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрическое продолжение пресс-конференции ЦБ РФ по пятницам ключевой ставки (Итерация 20, 0 весов, расписание через MacroEventCalendar, EQ6: фронт MX/RI + SBER/GAZP/LKOH/VTBR): рост +30..+1000 б.п. за 15:00→16:00 МСК (3 года 2024–2026, все 24 даты cbr.ru: n=85, 20 дн., ALL +51.1 tcl=+3.25, OOS +26.9 WR 58.8% PF 3.31, WF5 4/5, 24:+94.7/25:+40.5/26:+30.6, day-avg +44.2 P(>+12)=0.994, 2x +38.3, d+10м +40.2, LOTO min +48.9; плацебо: не-ЦБ пятницы MX+RI -26.8, GD -10.0, Si -9.7; LONG ALL +55.7 OOS +66.4).",
        "Находится в Shadow Lab (live предохранитель 0/5, 8 пятниц в год в 16:00 МСК). Базовый план: лонг до 18:00 МСК, цель +0.8%, стоп -0.6%.",
    ),
    "cbr_presser_1600_mom_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрическое продолжение пресс-конференции ЦБ РФ по пятницам ключевой ставки (Итерация 20, 0 весов, расписание через MacroEventCalendar, EQ6: фронт MX/RI + SBER/GAZP/LKOH/VTBR): снижение -30..-1000 б.п. за 15:00→16:00 МСК (3 года 2024–2026, все 24 даты cbr.ru: n=85, 20 дн., ALL +51.1 tcl=+3.25, OOS +26.9 WR 58.8% PF 3.31, WF5 4/5, 24:+94.7/25:+40.5/26:+30.6, day-avg +44.2 P(>+12)=0.994, 2x +38.3, d+10м +40.2, LOTO min +48.9; плацебо: не-ЦБ пятницы MX+RI -26.8, GD -10.0, Si -9.7; SHORT ALL +47.6 tcl=+2.28).",
        "Находится в Shadow Lab (live предохранитель 0/5, 8 пятниц в год в 16:00 МСК). Базовый план: шорт до 18:00 МСК, цель -0.8%, стоп +0.6%.",
    ),
    "cpi_0830et_pre60_fade_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрический откат предрелизного 60м дрифта на CPI США 08:30 ET (Итерация 21, 0 весов, расписание BLS через MacroEventCalendar, фронт ALL6: GD/SV/MX/RI/Si/CR): снижение -30..-500 б.п. за 07:30→08:30 ET (3 года 2024–2026, вкл. 2026-10-14: n=41, 20 дн., 120м ALL +31.7 tcl=+2.45, OOS +49.7 WR 64.7% PF 3.79, WF5 4/5, 24:+34.6/25:+13.5/26:+40.8, 2x +21.7, d+10м +14.8, LOTO min +23.9, 6/6 корней +, day-avg +30.5 P(>+12)=0.938; 180м ALL +52.4 WF5 5/5; плацебо не-макро Вт-Чт -11.8 WF5 0/5; LONG +41.7).",
        "Находится в Shadow Lab (live предохранитель 0/5, 12 релизов CPI США в год в 15:30/16:30 МСК). Базовый план: лонг на 120–180м, цель +0.7%, стоп -0.5%.",
    ),
    "cpi_0830et_pre60_fade_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрический откат предрелизного 60м дрифта на CPI США 08:30 ET (Итерация 21, 0 весов, расписание BLS через MacroEventCalendar, фронт ALL6: GD/SV/MX/RI/Si/CR): рост +30..+500 б.п. за 07:30→08:30 ET (3 года 2024–2026, вкл. 2026-10-14: n=41, 20 дн., 120м ALL +31.7 tcl=+2.45, OOS +49.7 WR 64.7% PF 3.79, WF5 4/5, 24:+34.6/25:+13.5/26:+40.8, 2x +21.7, d+10м +14.8, LOTO min +23.9, 6/6 корней +, day-avg +30.5 P(>+12)=0.938; 180м ALL +52.4 WF5 5/5; плацебо не-макро Вт-Чт -11.8 WF5 0/5; SHORT +24.7).",
        "Находится в Shadow Lab (live предохранитель 0/5, 12 релизов CPI США в год в 15:30/16:30 МСК). Базовый план: шорт на 120–180м, цель -0.7%, стоп +0.5%.",
    ),
    "uk_cpi_0700uk_pre30_fade_long": (
        GROUP_SHADOW,
        "Лонг",
        "Безпараметрический откат предрелизного 30м дрифта на CPI Великобритании 07:00 UK (Итерация 23, 0 весов, расписание ONS через MacroEventCalendar, фронт ALL6: GD/SV/MX/RI/Si/CR): снижение -15..-500 б.п. за 06:30→07:00 UK (3 года 2024–2026, 36 дат ons.gov.uk: n=32, 13 дн., 120м ALL +22.4 tcl=+1.85, OOS +23.6 WR 69.2% PF 4.31, D=0.48, WF5 5/5, 24:+36.4/25:+11.3/26:+26.9, 2x +11.8/+13.0 PASS, LOTO min +15.5, LODO min +17.7, day-avg +21.3 P(>+12)=0.807; плацебо не-CPI среды -22.5 WR 21.4% PF 0.12; LONG +9.1).",
        "Находится в Shadow Lab (live предохранитель 0/5, 12 релизов ONS в год в 09:00/10:00 МСК). Базовый план: лонг на 120м, цель +0.6%, стоп -0.5%.",
    ),
    "uk_cpi_0700uk_pre30_fade_short": (
        GROUP_SHADOW,
        "Шорт",
        "Безпараметрический откат предрелизного 30м дрифта на CPI Великобритании 07:00 UK (Итерация 23, 0 весов, расписание ONS через MacroEventCalendar, фронт ALL6: GD/SV/MX/RI/Si/CR): рост +15..+500 б.п. за 06:30→07:00 UK (3 года 2024–2026, 36 дат ons.gov.uk: n=32, 13 дн., 120м ALL +22.4 tcl=+1.85, OOS +23.6 WR 69.2% PF 4.31, D=0.48, WF5 5/5, 24:+36.4/25:+11.3/26:+26.9, 2x +11.8/+13.0 PASS, LOTO min +15.5, LODO min +17.7, day-avg +21.3 P(>+12)=0.807; плацебо не-CPI среды -22.5 WR 21.4% PF 0.12; SHORT +39.5 OOS +52.4).",
        "Находится в Shadow Lab (live предохранитель 0/5, 12 релизов ONS в год в 09:00/10:00 МСК). Базовый план: шорт на 120м, цель -0.6%, стоп +0.5%.",
    ),
}

# Dynamic YAML toggle/threshold mappings to canonical signal_type entries
_BOOL_TOGGLE_SIGNALS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("bull_trap_enabled", ("bull_trap_short",)),
    ("bear_trap_enabled", ("bear_trap_long",)),
    ("absorption_pinbar_enabled", ("absorption_pinbar_long", "absorption_pinbar_short")),
    ("confirmed_impulse_enabled", ("confirmed_impulse_long", "confirmed_impulse_short")),
    ("cross_metal_lead_lag_enabled", ("cross_metal_lead_lag_long", "cross_metal_lead_lag_short")),
    ("fvg_retest_enabled", ("fvg_retest_long", "fvg_retest_short")),
    ("ib_sweep_enabled", ("ib_sweep_long", "ib_sweep_short")),
    ("impulse_shelf_enabled", ("impulse_shelf_long", "impulse_shelf_short")),
    ("liquidity_vacuum_enabled", ("liquidity_vacuum",)),
    ("obi_dynamics_enabled", ("obi_dynamics",)),
    ("oi_squeeze_breakout_enabled", ("oi_squeeze_breakout_long", "oi_squeeze_breakout_short")),
    ("pdh_pdl_sweep_enabled", ("pdh_sweep_short", "pdl_sweep_long")),
    ("trapped_aggressor_enabled", ("trapped_aggressor_long", "trapped_aggressor_short")),
    ("us_judas_swing_enabled", ("us_judas_long", "us_judas_short")),
    ("combo_enabled", ("microstructure_combo_long", "microstructure_combo_short")),
    ("trade_burst_enabled", ("aggressive_trade_burst",)),
)

_THRESHOLD_TOGGLE_SIGNALS: tuple[tuple[str, str], ...] = (
    ("volume_zscore_threshold", "volume_spike"),
    ("price_return_zscore_threshold", "price_jump"),
    ("trade_count_zscore_threshold", "trade_rate_spike"),
    ("imbalance_zscore_threshold", "orderbook_imbalance"),
    ("spread_zscore_threshold", "spread_widening"),
    ("open_interest_zscore_threshold", "open_interest_spike"),
    ("candle_range_zscore_threshold", "candle_range_spike"),
    ("limit_band_warning_bps", "price_near_limit_band"),
)


@dataclass(frozen=True, slots=True)
class SignalCatalogEntry:
    """Single dynamic signal detector entry enriched with live stats and trading playbook."""

    signal_type: str
    title_ru: str
    group_ru: str
    direction_ru: str
    status: str  # ACTIVE | SHADOW | DISABLED
    meaning_ru: str
    how_to_trade_ru: str
    notional_filter_rub: float | None = None
    observed_30d: int = 0
    delivered_30d: int = 0
    win_rate_14d_pct: float | None = None
    median_minutes_14d: int | None = None


def _infer_fallback_playbook(signal_type: str) -> tuple[str, str, str, str]:
    st = (signal_type or "").lower().strip()
    if st.endswith("_long") or "_long_" in st:
        direction = "Лонг"
    elif st.endswith("_short") or "_short_" in st:
        direction = "Шорт"
    else:
        direction = "Контекст"

    if any(k in st for k in ("trap", "pinbar", "judas", "fvg", "rebound", "absorption")):
        group = GROUP_PATTERNS
        meaning = "Разворотный или контртрендовый паттерн реакции цены на ликвидность."
        trade = "Ждите подтверждения возвратом цены; ставьте короткий стоп за экстремум выноса."
    elif any(k in st for k in ("sweep", "impulse", "breakout", "shelf", "gap")):
        group = GROUP_LEVELS
        meaning = "Импульсное движение или реакция на значимый ценовой уровень."
        trade = "Входите по подтверждённому направлению с опорой на уровень/VWAP и заранее заданным стопом."
    elif any(k in st for k in ("obi", "spread", "orderbook", "volume", "trade", "vacuum", "combo")):
        group = GROUP_ORDERFLOW
        meaning = "Микроструктурная аномалия в стакане, спреде или ленте сделок."
        trade = "Используйте как подтверждение сделки и фильтр ликвидности; проверяйте /news."
    else:
        group = GROUP_CROSS
        meaning = "Рыночный или кросс-активный сигнал относительной стоимости/позиционирования."
        trade = "Проверьте базовый актив, спред (/basis, /parity, /pairs) и дневные уровни (/levels)."
    return (group, direction, meaning, trade)


def _lookup_playbook(signal_type: str, *, shadow: bool = False) -> tuple[str, str, str, str]:
    base = SIGNAL_PLAYBOOKS.get(signal_type) or _infer_fallback_playbook(signal_type)
    if shadow:
        return (GROUP_SHADOW, base[1], base[2], base[3])
    return base


def _to_pos_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return num if num > 0 else None


def _fmt_notional_rub(value: float | None) -> str:
    if value is None or value <= 0:
        return ""
    if value >= 1_000_000:
        mln = value / 1_000_000.0
        return f"от {mln:.0f} млн ₽" if abs(mln - round(mln)) < 0.05 else f"от {mln:.1f} млн ₽"
    if value >= 1_000:
        return f"от {value / 1_000.0:.0f} тыс. ₽"
    return f"от {value:.0f} ₽"


def build_active_signal_catalog(
    *,
    detector_cfg: Mapping[str, Any] | None = None,
    notional_policy: Mapping[str, Any] | None = None,
    observed_30d: Mapping[str, int] | None = None,
    delivered_30d: Mapping[str, int] | None = None,
    pattern_stats_14d: Mapping[str, Mapping[str, Any]] | None = None,
    shadow_detectors: Sequence[Mapping[str, Any]] = (),
) -> tuple[SignalCatalogEntry, ...]:
    """Assemble live catalog of active, disabled, and shadow detectors with stats and playbooks."""
    det = detector_cfg or {}
    pol = notional_policy or {}
    sig_notional: Mapping[str, Any] = (
        pol.get("signal_min_notional_rub")
        if isinstance(pol.get("signal_min_notional_rub"), dict)
        else {}
    )
    obs = observed_30d or {}
    deliv = delivered_30d or {}
    stats = pattern_stats_14d or {}

    status_map: dict[str, str] = {}

    for cfg_key, sig_types in _BOOL_TOGGLE_SIGNALS:
        if cfg_key in det:
            enabled = bool(det.get(cfg_key))
            for st in sig_types:
                status_map[st] = "ACTIVE" if enabled else "DISABLED"

    for cfg_key, sig_type in _THRESHOLD_TOGGLE_SIGNALS:
        if cfg_key in det:
            val = _to_pos_float(det.get(cfg_key))
            status_map[sig_type] = "ACTIVE" if val is not None else "DISABLED"

    # Merge any extra non-informational signal types active in Postgres 30d or notional policy
    extra_keys: list[str] = []
    for src in (deliv.keys(), obs.keys(), sig_notional.keys()):
        for raw_k in src:
            st = str(raw_k or "").strip()
            if st and st not in INFORMATIONAL_SIGNAL_TYPES and st not in status_map and st not in extra_keys:
                extra_keys.append(st)
    for st in extra_keys:
        if int(deliv.get(st) or 0) > 0 or int(obs.get(st) or 0) > 0 or st in sig_notional:
            status_map[st] = "ACTIVE"

    entries: list[SignalCatalogEntry] = []
    for st, status in status_map.items():
        if st in INFORMATIONAL_SIGNAL_TYPES:
            continue
        group_ru, direction_ru, meaning_ru, how_to_trade_ru = _lookup_playbook(st)
        st_info = stats.get(st)
        wr_pct: float | None = None
        med_min: int | None = None
        if isinstance(st_info, dict) and int(st_info.get("n") or 0) >= 3:
            raw_wr = st_info.get("win_rate_pct")
            if raw_wr is not None:
                try:
                    wr_pct = round(float(raw_wr), 1)
                except (TypeError, ValueError):
                    wr_pct = None
            raw_med = st_info.get("median_minutes")
            if raw_med is not None:
                try:
                    m_val = round(float(raw_med))
                    med_min = m_val if m_val > 0 else None
                except (TypeError, ValueError):
                    med_min = None
        entries.append(
            SignalCatalogEntry(
                signal_type=st,
                title_ru=signal_type_label_ru(st),
                group_ru=group_ru,
                direction_ru=direction_ru,
                status=status,
                meaning_ru=meaning_ru,
                how_to_trade_ru=how_to_trade_ru,
                notional_filter_rub=_to_pos_float(sig_notional.get(st)),
                observed_30d=int(obs.get(st) or 0),
                delivered_30d=int(deliv.get(st) or 0),
                win_rate_14d_pct=wr_pct,
                median_minutes_14d=med_min,
            )
        )

    # Append Shadow Lab candidates (not already ACTIVE)
    existing_active = {e.signal_type for e in entries if e.status == "ACTIVE"}
    for sh in shadow_detectors:
        if not isinstance(sh, dict):
            continue
        st = str(sh.get("signal_type") or "").strip()
        if not st or st in INFORMATIONAL_SIGNAL_TYPES or st in existing_active or st in status_map:
            continue
        group_ru, direction_ru, meaning_ru, how_to_trade_ru = _lookup_playbook(st, shadow=True)
        sh_n = int(sh.get("n") or 0)
        sh_wr: float | None = None
        if sh_n >= 3 and sh.get("positive_rate_pct") is not None:
            try:
                sh_wr = round(float(sh["positive_rate_pct"]), 1)
            except (TypeError, ValueError):
                sh_wr = None
        gate = str(sh.get("gate_status") or "SHADOW").upper()
        entries.append(
            SignalCatalogEntry(
                signal_type=st,
                title_ru=signal_type_label_ru(st),
                group_ru=group_ru,
                direction_ru=direction_ru,
                status="SHADOW",
                meaning_ru=meaning_ru,
                how_to_trade_ru=f"Пока тестируется в Shadow Lab ({gate}), в канал ещё не идёт. {how_to_trade_ru}",
                observed_30d=sh_n,
                win_rate_14d_pct=sh_wr,
            )
        )

    group_rank = {g: idx for idx, g in enumerate(_GROUP_ORDER)}
    entries.sort(
        key=lambda e: (
            0 if e.status == "ACTIVE" else (1 if e.status == "SHADOW" else 2),
            group_rank.get(e.group_ru, 99),
            -e.delivered_30d,
            -e.observed_30d,
            e.title_ru,
        )
    )
    return tuple(entries)


def _base_family_key(signal_type: str) -> str:
    return re.sub(r"_(?:long|short)$", "", signal_type.lower().strip())


def _compact_family_title(entries: Sequence[SignalCatalogEntry]) -> str:
    if len(entries) == 1:
        return entries[0].title_ru
    t0 = re.sub(r"\s*\((?:лонг|шорт)\)\s*$", "", entries[0].title_ru, flags=re.IGNORECASE).strip()
    t0 = re.sub(r"\s+(?:вверх|вниз)\s*$", "", t0, flags=re.IGNORECASE).strip()
    return f"{t0} (лонг/шорт)"


def _compact_stats_badge(entries: Sequence[SignalCatalogEntry]) -> str:
    deliv = sum(e.delivered_30d for e in entries)
    obs = sum(e.observed_30d for e in entries)
    wrs = [e.win_rate_14d_pct for e in entries if e.win_rate_14d_pct is not None]
    bits: list[str] = []
    if wrs:
        avg_wr = sum(wrs) / len(wrs)
        bits.append(f"14д {avg_wr:.0f}%")
    if deliv > 0:
        bits.append(f"дост. {deliv}")
    elif obs > 0:
        bits.append(f"фикс. {obs}")
    return f" ({', '.join(bits)})" if bits else ""


def _short_how_to(text: str, max_len: int = 92) -> str:
    clean = (text or "").strip()
    if len(clean) <= max_len:
        return clean
    first = clean.split(";", 1)[0].strip()
    if 20 <= len(first) <= max_len:
        return first.rstrip(".") + "."
    return clean[: max_len - 1].rstrip() + "…"


def _format_detail_card_html(entry: SignalCatalogEntry) -> str:
    status_ru = {
        "ACTIVE": "Активен",
        "SHADOW": "Shadow Lab (тест)",
        "DISABLED": "Выключен",
    }.get(entry.status, entry.status)
    meta_parts = [status_ru, entry.direction_ru]
    if entry.notional_filter_rub:
        meta_parts.append(f"фильтр {_fmt_notional_rub(entry.notional_filter_rub)}")
    stats_bits: list[str] = []
    if entry.observed_30d > 0:
        stats_bits.append(f"сработал 30д: {entry.observed_30d}")
    if entry.delivered_30d > 0:
        stats_bits.append(f"доставлено 30д: {entry.delivered_30d}")
    if entry.win_rate_14d_pct is not None:
        med = f", мед. {entry.median_minutes_14d} мин" if entry.median_minutes_14d else ""
        stats_bits.append(f"14д: {entry.win_rate_14d_pct:.0f}%{med}")
    lines = [
        f"• <b>{html.escape(entry.title_ru)}</b> (<code>{html.escape(entry.signal_type)}</code>)",
        f"  <i>{html.escape(' · '.join(meta_parts))}</i>",
        f"  <b>Суть:</b> {html.escape(entry.meaning_ru)}",
        f"  <b>Как торговать:</b> {html.escape(entry.how_to_trade_ru)}",
    ]
    if stats_bits:
        lines.append(f"  <i>Статистика: {html.escape(' · '.join(stats_bits))}</i>")
    return "\n".join(lines)


def _matches_entry(entry: SignalCatalogEntry, query_low: str) -> bool:
    hay = (
        f"{entry.signal_type} {entry.title_ru} {entry.group_ru} "
        f"{entry.direction_ru} {entry.meaning_ru} {entry.how_to_trade_ru}"
    ).lower()
    if query_low in hay:
        return True
    tokens = [t for t in re.findall(r"[а-яёa-z0-9]{3,}", query_low) if t not in {"как", "что", "для", "или", "это", "все", "сигнал", "сигналы", "торговать", "использовать"}]
    return bool(tokens and any(tok[:5] in hay for tok in tokens))


def format_signal_catalog_html(
    entries: Sequence[SignalCatalogEntry],
    *,
    filter_query: str = "",
    max_chars: int = 3900,
) -> str:
    """Format live tracked signal catalog and trading guide as Telegram HTML (< 3950 chars)."""
    q_raw = (filter_query or "").strip()
    q_low = q_raw.lower()

    if q_raw:
        if q_low in {"shadow", "тест", "кандидаты"}:
            matches = [e for e in entries if e.status == "SHADOW"]
            header = f"<b>Shadow Lab · кандидаты ({len(matches)})</b>"
        elif q_low in {"disabled", "off", "выкл", "выключен"}:
            matches = [e for e in entries if e.status == "DISABLED"]
            header = f"<b>Выключенные детекторы ({len(matches)})</b>"
        else:
            matches = [e for e in entries if _matches_entry(e, q_low)]
            header = f"<b>Каталог сигналов · «{html.escape(q_raw)}» ({len(matches)})</b>"

        if not matches:
            return (
                f"{header}\n"
                "• Точных совпадений не найдено.\n"
                "• Попробуйте: <code>/catalog ловушка</code>, <code>/catalog pdh</code>, "
                "<code>/catalog импульс</code>, <code>/catalog shadow</code> или <code>/catalog</code>."
            )

        out_parts = [header]
        cur_len = len(header)
        for entry in matches[:6]:
            card = _format_detail_card_html(entry)
            if cur_len + len(card) + 2 > max_chars:
                break
            out_parts.append(card)
            cur_len += len(card) + 2
        if len(matches) > 6:
            out_parts.append(f"<i>Показаны первые 6 из {len(matches)}. Уточните запрос.</i>")
        return "\n\n".join(out_parts)

    # Overview mode: consolidated families by group, strictly < max_chars
    active_entries = [e for e in entries if e.status == "ACTIVE"]
    shadow_cnt = sum(1 for e in entries if e.status == "SHADOW")
    disabled_cnt = sum(1 for e in entries if e.status == "DISABLED")

    lines: list[str] = [
        f"<b>Отслеживаемые сигналы ({len(active_entries)} активных)</b>",
        "<i>Краткий гид: что ловит бот сейчас и как использовать в торговле.</i>",
    ]
    for group in _GROUP_ORDER:
        grp_items = [e for e in active_entries if e.group_ru == group]
        if not grp_items:
            continue
        # Consolidate _long / _short pairs to stay compact & readable
        families: dict[str, list[SignalCatalogEntry]] = {}
        for e in grp_items:
            families.setdefault(_base_family_key(e.signal_type), []).append(e)
        group_lines = [f"\n<b>{html.escape(group)}</b>"]
        for fam_entries in families.values():
            title = _compact_family_title(fam_entries)
            badge = _compact_stats_badge(fam_entries)
            tip = _short_how_to(fam_entries[0].how_to_trade_ru)
            line = f"• <b>{html.escape(title)}</b>{html.escape(badge)} — {html.escape(tip)}"
            if len("\n".join(lines + group_lines + [line])) > max_chars - 240:
                group_lines.append("• <i>…уточните группу через /catalog &lt;слово&gt;</i>")
                break
            group_lines.append(line)
        lines.extend(group_lines)

    footer_bits = [f"Shadow Lab: {shadow_cnt} кандит."]
    if disabled_cnt:
        footer_bits.append(f"выкл.: {disabled_cnt}")
    lines.append(f"\n<i>{' · '.join(footer_bits)}. Сессионные и макро-уведомления идут в «Алерты».</i>")
    lines.append(
        "<i>Детали: <code>/catalog ловушка</code>, <code>/catalog pdh</code>, "
        "<code>/catalog импульс</code>, <code>/catalog shadow</code></i>"
    )
    return "\n".join(lines)[:max_chars]


def format_signal_catalog_for_copilot(
    entries: Sequence[SignalCatalogEntry],
    *,
    query_text: str = "",
    max_chars: int = 2400,
) -> str:
    """Build compact live signal catalog & playbooks block for Trade Desk Copilot LLM."""
    if not entries:
        return ""
    q_low = (query_text or "").lower()
    active = [e for e in entries if e.status == "ACTIVE"]
    shadow = [e for e in entries if e.status == "SHADOW"]
    disabled = [e for e in entries if e.status == "DISABLED"]

    lines: list[str] = [f"Активно отслеживается сейчас: {len(active)} детекторов (Shadow Lab: {len(shadow)}, выкл.: {len(disabled)})."]

    # Include detailed playbooks for signals specifically mentioned in query
    matched = [e for e in entries if q_low and _matches_entry(e, q_low)]
    if matched and not any(w in q_low for w in ("все сигнал", "какие сигнал", "список сигнал", "каталог")):
        lines.append("Подробно по затронутым сигналам:")
        for e in matched[:6]:
            st_lbl = {"ACTIVE": "АКТИВЕН", "SHADOW": "SHADOW", "DISABLED": "ВЫКЛ"}.get(e.status, e.status)
            flt = f", фильтр {_fmt_notional_rub(e.notional_filter_rub)}" if e.notional_filter_rub else ""
            wr = f", 14д {e.win_rate_14d_pct:.0f}%" if e.win_rate_14d_pct is not None else ""
            d30 = f", дост.30д={e.delivered_30d}" if e.delivered_30d > 0 else (f", фикс.30д={e.observed_30d}" if e.observed_30d > 0 else "")
            lines.append(
                f"• {e.title_ru} ({e.signal_type}, {st_lbl}, {e.direction_ru}{flt}{wr}{d30}): "
                f"{e.meaning_ru} Рекомендация: {e.how_to_trade_ru}"
            )
    else:
        for group in _GROUP_ORDER:
            grp_items = [e for e in active if e.group_ru == group]
            if not grp_items:
                continue
            families: dict[str, list[SignalCatalogEntry]] = {}
            for e in grp_items:
                families.setdefault(_base_family_key(e.signal_type), []).append(e)
            lines.append(f"[{group}]")
            for fam_entries in families.values():
                title = _compact_family_title(fam_entries)
                badge = _compact_stats_badge(fam_entries)
                lines.append(f"• {title}{badge}: {fam_entries[0].meaning_ru} Как торговать: {fam_entries[0].how_to_trade_ru}")
        if shadow and ("shadow" in q_low or "тест" in q_low or "кандидат" in q_low or "нов" in q_low):
            lines.append(f"[Shadow Lab — в тесте ({len(shadow)} шт.)]: " + ", ".join(e.title_ru for e in shadow[:8]))

    text = "\n".join(lines).strip()
    if len(text) > max_chars:
        return text[: max_chars - 1].rstrip() + "…"
    return text
