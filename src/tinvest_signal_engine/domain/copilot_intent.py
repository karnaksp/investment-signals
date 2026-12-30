"""Deterministic intent router, ticker extraction, and bot self-knowledge for Trade Desk Copilot."""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import StrEnum

from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    GLOSSARY_ENTRIES,
)

# Mapping from MOEX futures prefix to underlying asset ticker
FUTURES_PREFIX_MAP: dict[str, str] = {
    "GZ": "GAZP",
    "SR": "SBER",
    "LK": "LKOH",
    "RN": "ROSN",
    "GM": "GMKN",
    "NV": "NVTK",
    "VB": "VTBR",
    "YD": "YDEX",
    "MG": "MGNT",
    "TT": "T",
    "PZ": "PLZL",
    "AL": "ALRS",
    "CH": "CHMF",
    "NL": "NLMK",
    "ME": "MOEX",
    "AF": "AFLT",
    "SN": "SNGS",
    "SP": "SNGSP",
    "MT": "MTSS",
    "BR": "BR",
    "BM": "BR",
    "NG": "NG",
    "GD": "GOLD",
    "GL": "GOLD",
    "SV": "SILV",
    "PT": "PLAT",
    "PD": "PALL",
    "SI": "Si",
    "CR": "CR",
    "EU": "EU",
    "ED": "ED",
    "MX": "IMOEX",
    "RI": "RTS",
}

# Recognized equity/instrument tickers on MOEX (strict whitelist to avoid random acronyms)
KNOWN_EQUITY_TICKERS: set[str] = {
    "SBER",
    "SBERP",
    "GAZP",
    "LKOH",
    "ROSN",
    "NVTK",
    "GMKN",
    "VTBR",
    "YNDX",
    "YDEX",
    "MGNT",
    "PLZL",
    "ALRS",
    "CHMF",
    "NLMK",
    "MOEX",
    "AFLT",
    "SNGS",
    "SNGSP",
    "TATN",
    "TATNP",
    "MTSS",
    "IRAO",
    "OZON",
    "POSI",
    "ASTR",
    "SELG",
    "POLY",
    "PHOR",
    "RUAL",
    "MAGN",
    "TRNFP",
    "CBOM",
    "BSPB",
    "HYDR",
    "FEES",
    "PIKK",
    "LSRG",
    "SMLT",
    "AFKS",
    "SGZH",
    "VKCO",
    "HEAD",
    "LEAS",
    "WUSH",
    "SOFL",
    "FLOT",
    "FESH",
    "X5",
    "RTKM",
    "SVCB",
    "UGLD",
    "LQDT",
    "TMON",
    "RGBI",
    "BR",
    "GOLD",
    "Si",
    "CR",
    "IMOEX",
    "RTS",
    "NG",
}

# Russian search queries for news
COMPANY_SEARCH_NAMES: dict[str, str] = {
    "GAZP": "Газпром",
    "SBER": "Сбербанк",
    "SBERP": "Сбербанк",
    "LKOH": "Лукойл",
    "ROSN": "Роснефть",
    "NVTK": "Новатэк",
    "GMKN": "Норникель",
    "VTBR": "ВТБ",
    "YNDX": "Яндекс",
    "YDEX": "Яндекс",
    "MGNT": "Магнит",
    "T": "Т-Технологии",
    "PLZL": "Полюс",
    "ALRS": "Алроса",
    "CHMF": "Северсталь",
    "NLMK": "НЛМК",
    "MOEX": "Московская биржа",
    "AFLT": "Аэрофлот",
    "SNGS": "Сургутнефтегаз",
    "SNGSP": "Сургутнефтегаз",
    "TATN": "Татнефть",
    "TATNP": "Татнефть",
    "MTSS": "МТС",
    "SMLT": "Самолет ГК",
    "PIKK": "ПИК",
    "OZON": "Ozon",
    "POSI": "Positive Technologies",
    "ASTR": "Группа Астра",
    "RUAL": "Русал",
    "MAGN": "ММК",
    "PHOR": "ФосАгро",
    "IRAO": "Интер РАО",
    "FLOT": "Совкомфлот",
    "VKCO": "VK",
    "HEAD": "HeadHunter",
    "RTKM": "Ростелеком",
    "AFKS": "АФК Система",
    "TRNFP": "Транснефть",
    "SVCB": "Совкомбанк",
    "UGLD": "ЮГК",
    "SELG": "Селигдар",
    "BR": "Нефть Brent",
    "GOLD": "Золото котировки",
    "SILV": "Серебро XAG",
    "SILVER": "Серебро XAG",
    "PLAT": "Платина XPT",
    "PT": "Платина XPT",
    "PALL": "Палладий XPD",
    "PD": "Палладий XPD",
    "Si": "Курс доллара рубль",
    "CR": "Курс юаня",
    "EU": "Курс евро рубль",
    "ED": "EUR USD курс",
    "IMOEX": "Индекс МосБиржи",
    "RTS": "Индекс РТС",
    "NG": "Природный газ",
}

# Common Russian colloquial words and stems to standard ticker mapping
TICKER_PATTERNS: tuple[tuple[str, str], ...] = (
    (r"(сбер[а-яё]*|sber)", "SBER"),
    (r"(газпром[а-яё]*|gazp)", "GAZP"),
    (r"(лукойл[а-яё]*|lkoh)", "LKOH"),
    (r"(роснефт[а-яё]*|rosn)", "ROSN"),
    (r"(новатэк[а-яё]*|nvtk)", "NVTK"),
    (r"(норникел[а-яё]*|gmkn)", "GMKN"),
    (r"(втб[а-яё]*|vtbr)", "VTBR"),
    (r"(яндекс[а-яё]*|yndx|ydex)", "YDEX"),
    (r"(магнит[а-яё]*|mgnt)", "MGNT"),
    (r"(тиньк[а-яё]*|т-технолог[а-яё]*|т-банк[а-яё]*|тбанк[а-яё]*|\bткс\b|\btcsg?\b)", "T"),
    (r"(полюс[а-яё]*|plzl)", "PLZL"),
    (r"(алрос[а-яё]*|alrs)", "ALRS"),
    (r"(северстал[а-яё]*|chmf)", "CHMF"),
    (r"(нлмк[а-яё]*|nlmk)", "NLMK"),
    (r"(индекс[а-яё]*\s+(?:мосбирж[а-яё]*|ммвб|moex)|мамб[а-яё]*|imoex|\bmx\b)", "IMOEX"),
    (r"(мосбирж[а-яё]*|moex)", "MOEX"),
    (r"(аэрофлот[а-яё]*|aflt)", "AFLT"),
    (r"(сургут[а-яё]*|sngs)", "SNGS"),
    (r"(татнефт[а-яё]*|tatn)", "TATN"),
    (r"(\bмтс\b|mtss)", "MTSS"),
    (r"(самол[её]т[а-яё]*|smlt)", "SMLT"),
    (r"(озон[а-яё]*|ozon)", "OZON"),
    (r"(позитив[а-яё]*|posi)", "POSI"),
    (r"(астр[аыуе]\b|astr)", "ASTR"),
    (r"(русал[а-яё]*|rual)", "RUAL"),
    (r"(фосагро|phor)", "PHOR"),
    (r"(транснефт[а-яё]*|trnfp?)", "TRNFP"),
    (r"(совкомфлот[а-яё]*|flot)", "FLOT"),
    (r"(совкомбанк[а-яё]*|svcb)", "SVCB"),
    (r"(ростелеком[а-яё]*|rtkm)", "RTKM"),
    (r"(интер\s*рао|irao)", "IRAO"),
    (r"(селигдар[а-яё]*|selg)", "SELG"),
    (r"(\bюгк\b|ugld)", "UGLD"),
    (r"(хэдхантер[а-яё]*|head)", "HEAD"),
    (r"(нефт[а-яё]*|brent|брент|wti|\bbr\b)", "BR"),
    (r"(золот[а-яё]*|gold|xau)", "GOLD"),
    (r"(доллар[а-яё]*|бакс[а-яё]*|сишк[а-яё]*|\bsi\b)", "Si"),
    (r"(юан[а-яё]*|\bcny\b|\bcr\b)", "CR"),
)

_T_CONTEXT_RE = re.compile(
    r"(?:тикер|акци[яиюей]|бумаг[аиуе]|разбери|разобрать|проанализируй|график|обзор|/ask|/desk|/trader|/chart|/snap|/pivot|/atr)\s+T(?![+\-.:0-9A-Za-zА-Яа-яЁё])"
)
_FUTURES_CODE_RE = re.compile(r"\b([A-Za-z]{2})[FGHJKMNQUVXZ](\d{1,2})\b")
_GENERIC_CONCEPT_TICKERS: frozenset[str] = frozenset({"BR", "GOLD", "Si", "CR", "IMOEX", "NG"})
_NON_TICKER_CARD_COMMANDS: frozenset[str] = frozenset(
    {
        "kelly",
        "tax",
        "bond",
        "cbr",
        "compound",
        "rr",
        "fee",
        "pnl",
        "avg",
        "margin",
        "stats",
        "types",
        "hours",
        "weekdays",
        "toptickers",
        "pulse",
        "mood",
        "breadth",
        "heatmap",
        "sectors",
        "leaders",
        "movers",
        "vol",
        "breakouts",
        "calendar",
        "events",
        "health",
        "shadow",
        "help",
        "menu",
        "glossary",
        "exp",
        "session",
        "market",
        "metals",
        "parity",
        "rub",
        "fx",
        "curve",
        "pairs",
        "topspreads",
        "divergence",
        "news",
        "digest",
        "recap",
        "week",
    }
)
_COPILOT_ALIAS_COMMANDS: frozenset[str] = frozenset({"ask", "desk", "trader", "copilot", "ai"})
_BOT_COMMANDS_MAP: dict[str, str] = dict(BOT_MENU_COMMANDS)
_COMMAND_KEYWORD_MAP: tuple[tuple[str, tuple[str, ...]], ...] = (
    (r"(налог|ндфл|сальдир|лдв)", ("tax", "fee", "pnl", "div")),
    (r"(облигац|офз|купон|ytm|доходност[ьяи]\s+к\s+погаш)", ("bond", "cbr")),
    (r"(келли|kelly)", ("kelly",)),
    (r"(ставк[аиеу]\s+цб|ключев[а-яё]+\s+ставк|lqdt|tmon|ликвидност)", ("cbr", "rub")),
    (r"(размер\s+позици|лотност|риск\s+на\s+сделк|стоп[- ]?лосс)", ("riskcalc", "atr", "rr", "risk")),
    (r"(риск\s*/\s*прибыл|r\s*:\s*r|безубыт[а-яё]+\s+винрейт)", ("rr", "riskcalc")),
    (r"(atr|волатильност|адаптивн[а-яё]+\s+стоп)", ("atr", "vol")),
    (r"(усредн|средн[а-яё]+\s+цен)", ("avg",)),
    (r"(плеч|маржинал|маржин[- ]?колл)", ("margin",)),
    (r"(дивиденд|дивгэп|отсечк)", ("div",)),
    (r"(комисс|брокерск|чист[а-яё]+\s+прибыл)", ("fee", "pnl")),
    (r"(пивот|pivot|pdh|pdl|уровн)", ("pivot", "levels")),
    (r"(сложн[а-яё]+\s+процент|просадк|реинвест)", ("compound",)),
    (r"(новост)", ("news", "digest")),
    (r"(график|сравн[а-яё]+)", ("chart", "compare", "snap")),
    (r"(фьючерс|экспирац|контанго|бэквордац|кэри|базис|перекладк)", ("exp", "curve", "basis")),
    (r"(спред|парн[а-яё]+|z[- ]?score|преф|обычк)", ("spread",)),
    (r"(корреляц)", ("corr",)),
    (r"(сектор|теплов[а-яё]+\s+карт|ширин[а-яё]+\s+рынк|лидер)", ("heatmap", "sectors", "breadth", "movers")),
    (r"(подключ|токен|ключ|т-?инвестиц|брокер|синхрониз|read[- ]?only)", ("connect", "disconnect", "portfolio")),
    (r"(портфел|позиц|стресс|избранн|заметк|дневник|алерт)", ("portfolio", "connect", "pos", "stress", "watch", "note", "journal", "alert")),
    (r"(каталог|отслеживаем[а-яё]+\s+сигнал|список\s+сигнал|какие\s+сигнал|как\s+торговать\s+сигнал|паттерн|детектор)", ("catalog", "signals", "stats", "glossary")),
    (r"(сигнал|статистик|винрейт|эффективност|час[аы]\s+торговл|дн[ия]\s+недел)", ("signals", "catalog", "stats", "hours", "weekdays", "toptickers")),
    (r"(металл|золот|серебр|платин|паллади|паритет|сырь)", ("metals", "divergence")),
    (r"(рубл|валют|юан|доллар|si\b|cr\b)", ("rub",)),
    (r"(сесси|расписани|клиринг|календар|макро)", ("session", "calendar")),
    (r"(пульс|настроени|эмоц|страх|эйфори)", ("pulse", "market")),
    (r"(shadow|здоров|состояни|бюджет|лент)", ("shadow", "health")),
    (r"(словар|термин|глоссар)", ("glossary",)),
)

_BOT_HELP_PATTERNS: tuple[str, ...] = (
    r"как[а-яё]+\s+команд",
    r"что\s+делает\s+/",
    r"как\s+работает\s+/",
    r"что\s+умеет\s+бот",
    r"как\s+пользоваться",
    r"чем\s+посчитать",
    r"где\s+посмотреть",
    r"как\s+посчитать\s+в\s+боте",
    r"список\s+команд",
)

_CONCEPTUAL_PATTERNS: tuple[str, ...] = (
    r"\bчто\s+такое\b",
    r"\bкак\s+работает\b",
    r"\bкак\s+рассчитыва",
    r"\bкак\s+считать\b",
    r"\bкак\s+считается\b",
    r"\bобъясни\s+термин",
    r"\bв\s+ч[её]м\s+разница\b",
    r"\bчем\s+отличается\b",
    r"\bформул[аыуе]\b",
    r"\bчто\s+значит\b",
    r"\bкак\s+устроен",
)

_CLARIFYING_FOLLOWUP_PATTERNS: tuple[str, ...] = (
    r"\bчто\s+за\b",
    r"\bоткуда\b",
    r"\bпочему\s+так\b",
    r"\bпри\s+ч[её]м\s+тут\b",
    r"\bподробнее\b",
    r"\bпоясни\b",
    r"\bобъясни\b",
    r"\bне\s+понял",
    r"\bкакие\s+цифры\b",
    r"\bа\s+если\b",
    r"\bкакая\s+новость\b",
    r"\bчто\s+имеется\s+в\s+виду\b",
)

_PORTFOLIO_PATTERNS: tuple[str, ...] = (
    r"\bмой\s+портфел",
    r"\bмои\s+позици",
    r"\bмоя\s+позици",
    r"\bпортфел[ьяюем]",
    r"\bмои\s+алерт",
    r"\bмо[её]\s+избранн",
    r"\bмой\s+риск\b",
    r"\bмои\s+сделк",
    r"\bдневник\s+сделок",
    r"\bчто\s+у\s+меня\s+в\s+портфел",
    r"\bмои\s+заметк",
)

_MARKET_OVERVIEW_PATTERNS: tuple[str, ...] = (
    r"\bчто\s+с\s+рынком\b",
    r"\bчто\s+на\s+рынке\b",
    r"\bкак\s+рынок\b",
    r"\bобзор\s+рынка\b",
    r"\bчто\s+сегодня\s+происходит\b",
    r"\bчто\s+происходит\s+на\s+рынке\b",
    r"\bпочему\s+вс[её]\s+падает\b",
    r"\bпочему\s+вс[её]\s+раст[её]т\b",
    r"\bглавные\s+новости\b",
    r"\bкакие\s+новости\b",
    r"\bставк[аиеу]\s+цб\b",
    r"\bключев[а-яё]+\s+ставк",
    r"\bмакро\b",
    r"\bсектор[аы]?\b",
    r"\bфон\s+рынка\b",
    r"\bнастроение\s+рынка\b",
    r"\bширина\s+рынка\b",
    r"\bчто\s+с\s+рубл[её]м\b",
    r"\bторги\s+сегодня\b",
    r"\bрынок\s+сегодня\b",
    r"\bчто\s+по\s+рынку\b",
    r"\bчто\s+на\s+moex\b",
    r"\bчто\s+на\s+мосбирж",
)

_SLASH_CMD_RE = re.compile(r"(?:^|\s)/([a-z]{2,15})\b")
_BARE_CMD_WITH_ARG_RE = re.compile(r"\b([a-z]{3,12})\s+(?:\d|help|справк|как)", re.IGNORECASE)
_BARE_CMD_MENTION_RE = re.compile(
    r"(?:команд[аыуе]|утилит[аыуе]|калькулятор)\s+([a-z]{2,12})\b",
    re.IGNORECASE,
)


_SIGNAL_CATALOG_PATTERNS: tuple[str, ...] = (
    r"сигнал[а-яё]*",
    r"паттерн[а-яё]*",
    r"детектор[а-яё]*",
    r"отслежива[а-яё]*",
    r"каталог",
    r"ловушк[а-яё]*",
    r"сняти[а-яё]*\s+(?:стоп|максим|минимум|pdh|pdl)",
    r"пин[- ]?бар",
    r"импульс[а-яё]*",
    r"комбо",
    r"вакуум",
    r"дисбаланс",
    r"\bobi\b",
    r"\bfvg\b",
    r"\bpdh\b",
    r"\bpdl\b",
    r"judas",
    r"джудас",
    r"позиционирован",
    r"агрессор",
    r"полк[аиуе]",
    r"сжати[а-яё]*\s+ои",
    r"shadow",
    r"интерпрет",
)


def _needs_signal_catalog_context(
    query_text: str,
    *,
    reply_to_text: str | None = None,
    reply_meta_command: str | None = None,
) -> bool:
    if (reply_meta_command or "").strip().lower() == "sig:ask":
        return True
    q_low = (query_text or "").lower()
    if any(re.search(pat, q_low) for pat in _SIGNAL_CATALOG_PATTERNS):
        return True
    if reply_to_text:
        r_low = reply_to_text.lower()
        return any(
            marker in r_low
            for marker in (
                "снятие стопов",
                "ловушка",
                "подтверждённый импульс",
                "дисбаланс стакана",
                "скачок индикатора obi",
                "всплеск объёма",
                "расширение спреда",
                "пин-бар",
                "запертый",
                "сжатием ои",
                "fvg",
                "pdh",
                "pdl",
            )
        )
    return False


class CopilotIntentKind(StrEnum):
    """High-level intent classification for Trade Desk Copilot queries."""

    FOLLOWUP_ON_MESSAGE = "followup_on_message"
    BOT_COMMAND_HELP = "bot_command_help"
    CONCEPTUAL_EDUCATION = "conceptual_education"
    INSTRUMENT_ANALYSIS = "instrument_analysis"
    MARKET_OVERVIEW = "market_overview"
    PORTFOLIO_QUESTION = "portfolio_question"


@dataclass(frozen=True, slots=True)
class CopilotRoutingDecision:
    """Deterministic routing decision specifying exactly which context to attach."""

    intent_kind: CopilotIntentKind
    target_ticker: str | None
    matched_commands: tuple[str, ...]
    needs_live_market_quote: bool
    needs_market_overview: bool
    needs_ticker_news: bool
    needs_portfolio_context: bool
    needs_command_docs: bool
    allow_trade_setup_sections: bool
    needs_signal_catalog: bool = False


_GLOBAL_MACRO_COMMODITY_ROOTS: frozenset[str] = frozenset(
    {
        "SV",
        "SILV",
        "SILVER",
        "GD",
        "GL",
        "GOLD",
        "PT",
        "PLAT",
        "PD",
        "PALL",
        "BR",
        "BM",
        "NG",
        "SI",
        "CR",
        "EU",
        "ED",
        "MX",
        "RI",
        "IMOEX",
        "RTS",
    }
)

_COMMODITY_FX_NEWS_QUERIES: dict[str, str] = {
    "SV": "Серебро XAG цена ФРС",
    "SILV": "Серебро XAG цена ФРС",
    "SILVER": "Серебро XAG цена ФРС",
    "GD": "Золото XAU цена ФРС",
    "GL": "Золото XAU цена ФРС",
    "GOLD": "Золото XAU цена ФРС",
    "PT": "Платина XPT цены рынок",
    "PLAT": "Платина XPT цены рынок",
    "PD": "Палладий XPD цены рынок",
    "PALL": "Палладий XPD цены рынок",
    "BR": "Нефть Brent ОПЕК цены",
    "BM": "Нефть Brent ОПЕК цены",
    "NG": "Природный газ Henry Hub цены",
    "SI": "Курс доллара рубль ЦБ",
    "CR": "Курс юаня рубль ЦБ",
    "EU": "Курс евро рубль ЦБ",
    "ED": "EUR USD ФРС ЕЦБ",
    "MX": "Индекс МосБиржи новости ЦБ",
    "IMOEX": "Индекс МосБиржи новости ЦБ",
    "RI": "Индекс РТС рынок новости",
    "RTS": "Индекс РТС рынок новости",
}

_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_URL_GENERIC_SEGMENTS: frozenset[str] = frozenset(
    {
        "economic",
        "calendar",
        "news",
        "article",
        "articles",
        "story",
        "stories",
        "ru",
        "en",
        "us",
        "html",
        "htm",
        "php",
        "www",
        "amp",
        "markets",
        "commodities",
        "index",
    }
)
_EXPLICIT_WEB_CHECK_RE = re.compile(
    r"(в\s+интернете|проверь\s+в\s+сети|в\s+сети\s+проверь|погугли|скинул\s+ссылк)",
    re.IGNORECASE,
)
_EVENT_CHALLENGE_RE = re.compile(
    r"(точно\s+нет|как\s+это\s+нет|разве\s+нет|сегодня\s+же|а\s+сегодня|во\s+сколько\s+публикац|когда\s+публикац)",
    re.IGNORECASE,
)
_MACRO_CALENDAR_RE = re.compile(
    r"(fomc|фрс|федрезерв|минутк[а-яё]*|протокол[а-яё]*|fed\s+minutes|\bcpi\b|инфляци[а-яё]*\s+сша|\bnfp\b|nonfarm|пауэлл|powell|ставк[а-яё]*|ецб|\becb\b|опек|\bopec\b|запас[а-яё]*\s+нефти|запас[а-яё]*\s+газа|\beia\b|экономическ[а-яё]+\s+календар|макрокалендар|росстат)",
    re.IGNORECASE,
)
_FACTCHECK_STOPWORDS: frozenset[str] = frozenset(
    {
        "ало",
        "алло",
        "проверь",
        "интернете",
        "сети",
        "точно",
        "как",
        "это",
        "нет",
        "разве",
        "сегодня",
        "же",
        "публикация",
        "публикации",
        "будет",
        "есть",
        "ли",
        "во",
        "сколько",
        "когда",
        "погугли",
        "пожалуйста",
        "мде",
        "мдее",
        "мдеее",
        "ну",
        "вот",
        "по",
        "на",
        "за",
        "из",
        "для",
        "что",
        "тут",
        "там",
        "или",
    }
)


def _normalize_macro_root(ticker: str) -> str:
    clean = (ticker or "").strip().upper()
    if not clean:
        return ""
    if clean in _GLOBAL_MACRO_COMMODITY_ROOTS:
        return clean
    fut_match = re.match(r"^([A-Z]{2})[FGHJKMNQUVXZ]\d{1,2}$", clean)
    if fut_match:
        return fut_match.group(1)
    return clean


def is_global_macro_or_commodity_ticker(ticker: str, base_ticker: str = "") -> bool:
    """Return True for global commodity, FX, or index futures driven by macro events."""
    t_norm = _normalize_macro_root(ticker)
    b_norm = _normalize_macro_root(base_ticker)
    return t_norm in _GLOBAL_MACRO_COMMODITY_ROOTS or b_norm in _GLOBAL_MACRO_COMMODITY_ROOTS


def build_copilot_news_search_query(ticker: str, base_ticker: str = "") -> str:
    """Build an asset-appropriate news search query (macro/commodity vs MOEX equity)."""
    for cand in (base_ticker, ticker):
        norm = _normalize_macro_root(cand)
        if norm in _COMMODITY_FX_NEWS_QUERIES:
            return _COMMODITY_FX_NEWS_QUERIES[norm]
    key = (base_ticker or ticker or "").strip()
    search_name = COMPANY_SEARCH_NAMES.get(key) or COMPANY_SEARCH_NAMES.get(key.upper()) or key
    return f"{search_name} акции котировки новости МосБиржа"


def _extract_url_slug_tokens(text: str) -> list[str]:
    tokens: list[str] = []
    for url in _URL_RE.findall(text or ""):
        path_part = re.sub(r"^https?://[^/]+", "", url, flags=re.IGNORECASE)
        path_part = path_part.split("?", 1)[0].split("#", 1)[0]
        for seg in re.split(r"[/\-_.,]+", path_part):
            s = seg.strip().lower()
            if len(s) < 2 or s.isdigit() or s in _URL_GENERIC_SEGMENTS:
                continue
            if s not in tokens:
                tokens.append(s)
    return tokens


def extract_user_factcheck_query(
    query_text: str,
    *,
    reply_to_text: str | None = None,
) -> str | None:
    """Extract a concise web/macro fact-check query when the user cites events, links, or challenges facts."""
    raw_q = (query_text or "").strip()
    if not raw_q:
        return None
    has_url = bool(_URL_RE.search(raw_q))
    has_web_req = bool(_EXPLICIT_WEB_CHECK_RE.search(raw_q))
    has_challenge = bool(_EVENT_CHALLENGE_RE.search(raw_q))
    has_macro = bool(_MACRO_CALENDAR_RE.search(raw_q))
    if not (has_url or has_web_req or has_challenge or has_macro):
        return None

    parts: list[str] = []
    seen: set[str] = set()

    def _add(tok: str) -> None:
        clean = tok.strip()
        if not clean:
            return
        low = clean.lower()
        if low in seen or low in _FACTCHECK_STOPWORDS:
            return
        seen.add(low)
        parts.append(clean)

    # 1. URL slug keywords first (e.g. fomc-meeting-minutes-108 -> fomc meeting minutes)
    if has_url:
        for tok in _extract_url_slug_tokens(raw_q):
            _add(tok)

    # 2. Meaningful words from user query (excluding URLs and punctuation)
    text_no_url = _URL_RE.sub(" ", raw_q)
    for tok in re.findall(r"[A-Za-zА-Яа-яЁё0-9]{2,}", text_no_url):
        low = tok.lower()
        if tok.isdigit() or low in _FACTCHECK_STOPWORDS:
            continue
        _add(tok)

    # 3. For short follow-up challenges / web checks, inherit macro terms from replied message
    if (has_challenge or has_web_req or has_url) and reply_to_text:
        for m in _MACRO_CALENDAR_RE.finditer(reply_to_text):
            _add(m.group(0))

    if not parts:
        return None
    query = " ".join(parts)
    if len(query) > 120:
        query = query[:120].rsplit(" ", 1)[0].strip()
    return query or None


def needs_live_web_factcheck(
    query_text: str,
    *,
    reply_to_text: str | None = None,
) -> bool:
    """Return True when Gemini live Google Search verification should run for this query."""
    return extract_user_factcheck_query(query_text, reply_to_text=reply_to_text) is not None


def resolve_base_ticker(ticker: str) -> str:
    """Resolve futures contract code (e.g. GZZ6, SRZ6) to underlying asset (e.g. GAZP, SBER)."""
    fut_match = re.match(r"^([A-Za-z]{2})[FGHJKMNQUVXZ]\d{1,2}$", ticker)
    if fut_match:
        prefix = fut_match.group(1).upper()
        return FUTURES_PREFIX_MAP.get(prefix, ticker)
    return ticker


def extract_ticker_from_text(text: str) -> str | None:
    """Extract known instrument ticker or futures code from text without false positives."""
    if not text:
        return None

    # 1. Match futures contract codes: e.g. GZZ6, SRZ6, SiZ6, BRF7, CRH7
    fut_match = _FUTURES_CODE_RE.search(text)
    if fut_match:
        prefix = fut_match.group(1).upper()
        if prefix in FUTURES_PREFIX_MAP or prefix in {"EU", "SR", "GZ", "LK", "RN"}:
            return fut_match.group(0).upper()

    # 2. Match explicit contextual single-letter ticker T (never T+1 / T+2 / т.е. / т.ч.)
    if _T_CONTEXT_RE.search(text):
        return "T"

    # 3. Russian word stems (e.g. "сбер", "газпром", "нефть")
    lower = text.lower()
    for pattern, ticker in TICKER_PATTERNS:
        regex = rf"(?:^|[^\wа-яё]){pattern}(?:$|[^\wа-яё])"
        if re.search(regex, lower):
            return ticker

    # 4. Known uppercase/Latin tickers (strict whitelist, avoids acronyms like LLM, HTML, API)
    for word in re.findall(r"\b[A-Za-z0-9]{2,6}\b", text):
        w_up = word.upper()
        if w_up in KNOWN_EQUITY_TICKERS:
            return w_up
        if word == "Si":
            return "Si"

    return None


def _extract_command_mentions(query_text: str) -> list[str]:
    q_low = (query_text or "").lower()
    found: list[str] = []
    for cmd in _SLASH_CMD_RE.findall(q_low):
        if cmd in _BOT_COMMANDS_MAP and cmd not in _COPILOT_ALIAS_COMMANDS and cmd not in found:
            found.append(cmd)
    for cmd in _BARE_CMD_WITH_ARG_RE.findall(q_low):
        if cmd in _BOT_COMMANDS_MAP and cmd not in _COPILOT_ALIAS_COMMANDS and cmd not in found:
            found.append(cmd)
    for cmd in _BARE_CMD_MENTION_RE.findall(q_low):
        if cmd in _BOT_COMMANDS_MAP and cmd not in _COPILOT_ALIAS_COMMANDS and cmd not in found:
            found.append(cmd)
    return found


def find_matching_bot_commands(
    query_text: str,
    *,
    extra_commands: tuple[str, ...] = (),
    limit: int = 8,
) -> tuple[tuple[str, str], ...]:
    """Search all 75 BOT_MENU_COMMANDS by exact name, synonym, and description keywords."""
    q_low = (query_text or "").lower()
    ordered_cmds: list[str] = []

    def _add(cmd_name: str) -> None:
        clean = cmd_name.lstrip("/").lower().strip()
        if (
            clean in _BOT_COMMANDS_MAP
            and clean not in _COPILOT_ALIAS_COMMANDS
            and clean not in ordered_cmds
        ):
            ordered_cmds.append(clean)

    for cmd in extra_commands:
        _add(cmd)
    for cmd in _extract_command_mentions(q_low):
        _add(cmd)
    for pattern, mapped_cmds in _COMMAND_KEYWORD_MAP:
        if re.search(pattern, q_low):
            for mc in mapped_cmds:
                _add(mc)

    # Fallback token search against command descriptions (words >= 4 chars)
    words = [w for w in re.findall(r"[а-яёa-z]{4,}", q_low) if w not in {"какая", "какие", "команда", "команды", "такое", "работает", "посчитать", "считает", "можно", "чтобы", "нужно", "боте", "через", "этой", "этом", "подробно", "подробнее"}]
    if words and len(ordered_cmds) < limit:
        for cmd, desc in BOT_MENU_COMMANDS:
            if cmd in _COPILOT_ALIAS_COMMANDS or cmd in ordered_cmds:
                continue
            d_low = desc.lower()
            if any(w[:5] in d_low for w in words):
                ordered_cmds.append(cmd)
                if len(ordered_cmds) >= limit:
                    break

    return tuple((cmd, _BOT_COMMANDS_MAP[cmd]) for cmd in ordered_cmds[:limit])


def format_matching_bot_commands_context(
    query_text: str,
    *,
    extra_commands: tuple[str, ...] = (),
    max_chars: int = 1400,
) -> str:
    """Format matching bot commands and glossary terms for grounded LLM self-knowledge."""
    cmds = find_matching_bot_commands(query_text, extra_commands=extra_commands, limit=8)
    q_low = (query_text or "").lower()
    glossary_hits: list[tuple[str, str]] = []
    search_tokens = [
        tok
        for tok in re.findall(r"[а-яёa-z0-9]{3,}", q_low)
        if tok
        not in {
            "что",
            "как",
            "это",
            "для",
            "или",
            "при",
            "такое",
            "работает",
            "какая",
            "какие",
            "команда",
            "считает",
            "посчитать",
            "подробнее",
            "поясни",
            "объясни",
        }
    ]
    for title, desc in GLOSSARY_ENTRIES:
        t_low = title.lower()
        d_low = desc.lower()
        if any(tok[:5] in t_low or (len(tok) >= 5 and tok[:5] in d_low) for tok in search_tokens):
            glossary_hits.append((title, desc))
            if len(glossary_hits) >= 4:
                break

    if not cmds and not glossary_hits:
        return ""

    lines: list[str] = []
    if cmds:
        lines.append("Команды бота:")
        lines.extend(f"• /{cmd} — {desc}" for cmd, desc in cmds)
    if glossary_hits:
        if lines:
            lines.append("")
        lines.append("Словарь терминов:")
        lines.extend(f"• {title} — {desc}" for title, desc in glossary_hits)

    text = "\n".join(lines).strip()
    if len(text) > max_chars:
        return text[: max_chars - 1].rstrip() + "…"
    return text


_CONVERSATION_OBJECTION_RE = re.compile(
    r"^(?:там\s+нет|нет\s+расхожден|не\s+вижу|а\s+почему|но\s+ведь|подожди|не\s+согласен|не\s+правда|не\s+так|он\s+же|она\s+же|цена\s+же)",
    re.IGNORECASE,
)


def classify_copilot_intent(
    query_text: str,
    *,
    explicit_ticker: str | None = None,
    reply_to_text: str | None = None,
    reply_meta_ticker: str | None = None,
    reply_meta_command: str | None = None,
    dialogue_history_texts: tuple[str, ...] = (),
) -> CopilotRoutingDecision:
    """Deterministically route a query and decide which context sources are relevant."""
    q_raw = (query_text or "").strip()
    q_low = q_raw.lower()
    norm_reply_cmd = (reply_meta_command or "").lstrip("/").lower().strip() or None
    norm_reply_ticker = (reply_meta_ticker or "").strip() or None

    has_reply = bool((reply_to_text or "").strip() or norm_reply_cmd or norm_reply_ticker)
    explicit_cmd_mentions = _extract_command_mentions(q_low)
    matched_cmd_pairs = find_matching_bot_commands(
        q_raw,
        extra_commands=(norm_reply_cmd,) if norm_reply_cmd and norm_reply_cmd in _BOT_COMMANDS_MAP else (),
        limit=6,
    )
    matched_cmds = tuple(cmd for cmd, _ in matched_cmd_pairs)

    is_bot_help_query = bool(
        any(re.search(pat, q_low) for pat in _BOT_HELP_PATTERNS)
        or (
            bool(explicit_cmd_mentions)
            and any(re.search(rf"/{re.escape(c)}\b", q_low) for c in explicit_cmd_mentions)
        )
    )
    is_conceptual_query = any(re.search(pat, q_low) for pat in _CONCEPTUAL_PATTERNS)
    is_clarifying_followup = any(re.search(pat, q_low) for pat in _CLARIFYING_FOLLOWUP_PATTERNS)
    is_portfolio_query = any(re.search(pat, q_low) for pat in _PORTFOLIO_PATTERNS)
    is_market_overview_query = any(re.search(pat, q_low) for pat in _MARKET_OVERVIEW_PATTERNS)
    needs_catalog = _needs_signal_catalog_context(
        q_raw,
        reply_to_text=reply_to_text,
        reply_meta_command=norm_reply_cmd,
    )

    query_ticker = (explicit_ticker or "").strip() or extract_ticker_from_text(q_raw)

    # Case A: Bot command help or pure conceptual/educational query
    if is_bot_help_query and not explicit_ticker and not (query_ticker and not is_conceptual_query):
        return CopilotRoutingDecision(
            intent_kind=CopilotIntentKind.BOT_COMMAND_HELP,
            target_ticker=None,
            matched_commands=matched_cmds,
            needs_live_market_quote=False,
            needs_market_overview=False,
            needs_ticker_news=False,
            needs_portfolio_context=False,
            needs_command_docs=True,
            allow_trade_setup_sections=False,
            needs_signal_catalog=needs_catalog,
        )

    if (
        is_conceptual_query
        and not explicit_ticker
        and not has_reply
        and (not query_ticker or query_ticker in _GENERIC_CONCEPT_TICKERS)
    ):
        return CopilotRoutingDecision(
            intent_kind=CopilotIntentKind.CONCEPTUAL_EDUCATION,
            target_ticker=None,
            matched_commands=matched_cmds,
            needs_live_market_quote=False,
            needs_market_overview=False,
            needs_ticker_news=False,
            needs_portfolio_context=False,
            needs_command_docs=bool(matched_cmds),
            allow_trade_setup_sections=False,
            needs_signal_catalog=needs_catalog,
        )

    # Case B: Personal portfolio question
    if is_portfolio_query:
        return CopilotRoutingDecision(
            intent_kind=CopilotIntentKind.PORTFOLIO_QUESTION,
            target_ticker=query_ticker,
            matched_commands=matched_cmds,
            needs_live_market_quote=bool(query_ticker),
            needs_market_overview=not bool(query_ticker),
            needs_ticker_news=False,
            needs_portfolio_context=True,
            needs_command_docs=bool(matched_cmds),
            allow_trade_setup_sections=False,
            needs_signal_catalog=needs_catalog,
        )

    # Case C: Follow-up on a replied message or bot card
    if has_reply:
        reply_ticker = query_ticker or norm_reply_ticker
        if not reply_ticker and norm_reply_cmd not in _NON_TICKER_CARD_COMMANDS:
            reply_ticker = extract_ticker_from_text(reply_to_text or "")
        if (
            not reply_ticker
            and norm_reply_cmd not in _NON_TICKER_CARD_COMMANDS
            and dialogue_history_texts
        ):
            for hist_text in reversed(dialogue_history_texts):
                candidate = extract_ticker_from_text(hist_text)
                if candidate:
                    reply_ticker = candidate
                    break

        is_card_reply = bool(norm_reply_cmd and norm_reply_cmd in _BOT_COMMANDS_MAP)
        if is_card_reply and not query_ticker:
            allow_quote = bool(reply_ticker and not is_clarifying_followup and not is_conceptual_query)
            return CopilotRoutingDecision(
                intent_kind=CopilotIntentKind.FOLLOWUP_ON_MESSAGE,
                target_ticker=reply_ticker,
                matched_commands=matched_cmds,
                needs_live_market_quote=allow_quote,
                needs_market_overview=bool(not reply_ticker and is_market_overview_query),
                needs_ticker_news=allow_quote,
                needs_portfolio_context=False,
                needs_command_docs=True,
                allow_trade_setup_sections=allow_quote,
                needs_signal_catalog=needs_catalog,
            )

        allow_setup = bool(reply_ticker and not is_clarifying_followup and not is_conceptual_query)
        return CopilotRoutingDecision(
            intent_kind=CopilotIntentKind.FOLLOWUP_ON_MESSAGE,
            target_ticker=reply_ticker,
            matched_commands=matched_cmds,
            needs_live_market_quote=bool(reply_ticker),
            needs_market_overview=bool(not reply_ticker and is_market_overview_query),
            needs_ticker_news=bool(reply_ticker),
            needs_portfolio_context=False,
            needs_command_docs=bool(matched_cmds),
            allow_trade_setup_sections=allow_setup,
            needs_signal_catalog=needs_catalog,
        )

    # Case D: Broad market / macro overview (treat "на рынке MOEX" / "на Мосбирже" as market, not stock ticker)
    explicit_moex_stock = bool(
        re.search(
            r"(?:акци[яиюей]|бумаг[аиуе]|тикер|график|разбери|разобрать|проанализируй)\s+(?:мосбирж[а-яё]*|moex)\b",
            q_low,
        )
    )
    if is_market_overview_query and (
        query_ticker is None
        or (query_ticker in {"MOEX", "IMOEX", "Si", "CR"} and not explicit_moex_stock)
    ):
        return CopilotRoutingDecision(
            intent_kind=CopilotIntentKind.MARKET_OVERVIEW,
            target_ticker=None,
            matched_commands=matched_cmds,
            needs_live_market_quote=False,
            needs_market_overview=True,
            needs_ticker_news=False,
            needs_portfolio_context=False,
            needs_command_docs=bool(matched_cmds),
            allow_trade_setup_sections=False,
            needs_signal_catalog=needs_catalog,
        )

    # Case E: Explicit instrument analysis
    if query_ticker is not None:
        return CopilotRoutingDecision(
            intent_kind=CopilotIntentKind.INSTRUMENT_ANALYSIS,
            target_ticker=query_ticker,
            matched_commands=matched_cmds,
            needs_live_market_quote=True,
            needs_market_overview=False,
            needs_ticker_news=True,
            needs_portfolio_context=False,
            needs_command_docs=bool(matched_cmds),
            allow_trade_setup_sections=not is_conceptual_query,
            needs_signal_catalog=needs_catalog,
        )

    # Case E2: Short non-reply objection continuing the recent ticker conversation
    if (
        not has_reply
        and query_ticker is None
        and dialogue_history_texts
        and _CONVERSATION_OBJECTION_RE.search(q_raw)
    ):
        for hist_text in reversed(dialogue_history_texts):
            hist_ticker = extract_ticker_from_text(hist_text)
            if hist_ticker:
                return CopilotRoutingDecision(
                    intent_kind=CopilotIntentKind.FOLLOWUP_ON_MESSAGE,
                    target_ticker=hist_ticker,
                    matched_commands=(),
                    needs_live_market_quote=True,
                    needs_market_overview=False,
                    needs_ticker_news=False,
                    needs_portfolio_context=False,
                    needs_command_docs=False,
                    allow_trade_setup_sections=False,
                    needs_signal_catalog=needs_catalog,
                )

    # Case F: General / conceptual fallback (zero unrelated ticker/portfolio bleed)
    return CopilotRoutingDecision(
        intent_kind=CopilotIntentKind.CONCEPTUAL_EDUCATION,
        target_ticker=None,
        matched_commands=matched_cmds,
        needs_live_market_quote=False,
        needs_market_overview=False,
        needs_ticker_news=False,
        needs_portfolio_context=False,
        needs_command_docs=bool(matched_cmds),
        allow_trade_setup_sections=False,
        needs_signal_catalog=needs_catalog,
    )
