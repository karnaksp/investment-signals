"""Unit tests for Phase 3 News Intelligence, deduplication, and LLM budget governor."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.adapters.redis_llm_budget import InMemoryLlmBudgetStore
from tinvest_signal_engine.domain.llm_budget import LlmBudgetPolicy, build_llm_cache_key
from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    build_deterministic_signal_analysis,
    classify_news_item,
    is_news_relevant_deterministic,
    match_tickers,
    merge_news_clusters,
)
from tinvest_signal_engine.domain.signal_llm import LlmSignalContext


def test_classify_news_detects_cbr_dividends_and_filters_noise() -> None:
    cbr = classify_news_item(
        title="Банк России сохранил ключевую ставку на уровне 18%",
        source="Interfax",
    )
    assert cbr.category == NewsEventCategory.CBR_RATE_FX
    assert cbr.impact_score >= 80

    div = classify_news_item(
        title="Совет директоров Сбербанка рекомендовал рекордные дивиденды",
        source="TASS",
    )
    assert div.category == NewsEventCategory.DIVIDENDS
    assert "SBER" in div.tickers
    assert div.sentiment == "POSITIVE"

    noise = classify_news_item(title="Гороскоп на завтра для всех знаков", source="Blog")
    assert noise.category == NewsEventCategory.NOISE
    assert noise.impact_score == 0


def test_dec19_live_false_positives_are_rejected_as_noise() -> None:
    false_positives = (
        ("TASS", "В Подмосковье первых срочников привели к присяге для службы в пожарной охране"),
        ("Interfax", "В Харьковской области начались аварийные отключения света"),
        ("TASS", "Радионова: сложно сказать, кого из фигуристов нужно включать в состав сборной"),
        ("TASS", "Эксперт Ивлев: на дне моря у Евпатории может лежать золото на 2 млрд рублей"),
        ("TASS", "Предприятия Крыма получили более 740 млн рублей на оплату работникам простоев"),
    )
    for source, title in false_positives:
        c = classify_news_item(title=title, source=source)
        assert c.category == NewsEventCategory.NOISE, f"Expected NOISE for: {title} (got {c.category})"
        assert c.impact_score == 0, f"Expected 0 impact for: {title} (got {c.impact_score})"


def test_stage151_cr_precision_and_expanded_moex_issuers() -> None:
    noise_cases = (
        ("TASS", "Ван И предостерег мировое сообщество от безконтрольного развития ИИ"),
        ("TASS", "Китай выступил против создания \"кремниевого занавеса\" в сфере ИИ"),
        ("TASS", "Расходы территориального фонда ОМС в ЛНР составят 26,1 млрд рублей"),
        ("TASS", "АИР Татарстана: китайская компания планирует запустить завод в Бугульме"),
    )
    for source, title in noise_cases:
        c = classify_news_item(title=title, source=source)
        assert c.category == NewsEventCategory.NOISE, f"Expected NOISE for: {title}"
        assert "CR" not in c.tickers

    fx = classify_news_item(title="Курс юаня на Мосбирже вырос на 0,8%", source="Prime")
    assert "CR" in fx.tickers and fx.category != NewsEventCategory.NOISE

    assert "PHOR" in match_tickers("ФосАгро увеличил экспорт удобрений")
    assert "SMLT" in match_tickers("Группа Самолет опубликовала отчет по МСФО")
    assert "SVCB" in match_tickers("Совкомбанк повысил прогноз чистой прибыли")
    assert "ASTR" in match_tickers("Группа Астра нарастила выручку")
    assert "SELG" in match_tickers("Селигдар увеличил добычу золота")
    assert "PIKK" not in match_tickers("Пиковый спрос на электроэнергию зафиксирован в регионе")


def test_stage155_cbr_pr_filtered_while_policy_kept() -> None:
    pr_cases = (
        "Начинается заявочная кампания на стажировку в Банк России",
        "Банк России оценил возможные масштабы мошенничества в ОСАГО",
        "Банк России планирует ввести единую форму КИД для страхового рынка",
        "Банк России запустил Единую среду работы с цифровыми инновациями на финансовом рынке",
    )
    for title in pr_cases:
        c = classify_news_item(title=title, source="CBR")
        assert c.category == NewsEventCategory.NOISE, f"Expected NOISE for CBR PR: {title} (got {c.category})"

    rate = classify_news_item(title="Банк России повысил ключевую ставку до 19%", source="CBR")
    assert rate.category == NewsEventCategory.CBR_RATE_FX and rate.impact_score >= 80


def test_stage159_nabiullina_lifestyle_filtered_and_9_feeds_configured() -> None:
    from tinvest_signal_engine.adapters.news_hub import DEFAULT_NEWS_FEEDS

    lifestyle = classify_news_item(
        title="Набиуллина рассказала, какой подарок хотела бы на Новый год",
        source="Prime",
    )
    assert lifestyle.category == NewsEventCategory.NOISE
    assert lifestyle.impact_score == 0

    macro = classify_news_item(
        title="Набиуллина заявила о снижении напряженности в сфере поставок энергоносителей",
        source="Prime",
    )
    assert macro.category == NewsEventCategory.CBR_RATE_FX
    assert macro.impact_score >= 70

    names = {name for name, _ in DEFAULT_NEWS_FEEDS}
    assert len(DEFAULT_NEWS_FEEDS) == 9
    assert {"VedomostiEco", "VedomostiFin", "SmartLab"} <= names


def test_stage163_smlt_si_ng_precision_and_live_noise_guards() -> None:
    plane1 = classify_news_item(
        title="Метеозонд контрабандистов врезался в самолет на ВПП в литовском аэропорту",
        source="Interfax",
    )
    assert plane1.category == NewsEventCategory.NOISE and "SMLT" not in plane1.tickers

    plane2 = classify_news_item(
        title="Киргизия возьмет в лизинг десять самолетов для запуска авиарейсов в Европу и США",
        source="Interfax",
    )
    assert plane2.category == NewsEventCategory.NOISE and "SMLT" not in plane2.tickers

    smlt_dev = classify_news_item(
        title="Путин, говоря о проблемах стройкомпаний, имел в виду Самолёт, у ПИК положение абсолютно стабильное",
        source="SmartLab",
    )
    assert smlt_dev.category != NewsEventCategory.NOISE
    assert "SMLT" in smlt_dev.tickers and "PIKK" in smlt_dev.tickers

    eu_gas = classify_news_item(
        title="Цены на газ в Европе стабилизировались на уровне 773,7 доллара за тысячу кубов",
        source="Prime",
    )
    assert "NG" in eu_gas.tickers and "SI" not in eu_gas.tickers

    usd_rub = classify_news_item(
        title="Официальный курс доллара завершил неделю на уровне 83 рублей",
        source="VedomostiFin",
    )
    assert "SI" in usd_rub.tickers

    noise_titles = (
        ("Prime", "Россия нарастила импорт киви из Южной Кореи в 3,7 раза"),
        ("SmartLab", "Россия вошла в топ-5 стран по числу долларовых миллиардеров"),
        ("VedomostiFin", "ВТБ: почти 50% родителей разрешают детям учиться копить при помощи ИИ"),
        ("SmartLab", "Европейские дипломаты призвали Зеленского смягчить критику Трампа"),
    )
    for src, title in noise_titles:
        c = classify_news_item(title=title, source=src)
        assert c.category == NewsEventCategory.NOISE, f"Expected NOISE for: {title} (got {c.category})"


def test_stage167_russian_macro_sentiment_context() -> None:
    pos_cases = (
        ("VedomostiEco", "Набиуллина назвала условие для дальнейшего снижения ключевой ставки"),
        ("Kommersant", "Набиуллина заявила о снижении напряженности в сфере поставок энергоносителей"),
        ("SmartLab", "Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года — OFAC"),
        ("VedomostiFin", "Путин отменил запрет на сделки с акциями банка"),
        ("VedomostiEco", "Костин назвал факторы, помогающие российской экономике выдерживать санкции"),
        ("TASS", "Совет директоров Сбербанка рекомендовал рекордные дивиденды"),
    )
    for src, title in pos_cases:
        c = classify_news_item(title=title, source=src)
        assert c.sentiment == "POSITIVE", f"Expected POSITIVE for: {title} (got {c.sentiment})"

    neg_cases = (
        ("VedomostiEco", "Набиуллина допустила повышение ключевой ставки в 2027 году"),
        ("Finam", "Канада ввела пошлину в 25% на ряд товаров, содержащих российскую сталь и алюминий"),
    )
    for src, title in neg_cases:
        c = classify_news_item(title=title, source=src)
        assert c.sentiment == "NEGATIVE", f"Expected NEGATIVE for: {title} (got {c.sentiment})"


def test_stage199_expanded_moex_entity_parity() -> None:
    assert "DIAS" in match_tickers("Диасофт увеличил выручку по МСФО на 20%")
    assert "BELU" in match_tickers("НоваБев Групп одобрила промежуточные дивиденды")
    assert "DATA" in match_tickers("Аренадата представила квартальный отчет по выручке")
    ph_ak = match_tickers("ФосАгро и Акрон нарастили экспорт удобрений")
    assert "PHOR" in ph_ak and "AKRN" in ph_ak
    assert "SGZH" in match_tickers("Сегежа отчиталась о реструктуризации долга")
    neg = match_tickers("Эталонный анализ data science без компаний")
    assert "ETLN" not in neg and "DATA" not in neg


def test_merge_clusters_boosts_cross_source_confirmation() -> None:
    a = classify_news_item(title="Лукойл одобрил дивиденды за полугодие", source="Prime")
    b = classify_news_item(title="Лукойл одобрил дивиденды за полугодие", source="Interfax")
    assert a.cluster_id == b.cluster_id
    merged = merge_news_clusters(a, b)
    assert len(merged.sources) == 2
    assert merged.impact_score >= a.impact_score + 10 or merged.impact_score == 100


def test_deterministic_gatekeeper_and_fallback_card() -> None:
    assert is_news_relevant_deterministic("SBER", "Сбербанк утвердил дивиденды")
    assert not is_news_relevant_deterministic("SBER", "Гороскоп на неделю")
    assert is_news_relevant_deterministic("GD", "ЦБ РФ изменил ключевую ставку")

    ctx = LlmSignalContext(
        ticker="SRZ6",
        signal_type="bull_trap_short",
        price_change_pct=-0.6,
        volume_ratio=2.3,
        market_regime="Боковик · Основная сессия",
    )
    result = build_deterministic_signal_analysis(ctx, reason="daily_budget_exhausted")
    assert result.trade_bias == "SHORT"
    assert result.tokens_used == 0
    assert "deterministic" in result.model_used


def test_llm_budget_enforces_feature_and_total_quotas() -> None:
    policy = LlmBudgetPolicy(
        daily_total_tokens=10_000,
        quotas_pct={"signal_enrichment": 50, "copilot": 20},
    )
    store = InMemoryLlmBudgetStore(
        policy=policy,
        clock=lambda: datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc),
    )
    assert store.allow(feature="signal_enrichment", estimated_tokens=2000)
    store.record_usage(feature="signal_enrichment", tokens_used=4500)
    assert not store.allow(feature="signal_enrichment", estimated_tokens=1000)
    # Copilot still has its own quota!
    assert store.allow(feature="copilot", estimated_tokens=1500)
    snap = store.snapshot()
    assert snap.total_used == 4500
    assert snap.remaining == 5500

    k1 = build_llm_cache_key(
        ticker="SBER", signal_type="price_jump", direction="up", regime="RANGE", news_titles=("A", "B")
    )
    k2 = build_llm_cache_key(
        ticker="sber", signal_type="PRICE_JUMP", direction="UP", regime="RANGE", news_titles=("B", "A")
    )
    assert "OZON" not in match_tickers("Росгидромет запустил метеозонд в Арктике")
    assert "OZON" in match_tickers("Ozon увеличил оборот на 45%")
    assert "OZON" in match_tickers("Акции Озон выросли на Мосбирже")
    assert "BR" in match_tickers("Цены на нефть Brent поднялись выше $75")
    assert "SBER" in match_tickers("Прибыль Сбера выросла по РСБУ")
    assert k1 == k2


def test_stage219_live_newshub_precision_v2() -> None:
    protest = classify_news_item(
        title="В Париже при несогласованных акциях протеста задержали 44 человека",
        source="TASS",
    )
    assert protest.category == NewsEventCategory.NOISE

    canada = classify_news_item(
        title="Канада ввела пошлину в 25% на ряд товаров, содержащих российскую сталь и алюминий",
        source="Interfax",
    )
    for tkr in ("RUAL", "CHMF", "NLMK", "MAGN"):
        assert tkr in canada.tickers
    assert canada.sentiment == "NEGATIVE"

    cbr = classify_news_item(
        title="Ставку разминают к росту // ЦБ ужесточил сигнал о своих будущих действиях",
        source="Kommersant",
    )
    assert cbr.category == NewsEventCategory.CBR_RATE_FX
    assert cbr.impact_score >= 75
    assert cbr.sentiment == "NEGATIVE"

    hormuz = classify_news_item(
        title="КСИР сообщил о подрыве двух танкеров в районе Ормузского пролива",
        source="TASS",
    )
    assert hormuz.category == NewsEventCategory.OPEC_ENERGY
    assert "BR" in hormuz.tickers
    assert hormuz.impact_score >= 70

    pikk = classify_news_item(
        title="Хуснуллин вслед за Песковым также подтвердил, что положение девелопера ПИК стабильное",
        source="Interfax",
    )
    assert "PIKK" in pikk.tickers
    assert pikk.sentiment == "POSITIVE"

    gasoline = classify_news_item(
        title="Правительство продлило действие сниженного до 10% норматива продаж бензина на бирже",
        source="Interfax",
    )
    assert gasoline.sentiment != "NEGATIVE"


def test_stage251_252_fuzzy_dedup_and_newshub_precision_v3() -> None:
    from datetime import datetime, timezone
    import json
    from tinvest_signal_engine.adapters.news_hub import (
        KEY_CLUSTER_HASH,
        KEY_CLUSTERS_ZSET,
        RedisNewsHubStore,
    )
    from tinvest_signal_engine.domain.news_intelligence import are_similar_headlines

    # Fuzzy match: rephrased gasoline norm headlines
    assert are_similar_headlines(
        "Правительство продлило действие сниженного до 10% норматива продаж бензина на бирже",
        "Кабмин продлил до 31 марта действие сниженного норматива продаж бензина на бирже",
    )
    # Fuzzy match: rephrased Lukoil OFAC license headlines (with shared ticker LKOH)
    assert are_similar_headlines(
        "США продлили лицензию на продажу зарубежных активов «ЛУКОЙЛа» до 23 января",
        "Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года — OFAC",
        tickers_a=("LKOH",),
        tickers_b=("LKOH",),
    )
    # Unrelated CBR headlines must NOT merge
    assert not are_similar_headlines(
        "Банк России и ФНС создадут механизм выявления теневых доходов бизнеса",
        "ЦБ повысил официальный курс доллара на 19 декабря до 83,4458 рубля",
    )

    # RedisNewsHubStore.upsert_cluster merges 2 rephrased Lukoil items into 1 cluster
    class _FakePipe:
        def __init__(self, r: "_FakeNewsRedis") -> None:
            self._r = r
            self._ops: list[tuple] = []

        def hset(self, k: str, field: str, val: str) -> None:
            self._ops.append(("hset", k, field, val))

        def zadd(self, k: str, mapping: dict[str, float]) -> None:
            self._ops.append(("zadd", k, mapping))

        def expire(self, k: str, ttl: int) -> None:
            pass

        def zremrangebyrank(self, k: str, a: int, b: int) -> None:
            pass

        def zrem(self, k: str, *fields: str) -> None:
            self._ops.append(("zrem", k, fields))

        def hdel(self, k: str, *fields: str) -> None:
            self._ops.append(("hdel", k, fields))

        def execute(self) -> None:
            for op in self._ops:
                if op[0] == "hset":
                    self._r.hashes.setdefault(op[1], {})[op[2]] = op[3]
                elif op[0] == "zadd":
                    self._r.zsets.setdefault(op[1], {}).update(op[2])
                elif op[0] == "zrem":
                    zs = self._r.zsets.setdefault(op[1], {})
                    for f in op[2]:
                        zs.pop(f, None)
                elif op[0] == "hdel":
                    hs = self._r.hashes.setdefault(op[1], {})
                    for f in op[2]:
                        hs.pop(f, None)

    class _FakeNewsRedis:
        def __init__(self) -> None:
            self.hashes: dict[str, dict[str, str]] = {}
            self.zsets: dict[str, dict[str, float]] = {}

        def hget(self, k: str, f: str):
            return self.hashes.get(k, {}).get(f)

        def hmget(self, k: str, fields: list[str]):
            hs = self.hashes.get(k, {})
            return [hs.get(f) for f in fields]

        def zcard(self, k: str) -> int:
            return len(self.zsets.get(k, {}))

        def zrevrange(self, k: str, start: int, end: int):
            items = sorted(self.zsets.get(k, {}).items(), key=lambda kv: kv[1], reverse=True)
            return [it[0] for it in items[start : end + 1]]

        def zrange(self, k: str, start: int, end: int):
            items = sorted(self.zsets.get(k, {}).items(), key=lambda kv: kv[1])
            return [it[0] for it in items[start : end + 1]]

        def pipeline(self) -> _FakePipe:
            return _FakePipe(self)

    rc = _FakeNewsRedis()
    store = RedisNewsHubStore(rc)
    t0 = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
    c1 = classify_news_item(
        title="США продлили лицензию на продажу зарубежных активов «ЛУКОЙЛа» до 23 января",
        source="Interfax",
        published_at=t0,
    )
    c2 = classify_news_item(
        title="Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года — OFAC",
        source="Prime",
        published_at=datetime(2026, 12, 19, 11, 0, tzinfo=timezone.utc),
    )
    store.upsert_cluster(c1)
    merged = store.upsert_cluster(c2)
    assert len(rc.hashes[KEY_CLUSTER_HASH]) == 1
    assert len(rc.zsets[KEY_CLUSTERS_ZSET]) == 1
    assert set(merged.sources) == {"Interfax", "Prime"}
    assert merged.impact_score > max(c1.impact_score, c2.impact_score)

    # Op-ed / commentary downgrades
    guardian = classify_news_item(
        title="Guardian: западные санкции никак не сказываются на России",
        source="Prime",
    )
    assert guardian.category == NewsEventCategory.GENERAL_MARKET
    assert guardian.sentiment == "NEUTRAL"
    assert guardian.impact_score < 60

    germany = classify_news_item(
        title="В Германии раскритиковали новые санкции ЕС против России",
        source="TASS",
    )
    assert germany.category == NewsEventCategory.GENERAL_MARKET
    assert germany.sentiment == "NEUTRAL"
    assert germany.impact_score < 60

    # Hawkish CBR bearish scenario -> NEGATIVE
    bearish = classify_news_item(
        title='"Медвежий" сценарий: жесткий сигнал ЦБ развел рубль и рынок, считают аналитики',
        source="Interfax",
    )
    assert bearish.sentiment == "NEGATIVE"

    # Bond coupon default must NOT be classified as DIVIDENDS
    bond_def = classify_news_item(
        title="ЛКХ выплатил просроченный купон на 1,2 млн руб. по облигациям БО-02 после дефолта",
        source="Interfax",
    )
    assert bond_def.category != NewsEventCategory.DIVIDENDS


def test_stage279_expand_news_ticker_tags_and_matching() -> None:
    from tinvest_signal_engine.domain.news_intelligence import (
        cluster_matches_ticker,
        expand_news_ticker_tags,
    )

    assert "BR" in expand_news_ticker_tags("BMF7")
    assert cluster_matches_ticker(("BR",), "BMF7") is True
    assert "SI" in expand_news_ticker_tags("SIH7")
    assert cluster_matches_ticker(("SI",), "SIH7") is True
    assert "GD" in expand_news_ticker_tags("GOLD")
    assert cluster_matches_ticker(("GD",), "GDH7") is True
    assert "IMOEX" in expand_news_ticker_tags("MXH7")
    assert cluster_matches_ticker(("IMOEX",), "MXH7") is True
    assert "SBER" in expand_news_ticker_tags("SRH7")
    assert "YDEX" in expand_news_ticker_tags("YNDX")
    assert cluster_matches_ticker(("LKOH",), "BMF7") is False
