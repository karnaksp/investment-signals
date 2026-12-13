import httpx

from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
from tinvest_signal_engine.domain.signal_llm import LlmSignalContext


def test_location_error_stops_request_storm_and_reports_reason(caplog):
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(400, json={"error": {
            "status": "FAILED_PRECONDITION",
            "message": "User location is not supported for the API use.",
        }})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        analyzer = GeminiLlmAnalyzer(api_key="secret-test-key", client=client)
        assert analyzer.analyze_signal(LlmSignalContext("SBER", "obi_dynamics")) is None
        assert not analyzer.is_news_relevant("SBER", "obi_dynamics", "Новость")
    assert len(requests) == 1
    assert "FAILED_PRECONDITION" in caplog.text
    assert "secret-test-key" not in caplog.text


def test_model_fallback_produces_analysis():
    requests = []

    def respond(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(404, json={"error": {"status": "NOT_FOUND"}})
        return httpx.Response(200, json={"candidates": [{"content": {"parts": [{
            "text": '{"has_catalyst": false, "catalyst_summary": "Рост активности", "trade_bias": "LONG", "confidence_score": 0.8}',
        }]}}]})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        analyzer = GeminiLlmAnalyzer(
            api_key="test-key", analyzer_model="missing-model", client=client,
        )
        result = analyzer.analyze_signal(LlmSignalContext("SBER", "aggressive_trade_burst"))
    assert result is not None
    assert result.trade_bias == "LONG"
    assert len(requests) == 2


def test_gemini_analyzer_includes_microstructure_and_benchmark():
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": (
                                        '{"has_catalyst": false, '
                                        '"orderflow_interpretation": "Преобладание агрессивных продаж", '
                                        '"market_context_summary": "Сброс позиции крупным игроком", '
                                        '"catalyst_summary": "Рыночный ордер на продажу", '
                                        '"trade_bias": "SHORT", '
                                        '"suggested_action": "BREAKOUT_FOLLOW", '
                                        '"risk_factor": "Отскок от поддержки", '
                                        '"invalidation_level": "Выше 3.220", '
                                        '"confidence_score": 0.85}'
                                    ),
                                }
                            ]
                        }
                    }
                ]
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        analyzer = GeminiLlmAnalyzer(api_key="test-key", client=client)
        ctx = LlmSignalContext(
            ticker="NGX6",
            signal_type="volume_spike",
            signed_delta_lots=-12600.0,
            delta_ratio_pct=-50.8,
            underlying_benchmark="Базовый актив — американский Henry Hub (NYMEX/США)",
            recent_signals_history=(
                "13:25 · volume_spike — Всплеск (дельта -5,000)",
            ),
        )
        result = analyzer.analyze_signal(ctx)

    assert result is not None
    assert result.trade_bias == "SHORT"
    assert result.orderflow_interpretation == "Преобладание агрессивных продаж"
    assert len(requests) == 1

    import json
    body = json.loads(requests[0].content)
    user_prompt = body["contents"][0]["parts"][0]["text"]
    assert "Дельта сделок (кумулятивная): -12,600 лотов" in user_prompt
    assert "Доля направленного объема (Delta/Volume): -50.8%" in user_prompt
    assert "Базовый актив — американский Henry Hub" in user_prompt
    assert "13:25 · volume_spike" in user_prompt

