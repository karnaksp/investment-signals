# Changelog

## Unreleased

## 1.3.0 - 2026-12-13

- Добавлены 5-минутные институциональные паттерны (`bull_trap_short`,
  `cross_metal_lead_lag`, `us_open_judas_swing`, `pdh_pdl_sweep`,
  `trapped_aggressor_engulfing`, `fvg_displacement_retest`) и расширено окно
  свежести доставки для 5-минутных паттернов (`SIGNAL_DELIVERY_FIVE_MINUTE_MAX_EVENT_AGE_SECONDS=600`).
- Добавлен субботний Telegram-дашборд статистики сигналов за неделю
  (`channel_performance_dashboard_job`, суббота 12:00 МСК) с PNG-карточкой
  и оценкой по лучшему результату среди доступных горизонтов.
- Улучшена устойчивость доставки в Telegram (10 с таймаут и быстрый failover
  адресов, безопасное логирование ошибок), оркестрации Dagster и
  переподключения `ingestor`.

## 1.2.0 - 2026-11-05

- Ужесточены пороги Telegram-сигналов, в том числе для всплесков объёма
  и пачек агрессивных сделок на TQBR и SPBFUT.
- Добавлены сигналы фьючерсной кривой по разным срокам исполнения, обновление
  каталога контрактов и восстановление обработки после сбоев Kafka.
- Добавлены карточки позиций по сырью (SHFE, CFTC, ICE) и валютным парам
  рубля (Мосбиржа), с зелёным для лонгов и красным для шортов.
- Добавлены Telegram-уведомления об открытии, закрытии, перерывах и
  возобновлении торгов по 59 расписаниям.
- CI и релиз принимают решение о Docker-сборке отдельно от объёма тестов.

## 1.1.2 - 2026-10-12

- Added the durable delivery worker to the default Compose stack so realtime
  rollout signals are actually drained from the outbox to Telegram/webhooks.
- Exposed delivery-worker health and Prometheus metrics to the existing
  operations surfaces.

## 1.1.1 - 2026-10-12

- Added a one-shot Compose migration gate so PostgreSQL and ClickHouse upgrades
  complete before detector, API, and orchestration services start.
- Pointed Dagster's runtime home at its writable persistent volume, preventing
  restart loops under the non-root production user.

## 1.1.0 - 2026-10-12

- Добавлены realtime-сигналы `confirmed_impulse_long/short`,
  `liquidity_vacuum` и `futures_positioning`: они объединяют цену, поток
  агрессивных сделок, глубину стакана и изменение открытого интереса.
- `obi_dynamics` и `aggressive_trade_burst` включены в наблюдаемый Telegram
  rollout; новые типы больше не блокируются общим cooldown по инструменту,
  но сохраняют глобальный лимит сообщений.
- Инжестор T-Invest явно запрашивает open interest вместе с trade stream, а
  OI-анализ использует аномалию изменения, а не нестационарный абсолютный
  уровень.
- Порог денежного оборота вынесен в hot-reload policy-файл: для rollout-типов
  он отключён, для остальных сигналов сохраняется базовый порог 40 млн.
- CI и tag-driven release стали change-aware: правки индикаторов запускают
  целевой набор тестов и lightweight package smoke без пересборки Docker-стека;
  зависимости, миграции, инфраструктура и неизвестные пути по-прежнему требуют
  полный test suite и production image smoke.
- Версия локального runtime больше не дублируется вручную в Dockerfile, API и
  Admin Cockpit: релиз получает её из тега/build argument, установленный пакет
  — из package metadata, а исходники без установки показывают local-version.

## 1.0.0 - 2026-10-12

- Зафиксирован первый стабильный контракт production-oriented движка:
  поток T-Invest через Kafka/Redpanda, детектирование, надёжная фиксация
  сигналов, API/Admin Cockpit и управляемая доставка.
- Добавлено автоматическое обновление ликвидной вселенной фьючерсов с
  атомарной записью конфигурации и systemd/Dagster-интеграцией.
- Доставка сигналов учитывает минимальный денежный оборот, объясняет решение
  пользователю и использует более компактные Telegram-сообщения.
- Live-shadow проверки переведены в fail-closed режим, ограничены торговыми
  сессиями и корректно переживают перезапуски после пропущенных checkpoint.
- Candle cache использует ограниченные чтения и архивы истории T-Invest;
  release image уменьшен и запускается с зафиксированным runtime fingerprint.
- Исследовательский контур отделён от стабильного продукта и не используется
  как обещание доходности или автоматическая торговая рекомендация.

## 0.2.0 - 2026-08-08

- Теневое наблюдение переведено на решения и зрелые исходы реального времени;
  исторический replay больше не определяет операционный статус живых правил.
- Добавлены безопасная ежедневная адаптивная калибровка, отдельный утренний
  retracement worker и восстановление Kafka consumer с зафиксированного offset.
- Ограничено накопление `detector_observation_outbox`, `processed_events` и
  snapshot-таблиц; добавлены индексированные batch-retention и настройки vacuum.
- ClickHouse ingestion переведён на более крупные пачки, native observation
  storage и ограниченное число фоновых merges без `OPTIMIZE FINAL`.
- Delivery различает постоянные ошибки конфигурации и временные сетевые сбои;
  рабочие процессы публикуют heartbeat для честного операционного статуса.
- Добавлена tag-driven SemVer-публикация: каждый тег `vMAJOR.MINOR.PATCH`
  проверяется полным CI до создания GitHub Release.

- Admin Cockpit screenshot script синхронизирован с текущими routes: `triage`, `signals`, `delivery`, `calibration`, `instruments`, `accuracy` и `settings`.
- Добавлена CI smoke validation для Docker/Compose production runtime image.
- Runtime fingerprint metadata (`app_version`, `commit_sha`, `build_time`) добавлена в health, readiness и admin settings responses.
- Добавлена delivery policy v3 metadata: `delivery_priority`, `delivery_channel` и `delivery_explanation_ru`.
- Experimental rollout signal types остаются `admin_only` по умолчанию; добавлены явные custom delivery rules для `admin_only`/`digest`.
- В Signal Cockpit Triage и Signals tables добавлены быстрые feedback controls `Useful`/`Noise`/`Unsure`.
- Добавлены admin APIs для feedback overview, source health, delivery simulation и accuracy empty-state summaries.
- Добавлен повторяемый DuckDB accuracy JSON output для горизонтов 1/5/15 минут.
- Добавлены CI, Dependabot, issue templates и security guidance.
