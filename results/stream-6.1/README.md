# 6.1. Автономный прогон METAR и PIREP

Повторный прогон 21.12.2026 UTC на `feat/stream-processing` с базой
`dc64d55`. Новый Compose-проект `awm-e2e-61-midnight-9c42`, Kafka 4.2.2,
PostgreSQL 17.12, отдельная RocksDB. Штатный processor, DB sink и Streamlit
запущены с хоста. Chromium открыл режим Live с отметкой «ПО ДАННЫМ POSTGRESQL».

## Контрольные записи

Все времена UTC. Ключ окна — `(EHAM, 2026-12-20T23:00:00Z)`, границы
`[20.12 23:00, 21.12 00:00)`. Kafka-позиции записаны как партиция:offset.

| Слой | Ожидание и результат |
|---|---|
| `metar.raw` | Ключ EHAM. `e2e61-metar-1` 20.12 23:05 на 2:0, `e2e61-metar-2-alert` 20.12 23:30 на 2:1 и 2:2, `e2e61-metar-3-close` 21.12 00:10 на 2:3. В БД по одной строке с совпадающим payload на каждый ID |
| `metar.stats` | Текущие версии на 2:0 и 2:1. Повтор метрики не изменил. После закрывающей сводки открыт следующий час на 2:3 и опубликован один финал целевого окна на 2:4. В БД по одной строке на ключ окна, целевое обновилось до `is_final=true` |
| `metar.alerts` | `low_visibility` (800 < 1000 м) и `wind_gust` (35 ≥ 35 уз.) по одному на `e2e61-metar-2-alert` и `e2e61-metar-3-close`. Позиции 2:0–1 и 2:3–4. В БД четыре строки с совпадающими payload |
| Chromium Live, METAR | Карточка EHAM сменилась с **20.12.2026, 23:30 UTC** на **21.12.2026, 00:10 UTC**. Температура 2 °C, ветер 20 уз., порывы 35 уз., видимость 800 м, точка росы 2 °C, QNH 1010 гПа. На каждом экране по одной метке каждого из двух правил последнего наблюдения. На всех шести графиках точка сохранила дату 20.12 и час 23:00, полый символ сменился заполненным |
| `pirep.raw` → `pirep_raw` | По одному `demo-p1`, `demo-p2` и `e2e61-pirep-raw` на 5:0, 3:0 и 4:0. Ключи равны ID, payload совпали с БД. Replay обновил `ingested_at` |
| Chromium Live, PIREP | Одна запись «Турбулентность (лёгкая)» из контрольной копии `e2e61-pirep-raw`, 20.12 23:40 UTC, 9000 фут., координаты неизвестны. У архивных `demo-p1` и `demo-p2` пустые структурированные слои и время вне периода Live, их путь проверен до БД |

| Версия окна EHAM 23:00 | Наблюдения | Темп., °C | Ветер, уз. | Видимость, м | Точка росы, °C | Порывы, уз. | QNH, гПа |
|---|---:|---:|---:|---:|---:|---:|---:|
| Первый текущий снимок | 1 | 4 | 12 | null | 3 | null | 1012 |
| Второй текущий снимок | 2 | 3 | 20 | 800 | 2.5 | 35 | 1011 |
| Финал | 2 | 3 | 20 | 800 | 2.5 | 35 | 1011 |

## Изоляция транзакций DB sink

После проверки финала штатный processor остановлен. Тестовый запуск с той же
группой и RocksDB отменил реальный checkpoint `e2e61-metar-abort` с ключом
`ZZZZ` после отправки выходов в Kafka и завершился с кодом 42. Отдельная
публикация исходного `metar.raw` была видна на 2:4 и сохранена DB sink.

Аудит обнаружил физические позиции отменённых выходов через
`read_uncommitted`. В каждую из этих партиций он отправил позже по одной
транзакционно подтверждённой записи с отдельным ключом `e2e61-barrier`.
Барьерные записи используют отдельные ключи уникальности и не перезаписывают
строки пробы отмены. Аудит дождался записи обеих в PostgreSQL и подтверждённых
позиций группы `db-sink-pirep-raw-v1` не меньше позиции барьера плюс один.
После этого он сверил отсутствие отменённых выходов в PostgreSQL.

| Топик | Отменённые позиции | Подтверждённый барьер | Позиция группы DB sink | Отменённых в PostgreSQL |
|---|---|---|---:|---:|
| `metar.stats` | 5:0, окно `(ZZZZ, 2026-12-21T00:00:00Z)` | 5:2 | 3 | 0 |
| `metar.alerts` | 5:0 и 5:1, `e2e61-metar-abort` | 5:3 | 4 | 0 |

В librdkafka 2.15.1 чтение без явного `isolation.level` совпало с
`read_committed` по позициям и payload. Три отменённые записи видны
только при `read_uncommitted`.

## Воспроизведение с чистого окружения

Из корня репозитория нужны Docker с Compose v2, Make и uv с Python 3.13.
Для каждого прогона используйте новое имя Compose-проекта и свободные
локальные порты. Настройки окружения ниже нужны во всех терминалах стенда.

```bash
export COMPOSE_PROJECT_NAME=awm-e2e-61-midnight-9c42 KAFKA_HOST_PORT=39261 POSTGRES_PORT=35561
export KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:$KAFKA_HOST_PORT" POSTGRES_HOST=127.0.0.1
export POSTGRES_DB=aviation POSTGRES_USER=aviation POSTGRES_PASSWORD=aviation_dev
export E2E61_DIR="$PWD/data/local/e2e-6.1/$COMPOSE_PROJECT_NAME"
export PROCESSOR_GROUP=metar-processor-v1 PROCESSOR_TOPIC_PREFIX=
export PROCESSOR_STATE_DIR="$E2E61_DIR/processor"
export STREAMLIT_SERVER_PORT=18661 STREAMLIT_SERVER_ADDRESS=127.0.0.1
export STREAMLIT_SERVER_HEADLESS=true STREAMLIT_BROWSER_GATHER_USAGE_STATS=false
```

```bash
uv sync --locked
uv run --no-project --with playwright==1.64.1 playwright install chromium
make config
docker compose pull kafka kafka-init postgres
docker compose up -d --pull never kafka kafka-init postgres
docker compose wait kafka-init
make ps
```

Если на чистом Linux отсутствуют системные библиотеки браузера, выполните
команду установки Playwright с `install --with-deps chromium`. Установка
браузера использует отдельное от проекта Python-окружение и не меняет
`uv.lock`. Приложения запускаются с хоста, поэтому образы приложений
собирать не нужно. Проверьте `healthy` у Kafka и PostgreSQL и код 0 у
`kafka-init`.

В трёх отдельных терминалах с тем же окружением запустите
`make run-processor`, `make run-sink`, `make run-ui`. В терминале подачи:

```bash
R=results/stream-6.1
uv run --locked python "$R/prepare.py" --midnight
replay() {
  uv run --locked python -m src.replay --type "$1" --input "$2" --rate 20 \
    --broker "$KAFKA_BOOTSTRAP_SERVERS"
}
audit() {
  PYTHONPATH=. uv run --locked python "$R/audit.py" "$@"
}
browser() {
  uv run --no-project --with playwright==1.64.1 python "$R/browser.py" "$1"
}

replay metar.raw "$E2E61_DIR/metar-open.jsonl"
replay pirep.raw data/samples/pirep.raw.jsonl
replay pirep.raw "$E2E61_DIR/pirep-live.jsonl"
audit open
browser open

replay metar.raw "$E2E61_DIR/metar-close.jsonl"
audit closed
browser closed
```

`--midnight` выбирает окно 23:00 UTC перед последней полуночью с наступившей
отметкой 00:10. Запускайте с 00:10 до 23:00 UTC, чтобы предыдущее окно
поместилось в 24 часовые точки Live. Обычный прогон без флага использует
начало текущего часа минус два часа. Оба режима строят отдельные JSONL из
`data/samples/`. Оригиналы остаются прежними. В аудитах `open` и `closed`
проверки Kafka и экрана выполняются после появления ожидаемых строк.
По умолчанию каждое ожидание строк или позиций DB sink ограничено 90 с.
Флаг `--timeout` меняет этот предел.

После `browser closed` завершите штатный processor через Ctrl+C и
убедитесь, что он остановился. DB sink оставьте запущенным.
В терминале processor с тем же окружением выполните:

```bash
PYTHONPATH=. uv run --locked python results/stream-6.1/abort_processor.py
```

В терминале подачи:

```bash
replay metar.raw "$E2E61_DIR/metar-abort.jsonl"
# Дождитесь выхода abort_processor.py с кодом 42.
audit abort
```

Ожидайте две строки `BARRIER PASS`, две `ISOLATION PASS` и
`verified abort`. Повторный аудит использует уже опубликованные барьеры.
Браузерные проверки проходят до подачи `metar-abort.jsonl`.
Подложка карты и справочник OurAirports вне проверки, внешние запросы
Chromium блокируются. После завершения процессов с хоста остановите стенд
командой `docker compose stop -t 30 kafka postgres`.

## Выполненные проверки

- На пустом стенде `audit open --timeout 1` завершился с диагностикой
  отсутствующих ID, правил и окна. При следующем вызове аудит запущен до
  подачи replay и дождался ожидаемых строк. Фазы `open`, `closed` и
  `abort` прошли.
- Chromium подтвердил переход даты на карточке и прежнюю дату часовой
  точки. Отдельно проверена команда запуска браузерного скрипта через
  окружение Playwright из инструкции.
- 36 существующих тестов replay, Kafka replay, DB sink, Dashboard и smoke
  прошли на отдельном стенде. Прошли обе проверки Ruff, конфигурация Compose,
  `git diff --check` и SHA-256 исходных JSONL.
- Повторный стенд остановлен. Тома исходного и повторного прогонов сохранены.

Артефакты повтора сохранены в
`data/local/e2e-6.1/awm-e2e-61-midnight-9c42/`: контрольные входы,
`audit-{timeout,open,closed,abort}.log`, `abort-processor.log`,
`screen-{open,closed}.png` и текст со страниц, `pytest.log`.
