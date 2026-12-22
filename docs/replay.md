# Автономный replay METAR

`src/replay.py` публикует локальный JSONL в Kafka с заданной скоростью, не
обращаясь к AWC. Сообщения собираются через общие схемы и
`src.normalize.kafka_message`, а `ingested_at` выставляется непосредственно
перед отправкой каждого события. Парный запуск описан в разделе [Сравнение реплик](#сравнение-реплик).

## Короткий Replay с Live UI

Запустите [автономный стенд](../README.md#автономный-replay). Встроенный
Replay подаёт наблюдения за недавние часы в тот же поток, что и AWC.
Выберите EHAM в Streamlit, чтобы увидеть открытые и закрытые часовые окна,
и откройте сводку PIREP. Для наблюдения за репликами используйте
[сценарий отказа](../README.md#масштабирование-и-отказ).

## Входные данные и происхождение

Базовый набор — 67 реальных METAR для шести аэропортов, полученные из
[AWC Data API](https://aviationweather.gov/data/api/) 21.12.2026 в
`16:58:44 UTC`:

```text
https://aviationweather.gov/api/data/metar?ids=LFPG%2CEDDF%2CEHAM%2CKDEN%2CEGLL%2CKSFO&format=json&hours=6
```

Сырой ответ API сохранён в
[`data/replay/source/awc-metar-20261221T1658Z.json`](../data/replay/source/awc-metar-20261221T1658Z.json)
(SHA-256 `0423d9e25278db66a74fb2903556a9c103a3ca86c6aa82d589419608e96bb9e6`).
Это наблюдения за `11:00–16:56 UTC`:

| Аэропорт | Наблюдений |
|---|---:|
| `LFPG` | 12 |
| `EDDF` | 12 |
| `EHAM` | 12 |
| `KDEN` | 7 |
| `EGLL` | 12 |
| `KSFO` | 12 |

Для проверки штатным нормализатором сырой JSON преобразован в
[`awc-metar-20261221T1658Z.csv`](../data/replay/source/awc-metar-20261221T1658Z.csv)
с колонками AWC cache. Единственное преобразование единиц: `altim` из API
в гПа переводится в `altim_in_hg`, а слои облачности раскладываются в плоские
колонки `sky_cover`/`cloud_base_ft_agl`. Далее события создаёт
`src.normalize.normalize`; `event_id` вычисляется из времени наблюдения,
станции и нормализованного текста METAR.

API отдаёт скользящее окно последних часов, поэтому для повторяемости в Git
сохранён фиксированный снимок. Подготовка и replay ниже работают без сети.

### Подготовленные файлы

| Файл | Событий | Назначение |
|---|---:|---|
| [`metar.baseline.jsonl`](../data/replay/metar.baseline.jsonl) | 67 | Реальные наблюдения по возрастанию `(event_time, airport_id, event_id)` |
| [`metar.duplicates.jsonl`](../data/replay/metar.duplicates.jsonl) | 79 | Реальный baseline и 12 намеренных повторов: по одному немедленному и одному отложенному на аэропорт |
| [`metar.late.jsonl`](../data/replay/metar.late.jsonl) | 18 | Реальные наблюдения, переставленные для позднего поступления в закрытое окно |
| [`metar.synthetic-10x.jsonl`](../data/replay/metar.synthetic-10x.jsonl) | 670 | Помеченное синтетическое размножение для повышенной нагрузки |
| [`manifest.json`](../data/replay/manifest.json) | — | SHA-256 файлов, позиции повторов и опозданий, порядок по аэропортам |

В baseline, файле с повторами и файле с опозданиями исходные `event_id`
реальных наблюдений сохранены; синтетический файл использует собственные ID с
префиксом `synthetic-`. `ingested_at` в файлах — детерминированная заготовка
`2026-12-21T17:00:00Z`; replay всегда заменяет её временем фактической
отправки. В `metar.late.jsonl` для каждого аэропорта идут три события: раннее
открывает часовое окно, более позднее закрывает его (не раньше конца часа плюс
10 минут), затем второе событие закрытого раннего часа приходит с опозданием.
Порядок каждой партиции и исходные ID перечислены в `manifest.json`.

`metar.synthetic-10x.jsonl` содержит 10 циклов реальных значений. У каждого
события уникальный ID с префиксом `synthetic-00-` … `synthetic-09-`, время
сдвинуто на соответствующее число дней назад, а группа даты в `raw_text`
согласована с новым временем. Это синтетика, а не реальные наблюдения;
пометка есть в имени файла, ID и `manifest.json`.

Шесть ключей проходят обычное keyed-распределение librdkafka по шести
партициям. Проверено на изолированном Kafka 4.2.2 с зафиксированным в
`uv.lock` `confluent-kafka` 2.15.1 и `partitioner=consistent_random`:

| Ключ | Партиция |
|---|---:|
| `LFPG` | 0 |
| `EDDF` | 1 |
| `EHAM` | 2 |
| `KDEN` | 3 |
| `EGLL` | 4 |
| `KSFO` | 5 |

Число партиций топика должно оставаться равным шести, иначе соответствие
ключей и партиций изменится.

## Подготовка входных данных

Проверка исходного CSV штатным нормализатором и детерминированная сборка:

```bash
uv run --locked python -m src.normalize --check data/replay/source/awc-metar-20261221T1658Z.csv
uv run --locked python -m scripts.prepare_replay_data
```

Первая команда печатает сводку с `{'metar.raw': 67}`. Вторая пересоздаёт
`source/*.csv`, четыре JSONL-файла и `manifest.json` из сохранённого JSON AWC
без сетевых запросов. Для другого числа циклов синтетики укажите
`--synthetic-multiplier`, например `50`.

## Запуск replay

```bash
uv run --locked python -m src.replay \
  --type metar.raw \
  --input data/replay/metar.baseline.jsonl \
  --rate 80 \
  --broker 127.0.0.1:9092
```

Для повышенной нагрузки используйте помеченный синтетический файл, например
`--input data/replay/metar.synthetic-10x.jsonl --rate 500`. Он содержит 670
событий с уникальными ID `synthetic-*`.

Параметры CLI:

| Параметр | Назначение |
|---|---|
| `--type`, `--input-type` | `metar.raw` (или `metar`) либо `pirep.raw` (или `pirep`) |
| `--input`, `--file` | Локальный JSONL одного типа |
| `--rate`, `--events-per-second` | Целевая скорость отправки, событий/с |
| `--broker`, `--bootstrap-servers` | Адрес Kafka; по умолчанию `KAFKA_BOOTSTRAP_SERVERS` |
| `--timeout` | Таймаут доставки в секундах; по умолчанию `KAFKA_MESSAGE_TIMEOUT_MS` или 30 с |
| `--topic-prefix` | Необязательный префикс топика для изолированных проверок; по умолчанию пустой |

Перед первой отправкой CLI проверяет весь файл схемой `Metar` или `Pirep`.
Ошибка входа завершает команду с кодом 2, не публикуя часть файла. При
отправке используются `topic`, `key` и JSON из `src.normalize.kafka_message`:
для METAR ключ — `airport_id`, для PIREP — `event_id`. Producer идемпотентный,
с `partitioner=consistent_random`; номер партиции вручную не задаётся, поэтому
порядок событий одного ключа сохраняется. `event_id` и `event_time` не
меняются, `ingested_at` выставляется в UTC непосредственно перед `produce`.

Отправка привязана к монотонным дедлайнам `start + index / rate`. Если Kafka
или сериализация не успевают, интервалы увеличиваются и фактическая скорость
становится ниже целевой. В конце выводится сводка, например:

```text
Replay metar.raw: events=67 delivered=67 failed=0 target_rate=80.00/s achieved_rate=79.99/s elapsed=1.062s partitions=0=12,1=12,2=12,3=7,4=12,5=12
```

`achieved_rate` — фактическая частота отправки
`(events - 1) / (last_submission - first_submission)`; для одного события она
равна `n/a`. `elapsed` включает финальный `flush`. Ошибки доставки выводятся
в stderr строками `delivery failed: ...`, после чего команда завершается с
кодом 1. Код 0 означает, что подтверждены все сообщения.

## Изолированный брокер и проверка доставки

Используйте временный контейнер без рабочего тома, чтобы не затрагивать
рабочие топики и состояние Compose.

```bash
broker_id=$(docker run -d --rm -p 127.0.0.1:39092:39092 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:39092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:39092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_NUM_PARTITIONS=6 \
  -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" apache/kafka:4.2.2)

until docker exec "$broker_id" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:39092 --list >/dev/null 2>&1; do sleep 1; done

docker exec "$broker_id" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:39092 --create --if-not-exists \
  --topic metar.raw --partitions 6 --replication-factor 1

uv run --locked python -m src.replay \
  --type metar.raw --input data/replay/metar.baseline.jsonl \
  --rate 80 --broker 127.0.0.1:39092
```

Проверка фактической доставки и покрытия партиций:

```bash
docker exec "$broker_id" /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server 127.0.0.1:39092 --topic metar.raw
```

Для 67 событий baseline ожидаются ненулевые позиции во всех шести партициях:

```text
metar.raw:0:12
metar.raw:1:12
metar.raw:2:12
metar.raw:3:7
metar.raw:4:12
metar.raw:5:12
```

Посмотреть ключи, партиции и JSON первых сообщений:

```bash
docker exec "$broker_id" /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:39092 --topic metar.raw --from-beginning \
  --max-messages 3 --property print.partition=true --property print.key=true \
  --property key.separator='|'
```

Полная автоматическая проверка порядка внутри каждой партиции, схем,
ключей и покрытия всех шести партиций:

```bash
TEST_REPLAY_KAFKA=127.0.0.1:39092 uv run --locked python -m pytest -q -rs tests/test_replay_kafka.py
```

Тест создаёт собственные топики с уникальным префиксом на том же тестовом
брокере. Он дважды публикует baseline с разной скоростью, а также файлы с
повторами и опозданиями через CLI и проверяет, что распределение ключей и
порядок `(event_id, event_time)` внутри каждой партиции воспроизводятся, все
шесть партиций непусты, повторы сохраняют исходные ID, а позднее событие
приходит после закрытия своего окна.

Отдельные сценарии на том же временном брокере можно изолировать префиксом:

```bash
for case in duplicates late; do
  docker exec "$broker_id" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server 127.0.0.1:39092 --create --if-not-exists \
    --topic "replay-$case-metar.raw" --partitions 6 --replication-factor 1
  uv run --locked python -m src.replay \
    --type metar.raw --input "data/replay/metar.$case.jsonl" \
    --rate 100 --broker 127.0.0.1:39092 --topic-prefix "replay-$case-"
done
```

После проверки остановите временный контейнер; он удалится вместе с данными:

```bash
docker stop "$broker_id"
```

## Ограничения Replay

- Сам CLI только публикует вход. Парный запуск использует ту же функцию replay_file.
- Набор `metar.synthetic-10x.jsonl` синтетический и явно помечен; реальным
  baseline остаётся только `metar.baseline.jsonl` и производные от него
  `metar.duplicates.jsonl` / `metar.late.jsonl`.
- Перед отправкой весь JSONL загружается и проверяется в память. Это удобно для
  контролируемых прогонов и исключает частичную публикацию при ошибке файла.

## Сравнение реплик

Из корня на Linux/WSL с Python 3.13, uv, Docker Compose и свободным портом
39152. Нужен отдельный брокер. Не указывайте адрес live. Проект создаёт
собственные сеть и том Kafka 4.2.2. Для каждой новой пары используйте новое
имя проекта. Все команды выполняйте в одном терминале.

```bash
uv sync --locked
export KAFKA_HOST_PORT=39152
export TEST_METAR_KAFKA="127.0.0.1:$KAFKA_HOST_PORT"
project="awm-replay-$(date +%s)"
docker compose -p "$project" up -d --wait --wait-timeout 120 kafka
make measure-replay
docker compose -p "$project" stop kafka
```

При ошибке запуска брокера остановитесь до make. Команда stop сохраняет том.
Make печатает путь к новому каталогу в data/local/replay. Для явного выбора
входа, темпа в событиях/с и **нового** каталога замените строку make на

```bash
make measure-replay REPLAY_ARGS="--input data/replay/metar.duplicates.jsonl --rate 20 --out data/local/pair-01"
```

Это значения по умолчанию для входа и темпа. Можно подставить baseline или
late. Используйте подготовленные наборы с покрытием всех шести партиций.
[Сценарий](../scripts/measure_replay.py) сохраняет одну копию input.jsonl
для обеих подач, вызывает replay_file из CLI и последовательно запускает
один и три процесса python -m src.processor на том же хосте. У каждой
реплики временный отдельный каталог RocksDB. У каждого прогона новый prefix
для трёх топиков по шесть партиций, группы prefix + group и обоих changelog.
Топики и группа остаются на тестовом брокере. Kafka-init, БД, NLP, UI и
внешний API не нужны.

До подачи координатор должен показать STABLE, нужное число участников,
непустые назначения каждому и однократное покрытие 0–5. Карта member_id →
партиции raw проверяется повторно в конце. Она не исключает краткого
ребаланса между проверками. Порядок подачи задан файлом (sha256), порядок
ID по партициям проверяется по прочитанному raw (order_sha256). Между
партициями общего порядка чтения нет.

В каталогах 1 и 3 лежат result.json, журналы процессов и closing.jsonl.
После подтверждения всех доставок и достижения группой конечных позиций
сценарий читает raw, stats, alerts и default changelog с read_committed
до EOF на физическом конце каждой партиции. Затем повторяет подачу и чтение
с сохранённых границ для шести синтетических событий. Каждое копирует
последнюю сводку партиции с ID closing-N, новой строкой raw_text и временем
начала последнего часа набора плюс 70 минут. Проверяется одна доставка на
партицию. Новые открытые окна и предупреждения учитываются только в closing.
Финалы исходных окон из этой фазы входят в сверку и задержку финализации.

### Метрики result.json

| Поле и единицы | Источник, интервал и расчёт |
|---|---|
| attempts_per_s, попыток/с | achieved_rate CLI по монотонным часам между первой и последней попытками, (N−1)/Δt |
| delivered_per_s, записей/с | Успешные callbacks producer / delivery_s от старта расписания до возврата flush. Первая попытка сразу, поэтому N/Δt может превышать заданный темп |
| lag_samples, записей | От запуска replay до подтверждения входа, пауза 100 мс плюс запросы. seconds от старта по монотонным часам. По каждой партиции end raw минус следующий стабильный committed offset группы, total — сумма. До первого commit позиция 0, нестабильный ответ пропускается. Запросы последовательны, пики между ними можно пропустить |
| processed_per_s, входов/с | Число raw, подтверждённое продвижением группы по всем партициям, включая повторы и опоздания, / drain_s. Интервал от запуска replay (включая валидацию) до обнаружения подтверждения всей пачки после доставки |
| stats_per_s и alerts_per_s, сообщений/с | Числа подтверждённых снимков (текущие и main_finals) и предупреждений по отдельности / тот же drain_s. Это средние скорости публикации за фазу, включают ожидание транзакций и опроса |
| duplicates, late, записей | Последние подтверждённые duplicate_count и late_count по партиции в default changelog Quix 3.28.2 после основной фазы, отсутствующий ключ даёт 0. Сумма по шести партициям. Повтор опоздания считается только дублем |
| processing_ms, мс | Для каждого текущего снимка основной фазы processed_at минус ingested_at соответствующей принятой сводки |
| finalization_ms, мс | Для каждого исходного окна processed_at финала минус ingested_at последней принятой в него сводки. Включает ожидание продвижения времени событий, для последних окон также паузу на проверку и закрывающую подачу |

Для обеих задержек n — размер выборки, p50/p95 — элементы отсортированного
ряда на местах ceil(n × 0.50) и ceil(n × 0.95), начиная с 1, пустая выборка
даёт null. Используются часы UTC хоста. processed_at отражает формирование
выхода до фиксации Kafka. В stats нет event_id. [Расчёт](../scripts/replay_metrics.py)
восстанавливает последовательность по raw каждой партиции, отбрасывает
повторные ID и опоздания по максимуму времени и допуску 10 минут. Внутри
(airport_id, window_start) номер принятой сводки должен совпасть с
observation_count текущей версии. Это оценка при сохранении порядка и одной
версии на каждое принятие. Дубли и опоздания в эту выборку не входят.
Предупреждения могут отсутствовать или быть множественными.

Сценарий сверяет счётчики, полноту версий, финалы и предупреждения с расчётом
по raw через общее ядро. Такая проверка не выявляет общей ошибки формул ядра.
Между прогонами сравниваются условия, порядок, счётчики и списки всех полей
по (airport_id, window_start) для финалов и (event_id, rule) для предупреждений,
с кратностью, без processed_at. Итог пары в comparison.json. При расхождении,
ошибке доставки или истечении срока ожидания команда завершается ненулевым
кодом, в отчёте пары ok=false и error. Отдельное ok относится к выполнению
своего прогона. Готовность группы ожидается до 90 с с повтором запросов при
старте координатора, доставка до 30 с на сообщение, продвижение offsets
до 60 с после доставки, чтение до 45 с на фазу плюс время отдельных запросов.

На коротком входе время запуска клиентов и прогрева брокера влияет на
замеры. Для сравнения устойчивой нагрузки используйте более длинный набор.
