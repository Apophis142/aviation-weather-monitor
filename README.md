# Aviation Weather Monitor

![Python 3.13](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![Apache Kafka 4.2.2](https://img.shields.io/badge/Apache_Kafka-4.2.2-231F20?logo=apachekafka&logoColor=white)
![Quix Streams 3.28.2](https://img.shields.io/badge/Quix_Streams-3.28.2-6741D9)
![PostgreSQL 17](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Streamlit 1.68.0](https://img.shields.io/badge/Streamlit-1.68.0-FF4B4B?logo=streamlit&logoColor=white)
![Lark 1.3.1](https://img.shields.io/badge/Lark-1.3.1-087F5B)
![Docker Compose v2](https://img.shields.io/badge/Docker_Compose-v2-2496ED?logo=docker&logoColor=white)

Учебный командный проект по курсу «Потоковая обработка данных».

## О проекте

Aviation Weather Monitor — система масштабируемой потоковой обработки авиационных метеорологических данных. Система предназначена для мониторинга погодной обстановки в аэропортах мира, обнаружения неблагоприятных погодных условий и анализа текстовых сообщений пилотов.

## Источники данных

Открытые данные [Aviation Weather Center](https://aviationweather.gov/data/api/):

- **METAR** — фактические метеорологические наблюдения в аэропортах: температура, ветер, видимость и погодные явления.
- **PIREP** — сообщения пилотов о погодных условиях, в том числе о турбулентности и обледенении. Покрытие этого источника преимущественно североамериканское.

Названия, коды и координаты аэропортов берутся из [справочника OurAirports](docs/contracts.md#справочник-ourairports). CSV входит в репозиторий. При запуске DB Sink автоматически заполняет пустую таблицу `airports` в PostgreSQL. Существующий справочник сохраняется.

## Возможности

- Карта аэропортов с текущей погодой, лётными категориями и предупреждениями.
- Часовая статистика METAR и графики погоды за последние 3–24 часа.
- Анализ сообщений пилотов с определением погодных явлений, их интенсивности и фазы полёта.
- Фильтрация сообщений в радиусе от 5 до 50 морских миль от выбранного аэропорта.
- Масштабирование потоковой обработки и проверка восстановления после сбоя.

## Быстрый запуск

Установите Docker с Compose v2. В корне проекта выполните **одну команду** для выбранного режима.

| Режим | Docker Compose | Make | Дашборд |
|---|---|---|---|
| **Live** — текущая погода | `docker compose up` | `make start SOURCE=awc` | [localhost:8502](http://localhost:8502) |
| **Replay** — архивные наблюдения | `docker compose up replay` | `make start SOURCE=file` | [localhost:8502](http://localhost:8502) |
| **Демо** — только интерфейс | `docker compose up demo` | `make demo` | [localhost:8501](http://localhost:8501) |

### Live

Основной режим. Система раз в минуту запрашивает METAR и PIREP у Aviation Weather Center. Нужен доступ к AWC. Часовая история накапливается с момента запуска.

### Автономный Replay

Система воспроизводит через Kafka 36 часов архивных наблюдений по 30 аэропортам примерно за минуту. Время наблюдений сдвигается к моменту запуска. После подачи архива дашборд остаётся доступным.

Выберите **EHAM** (Амстердам) и откройте «Предупреждения пилотов» под графиками. В конце архива добавлено синтетическое сообщение о турбулентности и осадках.

В Live и Replay доступен [Kafka UI](http://localhost:8787). Для Replay указывайте имя сервиса после `up`. Команда `docker compose --profile replay up` запустит также Live.

### Демо интерфейса

Streamlit показывает синтетические данные шести аэропортов без Kafka и PostgreSQL. Команда `docker compose up demo` запускает только интерфейс в контейнере. Для локального запуска через `make demo` нужны Python 3.13, uv и Make.

### Остановка и смена режима

Перед сменой режима остановите текущий запуск. Для `docker compose up` и `make demo` нажмите `Ctrl+C` в терминале запуска. После `make start` выполните `make stop`. Данные сохраняются. Чтобы разделить историю Live и Replay, используйте [отдельные проекты Compose](docs/replay.md#разделение-live-и-replay).

## Документация

[Архитектура потоковой обработки](docs/stream-processing.md) · [Настройка обработчика METAR](docs/processor.md) · [Replay и масштабирование](docs/replay.md) · [Классификатор PIREP](docs/pirep-classifier.md) · [Контракты данных](docs/contracts.md)

Учебный проект по потоковой обработке данных. Для решений о безопасности полётов используйте официальные источники.
