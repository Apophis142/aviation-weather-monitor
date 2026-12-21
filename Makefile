.DEFAULT_GOAL := help
.PHONY: help sync lint fmt test test-processor test-kafka config up up-kafka \
	down ps logs smoke topics lag check-awc run-producer produce-once \
	run-processor up-processor scale-processor processor-assignment test-processor-scale \
	run-sink run-ui demo load-airports check-stream

COMPOSE ?= docker compose
RUN := uv run --locked
REPLICAS ?= 1

help:  ## Показать список целей
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

sync:  ## Установить зависимости из uv.lock
	uv sync --locked

lint:  ## Проверить стиль и форматирование без правок
	$(RUN) ruff check .
	$(RUN) ruff format --check .

fmt:  ## Исправить замечания Ruff и отформатировать код
	$(RUN) ruff check --fix .
	$(RUN) ruff format .

test:  ## Запустить pytest с отчётом о пропущенных проверках
	$(RUN) python -m pytest -q -rs

test-processor:  ## Проверить ядро и граф Quix без брокера
	$(RUN) python -m pytest -q -rs tests/test_metar_core.py tests/test_processor_stream.py

test-kafka:  ## Проверить окна и восстановление на отдельном брокере TEST_METAR_KAFKA
	@: "$${TEST_METAR_KAFKA:?Укажите адрес тестового брокера, см. docs/processor.md}"
	$(RUN) python -m pytest -q -rs tests/test_processor_kafka.py

test-processor-scale:  ## Проверить переход 1 → 3 → 1 в отдельном Compose-проекте
	@: "$${TEST_METAR_KAFKA:?Укажите адрес тестового брокера, см. docs/processor.md}"
	@: "$${TEST_METAR_COMPOSE_PROJECT:?Укажите тестовый Compose-проект, см. docs/processor.md}"
	TEST_METAR_COMPOSE="$(COMPOSE)" $(RUN) python -m pytest -q -s tests/test_processor_kafka.py -k compose_scaling

config:  ## Проверить конфигурацию Docker Compose
	$(COMPOSE) config --quiet

up:  ## Запустить Kafka, инициализацию топиков, Kafka UI и PostgreSQL
	$(COMPOSE) up -d kafka kafka-init kafka-ui postgres

up-kafka:  ## Запустить Kafka, инициализацию топиков и Kafka UI
	$(COMPOSE) up -d kafka kafka-init kafka-ui

down:  ## Остановить стенд с сохранением томов
	$(COMPOSE) down

ps:  ## Показать состояние контейнеров, включая kafka-init
	$(COMPOSE) ps -a

logs:  ## Следить за логами стенда (например, make logs SERVICE=kafka)
	$(COMPOSE) logs -f $(SERVICE)

smoke:  ## Проверить запись и чтение в Kafka и PostgreSQL
	$(COMPOSE) --profile test run --rm --build smoke

topics:  ## Показать топики и партиции Kafka
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9094 --describe

lag:  ## Показать позиции и отставание групп потребителей
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9094 --describe --all-groups

# Приложения запускаются с хоста. Адреса из сети Compose в .env.example
# заменяем локальными. Для другого стенда задайте их в окружении или через make.
run-producer produce-once run-processor run-sink check-stream: export KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
run-sink run-ui load-airports check-stream: export POSTGRES_HOST ?= localhost

check-awc:  ## Получить снимки AWC без записи в Kafka
	$(RUN) python -m src.awc

run-producer:  ## Запустить периодическую публикацию METAR и PIREP из AWC
	$(RUN) python -m src.producer

produce-once:  ## Опубликовать один цикл данных AWC
	$(RUN) python -m src.producer --once

run-processor:  ## Запустить потоковый обработчик METAR
	$(RUN) python -m src.processor

up-processor:  ## Собрать и запустить обработчик в Compose (REPLICAS=1 по умолчанию)
	$(COMPOSE) up -d --build --scale processor=$(REPLICAS) processor

scale-processor:  ## Изменить число реплик работающего обработчика (REPLICAS=1 или 3)
	$(COMPOSE) up -d --no-deps --no-recreate --scale processor=$(REPLICAS) processor

processor-assignment:  ## Показать назначения партиций репликам обработчика
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9094 --describe --members --verbose --group '$(or $(PROCESSOR_GROUP),metar-processor-v1)'

run-sink:  ## Запустить запись событий из Kafka в PostgreSQL
	$(RUN) python -m src.db_sink

run-ui:  ## Запустить Streamlit с данными из PostgreSQL
	DASHBOARD_MODE=live $(RUN) python -m streamlit run src/dashboard.py

demo:  ## Запустить Streamlit на демонстрационных данных без БД
	DASHBOARD_MODE=demo $(RUN) python -m streamlit run src/dashboard.py

load-airports:  ## Заменить справочник в PostgreSQL данными из data/local/airports.csv
	$(RUN) python -m src.airports

check-stream:  ## Снимки → Kafka → БД на изолированном стенде с остановленным sink
	$(RUN) python -m scripts.check_stream --cycles 1

.PHONY: measure-replay
measure-replay:  ## Сравнить 1 и 3 реплики на отдельном TEST_METAR_KAFKA
	@: "$${TEST_METAR_KAFKA:?Укажите тестовый брокер, см. docs/replay.md}"
	$(RUN) python -m scripts.measure_replay --broker "$$TEST_METAR_KAFKA" $(REPLAY_ARGS)
