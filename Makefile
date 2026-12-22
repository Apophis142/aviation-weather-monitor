.DEFAULT_GOAL := help
.PHONY: help sync lint fmt test test-processor test-kafka config up up-kafka \
	down ps logs smoke topics lag check-awc run-producer produce-once \
	run-processor up-processor scale-processor processor-assignment test-processor-scale \
	run-sink run-ui demo load-airports check-stream start stop scale fail restore

COMPOSE ?= docker compose
RUN := uv run --locked
REPLICAS ?= 1
SOURCE ?= awc
DEMO ?= short
RATE ?= 20
TYPE ?= metar.raw
REPLICA ?= 2
export SOURCE FILE DEMO RATE TYPE REPLICAS REPLICA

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
	$(COMPOSE) --profile showcase config --quiet

start:  ## Запустить весь стенд (SOURCE=awc или file, REPLICAS=1)
	@case "$$SOURCE" in \
		awc) source_service=producer; other_service=replay ;; \
		file) source_service=replay; other_service=producer ;; \
		*) echo 'Укажите SOURCE=awc или SOURCE=file' >&2; exit 2 ;; \
	esac; \
	if [ "$$SOURCE" = file ] && [ -n "$$FILE" ]; then \
		test -f "$$FILE" && test -r "$$FILE" || { echo 'FILE должен быть читаемым файлом JSONL' >&2; exit 2; }; \
		export REPLAY_FILE="$$FILE" REPLAY_INPUT=/input/events.jsonl; \
	fi; \
	$(COMPOSE) --profile showcase stop "$$other_service" && \
	PROCESSOR_TOPIC_PREFIX= $(COMPOSE) --profile showcase up -d --build --scale "processor=$$REPLICAS" kafka-ui postgres processor nlp-worker dashboard && \
	$(COMPOSE) --profile showcase up -d --build --no-deps "$$source_service"

up:  ## Запустить Kafka, инициализацию топиков, Kafka UI и PostgreSQL
	$(COMPOSE) up -d kafka kafka-init kafka-ui postgres

up-kafka:  ## Запустить Kafka, инициализацию топиков и Kafka UI
	$(COMPOSE) up -d kafka kafka-init kafka-ui

down:  ## Остановить стенд с сохранением томов
	$(COMPOSE) --profile showcase down

stop:  ## Остановить контейнеры и сохранить их состояние для следующего запуска
	$(COMPOSE) --profile showcase stop

ps:  ## Показать состояние контейнеров, включая kafka-init
	$(COMPOSE) --profile showcase ps -a

logs:  ## Следить за логами стенда (например, make logs SERVICE=kafka)
	$(COMPOSE) --profile showcase logs -f $(SERVICE)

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

scale-processor:  ## Изменить число реплик работающего обработчика
	$(COMPOSE) up -d --no-deps --no-recreate --scale processor=$(REPLICAS) processor

scale: override export PROCESSOR_TOPIC_PREFIX :=
scale: scale-processor  ## Изменить число реплик обработчика (например, REPLICAS=3)

fail:  ## Аварийно завершить реплику (REPLICA=2)
restore:  ## Вернуть остановленную реплику (REPLICA=2)
fail restore:
	@case "$$REPLICA" in ''|*[!0-9]*|0*) echo 'Укажите положительный номер REPLICA' >&2; exit 2 ;; esac; \
	containers=$$($(COMPOSE) ps -a --no-trunc --format '{{.ID}} {{.Name}}' processor) && \
	id=$$(printf '%s\n' "$$containers" | awk -v replica="$$REPLICA" '$$2 ~ "[-_]" replica "$$" {print $$1}') && \
	if [ -z "$$id" ]; then echo "Реплика $$REPLICA не найдена в этом Compose-проекте" >&2; exit 1; fi && \
	docker $(if $(filter fail,$@),kill --signal SIGKILL,start) "$$id"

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
