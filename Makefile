COMPOSE := docker compose
MVN := mvn
JAVA := java

STREAM_INPUT ?= data/synthetic_temporal_k4
STREAM_DATASET ?= $(shell basename "$(patsubst %/manifest.json,%,$(patsubst %/parts,%,$(STREAM_INPUT)))")
STREAM_TOPIC ?= $(subst _,-,$(STREAM_DATASET))
OUTPUT_DIR ?= output/dp-releases
OFFSET ?= earliest
PRODUCTION_RATE ?= -1
KAFKA_BOOTSTRAP ?= localhost:9092
RELEASE_EVERY ?= 1
EPSILON ?= 1.0
BETA ?= 0.1
THETA ?= 1.0
INITIAL_TAU ?= 64

JAVA_OPENS := --add-opens=java.base/java.lang=ALL-UNNAMED \
              --add-opens=java.base/java.util=ALL-UNNAMED \
              --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
              --add-opens=java.base/java.nio=ALL-UNNAMED

.DEFAULT_GOAL := help

.PHONY: help clean compose-up compose-down compose-clean stream-producer stream-dp

help:
	@echo "NAME"
	@echo "  make - launch the Docker stack, producer, or Flink DP job"
	@echo ""
	@echo "SYNOPSIS"
	@echo "  make <target> [STREAM_INPUT=path] [STREAM_TOPIC=name] [KAFKA_BOOTSTRAP=host:port]"
	@echo "  make stream-producer [PRODUCTION_RATE=n]"
	@echo "  make stream-dp [OUTPUT_DIR=path] [OFFSET=earliest|latest] [RELEASE_EVERY=n] [EPSILON=x] [BETA=x] [THETA=x] [INITIAL_TAU=n]"
	@echo ""
	@echo "COMMANDS"
	@echo "  compose-up       Start the Docker Compose stack"
	@echo "  compose-down     Stop the Docker Compose stack"
	@echo "  compose-clean    Stop the stack and remove volumes"
	@echo "  clean            Run mvn clean"
	@echo "  stream-producer  Run the streaming producer"
	@echo "  stream-dp        Run the Flink DP job"
	@echo ""
	@echo "OPTIONS"
	@echo "  --STREAM_INPUT=...      Dataset input directory"
	@echo "  --STREAM_DATASET=...    Dataset name used by the DP job"
	@echo "  --STREAM_TOPIC=...      Kafka topic name"
	@echo "  --KAFKA_BOOTSTRAP=...   Kafka bootstrap server"
	@echo "  --PRODUCTION_RATE=...   Producer rate limit"
	@echo "  --RELEASE_EVERY=...     DP release interval"
	@echo "  --EPSILON=...           DP epsilon value"
	@echo "  --BETA=...              DP beta value"
	@echo "  --THETA=...             DP theta value"
	@echo "  --INITIAL_TAU=...       DP initial tau value"
	@echo ""
	@echo "DEFAULTS"
	@echo "  STREAM_INPUT=data/synthetic_temporal_k4"
	@echo "  STREAM_TOPIC=synthetic-temporal-k4"
	@echo "  KAFKA_BOOTSTRAP=localhost:9092"
	@echo "  PRODUCTION_RATE=-1"
	@echo "  RELEASE_EVERY=1"
	@echo "  EPSILON=1.0"
	@echo "  BETA=0.1"
	@echo "  THETA=1.0"
	@echo "  INITIAL_TAU=64"

compose-up:
	$(COMPOSE) up -d

compose-down:
	$(COMPOSE) down

compose-clean:
	$(COMPOSE) down -v

clean:
	$(MVN) clean

stream-producer: target/_cp.txt
	@echo "Starting Producer: RATE=$(PRODUCTION_RATE)"
	$(JAVA) $(JAVA_OPENS) \
	  -cp "target/classes:$$(cat target/_cp.txt)" \
	  com.thesis.producer.StreamingProducer \
	  --input=$(STREAM_INPUT) \
	  --topic=$(STREAM_TOPIC) \
	  --kafkaBootstrap=$(KAFKA_BOOTSTRAP) \
	  --productionRate=$(PRODUCTION_RATE)

stream-dp: target/_cp.txt
	@echo "Starting DP Job: EPSILON=$(EPSILON) RELEASE=$(RELEASE_EVERY)"
	$(JAVA) $(JAVA_OPENS) \
	  -cp "target/classes:$$(cat target/_cp.txt)" \
	  com.thesis.streaming.DPCountJob \
	  --dataset=$(STREAM_DATASET) \
	  --topic=$(STREAM_TOPIC) \
	  --outputDir=$(OUTPUT_DIR) \
	  --offset=$(OFFSET) \
	  --releaseEvery=$(RELEASE_EVERY) \
	  --kafkaBootstrap=$(KAFKA_BOOTSTRAP) \
	  --epsilon=$(EPSILON) \
	  --beta=$(BETA) \
	  --theta=$(THETA) \
	  --initialTau=$(INITIAL_TAU)

target/_cp.txt: pom.xml
	$(MVN) -q -DskipTests compile
	$(MVN) -q -DincludeScope=runtime dependency:build-classpath -Dmdep.outputFile=target/_cp.txt




