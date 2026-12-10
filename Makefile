.PHONY: up up-app up-bench down logs ps test test-integration test-e2e fuzz lint topics smoke verify load experiment chaos-engine chaos-partition

# Variáveis do .env (portas e senhas) também valem aqui.
-include .env
POSTGRES_PORT ?= 5432
REDIS_PORT ?= 6379
POSTGRES_PASSWORD ?= exchange
DB_URL = postgres://exchange:$(POSTGRES_PASSWORD)@localhost:$(POSTGRES_PORT)/exchange

up:              ## infraestrutura, gateway e observabilidade
	@test -f .env || cp .env.example .env
	docker compose up -d

up-app:          ## ambiente completo, com os 4 serviços da aplicação (18 containers)
	@test -f .env || cp .env.example .env
	docker compose --profile app up -d --build --wait

up-bench:        ## ambiente completo com o PostgreSQL em memória (isola o custo do disco no teste de carga)
	@test -f .env || cp .env.example .env
	docker compose -f docker-compose.yml -f compose/bench.yml --profile app up -d --build --wait

down:            ## derruba o ambiente e apaga os volumes
	docker compose --profile app down -v

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

topics:          ## tópicos do Kafka
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe

test:            ## testes unitários (com detector de race)
	go test -race -cover ./...

test-integration: ## testes com PostgreSQL e Redis reais (precisa de make up)
	TEST_DATABASE_URL=$(DB_URL) TEST_REDIS_ADDR=localhost:$(REDIS_PORT) \
		go test -race -count=1 -tags integration ./internal/...

test-e2e:        ## teste ponta a ponta pelo gateway (precisa de make up-app)
	DATABASE_URL=$(DB_URL) go test -count=1 -tags e2e -v ./test/e2e

fuzz:
	go test -run=^$$ -fuzz=FuzzBookNeverCrosses -fuzztime=60s ./internal/orderbook

lint:
	gofmt -l . && go vet ./...

smoke:           ## fluxo completo pelo gateway
	bash scripts/smoke.sh

verify:          ## confere os invariantes (log x liquidação x cotação x carteiras)
	bash -c 'source scripts/lib.sh && verify'

load:            ## teste de carga com k6: make load RATE=200 DURATION=60s
	bash scripts/loadtest.sh $(or $(RATE),200) $(or $(DURATION),60s)

experiment:      ## experimento de atualização perdida: naive x atomic
	bash scripts/experiment.sh

chaos-engine:    ## mata uma instância do motor com carga e mede o failover
	bash scripts/chaos-engine.sh

chaos-partition: ## isola Redis, Kafka e PostgreSQL da rede e confere CP/AP
	bash scripts/chaos-partition.sh
