DB_URL := "postgres://postgres:postgres@localhost:5432/peakflow?sslmode=disable"

.PHONY: build run test migrate-up migrate-down migrate-create

build:
	go build -o bin/api cmd/api/main.go
	go build -o bin/worker cmd/worker/main.go

run-api:
	go run cmd/api/main.go

run-worker:
	go run cmd/worker/main.go

test:
	go test -v ./...

migrate-up:
	migrate -path migrations -database "$(DB_URL)" up

migrate-down:
	migrate -path migrations -database "$(DB_URL)" down

load-test:
	docker run --rm -i --network peak-trafficorderprocessingengine_default -v "${PWD}/loadtest:/scripts" grafana/k6 run /scripts/scenario1_standard.js

spike-test:
	docker run --rm -i --network peak-trafficorderprocessingengine_default -v "${PWD}/loadtest:/scripts" grafana/k6 run /scripts/scenario2_spike.js

idempotency-test:
	docker run --rm -i --network peak-trafficorderprocessingengine_default -v "${PWD}/loadtest:/scripts" grafana/k6 run /scripts/scenario3_idempotency.js

verify-idempotency:
	@echo "Verifying idempotency in database..."
	docker compose exec -T db psql -U postgres -d peakflow -c "SELECT idempotency_key, COUNT(*) as count FROM orders WHERE idempotency_key LIKE 'idemp-concurrent-%' GROUP BY idempotency_key ORDER BY MAX(created_at) DESC LIMIT 1;"
