.PHONY: up down reset logs venv test smoke drills load lint k8s

up:            ## build and start the whole stack
	@test -f .env || cp .env.example .env
	docker compose up -d --build

down:          ## stop (data kept)
	docker compose down

reset:         ## stop and delete all data volumes
	docker compose down -v

logs:
	docker compose logs -f --tail=50 simulator processor dispatcher api

venv:
	python3.11 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt

test:          ## unit tests, no Docker needed
	.venv/bin/pytest

lint:
	.venv/bin/flake8 common services tests scripts --max-line-length=130

smoke:         ## end-to-end checks against the running stack
	.venv/bin/python scripts/smoke_test.py

drills:        ## chaos drills against the running stack
	.venv/bin/python scripts/failure_drills.py

load:          ## 2-minute load test with 200 dashboards
	RATE_LIMIT_PER_MIN=1000000 docker compose up -d api
	sleep 5
	.venv/bin/locust -f tests/load/locustfile.py --host http://localhost:8000 --headless -u 200 -r 20 -t 2m --csv results/load --only-summary
	docker compose up -d api

k8s:           ## render the production Kubernetes manifests
	kubectl kustomize deploy/k8s/overlays/production
