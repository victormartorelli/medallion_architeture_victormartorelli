.PHONY: up down test shell

up:
	docker compose up -d --build
	@echo "Airflow UI: http://localhost:8080 (user: admin / pass: admin)"

down:
	docker compose down -v

test:
	pytest -q

shell:
	docker exec -it openbrewery-medallion-airflow-1 bash
