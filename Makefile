.PHONY: help up down clean status spark-shell minio-ui generate ingest create-tables generate-and-ingest query demo-time-travel demo-schema-evolution demo-partition-evolution demo-all

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-25s\033[0m %s\n", $$1, $$2}'

# --- Infrastructure ---

up: ## Start all services (MinIO, Catalog, Spark)
	docker compose up -d --build
	@echo "Waiting for services to be ready..."
	@docker compose exec spark echo "Spark is ready" 2>/dev/null || echo "Spark container starting..."
	@echo ""
	@echo "Services started. MinIO console: http://localhost:9001 (admin/password)"

down: ## Stop all services
	docker compose down

clean: ## Stop services and remove all volumes (full reset)
	docker compose down -v

status: ## Show service status
	docker compose ps

spark-shell: ## Open interactive PySpark shell connected to Iceberg catalog
	docker compose exec spark /opt/spark/bin/pyspark

minio-ui: ## Print MinIO console URL and credentials
	@echo "MinIO Console: http://localhost:9001"
	@echo "Username: admin"
	@echo "Password: password"

# --- Data Pipeline ---

generate: ## Generate Parquet batches → MinIO staging/
	docker compose --profile generate run --rm --build generator

ingest: ## Ingest all staged batches → Iceberg tables
	docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/spark-jobs/ingest.py

create-tables: ## Create Iceberg tables in the catalog
	docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/spark-jobs/create_tables.py

generate-and-ingest: generate create-tables ingest ## Generate data, create tables, and ingest

# --- Queries ---

query: ## Run example analytical queries
	docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/spark-jobs/query.py

# --- Demos ---

demo-time-travel: ## Demo: query data as of previous snapshots
	docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/demos/time_travel.py

demo-schema-evolution: ## Demo: add/rename columns without rewriting data
	docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/demos/schema_evolution.py

demo-partition-evolution: ## Demo: change partition scheme without rewriting data
	docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/demos/partition_evolution.py

demo-all: demo-time-travel demo-schema-evolution demo-partition-evolution ## Run all demos
