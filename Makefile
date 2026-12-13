# Entry points. Run on Linux from the project root.
SHELL := /bin/bash
export PATH := $(HOME)/.local/bin:$(PATH)
START ?=
END ?=
DEMO_END ?= 2025-07-14

.PHONY: help demo cluster storage spark history serving-down ingest silver check-silver gold check-gold serve dashboard-check stop

help:
	@echo "make demo [DEMO_END=YYYY-MM-DD]    end-to-end run, from download to verified dashboards"
	@echo "make cluster | storage | spark     create the cluster, deploy storage, deploy the Spark operator"
	@echo "make ingest [START= END=]          download the sampled archives"
	@echo "make serving-down                  free memory before batch processing"
	@echo "make silver check-silver gold check-gold          batch processing"
	@echo "make serve                         Trino, Superset, dashboards, dashboard verification"
	@echo "make history                       Spark History Server (localhost:18080)"
	@echo "make stop                          stop the cluster (data is kept)"

demo:
	DEMO_END=$(DEMO_END) bash scripts/demo.sh
cluster:
	bash scripts/cluster-up.sh
storage:
	bash scripts/storage-up.sh
spark:
	bash scripts/spark-up.sh
serving-down:
	bash scripts/serving-down.sh
ingest:
	bash scripts/run-ingest.sh $(START) $(END)
silver:
	bash scripts/run-spark-app.sh curate-silver --start $(or $(START),2025-06-01) --end $(or $(END),2025-09-30) --batch-days 2
check-silver:
	bash scripts/run-spark-app.sh check-silver --start $(or $(START),2025-06-01) --end $(or $(END),2025-09-30)
gold:
	bash scripts/run-spark-app.sh build-gold
check-gold:
	bash scripts/run-spark-app.sh check-gold
serve:
	bash scripts/serve.sh
dashboard-check:
	bash scripts/dashboard-check.sh
stop:
	k3d cluster stop bdsp
history:
	bash scripts/history-up.sh
