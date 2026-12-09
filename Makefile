# Entry points. Run inside WSL/Linux from the project root.
SHELL := /bin/bash
export PATH := $(HOME)/.local/bin:$(PATH)
START ?= 2025-07-01
END ?= 2025-09-30
DEMO_END ?= 2025-07-14
BENCH_OUT ?= experiments/w8/trino_bench.jsonl
BENCH_LABEL ?= baseline

.PHONY: help demo cluster storage spark history experiments serving-down ingest silver check-silver gold check-gold serve bench dashboard-check stop

help:
	@echo "make demo [DEMO_END=YYYY-MM-DD]    end-to-end run, from download to verified dashboards"
	@echo "make cluster | storage | spark     create the cluster, deploy storage, deploy the Spark operator"
	@echo "make ingest [START= END=]          download the sampled archives"
	@echo "make serving-down                  free memory before batch processing"
	@echo "make silver check-silver gold check-gold          batch processing"
	@echo "make serve                         Trino, Superset, dashboards, dashboard verification"
	@echo "make bench                         Trino query catalog with 2 workers"
	@echo "make history | experiments         Spark History Server (localhost:18080), W10 experiment series"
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
	bash scripts/run-spark-app.sh curate-silver --start $(START) --end $(END) --batch-days 2
check-silver:
	bash scripts/run-spark-app.sh check-silver --start $(START) --end $(END)
gold:
	bash scripts/run-spark-app.sh build-gold
check-gold:
	bash scripts/run-spark-app.sh check-gold
serve:
	bash scripts/serve.sh
bench:
	kubectl -n serving scale deploy/superset --replicas=0 || true
	TRINO_WORKERS=2 bash scripts/trino-up.sh
	python3 scripts/trino_bench.py --runs 3 --out "$(BENCH_OUT)" --label "$(BENCH_LABEL)"
dashboard-check:
	bash scripts/dashboard-check.sh
stop:
	k3d cluster stop bdsp
history:
	bash scripts/history-up.sh
experiments:
	bash scripts/exp-w10.sh
