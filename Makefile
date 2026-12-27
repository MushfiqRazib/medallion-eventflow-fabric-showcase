PY := .venv/bin/python
export JAVA_HOME ?= $(CURDIR)/.venv
export EVENTFLOW_DELTA_JARS ?= $(CURDIR)/.jars
MAVEN := https://repo1.maven.org/maven2

.PHONY: setup jars samples landing fabric diagrams test test-fast demo replica clean

setup:            ## install package + Spark + dev tools into ./.venv
	$(PY) -m pip install -e ".[spark,dev]"

jars:             ## optional: fetch Delta jars once (use when Maven/Ivy is blocked, e.g. TLS-intercepting proxies)
	mkdir -p .jars && cd .jars && for u in \
	  io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
	  io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
	  org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar; do curl -sSfLO $(MAVEN)/$$u; done

samples:          ## regenerate the committed sample events (deterministic)
	$(PY) -m eventflow.generator.make_events --samples data/samples

landing:          ## write events as files into the local "blob" landing zone
	$(PY) -m eventflow.generator.make_events --landing lake/landing

fabric:           ## regenerate the Fabric notebooks and pipeline definitions (deterministic)
	$(PY) -m eventflow.fabric_notebooks --out fabric/notebooks
	$(PY) -m eventflow.fabric_pipelines --out fabric/pipelines

diagrams:         ## render docs/diagrams/*.mmd to blog/images/*.png (needs Node and Chrome; see the script)
	scripts/export_diagrams.sh

test-fast:        ## tests that need no Spark
	$(PY) -m pytest -m "not spark"

test:             ## all tests (starts a local Spark session)
	$(PY) -m pytest

demo: clean landing ## land events, seed reference data, run the hourly chain twice (the second run finds nothing to do)
	$(PY) -m eventflow.reference.seed --lake lake/delta
	$(PY) -m eventflow.pipeline --landing lake/landing --lake lake/delta --out lake/feed
	@echo "--- second hour: nothing new ---"
	$(PY) -m eventflow.pipeline --landing lake/landing --lake lake/delta --out lake/feed

replica: clean    ## the UAT-shaped dummy dataset (20 materials, 10 products, 10 hierarchies) through the hourly chain
	$(PY) -m eventflow.generator.make_events --replica data/uat_replica/plan.json --landing lake/landing
	$(PY) -m eventflow.reference.seed --lake lake/delta
	$(PY) -m eventflow.pipeline --landing lake/landing --lake lake/delta --out lake/feed

clean:
	rm -rf lake spark-warehouse metastore_db derby.log
