PY := .venv/bin/python
export JAVA_HOME ?= $(CURDIR)/.venv
export EVENTFLOW_DELTA_JARS ?= $(CURDIR)/.jars
MAVEN := https://repo1.maven.org/maven2

.PHONY: setup jars samples landing test test-fast demo clean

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

test-fast:        ## tests that need no Spark
	$(PY) -m pytest -m "not spark"

test:             ## all tests (starts a local Spark session)
	$(PY) -m pytest

demo: clean landing ## land events, seed reference data, run Bronze, Silver, Gold and assembly twice
	$(PY) -m eventflow.reference.seed --lake lake/delta
	$(PY) -m eventflow.bronze.loader --landing lake/landing --lake lake/delta
	$(PY) -m eventflow.silver.engine --lake lake/delta
	$(PY) -m eventflow.gold.engine --lake lake/delta
	$(PY) -m eventflow.assembly.engine --lake lake/delta
	$(PY) -m eventflow.bronze.loader --landing lake/landing --lake lake/delta
	$(PY) -m eventflow.silver.engine --lake lake/delta
	$(PY) -m eventflow.gold.engine --lake lake/delta
	$(PY) -m eventflow.assembly.engine --lake lake/delta

clean:
	rm -rf lake spark-warehouse metastore_db derby.log
