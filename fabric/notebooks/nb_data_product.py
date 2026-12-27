# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "lh_eventflow",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # data_product
#
# Apply the consumer's rules, compare with what it was last told, and deliver full or delta messages.
#
# Thin wrapper: the logic lives in the `eventflow` package attached to the Fabric Environment.

# PARAMETERS CELL ********************

LAKE = "Tables"                   # the default lakehouse table area; a OneLake abfss:// URL also works
LANDING = "Files/landing"         # where the Azure Function lands raw event files
LISTING = "onelake"               # "onelake" lists with notebookutils; "local" lists a folder
SHUFFLE_PARTITIONS = 16           # hourly batches are small
OUTPUT = "Files/feed"             # where the consumer feed is written (a lakehouse folder)
ALLOWED_TYPES = ["MAT"]           # the consumer's rules, as data
VALID_SALES_ORGS = ["1000", "2000"]
DESIGNATED_CHANNEL = "00"
NOW = None                         # ISO timestamp override, for replays and tests

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import functools
from datetime import datetime, timezone
from pathlib import Path

from eventflow.common.spark import tune
from eventflow.fabric import onelake_writer
from eventflow.ingestion.handler import LocalFolderWriter
from eventflow.product import engine

tune(spark, SHUFFLE_PARTITIONS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

now = datetime.fromisoformat(NOW) if NOW else datetime.now(timezone.utc)
rules = engine.FeedRules(tuple(ALLOWED_TYPES), tuple(VALID_SALES_ORGS), DESIGNATED_CHANNEL)
if LISTING == "onelake":      # notebookutils exists on the driver only, so the (small) batch is written from there
    factory, on_driver = onelake_writer(OUTPUT), True
else:
    factory, on_driver = functools.partial(LocalFolderWriter, Path(OUTPUT)), False
result = engine.run(spark, LAKE, factory, now, rules, on_driver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

from eventflow.fabric import exit_with

exit_with(json.dumps(result, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
