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

# # due
#
# Decide which layers have work and record it in `pipeline_due` for the pipeline's Lookup.
#
# Thin wrapper: the logic lives in the `eventflow` package attached to the Fabric Environment.

# PARAMETERS CELL ********************

LAKE = "Tables"                   # the default lakehouse table area; a OneLake abfss:// URL also works
LANDING = "Files/landing"         # where the Azure Function lands raw event files
LISTING = "onelake"               # "onelake" lists with notebookutils; "local" lists a folder
SHUFFLE_PARTITIONS = 16           # hourly batches are small
FORCE_RUN = False                  # run every layer whether or not it looks due
DAILY_PASS_HOUR_UTC = 3           # one unconditional pass per day
NOW = None                         # ISO timestamp override, for replays and tests

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone

from eventflow import pipeline
from eventflow.common.spark import tune

tune(spark, SHUFFLE_PARTITIONS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

now = datetime.fromisoformat(NOW) if NOW else datetime.now(timezone.utc)
result = pipeline.evaluate_due(spark, LAKE, pipeline.Params(FORCE_RUN, DAILY_PASS_HOUR_UTC), now)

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
