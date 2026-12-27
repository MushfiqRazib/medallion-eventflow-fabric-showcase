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

# # bronze / materials
#
# Load new raw event files of the `materials` topic into its Bronze Delta table (idempotent, arrival-time cursor).
#
# Thin wrapper: the logic lives in the `eventflow` package attached to the Fabric Environment.

# PARAMETERS CELL ********************

TOPIC = "materials"
LAKE = "Tables"                   # the default lakehouse table area; a OneLake abfss:// URL also works
LANDING = "Files/landing"         # where the Azure Function lands raw event files
LISTING = "onelake"               # "onelake" lists with notebookutils; "local" lists a folder
SHUFFLE_PARTITIONS = 16           # hourly batches are small

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pathlib import Path

from eventflow.bronze import loader
from eventflow.common.spark import tune
from eventflow.fabric import landing_discover

tune(spark, SHUFFLE_PARTITIONS)
discover = landing_discover(LANDING) if LISTING == "onelake" else None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

summary = loader.run(spark, Path(LANDING), LAKE, topics=(TOPIC,), discover=discover)
result = summary[TOPIC]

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
