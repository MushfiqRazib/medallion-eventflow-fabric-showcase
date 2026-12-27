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

# # silver / materials
#
# Parse Bronze rows of the `materials` topic into typed, event-grained Silver tables (reads only new commits).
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

from eventflow.common.spark import tune
from eventflow.silver import engine

tune(spark, SHUFFLE_PARTITIONS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

summary = engine.run(spark, LAKE, topics=(TOPIC,))
result = summary.get(TOPIC, {})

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
