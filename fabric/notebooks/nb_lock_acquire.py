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

# # lock_acquire
#
# Take the chain's lease lock; the pipeline skips the run when another run holds it.
#
# Thin wrapper: the logic lives in the `eventflow` package attached to the Fabric Environment.

# PARAMETERS CELL ********************

LAKE = "Tables"                   # the default lakehouse table area; a OneLake abfss:// URL also works
LANDING = "Files/landing"         # where the Azure Function lands raw event files
LISTING = "onelake"               # "onelake" lists with notebookutils; "local" lists a folder
SHUFFLE_PARTITIONS = 16           # hourly batches are small
LOCK_NAME = "hourly_chain"
OWNER = ""                         # the pipeline passes its run id, so only the holder can release
LEASE_SECONDS = 5400                # a crashed run frees the lock by itself after this long
NOW = None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import uuid
from datetime import datetime, timezone

from eventflow.common import locks

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

now = datetime.fromisoformat(NOW) if NOW else datetime.now(timezone.utc)
owner = OWNER or uuid.uuid4().hex[:12]
result = {"acquired": locks.acquire(spark, LAKE, LOCK_NAME, owner, LEASE_SECONDS, now), "owner": owner}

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
