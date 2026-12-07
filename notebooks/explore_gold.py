# %% Setup (dbt must NOT be running)
import os
from pyducklake import Catalog
catalog = Catalog("lake", os.getenv("LAKE_CATALOG", "lakehouse/catalog.ducklake"), data_path="lakehouse/data/")
con = catalog.connection
def sql(q):
    return con.sql(q).df()

# %% 1. Snapshot history
sql("SELECT snapshot_id, snapshot_time, changes FROM ducklake_snapshots('lake') ORDER BY snapshot_id")

# %% 2. Then vs now  (OLD_ID = a snapshot from before your second dbt build)
OLD_ID = 0  # <- replace
sql(f"""
    SELECT
        (SELECT count(*) FROM lake.silver.events_clean AT (VERSION => {OLD_ID})) AS then_rows,
        (SELECT count(*) FROM lake.silver.events_clean)                          AS now_rows
""")