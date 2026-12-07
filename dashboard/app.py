import os

import duckdb
import streamlit as st

# Default: the local file catalog. For the Postgres catalog (from the host) set
#   LAKE_CATALOG="postgres:dbname=ducklake host=localhost user=lake password=..."
CATALOG = os.getenv("LAKE_CATALOG", "lakehouse/catalog.ducklake")
LAKE = f"ducklake:{CATALOG}"

@st.cache_data(ttl=300)
def q(sql: str):
    with duckdb.connect() as con:                       # short-lived: never hold the catalog open
        con.sql("SET TimeZone = 'UTC'")
        if CATALOG.startswith("postgres:"):
            con.sql("INSTALL ducklake; INSTALL postgres; LOAD ducklake; LOAD postgres")
        con.sql(f"ATTACH '{LAKE}' AS lake (READ_ONLY)")
        return con.sql(sql).df()

st.title("App Log Lakehouse: gold layer")
st.caption("Synthetic data. Queries from analysis/analyst_questions.sql")

st.subheader("Daily active users")
dau = q("""SELECT d.date, count(DISTINCT f.user_key) AS dau
           FROM lake.gold.fact_events f JOIN lake.gold.dim_date d USING (date_key)
           WHERE f.user_key <> '-1' GROUP BY 1 ORDER BY 1""")
st.line_chart(dau, x="date", y="dau")

st.subheader("Funnel by device (sessions)")
funnel = q("""SELECT device,
             count(DISTINCT session_id) FILTER (WHERE event_type='view_item')   AS viewed,
             count(DISTINCT session_id) FILTER (WHERE event_type='add_to_cart') AS carted,
             count(DISTINCT session_id) FILTER (WHERE event_type='purchase')    AS purchased
           FROM lake.gold.fact_events GROUP BY 1 ORDER BY 1""")
st.bar_chart(funnel, x="device", y=["viewed", "carted", "purchased"], stack=False)
# ...same pattern for top items (Q3), sessions (Q4), retention (Q5): copy the SQL from analysis/