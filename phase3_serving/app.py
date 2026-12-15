"""Task 3.3 - Warehouse operations dashboard (Streamlit, runs locally).

Reads the ProductReadings container in Cosmos DB (WarehouseDB).
Secrets come from the project .env file: COSMOS_ENDPOINT, COSMOS_KEY.
Run from the project root:   streamlit run phase3_serving/app.py
"""
import os

import altair as alt
import pandas as pd
import streamlit as st
from azure.cosmos import CosmosClient
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))
DB, CONTAINER = "WarehouseDB", "ProductReadings"

st.set_page_config(page_title="Warehouse IoT dashboard", layout="wide")


@st.cache_resource                       # one Cosmos client for the whole app session
def get_container():
    client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
    return client.get_database_client(DB).get_container_client(CONTAINER)


@st.cache_data(ttl=600)                  # cache the query result for 10 minutes: reruns cost 0 RU
def load_readings():
    container = get_container()
    sql = ("SELECT c.id, c.product_id, c.category, c.primary_metric, c.secondary_metric, "
           "c.target_label, c.event_timestamp, c.section_id, c.shelf_id FROM c")
    rows, ru = [], 0.0
    for page in container.query_items(sql, enable_cross_partition_query=True).by_page():
        rows.extend(page)
        ru += float(container.client_connection.last_response_headers["x-ms-request-charge"])
    df = pd.DataFrame(rows)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
    return df, ru


df, load_ru = load_readings()

# ---------------- sidebar filter ----------------
st.sidebar.header("Filter")
warehouses = sorted(df["category"].unique())
chosen = st.sidebar.multiselect("Warehouse", warehouses, default=warehouses)
view = df[df["category"].isin(chosen)]
st.sidebar.caption(f"Source: Cosmos DB {DB}/{CONTAINER} - {len(df):,} documents, "
                   f"{load_ru:.1f} RU to load (cached for 10 min)")

st.title("Warehouse IoT - operational dashboard")
st.caption(f"Readings from {df['event_timestamp'].min():%d %b %Y %H:%M} to "
           f"{df['event_timestamp'].max():%d %b %Y %H:%M} (original dataset timestamps)")

if view.empty:
    st.warning("Select at least one warehouse.")
    st.stop()

# ---------------- headline figures ----------------
c1, c2, c3 = st.columns(3)
c1.metric("Readings shown", f"{len(view):,}")
c2.metric("Mean order fulfilment time", f"{view['secondary_metric'].mean():.1f} s")
c3.metric("Readings flagged at risk (Target = 1)", f"{view['target_label'].mean():.1%}")

# ---------------- distribution of secondary_metric ----------------
st.subheader("Distribution of order fulfilment time")
hist = (alt.Chart(view)
        .mark_bar(opacity=0.8)
        .encode(x=alt.X("secondary_metric:Q", bin=alt.Bin(maxbins=30),
                        title="Order fulfilment time (seconds)"),
                y=alt.Y("count():Q", title="Number of readings", stack=True),
                color=alt.Color("category:N", title="Warehouse"),
                tooltip=[alt.Tooltip("category:N", title="Warehouse"),
                         alt.Tooltip("count():Q", title="Readings")])
        .properties(height=320))
st.altair_chart(hist, use_container_width=True)

# ---------------- 10 lowest-stock products/locations ----------------
# De-duplication rule: a product can appear many times, so keep only its LATEST reading
# per warehouse (business key = product_id + warehouse), then rank by current stock.
latest = (view.sort_values("event_timestamp")
              .drop_duplicates(subset=["product_id", "category"], keep="last"))
lowest = (latest.nsmallest(10, "primary_metric")
          [["product_id", "category", "section_id", "shelf_id", "primary_metric", "event_timestamp"]])

st.subheader("10 lowest-stock products (latest reading per product and warehouse)")
st.dataframe(
    lowest,
    hide_index=True,
    use_container_width=True,
    column_config={
        "product_id": "Product",
        "category": "Warehouse",
        "section_id": "Section",
        "shelf_id": "Shelf",
        "primary_metric": st.column_config.NumberColumn("Current stock (units)", format="%d units"),
        "event_timestamp": st.column_config.DatetimeColumn("Last reading", format="DD MMM YYYY HH:mm"),
    },
)
