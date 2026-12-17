import streamlit as st

from dashboard.views import (
    benchmarks,
    customers,
    monitoring,
    overview,
    quality,
    sales,
)
from dashboard.views import workspace as upload_workspace

st.set_page_config(
    page_title="NexusLake | Data Intelligence",
    page_icon="🌐",
    layout="wide",
    initial_sidebar_state="expanded",
)

with st.sidebar:
    st.title("NexusLake")
    st.caption("Enterprise Data Intelligence")

    st.divider()

    workspace = st.radio(
        "Workspace",
        ["Sample dataset", "Upload your own data"],
    )

    st.divider()

    if workspace == "Sample dataset":
        page = st.radio(
            "Navigation",
            [
                "Executive Overview",
                "Sales Analytics",
                "Customer Intelligence",
                "Data Quality",
                "Pipeline Monitor",
                "Engineering Benchmarks",
            ],
        )

    st.divider()

    if st.button("Refresh warehouse data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.caption("Powered by Snowflake, Iceberg, dbt and Airflow")
    st.caption("Synthetic e-commerce demonstration")

if workspace == "Upload your own data":
    upload_workspace.render()

elif page == "Executive Overview":
    try:
        overview.render()
    except Exception:
        st.error("Unable to load warehouse analytics. Check the local terminal.")
        raise

elif page == "Sales Analytics":
    sales.render()

elif page == "Customer Intelligence":
    customers.render()

elif page == "Data Quality":
    quality.render()

elif page == "Pipeline Monitor":
    monitoring.render()

elif page == "Engineering Benchmarks":
    benchmarks.render()
