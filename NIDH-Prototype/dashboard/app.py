import os
from datetime import datetime

import pandas as pd
import requests
import streamlit as st

API_URL = "http://ingestion-api:8000"
API_AUTH = (
    os.getenv("NIDH_DASHBOARD_USERNAME", "national-analyst-demo"),
    os.getenv("NIDH_DASHBOARD_PASSWORD", "analyst-demo-only"),
)

st.set_page_config(
    page_title="NIDH Dashboard",
    page_icon="🏥",
    layout="wide",
)

st.title("National Immunisation Data Hub")
st.caption("National vaccination and cold-chain monitoring")


@st.cache_data(ttl=10, max_entries=2)
def get_data(endpoint):
    response = requests.get(
        f"{API_URL}{endpoint}",
        timeout=15,
        auth=API_AUTH,
    )
    response.raise_for_status()
    return response.json()


with st.sidebar:
    st.header("Dashboard controls")
    auto_refresh = st.toggle(
        "Auto-refresh",
        value=False,
        help="Refresh dashboard data periodically while this page is open.",
    )
    refresh_interval = st.selectbox(
        "Refresh interval",
        (10, 30, 60),
        index=1,
        format_func=lambda seconds: f"{seconds} seconds",
        disabled=not auto_refresh,
    )
    if st.button("Refresh now", type="primary", use_container_width=True):
        get_data.clear()
        st.rerun()


@st.fragment(run_every=f"{refresh_interval}s" if auto_refresh else None)
def render_dashboard():
    try:
        vaccination = get_data("/analytics/district-summary")
        temperature = get_data("/analytics/temperature-summary")

        if vaccination.get("_stale") or temperature.get("_stale"):
            st.warning(
                "One or more summaries are temporarily showing a cached "
                "snapshot while the API refreshes."
            )

        updated_at = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
        refresh_mode = (
            f"Auto-refreshing every {refresh_interval} seconds."
            if auto_refresh
            else "Auto-refresh is off."
        )
        st.caption(f"Checked at {updated_at}. {refresh_mode}")

        st.subheader("National Overview")
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Vaccination records", vaccination["total_records"])
        col2.metric("Reporting districts", len(vaccination["districts"]))
        col3.metric("Temperature readings", temperature["total_readings"])
        col4.metric("Cold-chain alerts", temperature["alerts"])

        st.divider()
        st.subheader("Vaccination Activity by District")
        districts = vaccination["districts"]
        if districts:
            district_df = pd.DataFrame(districts)
            chart_column, table_column = st.columns([1.2, 1])
            with chart_column:
                st.bar_chart(
                    district_df.set_index("district")["total_records"]
                )
            with table_column:
                st.dataframe(
                    district_df,
                    use_container_width=True,
                    hide_index=True,
                )
        else:
            st.info("No vaccination records available.")

        st.divider()
        st.subheader("Cold-Chain Monitoring")
        readings = temperature["readings"]
        if not readings:
            st.info("No temperature readings available.")
            return

        temp_df = pd.DataFrame(readings)
        facility_options = sorted(temp_df["facility_id"].unique())
        filter_column, alert_column = st.columns([2, 1])
        selected_facility = filter_column.selectbox(
            "Facility",
            ["All facilities", *facility_options],
        )
        alerts_only = alert_column.toggle("Alerts only", value=False)

        filtered_df = temp_df
        if selected_facility != "All facilities":
            filtered_df = filtered_df[
                filtered_df["facility_id"] == selected_facility
            ]
        if alerts_only:
            filtered_df = filtered_df[filtered_df["status"] == "ALERT"]

        alert_count = int((temp_df["status"] == "ALERT").sum())
        if alert_count:
            st.warning(
                f"{alert_count} alert readings found in the latest "
                f"{len(temp_df)} readings."
            )
        else:
            st.success(f"No alerts in the latest {len(temp_df)} readings.")

        if filtered_df.empty:
            st.info("No readings match the selected filters.")
            return

        chart_df = filtered_df.copy()
        chart_df["recorded_at"] = pd.to_datetime(
            chart_df["recorded_at"],
            utc=True,
        )
        st.scatter_chart(
            chart_df,
            x="recorded_at",
            y="temperature",
            color="status",
        )
        st.dataframe(
            filtered_df,
            use_container_width=True,
            hide_index=True,
        )
    except requests.RequestException as error:
        st.error(f"Could not retrieve information from the API: {error}")


render_dashboard()
