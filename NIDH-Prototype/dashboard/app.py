
import os

import streamlit as st
import pandas as pd
import requests

API_URL = "http://ingestion-api:8000"
API_AUTH = (
    os.getenv("NIDH_DASHBOARD_USERNAME", "national-analyst-demo"),
    os.getenv("NIDH_DASHBOARD_PASSWORD", "analyst-demo-only"),
)

st.set_page_config(
    page_title="NIDH Dashboard",
    page_icon="🏥",
    layout="wide"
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


try:
    vaccination = get_data("/analytics/district-summary")
    temperature = get_data("/analytics/temperature-summary")

    st.subheader("National Overview")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Vaccination records",
        vaccination["total_records"]
    )

    col2.metric(
        "Reporting districts",
        len(vaccination["districts"])
    )

    col3.metric(
        "Temperature readings",
        temperature["total_readings"]
    )

    col4.metric(
        "Cold-chain alerts",
        temperature["alerts"]
    )

    st.divider()

    st.subheader("Vaccination Activity by District")

    districts = vaccination["districts"]

    if districts:
        df = pd.DataFrame(districts)

        st.bar_chart(
            df.set_index("district")["total_records"]
        )

        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No vaccination records available.")

    st.divider()

    st.subheader("Cold-Chain Monitoring")

    readings = temperature["readings"]

    if readings:
        temp_df = pd.DataFrame(readings)

        alerts_df = temp_df[temp_df["status"] == "ALERT"]

        if not alerts_df.empty:
            st.warning(
                f"{len(alerts_df)} alert readings found "
                "in the latest 50 readings."
            )
        else:
            st.success("No alerts in the latest 50 readings.")

        st.dataframe(
            temp_df,
            use_container_width=True,
            hide_index=True
        )

        st.bar_chart(
            temp_df.set_index("facility_id")["temperature"]
        )
    else:
        st.info("No temperature readings available.")

    if st.button("Refresh dashboard"):
        st.cache_data.clear()
        st.rerun()

except requests.RequestException as error:
    st.error(f"Could not retrieve information from the API: {error}")
