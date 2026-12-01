from datetime import datetime
from typing import Any

import pandas as pd
import requests
import streamlit as st

import api_client

st.set_page_config(
    page_title="NIDH dashboard",
    page_icon=":material/vaccines:",
    layout="wide",
)


@st.cache_data(ttl=10, max_entries=2)
def get_data(endpoint: str) -> dict[str, Any]:
    return api_client.get_data(endpoint)


def submit_record(endpoint: str, record: dict[str, object], stream: str) -> None:
    try:
        result = api_client.submit_record(endpoint, record, stream)
    except requests.RequestException as error:
        st.error(f"Could not reach the ingestion API: {error}")
        return
    except (RuntimeError, ValueError) as error:
        st.error(f"The ingestion API did not accept the record: {error}")
        return

    get_data.clear()
    st.success(
        f"Record accepted for processing. Batch ID: {result['batch_id']}"
    )


with st.sidebar:
    st.markdown(":material/health_and_safety: **NIDH**")
    st.caption("National immunisation data hub")
    st.subheader("Dashboard controls")
    auto_refresh = st.toggle(
        "Auto-refresh overview",
        value=False,
        help="Refresh summary data while the overview is open.",
    )
    refresh_interval = st.selectbox(
        "Refresh interval",
        (10, 30, 60),
        index=1,
        format_func=lambda seconds: f"{seconds} seconds",
        disabled=not auto_refresh,
    )
    if st.button(
        "Refresh now",
        type="primary",
        icon=":material/refresh:",
        width="stretch",
    ):
        get_data.clear()
        st.rerun()

st.title("National immunisation data hub")
st.caption("Vaccination coverage and cold-chain monitoring")

view = st.segmented_control(
    "Workspace",
    options=("Overview", "Record vaccination", "Record temperature"),
    default="Overview",
    required=True,
    key="dashboard_view",
    width="stretch",
)


@st.fragment(run_every=f"{refresh_interval}s" if auto_refresh else None)
def render_overview() -> None:
    try:
        vaccination = get_data("/analytics/district-summary")
        temperature = get_data("/analytics/temperature-summary")
    except requests.RequestException as error:
        st.error(f"Could not retrieve dashboard data: {error}")
        return
    except ValueError as error:
        st.error(f"The analytics API returned invalid data: {error}")
        return

    if vaccination.get("_stale") or temperature.get("_stale"):
        st.warning(
            "One or more summaries are temporarily showing a cached snapshot."
        )

    checked_at = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    refresh_mode = (
        f"Auto-refreshing every {refresh_interval} seconds."
        if auto_refresh
        else "Auto-refresh is off."
    )
    st.caption(f"Checked at {checked_at}. {refresh_mode}")

    metrics = st.columns(4, border=True)
    metrics[0].metric(
        "Vaccination records",
        f"{vaccination['total_records']:,}",
    )
    metrics[1].metric(
        "Reporting districts",
        f"{len(vaccination['districts']):,}",
    )
    metrics[2].metric(
        "Temperature readings",
        f"{temperature['total_readings']:,}",
    )
    metrics[3].metric(
        "Cold-chain alerts",
        f"{temperature['alerts']:,}",
    )

    st.subheader("Vaccination activity by district")
    districts = vaccination["districts"]
    if districts:
        district_df = pd.DataFrame(districts)
        top_districts = district_df.nlargest(10, "total_records")
        chart_column, table_column = st.columns([1.1, 1])
        with chart_column:
            st.bar_chart(
                top_districts,
                x="district",
                y="total_records",
                alt="Ten districts with the most recorded vaccinations",
            )
        with table_column:
            st.dataframe(
                district_df,
                hide_index=True,
                alt="Vaccination totals and facility coverage by district",
            )
    else:
        st.info("No vaccination records are available yet.")

    st.subheader("Cold-chain monitoring")
    readings = temperature["readings"]
    if not readings:
        st.info("No temperature readings are available yet.")
        return

    temp_df = pd.DataFrame(readings)
    facility_options = sorted(temp_df["facility_id"].unique())
    filter_column, alert_column = st.columns([2, 1])
    selected_facility = filter_column.selectbox(
        "Facility",
        ["All facilities", *facility_options],
        key="temperature_facility_filter",
    )
    alerts_only = alert_column.toggle(
        "Alerts only",
        value=False,
        key="temperature_alerts_only",
    )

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
            f"{alert_count} alerts in the latest {len(temp_df)} readings."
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
        alt="Recent cold-chain readings by time and alert status",
    )
    st.dataframe(
        filtered_df,
        hide_index=True,
        alt="Recent temperature readings with facility and alert status",
    )


def render_vaccination_form() -> None:
    st.subheader("Record a vaccination")
    st.caption(
        "Enter the Annex B identifiers. Administration and device timestamps "
        "are captured in UTC when you submit."
    )

    with st.form("vaccination_form"):
        left, right = st.columns(2)
        child_id = left.text_input(
            "Child ID",
            placeholder="SYN-0000100000",
            key="vaccination_child_id",
            help="Use SYN- followed by a 10-digit ID from the synthetic pool.",
        )
        district_id = right.selectbox(
            "District",
            api_client.DISTRICT_IDS,
            key="vaccination_district_id",
        )
        facility_number = left.number_input(
            "Facility number",
            min_value=1,
            max_value=3200,
            value=1,
            step=1,
            key="vaccination_facility_number",
            help="Stored as F0001 through F3200.",
        )
        vaccine_code = right.selectbox(
            "Vaccine",
            api_client.VACCINE_CODES,
            key="vaccination_vaccine_code",
        )
        dose_no = left.selectbox(
            "Dose number",
            (1, 2, 3),
            key="vaccination_dose_no",
        )
        batch_number = right.number_input(
            "Batch number",
            min_value=0,
            max_value=999999,
            value=1,
            step=1,
            key="vaccination_batch_number",
            help="Stored as SYN-BATCH- followed by six digits.",
        )
        device_number = left.number_input(
            "Device number",
            min_value=1,
            max_value=3200,
            value=1,
            step=1,
            key="vaccination_device_number",
            help="Stored as SYN-DEVICE-0001 through SYN-DEVICE-3200.",
        )
        submitted = st.form_submit_button(
            "Submit vaccination",
            type="primary",
            icon=":material/vaccines:",
            width="stretch",
            key="vaccination_submit",
        )

    if not submitted:
        return

    try:
        record = api_client.make_vaccination_record(
            child_id=child_id.strip(),
            district_id=district_id,
            facility_number=int(facility_number),
            vaccine_code=vaccine_code,
            dose_no=int(dose_no),
            batch_number=int(batch_number),
            device_number=int(device_number),
        )
    except ValueError as error:
        st.error(f"Check the vaccination details: {error}")
        return

    submit_record("/sync/vaccinations", record, "vaccinations")


def render_temperature_form() -> None:
    st.subheader("Record a temperature reading")
    st.caption(
        "Readings are sent to the sensor stream. Sensor time is captured in "
        "UTC when you submit."
    )

    with st.form("temperature_form"):
        left, right = st.columns(2)
        sensor_number = left.number_input(
            "Sensor number",
            min_value=1,
            max_value=3200,
            value=1,
            step=1,
            key="temperature_sensor_number",
            help="Stored as SYN-SENSOR-0001 through SYN-SENSOR-3200.",
        )
        facility_number = right.number_input(
            "Facility number",
            min_value=1,
            max_value=3200,
            value=1,
            step=1,
            key="temperature_facility_number",
            help="Stored as F0001 through F3200.",
        )
        temp_c = st.number_input(
            "Temperature (°C)",
            min_value=-30.0,
            max_value=60.0,
            value=5.0,
            step=0.1,
            format="%.1f",
            key="temperature_value",
        )
        submitted = st.form_submit_button(
            "Submit temperature reading",
            type="primary",
            icon=":material/device_thermostat:",
            width="stretch",
            key="temperature_submit",
        )

    if not submitted:
        return

    try:
        record = api_client.make_temperature_record(
            sensor_number=int(sensor_number),
            facility_number=int(facility_number),
            temp_c=float(temp_c),
        )
    except ValueError as error:
        st.error(f"Check the temperature details: {error}")
        return

    submit_record("/sync/temperatures", record, "temperatures")


if view == "Overview":
    render_overview()
elif view == "Record vaccination":
    render_vaccination_form()
elif view == "Record temperature":
    render_temperature_form()
