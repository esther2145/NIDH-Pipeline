from datetime import datetime
from typing import Any

import pandas as pd
import requests
import streamlit as st

import api_client

PAGE_SIZE = 50

st.set_page_config(
    page_title="NIDH dashboard",
    page_icon=":material/vaccines:",
    layout="wide",
)


@st.cache_data(ttl=10, max_entries=2)
def get_data(endpoint: str) -> dict[str, Any]:
    return api_client.get_data(endpoint)


def submit_record(endpoint: str, record: dict[str, object], stream: str) -> bool:
    try:
        result = api_client.submit_record(endpoint, record, stream)
    except requests.RequestException as error:
        st.error(f"Could not reach the ingestion API: {error}")
        return False
    except (RuntimeError, ValueError) as error:
        st.error(f"The ingestion API did not accept the record: {error}")
        return False

    get_data.clear()
    st.success(
        f"Record accepted for processing. Batch ID: {result['batch_id']}"
    )
    return True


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
st.caption("Vaccination records and cold-chain alerts")

view = st.segmented_control(
    "Workspace",
    options=(
        "Overview",
        "Find records",
        "Cold-chain alerts",
        "Record vaccination",
        "Record temperature",
    ),
    default="Overview",
    required=True,
    key="dashboard_view",
    width="stretch",
)


def open_alert_workspace() -> None:
    st.session_state["show_temperature_alerts"] = True


def close_alert_workspace() -> None:
    st.session_state["show_temperature_alerts"] = False


def select_child_for_vaccination(child_id: str) -> None:
    st.session_state["selected_existing_child"] = child_id
    st.session_state["vaccination_child_mode"] = "Use an existing child"
    st.session_state["dashboard_view"] = "Record vaccination"


def reset_alert_page() -> None:
    st.session_state["temperature_alert_offset"] = 0


def reset_child_page() -> None:
    st.session_state["existing_child_offset"] = 0


def render_alerts(inline: bool = False) -> None:
    st.subheader("Cold-chain alerts")
    if inline:
        st.button(
            "Hide alert records",
            key="hide_alert_workspace",
            on_click=close_alert_workspace,
        )
    st.caption(
        "Alerts are readings below 2°C or above 8°C. Results include all "
        "stored alerts and are paginated."
    )
    selected_facility = st.selectbox(
        "Facility",
        ("All facilities", *api_client.FACILITY_IDS),
        key="alert_facility_filter",
        on_change=reset_alert_page,
    )
    facility_id = (
        None if selected_facility == "All facilities" else selected_facility
    )
    offset = st.session_state.get("temperature_alert_offset", 0)
    try:
        result = api_client.get_temperature_alerts(
            facility_id=facility_id,
            limit=PAGE_SIZE,
            offset=offset,
        )
    except requests.RequestException as error:
        st.error(f"Could not retrieve cold-chain alerts: {error}")
        return
    except ValueError as error:
        st.error(f"The analytics API returned invalid alert data: {error}")
        return

    total = int(result["total"])
    records = result["records"]
    if not records:
        st.info("No cold-chain alerts match this facility.")
    else:
        st.dataframe(
            pd.DataFrame(records),
            hide_index=True,
            width="stretch",
            alt="Paginated concerning temperature readings",
        )
    page_count = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
    current_page = offset // PAGE_SIZE + 1
    st.caption(f"{total:,} matching alerts · Page {current_page} of {page_count}")
    previous, _, next_page = st.columns([1, 3, 1])
    with previous:
        if st.button(
            "Previous",
            disabled=offset == 0,
            key="previous_alert_page",
        ):
            st.session_state["temperature_alert_offset"] = max(
                0, offset - PAGE_SIZE
            )
            st.rerun()
    with next_page:
        if st.button(
            "Next",
            disabled=offset + PAGE_SIZE >= total,
            key="next_alert_page",
        ):
            st.session_state["temperature_alert_offset"] = offset + PAGE_SIZE
            st.rerun()


def render_record_lookup() -> None:
    st.subheader("Find records")
    st.caption(
        "Look up a vaccination by record UUID or child ID, or temperature "
        "readings by record UUID or sensor ID."
    )
    with st.form("record_lookup_form"):
        identifier = st.text_input(
            "Record, child, or sensor ID",
            key="record_lookup_input",
            placeholder="SYN-0000100000 or a record UUID",
        )
        submitted = st.form_submit_button(
            "Find records",
            type="primary",
            icon=":material/search:",
            width="stretch",
            key="record_lookup_submit",
        )
    if submitted:
        st.session_state["record_lookup_identifier"] = identifier.strip()

    identifier = st.session_state.get("record_lookup_identifier", "")
    if not identifier:
        st.info("Enter an identifier to search.")
        return

    try:
        results = api_client.lookup_records(identifier)
    except requests.RequestException as error:
        st.error(f"Could not search records: {error}")
        return
    except ValueError as error:
        st.error(f"The analytics API returned invalid lookup data: {error}")
        return

    vaccinations = results.get("vaccinations", [])
    readings = results.get("temperature_readings", [])
    if vaccinations:
        st.markdown("#### Vaccination records")
        st.dataframe(
            pd.DataFrame(vaccinations),
            hide_index=True,
            width="stretch",
            alt="Vaccination records matching the searched identifier",
        )
        child_ids = sorted({row["child_id"] for row in vaccinations})
        if len(child_ids) == 1:
            st.button(
                f"Record another vaccination for {child_ids[0]}",
                key="use_lookup_child",
                on_click=select_child_for_vaccination,
                args=(child_ids[0],),
            )
    if readings:
        st.markdown("#### Temperature readings")
        st.dataframe(
            pd.DataFrame(readings),
            hide_index=True,
            width="stretch",
            alt="Temperature readings matching the searched identifier",
        )
    if not vaccinations and not readings:
        st.info("No records were found for that identifier.")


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
    metrics[3].button(
        f"Cold-chain alerts: {temperature['alerts']:,}",
        icon=":material/warning:",
        width="stretch",
        help="Open the complete, paginated list of concerning readings.",
        key="open_alert_workspace",
        on_click=open_alert_workspace,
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
    if st.session_state.get("show_temperature_alerts"):
        render_alerts(inline=True)


def render_vaccination_form() -> None:
    st.subheader("Record a vaccination")
    st.caption(
        "Choose whether this is a new child or another vaccination for an "
        "existing child. Administration and device timestamps use UTC."
    )

    child_mode = st.segmented_control(
        "Child record",
        options=("Register a new child", "Use an existing child"),
        default="Register a new child",
        required=True,
        key="vaccination_child_mode",
    )
    existing_child_id = None
    if child_mode == "Use an existing child":
        prefix = st.text_input(
            "Filter child IDs by prefix (optional)",
            key="existing_child_prefix",
            placeholder="SYN-00010",
            on_change=reset_child_page,
        )
        offset = st.session_state.get("existing_child_offset", 0)
        try:
            children_result = api_client.get_children(
                prefix=prefix.strip() or None,
                limit=PAGE_SIZE,
                offset=offset,
            )
        except requests.RequestException as error:
            st.error(f"Could not retrieve existing children: {error}")
            return
        except ValueError as error:
            st.error(f"The analytics API returned invalid child data: {error}")
            return

        child_ids = list(children_result["child_ids"])
        selected_child = st.session_state.get("selected_existing_child")
        if (
            selected_child
            and selected_child not in child_ids
            and (
                not prefix.strip()
                or selected_child.startswith(prefix.strip())
            )
        ):
            child_ids.insert(0, selected_child)
        if not child_ids:
            st.info("No existing children match that filter.")
            return
        selected_index = (
            child_ids.index(selected_child)
            if selected_child in child_ids
            else 0
        )
        existing_child_id = st.selectbox(
            "Select existing child",
            child_ids,
            index=selected_index,
            key=f"vaccination_existing_child_{offset}_{prefix.strip()}",
        )
        previous, _, next_page = st.columns([1, 3, 1])
        with previous:
            if st.button(
                "Previous children",
                disabled=offset == 0,
                key="previous_children",
            ):
                st.session_state["existing_child_offset"] = max(
                    0, offset - PAGE_SIZE
                )
                st.rerun()
        with next_page:
            if st.button(
                "More children",
                disabled=offset + PAGE_SIZE >= int(children_result["total"]),
                key="next_children",
            ):
                st.session_state["existing_child_offset"] = offset + PAGE_SIZE
                st.rerun()
    else:
        st.info(
            "A new child ID is reserved automatically when you submit. "
            "The ID is not consumed when you merely open this form."
        )

    with st.form("vaccination_form"):
        left, right = st.columns(2)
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

    if child_mode == "Register a new child":
        child_id = st.session_state.get("pending_new_child_id")
        if child_id is None:
            try:
                child_id = api_client.allocate_child_id()
            except requests.RequestException as error:
                st.error(f"Could not reserve a new child ID: {error}")
                return
            except ValueError as error:
                st.error(f"The ID service returned invalid data: {error}")
                return
            st.session_state["pending_new_child_id"] = child_id
    else:
        child_id = existing_child_id
    if child_id is None:
        st.error("Select an existing child or register a new child.")
        return

    try:
        record = api_client.make_vaccination_record(
            child_id=child_id,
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

    if submit_record("/sync/vaccinations", record, "vaccinations"):
        if child_mode == "Register a new child":
            st.session_state.pop("pending_new_child_id", None)
            st.info(f"Assigned child ID: {child_id}")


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
elif view == "Find records":
    render_record_lookup()
elif view == "Cold-chain alerts":
    render_alerts()
elif view == "Record vaccination":
    render_vaccination_form()
elif view == "Record temperature":
    render_temperature_form()
