import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import streamlit as st
from streamlit.testing.v1 import AppTest

import api_client

APP_PATH = Path(__file__).with_name("app.py")
DISTRICT_SUMMARY = {
    "total_records": 12,
    "districts": [
        {
            "district": "D001",
            "total_records": 12,
            "unique_children": 10,
            "facilities": 2,
        }
    ],
}
TEMPERATURE_SUMMARY = {
    "total_readings": 20,
    "alerts": 1,
    "readings": [
        {
            "sensor_id": "SYN-SENSOR-0001",
            "facility_id": "F0001",
            "temperature": 5.2,
            "recorded_at": "2025-01-01T00:00:00Z",
            "status": "NORMAL",
        }
    ],
}
ALERT_PAGE = {
    "total": 1,
    "limit": 50,
    "offset": 0,
    "records": [
        {
            "record_id": "318ce8d8-6e62-46e4-8e98-1b240a7dfe92",
            "sensor_id": "SYN-SENSOR-0001",
            "facility_id": "F0001",
            "temperature": 9.2,
            "recorded_at": "2025-01-01T00:00:00Z",
            "status": "ALERT",
        }
    ],
}


class DashboardFormTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()
        self.get_data_patch = patch.object(
            api_client,
            "get_data",
            side_effect=self.fake_get_data,
        )
        self.submit_patch = patch.object(
            api_client,
            "submit_record",
            return_value={"status": "accepted", "batch_id": "DASHBOARD-TEST"},
        )
        self.allocate_patch = patch.object(
            api_client,
            "allocate_child_id",
            return_value="SYN-0000100001",
        )
        self.children_patch = patch.object(
            api_client,
            "get_children",
            return_value={
                "total": 1,
                "limit": 50,
                "offset": 0,
                "child_ids": ["SYN-0000100001"],
            },
        )
        self.lookup_result = {
            "vaccinations": [],
            "temperature_readings": [],
        }
        self.get_data_patch.start()
        self.submit_mock = self.submit_patch.start()
        self.allocate_mock = self.allocate_patch.start()
        self.children_patch.start()
        self.addCleanup(self.get_data_patch.stop)
        self.addCleanup(self.submit_patch.stop)
        self.addCleanup(self.allocate_patch.stop)
        self.addCleanup(self.children_patch.stop)

    def fake_get_data(self, endpoint):
        if endpoint == "/analytics/district-summary":
            return DISTRICT_SUMMARY
        if endpoint == "/analytics/temperature-summary":
            return TEMPERATURE_SUMMARY
        if endpoint.startswith("/analytics/temperature-alerts?"):
            return ALERT_PAGE
        if endpoint.startswith("/analytics/records/lookup?"):
            return self.lookup_result
        raise AssertionError(f"Unexpected dashboard endpoint: {endpoint}")

    def open_view(self, label):
        app = AppTest.from_file(str(APP_PATH)).run(timeout=10)
        self.assertFalse(app.exception)
        app.segmented_control(key="dashboard_view").set_value(label).run()
        self.assertFalse(app.exception)
        return app

    def test_vaccination_form_posts_annex_b_record(self):
        app = self.open_view("Record vaccination")
        app.form_submit_button(key="vaccination_submit").click().run()

        self.assertFalse(app.exception)
        self.assertTrue(app.success)
        self.allocate_mock.assert_called_once_with()
        self.submit_mock.assert_called_once()
        endpoint, record, stream = self.submit_mock.call_args.args
        self.assertEqual(endpoint, "/sync/vaccinations")
        self.assertEqual(stream, "vaccinations")
        self.assertEqual(
            len(json.dumps(record, separators=(",", ":")).encode()),
            1024,
        )
        self.assertEqual(record["district_id"], "D001")
        self.assertEqual(record["facility_id"], "F0001")
        self.assertEqual(record["child_id"], "SYN-0000100001")

    def test_existing_child_can_be_selected_without_entering_child_id(self):
        app = self.open_view("Record vaccination")
        app.segmented_control(key="vaccination_child_mode").set_value(
            "Use an existing child"
        ).run()
        app.form_submit_button(key="vaccination_submit").click().run()

        self.assertFalse(app.exception)
        self.assertTrue(app.success)
        self.allocate_mock.assert_not_called()
        _, record, _ = self.submit_mock.call_args.args
        self.assertEqual(record["child_id"], "SYN-0000100001")

    def test_alert_workspace_shows_alert_records_without_temperature_chart(self):
        app = self.open_view("Cold-chain alerts")

        self.assertFalse(app.exception)
        self.assertTrue(
            any("318ce8d8" in str(frame.value) for frame in app.dataframe)
        )
        self.assertFalse(app.get("scatter_chart"))

    def test_overview_alert_total_opens_the_alert_records(self):
        app = AppTest.from_file(str(APP_PATH)).run(timeout=10)
        app.button(key="open_alert_workspace").click().run()

        self.assertFalse(app.exception)
        self.assertTrue(
            any("318ce8d8" in str(frame.value) for frame in app.dataframe)
        )

    def test_record_lookup_shows_no_results_message(self):
        app = self.open_view("Find records")
        app.text_input(key="record_lookup_input").set_value("SYN-0000100001")
        app.form_submit_button(key="record_lookup_submit").click().run()

        self.assertFalse(app.exception)
        self.assertTrue(
            any(
                "No records were found" in element.value
                for element in app.info
            )
        )

    def test_lookup_result_can_be_selected_for_another_vaccination(self):
        self.lookup_result = {
            "vaccinations": [
                {
                    "record_id": "318ce8d8-6e62-46e4-8e98-1b240a7dfe92",
                    "child_id": "SYN-0000100001",
                    "district_id": "D001",
                    "facility_id": "F0001",
                    "vaccine_code": "BCG",
                    "dose_no": 1,
                }
            ],
            "temperature_readings": [],
        }
        app = self.open_view("Find records")
        app.text_input(key="record_lookup_input").set_value(
            "SYN-0000100001"
        )
        app.form_submit_button(key="record_lookup_submit").click().run()
        app.button(key="use_lookup_child").click().run()

        self.assertFalse(app.exception)
        self.assertEqual(
            app.segmented_control(key="dashboard_view").value,
            "Record vaccination",
        )
        self.assertEqual(
            app.segmented_control(key="vaccination_child_mode").value,
            "Use an existing child",
        )
        self.assertEqual(
            app.selectbox(key="vaccination_existing_child_0_").value,
            "SYN-0000100001",
        )

    def test_temperature_form_posts_annex_b_record(self):
        app = self.open_view("Record temperature")
        app.number_input(key="temperature_sensor_number").set_value(7)
        app.number_input(key="temperature_facility_number").set_value(12)
        app.number_input(key="temperature_value").set_value(8.5)
        app.form_submit_button(key="temperature_submit").click().run()

        self.assertFalse(app.exception)
        self.assertTrue(app.success)
        self.submit_mock.assert_called_once()
        endpoint, record, stream = self.submit_mock.call_args.args
        self.assertEqual(endpoint, "/sync/temperatures")
        self.assertEqual(stream, "temperatures")
        self.assertEqual(
            set(record),
            {"sensor_id", "facility_id", "ts", "temp_c"},
        )
        self.assertEqual(record["sensor_id"], "SYN-SENSOR-0007")
        self.assertEqual(record["facility_id"], "F0012")
        self.assertEqual(record["temp_c"], 8.5)

    def test_vaccination_builder_rejects_child_outside_pool(self):
        with self.assertRaises(ValueError):
            api_client.make_vaccination_record(
                child_id="SYN-9999999999",
                district_id="D001",
                facility_number=1,
                vaccine_code="BCG",
                dose_no=1,
                batch_number=1,
                device_number=1,
            )

    def test_submit_record_sends_idempotency_key(self):
        self.submit_patch.stop()
        response = Mock()
        response.status_code = 202
        response.json.return_value = {
            "status": "accepted",
            "batch_id": "DASHBOARD-vaccinations-test",
        }

        with patch.object(api_client.requests, "post", return_value=response) as post:
            result = api_client.submit_record(
                "/sync/vaccinations",
                {"record_id": "test"},
                "vaccinations",
            )

        self.assertEqual(result["status"], "accepted")
        request = post.call_args
        self.assertTrue(
            request.kwargs["headers"]["Idempotency-Key"].startswith(
                "DASHBOARD-vaccinations-"
            )
        )
        self.assertEqual(
            request.kwargs["json"],
            {"records": [{"record_id": "test"}]},
        )

    def test_api_submission_failure_is_shown_in_form(self):
        self.submit_mock.side_effect = RuntimeError("HTTP 422: invalid record")
        app = self.open_view("Record temperature")
        app.form_submit_button(key="temperature_submit").click().run()

        self.assertFalse(app.exception)
        self.assertTrue(app.error)
        self.assertIn("HTTP 422: invalid record", app.error[0].value)


if __name__ == "__main__":
    unittest.main()
