import http.client
import json
import os
import sys
import threading
import unittest
from http.server import ThreadingHTTPServer
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test")
os.environ.setdefault("TELEGRAM_CHAT_ID", "0")

import dashboard_server  # noqa: E402
import mqtt_client  # noqa: E402
import shared_state  # noqa: E402

TOKEN = "s3cret"


class FakeMqtt:
    def __init__(self):
        self.published = []

    def publish(self, topic, payload):
        self.published.append((topic, json.loads(payload)))


class MqttSetterTests(unittest.TestCase):
    def setUp(self):
        self.fake = FakeMqtt()
        for p in (
            mock.patch.object(mqtt_client, "_mqtt_client", self.fake),
            mock.patch.object(mqtt_client, "_mqtt_user_id", "u1"),
            mock.patch.object(mqtt_client, "USE_PRIVATE_API", True),
            mock.patch.dict(mqtt_client._device_cache, {}, clear=True),
        ):
            p.start()
            self.addCleanup(p.stop)

    def _confirm_after_publish(self, value):
        original = self.fake.publish

        def publish(topic, payload):
            original(topic, payload)
            if "/property/set" in topic:
                mqtt_client._device_cache["SN1"] = {
                    "quota": {"bms_emsStatus.minDsgSoc": value},
                    "online": True,
                    "updated_at": 0,
                }

        self.fake.publish = publish

    def test_publishes_the_delta2_discharge_config_command_on_the_set_topic(self):
        self._confirm_after_publish(20)
        mqtt_client.set_min_discharge_soc("SN1", 20, timeout_s=1, poll_s=0.01)
        topic, msg = next((t, m) for t, m in self.fake.published if "/property/set" in t)
        self.assertEqual(topic, "/app/u1/SN1/thing/property/set")
        self.assertEqual(msg["moduleType"], 2)
        self.assertEqual(msg["operateType"], "dsgCfg")
        self.assertEqual(msg["params"], {"minDsgSoc": 20})
        self.assertEqual(msg["version"], "1.0")

    def test_confirmed_when_the_device_reports_the_new_limit(self):
        self._confirm_after_publish(20)
        self.assertTrue(mqtt_client.set_min_discharge_soc("SN1", 20, timeout_s=1, poll_s=0.01))

    def test_not_confirmed_when_the_device_keeps_the_old_limit(self):
        self._confirm_after_publish(15)
        self.assertFalse(mqtt_client.set_min_discharge_soc("SN1", 20, timeout_s=0.1, poll_s=0.01))

    def test_zero_is_a_valid_confirmed_value(self):
        self._confirm_after_publish(0)
        self.assertTrue(mqtt_client.set_min_discharge_soc("SN1", 0, timeout_s=1, poll_s=0.01))

    def test_refuses_to_publish_without_a_mqtt_connection(self):
        with mock.patch.object(mqtt_client, "_mqtt_client", None):
            with self.assertRaises(RuntimeError):
                mqtt_client.set_min_discharge_soc("SN1", 20, timeout_s=0.1, poll_s=0.01)


class EndpointTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.outcome = True
        patches = [
            mock.patch.object(shared_state, "CONTROL_TOKEN", TOKEN),
            mock.patch.object(dashboard_server, "ECOFLOW_READY", True),
            mock.patch.object(dashboard_server, "SN_DELTA2", "SN1"),
            mock.patch.object(shared_state, "_save_persisted_state", lambda: None),
            mock.patch.object(mqtt_client, "set_min_discharge_soc", self._fake_set),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), dashboard_server._DashboardHandler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def _fake_set(self, sn, limit, **kwargs):
        self.calls.append((sn, limit))
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome

    def _request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
        conn.request(method, path, body=data, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        conn.close()
        try:
            return resp.status, json.loads(raw), resp
        except ValueError:
            return resp.status, raw, resp

    def _post(self, payload, token=TOKEN):
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["X-Control-Token"] = token
        return self._request("POST", "/api/discharge-limit", payload, headers)

    def test_sets_the_limit_and_reports_the_confirmation(self):
        status, body, _ = self._post({"limit": 20})
        self.assertEqual(status, 200)
        self.assertEqual(body, {"limit": 20, "confirmed": True})
        self.assertEqual(self.calls, [("SN1", 20)])

    def test_zero_removes_the_limit(self):
        status, body, _ = self._post({"limit": 0})
        self.assertEqual((status, body["limit"]), (200, 0))
        self.assertEqual(self.calls, [("SN1", 0)])

    def test_reports_when_the_device_did_not_confirm_in_time(self):
        self.outcome = False
        status, body, _ = self._post({"limit": 25})
        self.assertEqual(status, 200)
        self.assertEqual(body, {"limit": 25, "confirmed": False})

    def test_rejects_invalid_values_without_touching_the_device(self):
        for bad in [{"limit": 31}, {"limit": -1}, {"limit": 2.5}, {"limit": "15"}, {"limit": True}, {"limit": None}, {}, []]:
            status, body, _ = self._post(bad)
            self.assertEqual(status, 400, bad)
            self.assertIn("error", body)
        status, _, _ = self._request(
            "POST", "/api/discharge-limit", b"not json", {"X-Control-Token": TOKEN, "Content-Type": "application/json"}
        )
        self.assertEqual(status, 400)
        self.assertEqual(self.calls, [])

    def test_wrong_or_missing_token_is_refused_without_touching_the_device(self):
        for token in (None, "", "nope"):
            status, body, _ = self._post({"limit": 20}, token=token)
            self.assertEqual(status, 401, token)
            self.assertIn("error", body)
        self.assertEqual(self.calls, [])

    def test_disabled_when_no_token_is_configured(self):
        with mock.patch.object(shared_state, "CONTROL_TOKEN", ""):
            status, body, _ = self._post({"limit": 20}, token="")
        self.assertEqual(status, 503)
        self.assertIn("CONTROL_TOKEN", body["error"])
        self.assertEqual(self.calls, [])

    def test_a_failing_publish_is_a_gateway_error(self):
        self.outcome = RuntimeError("sin MQTT")
        status, body, _ = self._post({"limit": 20})
        self.assertEqual(status, 502)
        self.assertIn("sin MQTT", body["error"])

    def test_not_ready_when_ecoflow_is_not_configured(self):
        with mock.patch.object(dashboard_server, "ECOFLOW_READY", False):
            status, _, _ = self._post({"limit": 20})
        self.assertEqual(status, 503)
        self.assertEqual(self.calls, [])

    def test_preflight_allows_the_token_header_and_keeps_content_type(self):
        status, _, resp = self._request("OPTIONS", "/api/discharge-limit")
        allowed = resp.getheader("Access-Control-Allow-Headers")
        self.assertEqual(status, 204)
        self.assertIn("X-Control-Token", allowed)
        self.assertIn("Content-Type", allowed)

    def test_ac_origin_keeps_working_as_before(self):
        status, body, _ = self._request("POST", "/api/ac-origin", {"origin": "grid"}, {"Content-Type": "application/json"})
        self.assertEqual((status, body), (200, {"ac_origin": "grid", "grid_out": False}))
        status, body, _ = self._request("POST", "/api/ac-origin", {"origin": "x"}, {"Content-Type": "application/json"})
        self.assertEqual(status, 400)


if __name__ == "__main__":
    unittest.main()
