import json
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from mfi_ddb.data_adapters import aconity
from mfi_ddb.streamer._mqtt_spb import MqttSpb
from mfi_ddb.streamer.mqtt_spb_wrapper import MetricDataType, MqttSpbEntityDevice, SpbPayloadParser
from mfi_ddb.topic_families.historian import HistorianTopicFamily
from mfi_ddb.utils.script_utils import get_blob_json_payload_from_dict


class TestAconityAdapter(TestCase):
    def test_state_type_labels_serialize_as_text(self):
        config = {
            "aconity": {},
            "trial_id": "test_trial",
            "topics": [{"component_id": "aconity_state", "topic": "State"}],
        }
        with patch.object(aconity, "AconityClient"), patch.object(
            aconity.AconityDataAdapter, "connect"
        ):
            adapter = aconity.AconityDataAdapter(config)

        # State frames carry the type label and measurement value in separate fields.
        frame = {
            "topic": "State",
            "data": [
                {"type": "int", "value": "001"},
                {"type": "bool", "value": "True"},
                {"type": "float", "value": ".5"},
            ],
        }
        adapter._topic_callback(SimpleNamespace(topic="State", payload=json.dumps(frame)))
        adapter.get_data()

        blob = get_blob_json_payload_from_dict(
            {"adapter": {"sample_data": adapter.data}}, "birth.json", config["trial_id"]
        )
        state = json.loads(blob["file"])["adapter"]["sample_data"]["aconity_state"]
        self.assertEqual(state["data/data_0/type"], "int")
        self.assertEqual(state["data/data_0/value"], 1)
        self.assertEqual(state["data/data_1/type"], "bool")
        self.assertIs(state["data/data_1/value"], True)
        self.assertEqual(state["data/data_2/type"], "float")
        self.assertEqual(state["data/data_2/value"], 0.5)

    def test_state_updates_follow_the_current_metric_type(self):
        streamer = MqttSpb(
            {"mqtt": {"enterprise": "test", "site": "lab", "broker_address": "broker"}},
            HistorianTopicFamily(),
        )
        metrics = []

        def capture(device):
            payload = SpbPayloadParser(device.serialize_payload_data()).payload
            metrics.extend(payload["metrics"])

        with patch.object(MqttSpbEntityDevice, "connect", return_value=True), patch.object(
            MqttSpbEntityDevice, "publish_data", capture
        ):
            streamer.connect(["aconity_state"])
            for value in (0, True, 7):
                streamer.stream_data({"aconity_state": {"value": value}})

        self.assertEqual([item["name"] for item in metrics], ["DATA/value"] * 3)
        self.assertEqual(
            [item["datatype"] for item in metrics],
            [MetricDataType.Int64, MetricDataType.Boolean, MetricDataType.Int64],
        )
        self.assertIs(metrics[1]["value"], True)
        self.assertEqual(metrics[2]["value"], 7)
