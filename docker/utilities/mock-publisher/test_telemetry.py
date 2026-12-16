import math
import unittest

from mqttmock import Telemetry


class TelemetryTests(unittest.TestCase):
    def setUp(self):
        self.generator = Telemetry({"anomalies": {"enabled": True}, "telemetry": {"temperature_key": "temperature_c"}})

    def test_full_cycle_has_faults_and_returns_to_baseline(self):
        baseline, heat, pressure, recovered = [self.generator.sample(t) for t in (5, 40, 50, 85)]
        self.assertLess(baseline["temperature_c"], 26)
        self.assertEqual(baseline["anomaly_active"], 0)
        self.assertGreater(heat["temperature_c"], 38)
        self.assertGreater(heat["vibration_mm_s"], 3)
        self.assertEqual(heat["anomaly_active"], 1)
        self.assertLess(pressure["pressure_bar"], 3)
        self.assertEqual(pressure["AV WiFi RSSI (dBm)"], -96)
        self.assertEqual(recovered["anomaly_active"], 0)
        self.assertLess(recovered["temperature_c"], 26)

    def test_seed_reproduces_measurements_and_long_runs_stay_bounded(self):
        other = Telemetry({"anomalies": {"enabled": True}, "telemetry": {"temperature_key": "temperature_c"}})
        for t in (0, 90, 3600, 86400, 10**7):
            sample = self.generator.sample(t)
            self.assertEqual(sample, other.sample(t))
            self.assertTrue(all(math.isfinite(v) for v in sample.values() if isinstance(v, (float, int))))
            self.assertGreater(sample["Battery Voltage"], 0)
            self.assertGreater(sample["pressure_bar"], 0)

    def test_disabled_mode_preserves_the_original_payload_fields(self):
        sample = Telemetry({}).sample(50)
        self.assertIn("temperature", sample)
        self.assertNotIn("anomaly_active", sample)


if __name__ == "__main__":
    unittest.main()
