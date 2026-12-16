"""Repeatable, explicitly simulated machine telemetry for the local DDB demo."""

import json
import math
import random
import signal
import threading
import time


class Telemetry:
    """Generate bounded baseline signals with a repeating fault cycle."""

    def __init__(self, config):
        self.telemetry = config.get("telemetry", {})
        self.anomalies = config.get("anomalies", {})
        self.random = random.Random(config.get("random_seed", 42))
        durations = self.anomalies.get("durations", {})
        self.phases = [(name, float(durations.get(name, duration))) for name, duration in (
            ("normal", 20), ("overheating", 25), ("pressure_drop", 15), ("recovery", 20), ("normal_tail", 10)
        )]
        if any(not math.isfinite(duration) or duration <= 0 for _, duration in self.phases):
            raise ValueError("All anomaly phase durations must be positive and finite")
        self.cycle_seconds = sum(duration for _, duration in self.phases)

    def sample(self, elapsed):
        initial = self.telemetry.get("initial_values", {})
        fluctuations = self.telemetry.get("fluctuations", {})
        offset = max(0, elapsed) % self.cycle_seconds
        phase, progress, code = "normal", 0, 0
        if self.anomalies.get("enabled", False):
            position = offset
            for index, (name, duration) in enumerate(self.phases):
                if position < duration:
                    phase, progress, code = name, position / duration, index
                    break
                position -= duration
        # Bounded baselines recover every cycle, including on long demo runs.
        temperature = initial.get("temperature", 24.5) + 0.35 * math.sin(elapsed / 8)
        temperature += self.random.uniform(fluctuations.get("temp_min", -0.15), fluctuations.get("temp_max", 0.15))
        humidity = initial.get("humidity", 65) + 1.2 * math.sin(elapsed / 13) + self.random.uniform(-0.2, 0.2)
        vibration = 0.6 + self.random.uniform(-0.08, 0.08)
        current = 2.1 + self.random.uniform(-0.08, 0.08)
        pressure = 6 + self.random.uniform(-0.08, 0.08)
        rssi = self.random.randint(fluctuations.get("rssi_min", -82), fluctuations.get("rssi_max", -74))
        amplitude = 0
        if phase == "overheating":
            amplitude = 0.35 + 0.65 * progress
        elif phase == "pressure_drop":
            amplitude = 1
            pressure -= 3.7
            rssi = -96
        elif phase == "recovery":
            amplitude = 1 - progress
            pressure -= 3.7 * (1 - progress)
        temperature += self.anomalies.get("temperature_rise_c", 18) * amplitude
        vibration += self.anomalies.get("vibration_rise_mm_s", 4) * amplitude
        current += self.anomalies.get("current_rise_a", 2.8) * amplitude
        active = int(temperature > 32 or vibration > 2.5 or pressure < 4)
        payload = {
            "Location": self.telemetry.get("location", "Simulated demo rig"),
            self.telemetry.get("temperature_key", "temperature"): round(temperature, 5),
            "humidity": round(humidity, 5),
            "Battery Voltage": round(initial.get("battery", 12.2) - 0.08 * (0.5 + 0.5 * math.sin(elapsed / 60)), 5),
            "AV WiFi RSSI (dBm)": rssi,
            "AV WiFi Signal (%)": max(0, min(100, int((rssi + 100) * 0.8))),
        }
        if self.anomalies.get("enabled", False):
            payload.update(
                vibration_mm_s=round(vibration, 5), motor_current_a=round(current, 5),
                pressure_bar=round(pressure, 5), anomaly_active=active,
                scenario_code=code, scenario_phase=phase, cycle_second=round(offset, 2),
                cycle_id=int(max(0, elapsed) // self.cycle_seconds),
            )
        return payload


def main():
    import paho.mqtt.client as mqtt
    import yaml

    with open("config.yaml") as stream:
        config = yaml.safe_load(stream)
    settings = config.get("mqtt", {})
    rate = float(settings.get("publish_rate", 1))
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("publish_rate must be a positive finite frequency")
    stopped, connected = threading.Event(), threading.Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stopped.set())
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=settings.get("client_id", "mock-esp32"))

    def on_connect(_client, _userdata, _flags, reason_code, _properties):
        if reason_code == 0:
            connected.set()

    client.on_connect = on_connect
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(settings.get("broker", "mqtt-broker"), int(settings.get("port", 1883)))
    client.loop_start()
    generator, started, last_phase = Telemetry(config), time.monotonic(), None
    try:
        while not stopped.is_set():
            if not connected.wait(timeout=1):
                continue
            payload = generator.sample(time.monotonic() - started)
            phase = payload.get("scenario_phase")
            if phase != last_phase:
                print("Simulated phase:", phase, flush=True)
                last_phase = phase
            client.publish(settings.get("topic", "admin/feeds/avroom/telemetry"), json.dumps(payload), qos=int(settings.get("qos", 0)))
            print(json.dumps(payload), flush=True)
            stopped.wait(1 / rate)
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
