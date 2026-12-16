# Local anomaly + RAG demonstration

From the repository root, with Docker running and the existing private AI/model
configuration available:

```sh
python3 docker/utilities/mock-publisher/start_demo.py \
  --ai-env docker/.data/ai-e2e/ai.env --build
```

The script starts the required local services, provisions a read-only Timescale
account for Grafana, and creates MQTT adapters through the Data Adapter App API.
It keeps one historian and one KV adapter streaming. It also captures at least one
90-second cycle into separate historian/KV trials, stops those two capture
adapters cleanly, and waits for their RAG indexes. Allow roughly two to three
minutes after the images build. Omit `--build` when the current images are ready.

The saved state and exact dashboard URLs are in
`docker/.data/anomaly-demo/state.json` (Git-ignored). The live adapter connections
remain running after the script exits. Rerunning reuses streaming demo adapters
and records a new completed example. After an adapter-backend restart, rerun the
script to start new trials; the backend intentionally restores remembered
connections in a stopped state.

## Open the demonstration

- Grafana: <http://localhost:3005/d/mfi-anomaly-demo> (`admin` / `admin` with the
  repository defaults). Choose **Live stream** for ongoing trends. The script
  prints a second URL selecting the completed capture and its exact time range.
- AI assistant: <http://localhost:8000/mfi-ddb/ai/ui>. Use your existing DDB AI
  user token from the private token file, not the model-provider API key.
- Adapter App: <http://localhost:3001>. Look for `mock_anomaly_...` connections.

The simulator publishes at 1 Hz on `admin/feeds/avroom/telemetry`. Adapters stream
the transformed data to `mfi-v1.0-historian/CMU/AI_Demo/...` and
`mfi-v1.0-kv/CMU/AI_Demo/...`. Live and completed-capture components are
`mock_demo_live` and `mock_demo_snapshot` respectively.

## What the audience sees

| Cycle time | Scripted scenario |
|---|---|
| 0–20 seconds | Normal baseline: approximately 24.5 °C, 0.6 mm/s vibration, 6 bar |
| 20–45 seconds | Temperature, vibration and motor current rise together |
| 45–60 seconds | High temperature/vibration continue; pressure falls to about 2.3 bar and Wi-Fi RSSI drops to −96 dBm |
| 60–80 seconds | Signals return gradually to baseline |
| 80–90 seconds | Normal readings; the cycle then repeats |

The numeric `anomaly_active` marker is **scripted threshold ground truth**:
temperature above 32 °C, vibration above 2.5 mm/s, or pressure below 4 bar.
`scenario_phase` identifies the injected phase. These are simulated faults and
thresholds, not a trained anomaly detector or a predictive-maintenance model.
Baselines are bounded so a long-running demo does not drift permanently into a
fault state. Set `anomalies.enabled: false` in `config.yaml` to disable injections.

## Compare the assistant with Grafana

Use the completed-capture URL printed by the script so Grafana and the assistant
refer to the same closed trial/time window. The dashboard's verification table
lists sample counts, minima, means, maxima, and timestamps of extrema directly
from Timescale SQL. Its datasource account cannot write measurements.

Replace `TRIAL_NAME` with the printed `demo_trial` value:

> Use indexed evidence for TRIAL_NAME. Report the maximum temperature_c and when
> it occurred, peak vibration_mm_s, and minimum pressure_bar. Cite your evidence.

> Read temperature_c, vibration_mm_s and pressure_bar directly for TRIAL_NAME.
> Give sample counts, minima, means, maxima and the timestamps of extrema.

For ongoing data:

> Discover the latest mock_anomaly_historian_live trial. Read temperature_c,
> vibration_mm_s and pressure_bar and explain the observed ranges with sources.

AI scalar summaries include `minimum_at` and `maximum_at`, covering the entire
fetched window even when only a limited raw-sample preview is returned. Timescale
pagination includes every signal tied at the page-boundary timestamp, preventing
missing readings when a multi-signal trial exceeds one page.

Grafana reads Timescale directly, while the assistant uses RWS/MCP or indexed RAG
evidence. The shared source and exact capture window make comparisons repeatable.
The model-provider configuration stays in the private AI environment file;
Ollama is unnecessary when that configuration uses OpenRouter.

## Checks

```sh
python3 -m unittest discover -s docker/utilities/mock-publisher -p 'test_*.py'
```

`mfi_ddb_database_nodes/timescaledb/tests/test_pagination_integration.py` also
provides a real PostgreSQL regression test using an isolated temporary table;
set `DDB_TIMESCALE_TEST_DSN` to run it.
