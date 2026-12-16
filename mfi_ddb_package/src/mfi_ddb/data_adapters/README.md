# Data Adapters

```mermaid
flowchart LR;
    A[Data Source] --> B[Data Adapter];
    D[Streamer] --> M[MQTT Client];
    B --> D;
    C[Topic Family] --> D;
    M-->X[MQTT Broker];

    classDef highlight fill:#094d57
    class B highlight
```

Data Adapters are the objects that represent the data that needs to be streamed. These objects are responsible for converting the data to mfi_ddb ingestible structure.

[\[More Info\]](../../../README.md#concept)

## Available Data Adapters

* [Aconity](aconity.py)
* [WebSocket](websocket.py)

* [ROS](src/mfi_ddb/data_adapters/mtconnect.py)
* [ROS Files](src/mfi_ddb/data_adapters/ros_files.py)
* [Local Files](src/mfi_ddb/data_adapters/local_files.py)
* [MQTT](src/mfi_ddb/data_adapters/mqtt.py)
* [MTConnect](src/mfi_ddb/data_adapters/mtconnect.py)
* [gRPC](src/mfi_ddb/data_adapters/grpc.py)
* [key_value](src/mfi_ddb/data_adapters/key_value.py)
* [ModbusTCP](src/mfi_ddb/data_adapters/modbus_tcp.py)
* [OPC UA](src/mfi_ddb/data_adapters/opcua.py) - see [OPC UA auto-discovery](#opc-ua-auto-discovery)

## Aconity and WebSocket adapters

* **Aconity** uses the official AconitySTUDIO Python client for authenticated REST/WebSocket
  access. Install the vendor's compatible client into the same environment as `mfi_ddb`:
  `uv pip install /path/to/AconitySTUDIOpy-<version>-py2.py3-none-any.whl`.
  Obtain the wheel from [Aconity's client downloads](https://bitbucket.org/ac3d_studio/aconitystudio_python-client/downloads/)
  or the lab administrator. The vendor wheel is not bundled with this package.
* **WebSocket** uses the included `websocket-client` dependency for servers that accept
  `{"action": "subscribe", "topic": "State"}` subscription messages and send JSON objects
  containing a `topic` field. This is a specific message protocol; arbitrary WebSocket
  servers may require changes to their subscription format. It does not perform the
  Aconity client's REST login; use **Aconity** for the native machine connection.

Start with [`aconity.yaml`](../../../examples/configs/data_adapters/aconity.yaml) or
[`websocket.yaml`](../../../examples/configs/data_adapters/websocket.yaml). Replace example
addresses and credentials with the machine's actual settings. Use the adapter names
`Aconity` and `WebSocket` in the Adapter App. Both recommend the `historian` topic family.
Do not commit real passwords in configuration files.

For Aconity, preserve topic capitalization: `State` and `Positioning` use `type: data`;
`task` uses `type: event`. `task` contains reports of machine tasks, not a command to
start a job. Subscribing only reads the reported information. Actual available signals
and events depend on the machine and AconitySTUDIO version.

Both adapters register components before connecting, flatten nested objects into keys
such as `data/data_0/value`, and notify streamers when frames arrive. Numeric and boolean
strings become values; type labels such as `int` remain text. `queue_size` (default 10,
positive integer) bounds each component's pending frames and drops the oldest on overflow.
`get_data()` takes one pending frame per component. The WebSocket adapter supports a
trailing `/#` topic match locally, provided the server supports the subscription too.

If connection fails, check the URL, network access, credentials and timeout. The Aconity
adapter requires successful authentication and topic subscriptions before startup returns.
Neither adapter implements automatic reconnection; recreate it after a dropped connection.
Test against the lab machine before relying on a particular topic or client version.

## OPC UA auto-discovery

The OPC UA adapter only needs the server endpoint. With `nodes` left empty it browses the
address space from the Objects folder and subscribes to every variable it finds:

```yaml
trial_id: trial_001
opcua:
  endpoint: opc.tcp://192.168.1.10:4840
```

* Each object directly under the browse root becomes a component (`discovery.component_depth`
  sets how many levels form the `component_id`); variables below it are keyed by browse path,
  e.g. `Motor/RPM`.
* Properties (`HasProperty`, e.g. serial number, model) go into the component attributes
  instead of the streamed data.
* The OPC UA standard namespace (`ns=0`, e.g. the `Server` object) is skipped. Use
  `discovery.root`, `namespaces`, `include`/`exclude` regexes, `max_depth` and `max_nodes`
  to narrow it down on large servers.
* To review or curate what gets streamed, generate an explicit `nodes` list first:

  ```bash
  python -m mfi_ddb.scripts.opcua_discover --endpoint opc.tcp://192.168.1.10:4840 -o opcua.yaml
  ```

Example configs: [`opcua.yaml`](../../../examples/configs/data_adapters/opcua.yaml),
[`opcua_explicit_nodes.yaml`](../../../examples/configs/data_adapters/opcua_explicit_nodes.yaml),
[`opcua_help.yaml`](../../../examples/configs/data_adapters/opcua_help.yaml).

## New Data Adapter Checklist

When writing a new data adapter, please make sure to follow the checklist below:

- [ ] Inherit from `mfi_ddb.data_adapters.base.BaseDataAdapter`

- [ ] Implement the required method: `get_data()`. This populates `self._data` with the latest data from the data source.
  - [ ] Implement `update_data()` method if first fetch and subsequent fetches require different logic.

- [ ] Update `SCHEMA` class to include the new data adapter and its configuration parameters.

- [ ] Update `NAME`, `CONFIG_HELP`, `CONFIG_EXAMPLE`, `RECOMMENDED_TOPIC_FAMILY`, `SELF_UPDATE` class variables.

- [ ] Include `adapter_name` and `trial_id` keys in the config.

- [ ] Constructor checklist:
    - [ ] Use only one dict parameter `config` to initialize the data adapter.
    - [ ] Call `super().__init__(config)` to initialize the base class.
    - [ ] Populate `self.component_ids` with the component ids that this data adapter will be streaming data for.
    - [ ] Initialize `self.attributes` with metadata about the data being streamed.
    - [ ] Initialize `self._data` with component ids as keys.

- [ ] Write unit tests for the new data adapter and add them to [`tests/data_adapters`](../tests/data_adapters)
