# Scripts played by hand against the product

They start the real executable and look at it from the outside. No job plays
them, and the conformance register refuses them as evidence.

| File | What it does |
| - | - |
| `l17_acceptance.sh`, `l17/` | Ordinary Mosquitto configurations, played with the clients of Mosquitto ([migration guide](../../docs/migration-from-mosquitto.md)) |
| `l17_acl.py` | The access rules, against Mosquitto (record 0081) |
| `session_bounds_parity.py` | The bounds of a session, against Mosquitto |
| `external_pubsub.py`, `external_sessions.py` | The examples of the [product guide](../../docs/product-tcp.md), with the clients mqttium and Paho (`requirements.txt`) |
