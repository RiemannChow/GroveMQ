# Durable history and isolated rule comparison

Set `GROVEMQ_DATA_DIR` and a literal `GROVEMQ_HISTORY_PREFIX=plant/`.
The node stores up to 4,096 matching ingress publications with payload and
MQTT properties in history.db. It rejects encoded entries larger than
128 KiB. A row records an attempted ingress, not proof of subscriber delivery.
Do not enable capture on topics whose bodies should not be retained.

POST `/api/v5/history/query` with a JSON body such as

```json
{"topic":"plant/a","after":0,"limit":100,"compare":["payload.temp > 40","payload.temp > 45"]}
```

Optional filters are client, id, from (inclusive) and until (exclusive), in
RFC3339. Use the last sequence as after. The response contains metadata and
predicate results, never payloads. The comparison runs no actions.
To deliberately send one archived message to a currently subscribed ordinary
client use `POST /api/v5/history/2/replay?client=reader`. This bypasses rules,
connectors and retained writes. Enable tracing separately for the replay ID.
