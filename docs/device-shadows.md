# Device shadows

Enable `GROVEMQ_SHADOWS=1` on the node serving the device. Set
`GROVEMQ_DATA_DIR` for restart persistence. This reserves `$grove/shadow/`
for shadow traffic. A device ID is the MQTT client ID (1–128 ASCII letters,
digits, dots, underscores, colons or hyphens). Use one writer node per device.

1. Subscribe to the exact topic `$grove/shadow/pump-3/delta` as client
   `pump-3`. QoS is at most 1.
2. Send `PATCH /api/v5/shadows/pump-3/desired` on the dashboard with
   `{"version":0,"state":{"power":true,"speed":3}}`. Use version zero for a
   new device and the latest version thereafter. A stale write returns 409
   with the current state.
3. The device receives `{"version":1,"delta":{"power":true,"speed":3},"converged":false}`.
   Apply it and publish `{"version":1,"state":{"power":true,"speed":3}}`
   without retain to `$grove/shadow/pump-3/reported`. The response on delta
   has an empty delta and converged true. A device may omit version for
   unsolicited telemetry. Check the error field for rejected reports.
4. `GET /api/v5/shadows/pump-3` shows desired, reported, version, online
   state and remaining differences. Append `/history` for up to 16 snapshots.

Object patches merge recursively, null removes keys, arrays replace.
The complete snapshot must fit 64 KiB. Extra telemetry never becomes a
command. Offline changes collapse into one current state on subscribe or
persistent session resume. Ignore older versions, including delayed QoS
retries. A reported state confirms convergence, not physical execution
beyond what the device reports.
