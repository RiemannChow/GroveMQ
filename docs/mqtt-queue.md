# MQTT work queues

Set `GROVEMQ_QUEUE=1` and a persistent `GROVEMQ_DATA_DIR`. The namespace
`$grove/queue/` is reserved on this broker. Names use letters, digits,
underscores or hyphens. Every participant first subscribes to the exact
`$grove/queue/orders/reply/{its-client-id}`, preferably with QoS 1.

Publish non-retained JSON with QoS 1 to `$grove/queue/orders/{action}`.

| Action | Example |
| --- | --- |
| publish | `{"id":"order_43","data":{"sku":"ABC"},"priority":8,"maxAttempts":4,"retryMs":2000}` |
| claim | `{}` |
| heartbeat | `{"id":"order_43","epoch":1}` |
| ack | `{"id":"order_43","epoch":1,"data":{"packed":true}}` |
| nack | `{"id":"order_43","epoch":1,"reason":"inventory busy"}` |
| release | `{"id":"order_43","epoch":1}` |

All claimants of a queue compete for work. A reply includes action and job,
or an error. Null job on claim means empty. IDs are unique across this
broker’s job namespace. Repeat the same publish ID and input on a lost ACK.
Serialize claim requests. Each claim can reserve another job. Use the actual
epoch from the reply and renew before the 30 second deadline. MQTT PUBACK
only confirms receipt. The worker records completion via ack. Keep side
effects idempotent. A lost reply can leave a job leased until timeout.
For scheduling, backoff and administrative redrive see [jobs](checkpoint-jobs.md).
