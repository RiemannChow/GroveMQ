# MQTT delivery and recovery

## Online backpressure

QoS 1 and 2 deliveries use a FIFO per session. The default in-flight window
is 100 packets. A full window or mailbox leaves pending messages in the
same bounded queue used for offline replay (10,000 by default). PUBACK,
PUBCOMP and mailbox progress resume delivery. PUBREC alone does not free
a slot. QoS 0 remains best effort.

Online overflow rejects the newest delivery and reports a drop. The MQTT
publish path closes the publishing connection without a success acknowledgement
on a failed reliable delivery. Fan-out is not transactional. Other subscribers
may already have received a copy, so applications should handle redelivery.
Clean sessions discard their backlog on disconnect. Persistent sessions retain
it until delivery or expiry. Offline overflow retains the existing drop-oldest policy.
