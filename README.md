# Order Service

The shipping inbox consumer listens to `student_system-shipment.events` and
expects JSON events shaped as
`{"event_type": "order.shipped", "order_id": "<uuid>"}` or
`{"event_type": "order.cancelled", "order_id": "<uuid>"}`.

Apply database changes with `alembic upgrade head`. The inbox table deduplicates
Kafka deliveries by (`topic`, `partition`, `offset`). Kafka offsets are committed
after durable inbox insertion. Updating an order and marking its inbox row
`PROCESSED` share one transaction. Invalid or unprocessable events are marked
`FAILED` with a `processing_error`; transient persistence errors leave them
`PENDING` for retry.

Malformed Kafka JSON is not committed; the consumer retries the same offset
with backoff to avoid losing the message. Investigate the error log before
manually advancing the consumer group. To retry a failed inbox row after fixing
its cause, set its status back to `PENDING` and clear `processing_error`.