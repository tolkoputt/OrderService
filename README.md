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

Kafka lifecycle logs go to stdout. They include producer/consumer startup and
shutdown, consumer subscriptions, received record coordinates and payload size,
successful offset commits, and producer broker acknowledgments. Message payloads
and credentials are not logged.

Order status notifications are written to `order_notifications` in the same
database transaction as the order change, then delivered by a background
worker. The worker sends `POST /api/notifications` with `X-API-Key` and the
stable key `order:<order-id>:<status>`; failed attempts remain pending and are
retried without blocking order processing. Notifications uses the existing
`EXTERNAL_API_URL` and `EXTERNAL_API_KEY` settings. Apply the notification
outbox migration with `alembic upgrade head`.