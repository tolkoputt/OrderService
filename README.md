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

Order creation idempotency is enforced by a unique, non-null database constraint
on `orders.idemp_key`; the migration backfills legacy null and duplicate values.
Outbox workers lock pending events with `FOR UPDATE SKIP LOCKED`, publish and
mark them sent while holding those locks, so concurrent worker processes don't
publish the same pending row simultaneously.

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
worker process. It sends `POST /api/notifications` with `X-API-Key` and the
stable key `order:<order-id>:<status>`; failed attempts remain pending and are
retried without blocking order processing. Notifications uses the existing
`EXTERNAL_API_URL` and `EXTERNAL_API_KEY` settings. Apply the notification
outbox migration with `alembic upgrade head`.

The order event topic is configured by `ORDER_EVENTS_TOPIC` and defaults to
`student_system-order.events`.

The default container command runs migrations once, then starts the API and all
three background processes as supervised OS processes:

```sh
uv run --no-sync python bin/all_processes.py
```

The consumer process runs Kafka ingestion and inbox processing together. If
workers are later split into separate workloads, use their individual scripts:
`bin/outbox_worker.py`, `bin/consumer.py`, and `bin/notification_worker.py`.
The supervisor stops the whole container if any child process exits unexpectedly
and forwards termination to all children.