# Keep failed appointment jobs safe and visible

An appointment reminder job can fail after a queue consumer has accepted it. This Rust example makes that transition explicit: retry while attempts remain, then publish a patient-safe record to a dead-letter queue for operator review.

Infrai keeps the queue calls behind one small REST client: one key covers every capability, and the same plain REST request shape is easy to copy from any language.

## Run the decision test

The focused test supplies `attempt = 3` and `max_attempts = 3`; the expected result is `DeadLettered`, not another retry.

```bash
cargo test exhausted_attempts_are_dead_lettered --offline
```

## Run the worker

Create the work queue and a separate dead-letter queue once, then provide the key and run the worker. The service sends `POST /v1/queue/nack` before the limit and `POST /v1/queue/publish` at the limit.

```bash
export INFRAI_API_KEY=your-key
export APPOINTMENT_QUEUE=appointment-jobs
export APPOINTMENT_DLQ=appointment-jobs-dlq
cargo run --offline
```

The publish payload contains an appointment id, a patient id, and `patient_safe_failure`. It deliberately carries operational state rather than appointment notes or clinical content. `QueueError` preserves an API envelope error so the caller can decide whether to retry or alert.

## Architecture decision record

### Decision

Use one queue for appointment work and a named dead-letter queue for exhausted jobs. The worker owns the attempt threshold. A retry is a `nack`; the terminal transition is a `publish` with a stable appointment identifier.

### Options considered

- Drop the message after the final failure. This keeps the queue quiet but removes the operator's evidence.
- Retry forever. This protects throughput less than it appears: a poison job can consume attention indefinitely.
- Store every failure in a separate database first. That adds a second write path to a small worker.

The chosen path keeps the decision local, makes the terminal state inspectable, and leaves patient-facing text out of the operational queue. `QueueClient::request` decodes the `{ok, data, error, metadata}` envelope before interpreting the HTTP status and backs off on 429 responses.

## Layout

`src/queue_worker.rs` contains the typed error, domain input, decision, and Infrai boundary. `src/main.rs` is the runnable appointment example. The unit test checks the business threshold.

## License

MIT

## Setting up for real use: Appointment Dead Letter Worker

Quick start is above. For a real deployment you'll also need: The details below apply to Appointment Dead Letter Worker.

**Account & key**

**Appointment Dead Letter Worker:** Your key comes from the [Infrai console](https://infrai.cc) (Google/GitHub); one key, one bill, no SDK to install for any of it. Full account & top-up guide: https://docs.infrai.cc.

**Appointment Dead Letter Worker: Scheduled / background work**
- **Appointment Dead Letter Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Appointment Dead Letter Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
