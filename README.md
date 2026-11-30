# Distributed Task Queue

A Java 17 and Spring Boot project that shows how independent workers share a background job queue. The API accepts JSON jobs, Redis stores the schedule and job state, and workers claim jobs over HTTP. Docker Compose starts the API and Redis. A terminal can act as a worker for the demo.

## How a job moves through the queue

```text
Producer -> POST /tasks -> QUEUED -> claim -> PROCESSING -> complete -> COMPLETED
                              ^                   |
                              |                   +-- fail or expire -> DEAD_LETTER when attempts run out
                              +--- delayed retry -+

Operator -> replay -> DEAD_LETTER job moves back to QUEUED
```

- **Enqueue.** Redis stores the task record in a hash and the job ID in a sorted set for its priority. An optional `Idempotency-Key` lets a producer retry after a lost response without creating a second job. The same key and equivalent request return the original ID and current state with `201`. A different request with the same key returns `409`. JSON object key order is ignored, array order is preserved, and an omitted `availableAt` stays equivalent across retries. The key expires after 24 hours by default.
- **Claim.** Redis chooses the highest-priority job that is due. Within a priority, the earlier availability time wins at millisecond precision, then insertion order. A future job stays hidden, even at the highest priority. Continuous high-priority traffic can delay low-priority jobs. Claims remove the ready entry, increment attempts, and record a lease in the same Lua script. At most one active claim is recorded for a task.
- **Process and acknowledge.** The claim returns a unique `claimToken` and a `leaseExpiresAt` timestamp. A worker can extend its lease with `/renew`, up to the configured maximum age from the start of that claim. Complete, fail, and renew require the current token. At the exact expiry timestamp, the token is no longer valid. Wrong, expired, and stale tokens return `409`, missing tokens return `400`, and unknown tasks return `404`. The token appears only in the claim response.
- **Recover or retry.** The API periodically checks a bounded batch of expired leases. Redis rechecks the lease before moving the job, so multiple API instances can run recovery safely. Reported failures and expired leases use the same exponential backoff. The default starts at 2 seconds, doubles per attempt, caps at 5 minutes, and subtracts up to 20% random jitter. After three attempts by default, the job goes to the dead-letter queue. A lost claim response is recovered by lease expiry as well.
- **Inspect or replay.** List dead letters oldest first with `GET /queue/dead-letter?limit=20`, passing back `nextCursor` for the next page. `POST /queue/dead-letter/{id}/replay` atomically makes a dead-letter task available, keeps the ID and payload, and resets its attempt count. Up to 20 recent dead-letter events stay attached to the job for diagnosis. Use these operator endpoints only in a trusted environment.

## Run and demonstrate

```bash
docker compose up --build
```

Submit a job and claim it. Use the ID and token from the claim response for the next request.

```bash
curl -sS http://localhost:8080/tasks \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: digest-123' \
  -d '{"type":"email.digest","payload":{"accountId":"123"},"priority":8}'

curl -sS http://localhost:8080/tasks/claim \
  -H 'Content-Type: application/json' -d '{"workerId":"worker-a"}'

curl -sS http://localhost:8080/tasks/{id}/complete \
  -H 'Content-Type: application/json' -d '{"claimToken":"{token}"}'

curl -sS http://localhost:8080/tasks/{id}
```

For the crash demo, submit a fresh job and claim it as `worker-a`. Leave it unacknowledged. After the 30-second default lease expires and the recovery delay elapses, claim as `worker-b`. The task ID stays the same, `attempts` increases, and the token changes. Completing with worker A's token returns `409`. Completing with worker B's token succeeds. Start with `TASK_QUEUE_LEASE_DURATION=5s docker compose up --build` to shorten the demo. The `/renew` endpoint takes the same JSON body as `/complete`, and `/fail` also takes a `reason`.

`GET /queue/stats` shows queued (including delayed), processing, and dead-letter counts. `GET /actuator/health` and `GET /actuator/prometheus` expose health and operational metrics, including recovered attempts.

## Tests

- `mvn test` runs unit tests.
- `mvn verify` also runs the integration suite against a Redis Testcontainer. Start Docker before running it. GitHub Actions runs the same command.
- When Docker is unavailable, `DTQ_TEST_REDIS_PORT=16389 mvn verify` connects to a **disposable** Redis instance on loopback. The suite clears database 15 on that instance between tests.

The suite exercises retries, delayed priority, duplicate submissions, stale tokens, replay races, and 10 concurrent workers processing 1,000 jobs. The test clock controls the exact lease boundary without sleeping. The running API uses Redis server time.

## Delivery guarantees and upgrade

The project targets at-least-once processing attempts under normal Redis operation, within the configured retry budget. A worker can perform an external action and then crash before acknowledging it. Make the handler safe to repeat, for example by passing the task ID as an idempotency key to the external service. Producer-side `Idempotency-Key` only deduplicates submissions.

The Redis scripts run on one primary. They validate key types and transition conditions before changing task indexes. Redis does not roll back writes made before a script runtime error. Durability also depends on Redis persistence and failover configuration. Compose enables append-only persistence with a named volume and binds published ports to loopback. Authentication, retention for task records, and multi-primary operation are outside the demo's scope.

To upgrade from the original layout, stop old API instances and back up Redis first. On startup, the new API imports the old task records into versioned keys, rebuilds queue indexes, and leaves the old keys intact. Old `PROCESSING` claims had no tokens, so the new recovery loop treats them as expired. Earlier queued tasks keep their IDs, schedule, and priority. Do not run both versions against the same queue during the upgrade. Update workers to send `claimToken` before resuming work.
