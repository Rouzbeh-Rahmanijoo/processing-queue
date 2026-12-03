# ProcessingQueue

In-memory work queue for Java 11+ with claim/ack, leases and failover. No runtime dependencies.
It is not a `java.util.concurrent.BlockingQueue` implementation.

## Lifecycle

    WAITING -> MAIN_PROCESSING -> (complete) removed
                     | release or lease expiry
                     v
                 RELEASED <-> FAILOVER_PROCESSING -> (complete) removed
                                     | attempts exhausted
                                     v
                                   FAILED -> retryFailed / removeFailed

## Usage

```java
ProcessingQueue<String> queue = new ProcessingQueue<>(3, Duration.ofMinutes(2));
queue.add("study-42");

// main worker; run claimReleased() in a loop on another thread for failover
ProcessingQueue.Claim<String> claim = queue.claim();
boolean ok = false;
try {
    process(claim.getItem());
    ok = true;
} finally {
    if (ok) queue.complete(claim);
    else queue.release(claim);
}
```

## Semantics

- **At-least-once.** An expired lease does not stop the original worker. Make processing idempotent.
- `complete`, `release` and `renew` throw `IllegalStateException` for an expired claim.
  In the example above, handle that case if work can outlast the lease.
- Call `renew(claim)` periodically for long jobs.
- Released items are retried in the order they were released, with no backoff.
- Expiry is applied lazily, when the queue is next used or by a waiting failover worker.
- Do not mutate an item's `equals`/`hashCode` fields while it is queued.

## Do not use it when

You need persistence across restarts, coordination between processes, or backpressure
(the queue is unbounded).

## Build

    mvn test
# processing-queue
