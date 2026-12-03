package io.github.processingqueue;

import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Thread-safe in-memory work queue with claim/complete/release, leases and a failover path.
 *
 * <p>Delivery is at-least-once: when a lease expires the item is handed to a failover worker
 * even if the original worker is still running, so processing should be idempotent.
 *
 * <p>Items are map keys: their {@code equals}/{@code hashCode} must not change while queued.
 * The queue is unbounded and nothing survives a restart.
 */
public class ProcessingQueue<T> {

    public enum Status { WAITING, MAIN_PROCESSING, RELEASED, FAILOVER_PROCESSING, FAILED }

    public enum WorkerType { MAIN, FAILOVER }

    private static final Duration DEFAULT_LEASE = Duration.ofMinutes(5);

    private static final class QueueEntry {
        private Status status = Status.WAITING;
        private int failoverAttempts;
        private Object claimToken;
        private long deadline;
    }

    public static final class Claim<T> {
        private final T item;
        private final WorkerType workerType;
        private final Object token;

        private Claim(T item, WorkerType workerType, Object token) {
            this.item = item;
            this.workerType = workerType;
            this.token = token;
        }

        public T getItem() { return item; }

        public WorkerType getWorkerType() { return workerType; }
    }

    public static final class ItemSnapshot {
        private final Status status;
        private final int failoverAttempts;

        private ItemSnapshot(Status status, int failoverAttempts) {
            this.status = status;
            this.failoverAttempts = failoverAttempts;
        }

        public Status getStatus() { return status; }

        public int getFailoverAttempts() { return failoverAttempts; }
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition mainChanged = lock.newCondition();
    private final Condition failoverChanged = lock.newCondition();

    private final Map<T, QueueEntry> items = new LinkedHashMap<>();
    private final LinkedHashSet<T> waiting = new LinkedHashSet<>();
    private final LinkedHashSet<T> released = new LinkedHashSet<>();
    // The lease duration is constant, so insertion order is also expiry order.
    private final LinkedHashSet<T> leased = new LinkedHashSet<>();

    private final int maxFailoverAttempts;
    private final long leaseNanos;
    private final LongSupplier clock;

    public ProcessingQueue() {
        this(1, DEFAULT_LEASE);
    }

    public ProcessingQueue(int maxFailoverAttempts) {
        this(maxFailoverAttempts, DEFAULT_LEASE);
    }

    public ProcessingQueue(int maxFailoverAttempts, Duration leaseTimeout) {
        this(maxFailoverAttempts, leaseTimeout, System::nanoTime);
    }

    ProcessingQueue(int maxFailoverAttempts, Duration leaseTimeout, LongSupplier clock) {
        if (maxFailoverAttempts < 1) {
            throw new IllegalArgumentException("maxFailoverAttempts must be >= 1");
        }
        if (leaseTimeout.isZero() || leaseTimeout.isNegative()) {
            throw new IllegalArgumentException("leaseTimeout must be positive");
        }
        this.maxFailoverAttempts = maxFailoverAttempts;
        this.leaseNanos = leaseTimeout.toNanos();
        this.clock = Objects.requireNonNull(clock);
    }

    /** Adds an item. Returns false if an equal item is already tracked, in any status. */
    public boolean add(T item) {
        Objects.requireNonNull(item, "item cannot be null");
        lock.lock();
        try {
            if (items.containsKey(item)) {
                return false;
            }
            items.put(item, new QueueEntry());
            waiting.add(item);
            mainChanged.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Blocks until a new item can be claimed by a main worker. */
    public Claim<T> claim() throws InterruptedException {
        return awaitClaim(WorkerType.MAIN, null);
    }

    public Optional<Claim<T>> claim(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout cannot be null");
        return Optional.ofNullable(awaitClaim(WorkerType.MAIN, timeout));
    }

    /** Blocks until a released or expired item can be claimed by a failover worker. */
    public Claim<T> claimReleased() throws InterruptedException {
        return awaitClaim(WorkerType.FAILOVER, null);
    }

    public Optional<Claim<T>> claimReleased(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout cannot be null");
        return Optional.ofNullable(awaitClaim(WorkerType.FAILOVER, timeout));
    }

    private Claim<T> awaitClaim(WorkerType type, Duration timeout) throws InterruptedException {
        boolean main = type == WorkerType.MAIN;
        LinkedHashSet<T> source = main ? waiting : released;
        Condition condition = main ? mainChanged : failoverChanged;

        lock.lockInterruptibly();
        try {
            long remaining = timeout == null ? Long.MAX_VALUE : timeout.toNanos();
            while (true) {
                expireLeases();
                Iterator<T> iterator = source.iterator();
                if (iterator.hasNext()) {
                    T item = iterator.next();
                    iterator.remove();
                    return startLease(item, type);
                }
                if (timeout != null && remaining <= 0) {
                    return null;
                }
                long wait = remaining;
                // Only failover workers gain work from an expiring lease.
                if (!main && !leased.isEmpty()) {
                    QueueEntry oldest = items.get(leased.iterator().next());
                    wait = Math.min(wait, oldest.deadline - clock.getAsLong());
                }
                long left = condition.awaitNanos(wait);
                if (timeout != null) {
                    remaining -= wait - left;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private Claim<T> startLease(T item, WorkerType type) {
        QueueEntry entry = items.get(item);
        if (type == WorkerType.MAIN) {
            entry.status = Status.MAIN_PROCESSING;
        } else {
            entry.status = Status.FAILOVER_PROCESSING;
            entry.failoverAttempts++;
        }
        entry.claimToken = new Object();
        entry.deadline = clock.getAsLong() + leaseNanos;
        leased.add(item);
        // Sleeping failover workers must recompute when to wake up.
        failoverChanged.signalAll();
        return new Claim<>(item, type, entry.claimToken);
    }

    /** Reports unsuccessful processing. */
    public void release(Claim<T> claim) {
        Objects.requireNonNull(claim, "claim cannot be null");
        lock.lock();
        try {
            expireLeases();
            QueueEntry entry = validateClaim(claim);
            leased.remove(claim.item);
            endFailedLease(claim.item, entry);
        } finally {
            lock.unlock();
        }
    }

    /** Reports successful processing and removes the item. */
    public void complete(Claim<T> claim) {
        Objects.requireNonNull(claim, "claim cannot be null");
        lock.lock();
        try {
            expireLeases();
            validateClaim(claim);
            leased.remove(claim.item);
            items.remove(claim.item);
        } finally {
            lock.unlock();
        }
    }

    /** Restarts the lease of a long-running claim. */
    public void renew(Claim<T> claim) {
        Objects.requireNonNull(claim, "claim cannot be null");
        lock.lock();
        try {
            expireLeases();
            QueueEntry entry = validateClaim(claim);
            entry.deadline = clock.getAsLong() + leaseNanos;
            leased.remove(claim.item);
            leased.add(claim.item);
        } finally {
            lock.unlock();
        }
    }

    /** Moves a FAILED item back to WAITING with a fresh attempt count. */
    public boolean retryFailed(T item) {
        lock.lock();
        try {
            expireLeases();
            QueueEntry entry = items.get(item);
            if (entry == null || entry.status != Status.FAILED) {
                return false;
            }
            entry.status = Status.WAITING;
            entry.failoverAttempts = 0;
            waiting.add(item);
            mainChanged.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Discards a FAILED item. */
    public boolean removeFailed(T item) {
        lock.lock();
        try {
            expireLeases();
            QueueEntry entry = items.get(item);
            if (entry == null || entry.status != Status.FAILED) {
                return false;
            }
            items.remove(item);
            return true;
        } finally {
            lock.unlock();
        }
    }

    public Map<T, ItemSnapshot> snapshot() {
        lock.lock();
        try {
            expireLeases();
            Map<T, ItemSnapshot> copy = new LinkedHashMap<>();
            items.forEach((item, entry) ->
                    copy.put(item, new ItemSnapshot(entry.status, entry.failoverAttempts)));
            return Collections.unmodifiableMap(copy);
        } finally {
            lock.unlock();
        }
    }

    /** Number of tracked items, including those being processed and FAILED ones. */
    public int size() {
        lock.lock();
        try {
            return items.size();
        } finally {
            lock.unlock();
        }
    }

    private void expireLeases() {
        long now = clock.getAsLong();
        Iterator<T> iterator = leased.iterator();
        while (iterator.hasNext()) {
            T item = iterator.next();
            QueueEntry entry = items.get(item);
            if (entry.deadline - now > 0) {
                return;
            }
            iterator.remove();
            endFailedLease(item, entry);
        }
    }

    private void endFailedLease(T item, QueueEntry entry) {
        boolean exhausted = entry.status == Status.FAILOVER_PROCESSING
                && entry.failoverAttempts >= maxFailoverAttempts;
        entry.claimToken = null;
        if (exhausted) {
            entry.status = Status.FAILED;
        } else {
            entry.status = Status.RELEASED;
            released.add(item);
            failoverChanged.signalAll();
        }
    }

    private QueueEntry validateClaim(Claim<T> claim) {
        QueueEntry entry = items.get(claim.item);
        if (entry == null || entry.claimToken != claim.token) {
            throw new IllegalStateException("Invalid or expired claim");
        }
        return entry;
    }
}
