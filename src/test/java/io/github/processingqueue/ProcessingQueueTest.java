package io.github.processingqueue;

import static org.junit.jupiter.api.Assertions.*;

import io.github.processingqueue.ProcessingQueue.Claim;
import io.github.processingqueue.ProcessingQueue.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class ProcessingQueueTest {

    private final AtomicLong now = new AtomicLong();

    private ProcessingQueue<String> queue(int attempts) {
        return new ProcessingQueue<>(attempts, Duration.ofNanos(100), now::get);
    }

    private static Status status(ProcessingQueue<String> q, String item) {
        return q.snapshot().get(item).getStatus();
    }

    @Test
    void claimsInOrderAndCompletes() throws Exception {
        var q = queue(1);
        assertTrue(q.add("a"));
        assertFalse(q.add("a"));
        q.add("b");
        var claim = q.claim();
        assertEquals("a", claim.getItem());
        q.complete(claim);
        assertEquals(1, q.size());
        assertThrows(IllegalStateException.class, () -> q.complete(claim));
    }

    @Test
    void releaseFailsOverThenFailsAndCanBeRetriedOrRemoved() throws Exception {
        var q = queue(2);
        q.add("a");
        q.release(q.claim());
        q.release(q.claimReleased());
        q.release(q.claimReleased());
        assertEquals(Status.FAILED, status(q, "a"));
        assertTrue(q.retryFailed("a"));
        assertEquals(0, q.snapshot().get("a").getFailoverAttempts());
        assertFalse(q.removeFailed("a"));
        q.release(q.claim());
        q.release(q.claimReleased());
        q.release(q.claimReleased());
        assertTrue(q.removeFailed("a"));
        assertEquals(0, q.size());
    }

    @Test
    void expiredClaimIsRejectedAndItemFailsOver() throws Exception {
        var q = queue(1);
        q.add("a");
        Claim<String> stale = q.claim();
        now.addAndGet(100);
        assertThrows(IllegalStateException.class, () -> q.complete(stale));
        var failover = q.claimReleased();
        assertThrows(IllegalStateException.class, () -> q.release(stale));
        now.addAndGet(100);
        assertEquals(Status.FAILED, status(q, "a"));
        assertThrows(IllegalStateException.class, () -> q.complete(failover));
    }

    @Test
    void renewExtendsLease() throws Exception {
        var q = queue(1);
        q.add("a");
        q.add("b");
        var a = q.claim();
        var b = q.claim();
        now.addAndGet(60);
        q.renew(a);
        now.addAndGet(60);
        assertEquals(Status.MAIN_PROCESSING, status(q, "a"));
        assertEquals(Status.RELEASED, status(q, "b"));
        q.complete(a);
        assertThrows(IllegalStateException.class, () -> q.renew(b));
    }

    @Test
    void timedClaimReturnsEmpty() throws Exception {
        var q = new ProcessingQueue<String>();
        assertTrue(q.claim(Duration.ofMillis(20)).isEmpty());
        assertTrue(q.claimReleased(Duration.ZERO).isEmpty());
    }

    @Test
    void sleepingFailoverWorkerWakesWhenLeaseExpires() throws Exception {
        var q = new ProcessingQueue<String>(1, Duration.ofMillis(200));
        var pool = Executors.newSingleThreadExecutor();
        try {
            Future<Claim<String>> failover = pool.submit(() -> q.claimReleased());
            Thread.sleep(50); // let it go to sleep before any lease exists
            q.add("a");
            q.claim();
            assertEquals("a", failover.get(5, TimeUnit.SECONDS).getItem());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void blockedClaimIsInterruptible() throws Exception {
        var q = new ProcessingQueue<String>();
        var interrupted = new CountDownLatch(1);
        Thread worker = new Thread(() -> {
            try {
                q.claim();
            } catch (InterruptedException e) {
                interrupted.countDown();
            }
        });
        worker.start();
        worker.interrupt();
        assertTrue(interrupted.await(5, TimeUnit.SECONDS));
    }

    @Test
    void everyItemIsProcessedExactlyOnceUnderContention() throws Exception {
        var q = new ProcessingQueue<Integer>();
        Set<Integer> done = ConcurrentHashMap.newKeySet();
        var pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            for (int p = 0; p < 4; p++) {
                int base = p * 1000;
                tasks.add(pool.submit(() -> {
                    for (int i = 0; i < 1000; i++) q.add(base + i);
                }));
                tasks.add(pool.submit(() -> {
                    for (int i = 0; i < 1000; i++) {
                        var claim = q.claim();
                        assertTrue(done.add(claim.getItem()));
                        q.complete(claim);
                    }
                    return null;
                }));
            }
            for (var task : tasks) task.get(15, TimeUnit.SECONDS);
            assertEquals(4000, done.size());
            assertEquals(0, q.size());
        } finally {
            pool.shutdownNow();
        }
    }
}
