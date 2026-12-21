package adb_homework_4;

import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Task 3: Writer with an ATOMIC lock-acquisition phase (conservative 2PL / predeclaration).
 *
 * 1. Try to get the exclusive locks of ALL tuples in ids_to_update, without waiting for any of them.
 * 2. If one lock is not available: release every lock acquired in this round, wait (waiting strategy), try again.
 * 3. Only when all locks are held, update the tuples, commit, and release all locks.
 *
 * A writer never waits while holding a lock (no "hold and wait"), so it can never be part of a deadlock.
 * Nothing has been modified when locks are given back, so no before images / rollback of data are needed.
 */
public class AtomicWriter extends Writer {
    /** Waiting strategies between two lock-acquisition rounds. */
    public enum Strategy {
        /** Always sleep the same time (10 ms = the cost of one update). */
        FIXED,
        /** Sleep a random time between 0 and 20 ms, so competing writers do not retry in lock-step. */
        RANDOM,
        /** Exponential backoff with jitter: random(0, min(1 ms * 2^retries, 256 ms)). */
        EXPONENTIAL,
        /** Do not sleep at all, only yield the CPU and try again immediately (busy retry). */
        NO_SLEEP
    }

    final AtomicLockingTable atTable;
    final Strategy strategy;
    /** Number of failed lock-acquisition rounds of this writer. */
    int retries = 0;
    /** Time spent sleeping between rounds. */
    long sleptMillis = 0;

    public AtomicWriter(int id, AtomicLockingTable t, Strategy strategy) {
        super(id, t);
        this.atTable = t;
        this.strategy = strategy;
    }

    @Override
    public void run() {
        if (table.isolationLevel != LockingTable.REPEATABLE_READ && table.isolationLevel != LockingTable.READ_COMMITED) {
            System.err.println("Task 3 is only implemented for the row-locking levels READ_COMMITTED and REPEATABLE_READ");
            return;
        }
        final int n = LockingTable.numTasks;          // all permits = exclusive lock
        // (1) atomic growing phase
        while (true) {
            int acquired = 0;
            try {
                for (int tid : ids_to_update) {
                    // Do not wait: respects fairness, i.e., fails as well if somebody (e.g. the reader) is queued for this tuple.
                    if (!table.rowLock(tid).tryAcquire(n, 0, TimeUnit.NANOSECONDS)) break;
                    acquired++;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            if (acquired == ids_to_update.length) break;   // got all locks
            // at least one lock is taken: give back everything we got in this round, then wait and retry
            for (int i = 0; i < acquired; i++) table.rowLock(ids_to_update[i]).release(n);
            retries++;
            atTable.totalRetries.increment();
            waitBeforeRetry();
        }
        // (2) all locks held: do the work
        for (int tid : ids_to_update) {
            double newValue = table.rand.nextDouble() * table.maxValue;
            table.update(tid, task, newValue);
        }
        comitted.set(true);                              // before releasing the locks (strict 2PL)
        // (3) shrinking phase: release all locks at once
        for (int tid : ids_to_update) table.rowLock(tid).release(n);

        int finisher = table.tasksFinished.incrementAndGet();
        System.out.println("Done task " + task + " after " + retries + " retries. I am finisher number " + finisher);
        if (finisher == LockingTable.numTasks) {
            System.out.println("[WRITERS DONE] all writers finished after " + (System.currentTimeMillis() - table.startMillis) + " ms");
        }
    }

    void waitBeforeRetry() {
        long ms;
        switch (strategy) {
            case FIXED:       ms = 10; break;
            case RANDOM:      ms = ThreadLocalRandom.current().nextLong(0, 21); break;
            case EXPONENTIAL: ms = ThreadLocalRandom.current().nextLong(0, Math.min(1L << Math.min(retries, 8), 256) + 1); break;
            default:          ms = 0; break;
        }
        try {
            if (ms > 0) Thread.sleep(ms); else Thread.yield();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        sleptMillis += ms;
    }

    /** Nothing to undo: locks are released before any tuple is modified. */
    @Override
    public boolean rollback() {
        return true;
    }
}