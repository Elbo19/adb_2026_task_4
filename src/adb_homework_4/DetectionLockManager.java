package adb_homework_4;

import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * Task 4: lock manager for deadlock DETECTION and resolution.
 *
 * Locking itself is unchanged (row semaphores; 1 permit = shared, all permits = exclusive; strict 2PL).
 * Transactions simply wait for locks, so deadlocks CAN happen. While waiting, a transaction is a node with an edge in
 * the wait-for graph. After waiting longer than the detection timeout it looks for a cycle through itself; if there
 * is one, the graph picks a victim and aborts it.
 */
public class DetectionLockManager {
    static final int NOBODY = -1;
    /** A waiting transaction wakes up this often to check whether it was chosen as victim and whether to run detection. */
    static final long POLL_MICROS = 1000;

    final LockingTable table;
    final int exclusivePermits;
    /** Holder of the exclusive lock of each tuple (needed to know the target of a wait-for edge). */
    final AtomicIntegerArray writeOwner;
    /** The reader, if it holds a (long) shared lock on the tuple. There is only one reader. */
    final AtomicIntegerArray readOwner;
    final WaitForGraph graph;
    /** Cycle detection only starts after a transaction has waited this long (most waits end on their own). */
    final long detectionTimeoutNanos;

    public DetectionLockManager(LockingTable table, int numTransactions, long detectionTimeoutMillis) {
        this.table = table;
        this.exclusivePermits = LockingTable.numTasks;
        this.writeOwner = new AtomicIntegerArray(table.numTuples);
        this.readOwner = new AtomicIntegerArray(table.numTuples);
        for (int i = 0; i < table.numTuples; i++) {
            writeOwner.set(i, NOBODY);
            readOwner.set(i, NOBODY);
        }
        this.graph = new WaitForGraph(this, numTransactions);
        this.detectionTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(detectionTimeoutMillis);
    }

    /** Current holder of tid (exclusive holder first, otherwise the reader), or NOBODY. */
    int holderOf(int tid) {
        int w = writeOwner.get(tid);
        return w != NOBODY ? w : readOwner.get(tid);
    }

    private void acquire(final int tid, final Transaction me, final int permits, final boolean inGraph)
            throws TimestampLockManager.AbortException {
        if (me.isWounded()) throw TimestampLockManager.AbortException.INSTANCE;
        final Semaphore s = table.rowLock(tid);
        try {
            if (s.tryAcquire(permits, 0, TimeUnit.NANOSECONDS)) return;      // free: no waiting, no edge
            if (inGraph) graph.startWaiting(me, tid);                        // edge me -> holder(tid)
            final long waitStart = System.nanoTime();
            try {
                while (true) {
                    if (s.tryAcquire(permits, POLL_MICROS, TimeUnit.MICROSECONDS)) return;
                    if (me.isWounded()) throw TimestampLockManager.AbortException.INSTANCE;   // chosen as victim
                    if (inGraph && System.nanoTime() - waitStart >= detectionTimeoutNanos) {
                        List<Integer> cycle = graph.findCycleThrough(me.txId);
                        if (cycle != null) graph.resolve(cycle);
                    }
                }
            } finally {
                if (inGraph) graph.stopWaiting(me);                          // lock granted or aborted: remove edge
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Transaction thread interrupted", e);
        }
    }

    public void writeLock(final int tid, final Transaction me) throws TimestampLockManager.AbortException {
        acquire(tid, me, exclusivePermits, true);
        writeOwner.set(tid, me.txId);
    }

    public void writeUnlock(final int tid) {
        writeOwner.set(tid, NOBODY);
        table.rowLock(tid).release(exclusivePermits);
    }

    /**
     * @param longLock true for REPEATABLE_READ: the reader keeps the lock, so it is a holder (edge target) and may wait while
     *                 holding locks (node with outgoing edge). With READ_COMMITTED the reader holds at most one lock and never
     *                 waits while holding one, so it can never be part of a cycle and is kept out of the graph.
     */
    public void readLock(final int tid, final Transaction me, boolean longLock) throws TimestampLockManager.AbortException {
        acquire(tid, me, 1, longLock);
        if (longLock) readOwner.set(tid, me.txId);
    }

    public void readUnlock(final int tid) {
        readOwner.set(tid, NOBODY);
        table.rowLock(tid).release(1);
    }
}