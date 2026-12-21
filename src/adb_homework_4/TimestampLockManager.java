package adb_homework_4;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Task 2: Timestamp-based deadlock avoidance on top of the row locks (semaphores) of LockingTable.
 *
 * The semaphores still do the actual locking (1 permit = shared lock, all permits = exclusive lock).
 * In addition, this class remembers WHO holds a lock, so a transaction that cannot get a lock can
 * decide, based on the timestamps, whether it waits or aborts (wounds) the holder:
 *
 *  OLD_WINS   (variant 1, "wound-wait"):         requester older than holder   -> holder is aborted, otherwise requester waits.
 *  YOUNG_WINS (variant 2, reversed wound-wait):  requester younger than holder -> holder is aborted, otherwise requester waits.
 *
 * In both variants a transaction only ever WAITS for transactions on one side of the timestamp order
 * (OLD_WINS: young waits for old; YOUNG_WINS: old waits for young). Hence, the waits-for graph cannot
 * contain a cycle and no deadlock can occur.
 */
public class TimestampLockManager {
    public enum Policy { OLD_WINS, YOUNG_WINS }

    /** Thrown inside a transaction when it notices that it was wounded. The transaction then rolls back. */
    public static final class AbortException extends Exception {
        private static final long serialVersionUID = 1L;
        static final AbortException INSTANCE = new AbortException();
        private AbortException() { super("wounded", null, false, false); }
    }

    static final int NOBODY = -1;
    /** How long a waiting transaction blocks in the semaphore before it re-checks whether it was wounded. */
    static final long POLL_MICROS = 500;

    final LockingTable table;
    final Policy policy;
    final int exclusivePermits;
    /** writeOwner[tid] = txId of the transaction holding the exclusive lock on tid, or NOBODY. */
    final AtomicIntegerArray writeOwner;
    /** readOwner[tid] = txId of the (single) reader holding a shared lock on tid, or NOBODY. There is only one Reader in this setting. */
    final AtomicIntegerArray readOwner;
    /** txId -> transaction, to look up the timestamp of a holder and to wound it. */
    final Transaction[] registry;

    // statistics
    final LongAdder wounds = new LongAdder();
    final LongAdder waits = new LongAdder();

    public TimestampLockManager(LockingTable table, Policy policy, int numTransactions) {
        this.table = table;
        this.policy = policy;
        this.exclusivePermits = LockingTable.numTasks;
        this.writeOwner = new AtomicIntegerArray(table.numTuples);
        this.readOwner = new AtomicIntegerArray(table.numTuples);
        for (int i = 0; i < table.numTuples; i++) {
            writeOwner.set(i, NOBODY);
            readOwner.set(i, NOBODY);
        }
        this.registry = new Transaction[numTransactions];
    }

    void register(Transaction t) {
        registry[t.txId] = t;
    }

    /** Does the requester win against the holder, i.e., is the holder aborted instead of the requester waiting? */
    boolean requesterWins(Transaction requester, Transaction holder) {
        return policy == Policy.OLD_WINS ? requester.ts < holder.ts : requester.ts > holder.ts;
    }

    /** Called when 'me' could not get the lock on tid: wound every holder that loses against 'me'. */
    private void resolveConflict(final int tid, final Transaction me) {
        int w = writeOwner.get(tid);
        if (w != NOBODY && w != me.txId) woundIfLoser(me, registry[w]);
        int r = readOwner.get(tid);
        if (r != NOBODY && r != me.txId) woundIfLoser(me, registry[r]);
    }

    private void woundIfLoser(Transaction me, Transaction holder) {
        if (holder != null && requesterWins(me, holder) && holder.wound()) {
            wounds.increment();
        }
        // Otherwise: we wait. Either the holder is the winner, or it is already wounded / past its lock point
        // and will release its locks soon without requesting any new lock.
    }

    /**
     * Acquire 'permits' permits of the semaphore of tid for transaction me.
     * Returns when granted, throws AbortException when me was wounded while waiting.
     */
    private void acquire(final int tid, final Transaction me, final int permits, final boolean participates) throws AbortException {
        if (me.isWounded()) throw AbortException.INSTANCE;
        final Semaphore s = table.rowLock(tid);
        try {
            // fast path: lock is free (respects fairness: fails if somebody is queued)
            if (s.tryAcquire(permits, 0, TimeUnit.NANOSECONDS)) return;
            waits.increment();
            while (true) {
                if (participates) resolveConflict(tid, me);
                if (s.tryAcquire(permits, POLL_MICROS, TimeUnit.MICROSECONDS)) return;
                if (me.isWounded()) throw AbortException.INSTANCE;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Transaction thread interrupted", e);
        }
    }

    /** Exclusive lock (all permits) for a writer. */
    public void writeLock(final int tid, final Transaction me) throws AbortException {
        acquire(tid, me, exclusivePermits, true);
        writeOwner.set(tid, me.txId);   // only one exclusive holder possible, so a plain set is enough
    }

    /** Release the exclusive lock. The owner entry is cleared BEFORE the permits are given back. */
    public void writeUnlock(final int tid) {
        writeOwner.set(tid, NOBODY);
        table.rowLock(tid).release(exclusivePermits);
    }

    /**
     * Shared lock (1 permit) for the reader.
     * @param registerAsHolder true if the reader holds the lock for longer (REPEATABLE_READ) and therefore may be wounded by writers.
     *        With READ_COMMITTED the reader holds at most one lock and never waits while holding it, so it cannot be part of a deadlock
     *        and does not take part in the protocol (it neither wounds nor gets wounded, it just waits).
     */
    public void readLock(final int tid, final Transaction me, boolean registerAsHolder) throws AbortException {
        acquire(tid, me, 1, registerAsHolder);
        if (registerAsHolder) readOwner.set(tid, me.txId);
    }

    public void readUnlock(final int tid) {
        readOwner.set(tid, NOBODY);
        table.rowLock(tid).release(1);
    }
}