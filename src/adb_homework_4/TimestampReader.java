package adb_homework_4;

/**
 * Task 2: Reader using the TimestampLockManager.
 *
 * REPEATABLE_READ: the reader holds read locks from the first scan until it releases them in the second scan.
 * The locks it holds are always the contiguous range [heldFrom, heldTo), so the rollback knows exactly which
 * locks to release (the original Reader keeps adding all 5M tids to myReadLocks without ever clearing it).
 *
 * Each execution of the two scans is one transaction with its own timestamp. A restart after an abort keeps the timestamp.
 * Once the first scan is done, the reader requests no further lock (shrinking phase). It then marks itself DONE_LOCKING,
 * so it cannot be wounded anymore: it will release every lock without waiting for anybody, so it cannot be part of a deadlock.
 */
public class TimestampReader extends Reader {
    final TimestampLockManager lm;
    final TimestampLockingTable tsTable;
    int heldFrom = 0, heldTo = 0;
    int committedExecutions = 0;

    public TimestampReader(TimestampLockingTable t) {
        super(t);
        this.tsTable = t;
        this.lm = t.lockManager;
        this.txId = LockingTable.numTasks;
        lm.register(this);
    }

    @Override
    public void run() {
        start = System.currentTimeMillis();
        while (table.tasksFinished.get() != LockingTable.numTasks) {
            if (ts < 0) ts = tsTable.clock.getAndIncrement();  // new execution = new transaction = new timestamp
            state.set(ACTIVE);
            heldFrom = 0;
            heldTo = 0;
            try {
                if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
                    readRepeatable();
                } else if (table.isolationLevel == LockingTable.READ_COMMITED) {
                    readCommitted();
                } else {
                    System.err.println("Task 2 reader only supports READ_COMMITTED and REPEATABLE_READ");
                    return;
                }
            } catch (TimestampLockManager.AbortException e) {
                rollback();
                aborts++;
                continue;                       // restart the same execution with the same timestamp
            }
            ts = -1;                            // committed: the next execution is a new transaction
            committedExecutions++;
            stop = System.currentTimeMillis();
            System.out.println("Reader finished query " + (numExecutions++) + " avg run time is " + (stop - start) / (long) numExecutions
                    + " (aborts so far: " + aborts + ")");
            if (!un_commited.isEmpty()) System.err.println("Found un_commited data " + this.un_commited.size());
            if (!non_repeatable.isEmpty()) System.err.println("Found non_repeatable reads " + this.non_repeatable.size());
        }
    }

    void readRepeatable() throws TimestampLockManager.AbortException {
        // growing phase: first scan, lock every tuple and keep the lock
        for (int tid = 0; tid < table.numTuples; tid++) {
            lm.readLock(tid, this, true);
            heldTo = tid + 1;
            check_query_1(tid);
        }
        // lock point reached: no more lock requests -> cannot be wounded any longer
        if (!state.compareAndSet(ACTIVE, DONE_LOCKING)) throw TimestampLockManager.AbortException.INSTANCE;
        // shrinking phase: second scan, release each lock after reading
        for (int tid = 0; tid < table.numTuples; tid++) {
            check_query_2(tid);
            lm.readUnlock(tid);
            heldFrom = tid + 1;
        }
    }

    void readCommitted() throws TimestampLockManager.AbortException {
        for (int tid = 0; tid < table.numTuples; tid++) {
            lm.readLock(tid, this, false);
            check_query_1(tid);
            lm.readUnlock(tid);
        }
        for (int tid = 0; tid < table.numTuples; tid++) {
            lm.readLock(tid, this, false);
            check_query_2(tid);
            lm.readUnlock(tid);
        }
    }

    /** Release exactly the read locks that are currently held. A reader changes nothing, so there is nothing to restore. */
    @Override
    public boolean rollback() {
        for (int tid = heldFrom; tid < heldTo; tid++) {
            lm.readUnlock(tid);
        }
        heldFrom = heldTo = 0;
        return true;
    }
}