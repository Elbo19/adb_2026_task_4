package adb_homework_4;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Task 2: Writer using the TimestampLockManager. Strict 2PL: locks a tuple right before updating it and keeps
 * all locks until commit. When it is wounded, it rolls back (restore before images, release locks) and restarts
 * with its ORIGINAL timestamp.
 */
public class TimestampWriter extends Writer {
    final TimestampLockManager lm;
    final TimestampLockingTable tsTable;

    public TimestampWriter(int id, TimestampLockingTable t) {
        super(id, t);
        this.tsTable = t;
        this.lm = t.lockManager;
        this.txId = id;
        lm.register(this);
    }

    @Override
    public void run() {
        if (table.isolationLevel != LockingTable.REPEATABLE_READ && table.isolationLevel != LockingTable.READ_COMMITED) {
            System.err.println("Task 2 is only implemented for the row-locking levels READ_COMMITTED and REPEATABLE_READ");
            return;
        }
        ts = tsTable.clock.getAndIncrement();      // timestamp of the first start, kept for all restarts
        while (true) {
            begin_of_transaction();
            beforeImages.clear();
            state.set(ACTIVE);
            try {
                for (int tid : ids_to_update) {
                    lm.writeLock(tid, this);
                    myWriteLocks.add(tid);              // lock i belongs to beforeImages i
                    double newValue = table.rand.nextDouble() * table.maxValue;
                    beforeImages.add(table.update(tid, task, newValue));
                    if (isWounded()) throw TimestampLockManager.AbortException.INSTANCE;
                }
                // Commit point: from now on nobody can wound us (CAS fails if we were wounded just now).
                if (!state.compareAndSet(ACTIVE, DONE_LOCKING)) throw TimestampLockManager.AbortException.INSTANCE;
                comitted.set(true);                    // must happen before the locks are released
                for (int tid : myWriteLocks) lm.writeUnlock(tid);
                break;
            } catch (TimestampLockManager.AbortException e) {
                rollback();
                aborts++;
                tsTable.writerAborts.increment();
                backoff();
            }
        }
        int finisher = table.tasksFinished.incrementAndGet();
        System.out.println("Done task " + task + " after " + aborts + " aborts. I am finisher number " + finisher);
        if (finisher == LockingTable.numTasks) {
            System.out.println("[WRITERS DONE] all writers finished after " + (System.currentTimeMillis() - table.startMillis) + " ms");
        }
    }

    /** Short random pause before restarting, so the transaction that wounded us can grab the lock first. */
    void backoff() {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextInt(1, 4));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Undo all changes and release all locks. The before images are restored in reverse order while we still
     * hold the exclusive lock of the tuple, so nobody can see the uncommitted value or the restore half-done.
     * A lock may have been granted without an update yet (wounded in between): then there is one more lock than before images.
     */
    @Override
    public boolean rollback() {
        for (int i = myWriteLocks.size() - 1; i >= 0; i--) {
            int tid = myWriteLocks.get(i);
            if (i < beforeImages.size()) {
                table.restoreOldTupleValues(beforeImages.get(i), tid);
            }
            lm.writeUnlock(tid);
        }
        myWriteLocks.clear();
        beforeImages.clear();
        return true;
    }
}