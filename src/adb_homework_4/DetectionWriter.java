package adb_homework_4;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Task 4: Writer for deadlock detection. Normal strict 2PL (lock a tuple right before updating it, keep all locks until
 * commit), so it can run into deadlocks. When it is chosen as victim, it rolls back (restores its before images while
 * still holding the locks, then releases them) and restarts.
 */
public class DetectionWriter extends Writer {
    final DetectionLockManager lm;
    final DetectionLockingTable dTable;

    public DetectionWriter(int id, DetectionLockingTable t) {
        super(id, t);
        this.dTable = t;
        this.lm = t.lockManager;
        this.txId = id;
        lm.graph.addNode(this);
    }

    @Override
    public void run() {
        if (table.isolationLevel != LockingTable.REPEATABLE_READ && table.isolationLevel != LockingTable.READ_COMMITED) {
            System.err.println("Task 4 is only implemented for the row-locking levels READ_COMMITTED and REPEATABLE_READ");
            return;
        }
        lm.graph.beginTransaction(this);              // timestamp of the first start, kept for all restarts
        while (true) {
            begin_of_transaction();
            beforeImages.clear();
            state.set(ACTIVE);
            lm.graph.beginAttempt(this);
            try {
                for (int tid : ids_to_update) {
                    lm.writeLock(tid, this);
                    myWriteLocks.add(tid);                      // lock i belongs to before image i
                    double newValue = table.rand.nextDouble() * table.maxValue;
                    beforeImages.add(table.update(tid, task, newValue));
                }
                // commit point: cannot be chosen as victim any more (CAS fails if we were chosen just now)
                if (!state.compareAndSet(ACTIVE, DONE_LOCKING)) throw TimestampLockManager.AbortException.INSTANCE;
                comitted.set(true);                            // before the locks are released (strict 2PL)
                for (int tid : myWriteLocks) lm.writeUnlock(tid);
                break;
            } catch (TimestampLockManager.AbortException e) {
                rollback();
                aborts++;
                lm.graph.aborted(this);
                backoff();
            }
        }
        int finisher = table.tasksFinished.incrementAndGet();
        System.out.println("Done task " + task + " after " + aborts + " aborts. I am finisher number " + finisher);
        if (finisher == LockingTable.numTasks) {
            System.out.println("[WRITERS DONE] all writers finished after " + (System.currentTimeMillis() - table.startMillis) + " ms");
        }
    }

    void backoff() {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextInt(1, 4));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Restore before images in reverse order while holding the exclusive locks, then release the locks. */
    @Override
    public boolean rollback() {
        for (int i = myWriteLocks.size() - 1; i >= 0; i--) {
            int tid = myWriteLocks.get(i);
            if (i < beforeImages.size()) table.restoreOldTupleValues(beforeImages.get(i), tid);
            lm.writeUnlock(tid);
        }
        myWriteLocks.clear();
        beforeImages.clear();
        return true;
    }
}