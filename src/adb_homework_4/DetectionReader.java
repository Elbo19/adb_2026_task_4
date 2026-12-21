package adb_homework_4;

/**
 * Task 4: Reader for deadlock detection. Same scans as the original Reader. With REPEATABLE_READ it holds the read
 * locks of the range [heldFrom, heldTo), so the rollback releases exactly these locks. When chosen as victim it
 * releases its locks and restarts the current execution.
 */
public class DetectionReader extends Reader {
    final DetectionLockManager lm;
    int heldFrom = 0, heldTo = 0;
    int committedExecutions = 0;

    public DetectionReader(DetectionLockingTable t) {
        super(t);
        this.lm = t.lockManager;
        this.txId = LockingTable.numTasks;
        lm.graph.addNode(this);
    }

    @Override
    public void run() {
        start = System.currentTimeMillis();
        boolean newExecution = true;
        while (table.tasksFinished.get() != LockingTable.numTasks) {
            if (newExecution) lm.graph.beginTransaction(this);   // new execution = new transaction; a restart keeps the timestamp
            newExecution = false;
            state.set(ACTIVE);
            lm.graph.beginAttempt(this);
            heldFrom = 0;
            heldTo = 0;
            try {
                if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
                    readRepeatable();
                } else if (table.isolationLevel == LockingTable.READ_COMMITED) {
                    readCommitted();
                } else {
                    System.err.println("Task 4 reader only supports READ_COMMITTED and REPEATABLE_READ");
                    return;
                }
            } catch (TimestampLockManager.AbortException e) {
                rollback();
                aborts++;
                lm.graph.aborted(this);
                continue;
            }
            committedExecutions++;
            newExecution = true;
            stop = System.currentTimeMillis();
            System.out.println("Reader finished query " + (numExecutions++) + " avg run time is " + (stop - start) / (long) numExecutions
                    + " (aborts so far: " + aborts + ")");
            if (!un_commited.isEmpty()) System.err.println("Found un_commited data " + this.un_commited.size());
            if (!non_repeatable.isEmpty()) System.err.println("Found non_repeatable reads " + this.non_repeatable.size());
        }
    }

    void readRepeatable() throws TimestampLockManager.AbortException {
        for (int tid = 0; tid < table.numTuples; tid++) {      // growing phase
            lm.readLock(tid, this, true);
            heldTo = tid + 1;
            check_query_1(tid);
        }
        // lock point: the reader requests no more locks, so it can never again wait and be part of a cycle
        if (!state.compareAndSet(ACTIVE, DONE_LOCKING)) throw TimestampLockManager.AbortException.INSTANCE;
        for (int tid = 0; tid < table.numTuples; tid++) {      // shrinking phase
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

    @Override
    public boolean rollback() {
        for (int tid = heldFrom; tid < heldTo; tid++) lm.readUnlock(tid);
        heldFrom = heldTo = 0;
        return true;
    }
}