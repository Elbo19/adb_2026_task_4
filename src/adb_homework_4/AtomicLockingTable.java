package adb_homework_4;

import java.util.concurrent.atomic.LongAdder;

/**
 * Task 3: LockingTable whose writers acquire all their locks atomically (AtomicWriter).
 * The reader is the original Reader. It may wait for locks while holding others (REPEATABLE_READ),
 * but it only ever waits for writers that already hold ALL their locks and never wait themselves,
 * so no waits-for cycle (deadlock) is possible.
 *
 * usage: java -Xmx4g -cp out adb_homework_4.AtomicLockingTable [level] [numTasks] [numQueriesPerTask] [runReader] [FIXED|RANDOM|EXPONENTIAL|NO_SLEEP] [numTuples]
 */
public class AtomicLockingTable extends LockingTable {
    final AtomicWriter.Strategy strategy;
    final LongAdder totalRetries = new LongAdder();

    public AtomicLockingTable(int isolationLevel, AtomicWriter.Strategy strategy) {
        super(isolationLevel);
        this.strategy = strategy;
        System.out.println("Atomic lock acquisition, waiting strategy: " + strategy);
    }

    @Override
    Writer createWriter(int id) {
        return new AtomicWriter(id, this, strategy);
    }

    @Override
    Reader createReader() {
        return new Reader(this) {
            // The original Reader stores every granted read lock (5M Integers per execution) and never clears the list.
            // The lock tracking is not needed here, so we skip it to avoid running out of memory over many executions.
            @Override
            public void readLockGranted(final int id) { }
        };
    }

    double[] snapshotValues() {
        double[] v = new double[numTuples];
        for (int i = 0; i < numTuples; i++) v[i] = getTuple(i)[DATA_VALUE];
        return v;
    }

    /** Same correctness check as in Task 2: all locks released, untouched tuples unchanged, written tuples written by a committed writer of that tuple. */
    void verify(double[] original) {
        java.util.Map<Integer, java.util.Set<Integer>> writersOfTuple = new java.util.HashMap<>();
        for (Writer w : myWriter)
            for (int tid : w.ids_to_update) writersOfTuple.computeIfAbsent(tid, k -> new java.util.HashSet<>()).add(w.task);
        int errors = 0;
        for (int tid = 0; tid < numTuples; tid++) {
            if (rowLock(tid).availablePermits() != numTasks) {
                if (errors++ < 5) System.err.println("VERIFY: lock of tuple " + tid + " not released");
            }
            double[] tuple = getTuple(tid);
            int by = (int) tuple[MODIFIED_BY];
            java.util.Set<Integer> ws = writersOfTuple.get(tid);
            if (ws == null) {
                if (by != NOT_MODIFIED || tuple[DATA_VALUE] != original[tid]) {
                    if (errors++ < 5) System.err.println("VERIFY: tuple " + tid + " was changed but is in no update set");
                }
            } else if (!ws.contains(by) || !myWriter[by].comitted.get()) {
                if (errors++ < 5) System.err.println("VERIFY: tuple " + tid + " has modified_by=" + by + ", expected one of " + ws);
            }
        }
        System.out.println(errors == 0 ? "[VERIFY OK] all locks released, no lost or leftover uncommitted changes"
                : "[VERIFY FAILED] " + errors + " errors");
    }

    public static void main(String[] args) {
        int level = args.length > 0 ? Integer.parseInt(args[0]) : REPEATABLE_READ;
        if (args.length > 1) LockingTable.numTasks = Integer.parseInt(args[1]);
        if (args.length > 2) LockingTable.numQueriesPerTask = Integer.parseInt(args[2]);
        AtomicWriter.Strategy strategy = args.length > 4 ? AtomicWriter.Strategy.valueOf(args[4]) : AtomicWriter.Strategy.RANDOM;
        if (args.length > 5) LockingTable.numTuplesOverride = Integer.parseInt(args[5]);

        AtomicLockingTable t = new AtomicLockingTable(level, strategy);
        if (args.length > 3) t.runReader = Boolean.parseBoolean(args[3]);
        double[] original = t.snapshotValues();
        t.run();
        t.verify(original);

        int maxRetries = 0;
        long slept = 0;
        for (Writer w : t.myWriter) {
            maxRetries = Math.max(maxRetries, ((AtomicWriter) w).retries);
            slept += ((AtomicWriter) w).sleptMillis;
        }
        System.out.println("[STAT] strategy=" + strategy
                + " totalRetries=" + t.totalRetries.sum()
                + " maxRetriesOneWriter=" + maxRetries
                + " totalSleepMs=" + slept);
    }
}