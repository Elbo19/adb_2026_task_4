package adb_homework_4;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Task 2: LockingTable whose Reader and Writers use timestamp-based deadlock avoidance.
 *
 * usage: java -Xmx4g -cp out adb_homework_4.TimestampLockingTable [level] [numTasks] [numQueriesPerTask] [runReader] [OLD_WINS|YOUNG_WINS] [numTuples]
 *   level: 1 = READ_COMMITTED, 2 = REPEATABLE_READ (default)
 */
public class TimestampLockingTable extends LockingTable {
    /** Global logical clock handing out unique, increasing timestamps. */
    final AtomicLong clock = new AtomicLong(0);
    final TimestampLockManager lockManager;
    final LongAdder writerAborts = new LongAdder();
    TimestampReader reader;

    public TimestampLockingTable(int isolationLevel, TimestampLockManager.Policy policy) {
        super(isolationLevel);
        // numTasks writers + 1 reader
        this.lockManager = new TimestampLockManager(this, policy, numTasks + 1);
        System.out.println("Deadlock avoidance policy: " + policy);
    }

    @Override
    Writer createWriter(int id) {
        return new TimestampWriter(id, this);
    }

    @Override
    Reader createReader() {
        reader = new TimestampReader(this);
        return reader;
    }

    double[] snapshotValues() {
        double[] v = new double[numTuples];
        for (int i = 0; i < numTuples; i++) v[i] = getTuple(i)[DATA_VALUE];
        return v;
    }

    /**
     * Correctness check after all transactions finished:
     *  (1) every lock is released (all permits back, no owner registered),
     *  (2) a tuple no writer was supposed to touch still has its original value and modified_by = NOT_MODIFIED,
     *  (3) a tuple in some writer's update set was written by a COMMITTED writer that really has it in its set
     *      (an aborted attempt must have been undone; since every writer commits eventually, the tuple must be modified).
     */
    void verify(double[] original) {
        java.util.Map<Integer, java.util.Set<Integer>> writersOfTuple = new java.util.HashMap<>();
        for (Writer w : myWriter)
            for (int tid : w.ids_to_update) writersOfTuple.computeIfAbsent(tid, k -> new java.util.HashSet<>()).add(w.task);
        int errors = 0;
        for (int tid = 0; tid < numTuples; tid++) {
            if (rowLock(tid).availablePermits() != numTasks || lockManager.writeOwner.get(tid) != TimestampLockManager.NOBODY
                    || lockManager.readOwner.get(tid) != TimestampLockManager.NOBODY) {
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
        TimestampLockManager.Policy policy = args.length > 4 ? TimestampLockManager.Policy.valueOf(args[4]) : TimestampLockManager.Policy.OLD_WINS;

        if (args.length > 5) LockingTable.numTuplesOverride = Integer.parseInt(args[5]);

        TimestampLockingTable t = new TimestampLockingTable(level, policy);
        if (args.length > 3) t.runReader = Boolean.parseBoolean(args[3]);
        double[] original = t.snapshotValues();
        t.run();
        t.verify(original);

        int maxAborts = 0;
        for (Writer w : t.myWriter) maxAborts = Math.max(maxAborts, ((TimestampWriter) w).aborts);
        System.out.println("[STAT] policy=" + policy
                + " writerAborts=" + t.writerAborts.sum()
                + " maxAbortsOneWriter=" + maxAborts
                + " readerAborts=" + (t.reader == null ? 0 : t.reader.aborts)
                + " readerCommits=" + (t.reader == null ? 0 : t.reader.committedExecutions)
                + " wounds=" + t.lockManager.wounds.sum()
                + " lockWaits=" + t.lockManager.waits.sum());
    }
}