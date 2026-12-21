package adb_homework_4;

/**
 * Task 4: LockingTable with deadlock detection (wait-for graph) and resolution (abort a victim).
 *
 * usage: java -Xmx4g -cp out adb_homework_4.DetectionLockingTable [level] [numTasks] [numQueriesPerTask] [runReader] [detectionTimeoutMs] [numTuples]
 *   level: 1 = READ_COMMITTED, 2 = REPEATABLE_READ (default); detectionTimeoutMs default 5
 */
public class DetectionLockingTable extends LockingTable {
    final DetectionLockManager lockManager;
    DetectionReader reader;

    public DetectionLockingTable(int isolationLevel, long detectionTimeoutMs) {
        super(isolationLevel);
        this.lockManager = new DetectionLockManager(this, numTasks + 1, detectionTimeoutMs);
        System.out.println("Deadlock detection with wait-for graph, detection timeout " + detectionTimeoutMs + " ms");
    }

    @Override
    Writer createWriter(int id) {
        return new DetectionWriter(id, this);
    }

    @Override
    Reader createReader() {
        reader = new DetectionReader(this);
        return reader;
    }

    double[] snapshotValues() {
        double[] v = new double[numTuples];
        for (int i = 0; i < numTuples; i++) v[i] = getTuple(i)[DATA_VALUE];
        return v;
    }

    /** Same correctness check as in Task 2/3, plus: the wait-for graph must be empty at the end. */
    void verify(double[] original) {
        java.util.Map<Integer, java.util.Set<Integer>> writersOfTuple = new java.util.HashMap<>();
        for (Writer w : myWriter)
            for (int tid : w.ids_to_update) writersOfTuple.computeIfAbsent(tid, k -> new java.util.HashSet<>()).add(w.task);
        int errors = 0;
        for (int tid = 0; tid < numTuples; tid++) {
            if (rowLock(tid).availablePermits() != numTasks || lockManager.writeOwner.get(tid) != DetectionLockManager.NOBODY
                    || lockManager.readOwner.get(tid) != DetectionLockManager.NOBODY) {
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
        for (int tx = 0; tx < lockManager.graph.n; tx++) {
            if (lockManager.graph.waitingFor.get(tx) != WaitForGraph.NONE) {
                if (errors++ < 5) System.err.println("VERIFY: edge of " + lockManager.graph.name(tx) + " left in the wait-for graph");
            }
        }
        System.out.println(errors == 0 ? "[VERIFY OK] all locks released, wait-for graph empty, no lost or leftover uncommitted changes"
                : "[VERIFY FAILED] " + errors + " errors");
    }

    public static void main(String[] args) {
        int level = args.length > 0 ? Integer.parseInt(args[0]) : REPEATABLE_READ;
        if (args.length > 1) LockingTable.numTasks = Integer.parseInt(args[1]);
        if (args.length > 2) LockingTable.numQueriesPerTask = Integer.parseInt(args[2]);
        long timeout = args.length > 4 ? Long.parseLong(args[4]) : 5;
        if (args.length > 5) LockingTable.numTuplesOverride = Integer.parseInt(args[5]);

        DetectionLockingTable t = new DetectionLockingTable(level, timeout);
        if (args.length > 3) t.runReader = Boolean.parseBoolean(args[3]);
        double[] original = t.snapshotValues();
        t.run();
        t.verify(original);

        WaitForGraph g = t.lockManager.graph;
        int maxAborts = 0, writerAborts = 0;
        for (Writer w : t.myWriter) {
            maxAborts = Math.max(maxAborts, w.aborts);
            writerAborts += w.aborts;
        }
        System.out.println("[STAT] timeout=" + timeout + "ms deadlocks=" + g.deadlocks.sum()
                + " readerVictims=" + g.readerVictims.sum() + " writerVictims=" + g.writerVictims.sum()
                + " writerAborts=" + writerAborts + " maxAbortsOneWriter=" + maxAborts
                + " readerCommits=" + (t.reader == null ? 0 : t.reader.committedExecutions)
                + " cycleChecks=" + g.cycleChecks.sum() + " maxCycleLength=" + g.maxCycleLength);
    }
}