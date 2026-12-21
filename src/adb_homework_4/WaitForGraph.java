package adb_homework_4;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Task 4: Wait-for graph with cycle detection.
 *
 * NODES: one node per transaction (txId: writers 0..numTasks-1, reader numTasks). A node exists for the whole
 *        lifetime of the transaction, including restarts after an abort (the restarted transaction is the same node).
 *
 * EDGES: Ti -> Tj (directed) means "Ti waits for a lock on a tuple that Tj currently holds".
 *        A transaction waits for at most ONE lock at a time, so we store per node only the tuple it waits for
 *        (waitingFor[Ti] = tid). The target of the edge is the current holder of that tuple, taken from the
 *        lock manager (writeOwner / readOwner). With exclusive write locks and a single reader, a tuple has at most
 *        one holder, so every node has at most ONE outgoing edge.
 *        - The edge appears when Ti starts waiting (waitingFor[Ti] is set).
 *        - It follows the holder: if the holder releases the lock and someone else gets it, the edge points to the new holder.
 *        - It disappears when Ti gets the lock, or is aborted (waitingFor[Ti] is cleared), or the tuple is free.
 *
 * CYCLE DETECTION: because the out-degree is at most 1, finding a cycle through Ti is just following the chain
 *        Ti -> holder -> holder -> ... for at most (number of transactions) steps: O(n), no locking needed.
 *        A waiting transaction checks for a cycle through ITSELF after it has waited longer than the detection timeout,
 *        and then after every further poll interval. Every member of a deadlock waits, so the cycle is found by
 *        whichever member checks first.
 */
public class WaitForGraph {
    static final int NONE = -1;

    final int n;
    final DetectionLockManager lm;
    final Transaction[] registry;
    /** waitingFor[tx] = tuple id tx is waiting for, or NONE. Together with the lock owners this defines the edges. */
    final AtomicIntegerArray waitingFor;
    /** Start of the current attempt of tx (to estimate the work lost by an abort). */
    final AtomicLongArray attemptStart;
    /** Number of aborts of tx so far (statistics). */
    final AtomicIntegerArray abortCount;
    /** Timestamp of the transaction (smaller = older). Assigned when the transaction starts, KEPT on restart after an abort. */
    final AtomicLongArray timestamp;
    final java.util.concurrent.atomic.AtomicLong clock = new java.util.concurrent.atomic.AtomicLong();

    // statistics
    final LongAdder cycleChecks = new LongAdder();
    final LongAdder deadlocks = new LongAdder();
    final LongAdder readerVictims = new LongAdder();
    final LongAdder writerVictims = new LongAdder();
    int maxCycleLength = 0;
    static int printedCycles = 0;
    static final int MAX_PRINTED_CYCLES = 10;

    public WaitForGraph(DetectionLockManager lm, int numTransactions) {
        this.lm = lm;
        this.n = numTransactions;
        this.registry = new Transaction[n];
        this.waitingFor = new AtomicIntegerArray(n);
        this.attemptStart = new AtomicLongArray(n);
        this.abortCount = new AtomicIntegerArray(n);
        this.timestamp = new AtomicLongArray(n);
        for (int i = 0; i < n; i++) waitingFor.set(i, NONE);
    }

    void addNode(Transaction t) {
        registry[t.txId] = t;
    }

    /** A new transaction starts (NOT called for a restart after an abort): it gets a new, youngest timestamp. */
    void beginTransaction(Transaction t) {
        timestamp.set(t.txId, clock.getAndIncrement());
    }

    void beginAttempt(Transaction t) {
        attemptStart.set(t.txId, System.nanoTime());
    }

    void aborted(Transaction t) {
        abortCount.incrementAndGet(t.txId);
    }

    /** Add the edge(s) "t waits for the holder of tid". */
    void startWaiting(Transaction t, int tid) {
        waitingFor.set(t.txId, tid);
    }

    /** Remove the outgoing edge of t (lock granted or t aborted). */
    void stopWaiting(Transaction t) {
        waitingFor.set(t.txId, NONE);
    }

    /** Target of the outgoing edge of tx, or NONE. */
    int edgeTarget(int tx) {
        int tid = waitingFor.get(tx);
        if (tid == NONE) return NONE;
        return lm.holderOf(tid);
    }

    /**
     * Follow the outgoing edges starting at 'start'.
     * @return the transactions of the cycle through 'start' (start first), or null if there is none.
     */
    List<Integer> findCycleThrough(int start) {
        cycleChecks.increment();
        List<Integer> path = new ArrayList<>(4);
        path.add(start);
        int cur = start;
        for (int step = 0; step < n; step++) {
            int next = edgeTarget(cur);
            if (next == NONE) return null;          // chain ends: nobody to wait for -> no deadlock through start
            if (next == start) return path;         // back at start: cycle
            if (path.contains(next)) return null;   // a cycle that does not contain start: its own members will detect it
            path.add(next);
            cur = next;
        }
        return null;
    }

    /**
     * Resolve a detected cycle: re-check it under a global lock (so that two members of the same cycle do not both pick a
     * victim, and a "phantom" cycle seen in an inconsistent moment is not resolved), pick a victim, abort it.
     */
    synchronized void resolve(List<Integer> cycle) {
        // (1) still the same cycle? Every edge must still exist, and nobody in it may already be aborting
        int[] tids = new int[cycle.size()];
        for (int i = 0; i < cycle.size(); i++) {
            int from = cycle.get(i), to = cycle.get((i + 1) % cycle.size());
            tids[i] = waitingFor.get(from);
            if (edgeTarget(from) != to) return;                         // edge vanished: no (longer a) deadlock
            if (registry[from].state.get() != Transaction.ACTIVE) return; // already being aborted
        }
        // (2) decision component
        int victim = chooseVictim(cycle);
        // (3) abort: the victim is waiting, it notices within one poll interval and rolls back itself
        if (registry[victim].wound()) {
            deadlocks.increment();
            maxCycleLength = Math.max(maxCycleLength, cycle.size());
            if (victim == n - 1) readerVictims.increment(); else writerVictims.increment();
            if (printedCycles++ < MAX_PRINTED_CYCLES) System.out.println("[DEADLOCK] " + describe(cycle, tids) + "  -> victim: " + name(victim));
        }
    }

    /**
     * Decision component. Victim = the YOUNGEST transaction in the cycle (largest timestamp).
     *  - It has usually done the least work, so the abort is cheap.
     *  - Starvation avoidance: a restarted transaction keeps its timestamp. So the OLDEST transaction in the system is never
     *    chosen as victim (every cycle has at least two members, one of them younger). It always makes progress and commits;
     *    then the next one is the oldest, and so on. Every transaction eventually becomes the oldest and commits.
     *  (A first version chose "fewest previous aborts, then least work lost". It livelocked: the reader and one writer
     *   were chosen alternately again and again, and the writer lost all its work every second time.)
     */
    int chooseVictim(List<Integer> cycle) {
        int victim = cycle.get(0);
        for (int tx : cycle) {
            if (timestamp.get(tx) > timestamp.get(victim)) victim = tx;
        }
        return victim;
    }

    String name(int tx) {
        return tx == n - 1 ? "Reader" : "T" + tx;
    }

    String describe(List<Integer> cycle, int[] tids) {
        StringBuilder sb = new StringBuilder("cycle: ");
        for (int i = 0; i < cycle.size(); i++) sb.append(name(cycle.get(i))).append(" -(waits for tuple ").append(tids[i]).append(")-> ");
        return sb.append(name(cycle.get(0))).toString();
    }
}