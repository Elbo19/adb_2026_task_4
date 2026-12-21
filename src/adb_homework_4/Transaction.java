package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Extends Java's runnable Interface with an additional rollback() method. And other stuff you need to manage transactions and avoid or release deadlocks.
 * 
 * For deadlock detection the Transaction should known what locks the hold, and what type they are.
 * @author b1074672
 *
 */
public abstract class  Transaction implements Runnable{
	/**
	 * In this list you should manage all the read locks the transaction currently holds.
	 */
	ArrayList<Integer> myReadLocks = new ArrayList<Integer>();
	/**
	 * In this list you should manage all the write locks the transaction currently holds.
	 */
	ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();
	/**
	 * true should indicate that the transaction was rolled back and thus needs t be started again.
	 */
	AtomicBoolean isRolledBack = new AtomicBoolean(false);

	/******************* Used by the deadlock avoidance/resolution strategies (Task 2-4) ********************/
	/** Transaction is running and may still request locks. It can be aborted by others. */
	static final int ACTIVE = 0;
	/** Another transaction asked this one to abort. It rolls back as soon as it notices. */
	static final int WOUNDED = 1;
	/** The transaction will not request any further lock (commit point / shrinking phase). It can no longer be aborted. */
	static final int DONE_LOCKING = 2;
	/** Life-cycle state, see constants above. Changed only with compareAndSet. */
	final java.util.concurrent.atomic.AtomicInteger state = new java.util.concurrent.atomic.AtomicInteger(ACTIVE);
	/** Unique id in the lock manager: writers 0..numTasks-1, reader numTasks. */
	int txId = -1;
	/** Timestamp of the transaction. Smaller = older. Kept on restart, so a restarted transaction does not get younger. */
	volatile long ts = -1;
	/** Number of aborts (rollbacks) of this transaction. */
	int aborts = 0;

	/** Ask this transaction to abort. Only succeeds while it is ACTIVE. */
	public boolean wound() {
		return state.compareAndSet(ACTIVE, WOUNDED);
	}

	public boolean isWounded() {
		return state.get() == WOUNDED;
	}

	public boolean begin_of_transaction() {
		//clear just in case there are locks remaining from last execution attemp
		myReadLocks.clear();
		myWriteLocks.clear();
		return true;
	}
	
	public ArrayList<Integer> myReadLocks() {
		return this.myReadLocks;
	}

	public ArrayList<Integer> myWriteLocks() {
		return this.myWriteLocks;
	}
	
	public abstract boolean rollback();
	
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void readLockGranted(final int id){
		myReadLocks.add(id);
	}
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void writeLockGranted(final int id){
		myWriteLocks.add(id);
	}
	
	public boolean isRolledBack() {
		return this.isRolledBack.get();
	}
	
}
