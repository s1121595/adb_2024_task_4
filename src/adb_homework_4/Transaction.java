package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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

	/* ******************** Homework 4, Task 2: timestamp-based deadlock avoidance ******************** */

	/** The current attempt runs normally. */
	static final int RUNNING = 0;
	/** Somebody with higher priority asked this attempt to abort (it does so cooperatively, see LockingTable.getWriteLockTS()). */
	static final int ABORT_REQUESTED = 1;
	/** The attempt passed its commit point (all locks acquired / all updates done). It can no longer be aborted. */
	static final int COMMITTING = 2;

	/**
	 * Unique timestamp. Smaller = older. Must be assigned BEFORE the first lock is requested and must not change while
	 * the transaction holds or waits for locks (it only changes between two attempts).
	 */
	volatile long timestamp = -1;
	/**
	 * State of the current attempt. All transitions are compare-and-set, so an abort request can never hit
	 * a transaction that already passed its commit point, and the transaction can never commit after an abort was requested.
	 */
	final AtomicInteger attemptState = new AtomicInteger(RUNNING);
	/** Number of times this transaction was rolled back and restarted. */
	volatile int restarts = 0;

	/** Called by a transaction with higher priority. Returns true if the request was recorded. Idempotent. */
	public boolean requestAbort() {
		return attemptState.compareAndSet(RUNNING, ABORT_REQUESTED);
	}

	public boolean abortRequested() {
		return attemptState.get() == ABORT_REQUESTED;
	}

	/** Commit point. Returns false if an abort was requested in the meantime (caller must roll back then). */
	public boolean tryEnterCommit() {
		return attemptState.compareAndSet(RUNNING, COMMITTING);
	}

	/**
	 * Is this transaction allowed to wound (= request the abort of) the lock holder 'other'?
	 * FAVOR_OLD: older (smaller timestamp) wins. FAVOR_YOUNG: younger (larger timestamp) wins.
	 */
	public boolean hasPriorityOver(Transaction other) {
		if (LockingTable.strategy == LockingTable.WOUND_WAIT_FAVOR_OLD) {
			return this.timestamp < other.timestamp;
		} else if (LockingTable.strategy == LockingTable.WOUND_WAIT_FAVOR_YOUNG) {
			return this.timestamp > other.timestamp;
		}
		return false;
	}

	public boolean begin_of_transaction() {
		//clear just in case there are locks remaining from last execution attemp
		myReadLocks.clear();
		myWriteLocks.clear();
		isRolledBack.set(false);
		attemptState.set(RUNNING);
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
