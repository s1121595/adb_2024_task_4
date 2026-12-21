package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This is simply a task attempting to hold many write locks for long time and updating major parts of the database.
 * @author Martin Schaeler martin.schaeler@kit.edu
 *
 *# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
# THE SOFTWARE.
 */
public class Writer extends Transaction  {
	final int task;
	/**
	 * Contains the id's of the tuples that shall be updated.
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	final int[] ids_to_update;
	/** Indicates whether the results of this transaction should be visible already. Is only used for checking by the reader.*/
	final public AtomicBoolean comitted = new AtomicBoolean(false); 
	final LockingTable table;
	final ArrayList<double[]> beforeImages= new ArrayList<double[]>();
	/** Task 2: value written to ids_to_update[i] by the latest attempt. After the commit these are the committed values (used by the tests). */
	final double[] writtenValues;
	/** Task 2: position of this writer's commit in the global commit order, -1 = not committed (yet). */
	volatile long commitSeq = -1;

	/**
	 *
	 * @param id - some unique id
	 * @param t  - which table to we write to?
	 */
	public Writer(int id, LockingTable t){
		this.task  = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		this.writtenValues = new double[this.ids_to_update.length];
		getTuplesForUpdate();
	}

	/** Task 2 (tests): writer with explicitly given tuple ids (no duplicates!), e.g., to build a deterministic deadlock situation. */
	public Writer(int id, LockingTable t, int[] ids){
		this.task  = id;
		this.table = t;
		this.ids_to_update = ids.clone();
		this.writtenValues = new double[this.ids_to_update.length];
	}
	
	/**
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	private void getTuplesForUpdate() {
		for(int q=0;q<ids_to_update.length;q++) { 
			int id;
			while(contains((id = table.rand.nextInt(table.numTuples)),this.ids_to_update));
			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int[] array) {
		for(int v : array ) {
			if(v==id) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Task 2: row-lock based levels with a deadlock avoidance strategy. All other cases behave like the starter code.
	 */
	private void runWithDeadlockAvoidance() {
		boolean firstAttempt = true;
		while(!Thread.currentThread().isInterrupted()) {
			/* Timestamp policy: a restarted writer KEEPS its timestamp (both variants).
			 * - It never changes the relative order of two live transactions, so "who wounds whom" stays a fixed total order => no livelock.
			 * - A fresh timestamp for FAVOR_YOUNG was tried: the restarted writer is then the youngest, wounds the other one, which restarts
			 *   even younger, ... (Task2Test "Test 0b": 0 of 3 runs finish, ~800 aborts for two 20 ms transactions).
			 * - FAVOR_OLD: a restarted writer only gets older relative to later arrivals, so it eventually is the oldest => no starvation.
			 * - FAVOR_YOUNG: the oldest writer has the lowest priority and may starve while younger transactions (e.g., back-to-back
			 *   reader executions) keep arriving. This is inherent to the variant (see Task2Test "Test 3" and Task 3 of the assignment). */
			if(firstAttempt || !LockingTable.keepTimestampOnRestart) {
				this.timestamp = table.nextTimestamp();
			}
			firstAttempt = false;
			begin_of_transaction();
			if(attemptUpdateTS()) {
				break;//committed
			}
			this.restarts++;
			int backoff = LockingTable.restartBackoffMaxMs;
			if(backoff > 0) {
				try {
					Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextInt(backoff+1));
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
		}
		System.out.println("Done task "+task+". I am finisher number "+table.tasksFinished.incrementAndGet()+" (restarts: "+restarts+")");
	}

	/**
	 * One attempt: growing phase (lock + update tuple by tuple), commit point, then release all locks (strict 2PL).
	 * @return true if committed, false if the attempt was aborted (rollback() is already done then)
	 */
	private boolean attemptUpdateTS() {
		for(int i=0;i<ids_to_update.length;i++) {
			final int tid = ids_to_update[i];
			if(!table.getWriteLockTS(tid, this) || abortRequested()) {
				rollback();//lock may or may not have been granted; it is registered in myWriteLocks if it was
				return false;
			}
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			beforeImages.add(table.update(tid, task, new_value));//before image index == lock index
			writtenValues[i] = new_value;
		}
		if(!tryEnterCommit()) {//compare-and-set: either we commit now or an abort was requested. Never both.
			rollback();
			return false;
		}
		// ---- commit point: from here on nobody can abort us ----
		commitSeq = table.commitCounter.incrementAndGet();//still holding all locks => same order as the serialisation order
		comitted.set(true);	// Needs to done before the locks are released
		for(int tid : myWriteLocks) {
			table.releaseWriteLockTS(tid);
		}
		return true;
	}

	/** Task 3: number of attempts that failed to get ALL locks (= restarts) and the time spent sleeping after them. */
	volatile long sleptNanos = 0;
	
	/**
	 * Task 3: atomic lock acquisition (atomic growing phase).
	 * (1) try to get ALL write locks without waiting; (2) if one is missing, release the ones we got (nothing was modified, so no
	 * rollback / before images needed), sleep according to the wait strategy and try again; (3) with all locks held, update, commit, release.
	 * We never wait for a lock while holding one => no wait-for cycle can contain a writer => no deadlock, and no transaction is ever aborted
	 * while it modifies data. The price: a writer needs ALL its tuples free at the same moment, and it may have to retry many times.
	 */
	private void runAtomic() {
		int failed = 0;
		while(!Thread.currentThread().isInterrupted()) {
			begin_of_transaction();
			boolean all = true;
			for(int tid : ids_to_update) {
				if(!table.tryGetWriteLock(tid, this)) {
					all = false;
					break;
				}
			}
			if(all) {
				break;//we hold every lock
			}
			for(int tid : myWriteLocks) {
				table.releaseWriteLock(tid);
			}
			myWriteLocks.clear();
			failed++;
			restarts = failed;
			long slept = WaitStrategy.sleep(failed);
			if(slept < 0) {
				return;//interrupted
			}
			sleptNanos += slept;
		}
		for(int i=0;i<ids_to_update.length;i++) {
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(ids_to_update[i], task, new_value);
			writtenValues[i] = new_value;
		}
		commitSeq = table.commitCounter.incrementAndGet();
		comitted.set(true);	// Needs to done before the locks are released
		for(int tid : myWriteLocks) {
			table.releaseWriteLock(tid);
		}
		System.out.println("Done task "+task+". I am finisher number "+table.tasksFinished.incrementAndGet()+" (failed attempts: "+restarts+")");
	}
	
	@Override
	public boolean begin_of_transaction() {
		beforeImages.clear();
		return super.begin_of_transaction();
	}

	@Override
	public void run() {
		if(LockingTable.timestampBased() && (table.isolationLevel == LockingTable.REPEATABLE_READ || table.isolationLevel == LockingTable.READ_COMMITED)) {
			runWithDeadlockAvoidance();
			return;
		}
		if(table.strategy == LockingTable.ATOMIC_LOCKS && (table.isolationLevel == LockingTable.REPEATABLE_READ || table.isolationLevel == LockingTable.READ_COMMITED)) {
			runAtomic();
			return;
		}
		if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();		// (1) Exclusively lock the table
			update();					// (2) Do the work
			comitted.set(true);			// Needs to done before the locks are released
			table.releaseTableLock();	// (3) Release the exclusive lock
		}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
			update_repeatable_read();
		}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
			update_read_commited();
		}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			update();
			comitted.set(true);
		}else{
			System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
			return;
		}
		
		System.out.println("Done task "+task+". I am finisher number "+table.tasksFinished.incrementAndGet());
	}

	void update_repeatable_read() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
		comitted.set(true);	// Needs to done before the locks are released
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
	}

	void update_read_commited() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
		comitted.set(true);	// Needs to done before first lock is released
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
	}
	
	/**
	 * Called if table.isolationLevel == LockingTable.USE_TABLE_LOCKS (after getting the table lock), or in case no locks are use at all (table.isolationLevel == LockingTable.READ_UN_COMMITED). 
	 */
	private void update() {
		for(int tid : ids_to_update) {
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
	}
	
	public String toString() {
		return "Task "+task +" updating "+ ( (ids_to_update.length < 10 ) ? Arrays.toString(ids_to_update) : "["+ids_to_update[0]+", "+ids_to_update[1]+", "+ids_to_update[2]+", ... ");
	}

	/**
	 * Undo the current attempt. Order matters: (1) restore the before images while we still hold the write locks,
	 * (2) only then give the locks back (clearing the owner mark first, see LockingTable.releaseWriteLockTS()).
	 * Index i of beforeImages belongs to myWriteLocks[i]. The most recently granted lock may not have an image yet
	 * (we were wounded before its update), so we restore only what exists but release every lock we hold.
	 */
	@Override
	public boolean rollback() {
		for(int i=this.beforeImages.size()-1;i>=0;i--) {
			this.table.restoreOldTupleValues(this.beforeImages.get(i), this.myWriteLocks.get(i));
		}
		for(int tid : this.myWriteLocks) {
			if(LockingTable.timestampBased()) {
				this.table.releaseWriteLockTS(tid);
			} else {
				this.table.releaseWriteLock(tid);
			}
		}
		for(int tid : myReadLocks) {
			this.table.releaseReadLock(tid);
		}
		this.beforeImages.clear();
		this.myWriteLocks.clear();
		this.myReadLocks.clear();
		this.isRolledBack.set(true);
		return true;
	}
}
