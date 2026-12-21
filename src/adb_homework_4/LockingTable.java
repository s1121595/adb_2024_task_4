package adb_homework_4;

import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * 
 * @author Martin Schaeler martin.schaeler@kit.edu
 * 
# Permission is hereby granted, free of charge, to any person obtaining a copy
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

public class LockingTable {
	/** Number of Writer tasks updating the DB concurrently. */
	static int numTasks			= 10;
	/** Number of update statements per tasks. */
	static int numQueriesPerTask 	= 100;
	/**
	 * These are the transactions issuing only write locks.
	 */
	final Writer[] myWriter;
	static final int THOUSAND = 1000;
	/** Parameter scaling the write cost in update()*/
	static final long ADDITIONAL_WRITE_COST = 10;

	/* ******************** Homework 4, Task 2: deadlock avoidance settings (defaults = starter behaviour) ******************** */
	/** No deadlock handling: exactly the starter code behaviour (Task 1). */
	static final int NONE = 0;
	/** Wound-wait, favour OLD transactions: an older requester aborts a younger lock holder; a younger requester waits. */
	static final int WOUND_WAIT_FAVOR_OLD = 1;
	/** Favour YOUNG transactions: a younger requester aborts an older lock holder; an older requester waits. */
	static final int WOUND_WAIT_FAVOR_YOUNG = 2;
	/** Task 3: atomic lock acquisition. A writer takes all its locks with non-blocking tryAcquire BEFORE it modifies anything; if one
	 * is not available it releases what it has, sleeps (see WaitStrategy) and retries. It never waits while holding a lock => no deadlock. */
	static final int ATOMIC_LOCKS = 3;
	static final String[] STRATEGY_NAMES = {"none", "old", "young", "atomic"};
	/** true for the two timestamp based variants of Task 2 (they need owner marks and abort flags). */
	static boolean timestampBased() {
		return strategy == WOUND_WAIT_FAVOR_OLD || strategy == WOUND_WAIT_FAVOR_YOUNG;
	}
	/** Which strategy to use. Must be set before the writers/reader are started. */
	static int strategy = NONE;
	/** Does an aborted writer keep its timestamp when restarted? true = yes (default, both variants). See Writer.runWithDeadlockAvoidance(). */
	static boolean keepTimestampOnRestart = true;
	/** A waiting transaction re-checks (abort request, who holds the lock) at least every POLL_MS milliseconds. */
	static long POLL_MS = 2;
	/** Aborted writers sleep a random time in [0, restartBackoffMaxMs] ms before restarting (avoids dueling restarts). */
	static int restartBackoffMaxMs = 2;
	/** Table size (instance field numTuples is initialised from it) and seed; the defaults are those of the starter code. */
	static int defaultNumTuples = 5*THOUSAND*THOUSAND;
	static long seed = 123456;

	Random rand = new Random(seed);
	int numTuples = defaultNumTuples;
	/** maximum value of data_value attribute*/
	double maxValue = 50.0f;
	/**
	 * Counts the number of finished tasks. Needs to be atomic, since multiple tasks may write to it concurrently..
	 */
	AtomicInteger tasksFinished;
	public static final int NOT_MODIFIED = -1;
	
	/** Shall we start the reader task?*/
	boolean runReader = true;
	/** Shall we start the writer task?*/
	boolean runWriter = true;
	
	/******************* Begin Table and pseudo schema ********************/
	/**
	 * tableData[tid] gives me the tid'th tuple.
	 * Each tuple has three attributes. You can access them via:  table_data[tid][data_id] etc.
	 */
	private double[][] tableData;
	/**  Attribute offset of DATA_ID in tuple, i.e., use tuple[DATA_ID]	 */
	static final int DATA_ID 		= 0;
	/**  Attribute offset of DATA_VALUE in tuple, i.e., use tuple[DATA_VALUE]	 */
	static final int DATA_VALUE 	= 1;
	/**  Attribute offset of MODIFIED_BY in tuple, i.e., use tuple[MODIFIED_BY]	 */
	static final int MODIFIED_BY 	= 2;
	
	/******************* Begin SQL isolation levels ********************/
	
	/** Definition according to SQL standard: No Islation */
	static final int READ_UN_COMMITED	= 0;
	/** Definition according to SQL standard:  Nonrepeatable reads and phantom reads possible*/
	static final int READ_COMMITED	 	= READ_UN_COMMITED+1;
	/** Definition according to SQL standard phantom reads possible*/
	static final int REPEATABLE_READ	= READ_COMMITED+1;
	/** enforce serial execution: no anomaly possible */
	static final int USE_TABLE_LOCKS 	= REPEATABLE_READ+1;

	final int isolationLevel;
	static final String[] LOCK_LEVEL_NAMES = {"READ_UN_COMMITED",  "READ_COMMITED" , "REPEATABLE_READ" , "SERIAL"};
	//static final long ADDTIONAL_QUERY_COST = 1;//For Thread.sleep()
	
	/******************* Begin locking stuff ********************/
	
	/** Read/Write lock for each tuple. Use functions getReadLock(), getWriteLock, releaseReadLock, releaseWriteLock */
	private final Semaphore rowLocks[];
	/** Table lock for serial execution. */
	private final Semaphore table_lock = new Semaphore(1, true);//only one Table can access, FIFO guarantee.
	long TIME_OUT = 5;//seconds

	/** Task 2: who holds the write lock of a tuple (null = nobody). Only allocated if strategy != NONE. */
	private AtomicReferenceArray<Transaction> writeOwner;
	/** Task 2: who holds a read lock of a tuple. Only valid because there is a single Reader transaction. Only allocated if strategy != NONE. */
	private AtomicReferenceArray<Transaction> readOwner;
	/** Task 2: source of unique timestamps (smaller = older). */
	final AtomicLong timestampCounter = new AtomicLong(0);
	/** Task 2: commit order of the writers. Strict 2PL => commit order is a valid serialisation order (used by the tests). */
	final AtomicLong commitCounter = new AtomicLong(0);

	public LockingTable(final int isolation_level){
		System.out.println("Creating Table with isolation level "+LOCK_LEVEL_NAMES[isolation_level] +" with "+numTuples+" tuples");
		this.isolationLevel = isolation_level;
		this.tasksFinished 	= new AtomicInteger(0);
		this.myWriter 		= new Writer[numTasks];
		
		this.tableData 		= new double[numTuples][3];	//three attributes
		this.rowLocks 		= new Semaphore[numTuples];	//one for each tuple
		if(timestampBased()) {
			this.writeOwner = new AtomicReferenceArray<Transaction>(numTuples);
			this.readOwner  = new AtomicReferenceArray<Transaction>(numTuples);
		}

		System.out.print("Creating DB ");
		//insert data and prepare locks
		for(int i=0;i<numTuples;i++){
			this.tableData[i][DATA_ID] 		= i;							//set key 
			this.tableData[i][DATA_VALUE] 	= rand.nextDouble()*maxValue;	//some value
			this.tableData[i][MODIFIED_BY] 	= NOT_MODIFIED;					//no one modified me
			
			//also create locking stuff
			this.rowLocks[i] = new Semaphore(numTasks, true);//they all can read concurrently requiring one permit. A write, however, requires *all* permits.
		}
		System.out.println("[DONE]");
	}
	
	void startWriters(ThreadPoolExecutor executor) {
		//create them
		for(int i=0;i<numTasks;i++) {
			myWriter[i] = new Writer(i, this); 
		}
	
		//start them
		for(Writer task : myWriter) {
			System.out.println("Starting "+task);
			executor.execute((Runnable) task);
		}
		executor.shutdown();
	}
	
	/**
	 * Call this to start the experiment.
	 */
	public void run() {		
		if(runReader==false) {
			System.out.println("Not running reader");
		}
		if(runWriter==false) {
			System.out.println("Not running writers");
		}		
		//Execute tasks
		ThreadPoolExecutor executor = 
				  (ThreadPoolExecutor) Executors.newFixedThreadPool(numTasks);
		
		if(runReader) {
			Reader r = new Reader(this);   
			executor.execute((Runnable) r);
		}
		
		if(runWriter) {
			startWriters(executor);
		}
		
		double start, stop;
		start = System.currentTimeMillis();
		
		//wait for the tasks to finish
		while(!executor.isTerminated()) {
			try {
				Thread.sleep(100);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
		stop = System.currentTimeMillis();
		System.out.println("[DONE] Task execution after roughly "+(stop-start)+" ms finished: "+tasksFinished+" of "+numTasks);
	}
	
	public static void main(String[] args){
		//Config the infrastructure
		int isolation_level;
		//isolation_level = USE_TABLE_LOCKS;
		isolation_level = REPEATABLE_READ;
		//isolation_level = READ_COMMITED;
		//isolation_level = READ_UN_COMMITED;
		LockingTable.numTasks = 10;// On my machine 10 tasks is enough plenty of deadlocks for REPEATABLE_READ isolation level. XXX-set it before creating LockingTable
		
		//Create DB
		LockingTable b = new LockingTable(isolation_level);

		//Parameters relevant for experimentation
		//b.run_reader = false;//set it to true if you want only writers to start.
		b.run();
	}

	/**
	 * Only for reading. Do not modify the tuple. 
	 * It will be visible in the table without any isolation level guarantees. 
	 * For writing to a tuple call update();
	 * @param tid
	 * @return
	 */
	public double[] getTuple(final int tid) {
		return this.tableData[tid];
	}

	/**
	 * Use this method to update a tuple. It sleeps after the actual write to emulate that writing usually is costly.
	 * @param tid
	 * @param task
	 * @param new_value
	 * @return before image of the modified tuple
	 */
	public double[] update(final int tid, final int task, final double new_value) {
		double[] tuple = this.tableData[tid];
		double[] beforeImage = new double[tuple.length]; 
		System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);//copy tuple into beforeImage
		tuple[MODIFIED_BY] = task;
		tuple[DATA_VALUE]  = new_value;
		try {
			Thread.sleep(ADDITIONAL_WRITE_COST);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
		return beforeImage;
	}
	
	/**
	 * Call this in rollback to restore the old values of a tuple. 
	 * Note, we assume that you hold a write lock on this tuple, or no locking is required. 
	 * @param beforeImage
	 * @param tid
	 */
	public void restoreOldTupleValues(double[] beforeImage, int tid) {
		double[] tuple = this.tableData[tid];
		System.arraycopy(beforeImage, 0, tuple, 0, tuple.length);//copy beforeImage into tuple
	}
	
	/**
	 * Exclusively lock the table. Do not forget to release this lock. There is no check for row locks. So, do not mix the isolation levels.
	 */
	public void getTableLock() {
		this.table_lock.acquireUninterruptibly();
	}
	
	public void releaseTableLock() {
		this.table_lock.release();
	}
	
	/**
	 * Get a non exclusive lock on this tuple. It uses one permit of the Semaphore. 
	 * The calling Thread notifies you every TIME_OUT seconds when it is still waiting.
	 * @param tid
	 */
	public void getReadLock(final int tid, Transaction t){
		//try as long as we get this permit nd report every time_out second that I am still waiting
		try {
			while(!this.rowLocks[tid].tryAcquire(TIME_OUT, java.util.concurrent.TimeUnit.SECONDS)) {
				System.out.println(t.toString()+" Waiting for read lock of tuple "+tid+ " Deadlock?");
			}
			t.readLockGranted(tid);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	/**
	 * Get an exclusive lock, by using all permits.
	 * The calling Thread notifies you every TIME_OUT seconds when it is still waiting.
	 * @param tid
	 */
	public void getWriteLock(final int tid,  Transaction t){
		try {
			while(!this.rowLocks[tid].tryAcquire(numTasks,TIME_OUT, java.util.concurrent.TimeUnit.SECONDS)) {
				System.out.println(t.toString()+" Waiting for write lock of tuple "+tid+ " Deadlock?");
			}
			t.writeLockGranted(tid);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	/**
	 * Release a non exclusive lock on this tuple.
	 * @param tid
	 */
	public void releaseReadLock(final int tid){
		this.rowLocks[tid].release();
	}
	
	/**
	 * Release an exclusive lock, by giving back all permits.
	 * @param tid
	 */
	public void releaseWriteLock(final int tid){
		this.rowLocks[tid].release(numTasks);
	}
	
	//You can play with these functions, but be careful. 
	void upgrateReadToWriteLock(final int tid){
		try {
			Semaphore s = this.rowLocks[tid];
			if(s.availablePermits()==numTasks) {
				System.err.println("I am sure you have no read lock on this tuple "+tid);
			}
			s.acquire(numTasks-1);//-1 Because we already use one permit for the read lock
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	void downgrateWriteToReadLock(final int tid){
		Semaphore s = this.rowLocks[tid];
		if(s.availablePermits()!=0) {
			System.err.println("There are permits left. So, no one has an exclusive lock "+tid);
		}
		s.release(numTasks-1);//we keep one permit, i.e., a read lock preventing anybody from getting an exclusive lock on this tuple
	}

	/* ************************************************************************************************
	 * Homework 4, Task 2: timestamp-based deadlock avoidance (wound-wait). The methods above are untouched.
	 *
	 * Rule (see Transaction.hasPriorityOver): a transaction that cannot get a lock looks at the lock holder.
	 *  - it has priority over the holder -> it "wounds" the holder, i.e., sets the holder's abort flag, and keeps waiting;
	 *  - otherwise it simply waits.
	 * All waiting therefore goes in ONE direction of the timestamp order (younger waits for older for FAVOR_OLD, the
	 * opposite for FAVOR_YOUNG), so a cycle of waiting transactions cannot exist => no deadlock.
	 * A wounded transaction aborts cooperatively: it checks its flag whenever it requests a lock and every POLL_MS while
	 * waiting, then it restores its before images, clears the owner marks and releases all its locks (Writer.rollback()).
	 * ************************************************************************************************/

	/** @return a new unique timestamp (smaller = older) */
	long nextTimestamp() {
		return timestampCounter.incrementAndGet();
	}

	/**
	 * Get the exclusive lock of tuple tid for t using the deadlock avoidance strategy.
	 * @return true if the lock was granted (it is then registered in t.myWriteLocks and in writeOwner);
	 *         false if t was asked to abort while waiting. Then nothing was acquired for this tuple.
	 *         Note: even if true is returned, t may have been wounded meanwhile. The caller must check t.abortRequested().
	 */
	public boolean getWriteLockTS(final int tid, final Transaction t) {
		final Semaphore s = this.rowLocks[tid];
		if(s.tryAcquire(numTasks)) {//fast path: lock is free
			grantWrite(tid, t);
			return true;
		}
		try {
			while(true) {
				if(t.abortRequested()) {
					return false;
				}
				// Who is in our way? A writer (writeOwner) or the reader holding a read permit (readOwner). Re-read it in every round: it may change.
				Transaction holder = this.writeOwner.get(tid);
				if(holder == null) {
					holder = this.readOwner.get(tid);
				}
				if(holder != null && holder != t && t.hasPriorityOver(holder)) {
					holder.requestAbort();//wound it, keep waiting until it released the lock
				}
				if(s.tryAcquire(numTasks, POLL_MS, TimeUnit.MILLISECONDS)) {
					grantWrite(tid, t);
					return true;
				}
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return false;
		}
	}

	private void grantWrite(final int tid, final Transaction t) {
		this.writeOwner.set(tid, t);//we hold all permits, so nobody else writes this entry now
		t.writeLockGranted(tid);
	}

	/**
	 * Get a read lock (1 permit) of tuple tid for t using the deadlock avoidance strategy. Same contract as getWriteLockTS().
	 * Only one reader transaction exists, so a single readOwner entry per tuple suffices.
	 */
	public boolean getReadLockTS(final int tid, final Transaction t) {
		final Semaphore s = this.rowLocks[tid];
		if(s.tryAcquire()) {
			this.readOwner.set(tid, t);
			return true;
		}
		try {
			while(true) {
				if(t.abortRequested()) {
					return false;
				}
				Transaction holder = this.writeOwner.get(tid);
				if(holder != null && holder != t && t.hasPriorityOver(holder)) {
					holder.requestAbort();
				}
				if(s.tryAcquire(1, POLL_MS, TimeUnit.MILLISECONDS)) {
					this.readOwner.set(tid, t);
					return true;
				}
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return false;
		}
	}

	/** Short read lock without owner bookkeeping, for READ_COMMITTED readers: they never wait while holding a lock, so they cannot be part of a deadlock cycle. */
	public void getReadLockShort(final int tid) {
		this.rowLocks[tid].acquireUninterruptibly();
	}

	/**
	 * Task 3: try to get the exclusive lock of tuple tid without ever waiting. A semaphore tryAcquire(n) either gets all n permits
	 * immediately or none of them. If it succeeds the lock is registered in t.myWriteLocks.
	 */
	public boolean tryGetWriteLock(final int tid, final Transaction t) {
		if(this.rowLocks[tid].tryAcquire(numTasks)) {
			t.writeLockGranted(tid);
			return true;
		}
		return false;
	}
	
	/** Release a write lock. The owner mark is cleared BEFORE the permits are returned. Otherwise it could erase the mark of the next owner. */
	public void releaseWriteLockTS(final int tid) {
		this.writeOwner.set(tid, null);
		this.releaseWriteLock(tid);
	}

	/** Release a read lock acquired with getReadLockTS(). Owner mark is cleared first (same reason as above). */
	public void releaseReadLockTS(final int tid) {
		this.readOwner.set(tid, null);
		this.releaseReadLock(tid);
	}

	/**
	 * For tests: number of tuples whose lock is not completely free (missing permits = leaked lock) or that still have an owner mark.
	 * Only call when no transaction is running.
	 */
	int countLeakedLocks() {
		int leaked = 0;
		for(int i=0;i<numTuples;i++) {
			boolean bad = rowLocks[i].availablePermits() != numTasks;
			if(writeOwner != null && (writeOwner.get(i) != null || readOwner.get(i) != null)) {
				bad = true;
			}
			if(bad) leaked++;
		}
		return leaked;
	}
}
