package adb_homework_4;

import java.util.ArrayList;

/**
 * Executes two (read only) full-table scans per transactions and checks whether it sees uncommitted changes.
 * In addition, it checks for non-repeatable reads.
 * Emulates some read workload on the table.
 * Measures throughput.
 * /**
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
*
 *
 */
public class Reader extends Transaction {
	public boolean displayErrors = false;
	final double[] repeatbale_read_checking;
	long start, stop, last_stop;
	int numExecutions = 0;
	ArrayList<UncommittedReads> un_commited = new ArrayList<UncommittedReads>();
	ArrayList<NonRepeatableReads> non_repeatable = new ArrayList<NonRepeatableReads>();
	
	final LockingTable table;
	
	public Reader(LockingTable t){
		this.table = t;
		this.repeatbale_read_checking = new double[table.numTuples];
	}
	
	/** Task 2: number of aborted (and restarted) attempts of this reader. */
	int aborts = 0;
	/** Only for tests: pause between two executions (default 0 = starter behaviour, the reader runs back to back). */
	static int pauseBetweenExecutionsMs = 0;
	/** Task 2: while an attempt runs, the read locks of tuples [heldFrom, heldTo) are held (tuples are locked and released in ascending order). */
	private int heldFrom = 0, heldTo = 0;

	/**
	 * Task 2: one execution (= double scan) with timestamp-based deadlock avoidance.
	 * The execution gets ONE timestamp that it keeps over all its restarts.
	 * @return false if the execution was dropped because all writers have finished meanwhile.
	 */
	private boolean executeWithDeadlockAvoidance() {
		final long ts = table.nextTimestamp();
		while(table.tasksFinished.get()!=LockingTable.numTasks) {
			this.timestamp = ts;
			begin_of_transaction();
			boolean done = (table.isolationLevel == LockingTable.REPEATABLE_READ) ? read_repeatable_ts() : read_commited_ts();
			if(done) {
				return true;
			}
			aborts++;
		}
		return false;
	}

	/**
	 * Repeatable read with wound-wait. First scan = growing phase: take read locks in ascending order. When all are held the reader
	 * is at its lock point (a consistent snapshot); that is its commit point. The second scan only reads and releases locks, it never
	 * waits, so it cannot be part of a deadlock cycle and ignores abort requests.
	 */
	private boolean read_repeatable_ts() {
		final int n = table.numTuples;
		heldFrom = 0;
		heldTo = 0;
		for(int tid=0;tid<n;tid++) {
			if(!table.getReadLockTS(tid, this)) {
				rollback();
				return false;
			}
			heldTo = tid+1;
			check_query_1(tid);
		}
		if(!tryEnterCommit()) {
			rollback();
			return false;
		}
		for(int tid=0;tid<n;tid++) {
			check_query_2(tid);
			table.releaseReadLockTS(tid);
			heldFrom = tid+1;
		}
		return true;
	}

	/**
	 * Read committed: at most ONE short read lock at a time, and never waits while holding a lock => cannot be in a deadlock cycle,
	 * so it needs neither owner bookkeeping nor aborts.
	 */
	private boolean read_commited_ts() {
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLockShort(tid);
			check_query_1(tid);
			table.releaseReadLock(tid);
		}
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLockShort(tid);
			check_query_2(tid);
			table.releaseReadLock(tid);
		}
		return true;
	}

	@Override
	public void run() {
		start = System.currentTimeMillis();
		last_stop = start;
		final boolean tsMode = LockingTable.timestampBased() && (table.isolationLevel == LockingTable.REPEATABLE_READ || table.isolationLevel == LockingTable.READ_COMMITED);
		while(table.tasksFinished.get()!=LockingTable.numTasks) {// runs until last Writer task is done. Objective is to execute as many loops as possible.
			if(tsMode) {
				if(!executeWithDeadlockAvoidance()) {
					return;//all writers finished while this execution was restarting: drop it
				}
			}else if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
				// (1) Exclusively lock the table
				table.getTableLock();
				//(2) Do the work
				read();
				table.releaseTableLock();
			}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
				read_repeatable();
			}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
				read_commited();
			}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
				read();// We do not need locks here.
			}else{
				System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
				return;
			}
			// Fix of the starter code: getReadLock() stores every tuple id in myReadLocks (5M Integers per scan), but nothing ever cleared the list
			// => the heap fills up after ~20 executions (OutOfMemoryError). All read locks are released at this point, so clear it.
			myReadLocks.clear();
			stop = System.currentTimeMillis();
			
			// Print statistics
			System.out.println("Reader finished query "+(numExecutions++)+" needed "+(stop-last_stop)+ " avg run time is "+(stop-start)/(long)numExecutions);
			if(!un_commited.isEmpty()) {
				if(table.isolationLevel <= LockingTable.READ_UN_COMMITED)
					System.out.println("Found un_commited data "+this.un_commited.size()+ " [OK for this level]");
				else
					System.err.println("Found un_commited data "+this.un_commited.size());
			}
			if(!non_repeatable.isEmpty()) {
				if(table.isolationLevel < LockingTable.REPEATABLE_READ)
					System.out.println("Found non_repeatable reads "+this.non_repeatable.size()+ " [OK for this level]");
				else
					System.err.println("Found non_repeatable reads "+this.non_repeatable.size());
			}
			if(pauseBetweenExecutionsMs > 0) {
				try { Thread.sleep(pauseBetweenExecutionsMs); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
			}
		}
	}

	void read_commited() {
		//first full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLock(tid, this);
			check_query_1(tid);
			table.releaseReadLock(tid);
		}
		
		//second full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLock(tid, this);
			check_query_2(tid);
			table.releaseReadLock(tid);
		}
	}

	void read_repeatable() {
		//first full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLock(tid, this);
			check_query_1(tid);
		}
		
		//second full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			check_query_2(tid);
			table.releaseReadLock(tid);
		}
	}

	/**
	 * Only checks whether the current tuples contains uncommitted changes. Also stores the current value, to check for non-repeatable reads in the 2nd query.
	 * @param tid
	 */
	void check_query_1(final int tid) {
		double[] tuple = table.getTuple(tid);
		
		double check = tuple[LockingTable.DATA_VALUE];
		repeatbale_read_checking[tid] = check;
		int modified_by = (int) tuple[LockingTable.MODIFIED_BY];
		if(modified_by != LockingTable.NOT_MODIFIED) {
			if(!table.myWriter[modified_by].comitted.get()) {
				if(displayErrors) System.err.println("Seeing non comitted values of task "+modified_by +" at "+tid);
				this.un_commited.add(new UncommittedReads(numExecutions, tid, modified_by));
			}
		}
	}
	
	/**
	 * Checks for uncommitted data and non-repeatable reads
	 */
	private void check_query_2(final int tid) {
		double[] tuple = table.getTuple(tid);
		
		double check = tuple[LockingTable.DATA_VALUE];
		if(check != repeatbale_read_checking[tid]){
			if(displayErrors) System.err.println("Found non-repeatable read at "+tid+ " issued by "+ tuple[LockingTable.MODIFIED_BY]);
			this.non_repeatable.add(new NonRepeatableReads(numExecutions, tid));
		}
		int modified_by = (int) tuple[LockingTable.MODIFIED_BY];
		if(modified_by != LockingTable.NOT_MODIFIED) {
			if(!table.myWriter[modified_by].comitted.get()) {
				if(displayErrors) System.err.println("Seeing non comitted values of task "+modified_by +" at "+tid);
				this.un_commited.add(new UncommittedReads(numExecutions, tid, modified_by));
			}
		}
	}
	
	private void read() {
		//first full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			check_query_1(tid);
		}
		
		//second full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			check_query_2(tid);
		}
	}

	class UncommittedReads{
		final int num_executions, tid, modified_by;
		
		public UncommittedReads(int num_executions, int tid, int modified_by) {
			this.tid = tid;
			this.num_executions = num_executions;
			this.modified_by = modified_by;
		}
		public String toString() {
			return "Seeing non comitted values of task \"+modified_by +\" at \"+tid";
		}
	}
	
	class NonRepeatableReads{
		final int num_executions, tid;
		
		public NonRepeatableReads(int num_executions, int tid) {
			this.tid = tid;
			this.num_executions = num_executions;
		}
		public String toString() {
			return "Found non-repeatable read at "+tid;
		}
	}

	@Override
	public boolean rollback() {
		if(!myWriteLocks.isEmpty()) {
			System.err.println("rollback(): Readers should not holds write locks");
		}
		if(LockingTable.timestampBased()) {
			//Task 2: the reader does not modify anything, so aborting = releasing the read locks it still holds. Clear owner marks first.
			for(int tid=heldFrom;tid<heldTo;tid++) {
				this.table.releaseReadLockTS(tid);
			}
			heldFrom = heldTo = 0;
			this.isRolledBack.set(true);
			return true;
		}
		for(int tid_locked : myReadLocks) {
			this.table.releaseReadLock(tid_locked);
		}
		return true;
	}
}