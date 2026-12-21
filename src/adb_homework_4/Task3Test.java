package adb_homework_4;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Correctness tests for Task 3 (atomic lock acquisition). Run: java adb_homework_4.Task3Test [iterations]
 *
 * Test 1 (deterministic): two writers want the same two tuples in opposite order. With the lock-one-at-a-time protocol of Task 1 this
 *   deadlocks; with atomic acquisition both must commit, for every wait strategy.
 * Test 2 (randomised stress): small table => many conflicts. 8 writers (+ reader), every wait strategy, READ_COMMITTED and REPEATABLE_READ.
 *   Every run must terminate and Harness.verify() must return OK (all committed once, no leaked permits, final state == serial
 *   execution in commit order, no leaked update, no anomaly seen by the reader).
 */
public class Task3Test {
	static int failures = 0;

	static void check(boolean ok, String msg) {
		if (!ok) {
			failures++;
			Task2Test.REAL_OUT.println("   FAIL: " + msg);
		}
	}

	static void configure(int tasks, int queries, int tuples, long seed) {
		Task2Test.configure(LockingTable.ATOMIC_LOCKS, tasks, queries, tuples, seed);
	}

	static void oppositeOrder(String wait, int iterations) throws Exception {
		int ok = 0, failedAttempts = 0, maxFailed = 0;
		for (int it = 0; it < iterations; it++) {
			System.setOut(Task2Test.NO_OUT);
			WaitStrategy.select(wait, -1, -1);
			configure(2, 2, 4, it);
			LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
			table.myWriter[0] = new Writer(0, table, new int[] { 1, 2 });
			table.myWriter[1] = new Writer(1, table, new int[] { 2, 1 });
			ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(2);
			final CountDownLatch gate = new CountDownLatch(1);
			for (final Writer w : table.myWriter) {
				ex.execute(() -> { try { gate.await(); } catch (InterruptedException e) { return; } w.run(); });
			}
			gate.countDown();
			ex.shutdown();
			boolean terminated = ex.awaitTermination(20, TimeUnit.SECONDS);
			System.setOut(Task2Test.REAL_OUT);
			if (!terminated) {
				check(false, wait + ": iteration " + it + " did not terminate (livelock?)");
				Runtime.getRuntime().halt(2);
			}
			String v = Harness.verify(table, null, LockingTable.REPEATABLE_READ);
			check(v.equals("OK"), wait + " iteration " + it + ": " + v);
			if (v.equals("OK")) ok++;
			for (Writer w : table.myWriter) { failedAttempts += w.restarts; maxFailed = Math.max(maxFailed, w.restarts); }
		}
		Task2Test.REAL_OUT.println("Test 1: opposite lock order, atomic acquisition, wait=" + wait + ": " + ok + "/" + iterations
				+ " runs finished with a correct final state, failed attempts in total " + failedAttempts + " (max " + maxFailed + " for one writer)");
	}

	static void stress(String wait, int level, boolean withReader, int iterations) throws Exception {
		int ok = 0, failed = 0, maxFailed = 0;
		for (int it = 0; it < iterations; it++) {
			System.setOut(Task2Test.NO_OUT);
			WaitStrategy.select(wait, -1, -1);
			final int tasks = 8;
			configure(tasks, 20, 150, 2000 + it);
			/* A reader that runs back to back on this tiny table (one execution takes ~4 microseconds) almost always holds a read lock on one of
			 * the 20 tuples a writer needs, so with REPEATABLE_READ the writers would starve (see starvationDemo()). To test correctness we leave gaps. */
			Reader.pauseBetweenExecutionsMs = (withReader && level == LockingTable.REPEATABLE_READ) ? 2 : 0;
			LockingTable table = new LockingTable(level);
			table.runReader = false;
			ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(tasks + 1);// all writers + reader run concurrently
			Reader r = withReader ? new Reader(table) : null;
			if (r != null) ex.execute(r);
			table.startWriters(ex);
			boolean terminated = ex.awaitTermination(60, TimeUnit.SECONDS);
			System.setOut(Task2Test.REAL_OUT);
			if (!terminated) {
				check(false, "stress iteration " + it + " (wait " + wait + ", level " + level + ", reader " + withReader + ") did not terminate, finished " + table.tasksFinished.get() + "/" + tasks);
				for (Writer w : table.myWriter) {
					Task2Test.REAL_OUT.println("      writer " + w.task + ": committed=" + w.comitted.get() + " failed attempts=" + w.restarts + " locksHeld=" + w.myWriteLocks.size());
				}
				if (r != null) Task2Test.REAL_OUT.println("      reader: executions=" + r.numExecutions);
				Runtime.getRuntime().halt(2);
			}
			String v = Harness.verify(table, r, level);
			check(v.equals("OK"), "stress iteration " + it + " (" + wait + "): " + v);
			if (v.equals("OK")) ok++;
			for (Writer w : table.myWriter) { failed += w.restarts; maxFailed = Math.max(maxFailed, w.restarts); }
		}
		Reader.pauseBetweenExecutionsMs = 0;
		Task2Test.REAL_OUT.println("Test 2: stress wait=" + wait + " level=" + LockingTable.LOCK_LEVEL_NAMES[level] + " reader=" + withReader
				+ (withReader && level == LockingTable.REPEATABLE_READ ? " (reader pauses 2 ms between executions)" : "") + ": " + ok + "/" + iterations + " correct, failed attempts=" + failed + " (max " + maxFailed + " for one writer)");
	}

	/**
	 * Demonstration (not pass/fail): REPEATABLE_READ reader running back to back on a tiny table. A writer needs ALL its tuples free at the
	 * same moment, but the reader almost always holds a read lock on one of them. The writer can only succeed in a rare gap, so how
	 * OFTEN it retries matters: a long backoff (exp) lets it miss the gaps.
	 */
	static void starvationDemo(String wait) throws Exception {
		System.setOut(Task2Test.NO_OUT);
		WaitStrategy.select(wait, -1, -1);
		Reader.pauseBetweenExecutionsMs = 0;
		configure(8, 20, 150, 2000);
		LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
		table.runReader = false;
		ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(9);
		Reader r = new Reader(table);
		ex.execute(r);
		table.startWriters(ex);
		Thread.sleep(10000);
		int finished = table.tasksFinished.get(), maxFailed = 0;
		for (Writer w : table.myWriter) maxFailed = Math.max(maxFailed, w.restarts);
		System.setErr(Task2Test.NO_OUT);
		ex.shutdownNow();
		Thread.sleep(500);
		table.tasksFinished.set(LockingTable.numTasks);//lets the reader stop
		ex.awaitTermination(10, TimeUnit.SECONDS);
		System.setErr(Task2Test.REAL_ERR);
		System.setOut(Task2Test.REAL_OUT);
		Task2Test.REAL_OUT.println("Test 3 (starvation demo): atomic, wait=" + wait + ", REPEATABLE_READ, reader back to back, 150 tuples, 8 writers x 20 updates, 10 s: "
				+ finished + "/8 writers finished, max failed attempts of one writer = " + maxFailed);
	}

	public static void main(String[] args) throws Exception {
		int iterations = args.length > 0 ? Integer.parseInt(args[0]) : 4;
		for (String wait : WaitStrategy.NAMES) {
			oppositeOrder(wait, 100);
		}
		for (String wait : WaitStrategy.NAMES) {
			for (int level : new int[] { LockingTable.READ_COMMITED, LockingTable.REPEATABLE_READ }) {
				for (boolean reader : new boolean[] { false, true }) {
					stress(wait, level, reader, iterations);
				}
			}
		}
		for (String wait : WaitStrategy.NAMES) {
			starvationDemo(wait);
		}
		Task2Test.REAL_OUT.println(failures == 0 ? "ALL TESTS PASSED" : ("TESTS FAILED: " + failures));
		System.exit(failures == 0 ? 0 : 1);
	}
}
