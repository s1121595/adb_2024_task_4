package adb_homework_4;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Correctness tests for Task 2 (wound-wait deadlock avoidance). Run: java adb_homework_4.Task2Test [iterations]
 *
 * Test 1 (deterministic): two writers lock the same two tuples in opposite order. Without a strategy this deadlocks
 *   (shown first). With either strategy both must commit and the final state must equal the serial execution.
 * Test 2 (randomised stress): tiny table => many conflicts. 8 writers (+ reader), both strategies, READ_COMMITTED and
 *   REPEATABLE_READ. Every run must terminate and Harness.verify() must return OK (all writers committed, all permits and
 *   owner marks returned, final state == serial execution in commit order, no leaked update of an aborted attempt, no anomaly seen by the reader).
 */
public class Task2Test {
	static final PrintStream REAL_OUT = System.out;
	static final PrintStream REAL_ERR = System.err;
	static final PrintStream NO_OUT = new PrintStream(new OutputStream() { public void write(int b) {} });
	static int failures = 0;

	static void check(boolean ok, String msg) {
		if (!ok) {
			failures++;
			REAL_OUT.println("   FAIL: " + msg);
		}
	}

	/** Does a restarted writer keep its timestamp? (default true for both variants, see Test 0b for why a fresh timestamp is a bad idea) */
	static boolean keepTs = true;

	static void configure(int strategy, int tasks, int queries, int tuples, long seed) {
		LockingTable.strategy = strategy;
		LockingTable.keepTimestampOnRestart = keepTs;
		LockingTable.numTasks = tasks;
		LockingTable.numQueriesPerTask = queries;
		LockingTable.defaultNumTuples = tuples;
		LockingTable.seed = seed;
	}

	/** Without any strategy, opposite lock order really deadlocks (so the scenario is meaningful). */
	static void baselineDeadlocks() throws Exception {
		int deadlocked = 0;
		final int runs = 3;
		for (int it = 0; it < runs; it++) {
			System.setOut(NO_OUT);
			configure(LockingTable.NONE, 2, 2, 4, it);
			LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
			table.myWriter[0] = new Writer(0, table, new int[] { 1, 2 });
			table.myWriter[1] = new Writer(1, table, new int[] { 2, 1 });
			final CountDownLatch gate = new CountDownLatch(1);
			for (final Writer w : table.myWriter) {
				Thread t = new Thread(() -> { try { gate.await(); } catch (InterruptedException e) { return; } w.run(); });
				t.setDaemon(true);
				t.start();
			}
			gate.countDown();
			Thread.sleep(1500); // both need ~20 ms
			System.setOut(REAL_OUT);
			if (table.tasksFinished.get() < 2) deadlocked++;
		}
		REAL_OUT.println("Test 0: baseline (no strategy), opposite lock order: deadlocked in " + deadlocked + " of " + runs + " runs");
		check(deadlocked >= 1, "scenario did not deadlock without a strategy, test is not meaningful");
	}

	/**
	 * Demonstration: FAVOR_YOUNG where a restarted writer takes a FRESH timestamp. The restarted writer is then the youngest,
	 * so it wounds the other one, which restarts with an even younger timestamp, and so on: livelock (the writers need ~20 ms per
	 * attempt but wound each other before that). Expected: (almost) no run finishes within the time limit.
	 */
	static void freshTimestampLivelock() throws Exception {
		int finishedRuns = 0, aborts = 0;
		final int runs = 3;
		for (int it = 0; it < runs; it++) {
			System.setOut(NO_OUT);
			keepTs = false;
			configure(LockingTable.WOUND_WAIT_FAVOR_YOUNG, 2, 2, 4, it);
			LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
			table.myWriter[0] = new Writer(0, table, new int[] { 1, 2 });
			table.myWriter[1] = new Writer(1, table, new int[] { 2, 1 });
			final CountDownLatch gate = new CountDownLatch(1);
			for (final Writer w : table.myWriter) {
				Thread t = new Thread(() -> { try { gate.await(); } catch (InterruptedException e) { return; } w.run(); });
				t.setDaemon(true);
				t.start();
			}
			gate.countDown();
			Thread.sleep(3000);
			System.setOut(REAL_OUT);
			if (table.tasksFinished.get() == 2) finishedRuns++;
			aborts += table.myWriter[0].restarts + table.myWriter[1].restarts;
			keepTs = true;
		}
		REAL_OUT.println("Test 0b: FAVOR_YOUNG with fresh timestamp on restart: " + finishedRuns + " of " + runs + " runs finished within 3 s, "
				+ aborts + " aborts (an attempt needs ~20 ms)");
	}

	/**
	 * Demonstration (not a pass/fail test): FAVOR_YOUNG, REPEATABLE_READ, a reader that runs back to back on a small table.
	 * Every reader execution is a new, younger transaction and wounds the writers it conflicts with, so the oldest writer
	 * is aborted again and again (starvation). This is what Task 3 (atomic lock acquisition) is about.
	 */
	static void starvationDemo() throws Exception {
		System.setOut(NO_OUT);
		Reader.pauseBetweenExecutionsMs = 0;
		configure(LockingTable.WOUND_WAIT_FAVOR_YOUNG, 8, 20, 150, 1001);
		LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
		table.runReader = false;
		ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(9);
		Reader r = new Reader(table);
		ex.execute(r);
		table.startWriters(ex);
		Thread.sleep(8000);
		int finished = table.tasksFinished.get(), maxRestarts = 0;
		for (Writer w : table.myWriter) maxRestarts = Math.max(maxRestarts, w.restarts);
		int execs = r.numExecutions;
		System.setErr(NO_OUT);//the interrupted writer prints a stack trace from LockingTable.update()
		ex.shutdownNow();//interrupts the starving writer(s); they bump tasksFinished on their way out
		Thread.sleep(500);
		table.tasksFinished.set(LockingTable.numTasks);//now the reader stops as well (it waits for tasksFinished == numTasks)
		ex.awaitTermination(10, TimeUnit.SECONDS);
		System.setErr(REAL_ERR);
		System.setOut(REAL_OUT);
		REAL_OUT.println("Test 3 (starvation demo): FAVOR_YOUNG, REPEATABLE_READ, 8 writers x 20 updates, reader back to back, 8 s: "
				+ finished + "/8 writers finished, max restarts of one writer = " + maxRestarts + ", reader executions = " + execs);
	}

	static void oppositeOrder(int strategy, int iterations) throws Exception {
		int aborts = 0, committedRuns = 0;
		for (int it = 0; it < iterations; it++) {
			System.setOut(NO_OUT);
			configure(strategy, 2, 2, 4, it);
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
			System.setOut(REAL_OUT);
			if (!terminated) {
				check(false, "iteration " + it + " did not terminate (deadlock/starvation)");
				Runtime.getRuntime().halt(2);
			}
			String v = Harness.verify(table, null, LockingTable.REPEATABLE_READ);
			check(v.equals("OK"), "iteration " + it + ": " + v);
			if (v.equals("OK")) committedRuns++;
			aborts += table.myWriter[0].restarts + table.myWriter[1].restarts;
		}
		REAL_OUT.println("Test 1: opposite lock order, strategy=" + LockingTable.STRATEGY_NAMES[strategy] + ": " + committedRuns + "/" + iterations
				+ " runs finished with a correct final state, " + aborts + " aborts in total (>0 shows that the conflict really occurred and was resolved by an abort)");
		check(aborts > 0, "no abort happened, the conflict was never exercised");
	}

	static void stress(int strategy, int level, boolean withReader, int iterations) throws Exception {
		int ok = 0, writerAborts = 0, readerAborts = 0, maxRestarts = 0;
		for (int it = 0; it < iterations; it++) {
			System.setOut(NO_OUT);
			final int tasks = 8;
			configure(strategy, tasks, 20, 150, 1000 + it);
			LockingTable table = new LockingTable(level);
			table.runReader = false;
			/* FAVOR_YOUNG + REPEATABLE_READ + a reader that runs back to back starves the oldest writer (see starvationDemo()), so this test
			 * would never end. To test the correctness of abort/rollback we give the writers windows: the reader pauses between two executions. */
			Reader.pauseBetweenExecutionsMs = (withReader && strategy == LockingTable.WOUND_WAIT_FAVOR_YOUNG && level == LockingTable.REPEATABLE_READ) ? 300 : 0;
			ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(tasks + 1);// all writers + reader run concurrently
			Reader r = withReader ? new Reader(table) : null;
			if (r != null) ex.execute(r);
			table.startWriters(ex);
			boolean terminated = ex.awaitTermination(60, TimeUnit.SECONDS);
			System.setOut(REAL_OUT);
			if (!terminated) {
				check(false, "stress iteration " + it + " (strategy " + LockingTable.STRATEGY_NAMES[strategy] + ", level " + level + ") did not terminate, finished " + table.tasksFinished.get() + "/" + tasks);
				for (Writer w : table.myWriter) {
					REAL_OUT.println("      writer " + w.task + ": committed=" + w.comitted.get() + " restarts=" + w.restarts + " state=" + w.attemptState.get() + " writeLocksHeld=" + w.myWriteLocks.size());
				}
				if (r != null) REAL_OUT.println("      reader: executions=" + r.numExecutions + " aborts=" + r.aborts);
				Runtime.getRuntime().halt(2);
			}
			String v = Harness.verify(table, r, level);
			check(v.equals("OK"), "stress iteration " + it + ": " + v);
			if (v.equals("OK")) ok++;
			for (Writer w : table.myWriter) { writerAborts += w.restarts; maxRestarts = Math.max(maxRestarts, w.restarts); }
			if (r != null) readerAborts += r.aborts;
		}
		int pause = Reader.pauseBetweenExecutionsMs;
		Reader.pauseBetweenExecutionsMs = 0;
		REAL_OUT.println("Test 2: stress strategy=" + LockingTable.STRATEGY_NAMES[strategy] + " level=" + LockingTable.LOCK_LEVEL_NAMES[level] + " reader=" + withReader
				+ (pause > 0 ? " (reader pauses " + pause + " ms between executions)" : "") + ": " + ok + "/" + iterations + " correct, writer aborts=" + writerAborts + " (max restarts of one writer " + maxRestarts + "), reader aborts=" + readerAborts);
	}

	public static void main(String[] args) throws Exception {
		int iterations = args.length > 0 ? Integer.parseInt(args[0]) : 10;
		if (args.length > 1 && args[1].equals("diag")) {//only the configuration that stalled: young, REPEATABLE_READ, reader on
			stress(LockingTable.WOUND_WAIT_FAVOR_YOUNG, LockingTable.REPEATABLE_READ, true, iterations);
			System.exit(failures == 0 ? 0 : 1);
		}
		baselineDeadlocks();
		freshTimestampLivelock();
		oppositeOrder(LockingTable.WOUND_WAIT_FAVOR_OLD, 100);
		oppositeOrder(LockingTable.WOUND_WAIT_FAVOR_YOUNG, 100);
		for (int strategy : new int[] { LockingTable.WOUND_WAIT_FAVOR_OLD, LockingTable.WOUND_WAIT_FAVOR_YOUNG }) {
			for (int level : new int[] { LockingTable.READ_COMMITED, LockingTable.REPEATABLE_READ }) {
				for (boolean reader : new boolean[] { false, true }) {
					stress(strategy, level, reader, iterations);
				}
			}
		}
		starvationDemo();
		REAL_OUT.println(failures == 0 ? "ALL TESTS PASSED" : ("TESTS FAILED: " + failures));
		System.exit(failures == 0 ? 0 : 1);
	}
}
