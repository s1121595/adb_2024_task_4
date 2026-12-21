package adb_homework_4;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Tests for Task 4 (waits-for graph, deadlock detection and resolution). Run: java adb_homework_4.Task4Test [iterations]
 * Order = the order in which the pieces were built (the "concept" of point 5 of the assignment):
 *   Test 1: the graph alone (unit tests): chain, 2-cycle, 3-cycle, tail leading into a cycle, removing an edge.
 *   Test 2: deterministic deadlocks: n writers in a ring, writer i updates tuples i and (i+1)%n (n = 2, 3, 4). Everybody holds its first
 *           tuple and then asks for its second one, so a cycle of length n is certain. Without detection this never finishes (Task 1). With
 *           detection, for every detect mode x victim policy: all writers must commit, final state == serial execution, no leaked lock,
 *           and the conflict must really have been resolved by at least one abort.
 *   Test 3: randomised stress on a small table (150 tuples, 8 writers x 20 updates, REPEATABLE_READ, with and without the reader) for every
 *           detect mode x victim policy. Checks as in Test 2 (Harness.verify) plus: with the policy "youngest" the oldest writer is never aborted.
 */
public class Task4Test {
	static int failures = 0;

	static void check(boolean ok, String msg) {
		if (!ok) {
			failures++;
			Task2Test.REAL_OUT.println("   FAIL: " + msg);
		}
	}

	static Transaction dummy() {
		return new Transaction() {
			public void run() {}
			public boolean rollback() { return true; }
		};
	}

	static void graphUnitTests() {
		WaitsForGraph g = new WaitsForGraph();
		Transaction a = dummy(), b = dummy(), c = dummy(), d = dummy();
		// chain a -> b -> c
		g.setWait(a, b, 1);
		g.setWait(b, c, 2);
		check(g.findCycle(a) == null, "chain a->b->c must not contain a cycle");
		check(g.findCycle(c) == null, "c does not wait");
		// 2-cycle: c -> b closes b -> c? no: c -> a makes a -> b -> c -> a (3-cycle)
		g.setWait(c, a, 3);
		List<Transaction> cyc = g.findCycle(a);
		check(cyc != null && cyc.size() == 3 && cyc.contains(a) && cyc.contains(b) && cyc.contains(c), "3-cycle a->b->c->a not found");
		// a tail leading into the cycle: d -> a. The walk from d finds the cycle although d is not part of it
		g.setWait(d, a, 4);
		cyc = g.findCycle(d);
		check(cyc != null && cyc.size() == 3 && !cyc.contains(d), "walk from d must report the cycle {a,b,c} without d");
		// removing one edge breaks the cycle
		g.clearWait(c);
		check(g.findCycle(a) == null && g.findCycle(d) == null, "after clearWait(c) there is no cycle any more");
		// 2-cycle
		g.setWait(c, b, 5);
		cyc = g.findCycle(b);
		check(cyc != null && cyc.size() == 2 && cyc.contains(b) && cyc.contains(c), "2-cycle b->c->b not found");
		g.clearWait(b);
		check(g.findCycle(c) == null, "no cycle after clearWait(b)");
		Task2Test.REAL_OUT.println("Test 1: waits-for graph unit tests (chain, 3-cycle, tail into cycle, edge removal, 2-cycle): "
				+ (failures == 0 ? "passed" : "FAILED"));
	}

	static void configure(int tasks, int queries, int tuples, long seed, int mode, int policy) {
		Task2Test.configure(LockingTable.DETECT, tasks, queries, tuples, seed);
		LockingTable.detectMode = mode;
		LockingTable.victimPolicy = policy;
		LockingTable.detectTimeoutMs = 10;
		LockingTable.detectPeriodMs = 10;
	}

	/** n writers in a ring (writer i: tuples i, (i+1)%n). */
	static void ring(int n, int mode, int policy, int iterations) throws Exception {
		int ok = 0, aborts = 0;
		long victims = 0;
		for (int it = 0; it < iterations; it++) {
			System.setOut(Task2Test.NO_OUT);
			configure(n, 2, n, it, mode, policy);
			LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
			for (int i = 0; i < n; i++) {
				table.myWriter[i] = new Writer(i, table, new int[] { i, (i + 1) % n });
			}
			ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(n);
			final CountDownLatch gate = new CountDownLatch(1);
			for (final Writer w : table.myWriter) {
				ex.execute(() -> { try { gate.await(); } catch (InterruptedException e) { return; } w.run(); });
			}
			gate.countDown();
			ex.shutdown();
			boolean terminated = ex.awaitTermination(30, TimeUnit.SECONDS);
			System.setOut(Task2Test.REAL_OUT);
			if (!terminated) {
				check(false, "ring " + n + " " + LockingTable.DETECT_NAMES[mode] + "/" + LockingTable.VICTIM_NAMES[policy] + " iteration " + it + " did not terminate (undetected deadlock)");
				Runtime.getRuntime().halt(2);
			}
			String v = Harness.verify(table, null, LockingTable.REPEATABLE_READ);
			check(v.equals("OK"), "ring " + n + " iteration " + it + ": " + v);
			if (v.equals("OK")) ok++;
			for (Writer w : table.myWriter) aborts += w.restarts;
			synchronized (table.graph) { victims += table.graph.victimsChosen; }
		}
		Task2Test.REAL_OUT.println("Test 2: ring of " + n + " writers, detect=" + LockingTable.DETECT_NAMES[mode] + " victim=" + LockingTable.VICTIM_NAMES[policy] + ": "
				+ ok + "/" + iterations + " runs correct, victims chosen " + victims + ", aborts " + aborts);
		check(aborts > 0 && victims > 0, "no deadlock was resolved: the scenario did not produce a cycle");
	}

	static void stress(int mode, int policy, boolean withReader, int iterations) throws Exception {
		int ok = 0, aborts = 0, maxRestarts = 0, readerAborts = 0;
		boolean oldestNeverAborted = true;
		long cycles = 0, victims = 0;
		for (int it = 0; it < iterations; it++) {
			System.setOut(Task2Test.NO_OUT);
			final int tasks = 8;
			configure(tasks, 20, 150, 3000 + it, mode, policy);
			Reader.pauseBetweenExecutionsMs = 0;
			LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
			table.runReader = false;
			ThreadPoolExecutor ex = (ThreadPoolExecutor) Executors.newFixedThreadPool(tasks + 1);
			Reader r = withReader ? new Reader(table) : null;
			if (r != null) ex.execute(r);
			table.startWriters(ex);
			boolean terminated = ex.awaitTermination(90, TimeUnit.SECONDS);
			System.setOut(Task2Test.REAL_OUT);
			if (!terminated) {
				check(false, "stress " + LockingTable.DETECT_NAMES[mode] + "/" + LockingTable.VICTIM_NAMES[policy] + " reader=" + withReader + " iteration " + it
						+ " did not terminate, finished " + table.tasksFinished.get() + "/" + tasks);
				for (Writer w : table.myWriter) {
					Task2Test.REAL_OUT.println("      writer " + w.task + ": committed=" + w.comitted.get() + " restarts=" + w.restarts + " state=" + w.attemptState.get()
							+ " waitingFor=" + (w.waitingFor == null ? "-" : (w.waitingFor instanceof Writer ? "writer " + ((Writer) w.waitingFor).task : "reader")));
				}
				if (r != null) Task2Test.REAL_OUT.println("      reader: executions=" + r.numExecutions + " aborts=" + r.aborts);
				Runtime.getRuntime().halt(2);
			}
			String v = Harness.verify(table, r, LockingTable.REPEATABLE_READ);
			check(v.equals("OK"), "stress iteration " + it + " (" + LockingTable.DETECT_NAMES[mode] + "/" + LockingTable.VICTIM_NAMES[policy] + "): " + v);
			if (v.equals("OK")) ok++;
			Writer oldest = table.myWriter[0];
			for (Writer w : table.myWriter) {
				aborts += w.restarts;
				maxRestarts = Math.max(maxRestarts, w.restarts);
				if (w.timestamp < oldest.timestamp) oldest = w;
			}
			// Only without reader: with a reader, the first reader execution may be older than every writer and then the oldest writer can be a legal victim.
			if (policy == LockingTable.VICTIM_YOUNGEST && !withReader && oldest.restarts != 0) oldestNeverAborted = false;
			if (r != null) readerAborts += r.aborts;
			synchronized (table.graph) { cycles += table.graph.cyclesFound; victims += table.graph.victimsChosen; }
		}
		if (policy == LockingTable.VICTIM_YOUNGEST && !withReader) {
			check(oldestNeverAborted, "policy youngest: the oldest writer was aborted (starvation guarantee violated)");
		}
		Task2Test.REAL_OUT.println("Test 3: stress detect=" + LockingTable.DETECT_NAMES[mode] + " victim=" + LockingTable.VICTIM_NAMES[policy] + " reader=" + withReader + ": "
				+ ok + "/" + iterations + " correct, writer aborts=" + aborts + " (max " + maxRestarts + " for one writer), reader aborts=" + readerAborts
				+ ", cycles found=" + cycles + ", victims=" + victims
				+ (policy == LockingTable.VICTIM_YOUNGEST && !withReader ? ", oldest writer never aborted: " + oldestNeverAborted : ""));
	}

	public static void main(String[] args) throws Exception {
		int iterations = args.length > 0 ? Integer.parseInt(args[0]) : 3;
		graphUnitTests();
		for (int n : new int[] { 2, 3, 4 }) {
			for (int mode = 0; mode < 3; mode++) {
				for (int policy = 0; policy < 3; policy++) {
					ring(n, mode, policy, 15);
				}
			}
		}
		for (int mode = 0; mode < 3; mode++) {
			for (int policy = 0; policy < 3; policy++) {
				stress(mode, policy, false, iterations);
				stress(mode, policy, true, iterations);
			}
		}
		Task2Test.REAL_OUT.println(failures == 0 ? "ALL TESTS PASSED" : ("TESTS FAILED: " + failures));
		System.exit(failures == 0 ? 0 : 1);
	}
}
