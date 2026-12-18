package adb_homework_4;

import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Benchmark harness for Homework 4. It does NOT modify the starter classes; it re-creates what
 * LockingTable.run() does, but keeps a handle on the Reader and records metrics.
 *
 * Usage: java adb_homework_4.Harness level=2 tasks=10 queries=100 reader=true [pool=<n>] [stall=15]
 *   level : 0 READ_UN_COMMITED, 1 READ_COMMITED, 2 REPEATABLE_READ, 3 SERIAL (table locks)
 *   tasks : LockingTable.numTasks (number of writers, also number of semaphore permits)
 *   pool  : size of the thread pool (default = tasks, exactly like LockingTable.run())
 *   stall : seconds without a newly finished writer before the run is declared stalled (deadlock)
 *
 * Prints exactly one line starting with "RESULT," at the end (or when a stall is detected).
 */
public class Harness {
	static volatile boolean resultPrinted = false;

	static synchronized void printResult(String status, int level, int tasks, int queries, boolean reader, int pool,
			double writersMs, double totalMs, int finished, Reader r) {
		if (resultPrinted) return;
		resultPrinted = true;
		int execs = (r == null) ? -1 : r.numExecutions;
		int unc = (r == null) ? -1 : r.un_commited.size();
		int nonrep = (r == null) ? -1 : r.non_repeatable.size();
		System.out.println("RESULT," + status + "," + level + "," + tasks + "," + queries + "," + reader + "," + pool + ","
				+ String.format("%.0f", writersMs) + "," + String.format("%.0f", totalMs) + "," + finished + "," + execs + ","
				+ unc + "," + nonrep);
		System.out.flush();
	}

	public static void main(String[] args) throws Exception {
		int level = LockingTable.REPEATABLE_READ, tasks = 10, queries = 100, pool = -1, stallSec = 15;
		boolean reader = true;
		for (String a : args) {
			String[] kv = a.split("=");
			switch (kv[0]) {
			case "level": level = Integer.parseInt(kv[1]); break;
			case "tasks": tasks = Integer.parseInt(kv[1]); break;
			case "queries": queries = Integer.parseInt(kv[1]); break;
			case "reader": reader = Boolean.parseBoolean(kv[1]); break;
			case "pool": pool = Integer.parseInt(kv[1]); break;
			case "stall": stallSec = Integer.parseInt(kv[1]); break;
			default: throw new IllegalArgumentException("unknown arg " + a);
			}
		}
		if (pool < 0) pool = tasks; // same as LockingTable.run()

		// these statics must be set BEFORE the table is created
		LockingTable.numTasks = tasks;
		LockingTable.numQueriesPerTask = queries;
		final LockingTable table = new LockingTable(level);
		table.runReader = false; // we start the reader ourselves, to keep a reference to it

		final int fLevel = level, fTasks = tasks, fQueries = queries, fPool = pool, fStall = stallSec;
		final boolean fReader = reader;

		ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(pool);
		final long start = System.nanoTime();
		final Reader r = reader ? new Reader(table) : null;
		if (r != null) executor.execute(r);
		table.startWriters(executor); // creates + submits the writers and calls executor.shutdown()

		// Monitor: records when the last writer finished and detects stalls (no new finisher for stallSec).
		final double[] writersMs = { -1 };
		Thread monitor = new Thread(() -> {
			int last = -1;
			long lastChange = System.nanoTime();
			while (true) {
				int fin = table.tasksFinished.get();
				long now = System.nanoTime();
				if (fin != last) { last = fin; lastChange = now; }
				if (fin == fTasks) {
					writersMs[0] = (now - start) / 1e6;
					return;
				}
				if ((now - lastChange) / 1e9 > fStall) {
					printResult("DEADLOCK", fLevel, fTasks, fQueries, fReader, fPool, -1, (now - start) / 1e6, fin, r);
					Runtime.getRuntime().halt(0); // cannot kill blocked threads cleanly (see ToyExample)
				}
				try { Thread.sleep(2); } catch (InterruptedException e) { return; }
			}
		});
		monitor.setDaemon(true);
		monitor.start();

		while (!executor.isTerminated()) Thread.sleep(50);
		monitor.join();
		double totalMs = (System.nanoTime() - start) / 1e6;
		printResult("OK", level, tasks, queries, reader, pool, writersMs[0], totalMs, table.tasksFinished.get(), r);
	}
}
