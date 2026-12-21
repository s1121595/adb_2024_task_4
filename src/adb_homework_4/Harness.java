package adb_homework_4;

import java.util.BitSet;
import java.util.HashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Benchmark harness for Homework 4. It re-creates what LockingTable.run() does, but keeps a handle on the Reader,
 * records metrics, detects stalls and (Task 2) verifies the final table state.
 *
 * Usage: java adb_homework_4.Harness level=2 tasks=10 queries=100 reader=true [pool=<n>] [stall=15] [strategy=none|old|young]
 *            [keepts=auto|true|false] [poll=<ms>] [backoff=<ms>] [tuples=<n>] [seed=<n>] [check=true|false]
 *   level    : 0 READ_UN_COMMITED, 1 READ_COMMITED, 2 REPEATABLE_READ, 3 SERIAL (table locks)
 *   tasks    : LockingTable.numTasks (number of writers, also number of semaphore permits)
 *   pool     : size of the thread pool (default = tasks, exactly like LockingTable.run())
 *   stall    : seconds without a newly finished writer before the run is declared stalled
 *   strategy : none (starter code), old / young (Task 2: favour old / young transactions), atomic (Task 3: atomic lock acquisition)
 *   detect/victim (strategy=detect, Task 4): detect = edge | timeout | periodic (who looks for cycles when), victim = youngest | fewest | requester;
 *            dtimeout / dperiod: ms for the timeout / periodic mode, protect = restarts after which a transaction is protected (policies fewest, requester)
 *   wait     : Task 3 wait strategy after a failed acquisition: fixed | random | exp (default) | linear;  wbase / wcap: base and cap in ms
 *   keepts   : does a restarted writer keep its timestamp? auto = true (a fresh timestamp livelocks "young", see Task2Test)
 *   tuples   : table size (default 5,000,000), seed: random seed (default 123456)
 *   check    : verify the final state (default true if strategy != none)
 *
 * Prints exactly one line starting with "RESULT," at the end (or when a stall is detected).
 */
public class Harness {
	static volatile boolean resultPrinted = false;

	static synchronized void printResult(String status, int level, int tasks, int queries, boolean reader, int pool,
			double writersMs, double totalMs, int finished, Reader r, LockingTable table, String check) {
		if (resultPrinted) return;
		resultPrinted = true;
		int execs = (r == null) ? -1 : r.numExecutions;
		int unc = (r == null) ? -1 : r.un_commited.size();
		int nonrep = (r == null) ? -1 : r.non_repeatable.size();
		int writerAborts = 0, maxRestarts = 0;
		double sleptMs = 0;
		if (table != null) {
			for (Writer w : table.myWriter) {
				if (w == null) continue;
				writerAborts += w.restarts;
				maxRestarts = Math.max(maxRestarts, w.restarts);
				sleptMs += w.sleptNanos / 1e6;
			}
		}
		boolean atomic = LockingTable.strategy == LockingTable.ATOMIC_LOCKS;
		boolean detect = LockingTable.strategy == LockingTable.DETECT;
		long cycles = 0, victims = 0, checks = 0;
		if (table != null) {
			synchronized (table.graph) {
				cycles = table.graph.cyclesFound;
				victims = table.graph.victimsChosen;
				checks = table.graph.checks;
			}
		}
		int readerAborts = (r == null) ? 0 : r.aborts;
		System.out.println("RESULT," + status + "," + level + "," + tasks + "," + queries + "," + reader + "," + pool + ","
				+ String.format("%.0f", writersMs) + "," + String.format("%.0f", totalMs) + "," + finished + "," + execs + ","
				+ unc + "," + nonrep + "," + LockingTable.STRATEGY_NAMES[LockingTable.strategy] + "," + writerAborts + ","
				+ maxRestarts + "," + readerAborts + "," + check
				+ "," + (atomic ? WaitStrategy.NAMES[WaitStrategy.kind] : "-") + "," + String.format("%.0f", sleptMs)
				+ "," + (detect ? LockingTable.DETECT_NAMES[LockingTable.detectMode] + "/" + LockingTable.VICTIM_NAMES[LockingTable.victimPolicy] : "-")
				+ "," + cycles + "," + victims + "," + checks);
		System.out.flush();
	}

	/**
	 * Verifies a finished run (Task 2). Strict 2PL => the commit order is a serialisation order, so replaying the writers
	 * in commit order must give exactly the final table. This catches lost restores, leaked uncommitted updates and double updates.
	 * @return "OK" or "FAIL:<reason>"
	 */
	static String verify(LockingTable table, Reader r, int level) {
		Writer[] ws = table.myWriter;
		// 1. every writer committed exactly once, commit sequence numbers are unique
		HashMap<Long, Integer> seen = new HashMap<Long, Integer>();
		for (Writer w : ws) {
			if (!w.comitted.get() || w.commitSeq < 0) return "FAIL:writer " + w.task + " did not commit";
			if (seen.put(w.commitSeq, w.task) != null) return "FAIL:duplicate commit sequence number";
		}
		// 2. no lock leaked (all permits back, no owner marks left)
		int leaked = table.countLeakedLocks();
		if (leaked != 0) return "FAIL:" + leaked + " tuples with leaked locks";
		// 3. final state == serial execution in commit order: for each tuple the writer that committed LAST wins
		HashMap<Integer, long[]> winner = new HashMap<Integer, long[]>(); // tid -> {commitSeq, writerIndex, position in ids}
		for (int wi = 0; wi < ws.length; wi++) {
			for (int i = 0; i < ws[wi].ids_to_update.length; i++) {
				int tid = ws[wi].ids_to_update[i];
				long[] cur = winner.get(tid);
				if (cur == null || cur[0] < ws[wi].commitSeq) winner.put(tid, new long[] { ws[wi].commitSeq, wi, i });
			}
		}
		BitSet touched = new BitSet(table.numTuples);
		for (java.util.Map.Entry<Integer, long[]> e : winner.entrySet()) {
			int tid = e.getKey();
			touched.set(tid);
			Writer w = ws[(int) e.getValue()[1]];
			double expected = w.writtenValues[(int) e.getValue()[2]];
			double[] tuple = table.getTuple(tid);
			if ((int) tuple[LockingTable.MODIFIED_BY] != w.task || tuple[LockingTable.DATA_VALUE] != expected) {
				return "FAIL:tuple " + tid + " is " + tuple[LockingTable.MODIFIED_BY] + "/" + tuple[LockingTable.DATA_VALUE]
						+ " but serial execution gives " + w.task + "/" + expected;
			}
		}
		// 4. tuples nobody (successfully) wrote must be untouched, i.e., no leaked update of an aborted attempt
		for (int tid = 0; tid < table.numTuples; tid++) {
			if (!touched.get(tid) && table.getTuple(tid)[LockingTable.MODIFIED_BY] != LockingTable.NOT_MODIFIED) {
				return "FAIL:tuple " + tid + " untouched by committed writers but modified (leaked update)";
			}
		}
		// 5. the reader (if any) saw no anomaly forbidden by the isolation level
		if (r != null) {
			if (r.un_commited.size() > 0) return "FAIL:reader saw uncommitted data";
			if (level == LockingTable.REPEATABLE_READ && r.non_repeatable.size() > 0) return "FAIL:reader saw non-repeatable reads";
		}
		return "OK";
	}

	static int indexOf(String[] names, String name) {
		for (int i = 0; i < names.length; i++) if (names[i].equals(name)) return i;
		throw new IllegalArgumentException(name + " is not one of " + java.util.Arrays.toString(names));
	}

	public static void main(String[] args) throws Exception {
		int level = LockingTable.REPEATABLE_READ, tasks = 10, queries = 100, pool = -1, stallSec = 15;
		boolean reader = true;
		String strategy = "none", keepts = "auto", checkArg = "auto", waitName = "exp";
		double wbase = -1, wcap = -1;
		for (String a : args) {
			String[] kv = a.split("=");
			switch (kv[0]) {
			case "level": level = Integer.parseInt(kv[1]); break;
			case "tasks": tasks = Integer.parseInt(kv[1]); break;
			case "queries": queries = Integer.parseInt(kv[1]); break;
			case "reader": reader = Boolean.parseBoolean(kv[1]); break;
			case "pool": pool = Integer.parseInt(kv[1]); break;
			case "stall": stallSec = Integer.parseInt(kv[1]); break;
			case "strategy": strategy = kv[1]; break;
			case "keepts": keepts = kv[1]; break;
			case "poll": LockingTable.POLL_MS = Long.parseLong(kv[1]); break;
			case "backoff": LockingTable.restartBackoffMaxMs = Integer.parseInt(kv[1]); break;
			case "tuples": LockingTable.defaultNumTuples = Integer.parseInt(kv[1]); break;
			case "seed": LockingTable.seed = Long.parseLong(kv[1]); break;
			case "check": checkArg = kv[1]; break;
			case "wait": waitName = kv[1]; break;
			case "victim": LockingTable.victimPolicy = indexOf(LockingTable.VICTIM_NAMES, kv[1]); break;
			case "detect": LockingTable.detectMode = indexOf(LockingTable.DETECT_NAMES, kv[1]); break;
			case "dtimeout": LockingTable.detectTimeoutMs = Long.parseLong(kv[1]); break;
			case "dperiod": LockingTable.detectPeriodMs = Long.parseLong(kv[1]); break;
			case "protect": LockingTable.protectAfterRestarts = Integer.parseInt(kv[1]); break;
			case "wbase": wbase = Double.parseDouble(kv[1]); break;
			case "wcap": wcap = Double.parseDouble(kv[1]); break;
			default: throw new IllegalArgumentException("unknown arg " + a);
			}
		}
		if (pool < 0) pool = tasks; // same as LockingTable.run()
		switch (strategy) {
		case "none": LockingTable.strategy = LockingTable.NONE; break;
		case "old": LockingTable.strategy = LockingTable.WOUND_WAIT_FAVOR_OLD; break;
		case "young": LockingTable.strategy = LockingTable.WOUND_WAIT_FAVOR_YOUNG; break;
		case "atomic": LockingTable.strategy = LockingTable.ATOMIC_LOCKS; break;
		case "detect": LockingTable.strategy = LockingTable.DETECT; break;
		default: throw new IllegalArgumentException("strategy must be none, old, young, atomic or detect");
		}
		WaitStrategy.select(waitName, wbase, wcap);
		LockingTable.keepTimestampOnRestart = keepts.equals("auto") ? true : Boolean.parseBoolean(keepts);
		final boolean doCheck = checkArg.equals("auto") ? (LockingTable.strategy != LockingTable.NONE) : Boolean.parseBoolean(checkArg);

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
		final String stallName = (LockingTable.strategy == LockingTable.NONE) ? "DEADLOCK" : "STALL";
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
					printResult(stallName, fLevel, fTasks, fQueries, fReader, fPool, -1, (now - start) / 1e6, fin, r, table, "SKIP");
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
		String check = doCheck ? verify(table, r, level) : "SKIP";
		printResult("OK", level, tasks, queries, reader, pool, writersMs[0], totalMs, table.tasksFinished.get(), r, table, check);
	}
}
