package adb_homework_4;

import java.util.ArrayList;
import java.util.List;

/**
 * Homework 4, Task 4: the waits-for graph.
 *
 * (a) NODES: transactions (writers and the reader). A node exists as long as the transaction object exists, but it only matters while the
 *     transaction is blocked: a node without an outgoing edge cannot be part of a cycle. Edges are removed when the lock is granted,
 *     when the transaction is aborted (Writer.rollback / Reader.rollback / lock methods on abort) and refreshed in every wait round.
 * (b) EDGES: directed. T_i -> T_j means "T_i is blocked on a tuple lock that is currently owned by T_j" (T_i waits for T_j). It is added just
 *     before T_i blocks and is NOT symmetric. A write lock needs all permits, so a lock has at most one blocking owner (the writer that holds
 *     it, or the single reader holding a read permit). A transaction waits for at most one lock at a time. Hence every node has out-degree <= 1,
 *     and the graph is stored as one pointer per node (Transaction.waitingFor + Transaction.waitingTuple).
 *     (With several concurrent readers sharing a read lock the out-degree could be > 1; we only have one reader.)
 * (c) WHO CHECKS WHEN: see LockingTable.detectMode: on every edge insertion (the waiter that closes a cycle finds it immediately),
 *     after a wait timeout, or by a periodic background thread. In all cases adding the edge and searching for a cycle happen under this
 *     object's monitor, so two transactions that close a cycle at the same time cannot both miss it.
 *
 * Cycle detection with out-degree <= 1 is pointer chasing: follow waitingFor from the start node; the walk ends at a node that does not wait
 * (no cycle) or revisits a node of the current path (the revisited part of the path is the cycle). Cost O(length of the chain), no graph library needed.
 */
public class WaitsForGraph {
	/** Statistics (only modified while holding the monitor). */
	long checks = 0, cyclesFound = 0, victimsChosen = 0, staleCycles = 0;

	/** Add / replace the edge from -> to. */
	public synchronized void setWait(Transaction from, Transaction to, int tuple) {
		from.waitingFor = to;
		from.waitingTuple = tuple;
	}

	/** Remove the outgoing edge of 'from' (lock granted, or transaction aborted / finished). */
	public synchronized void clearWait(Transaction from) {
		from.waitingFor = null;
		from.waitingTuple = -1;
	}

	/**
	 * @return the transactions of a cycle that can be reached from 'start' (in waiting order: the first waits for the second, ..., the last
	 *         waits for the first), or null if the walk from 'start' ends at a transaction that is not waiting.
	 *         The cycle does not necessarily contain 'start' (start may lead into a cycle).
	 */
	public synchronized List<Transaction> findCycle(Transaction start) {
		checks++;
		ArrayList<Transaction> path = new ArrayList<Transaction>();
		Transaction cur = start;
		while (cur != null) {
			int idx = path.indexOf(cur);// Transaction does not override equals(): identity
			if (idx >= 0) {
				return new ArrayList<Transaction>(path.subList(idx, path.size()));
			}
			path.add(cur);
			cur = cur.waitingFor;
		}
		return null;
	}

	/** For the periodic detector: any cycle in the graph spanned by the given transactions, or null. */
	public synchronized List<Transaction> findAnyCycle(Iterable<Transaction> nodes) {
		for (Transaction t : nodes) {
			if (t == null || t.waitingFor == null) continue;
			List<Transaction> c = findCycle(t);
			if (c != null) return c;
		}
		return null;
	}

	public synchronized String stats() {
		return "checks=" + checks + " cycles=" + cyclesFound + " victims=" + victimsChosen + " stale=" + staleCycles;
	}
}
