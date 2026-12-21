package adb_homework_4;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Homework 4, Task 3: how long does a writer sleep after a failed atomic lock acquisition (it released everything and will retry)?
 *
 * Let k = number of failed attempts of this writer so far (1 for the first failure).
 *  FIXED  : always baseMs. No randomness: two writers that fail together wake up together and may collide again (livelock risk).
 *  RANDOM : uniform in [0, baseMs]. Breaks the symmetry, but the expected delay does not adapt to the load.
 *  EXP    : exponential backoff with full jitter: uniform in [0, min(capMs, baseMs * 2^(k-1))]. Adapts to the load.
 *  LINEAR : min(capMs, baseMs * k). Grows with the number of failures but has no randomness.
 */
public class WaitStrategy {
	static final int FIXED = 0, RANDOM = 1, EXP = 2, LINEAR = 3;
	static final String[] NAMES = { "fixed", "random", "exp", "linear" };
	/** Default parameters (ms) per strategy: {base, cap}. */
	static final double[][] DEFAULTS = { { 5, 5 }, { 10, 10 }, { 1, 256 }, { 2, 256 } };

	static int kind = EXP;
	static double baseMs = DEFAULTS[EXP][0];
	static double capMs = DEFAULTS[EXP][1];

	static void select(String name, double base, double cap) {
		int k = -1;
		for (int i = 0; i < NAMES.length; i++) if (NAMES[i].equals(name)) k = i;
		if (k < 0) throw new IllegalArgumentException("wait strategy must be one of fixed, random, exp, linear");
		kind = k;
		baseMs = base > 0 ? base : DEFAULTS[k][0];
		capMs = cap > 0 ? cap : DEFAULTS[k][1];
	}

	/** @return delay in milliseconds (fractions allowed) before the next attempt */
	static double delayMs(int failedAttempts) {
		switch (kind) {
		case FIXED:
			return baseMs;
		case RANDOM:
			return ThreadLocalRandom.current().nextDouble() * baseMs;
		case EXP: {
			double window = Math.min(capMs, baseMs * Math.pow(2, Math.min(failedAttempts - 1, 30)));
			return ThreadLocalRandom.current().nextDouble() * window;
		}
		case LINEAR:
			return Math.min(capMs, baseMs * failedAttempts);
		default:
			return 0;
		}
	}

	/** Sleeps for the delay of the given failure count. @return the time slept in nanoseconds, -1 if interrupted */
	static long sleep(int failedAttempts) {
		long nanos = (long) (delayMs(failedAttempts) * 1e6);
		long t0 = System.nanoTime();
		try {
			Thread.sleep(nanos / 1_000_000L, (int) (nanos % 1_000_000L));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return -1;
		}
		return System.nanoTime() - t0;
	}

	static String describe() {
		return NAMES[kind] + "(base=" + baseMs + "ms,cap=" + capMs + "ms)";
	}
}
