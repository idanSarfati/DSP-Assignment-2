package com.example.llr;

/**
 * Utility methods for computing the Log Likelihood Ratio (LLR) for word pairs.
 *
 * The LLR formula follows the assignment definition:
 *
 *   LogL = logL(c12, c1, p) +
 *          logL(c2 - c12, N - c1, p) -
 *          logL(c12, c1, p1) -
 *          logL(c2 - c12, N - c1, p2)
 *
 * Where:
 *   p  = c2 / N
 *   p1 = c12 / c1
 *   p2 = (c2 - c12) / (N - c1)
 *
 * and
 *
 *   L(k, n, x) = x^k * (1 - x)^(n - k)
 *
 * We compute this in log-space to avoid numerical underflow:
 *
 *   log L(k, n, x) = k * log(x) + (n - k) * log(1 - x)
 */
public final class LLRUtils {

    // Small epsilon to avoid log(0) / log(1) issues
    private static final double EPS = 1e-12;

    private LLRUtils() {
        // Utility class; prevent instantiation
    }

    /**
     * Calculate the log-likelihood ratio (LLR) for a word pair.
     *
     * @param c1  count of w1
     * @param c2  count of w2
     * @param c12 count of the bigram (w1, w2)
     * @param N   total number of tokens
     * @return the LLR value
     */
    public static double calculateLLR(long c1, long c2, long c12, long N) {
        // Edge case: if the bigram never occurs, LLR is defined as 0
        if (c12 <= 0 || c1 <= 0 || c2 <= 0 || N <= 0 || c1 > N || c2 > N || c12 > c1 || c12 > c2) {
            return 0.0;
        }

        long c2MinusC12 = c2 - c12;
        long nMinusC1 = N - c1;

        if (c2MinusC12 < 0 || nMinusC1 <= 0) {
            return 0.0;
        }

        // Probabilities
        double p = (double) c2 / (double) N;
        double p1 = (double) c12 / (double) c1;
        double p2 = (double) c2MinusC12 / (double) nMinusC1;

        // Clamp probabilities to avoid exact 0 or 1 which cause log(0)
        p = clampProbability(p);
        p1 = clampProbability(p1);
        p2 = clampProbability(p2);

        double term1 = logL(c12, c1, p);
        double term2 = logL(c2MinusC12, nMinusC1, p);
        double term3 = logL(c12, c1, p1);
        double term4 = logL(c2MinusC12, nMinusC1, p2);

        // Standard G-test / LLR statistic multiplies the log-likelihood
        // difference by -2 so that larger values indicate stronger association.
        return -2.0 * (term1 + term2 - term3 - term4);
    }

    /**
     * Compute log L(k, n, x) = k * log(x) + (n - k) * log(1 - x),
     * treating 0 * log(0) as 0.
     */
    private static double logL(long k, long n, double x) {
        if (n <= 0) {
            return 0.0;
        }

        double result = 0.0;

        if (k > 0 && x > 0.0) {
            result += k * Math.log(x);
        }

        long nMinusK = n - k;
        double oneMinusX = 1.0 - x;
        if (nMinusK > 0 && oneMinusX > 0.0) {
            result += nMinusK * Math.log(oneMinusX);
        }

        return result;
    }

    /**
     * Clamp a probability into the open interval (0, 1) to avoid log(0) and log(1).
     */
    private static double clampProbability(double p) {
        if (p <= 0.0) {
            return EPS;
        }
        if (p >= 1.0) {
            return 1.0 - EPS;
        }
        return p;
    }
}


