package com.example.llr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Final reducer (second job) that:
 * 1) Merges partial join results (w1, c1, c12) with c2.
 * 2) Computes LLR scores for collocations.
 *
 * Input key:
 * DecadeWritable(decade, w2, isPair, relatedWord)
 *
 * Input values (Text):
 * - "counts:<c2>"                 from the unigram stream (for w2)
 * - "partial:<w1>,<c1>,<c12>"     from the previous join step
 *
 * Output:
 * Key:   "Decade: <decade>, Pair: <w1>-<w2>"
 * Value: LLR score (DoubleWritable)
 */
public class FinalCollocationReducer extends Reducer<DecadeWritable, Text, Text, DoubleWritable> {

    /**
     * Per-decade total counts N (from the first step output, provided via configuration).
     */
    private final Map<Integer, Long> decadeTotalCounts = new HashMap<>();

    // --- START DEBUG BLOCK (Top-K Logic Commented Out) ---
    // private final Map<Integer, PriorityQueue<CollocationResult>> topByDecade = new TreeMap<>();
    // private static final int TOP_K = 100;
    // --- END DEBUG BLOCK ---

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        super.setup(context);

        Configuration conf = context.getConfiguration();
        String totalCountPathStr = conf.get("total.count.path");

        if (totalCountPathStr == null || totalCountPathStr.trim().isEmpty()) {
            // No total counts provided; N will default to 0 and such pairs will be skipped.
            System.err.println("FinalCollocationReducer: 'total.count.path' is not set; " +
                    "LLR computation may skip all pairs.");
            return;
        }

        Path totalCountPath = new Path(totalCountPathStr);
        // Resolve the filesystem based on the URI of the total count path
        FileSystem fs = totalCountPath.getFileSystem(conf);

        if (!fs.exists(totalCountPath)) {
            System.err.println("FinalCollocationReducer: total count file does not exist: " + totalCountPathStr);
            return;
        }

        try (FSDataInputStream in = fs.open(totalCountPath);
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(in, StandardCharsets.UTF_8))) {

            String line;
            int linesRead = 0;
            int linesParsed = 0;
            int linesSkipped = 0;

            while ((line = reader.readLine()) != null) {
                linesRead++;
                line = line.trim();
                if (line.isEmpty()) {
                    linesSkipped++;
                    continue;
                }
                String[] parts = line.split("\t");
                if (parts.length < 2) {
                    System.err.println("FinalCollocationReducer: skipping line with insufficient columns: " + line);
                    linesSkipped++;
                    continue;
                }
                try {
                    int decade = Integer.parseInt(parts[0].trim());
                    long total = Long.parseLong(parts[1].trim());
                    decadeTotalCounts.put(decade, total);
                    linesParsed++;
                    // Log every decade loaded for debugging
                    System.err.println("FinalCollocationReducer: loaded decade " + decade + " with total count " + total);
                } catch (NumberFormatException e) {
                    // Skip malformed lines - don't crash the job
                    System.err.println("FinalCollocationReducer: failed to parse total count line (skipping): " + line + 
                            " - Error: " + e.getMessage());
                    linesSkipped++;
                }
            }

            // Log summary and warn if file was empty
            if (linesRead == 0) {
                System.err.println("FinalCollocationReducer: WARNING - total count file is empty: " + totalCountPathStr);
            } else {
                System.err.println("FinalCollocationReducer: finished loading total counts - " +
                        "Total lines read: " + linesRead + ", " +
                        "Successfully parsed: " + linesParsed + ", " +
                        "Skipped: " + linesSkipped + ", " +
                        "Decades loaded: " + decadeTotalCounts.size());
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to read total count file: " + totalCountPathStr, e);
        }
    }

    @Override
    protected void reduce(DecadeWritable key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        int decade = key.getDecade();
        String w2 = key.getWord() == null ? "" : key.getWord().toString();

        if (w2.isEmpty()) {
            return;
        }

        long currentC2 = -1L;

        for (Text value : values) {
            String s = value.toString();
            if (s == null || s.isEmpty()) {
                continue;
            }

            if (s.startsWith("counts:")) {
                // Unigram count for w2
                String countPart = s.substring("counts:".length()).trim();
                try {
                    currentC2 = Long.parseLong(countPart);
                } catch (NumberFormatException e) {
                    // Malformed count; ignore and continue
                    continue;
                }
            } else if (s.startsWith("partial:")) {
                // Partial record from previous join step: "partial:<w1>,<c1>,<c12>"
                if (currentC2 <= 0) {
                    // We don't have a valid c2 yet; skip this bigram
                    continue;
                }

                String payload = s.substring("partial:".length()).trim();
                String[] parts = payload.split(",");
                if (parts.length < 3) {
                    continue;
                }

                String w1 = parts[0].trim();
                if (w1.isEmpty()) {
                    continue;
                }

                long c1;
                long c12;
                try {
                    c1 = Long.parseLong(parts[1].trim());
                    c12 = Long.parseLong(parts[2].trim());
                } catch (NumberFormatException e) {
                    // Malformed counts; skip
                    continue;
                }

                long N = decadeTotalCounts.getOrDefault(decade, 0L);
                if (N <= 0) {
                    // Cannot compute LLR without a valid total count
                    continue;
                }

                double score = LLRUtils.calculateLLR(c1, currentC2, c12, N);

                // Emit directly to see all calculated results
                if (!Double.isNaN(score) && !Double.isInfinite(score)) {
                    context.write(
                        new Text("Decade: " + decade + ", Pair: " + w1 + "-" + w2),
                        new DoubleWritable(score)
                    );
                }
            }
        }
    }
}