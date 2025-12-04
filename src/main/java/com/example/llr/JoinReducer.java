package com.example.llr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Reducer for the first half of the join pipeline.
 *
 * Input:
 *  - Key:  DecadeWritable(decade, word, isPair, relatedWord)
 *  - Value: Text starting with "counts:" followed by a numeric count
 *
 * Thanks to the secondary sort order defined in {@link DecadeWritable},
 * the unigram entry (isPair == false) for a given (decade, word) arrives
 * before any bigram entries (isPair == true) that share the same primary word.
 *
 * This reducer:
 *  1) Reads the unigram count c1 for the primary word.
 *  2) For each bigram (w1, w2) attached to that word, reads c12.
 *  3) Emits a new record keyed by w2 so the next step can later attach c2.
 *
 * Output (acts as a mapper for the next step):
 *  - Key:   DecadeWritable(decade, w2, isPair = true, related = w1)
 *  - Value: "partial:" + w1 + "," + c1 + "," + c12
 */
public class JoinReducer extends Reducer<DecadeWritable, Text, DecadeWritable, Text> {

    @Override
    protected void reduce(DecadeWritable key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        long currentC1 = -1L;

        for (Text value : values) {
            String s = value.toString();
            if (s == null || !s.startsWith("counts:")) {
                continue;
            }

            String countPart = s.substring("counts:".length()).trim();
            long count;
            try {
                count = Long.parseLong(countPart);
            } catch (NumberFormatException e) {
                // Malformed count; skip this record
                continue;
            }

            if (!key.isPair()) {
                // Unigram record: store c1 for this (decade, word)
                currentC1 = count;
            } else {
                // Bigram record: we have c12 for (w1, w2)
                if (currentC1 <= 0) {
                    // If we never saw a valid unigram count, skip this bigram
                    continue;
                }

                int decade = key.getDecade();
                String w1 = key.getWord() == null ? "" : key.getWord().toString();
                String w2 = key.getRelatedWord() == null ? "" : key.getRelatedWord().toString();

                if (w1.isEmpty() || w2.isEmpty()) {
                    // Invalid pair; skip
                    continue;
                }

                long c1 = currentC1;
                long c12 = count;

                // Key for next step: swap to be keyed by w2
                DecadeWritable outKey = new DecadeWritable(
                        decade,
                        new Text(w2),
                        true,
                        new Text(w1)
                );

                // Value encodes w1, c1 and c12 for later joining with c2
                Text outValue = new Text("partial:" + w1 + "," + c1 + "," + c12);

                context.write(outKey, outValue);
            }
        }
    }
}


