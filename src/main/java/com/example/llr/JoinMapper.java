package com.example.llr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.util.Set;

/**
 * Mapper for processing Google 2-gram records.
 *
 * Expected input format per line (tab-delimited):
 *   w1 w2   year    match_count   ...
 *
 * For each valid bigram (w1, w2) we emit two records so that the reducer
 * responsible for w1 and the reducer responsible for w2 both see the pair.
 *
 * Emissions (3-way join preparation):
 *   1) Key: DecadeWritable(decade, w1, isPair = true, related = w2)
 *      Val: "counts:" + match_count   (represents c12 for (w1, w2))
 *
 *   2) Key: DecadeWritable(decade, w2, isPair = true, related = w1)
 *      Val: "counts:" + match_count   (same c12, but keyed by w2)
 */
public class JoinMapper extends Mapper<LongWritable, Text, DecadeWritable, Text> {

    private Set<String> stopWords;
    private final Text outValue = new Text();
    private final DecadeWritable outKey = new DecadeWritable();

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        super.setup(context);
        Configuration conf = context.getConfiguration();
        // Load stop words once per task
        stopWords = NLPUtils.loadStopWords(conf);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        if (line == null || line.trim().isEmpty()) {
            return;
        }

        try {
            // Split by tabs according to Google n-gram format
            String[] fields = line.split("\t");
            if (fields.length < 3) {
                // Not enough fields; ignore malformed line
                return;
            }

            // First field is "w1 w2"
            String[] words = fields[0].trim().split("\\s+");
            if (words.length < 2) {
                // Not a proper bigram
                return;
            }

            String w1 = words[0];
            String w2 = words[1];

            // Year and match count
            String yearStr = fields[1].trim();
            String countStr = fields[2].trim();

            // Validate words using NLPUtils
            if (!NLPUtils.isValid(w1, stopWords) || !NLPUtils.isValid(w2, stopWords)) {
                return;
            }

            int year = Integer.parseInt(yearStr);
            int decade = (year / 10) * 10;

            // Prepare value: "counts:<match_count>"
            outValue.set("counts:" + countStr);

            // Emit 1: keyed by w1, related = w2
            outKey.setDecade(decade);
            outKey.setWord(new Text(w1));
            outKey.setPair(true);
            outKey.setRelatedWord(new Text(w2));
            context.write(outKey, outValue);

            // Emit 2: keyed by w2, related = w1
            // For the multi-step join strategy, we only need to process the pair once
            // (keyed by the first word) to attach c1, and then forward it to attach c2.
            // So this second emission is intentionally disabled.
            //
            // outKey.setDecade(decade);
            // outKey.setWord(new Text(w2));
            // outKey.setPair(true);
            // outKey.setRelatedWord(new Text(w1));
            // context.write(outKey, outValue);

        } catch (Exception e) {
            // Handle any parsing/number format issues gracefully
            // Optionally log to stderr for debugging
            System.err.println("Failed to parse line in JoinMapper: " + line);
            e.printStackTrace();
        }
    }
}


