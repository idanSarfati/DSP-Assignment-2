package com.example.llr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.util.Set;

/**
 * Mapper for processing Google 1-gram records to produce unigram counts (c1).
 *
 * Expected input format per line (tab-delimited):
 *   word    year    match_count   ...
 *
 * Emission format (to align with JoinMapper so they share the same reducer):
 *   Key: DecadeWritable(decade, word, isPair = false, related = null)
 *   Val: "counts:" + match_count
 *
 * The {@code isPair = false} flag ensures these unigram records are ordered
 * before any bigram records that share the same (decade, word) key, which is
 * useful for join-style reducers that first consume c1 and then c12 entries.
 */
public class UnigramMapper extends Mapper<LongWritable, Text, DecadeWritable, Text> {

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
            // Google 1-gram format: word<TAB>year<TAB>match_count...
            String[] fields = line.split("\t");
            if (fields.length < 3) {
                // Not enough fields; ignore malformed line
                return;
            }

            String word = fields[0].trim();
            String yearStr = fields[1].trim();
            String countStr = fields[2].trim();

            // Validate word using NLPUtils
            if (!NLPUtils.isValid(word, stopWords)) {
                return;
            }

            int year = Integer.parseInt(yearStr);
            int decade = (year / 10) * 10;

            // Prepare value: "counts:<match_count>"
            outValue.set("counts:" + countStr);

            // Key: DecadeWritable(decade, word, isPair = false, related = null)
            outKey.setDecade(decade);
            outKey.setWord(new Text(word));
            outKey.setPair(false);
            outKey.setRelatedWord(null);

            context.write(outKey, outValue);

        } catch (Exception e) {
            // Handle any parsing/number format issues gracefully
            System.err.println("Failed to parse line in UnigramMapper: " + line);
            e.printStackTrace();
        }
    }
}


