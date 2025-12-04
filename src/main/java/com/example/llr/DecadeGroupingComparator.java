package com.example.llr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

/**
 * Grouping comparator for secondary sort pattern.
 * Groups records by (decade, word) so that unigrams (isPair=false) 
 * arrive at the reducer before bigrams (isPair=true) for the same word.
 * This enables efficient reduce-side joins.
 */
public class DecadeGroupingComparator extends WritableComparator {

    public DecadeGroupingComparator() {
        super(DecadeWritable.class, true);
    }

    @Override
    @SuppressWarnings("rawtypes")
    public int compare(WritableComparable a, WritableComparable b) {
        DecadeWritable key1 = (DecadeWritable) a;
        DecadeWritable key2 = (DecadeWritable) b;

        // 1. Compare decade
        int cmp = Integer.compare(key1.getDecade(), key2.getDecade());
        if (cmp != 0) {
            return cmp;
        }

        // 2. Compare word (group by decade and word)
        Text word1 = key1.getWord();
        Text word2 = key2.getWord();

        if (word1 == null && word2 == null) {
            return 0;
        } else if (word1 == null) {
            return -1;
        } else if (word2 == null) {
            return 1;
        } else {
            return word1.compareTo(word2);
        }
    }
}
