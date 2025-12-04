package com.example.llr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Partitioner that ensures all records with the same (decade, word)
 * are sent to the same reducer. This is required for the secondary
 * sort pattern with {@link DecadeWritable}.
 */
public class DecadePartitioner extends Partitioner<DecadeWritable, Text> {

    @Override
    public int getPartition(DecadeWritable key, Text value, int numPartitions) {
        if (numPartitions <= 0) {
            return 0;
        }

        int decade = key.getDecade();
        int wordHash = (key.getWord() == null) ? 0 : key.getWord().hashCode();

        int hash = decade * 127 + wordHash;
        return Math.abs(hash) % numPartitions;
    }
}


