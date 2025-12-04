package com.example.llr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import java.io.IOException;

public class WordCountStep {

    /**
     * Mapper for counting total words per decade from 1-gram data.
     * Input format (Google N-Gram): ngram \t year \t match_count ...
     * Emits: (decade, match_count)
     */
    public static class WordCountMapper extends Mapper<LongWritable, Text, IntWritable, LongWritable> {

        private final IntWritable outDecade = new IntWritable();
        private final LongWritable outCount = new LongWritable();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.isEmpty()) {
                return;
            }

            String[] parts = line.split("\t");
            if (parts.length < 3) {
                return; // malformed line, ignore
            }

            try {
                int year = Integer.parseInt(parts[1]);
                long matchCount = Long.parseLong(parts[2]);

                int decade = (year / 10) * 10;
                outDecade.set(decade);
                outCount.set(matchCount);

                context.write(outDecade, outCount);
            } catch (NumberFormatException e) {
                // Ignore malformed numeric fields
            }
        }
    }

    /**
     * Reducer for summing total words per decade.
     * Input: (decade, [match_count1, match_count2, ...])
     * Output: (decade, total_match_count)
     */
    public static class WordCountReducer extends Reducer<IntWritable, LongWritable, IntWritable, LongWritable> {

        private final LongWritable outTotal = new LongWritable();

        @Override
        protected void reduce(IntWritable key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0L;
            for (LongWritable v : values) {
                sum += v.get();
            }
            outTotal.set(sum);
            context.write(key, outTotal);
        }
    }

    /**
     * Configure and run the MapReduce job that counts total words per decade.
     *
     * @param conf       Hadoop configuration
     * @param inputPath  input path (e.g., HDFS/S3 path to 1-gram data)
     * @param outputPath output path for the decade counts
     * @return true if the job completes successfully
     * @throws Exception if job submission or execution fails
     */
    public static boolean run(Configuration conf, String inputPath, String outputPath) throws Exception {
        // Use the provided Configuration without creating a new one
        Job job = Job.getInstance(conf, "Word Count");
        job.setJarByClass(WordCountStep.class);

        // Mapper / Reducer
        job.setMapperClass(WordCountMapper.class);
        job.setReducerClass(WordCountReducer.class);

        // Output key/value classes
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(LongWritable.class);

        // Input / Output formats
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        // Paths
        FileInputFormat.setInputPaths(job, new Path(inputPath));
        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        return job.waitForCompletion(true);
    }
}


