package com.example.llr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Driver class for running the full 3-step collocation pipeline.
 *
 * Usage:
 *   args[0] = 1-gram input path
 *   args[1] = 2-gram input path
 *   args[2] = output base path
 *   args[3] = stop words file path
 */
public class CollocationDriver extends Configured implements Tool {

    private static final String STEP1_COUNTS_DIR = "step1_counts";
    private static final String STEP2_PARTIAL_DIR = "step2_partial";
    private static final String STEP3_FINAL_DIR = "final_result";

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: CollocationDriver <1gram-path> <2gram-path> <output-path> <stopwords-path>");
            return -1;
        }

        String oneGramPath = args[0];
        String twoGramPath = args[1];
        String outputBasePath = args[2];
        String stopWordsPath = args[3];

        Configuration conf = getConf();
        conf.set("stop.words.path", stopWordsPath);

        // ------------------------------------------------------------------
        // Job 1: Count total words per decade (N)
        // ------------------------------------------------------------------
        String step1Output = outputBasePath + "/" + STEP1_COUNTS_DIR;
        boolean success = WordCountStep.run(conf, oneGramPath, step1Output);
        if (!success) {
            System.err.println("Job 1 (WordCountStep) failed.");
            return 1;
        }

        // ------------------------------------------------------------------
        // Job 2: Join Step 1 (Attach c1 to bigrams)
        // ------------------------------------------------------------------
        String step2Output = outputBasePath + "/" + STEP2_PARTIAL_DIR;
        if (!runJob2(conf, oneGramPath, twoGramPath, step2Output)) {
            System.err.println("Job 2 (Join Step 1) failed.");
            return 1;
        }

        // ------------------------------------------------------------------
        // Job 3: Join Step 2 (Attach c2, compute LLR, top-100 per decade)
        // ------------------------------------------------------------------
        String step3Output = outputBasePath + "/" + STEP3_FINAL_DIR;
        String totalCountPath = step1Output + "/part-r-00000";
        if (!runJob3(conf, oneGramPath, step2Output, totalCountPath, step3Output)) {
            System.err.println("Job 3 (FinalCollocationReducer) failed.");
            return 1;
        }

        return 0;
    }

    /**
     * Job 2: Reduce-side join to attach c1 to each bigram.
     *
     * Inputs:
     *   - 2-gram path with JoinMapper
     *   - 1-gram path with UnigramMapper
     *
     * Output (SequenceFile):
     *   - key:   DecadeWritable
     *   - value: Text ("partial:<w1>,<c1>,<c12>" from reducer)
     */
    private boolean runJob2(Configuration baseConf,
                            String oneGramPath,
                            String twoGramPath,
                            String outputPath) throws Exception {

        Configuration conf = new Configuration(baseConf);
        Job job = Job.getInstance(conf, "Collocation - Join Step 1 (Attach c1)");
        job.setJarByClass(CollocationDriver.class);

        // Map outputs
        job.setMapOutputKeyClass(DecadeWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(DecadePartitioner.class);
        job.setGroupingComparatorClass(DecadeGroupingComparator.class);

        // Reducer
        job.setReducerClass(JoinReducer.class);

        // Multiple inputs for 2-gram and 1-gram
        MultipleInputs.addInputPath(job, new Path(twoGramPath), TextInputFormat.class, JoinMapper.class);
        MultipleInputs.addInputPath(job, new Path(oneGramPath), TextInputFormat.class, UnigramMapper.class);

        // Output (SequenceFile) to preserve DecadeWritable keys
        job.setOutputKeyClass(DecadeWritable.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(SequenceFileOutputFormat.class);

        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        return job.waitForCompletion(true);
    }

    /**
     * Job 3: Attach c2, compute LLR, and keep top-100 collocations per decade.
     *
     * Inputs:
     *   - SequenceFile output of Job 2 (DecadeWritable, Text)
     *   - 1-gram path with UnigramMapper (for c2)
     *
     * Output:
     *   - Text: "Decade: <decade>, Pair: <w1>-<w2>"
     *   - DoubleWritable: LLR score
     */
    private boolean runJob3(Configuration baseConf,
                            String oneGramPath,
                            String step2OutputPath,
                            String totalCountPath,
                            String outputPath) throws Exception {

        Configuration conf = new Configuration(baseConf);
        conf.set("total.count.path", totalCountPath);

        Job job = Job.getInstance(conf, "Collocation - Join Step 2 (Attach c2 & LLR)");
        job.setJarByClass(CollocationDriver.class);

        // Mapper output (from both inputs): DecadeWritable, Text
        job.setMapOutputKeyClass(DecadeWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(DecadePartitioner.class);
        job.setGroupingComparatorClass(DecadeGroupingComparator.class);

        // Reducer
        job.setReducerClass(FinalCollocationReducer.class);

        // Input A: partial results from Job 2 (SequenceFile)
        MultipleInputs.addInputPath(job, new Path(step2OutputPath), SequenceFileInputFormat.class, Mapper.class);

        // Input B: 1-gram data again to provide c2 using UnigramMapper
        MultipleInputs.addInputPath(job, new Path(oneGramPath), TextInputFormat.class, UnigramMapper.class);

        // Output: final collocations as text with LLR scores
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws Exception {
        int res = ToolRunner.run(new CollocationDriver(), args);
        System.exit(res);
    }
}

