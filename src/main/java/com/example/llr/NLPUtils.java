package com.example.llr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

public class NLPUtils {

    // English letters only (at least one)
    private static final Pattern ENGLISH_WORD_PATTERN = Pattern.compile("^[A-Za-z]+$");
    // Hebrew letters only (Unicode Hebrew block, at least one)
    private static final Pattern HEBREW_WORD_PATTERN = Pattern.compile("^[\\p{IsHebrew}]+$");

    private NLPUtils() {
        // Utility class; prevent instantiation
    }

    /**
     * Load stop words from a path provided in the Hadoop Configuration under key "stop.words.path".
     * Uses Hadoop FileSystem so it works with local files and S3 (s3://) paths.
     *
     * @param conf Hadoop configuration
     * @return set of lower-cased stop words
     */
    public static Set<String> loadStopWords(Configuration conf) {
        String stopWordsPathStr = conf.get("stop.words.path");
        if (stopWordsPathStr == null || stopWordsPathStr.trim().isEmpty()) {
            throw new RuntimeException("Missing configuration: stop.words.path");
        }

        Path stopWordsPath = new Path(stopWordsPathStr);

        try {
            // Resolve the filesystem based on the URI of the stop words path
            FileSystem fs = stopWordsPath.getFileSystem(conf);
            if (!fs.exists(stopWordsPath)) {
                throw new RuntimeException("Stop words file does not exist: " + stopWordsPathStr);
            }

            Set<String> stopWords = new HashSet<>();
            try (FSDataInputStream in = fs.open(stopWordsPath);
                 BufferedReader reader = new BufferedReader(
                         new InputStreamReader(in, StandardCharsets.UTF_8))) {

                String line;
                while ((line = reader.readLine()) != null) {
                    String word = line.trim().toLowerCase(Locale.ROOT);
                    if (!word.isEmpty()) {
                        stopWords.add(word);
                    }
                }
            }

            return stopWords;
        } catch (IOException e) {
            throw new RuntimeException("Failed to load stop words from: " + stopWordsPathStr, e);
        }
    }

    /**
     * Check if a word is valid:
     * - not null/empty
     * - not a stop word
     * - composed only of Hebrew letters OR only of English letters (at least one character)
     *
     * @param word      the word to validate
     * @param stopWords set of stop words (lower-cased)
     * @return true if the word is valid according to the above rules
     */
    public static boolean isValid(String word, Set<String> stopWords) {
        if (word == null) {
            return false;
        }

        String trimmed = word.trim();
        if (trimmed.isEmpty()) {
            return false;
        }

        String normalized = trimmed.toLowerCase(Locale.ROOT);
        if (stopWords != null && stopWords.contains(normalized)) {
            return false;
        }

        // Must contain only English OR only Hebrew letters
        return ENGLISH_WORD_PATTERN.matcher(normalized).matches()
                || HEBREW_WORD_PATTERN.matcher(normalized).matches();
    }
}


