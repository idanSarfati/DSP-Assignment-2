package com.example.llr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

public class DecadeWritable implements WritableComparable<DecadeWritable> {

    private int decade;
    private Text word;
    private boolean isPair;
    private Text relatedWord;

    // Empty constructor required by Hadoop
    public DecadeWritable() {
        this.word = new Text();
        this.relatedWord = null;
    }

    public DecadeWritable(int decade, Text word, boolean isPair, Text relatedWord) {
        this.decade = decade;
        this.word = word == null ? new Text() : word;
        this.isPair = isPair;
        this.relatedWord = relatedWord;
    }

    public int getDecade() {
        return decade;
    }

    public Text getWord() {
        return word;
    }

    public boolean isPair() {
        return isPair;
    }

    public Text getRelatedWord() {
        return relatedWord;
    }

    public void setDecade(int decade) {
        this.decade = decade;
    }

    public void setWord(Text word) {
        this.word = word;
    }

    public void setPair(boolean pair) {
        isPair = pair;
    }

    public void setRelatedWord(Text relatedWord) {
        this.relatedWord = relatedWord;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(decade);

        if (word == null) {
            word = new Text();
        }
        word.write(out);

        out.writeBoolean(isPair);

        // Handle potential null for relatedWord
        boolean hasRelated = relatedWord != null;
        out.writeBoolean(hasRelated);
        if (hasRelated) {
            relatedWord.write(out);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        decade = in.readInt();

        if (word == null) {
            word = new Text();
        }
        word.readFields(in);

        isPair = in.readBoolean();

        boolean hasRelated = in.readBoolean();
        if (hasRelated) {
            if (relatedWord == null) {
                relatedWord = new Text();
            }
            relatedWord.readFields(in);
        } else {
            relatedWord = null;
        }
    }

    @Override
    public int compareTo(DecadeWritable other) {
        // 1. Compare decade (ascending)
        int cmp = Integer.compare(this.decade, other.decade);
        if (cmp != 0) {
            return cmp;
        }

        // 2. Compare word (ascending)
        if (this.word == null && other.word != null) {
            return -1;
        } else if (this.word != null && other.word == null) {
            return 1;
        } else if (this.word != null && other.word != null) {
            cmp = this.word.compareTo(other.word);
            if (cmp != 0) {
                return cmp;
            }
        }

        // 3. Compare isPair (false must come before true)
        cmp = Boolean.compare(this.isPair, other.isPair);
        if (cmp != 0) {
            return cmp;
        }

        // 4. Compare relatedWord (ascending)
        if (this.relatedWord == null && other.relatedWord != null) {
            return -1;
        } else if (this.relatedWord != null && other.relatedWord == null) {
            return 1;
        } else if (this.relatedWord != null && other.relatedWord != null) {
            cmp = this.relatedWord.compareTo(other.relatedWord);
            if (cmp != 0) {
                return cmp;
            }
        }

        return 0;
    }

    @Override
    public int hashCode() {
        return Objects.hash(decade, word, isPair, relatedWord);
    }

    @Override
    public String toString() {
        String related = relatedWord == null ? "" : relatedWord.toString();
        return decade + "\t" + word + "\t" + isPair + "\t" + related;
    }
}


