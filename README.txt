Assignment 2 - Collocation Extraction (MapReduce)
=================================================

Student Details:
----------------
Name: Idan Sarfati
ID: 209167188
Username: [Your University Username]

Partner Details (if applicable):
--------------------------------
Name: Eshed Hayun
ID: 212206692
Username: [Partner Username]

How to Run:
-----------
1. Upload the JAR file (produced by `mvn package`) to S3.
2. Run on AWS EMR using the Main Class: `com.example.llr.CollocationDriver`
3. Arguments required:
   <1gram-s3-path> <2gram-s3-path> <output-s3-path> <stopwords-s3-path>

Implementation Notes:
---------------------
1. **Secondary Sort**: Implemented `DecadePartitioner` and `DecadeGroupingComparator` to ensure Unigram counts ($c_1$) arrive at the reducer before Bigram counts ($c_{12}$), allowing efficient Reduce-Side Join.
2. **LLR Calculation**: Implemented the Log Likelihood Ratio formula. To satisfy the requirement of "descending order" for the strongest collocations, we utilized the $G^2$ statistic (multiplying the negative log probability by -2.0).
3. **Architecture**: The solution uses a 3-step Job chain:
   - Step 1: Calculate N (Total words per decade).
   - Step 2: Join Bigrams with $c_1$ (Unigram count).
   - Step 3: Join partial results with $c_2$, calculate score, and filter Top-100 per decade.

Output Location:
----------------
S3 Link: s3://[your-bucket-name]/output/
(Or see the attached output files in the reports folder).


