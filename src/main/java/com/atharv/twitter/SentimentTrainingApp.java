package com.atharv.twitter;

import org.apache.spark.ml.Pipeline;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.ml.classification.LogisticRegression;
import org.apache.spark.ml.feature.HashingTF;
import org.apache.spark.ml.feature.StopWordsRemover;
import org.apache.spark.ml.feature.Tokenizer;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.StructField;
// Import DataTypes for schema definition
import static org.apache.spark.sql.types.DataTypes.*; 

public class SentimentTrainingApp {

    // HDFS paths for input data and output model
    private static final String INPUT_PATH = "hdfs:///user/atharv/twitter/input/training.1600000.processed.noemoticon.csv";
    private static final String MODEL_PATH = "hdfs:///user/atharv/twitter/model/sentiment_lr_model";

    // EXPLICIT SCHEMA DEFINITION to prevent memory-intensive schema inference (FIXES OOM KILL)
    private static final StructType SCHEMA = new StructType(new StructField[]{
            new StructField("_c0", DoubleType, false, org.apache.spark.sql.types.Metadata.empty()), // Sentiment Label (0 or 4)
            new StructField("_c1", LongType, false, org.apache.spark.sql.types.Metadata.empty()),    // ID
            new StructField("_c2", StringType, false, org.apache.spark.sql.types.Metadata.empty()),  // Date
            new StructField("_c3", StringType, false, org.apache.spark.sql.types.Metadata.empty()),  // Query
            new StructField("_c4", StringType, false, org.apache.spark.sql.types.Metadata.empty()),  // User
            new StructField("_c5", StringType, false, org.apache.spark.sql.types.Metadata.empty())   // Tweet Text
    });

    public static void main(String[] args) {
        // 1. Initialize Spark Session
        // Master "yarn" tells Spark to run this job distributedly on your Hadoop YARN cluster
        SparkSession spark = SparkSession
                .builder()
                .appName("TwitterSentimentTrainer")
                .config("spark.submit.deployMode", "client")
                .getOrCreate();

        try {
            // 2. Data Loading and Initial Cleaning
            // Use .schema(SCHEMA) to skip inferSchema and save executor memory
            Dataset<Row> rawData = spark.read()
                    .format("csv")
                    .option("header", "false")
                    .schema(SCHEMA) // Applying the explicit schema (The FIX for OOM Kill)
                    .load(INPUT_PATH)
                    .withColumnRenamed("_c0", "label_raw")
                    .withColumnRenamed("_c5", "text");

            // Map the label column: 0 -> 0.0 (Negative), 4 -> 1.0 (Positive)
            // Fix applied: Correctly using .cast(DoubleType)
            Dataset<Row> trainingData = rawData
                    .withColumn("label", rawData.col("label_raw").cast(DoubleType))
                    .filter(rawData.col("text").isNotNull())
                    .select("label", "text");

            // 3. Define the ML Pipeline Stages

            // Stage 1: Tokenizer - Splits text into individual words
            Tokenizer tokenizer = new Tokenizer()
                    .setInputCol("text")
                    .setOutputCol("words");

            // Stage 2: StopWordsRemover - Removes common, uninformative words
            StopWordsRemover stopWordsRemover = new StopWordsRemover()
                    .setInputCol(tokenizer.getOutputCol())
                    .setOutputCol("filtered_words");

            // Stage 3: Feature Vectorization (HashingTF) - Converts words to numerical feature vectors
            HashingTF hashingTF = new HashingTF()
                    .setNumFeatures(10000) 
                    .setInputCol(stopWordsRemover.getOutputCol())
                    .setOutputCol("features");

            // Stage 4: Classifier - Logistic Regression (The model algorithm)
            LogisticRegression lr = new LogisticRegression()
                    .setMaxIter(10)
                    .setRegParam(0.01)
                    .setElasticNetParam(0.0);

            // 4. Chain the Stages into a Pipeline
            Pipeline pipeline = new Pipeline().setStages(new org.apache.spark.ml.PipelineStage[]{
                    tokenizer,
                    stopWordsRemover,
                    hashingTF,
                    lr
            });

            // 5. Train the Model (This is the long, distributed computation part)
            System.out.println("Starting model training on 1.6M tweets...");
            PipelineModel model = pipeline.fit(trainingData);
            System.out.println("Model training complete.");

            // 6. Save the Trained Model to HDFS
            model.write().overwrite().save(MODEL_PATH);
            System.out.println("Model saved successfully to: " + MODEL_PATH);

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            spark.stop();
        }
    }
}
