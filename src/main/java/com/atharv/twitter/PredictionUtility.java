package com.atharv.twitter;

import org.apache.spark.ml.PipelineModel;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import java.util.Collections;
import java.io.Serializable;

/**
 * Command-Line Utility for Sentiment Prediction.
 * Takes one tweet as a command-line argument and prints the result to standard output (stdout).
 */
public class PredictionUtility implements Serializable {

    private static final String MODEL_HDFS_PATH = "hdfs://localhost:9000/user/atharv/twitter/model/sentiment_lr_model";

    public static void main(String[] args) {
        if (args.length == 0) {
            System.err.println("Error: Tweet text must be provided as a command-line argument.");
            System.exit(1);
        }
        
        // The first argument is the tweet text
        String tweet = args[0];

        // Start Spark Session (local master is mandatory for speed)
        SparkSession spark = SparkSession
                .builder()
                .appName("PredictionUtility")
                .master("local[*]") 
                .getOrCreate();

        try {
            // 1. Load the pre-trained model (This is the slow part, but happens once per execution)
            PipelineModel model = PipelineModel.load(MODEL_HDFS_PATH);

            // 2. Create DataFrame from input tweet
            Dataset<Row> inputData = spark.createDataFrame(
                Collections.singletonList(new Tweet(tweet)), Tweet.class);

            // 3. Apply model and get prediction
            Dataset<Row> predictionResult = model.transform(inputData);
            
            Row resultRow = predictionResult.select("prediction").head();
            double prediction = resultRow.getDouble(0);

            String sentiment = (prediction == 0.0) ? "Negative" : "Positive";

            // 4. Output result as a simple string to stdout
            System.out.println("RESULT_SENTIMENT: " + sentiment);
            
        } catch (Exception e) {
            System.err.println("Error during Spark processing: " + e.getMessage());
            System.exit(1);
        } finally {
            spark.stop();
        }
    }
    
    // Simple JavaBean class for Spark DataFrame creation (Schema must match training)
    public static class Tweet implements Serializable {
        private String text;

        public Tweet() {}
        public Tweet(String text) { this.text = text; }
        
        public String getText() { return text; }
        public void setText(String text) { this.text = text; }
        
        // Dummy column required for schema consistency
        public double getLabel_raw() { return 0.0; }
        public void setLabel_raw(double label_raw) { /* ignored */ }
    }
}
