package com.atharv.twitter.controller;

import org.apache.spark.ml.PipelineModel;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import static org.apache.spark.sql.types.DataTypes.DoubleType;

// We need @CrossOrigin to allow the browser frontend to connect
@CrossOrigin(origins = "*") 
@RestController
@RequestMapping("/api/sentiment")
@Component
public class SentimentController {

    private static final String MODEL_HDFS_PATH = "hdfs://localhost:9000/user/atharv/twitter/model/sentiment_lr_model";
    private PipelineModel model;
    private SparkSession predictionSpark;

    @PostConstruct
    public void loadModel() {
        System.out.println("Starting Spark session for model loading...");
        
        // Use a local Spark session for low-latency API prediction
        this.predictionSpark = SparkSession
                .builder()
                .appName("SentimentAPIPrediction")
                .master("local[*]") 
                .getOrCreate();

        try {
            this.model = PipelineModel.load(MODEL_HDFS_PATH);
            System.out.println("SUCCESS: Spark ML Model loaded from HDFS: " + MODEL_HDFS_PATH);
        } catch (Exception e) {
            System.err.println("ERROR: Failed to load model from HDFS.");
            e.printStackTrace();
            System.exit(1);
        }
    }

    @PostMapping("/predict")
    public Map<String, String> predictSentiment(@RequestBody Map<String, String> payload) {
        String tweet = payload.get("tweet");
        
        // Create a single-row DataFrame for the input tweet
        Dataset<Row> inputData = predictionSpark.createDataFrame(
            Collections.singletonList(new Tweet(tweet)), Tweet.class);

        // Apply the loaded pipeline model (Preprocessing -> Feature Extraction -> Prediction)
        Dataset<Row> predictionResult = model.transform(inputData);
        
        Row resultRow = predictionResult.select("prediction").head();
        double prediction = resultRow.getDouble(0);

        // Map Spark's numeric prediction (0.0 or 1.0) back to human-readable sentiment
        String sentiment = (prediction == 0.0) ? "Negative" : "Positive";

        Map<String, String> response = new HashMap<>();
        response.put("tweet", tweet);
        response.put("sentiment", sentiment);
        response.put("prediction_raw", String.valueOf(prediction));

        return response;
    }
    
    // Simple Java Bean class needed for Spark DataFrame creation
    public static class Tweet implements java.io.Serializable {
        private String text;

        public Tweet() {}
        public Tweet(String text) { this.text = text; }
        
        public String getText() { return text; }
        public void setText(String text) { this.text = text; }
        
        // Dummy column for prediction consistency
        public double getLabel_raw() { return 0.0; }
        public void setLabel_raw(double label_raw) { /* ignored */ }
    }
}
