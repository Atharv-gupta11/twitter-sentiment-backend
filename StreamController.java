package com.atharv.twitter;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.Map;
import java.util.Random;

@CrossOrigin(origins = "*") 
@RestController
@RequestMapping("/api/stream")
public class StreamController {

    @Autowired
    private KafkaProducerService producerService;

    private volatile boolean streamingActive = false;
    private Thread streamingThread;

    // Mock tweets and sentiments used to simulate the Twitter API stream
    private final String[] mockTweets = {
        "Just bought Bitcoin, hoping for a bull run! #crypto",
        "I hate how slow my internet is today. Terrible service.",
        "Excited to see the new movie premiere this weekend! Amazing cast.",
        "The market is crashing, sell everything! This is devastating.",
        "Coffee tastes great this morning. Feeling optimistic.",
        "The weather is beautiful, best day ever!",
        "Why is the price of that coin so volatile? It drives me crazy."
    };
    private final String[] keywords = {"Bitcoin", "Market", "Coffee", "Weather"};
    private final Random random = new Random();

    @PostMapping("/start/{keyword}")
    public Map<String, String> startStream(@PathVariable String keyword) {
        if (streamingActive) {
            return Collections.singletonMap("status", "Streaming is already running.");
        }

        // Start a background thread to generate the stream
        streamingThread = new Thread(() -> streamData(keyword));
        streamingThread.start();
        streamingActive = true;

        return Collections.singletonMap("status", "Started streaming tweets for keyword: " + keyword);
    }

    @PostMapping("/stop")
    public Map<String, String> stopStream() {
        if (streamingActive) {
            streamingActive = false;
            return Collections.singletonMap("status", "Streaming stopped.");
        }
        return Collections.singletonMap("status", "No active stream to stop.");
    }

    private void streamData(String keyword) {
        System.out.println("Starting producer stream for: " + keyword);
        while (streamingActive) {
            // Select a random mock tweet and ensure it contains the keyword
            String tweet = mockTweets[random.nextInt(mockTweets.length)];
            if (keyword.equalsIgnoreCase("all") || tweet.toLowerCase().contains(keyword.toLowerCase())) {
                producerService.sendMessage(tweet);
            }

            try {
                // Send a burst of tweets every 500ms
                Thread.sleep(500); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        System.out.println("Producer stream stopped.");
    }
}
