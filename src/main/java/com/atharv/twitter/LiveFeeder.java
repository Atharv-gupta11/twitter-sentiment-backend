package com.atharv.twitter;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Paths;

public class LiveFeeder {

    private static final int PORT = 9999;
    private static final String DATA_FILE_PATH = "/home/atharv/training.1600000.processed.noemoticon.csv";

    public static void main(String[] args) {
        System.out.println("Starting Java Live Feeder...");

        try (
            // 1. Create a server socket, listening on the designated port
            ServerSocket serverSocket = new ServerSocket(PORT);
            BufferedReader fileReader = Files.newBufferedReader(Paths.get(DATA_FILE_PATH))
        ) {
            System.out.println("Feeder is running on port " + PORT + ". Waiting for Spark connection...");

            // 2. Wait for the Spark Streaming client to connect
            Socket clientSocket = serverSocket.accept();
            System.out.println("Spark Client connected. Streaming data...");

            // 3. Set up output stream to the Spark client
            PrintWriter out = new PrintWriter(clientSocket.getOutputStream(), true);

            String line;
            long tweetCount = 0;
            long startTime = System.currentTimeMillis();

            // 4. Read the CSV line by line and send to Spark
            while ((line = fileReader.readLine()) != null) {
                // The raw CSV line is the data we send (e.g., "0,"1467810369",...,"Text of the tweet")
                out.println(line);
                tweetCount++;

                // Slow down the stream slightly to simulate real-time API latency
                if (tweetCount % 1000 == 0) {
                    Thread.sleep(100);
                }
            }

            long endTime = System.currentTimeMillis();
            System.out.printf("--- Streaming complete. Sent %d tweets in %.2f seconds. ---\n",
                tweetCount, (endTime - startTime) / 1000.0);

        } catch (java.net.BindException e) {
            System.err.println("ERROR: Port " + PORT + " is already in use. Stop the conflicting process.");
        } catch (java.io.FileNotFoundException e) {
            System.err.println("ERROR: Data file not found at " + DATA_FILE_PATH);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
