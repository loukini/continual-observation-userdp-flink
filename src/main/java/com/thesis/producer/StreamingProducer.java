package com.thesis.producer;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Kafka producer that streams a prepared dataset line-by-line.
 *
 * Each CSV line represents one time step in the stream:
 *   itemId, userId, value, date
 *
 * The producer emits standardized JSON messages to a dataset-specific topic.
 */
public class StreamingProducer {

    private static final String DEFAULT_INPUT = "data/stream";
    private static final String DEFAULT_TOPIC = "stream";
    private static final String DEFAULT_BOOTSTRAP = "localhost:9092";

    public static void main(String[] args) throws Exception {
        String inputPath = resolveStreamPath(args);
        String datasetName = deriveDatasetName(inputPath);
        String topic = resolveTopic(args, datasetName);
        String bootstrap = resolveBootstrap(args);
        String rateArg = readArg(args, "productionRate");
        int productionRate = (rateArg != null) ? Integer.parseInt(rateArg) : -1;

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        ObjectMapper mapper = new ObjectMapper();

        System.out.println("Reading prepared stream from: " + inputPath);
        System.out.println("Kafka bootstrap: " + bootstrap);
        System.out.println("Kafka topic: " + topic);

        int sentCount = streamPreparedInput(producer, mapper, Paths.get(inputPath), topic, productionRate);

        System.out.printf("Finished. Total records streamed: %,d%n", sentCount);
        producer.close();
    }

    private static int streamPreparedInput(KafkaProducer<String, String> producer, ObjectMapper mapper, Path inputPath,
            String topic, int productionRate)
            throws Exception {
        if (Files.isDirectory(inputPath)) {
            Path partsDir = inputPath.resolve("parts");
            if (Files.isDirectory(partsDir)) {
                return streamDirectory(producer, mapper, partsDir, topic, productionRate);
            }
            return streamDirectory(producer, mapper, inputPath, topic, productionRate);
        }

        if (inputPath.getFileName().toString().equals("manifest.json")) {
            return streamDirectory(producer, mapper, inputPath.getParent().resolve("parts"), topic, productionRate);
        }

        return streamCsvFile(producer, mapper, inputPath, topic, productionRate);
    }

    private static int streamDirectory(KafkaProducer<String, String> producer, ObjectMapper mapper, Path partsDir,
            String topic, int productionRate)
            throws Exception {
        List<Path> csvFiles = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(partsDir, "part-*.csv")) {
            for (Path path : stream) {
                csvFiles.add(path);
            }
        }

        csvFiles.sort(Comparator.comparing(path -> path.getFileName().toString()));

        int sentCount = 0;
        for (Path csvFile : csvFiles) {
            System.out.println("Streaming part: " + csvFile);
            sentCount += streamCsvFile(producer, mapper, csvFile, sentCount, topic, productionRate);
        }
        return sentCount;
    }

    private static int streamCsvFile(KafkaProducer<String, String> producer, ObjectMapper mapper, Path csvPath,
            String topic, int productionRate)
            throws Exception {
        return streamCsvFile(producer, mapper, csvPath, 0, topic, productionRate);
    }

    private static int streamCsvFile(KafkaProducer<String, String> producer, ObjectMapper mapper, Path csvPath,
            int offset, String topic, int productionRate)
            throws Exception {
        int sentCount = 0;
        try (BufferedReader reader = new BufferedReader(new FileReader(csvPath.toFile()))) {
            String line;
            boolean isHeader = true;

            long nanosPerEvent = (productionRate > 0) ? (1_000_000_000L / productionRate) : 0;
            long nextSendTime = System.nanoTime();

            while ((line = reader.readLine()) != null) {
                if (isHeader) {
                    isHeader = false;
                    continue;
                }

                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }

                String[] parts = line.split(",", 4);
                if (parts.length < 4) {
                    continue;
                }

                String itemId = parts[0];
                String userId = parts[1];
                String value = parts[2];
                String date = parts[3];

                ObjectNode jsonNode = mapper.createObjectNode();
                jsonNode.put("userId", userId);
                jsonNode.put("itemId", itemId);
                jsonNode.put("rating", Integer.parseInt(value));
                jsonNode.put("date", date);
                jsonNode.put("timestamp", LocalDate.parse(date)
                        .atStartOfDay(ZoneOffset.UTC)
                        .toInstant().toEpochMilli());

                if (productionRate > 0) {
                    while (System.nanoTime() < nextSendTime) {
                        // Busy wait
                    }
                }
                nextSendTime += nanosPerEvent;

                String jsonString = mapper.writeValueAsString(jsonNode);
                producer.send(new ProducerRecord<>(topic, userId, jsonString));
                sentCount++;

                int totalSent = offset + sentCount;
                if (totalSent % 100_000 == 0) {
                    System.out.printf("Sent %,d records to Kafka topic '%s'...%n", totalSent, topic);
                }
            }
        }
        return sentCount;
    }

    /**
     * Resolves the path to the prepared streaming dataset.
     * Accepts a manifest, a prepared directory, or the legacy single CSV.
     */
    private static String resolveStreamPath(String[] args) {
        String inputArg = readArg(args, "input");
        if (inputArg != null && !inputArg.isBlank()) {
            return inputArg;
        }

        if (args != null && args.length > 0 && args[0] != null && !args[0].isBlank() && !args[0].startsWith("--")) {
            return args[0];
        }

        String[] candidates = {
            DEFAULT_INPUT,
            "data/stream/manifest.json",
            "data/stream.csv"
        };

        for (String candidate : candidates) {
            Path path = Paths.get(candidate);
            if (Files.exists(path)) {
                return path.toString();
            }
        }

        return candidates[0];
    }

    private static String resolveTopic(String[] args, String datasetName) {
        String explicitTopic = readArg(args, "topic");
        if (explicitTopic != null && !explicitTopic.isBlank()) {
            return explicitTopic;
        }
        String normalized = datasetName
                .toLowerCase()
                .replaceAll("[^a-z0-9_-]", "-")
                .replace('_', '-');
        return normalized.isBlank() ? DEFAULT_TOPIC : normalized;
    }

    private static String resolveBootstrap(String[] args) {
        String explicitBootstrap = readArg(args, "bootstrap");
        if (explicitBootstrap == null || explicitBootstrap.isBlank()) {
            explicitBootstrap = readArg(args, "kafkaBootstrap");
        }
        return (explicitBootstrap == null || explicitBootstrap.isBlank()) ? DEFAULT_BOOTSTRAP : explicitBootstrap;
    }

    private static String deriveDatasetName(String inputPath) {
        Path input = Paths.get(inputPath);
        if (input.getFileName() == null) {
            return "stream";
        }
        String fileName = input.getFileName().toString();
        if ("manifest.json".equals(fileName) || "parts".equals(fileName)) {
            Path parent = input.getParent();
            if (parent != null && parent.getFileName() != null) {
                return parent.getFileName().toString();
            }
        }
        return fileName;
    }

    private static String readArg(String[] args, String key) {
        if (args == null) {
            return null;
        }
        String prefix = "--" + key + "=";
        for (String arg : args) {
            if (arg != null && arg.startsWith(prefix)) {
                return arg.substring(prefix.length()).trim();
            }
        }
        return null;
    }
}