package com.thesis.streaming;

import java.time.Duration;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.thesis.model.StreamingEvent;
import com.thesis.operators.FcntUserDPOperator;

/**
 * Generic continual-observation DP count job for prepared streaming datasets.
 *
 * The job consumes standardized JSON records from Kafka, maps them to
 * StreamingEvent, and runs the unified truncation + SVT + binary tree pipeline
 * as a single keyed state machine.
 */
public class DPCountJob {

    private static final String DEFAULT_DATASET = "stream";
    private static final String DEFAULT_BOOTSTRAP = "localhost:9092";
    private static final long DEFAULT_RELEASE_EVERY = 25_000L;
    private static final String DEFAULT_OUTPUT_DIR = "output/dp-releases";
    private static final String DEFAULT_OFFSET = "earliest";
    private static final String DEFAULT_GROUP_ID = "flink-dp-group";

    public static void main(String[] args) throws Exception {
        String kafkaBootstrap = readArg(args, "kafkaBootstrap", DEFAULT_BOOTSTRAP);
        String datasetName = readArg(args, "dataset", DEFAULT_DATASET);
        String topic = readArg(args, "topic", deriveTopic(datasetName));
        String outputDir = readArg(args, "outputDir", DEFAULT_OUTPUT_DIR);
        String offset = readArg(args, "offset", DEFAULT_OFFSET);
        long releaseEvery = readLongArg(args, "releaseEvery", DEFAULT_RELEASE_EVERY);
        String groupId = DEFAULT_GROUP_ID;

        Configuration conf = new Configuration();
        conf.setInteger(RestOptions.PORT, 8082);
        conf.setString(RestOptions.BIND_PORT, "8082-8092");
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);
        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        System.out.printf("Starting DP job for dataset '%s' on topic '%s' with offset '%s'%n",
            datasetName, topic, offset);
        System.out.printf("Writing releases to '%s'%n", outputDir);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets("latest".equalsIgnoreCase(offset)
                        ? OffsetsInitializer.latest()
                        : OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<StreamingEvent> stream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Dataset Kafka Source")
                .map(new JsonToStreamingEvent())
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<StreamingEvent>forBoundedOutOfOrderness(Duration.ofDays(1))
                                .withTimestampAssigner((event, ts) -> event.timestamp));

        double epsilon = readDoubleArg(args, "epsilon", 1.0);
        double beta = readDoubleArg(args, "beta", 0.1);
        double theta = readDoubleArg(args, "theta", 1.0);
        long initialTau = readLongArg(args, "initialTau", 64L);

        DataStream<String> releaseCsv = stream
            .keyBy(event -> "global-dp")
            .process(new FcntUserDPOperator(epsilon / 2.0, epsilon / 2.0, beta, theta, initialTau, releaseEvery))
            .map(release -> String.join(",",
                Long.toString(release.t),
                Long.toString(release.tau),
                Long.toString(release.svtEpochI),
                Long.toString(release.exactCount),
                Long.toString(release.effectiveCount),
                Long.toString(release.kappaDt),
                        String.format("%.0f", release.noisyCount)) + System.lineSeparator());

        releaseCsv.addSink(new LocalCsvSink(outputDir, datasetName, topic, offset));

        env.execute("Dataset - Continual Observation under User-Level DP [" + datasetName + "]");
    }

    private static String deriveTopic(String dataset) {
        String normalized = dataset
                .toLowerCase()
                .replaceAll("[^a-z0-9_-]", "-")
                .replace('_', '-');
        return normalized.isBlank() ? "stream" : normalized;
    }

    private static String readArg(String[] args, String key, String defaultValue) {
        if (args == null) {
            return defaultValue;
        }
        String prefix = "--" + key + "=";
        for (String arg : args) {
            if (arg != null && arg.startsWith(prefix)) {
                String value = arg.substring(prefix.length()).trim();
                return value.isEmpty() ? defaultValue : value;
            }
        }
        return defaultValue;
    }

    private static double readDoubleArg(String[] args, String key, double defaultValue) {
        String value = readArg(args, key, Double.toString(defaultValue));
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    private static long readLongArg(String[] args, String key, long defaultValue) {
        String value = readArg(args, key, Long.toString(defaultValue));
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    public static class JsonToStreamingEvent implements org.apache.flink.api.common.functions.MapFunction<String, StreamingEvent> {
        @Override
        public StreamingEvent map(String json) throws Exception {
            ObjectMapper mapper = new ObjectMapper();
            JsonNode node = mapper.readTree(json);

            StreamingEvent event = new StreamingEvent();
            event.userId = firstText(node, "userId", "customerId", "srcIp");
            event.itemId = firstText(node, "itemId", "movieId", "dstIp");
            event.timestamp = firstLong(node, 0L, "timestamp", "emitTs");
            event.payload = firstText(node, "payload", "rating", "protocol");
            event.emitTs = firstLong(node, 0L, "emitTs");
            return event;
        }

        private static String firstText(JsonNode node, String... fieldNames) {
            for (String fieldName : fieldNames) {
                if (node.hasNonNull(fieldName)) {
                    return node.get(fieldName).asText();
                }
            }
            return null;
        }

        private static long firstLong(JsonNode node, long defaultValue, String... fieldNames) {
            for (String fieldName : fieldNames) {
                if (node.hasNonNull(fieldName)) {
                    return node.get(fieldName).asLong();
                }
            }
            return defaultValue;
        }
    }

    private static final class LocalCsvSink extends RichSinkFunction<String> {
        private final String outputDir;
        private final String datasetName;
        private final String topic;
        private final String offset;
        private transient BufferedWriter writer;

        private LocalCsvSink(String outputDir, String datasetName, String topic, String offset) {
            this.outputDir = outputDir;
            this.datasetName = datasetName;
            this.topic = topic;
            this.offset = offset;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            Path outputDirectory = Paths.get(outputDir);
            Files.createDirectories(outputDirectory);
            Path outputFile = outputDirectory.resolve(String.format("dp-releases-%s-%s-%s.csv",
                    datasetName, topic, offset));
            writer = Files.newBufferedWriter(
                    outputFile,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE);
                writer.write("t,tau,svtEpochI,exactCount,effectiveCount,kappaDt,noisyCount");
            writer.newLine();
            writer.flush();
        }

        @Override
        public synchronized void invoke(String value, Context context) throws IOException {
            writer.write(value);
            writer.flush();
        }

        @Override
        public void close() throws Exception {
            if (writer != null) {
                writer.flush();
                writer.close();
            }
        }
    }
}

