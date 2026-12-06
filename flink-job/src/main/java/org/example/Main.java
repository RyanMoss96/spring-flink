package org.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.http.HttpSink;
import org.apache.flink.connector.http.sink.HttpSinkRequestEntry;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.charset.StandardCharsets;

public class Main {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5000); // Checkpoint every 5 seconds for fault tolerance

        // 1. Kafka source: broker:29092 is the listener for containers on the compose network
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("broker:29092")
                .setTopics("global-payment-events")
                .setGroupId("bu-finance-stream-group")
                // Resume from the group's offsets (committed to Kafka on each checkpoint);
                // only fall back to the beginning of the topic the very first time the group runs
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // 2. Configure the HTTP Sink pointing at the Spring Boot app running on the host.
        // Batch mode sends elements as a JSON array ("[e1,e2,...]"), which is what
        // POST /api/payments/batch expects (List<Map<String, Object>>).
        HttpSink<String> httpSink = HttpSink.<String>builder()
                .setEndpointUrl("http://host.docker.internal:8080/api/payments/batch")
                .setElementConverter((String json, org.apache.flink.api.connector.sink2.SinkWriter.Context ctx) ->
                        new HttpSinkRequestEntry("POST", json.getBytes(StandardCharsets.UTF_8)))
                .setProperty("http.sink.writer.request.mode", "batch")
                .setProperty("http.sink.request.batch.size", "100")
                .setProperty("http.sink.header.Content-Type", "application/json")
                .build();

        // 3. Define the Streaming Topology
        DataStream<String> rawStream = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");

        DataStream<String> filteredStream = rawStream.filter(new BusinessUnitFilter("bgotaxiprebooked"));

        // 4. Output directly to the Spring Boot REST endpoint
        filteredStream.sinkTo(httpSink);

        env.execute("BU-Finance-Async-HTTP-Pipeline");
    }

    /** Keeps only events for the given business unit; drops malformed JSON. */
    static class BusinessUnitFilter extends RichFilterFunction<String> {
        private final String businessUnit;
        private transient ObjectMapper mapper;

        BusinessUnitFilter(String businessUnit) {
            this.businessUnit = businessUnit;
        }

        @Override
        public void open(OpenContext openContext) {
            mapper = new ObjectMapper();
        }

        @Override
        public boolean filter(String jsonString) {
            try {
                JsonNode node = mapper.readTree(jsonString).get("businessUnit");
                return node != null && businessUnit.equals(node.asText()); // Keep only your data
            } catch (Exception e) {
                return false; // Safely discard malformed JSON strings
            }
        }
    }
}
