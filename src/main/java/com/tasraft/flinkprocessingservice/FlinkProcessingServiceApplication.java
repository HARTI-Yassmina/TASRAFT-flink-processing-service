package com.tasraft.flinkprocessingservice;

import com.tasraft.flinkprocessingservice.models.ConsumptionRecord;
import com.tasraft.flinkprocessingservice.models.Alert;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.runtime.state.memory.MemoryStateBackend;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.io.IOException;
import java.time.ZoneId;
import java.util.Properties;

@SpringBootApplication
public class FlinkProcessingServiceApplication {

    public static void main(String[] args) throws Exception {
        // Start Spring Boot application
        SpringApplication.run(FlinkProcessingServiceApplication.class, args);

        // Create Flink execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Configure state backend for persistence (using MemoryStateBackend as a workaround)
        env.setStateBackend(new MemoryStateBackend());

        // Kafka consumer config
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "localhost:9092");
        properties.setProperty("group.id", "flink-consumer-group-new");

        // Create Kafka consumer
        FlinkKafkaConsumer<ConsumptionRecord> consumer = new FlinkKafkaConsumer<>(
                "water_usage",
                new ConsumptionRecordDeserializationSchema(),
                properties
        );

        // Add source
        DataStream<ConsumptionRecord> stream = env.addSource(consumer)
                .filter(record -> !record.getIsHeartbeat()) // Ignore heartbeats
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<ConsumptionRecord>forMonotonousTimestamps()
                                .withTimestampAssigner((event, timestamp) -> event.getTimestamp()
                                        .atZone(ZoneId.systemDefault()).toInstant().toEpochMilli())
                );

        // Aggregation: Daily
        DataStream<String> dailyAggregation = stream
                .keyBy(ConsumptionRecord::getFarmerId)
                .timeWindow(Time.days(1))
                .aggregate(
                        new ConsumptionAggregator(),
                        new ProcessWindowFunction<Double, String, String, TimeWindow>() {
                            @Override
                            public void process(String farmerId, Context context, Iterable<Double> sums, Collector<String> out) {
                                double sum = sums.iterator().next();
                                out.collect(String.format("Farmer %s, Daily Consumption: %.2fL", farmerId, sum));
                            }
                        }
                );

        // Aggregation: Weekly
        DataStream<String> weeklyAggregation = stream
                .keyBy(ConsumptionRecord::getFarmerId)
                .timeWindow(Time.days(7))
                .aggregate(
                        new ConsumptionAggregator(),
                        new ProcessWindowFunction<Double, String, String, TimeWindow>() {
                            @Override
                            public void process(String farmerId, Context context, Iterable<Double> sums, Collector<String> out) {
                                double sum = sums.iterator().next();
                                out.collect(String.format("Farmer %s, Weekly Consumption: %.2fL", farmerId, sum));
                            }
                        }
                );

        // Aggregation: Monthly
        DataStream<String> monthlyAggregation = stream
                .keyBy(ConsumptionRecord::getFarmerId)
                .timeWindow(Time.days(30))
                .aggregate(
                        new ConsumptionAggregator(),
                        new ProcessWindowFunction<Double, String, String, TimeWindow>() {
                            @Override
                            public void process(String farmerId, Context context, Iterable<Double> sums, Collector<String> out) {
                                double sum = sums.iterator().next();
                                out.collect(String.format("Farmer %s, Monthly Consumption: %.2fL", farmerId, sum));
                            }
                        }
                );

        // Anomaly detection
        DataStream<Alert> alerts = stream
                .keyBy(ConsumptionRecord::getFarmerId)
                .timeWindow(Time.minutes(1))
                .process(new AnomalyDetector());

        // Kafka producer for alerts
        FlinkKafkaProducer<Alert> alertProducer = new FlinkKafkaProducer<Alert>(
                "alerts",
                new AlertSerializationSchema(),
                properties,
                FlinkKafkaProducer.Semantic.EXACTLY_ONCE
        );

        // Publish alerts
        alerts.addSink(alertProducer);

        // Print aggregations for debugging
        dailyAggregation.print();
        weeklyAggregation.print();
        monthlyAggregation.print();

        // Run it
        env.execute("Tasraft Flink Processing Service");
    }

    // Modern custom DeserializationSchema for ConsumptionRecord
    public static class ConsumptionRecordDeserializationSchema implements DeserializationSchema<ConsumptionRecord> {
        private static final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

        @Override
        public ConsumptionRecord deserialize(byte[] message) throws IOException {
            return objectMapper.readValue(message, ConsumptionRecord.class);
        }

        @Override
        public boolean isEndOfStream(ConsumptionRecord nextElement) {
            return false;
        }

        @Override
        public TypeInformation<ConsumptionRecord> getProducedType() {
            return TypeInformation.of(ConsumptionRecord.class);
        }
    }

    // SerializationSchema for Alert
    public static class AlertSerializationSchema implements SerializationSchema<Alert> {
        private static final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

        @Override
        public byte[] serialize(Alert alert) {
            try {
                return objectMapper.writeValueAsString(alert).getBytes();
            } catch (Exception e) {
                throw new RuntimeException("Failed to serialize Alert", e);
            }
        }
    }
}