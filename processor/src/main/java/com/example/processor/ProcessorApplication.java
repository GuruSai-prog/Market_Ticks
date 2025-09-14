package com.example.processor;

import com.example.processor.service.DataEnrichmentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

@SpringBootApplication
@EnableScheduling
public class ProcessorApplication {

    private static final Logger logger = LoggerFactory.getLogger(ProcessorApplication.class);
    
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrap;

    @Value("${app.topic.ticks.raw:ticks.raw}")
    private String rawTopic;
    
    @Value("${app.topic.ticks.agg:ticks.agg.1m}")
    private String aggTopic;
    
    @Value("${app.topic.ticks.filtered:ticks.filtered}")
    private String filteredTopic;
    
    @Value("${app.topic.ticks.anomalies:ticks.anomalies}")
    private String anomaliesTopic;

    private final ObjectMapper mapper = new ObjectMapper();
    private final DataEnrichmentService enrichmentService;
    private final AtomicLong processedTicks = new AtomicLong(0);
    private final AtomicLong filteredTicks = new AtomicLong(0);
    private final AtomicLong aggregatedWindows = new AtomicLong(0);

    public ProcessorApplication(DataEnrichmentService enrichmentService) {
        this.enrichmentService = enrichmentService;
    }

    public static void main(String[] args) {
        SpringApplication.run(ProcessorApplication.class, args);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        logger.info("Starting enhanced Kafka Streams processor");
        logger.info("Raw topic: {}, Aggregated topic: {}, Filtered topic: {}, Anomalies topic: {}", 
                   rawTopic, aggTopic, filteredTopic, anomaliesTopic);
        
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "enhanced-ticks-processor");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 10000); // 10 seconds
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 1024 * 1024); // 1MB

        StreamsBuilder builder = new StreamsBuilder();

        // Read raw ticks
        KStream<String, String> rawTicks = builder.stream(rawTopic, 
            Consumed.with(Serdes.String(), Serdes.String()));

        // Parse and validate ticks
        KStream<String, Tick> parsedTicks = rawTicks
            .flatMapValues(this::parseTick)
            .filter((key, tick) -> tick != null)
            .peek((key, tick) -> processedTicks.incrementAndGet());

        // Enrich ticks with metadata and detect anomalies
        KStream<String, DataEnrichmentService.EnrichedTick> enrichedTicks = parsedTicks
            .mapValues(enrichmentService::enrichTick)
            .filter((key, enrichedTick) -> enrichedTick != null);

        // Split stream: normal ticks vs anomalies
        KStream<String, DataEnrichmentService.EnrichedTick>[] branches = enrichedTicks
            .branch(
                (key, enrichedTick) -> !enrichmentService.shouldFilterTick(enrichedTick), // Normal ticks
                (key, enrichedTick) -> enrichedTick.isAnomaly() // Anomalies
            );

        KStream<String, DataEnrichmentService.EnrichedTick> normalTicks = branches[0];
        KStream<String, DataEnrichmentService.EnrichedTick> anomalyTicks = branches[1];

        // Send anomalies to separate topic
        anomalyTicks
            .mapValues(enrichedTick -> serializeEnrichedTick(enrichedTick))
            .to(anomaliesTopic, Produced.with(Serdes.String(), Serdes.String()));

        // Filter out unwanted ticks and send to filtered topic
        KStream<String, Tick> filteredTicks = normalTicks
            .filter((key, enrichedTick) -> {
                boolean shouldKeep = !enrichmentService.shouldFilterTick(enrichedTick);
                if (!shouldKeep) {
                    filteredTicks.incrementAndGet();
                }
                return shouldKeep;
            })
            .mapValues(DataEnrichmentService.EnrichedTick::tick);

        // Send filtered ticks to filtered topic
        filteredTicks
            .mapValues(this::serializeTick)
            .to(filteredTopic, Produced.with(Serdes.String(), Serdes.String()));

        // Create time windows for aggregation
        TimeWindows oneMinute = TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1));

        // Aggregate filtered ticks into 1-minute windows
        KTable<Windowed<String>, AggregationAccumulator> aggregated = filteredTicks
            .groupByKey()
            .windowedBy(oneMinute)
            .aggregate(
                AggregationAccumulator::new,
                (key, tick, acc) -> acc.add(tick),
                (key, acc1, acc2) -> acc1.merge(acc2),
                Materialized.with(Serdes.String(), AggregationAccumulator.serde())
            );

        // Convert aggregations to final output format
        KStream<String, String> results = aggregated
            .toStream()
            .filter((windowedKey, acc) -> !acc.isEmpty())
            .map((windowedKey, acc) -> {
                String symbol = windowedKey.key();
                long windowStart = windowedKey.window().start();
                long windowEnd = windowedKey.window().end();
                
                Agg agg = acc.toAggregation(windowStart, windowEnd, symbol);
                String json = serializeAggregation(agg);
                
                aggregatedWindows.incrementAndGet();
                return KeyValue.pair(symbol, json);
            });

        // Send aggregated results to output topic
        results.to(aggTopic, Produced.with(Serdes.String(), Serdes.String()));

        // Start the streams application
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        
        // Add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down Kafka Streams processor");
            streams.close();
        }));
        
        streams.start();
        logger.info("Enhanced Kafka Streams processor started successfully");
    }

    // Helper methods for serialization/deserialization
    private java.util.List<Tick> parseTick(String json) {
        try {
            Tick tick = mapper.readValue(json, Tick.class);
            return java.util.List.of(tick);
        } catch (Exception e) {
            logger.warn("Failed to parse tick JSON: {}", json, e);
            return java.util.List.of();
        }
    }
    
    private String serializeTick(Tick tick) {
        try {
            return mapper.writeValueAsString(tick);
        } catch (Exception e) {
            logger.error("Failed to serialize tick: {}", tick, e);
            return "{}";
        }
    }
    
    private String serializeEnrichedTick(DataEnrichmentService.EnrichedTick enrichedTick) {
        try {
            return mapper.writeValueAsString(enrichedTick);
        } catch (Exception e) {
            logger.error("Failed to serialize enriched tick: {}", enrichedTick, e);
            return "{}";
        }
    }
    
    private String serializeAggregation(Agg agg) {
        try {
            return mapper.writeValueAsString(agg);
        } catch (Exception e) {
            logger.error("Failed to serialize aggregation: {}", agg, e);
            return "{}";
        }
    }
    
    @Scheduled(fixedRate = 30000) // Every 30 seconds
    public void logStats() {
        logger.info("Processing stats - Processed: {}, Filtered: {}, Aggregated windows: {}", 
                   processedTicks.get(), filteredTicks.get(), aggregatedWindows.get());
    }
}
