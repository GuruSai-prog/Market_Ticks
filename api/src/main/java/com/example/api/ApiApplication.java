package com.example.api;

import com.example.api.model.AggregationResponse;
import com.example.api.service.AggregationService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.web.bind.annotation.*;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.util.List;
import java.util.Map;

@SpringBootApplication
@RestController
@RequestMapping("/v1")
public class ApiApplication {

    private static final Logger logger = LoggerFactory.getLogger(ApiApplication.class);

    public static void main(String[] args) { 
        SpringApplication.run(ApiApplication.class, args); 
    }

    private final AggregationService aggregationService;

    public ApiApplication(AggregationService aggregationService) {
        this.aggregationService = aggregationService;
    }

    @KafkaListener(topics = "${app.topic.ticks.agg:ticks.agg.1m}", groupId = "api-consumer")
    public void onMessage(String key, String value) {
        try {
            aggregationService.addAggregation(key, value);
            logger.debug("Processed aggregation message for key: {}", key);
        } catch (Exception e) {
            logger.error("Failed to process aggregation message: {}", value, e);
        }
    }

    // Aggregation endpoints
    @GetMapping("/agg/{symbol}")
    public List<AggregationResponse> getLatestAggregations(
            @PathVariable String symbol, 
            @RequestParam(defaultValue = "10") @Min(1) @Max(100) int limit) {
        logger.info("Requesting latest {} aggregations for symbol: {}", limit, symbol);
        return aggregationService.getLatestAggregations(symbol, limit);
    }

    @GetMapping("/agg/{symbol}/latest")
    public AggregationResponse getLatestAggregation(@PathVariable String symbol) {
        logger.info("Requesting latest aggregation for symbol: {}", symbol);
        return aggregationService.getLatestAggregation(symbol);
    }

    @GetMapping("/agg/{symbol}/range")
    public List<AggregationResponse> getAggregationsInRange(
            @PathVariable String symbol,
            @RequestParam long startTime,
            @RequestParam long endTime) {
        logger.info("Requesting aggregations for symbol: {} from {} to {}", symbol, startTime, endTime);
        return aggregationService.getAggregationsInTimeRange(symbol, startTime, endTime);
    }

    @GetMapping("/agg/all/latest")
    public Map<String, AggregationResponse> getAllLatestAggregations() {
        logger.info("Requesting latest aggregations for all symbols");
        return aggregationService.getLatestForAllSymbols();
    }

    @GetMapping("/symbols")
    public List<String> getAvailableSymbols() {
        logger.info("Requesting available symbols");
        return aggregationService.getAvailableSymbols();
    }

    // Health and monitoring endpoints
    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of(
            "status", "UP",
            "timestamp", System.currentTimeMillis(),
            "service", "market-ticks-api"
        );
    }

    @GetMapping("/stats")
    public Map<String, Object> getStats() {
        logger.info("Requesting cache statistics");
        return aggregationService.getCacheStats();
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            org.springframework.core.env.Environment env) {
        Map<String, Object> props = new java.util.HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, env.getProperty("spring.kafka.bootstrap-servers"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "api-consumer");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 1000);
        
        DefaultKafkaConsumerFactory<String, String> cf = new DefaultKafkaConsumerFactory<>(props);
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(1);
        return factory;
    }
}
