package com.example.ingestor;

import com.example.ingestor.service.PolygonApiService;
import com.example.ingestor.exception.MarketDataException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@SpringBootApplication
@EnableScheduling
public class IngestorApplication {

    private static final Logger logger = LoggerFactory.getLogger(IngestorApplication.class);
    private final ExecutorService executorService = Executors.newFixedThreadPool(5);

    public static void main(String[] args) {
        SpringApplication.run(IngestorApplication.class, args);
    }

    @Bean
    public ProducerFactory<String, Tick> producerFactory(@Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Tick> kafkaTemplate(ProducerFactory<String, Tick> pf) {
        return new KafkaTemplate<>(pf);
    }

    @Value("${app.topic.ticks.raw:ticks.raw}")
    private String topic;
    
    @Value("${app.data.source:simulation}")
    private String dataSource;
    
    @Value("${app.symbols:AAPL,MSFT,AMZN,GOOGL,TSLA}")
    private String symbolsConfig;
    
    private final PolygonApiService polygonApiService;
    private final List<String> symbols;
    private final Random random = new Random();
    private long tickCount = 0;
    private long errorCount = 0;

    public IngestorApplication(PolygonApiService polygonApiService) {
        this.polygonApiService = polygonApiService;
        this.symbols = Arrays.asList(symbolsConfig.split(","));
    }

    @EventListener(ApplicationReadyEvent.class)
    public void startProducing(KafkaTemplate<String, Tick> template) {
        logger.info("Starting market data ingestion to topic: {}", topic);
        logger.info("Data source: {}, Symbols: {}", dataSource, symbols);
        
        if ("polygon".equalsIgnoreCase(dataSource)) {
            startPolygonDataIngestion(template);
        } else {
            startSimulationDataIngestion(template);
        }
    }
    
    private void startSimulationDataIngestion(KafkaTemplate<String, Tick> template) {
        CompletableFuture.runAsync(() -> {
            try {
                while (true) {
                    String symbol = symbols.get(random.nextInt(symbols.size()));
                    double price = 100 + random.nextDouble(100); // 100..200
                    long size = 1 + random.nextInt(500);
                    long ts = Instant.now().toEpochMilli();
                    
                    try {
                        Tick tick = new Tick(ts, symbol, price, size);
                        template.send(topic, symbol, tick);
                        tickCount++;
                        
                        if (tickCount % 100 == 0) {
                            logger.info("Produced {} simulation ticks, errors: {}", tickCount, errorCount);
                        }
                    } catch (Exception e) {
                        errorCount++;
                        logger.error("Error producing simulation tick for symbol {}: {}", symbol, e.getMessage());
                    }
                    
                    Thread.sleep(50); // ~20 msgs/sec
                }
            } catch (InterruptedException e) {
                logger.info("Simulation data ingestion interrupted");
                Thread.currentThread().interrupt();
            }
        }, executorService);
    }
    
    private void startPolygonDataIngestion(KafkaTemplate<String, Tick> template) {
        CompletableFuture.runAsync(() -> {
            while (true) {
                for (String symbol : symbols) {
                    try {
                        List<Tick> ticks = polygonApiService.getLatestTrades(symbol);
                        for (Tick tick : ticks) {
                            template.send(topic, symbol, tick);
                            tickCount++;
                        }
                        
                        if (tickCount % 50 == 0) {
                            logger.info("Produced {} real-time ticks from Polygon API, errors: {}", tickCount, errorCount);
                        }
                    } catch (MarketDataException e) {
                        errorCount++;
                        logger.error("Error fetching real-time data for symbol {}: {}", symbol, e.getMessage());
                    }
                    
                    try {
                        Thread.sleep(1000); // 1 second between API calls per symbol
                    } catch (InterruptedException e) {
                        logger.info("Polygon data ingestion interrupted");
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }, executorService);
    }
    
    @Scheduled(fixedRate = 30000) // Every 30 seconds
    public void logStats() {
        logger.info("Ingestion stats - Total ticks: {}, Errors: {}, Topic: {}", 
                   tickCount, errorCount, topic);
    }
}
