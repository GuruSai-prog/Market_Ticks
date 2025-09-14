package com.example.processor.service;

import com.example.processor.Tick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class DataEnrichmentService {
    
    private static final Logger logger = LoggerFactory.getLogger(DataEnrichmentService.class);
    
    // In-memory cache for symbol metadata (in production, this would be from a database)
    private final Map<String, SymbolMetadata> symbolMetadata = new ConcurrentHashMap<>();
    
    // Price movement tracking for anomaly detection
    private final Map<String, Double> lastPrices = new ConcurrentHashMap<>();
    private final Map<String, Long> lastTimestamps = new ConcurrentHashMap<>();
    
    public DataEnrichmentService() {
        initializeSymbolMetadata();
    }
    
    private void initializeSymbolMetadata() {
        // Initialize with some common symbols
        symbolMetadata.put("AAPL", new SymbolMetadata("Apple Inc.", "Technology", "NASDAQ", 1000000));
        symbolMetadata.put("MSFT", new SymbolMetadata("Microsoft Corporation", "Technology", "NASDAQ", 1000000));
        symbolMetadata.put("AMZN", new SymbolMetadata("Amazon.com Inc.", "Consumer Discretionary", "NASDAQ", 1000000));
        symbolMetadata.put("GOOGL", new SymbolMetadata("Alphabet Inc.", "Technology", "NASDAQ", 1000000));
        symbolMetadata.put("TSLA", new SymbolMetadata("Tesla Inc.", "Consumer Discretionary", "NASDAQ", 1000000));
        symbolMetadata.put("META", new SymbolMetadata("Meta Platforms Inc.", "Technology", "NASDAQ", 1000000));
        symbolMetadata.put("NVDA", new SymbolMetadata("NVIDIA Corporation", "Technology", "NASDAQ", 1000000));
        symbolMetadata.put("NFLX", new SymbolMetadata("Netflix Inc.", "Communication Services", "NASDAQ", 1000000));
    }
    
    public EnrichedTick enrichTick(Tick tick) {
        if (tick == null) {
            return null;
        }
        
        String symbol = tick.symbol();
        SymbolMetadata metadata = symbolMetadata.get(symbol);
        
        // Calculate price movement and volatility
        double priceChange = 0.0;
        double priceChangePercent = 0.0;
        boolean isAnomaly = false;
        
        Double lastPrice = lastPrices.get(symbol);
        Long lastTimestamp = lastTimestamps.get(symbol);
        
        if (lastPrice != null && lastTimestamp != null) {
            priceChange = tick.price() - lastPrice;
            priceChangePercent = (priceChange / lastPrice) * 100;
            
            // Simple anomaly detection: price change > 10% in a short time
            long timeDiff = tick.ts() - lastTimestamp;
            if (Math.abs(priceChangePercent) > 10.0 && timeDiff < 60000) { // 1 minute
                isAnomaly = true;
                logger.warn("Potential price anomaly detected for {}: {:.2f}% change in {}ms", 
                           symbol, priceChangePercent, timeDiff);
            }
        }
        
        // Update tracking
        lastPrices.put(symbol, tick.price());
        lastTimestamps.put(symbol, tick.ts());
        
        return new EnrichedTick(
            tick,
            metadata,
            priceChange,
            priceChangePercent,
            isAnomaly,
            calculateNotionalValue(tick)
        );
    }
    
    private double calculateNotionalValue(Tick tick) {
        return tick.price() * tick.size();
    }
    
    public boolean shouldFilterTick(EnrichedTick enrichedTick) {
        if (enrichedTick == null || enrichedTick.tick() == null) {
            return true; // Filter out null ticks
        }
        
        Tick tick = enrichedTick.tick();
        
        // Filter out ticks with invalid data
        if (tick.price() <= 0 || tick.size() <= 0) {
            logger.debug("Filtering tick with invalid price or size: {}", tick);
            return true;
        }
        
        // Filter out extremely large notional values (potential data errors)
        double notional = enrichedTick.notionalValue();
        if (notional > 10_000_000) { // $10M threshold
            logger.warn("Filtering tick with extremely large notional value: ${:,.2f}", notional);
            return true;
        }
        
        // Optionally filter out anomalies (configurable)
        if (enrichedTick.isAnomaly()) {
            logger.debug("Filtering anomalous tick: {}", tick);
            return true; // Set to false if you want to keep anomalies
        }
        
        return false;
    }
    
    public record SymbolMetadata(String companyName, String sector, String exchange, long marketCap) {}
    
    public record EnrichedTick(
        Tick tick,
        SymbolMetadata metadata,
        double priceChange,
        double priceChangePercent,
        boolean isAnomaly,
        double notionalValue
    ) {}
}
