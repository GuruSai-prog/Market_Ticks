package com.example.api.service;

import com.example.api.exception.DataNotFoundException;
import com.example.api.model.AggregationResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Service
public class AggregationService {
    
    private static final Logger logger = LoggerFactory.getLogger(AggregationService.class);
    
    private final Map<String, Deque<AggregationData>> cache = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper;
    private final int maxCacheSize = 100;
    
    public AggregationService() {
        this.objectMapper = new ObjectMapper();
    }
    
    public void addAggregation(String key, String value) {
        try {
            AggregationData agg = objectMapper.readValue(value, AggregationData.class);
            cache.computeIfAbsent(agg.symbol(), s -> new ArrayDeque<>());
            Deque<AggregationData> queue = cache.get(agg.symbol());
            
            synchronized (queue) {
                queue.addFirst(agg);
                // Keep only the latest entries
                while (queue.size() > maxCacheSize) {
                    queue.removeLast();
                }
            }
            
            logger.debug("Added aggregation for symbol: {}, window: {}", agg.symbol(), agg.windowStart());
        } catch (Exception e) {
            logger.error("Failed to parse aggregation data: {}", value, e);
        }
    }
    
    public List<AggregationResponse> getLatestAggregations(String symbol, int limit) {
        Deque<AggregationData> queue = cache.getOrDefault(symbol, new ArrayDeque<>());
        
        if (queue.isEmpty()) {
            throw new DataNotFoundException("No aggregation data found for symbol: " + symbol);
        }
        
        synchronized (queue) {
            return queue.stream()
                    .limit(limit)
                    .map(this::convertToResponse)
                    .collect(Collectors.toList());
        }
    }
    
    public AggregationResponse getLatestAggregation(String symbol) {
        Deque<AggregationData> queue = cache.getOrDefault(symbol, new ArrayDeque<>());
        
        if (queue.isEmpty()) {
            throw new DataNotFoundException("No aggregation data found for symbol: " + symbol);
        }
        
        synchronized (queue) {
            AggregationData latest = queue.peekFirst();
            if (latest == null) {
                throw new DataNotFoundException("No aggregation data found for symbol: " + symbol);
            }
            return convertToResponse(latest);
        }
    }
    
    public List<String> getAvailableSymbols() {
        return new ArrayList<>(cache.keySet());
    }
    
    public Map<String, AggregationResponse> getLatestForAllSymbols() {
        Map<String, AggregationResponse> result = new HashMap<>();
        
        for (Map.Entry<String, Deque<AggregationData>> entry : cache.entrySet()) {
            Deque<AggregationData> queue = entry.getValue();
            synchronized (queue) {
                AggregationData latest = queue.peekFirst();
                if (latest != null) {
                    result.put(entry.getKey(), convertToResponse(latest));
                }
            }
        }
        
        return result;
    }
    
    public List<AggregationResponse> getAggregationsInTimeRange(String symbol, long startTime, long endTime) {
        Deque<AggregationData> queue = cache.getOrDefault(symbol, new ArrayDeque<>());
        
        if (queue.isEmpty()) {
            throw new DataNotFoundException("No aggregation data found for symbol: " + symbol);
        }
        
        synchronized (queue) {
            return queue.stream()
                    .filter(agg -> agg.windowStart() >= startTime && agg.windowStart() <= endTime)
                    .map(this::convertToResponse)
                    .collect(Collectors.toList());
        }
    }
    
    public Map<String, Object> getCacheStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalSymbols", cache.size());
        stats.put("maxCacheSize", maxCacheSize);
        
        Map<String, Integer> symbolCounts = new HashMap<>();
        for (Map.Entry<String, Deque<AggregationData>> entry : cache.entrySet()) {
            symbolCounts.put(entry.getKey(), entry.getValue().size());
        }
        stats.put("symbolCounts", symbolCounts);
        
        return stats;
    }
    
    private AggregationResponse convertToResponse(AggregationData data) {
        return new AggregationResponse(
            data.windowStart(),
            data.windowEnd(),
            data.symbol(),
            data.vwap(),
            data.volume(),
            data.high(),
            data.low(),
            data.open(),
            data.close(),
            data.tickCount(),
            null, // Will be computed in constructor
            null  // Will be computed in constructor
        );
    }
    
    public record AggregationData(
        long windowStart,
        long windowEnd,
        String symbol,
        double vwap,
        long volume,
        double high,
        double low,
        double open,
        double close,
        long tickCount
    ) {}
}
