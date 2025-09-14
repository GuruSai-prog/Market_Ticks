package com.example.ingestor.service;

import com.example.ingestor.Tick;
import com.example.ingestor.exception.MarketDataException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.client.RestClientException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class PolygonApiService {
    
    private static final Logger logger = LoggerFactory.getLogger(PolygonApiService.class);
    
    private final RestTemplate restTemplate;
    private final ObjectMapper objectMapper;
    private final String apiKey;
    private final String baseUrl;
    
    public PolygonApiService(@Value("${polygon.api.key:demo}") String apiKey,
                           @Value("${polygon.api.base-url:https://api.polygon.io}") String baseUrl) {
        this.restTemplate = new RestTemplate();
        this.objectMapper = new ObjectMapper();
        this.apiKey = apiKey;
        this.baseUrl = baseUrl;
    }
    
    public List<Tick> getLatestTrades(String symbol) {
        try {
            String url = String.format("%s/v2/last/trade/%s?apikey=%s", baseUrl, symbol, apiKey);
            
            logger.info("Fetching latest trades for symbol: {}", symbol);
            
            String response = restTemplate.getForObject(url, String.class);
            JsonNode root = objectMapper.readTree(response);
            
            if (root.has("status") && !"OK".equals(root.get("status").asText())) {
                throw new MarketDataException("Polygon API error: " + root.get("status").asText());
            }
            
            List<Tick> ticks = new ArrayList<>();
            if (root.has("results")) {
                JsonNode results = root.get("results");
                if (results.isArray()) {
                    for (JsonNode trade : results) {
                        try {
                            Tick tick = parseTradeToTick(trade, symbol);
                            ticks.add(tick);
                        } catch (Exception e) {
                            logger.warn("Failed to parse trade for symbol {}: {}", symbol, e.getMessage());
                        }
                    }
                } else {
                    // Single trade result
                    Tick tick = parseTradeToTick(results, symbol);
                    ticks.add(tick);
                }
            }
            
            logger.info("Successfully fetched {} trades for symbol: {}", ticks.size(), symbol);
            return ticks;
            
        } catch (RestClientException e) {
            logger.error("Failed to fetch trades from Polygon API for symbol {}: {}", symbol, e.getMessage());
            throw new MarketDataException("Failed to fetch market data from Polygon API", e);
        } catch (Exception e) {
            logger.error("Unexpected error fetching trades for symbol {}: {}", symbol, e.getMessage());
            throw new MarketDataException("Unexpected error processing market data", e);
        }
    }
    
    private Tick parseTradeToTick(JsonNode trade, String symbol) {
        long timestamp = trade.has("t") ? trade.get("t").asLong() : Instant.now().toEpochMilli();
        double price = trade.has("p") ? trade.get("p").asDouble() : 0.0;
        long size = trade.has("s") ? trade.get("s").asLong() : 0L;
        
        return new Tick(timestamp, symbol, price, size);
    }
    
    public List<Tick> getAggregates(String symbol, String timespan, int multiplier, String from, String to) {
        try {
            String url = String.format("%s/v2/aggs/ticker/%s/range/%d/%s/%s/%s?apikey=%s", 
                baseUrl, symbol, multiplier, timespan, from, to, apiKey);
            
            logger.info("Fetching aggregates for symbol: {} from {} to {}", symbol, from, to);
            
            String response = restTemplate.getForObject(url, String.class);
            JsonNode root = objectMapper.readTree(response);
            
            if (root.has("status") && !"OK".equals(root.get("status").asText())) {
                throw new MarketDataException("Polygon API error: " + root.get("status").asText());
            }
            
            List<Tick> ticks = new ArrayList<>();
            if (root.has("results")) {
                JsonNode results = root.get("results");
                if (results.isArray()) {
                    for (JsonNode agg : results) {
                        try {
                            Tick tick = parseAggregateToTick(agg, symbol);
                            ticks.add(tick);
                        } catch (Exception e) {
                            logger.warn("Failed to parse aggregate for symbol {}: {}", symbol, e.getMessage());
                        }
                    }
                }
            }
            
            logger.info("Successfully fetched {} aggregates for symbol: {}", ticks.size(), symbol);
            return ticks;
            
        } catch (RestClientException e) {
            logger.error("Failed to fetch aggregates from Polygon API for symbol {}: {}", symbol, e.getMessage());
            throw new MarketDataException("Failed to fetch aggregate data from Polygon API", e);
        } catch (Exception e) {
            logger.error("Unexpected error fetching aggregates for symbol {}: {}", symbol, e.getMessage());
            throw new MarketDataException("Unexpected error processing aggregate data", e);
        }
    }
    
    private Tick parseAggregateToTick(JsonNode agg, String symbol) {
        long timestamp = agg.has("t") ? agg.get("t").asLong() : Instant.now().toEpochMilli();
        double price = agg.has("c") ? agg.get("c").asDouble() : 0.0; // Close price
        long volume = agg.has("v") ? agg.get("v").asLong() : 0L;
        
        return new Tick(timestamp, symbol, price, volume);
    }
}
