package com.example.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.*;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

public record AggregationResponse(
    @JsonProperty("windowStart") 
    @Positive(message = "Window start must be positive")
    long windowStart,
    
    @JsonProperty("windowEnd") 
    @Positive(message = "Window end must be positive")
    long windowEnd,
    
    @JsonProperty("symbol") 
    @NotBlank(message = "Symbol cannot be blank")
    String symbol,
    
    @JsonProperty("vwap") 
    @Positive(message = "VWAP must be positive")
    double vwap,
    
    @JsonProperty("volume") 
    @PositiveOrZero(message = "Volume must be non-negative")
    long volume,
    
    @JsonProperty("high") 
    @Positive(message = "High price must be positive")
    double high,
    
    @JsonProperty("low") 
    @Positive(message = "Low price must be positive")
    double low,
    
    @JsonProperty("open") 
    @Positive(message = "Open price must be positive")
    double open,
    
    @JsonProperty("close") 
    @Positive(message = "Close price must be positive")
    double close,
    
    @JsonProperty("tickCount") 
    @PositiveOrZero(message = "Tick count must be non-negative")
    long tickCount,
    
    @JsonProperty("windowTimeString") 
    String windowTimeString,
    
    @JsonProperty("windowDurationMs") 
    long windowDurationMs
) {
    public AggregationResponse {
        if (windowStart >= windowEnd) {
            throw new IllegalArgumentException("Window start must be before window end");
        }
        if (high < low) {
            throw new IllegalArgumentException("High price cannot be less than low price");
        }
        if (vwap <= 0) {
            throw new IllegalArgumentException("VWAP must be positive");
        }
        
        // Set computed fields
        windowTimeString = LocalDateTime.ofInstant(Instant.ofEpochMilli(windowStart), ZoneId.systemDefault())
                .toString();
        windowDurationMs = windowEnd - windowStart;
    }
}
