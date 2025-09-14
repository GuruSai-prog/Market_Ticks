package com.example.processor;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.*;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

public record Tick(
    @JsonProperty("ts") 
    @Positive(message = "Timestamp must be positive")
    long ts,
    
    @JsonProperty("symbol") 
    @NotBlank(message = "Symbol cannot be blank")
    @Size(min = 1, max = 10, message = "Symbol must be between 1 and 10 characters")
    String symbol,
    
    @JsonProperty("price") 
    @Positive(message = "Price must be positive")
    @DecimalMax(value = "10000.0", message = "Price cannot exceed $10,000")
    double price,
    
    @JsonProperty("size") 
    @Positive(message = "Size must be positive")
    @Max(value = 1000000, message = "Size must not exceed 1,000,000")
    long size
) {
    public Tick {
        if (ts <= 0) {
            throw new IllegalArgumentException("Invalid timestamp: " + ts);
        }
        if (symbol == null || symbol.trim().isEmpty()) {
            throw new IllegalArgumentException("Symbol cannot be null or empty");
        }
        if (price <= 0) {
            throw new IllegalArgumentException("Price must be positive: " + price);
        }
        if (size <= 0) {
            throw new IllegalArgumentException("Size must be positive: " + size);
        }
    }
    
    public String getTimeString() {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), ZoneId.systemDefault())
                .toString();
    }
    
    public double getNotional() {
        return price * size;
    }
    
    public boolean isWithinTimeWindow(long windowStart, long windowEnd) {
        return ts >= windowStart && ts < windowEnd;
    }
}
