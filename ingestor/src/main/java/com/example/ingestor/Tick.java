package com.example.ingestor;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.*;
import com.example.ingestor.exception.ValidationException;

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
    @Max(value = 1000000, message = "Size cannot exceed 1,000,000")
    long size
) {
    public Tick {
        if (ts <= 0) {
            throw new ValidationException("Invalid timestamp: " + ts);
        }
        if (symbol == null || symbol.trim().isEmpty()) {
            throw new ValidationException("Symbol cannot be null or empty");
        }
        if (price <= 0) {
            throw new ValidationException("Price must be positive: " + price);
        }
        if (size <= 0) {
            throw new ValidationException("Size must be positive: " + size);
        }
    }
}
