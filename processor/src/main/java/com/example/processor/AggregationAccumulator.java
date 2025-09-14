package com.example.processor;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

import java.util.Objects;

public class AggregationAccumulator {
    private double priceVolumeSum = 0.0;
    private long totalVolume = 0L;
    private double highPrice = Double.MIN_VALUE;
    private double lowPrice = Double.MAX_VALUE;
    private double openPrice = 0.0;
    private double closePrice = 0.0;
    private long tickCount = 0L;
    private boolean isFirstTick = true;
    
    public AggregationAccumulator() {}
    
    public AggregationAccumulator add(Tick tick) {
        if (tick == null) {
            return this;
        }
        
        double price = tick.price();
        long size = tick.size();
        
        // Update price-volume sum and total volume
        priceVolumeSum += price * size;
        totalVolume += size;
        
        // Update high and low prices
        if (price > highPrice) {
            highPrice = price;
        }
        if (price < lowPrice) {
            lowPrice = price;
        }
        
        // Set open price on first tick
        if (isFirstTick) {
            openPrice = price;
            isFirstTick = false;
        }
        
        // Always update close price (last tick in window)
        closePrice = price;
        
        tickCount++;
        
        return this;
    }
    
    public AggregationAccumulator merge(AggregationAccumulator other) {
        if (other == null) {
            return this;
        }
        
        this.priceVolumeSum += other.priceVolumeSum;
        this.totalVolume += other.totalVolume;
        this.tickCount += other.tickCount;
        
        // Update high and low prices
        if (other.highPrice > this.highPrice) {
            this.highPrice = other.highPrice;
        }
        if (other.lowPrice < this.lowPrice) {
            this.lowPrice = other.lowPrice;
        }
        
        // For merged accumulators, we'll use the latest close price
        if (other.closePrice > 0) {
            this.closePrice = other.closePrice;
        }
        
        // If this accumulator was empty, use other's open price
        if (this.isFirstTick && !other.isFirstTick) {
            this.openPrice = other.openPrice;
            this.isFirstTick = false;
        }
        
        return this;
    }
    
    @JsonIgnore
    public double getVwap() {
        return totalVolume == 0 ? 0.0 : priceVolumeSum / totalVolume;
    }
    
    public long getTotalVolume() {
        return totalVolume;
    }
    
    public double getHighPrice() {
        return highPrice == Double.MIN_VALUE ? 0.0 : highPrice;
    }
    
    public double getLowPrice() {
        return lowPrice == Double.MAX_VALUE ? 0.0 : lowPrice;
    }
    
    public double getOpenPrice() {
        return openPrice;
    }
    
    public double getClosePrice() {
        return closePrice;
    }
    
    public long getTickCount() {
        return tickCount;
    }
    
    public boolean isEmpty() {
        return tickCount == 0;
    }
    
    public Agg toAggregation(long windowStart, long windowEnd, String symbol) {
        if (isEmpty()) {
            throw new IllegalStateException("Cannot create aggregation from empty accumulator");
        }
        
        return new Agg(
            windowStart,
            symbol,
            getVwap(),
            totalVolume,
            getHighPrice(),
            getLowPrice(),
            getOpenPrice(),
            getClosePrice(),
            tickCount,
            windowEnd
        );
    }
    
    // Custom Serde for Kafka Streams
    public static Serde<AggregationAccumulator> serde() {
        return Serdes.serdeFrom(
            new org.apache.kafka.common.serialization.Serializer<>() {
                @Override
                public byte[] serialize(String topic, AggregationAccumulator data) {
                    if (data == null) {
                        return null;
                    }
                    String serialized = String.format("%.6f,%d,%.6f,%.6f,%.6f,%.6f,%d,%b",
                        data.priceVolumeSum,
                        data.totalVolume,
                        data.highPrice,
                        data.lowPrice,
                        data.openPrice,
                        data.closePrice,
                        data.tickCount,
                        data.isFirstTick
                    );
                    return serialized.getBytes();
                }
            },
            new org.apache.kafka.common.serialization.Deserializer<>() {
                @Override
                public AggregationAccumulator deserialize(String topic, byte[] bytes) {
                    if (bytes == null) {
                        return new AggregationAccumulator();
                    }
                    try {
                        String serialized = new String(bytes);
                        String[] parts = serialized.split(",");
                        
                        AggregationAccumulator acc = new AggregationAccumulator();
                        acc.priceVolumeSum = Double.parseDouble(parts[0]);
                        acc.totalVolume = Long.parseLong(parts[1]);
                        acc.highPrice = Double.parseDouble(parts[2]);
                        acc.lowPrice = Double.parseDouble(parts[3]);
                        acc.openPrice = Double.parseDouble(parts[4]);
                        acc.closePrice = Double.parseDouble(parts[5]);
                        acc.tickCount = Long.parseLong(parts[6]);
                        acc.isFirstTick = Boolean.parseBoolean(parts[7]);
                        
                        return acc;
                    } catch (Exception e) {
                        return new AggregationAccumulator();
                    }
                }
            }
        );
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AggregationAccumulator that = (AggregationAccumulator) o;
        return Double.compare(that.priceVolumeSum, priceVolumeSum) == 0 &&
               totalVolume == that.totalVolume &&
               Double.compare(that.highPrice, highPrice) == 0 &&
               Double.compare(that.lowPrice, lowPrice) == 0 &&
               Double.compare(that.openPrice, openPrice) == 0 &&
               Double.compare(that.closePrice, closePrice) == 0 &&
               tickCount == that.tickCount &&
               isFirstTick == that.isFirstTick;
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(priceVolumeSum, totalVolume, highPrice, lowPrice, 
                           openPrice, closePrice, tickCount, isFirstTick);
    }
    
    @Override
    public String toString() {
        return String.format("AggregationAccumulator{vwap=%.2f, volume=%d, high=%.2f, low=%.2f, open=%.2f, close=%.2f, ticks=%d}",
            getVwap(), totalVolume, getHighPrice(), getLowPrice(), getOpenPrice(), getClosePrice(), tickCount);
    }
}
