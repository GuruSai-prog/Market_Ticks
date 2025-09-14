# Market Ticks Streaming & Processing Demo

A comprehensive, production-ready streaming project that ingests real-time market data from the **Polygon API**, processes thousands of daily tick events with **Kafka Streams**, and exposes live analytics via **Spring Boot REST APIs** with low-latency queries.

**Stack:** Java 17, Spring Boot 3, Kafka, Kafka Streams, Docker Compose, Prometheus, Grafana

## 🏗️ Architecture

```
[Polygon API] --> [Ingestor Service] --(ticks.raw)--> [Kafka Cluster]
                                                           |
                                                           v
[API Service] <--(ticks.agg.1m)-- [Processor (Kafka Streams)] <--(ticks.filtered)--
     |                                                           |
     v                                                           v
[Prometheus] <-- [Metrics] -- [Anomaly Detection] --(ticks.anomalies)--> [Kafka]
     |
     v
[Grafana Dashboard]
```

### Components

- **Ingestor Service**: Fetches real-time market data from Polygon API or generates simulated data
- **Processor Service**: Kafka Streams job that filters, enriches, and aggregates tick data into 1-minute VWAP & volume metrics
- **API Service**: REST API with in-memory cache for low-latency queries
- **Monitoring**: Prometheus metrics collection and Grafana visualization

## 🚀 Quick Start

### Prerequisites

- Java 17+
- Maven 3.6+
- Docker & Docker Compose

### 1. Start Infrastructure

```bash
# Start Kafka, Zookeeper, Kafka UI, Prometheus, and Grafana
docker compose up -d

# Verify services are running
docker compose ps
```

**Services:**
- Kafka UI: http://localhost:8080
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)

### 2. Build Applications

```bash
# Build all modules
./mvnw clean package -DskipTests
```

### 3. Run Services

```bash
# Terminal 1: Start Ingestor
java -jar ingestor/target/ingestor-0.1.0.jar

# Terminal 2: Start Processor
java -jar processor/target/processor-0.1.0.jar

# Terminal 3: Start API
java -jar api/target/api-0.1.0.jar
```

### 4. Test the System

```bash
# Get latest aggregations for AAPL
curl http://localhost:8088/v1/agg/AAPL

# Get latest aggregation for AAPL
curl http://localhost:8088/v1/agg/AAPL/latest

# Get all available symbols
curl http://localhost:8088/v1/symbols

# Get system health
curl http://localhost:8088/v1/health

# Get cache statistics
curl http://localhost:8088/v1/stats
```

## 📊 Data Flow & Topics

### Kafka Topics

- **`ticks.raw`**: Raw market tick data
  ```json
  {
    "ts": 1697040000000,
    "symbol": "AAPL",
    "price": 187.42,
    "size": 50
  }
  ```

- **`ticks.filtered`**: Cleaned and validated ticks
- **`ticks.anomalies`**: Detected anomalous price movements
- **`ticks.agg.1m`**: 1-minute aggregated data
  ```json
  {
    "windowStart": 1697040000000,
    "windowEnd": 1697040060000,
    "symbol": "AAPL",
    "vwap": 187.39,
    "volume": 430,
    "high": 187.85,
    "low": 186.92,
    "open": 187.15,
    "close": 187.42,
    "tickCount": 25
  }
  ```

## 🔧 Configuration

### Polygon API Integration

To use real market data, configure your Polygon API key:

```yaml
# ingestor/src/main/resources/application.yml
polygon:
  api:
    key: YOUR_POLYGON_API_KEY  # Replace with your actual key
    base-url: https://api.polygon.io

app:
  data:
    source: polygon  # Change from 'simulation' to 'polygon'
```

### Service Ports

- **Ingestor**: 8086
- **Processor**: 8087  
- **API**: 8088
- **Kafka UI**: 8080
- **Prometheus**: 9090
- **Grafana**: 3000

## 📈 Features

### ✅ Implemented

- **Real-time Data Ingestion**: Polygon API integration with fallback simulation
- **Advanced Processing**: Kafka Streams with filtering, enrichment, and anomaly detection
- **Comprehensive Aggregation**: VWAP, volume, OHLC data with 1-minute windows
- **RESTful APIs**: Multiple endpoints with validation and error handling
- **Monitoring**: Prometheus metrics and Grafana dashboards
- **Data Validation**: JSON schema validation with custom exceptions
- **Structured Logging**: SLF4J with proper formatting
- **Containerization**: Docker Compose with health checks
- **Error Handling**: Custom exceptions and global error handlers

### 🔍 Data Processing Features

- **Anomaly Detection**: Identifies price movements > 10% in < 1 minute
- **Data Enrichment**: Adds symbol metadata and price change calculations
- **Filtering**: Removes invalid ticks and extreme notional values
- **Windowing**: 1-minute tumbling windows with exactly-once processing
- **Caching**: In-memory cache for low-latency API responses

## 🛠️ API Endpoints

### Aggregation Endpoints

```bash
# Get latest N aggregations for a symbol
GET /v1/agg/{symbol}?limit=10

# Get latest aggregation for a symbol
GET /v1/agg/{symbol}/latest

# Get aggregations in time range
GET /v1/agg/{symbol}/range?startTime=1697040000000&endTime=1697040060000

# Get latest aggregations for all symbols
GET /v1/agg/all/latest
```

### System Endpoints

```bash
# Health check
GET /v1/health

# Available symbols
GET /v1/symbols

# Cache statistics
GET /v1/stats

# Prometheus metrics
GET /actuator/prometheus
```

## 📊 Monitoring

### Prometheus Metrics

- **Application Metrics**: Request counts, response times, error rates
- **Kafka Metrics**: Consumer lag, throughput, partition metrics
- **Business Metrics**: Tick processing rates, aggregation counts

### Grafana Dashboards

Access Grafana at http://localhost:3000 (admin/admin) to view:
- System performance metrics
- Kafka cluster health
- Application throughput
- Error rates and latency

## 🔧 Development

### Project Structure

```
Market_Ticks/
├── api/                    # REST API service
├── ingestor/              # Data ingestion service
├── processor/             # Kafka Streams processing
├── monitoring/            # Prometheus & Grafana configs
├── docker-compose.yml     # Infrastructure setup
└── README.md
```

### Building & Testing

```bash
# Build all modules
./mvnw clean package

# Run tests
./mvnw test

# Run specific service tests
./mvnw test -pl api
./mvnw test -pl ingestor
./mvnw test -pl processor
```

### Adding New Features

1. **New Data Sources**: Extend `PolygonApiService` or create new service
2. **Additional Aggregations**: Modify `AggregationAccumulator` class
3. **New API Endpoints**: Add methods to `ApiApplication`
4. **Custom Metrics**: Use Micrometer annotations

## 🚀 Production Considerations

### Performance Tuning

- **Kafka**: Adjust partition counts and replication factors
- **JVM**: Tune heap size and GC settings
- **Caching**: Configure cache sizes based on memory availability
- **Networking**: Use dedicated networks for production

### Security

- **API Keys**: Store Polygon API key securely (environment variables)
- **Network**: Use TLS for Kafka and API communications
- **Authentication**: Add API authentication for production use

### Scaling

- **Horizontal**: Run multiple instances of each service
- **Partitioning**: Increase Kafka topic partitions
- **Load Balancing**: Use load balancer for API service

## 📝 License

MIT License - see LICENSE file for details.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📞 Support

For issues and questions:
- Create an issue in the repository
- Check the logs for debugging information
- Review the monitoring dashboards for system health
