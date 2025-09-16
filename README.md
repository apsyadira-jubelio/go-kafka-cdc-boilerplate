# Go CDC Kafka Consumer

A robust and flexible Golang library for consuming Change Data Capture (CDC) events from Apache Kafka. This consumer provides a simple, RabbitMQ-like API that gives you full control over the consumption process while handling CDC events from various sources like Debezium, AWS DMS, or custom CDC producers.

## 🚀 Quick Start

### Prerequisites

- Go 1.19 or later
- Apache Kafka cluster
- CDC source (e.g., Debezium, AWS DMS) producing events to Kafka

### 1. Installation

```bash
# Clone or create the project
git clone <your-repo> go-cdc-kafka
cd go-cdc-kafka

# Install dependencies
go mod download

# Copy the example environment file
cp .env.example .env
```

### 2. Configuration

Configure your environment variables in `.env` file:

```bash
# Kafka Configuration
KAFKA_HOST=localhost:9092
KAFKA_CONSUMER_GROUP=cdc-consumer-group
KAFKA_TOPICS=cdc-events
KAFKA_USERNAME=your-username
KAFKA_PASSWORD=your-password
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_PROTOCOL=SASL_PLAINTEXT

# CDC Configuration
CDC_BATCH_SIZE=100
CDC_PROCESS_TIMEOUT=30
```

### 3. Basic Usage

```go
package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "sync"
    "syscall"

    "go-cdc-kafka/handler"
    "go-cdc-kafka/internal/config"
    "go-cdc-kafka/internal/consumer"

    "github.com/joho/godotenv"
)

func main() {
    // Load environment variables
    if err := godotenv.Load(); err != nil {
        log.Printf("Warning: .env file not found: %v", err)
    }

    log.Println("=== CDC Kafka Consumer Started ===")

    // Load configuration
    cfg, err := config.Load()
    if err != nil {
        log.Fatalf("Failed to load configuration: %v", err)
    }
    log.Printf("✅ Configuration loaded - Host: %s, Group: %s, Topics: %v",
        cfg.Kafka.Host, cfg.Kafka.ConsumerGroup, cfg.Kafka.Topics)

    // Create context for graceful shutdown
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    // Create Kafka consumer
    kafkaConsumer, err := consumer.NewKafkaConsumer(cfg)
    if err != nil {
        log.Fatalf("❌ Failed to create Kafka consumer: %v", err)
    }
    defer kafkaConsumer.Close()

    log.Println("✅ Kafka consumer created successfully")

    // Create and set custom message handler
    customHandler := &handler.Handler{}
    kafkaConsumer.SetProcessor(customHandler)
    log.Println("✅ Custom message handler integrated")

    // Get components for manual control (RabbitMQ-like API)
    consumerGroup := kafkaConsumer.GetConsumerGroup()
    cdcHandler := kafkaConsumer.GetHandler()
    topics := kafkaConsumer.GetTopics()

    log.Printf("🚀 Starting CDC event consumption for topics: %v", topics)

    // You control the listening loop
    var wg sync.WaitGroup
    wg.Add(1)
    go func() {
        defer wg.Done()
        log.Println("📡 Consumer goroutine started - listening for CDC events...")
        for {
            select {
            case <-ctx.Done():
                log.Println("🛑 Consumer goroutine stopping...")
                return
            default:
                if err := consumerGroup.Consume(ctx, topics, cdcHandler); err != nil {
                    log.Printf("❌ Kafka consumer error: %v", err)
                    cancel()
                    return
                }
            }
        }
    }()

    // Handle errors
    go func() {
        for err := range consumerGroup.Errors() {
            log.Printf("❌ Consumer group error: %v", err)
        }
    }()

    log.Println("🎯 CDC Kafka consumer started and ready to process events!")
    log.Println("📥 When events are received, they will be processed by CDC handlers:")
    log.Println("   - INSERT operations: Create new records")
    log.Println("   - UPDATE operations: Modify existing records")
    log.Println("   - DELETE operations: Remove records")
    log.Println("⏹️  Press Ctrl+C to stop...")

    // Handle graceful shutdown
    c := make(chan os.Signal, 1)
    signal.Notify(c, os.Interrupt, syscall.SIGTERM)
    <-c

    log.Println("🔄 Shutting down gracefully...")
    cancel()
    wg.Wait()
    log.Println("✅ CDC Kafka consumer stopped successfully")
}
```

### 4. Build and Run

```bash
# Build the consumer
go build -o cdc-consumer .

# Run the consumer
./cdc-consumer
```

**Expected Output:**

```
=== CDC Kafka Consumer Started ===
✅ Configuration loaded - Host: localhost:9092, Group: cdc-consumer-group, Topics: [cdc-events]
✅ Kafka consumer created successfully
🚀 Starting CDC event consumption for topics: [cdc-events]
🎯 CDC Kafka consumer started and ready to process events!
📥 When events are received, they will be processed by CDC handlers:
   - INSERT operations: Create new records
   - UPDATE operations: Modify existing records
   - DELETE operations: Remove records
⏹️  Press Ctrl+C to stop...
```

### 5. Test with Sample Events

```bash
# In a new terminal, build and run the test sender
cd examples/test-sender
go build -o test-sender main.go
./test-sender
```

## 🏗️ Features

- **🎛️ Manual Control**: RabbitMQ-like API giving you full control over consumption
- **🔄 Kafka Consumer Group Support**: Scalable consumption with automatic partition rebalancing
- **📊 CDC Event Processing**: Handles INSERT, UPDATE, and DELETE operations
- **⚙️ Configurable**: Environment-based configuration for different deployment scenarios
- **📈 Metrics & Monitoring**: Built-in metrics tracking for processed messages and errors
- **🛡️ Graceful Shutdown**: Proper cleanup and resource management
- **🔐 SASL Authentication**: Support for secure Kafka connections
- **🚨 Error Handling**: Comprehensive error handling with retry mechanisms
- **⚡ Real-time Processing**: Process CDC events as they arrive
- **🧩 Modular Design**: Separate components for easy testing and customization

### 🔧 Custom Handler Implementation

Create your own message processor by implementing the `MessageProcessor` interface in the `handler` package:

```go
// handler/handler.go
package handler

import (
    "encoding/json"
    "log"
    "go-cdc-kafka/internal/consumer"
)

// Handler implements the MessageProcessor interface
type Handler struct{}

// NewHandler creates a new Handler instance
func NewHandler() *Handler {
    return &Handler{}
}

func (h *Handler) ProcessMessage(event consumer.CDCEvent) error {
    log.Printf("📦 Processing CDC event: %s on %s.%s",
        event.Operation, event.Source.Database, event.Source.Table)

    switch event.Operation {
    case "INSERT":
        return h.handleInsert(event)
    case "UPDATE":
        return h.handleUpdate(event)
    case "DELETE":
        return h.handleDelete(event)
    default:
        log.Printf("⚠️ Unknown operation: %s", event.Operation)
        return nil
    }
}

func (h *Handler) handleInsert(event consumer.CDCEvent) error {
    log.Printf("➕ INSERT operation on %s.%s", event.Source.Database, event.Source.Table)

    // Process the 'after' data for INSERT operations
    if event.After != nil {
        afterData, _ := json.MarshalIndent(event.After, "", "  ")
        log.Printf("📄 New record data:\n%s", afterData)
    }

    return nil
}

func (h *Handler) handleUpdate(event consumer.CDCEvent) error {
    log.Printf("✏️ UPDATE operation on %s.%s", event.Source.Database, event.Source.Table)

    // Process both 'before' and 'after' data for UPDATE operations
    if event.Before != nil {
        beforeData, _ := json.MarshalIndent(event.Before, "", "  ")
        log.Printf("📄 Before update:\n%s", beforeData)
    }

    if event.After != nil {
        afterData, _ := json.MarshalIndent(event.After, "", "  ")
        log.Printf("📄 After update:\n%s", afterData)
    }

    return nil
}

func (h *Handler) handleDelete(event consumer.CDCEvent) error {
    log.Printf("🗑️ DELETE operation on %s.%s", event.Source.Database, event.Source.Table)

    // Process the 'before' data for DELETE operations
    if event.Before != nil {
        beforeData, _ := json.MarshalIndent(event.Before, "", "  ")
        log.Printf("📄 Deleted record data:\n%s", beforeData)
    }

    return nil
}
```

## 📋 API Reference

### Core Components

#### `KafkaConsumer`

Main consumer component that manages Kafka connections and message processing.

```go
type KafkaConsumer struct {
    // Internal fields
}

// NewKafkaConsumer creates a new Kafka consumer instance
func NewKafkaConsumer(cfg *config.Config) (*KafkaConsumer, error)

// SetProcessor sets a custom message processor
func (kc *KafkaConsumer) SetProcessor(processor MessageProcessor)

// GetConsumerGroup returns the Sarama consumer group for manual control
func (kc *KafkaConsumer) GetConsumerGroup() sarama.ConsumerGroup

// GetHandler returns the CDC handler for message processing
func (kc *KafkaConsumer) GetHandler() sarama.ConsumerGroupHandler

// GetTopics returns the list of topics to consume
func (kc *KafkaConsumer) GetTopics() []string

// ProcessMessage processes a single Kafka message (useful for testing)
func (kc *KafkaConsumer) ProcessMessage(message *sarama.ConsumerMessage) error

// Close gracefully shuts down the consumer
func (kc *KafkaConsumer) Close() error
```

#### `MessageProcessor` Interface

Interface that custom handlers must implement to process CDC events.

```go
type MessageProcessor interface {
    ProcessMessage(event CDCEvent) error
}
```

#### `Handler` Package

The handler package provides a default implementation and base for custom handlers.

```go
// Handler implements the MessageProcessor interface
type Handler struct{}

// NewHandler creates a new Handler instance
func NewHandler() *Handler

// ProcessMessage processes CDC events (implements MessageProcessor)
func (h *Handler) ProcessMessage(event CDCEvent) error
```

#### `CDCEvent` Structure

The CDC event structure that contains change data capture information.

```go
type CDCEvent struct {
    Operation string                 `json:"op"`        // INSERT, UPDATE, DELETE
    Before    map[string]interface{} `json:"before"`    // Data before change (UPDATE/DELETE)
    After     map[string]interface{} `json:"after"`     // Data after change (INSERT/UPDATE)
    Source    CDCSource              `json:"source"`    // Source metadata
    Timestamp int64                  `json:"ts_ms"`     // Timestamp in milliseconds
}

type CDCSource struct {
    Database string `json:"db"`     // Database name
    Table    string `json:"table"`  // Table name
    // Additional metadata fields...
}
```

## 📁 Project Structure

```
go-cdc-kafka/
├── main.go                           # Application entry point with manual control
├── handler/
│   └── handler.go                    # Custom CDC event handlers and business logic
├── internal/
│   ├── config/
│   │   └── config.go                 # Configuration management
│   ├── consumer/
│   │   ├── kafka_consumer.go         # Main Kafka consumer implementation
│   │   └── metrics.go                # Metrics and monitoring
│   └── storage/                      # Storage layer (future expansion)
├── service/
│   └── hello.go                      # Service layer components
├── repository/                       # Repository layer (future expansion)
├── examples/
│   └── test-sender/
│       └── main.go                   # Test event sender for development
├── .env.example                      # Example environment configuration
├── go.mod                           # Go module dependencies
├── go.sum                           # Go module checksums
├── Makefile                         # Build and development commands
└── README.md                        # This file
```

## 🔧 How the Consumer Function Works

### Main Function Call Flow

The `main.go` file demonstrates the complete consumer lifecycle with manual control and custom handler integration:

```go
func main() {
    // 1. Load configuration
    cfg, err := config.Load()
    if err != nil {
        log.Fatalf("❌ Failed to load config: %v", err)
    }

    // 2. Create consumer (this initializes everything)
    kafkaConsumer, err := consumer.NewKafkaConsumer(cfg)
    if err != nil {
        log.Fatalf("❌ Failed to create Kafka consumer: %v", err)
    }

    // 3. Create and set custom message handler
    customHandler := &handler.Handler{}
    kafkaConsumer.SetProcessor(customHandler)

    // 4. Get components for manual control (RabbitMQ-like API)
    consumerGroup := kafkaConsumer.GetConsumerGroup()
    cdcHandler := kafkaConsumer.GetHandler()
    topics := kafkaConsumer.GetTopics()

    // 5. You control the listening loop
    go func() {
        for {
            if err := consumerGroup.Consume(ctx, topics, cdcHandler); err != nil {
                log.Printf("❌ Kafka consumer error: %v", err)
                cancel()
            }
        }
    }()

    // 6. Handle graceful shutdown
    // ... signal handling code
    kafkaConsumer.Close()
}
```

### Key Consumer Function Calls

#### 1. `consumer.NewKafkaConsumer(cfg)`

- **Purpose**: Creates a new Kafka consumer instance
- **Input**: Configuration object with Kafka settings
- **Output**: KafkaConsumer instance ready to start
- **What it does**:
  - Initializes SASL authentication
  - Creates consumer group
  - Sets up CDC handler
  - Configures metrics

#### 2. `kafkaConsumer.GetConsumerGroup()`

- **Purpose**: Returns the underlying Sarama consumer group for manual control
- **Input**: None
- **Output**: sarama.ConsumerGroup instance
- **What it does**:
  - Provides direct access to the consumer group
  - Enables manual consumption control
  - Allows custom consumption patterns

#### 3. `consumerGroup.Consume(ctx, topics, handler)`

- **Purpose**: Manually consume messages from specified topics
- **Input**: Context, topics slice, and handler
- **Output**: Error if consumption fails
- **What it does**:
  - Connects to Kafka brokers
  - Subscribes to configured topics
  - Processes messages through the handler
  - Handles partition rebalancing

#### 4. `kafkaConsumer.Close()`

- **Purpose**: Gracefully shuts down the consumer
- **Input**: None
- **Output**: Error if shutdown fails
- **What it does**:
  - Stops consuming new messages
  - Waits for current messages to finish processing
  - Closes Kafka connections

## 📋 Event Processing Flow

With the new manual control approach, here's how CDC events are processed:

### 1. Manual Consumption Control

```go
// In main.go - You control the consumption loop
go func() {
    for {
        if err := consumerGroup.Consume(ctx, topics, handler); err != nil {
            log.Printf("Error from consumer: %v", err)
        }
        if ctx.Err() != nil {
            return
        }
    }
}()
```

### 2. Message Reception

```go
// In ConsumeClaim() method of the handler
case message := <-claim.Messages():
    if err := h.processCDCEvent(message); err != nil {
        log.Printf("Error processing CDC event: %v", err)
    } else {
        session.MarkMessage(message, "")
    }
```

### 3. Individual Message Processing (New!)

You can also process individual messages directly for testing:

```go
// Process a single message manually
err := kafkaConsumer.ProcessMessage(message)
if err != nil {
    log.Printf("Error processing message: %v", err)
}
```

### 4. Event Parsing

```go
// In processCDCEvent() method
var cdcEvent CDCEvent
if err := json.Unmarshal(message.Value, &cdcEvent); err != nil {
    return fmt.Errorf("failed to unmarshal CDC event: %w", err)
}
```

### 5. Handler Routing

```go
// Route to appropriate handler based on operation
switch cdcEvent.Operation {
case "c", "r": // INSERT
    err = h.handleInsert(&cdcEvent)
case "u": // UPDATE
    err = h.handleUpdate(&cdcEvent)
case "d": // DELETE
    err = h.handleDelete(&cdcEvent)
}
```

### 4. Business Logic Execution

Each handler executes table-specific business logic:

```go
func (h *CDCHandler) handleInsert(event *CDCEvent) error {
    switch event.Source.Table {
    case "sales_orders":
        return h.processSalesOrderInsert(event.After)
    case "customers":
        return h.processCustomerInsert(event.After)
    case "products":
        return h.processProductInsert(event.After)
    }
}
```

## 📊 CDC Event Format

The consumer expects CDC events in the following JSON format (compatible with Debezium):

```json
{
  "op": "c",
  "before": null,
  "after": {
    "id": 1,
    "name": "John Doe",
    "email": "john@example.com"
  },
  "source": {
    "version": "1.9.0",
    "connector": "mysql",
    "name": "dbserver1",
    "db": "inventory",
    "table": "customers",
    "server_id": 223344,
    "file": "mysql-bin.000003",
    "pos": 154,
    "row": 0
  },
  "ts_ms": 1465491411815,
  "schema": {...}
}
```

### Operation Types

- `c` or `r`: CREATE/READ (INSERT operations)
- `u`: UPDATE operations
- `d`: DELETE operations

## 📚 Usage Examples

### Simple Usage Example

Check out <mcfile name="simple_usage.go" path="examples/simple_usage.go"></mcfile> for a complete example of how to use the new API:

```go
package examples

import (
    "context"
    "log"
    "os"
    "os/signal"
    "sync"
    "syscall"

    "github.com/dira/go-cdc-kafka/internal/config"
    "github.com/dira/go-cdc-kafka/internal/consumer"
)

func SimpleUsageExample() {
    // 1. Load configuration
    cfg, err := config.LoadConfig()
    if err != nil {
        log.Fatalf("Failed to load config: %v", err)
    }

    // 2. Create consumer
    kafkaConsumer, err := consumer.NewKafkaConsumer(cfg)
    if err != nil {
        log.Fatalf("Failed to create consumer: %v", err)
    }
    defer kafkaConsumer.Close()

    // 3. Get components for manual control (RabbitMQ-like API)
    consumerGroup := kafkaConsumer.GetConsumerGroup()
    handler := kafkaConsumer.GetHandler()
    topics := kafkaConsumer.GetTopics()

    // 4. You control the listening loop
    ctx, cancel := context.WithCancel(context.Background())
    var wg sync.WaitGroup

    wg.Add(1)
    go func() {
        defer wg.Done()
        for {
            if err := consumerGroup.Consume(ctx, topics, handler); err != nil {
                log.Printf("Error from consumer: %v", err)
            }
            if ctx.Err() != nil {
                return
            }
        }
    }()

    // 5. Handle graceful shutdown
    c := make(chan os.Signal, 1)
    signal.Notify(c, os.Interrupt, syscall.SIGTERM)
    <-c

    log.Println("Shutting down gracefully...")
    cancel()
    wg.Wait()
}
```

## 🎯 Event Processing Examples

### INSERT Event Processing

When an INSERT event is received:

```go
func (h *CDCHandler) handleInsert(event *CDCEvent) error {
    switch event.Source.Table {
    case "sales_orders":
        return h.processSalesOrderInsert(event.After)
    case "customers":
        return h.processCustomerInsert(event.After)
    case "products":
        return h.processProductInsert(event.After)
    }
}

func (h *CDCHandler) processSalesOrderInsert(data map[string]interface{}) error {
    orderID := data["id"]
    customerID := data["customer_id"]

    log.Printf("Processing new sales order: %v for customer: %v", orderID, customerID)

    // Your custom business logic here:
    // - Update customer statistics
    // - Send order confirmation email
    // - Update inventory
    // - Trigger fulfillment process

    return nil
}
```

### UPDATE Event Processing

```go
func (h *CDCHandler) handleUpdate(event *CDCEvent) error {
    // Detect what changed
    changes := h.detectChanges(event.Before, event.After)

    switch event.Source.Table {
    case "customers":
        return h.processCustomerUpdate(event.After, changes)
    case "sales_orders":
        return h.processSalesOrderUpdate(event.After, changes)
    }
    return nil
}

func (h *CDCHandler) processCustomerUpdate(data map[string]interface{}, changes map[string]interface{}) error {
    customerID := data["id"]

    // Check what fields changed
    if emailChanged, ok := changes["email"]; ok {
        log.Printf("Customer %v email changed to: %v", customerID, emailChanged)
        // Send email verification
    }

    if statusChanged, ok := changes["status"]; ok {
        log.Printf("Customer %v status changed to: %v", customerID, statusChanged)
        // Update customer tier, send notifications
    }

    return nil
}
```

### DELETE Event Processing

```go
func (h *CDCHandler) handleDelete(event *CDCEvent) error {
    switch event.Source.Table {
    case "products":
        return h.processProductDelete(event.Before)
    case "customers":
        return h.processCustomerDelete(event.Before)
    }
    return nil
}

func (h *CDCHandler) processProductDelete(data map[string]interface{}) error {
    productID := data["id"]

    log.Printf("Processing product deletion: %v", productID)

    // Your custom business logic here:
    // - Remove from search indexes
    // - Update inventory systems
    // - Archive product data
    // - Cancel pending orders

    return nil
}
```

## ⚙️ Configuration Details

### Environment Variables

| Variable               | Description                    | Default              | Required |
| ---------------------- | ------------------------------ | -------------------- | -------- |
| `KAFKA_HOST`           | Kafka broker host and port     | `localhost:9092`     | Yes      |
| `KAFKA_CONSUMER_GROUP` | Consumer group ID              | `cdc-consumer-group` | Yes      |
| `KAFKA_TOPICS`         | Comma-separated list of topics | `cdc-events`         | Yes      |
| `KAFKA_USERNAME`       | SASL username                  | -                    | No       |
| `KAFKA_PASSWORD`       | SASL password                  | -                    | No       |
| `KAFKA_SASL_MECHANISM` | SASL mechanism                 | `SCRAM-SHA-512`      | No       |
| `KAFKA_PROTOCOL`       | Kafka protocol                 | `SASL_PLAINTEXT`     | No       |
| `CDC_BATCH_SIZE`       | Messages per batch             | `100`                | No       |
| `CDC_PROCESS_TIMEOUT`  | Processing timeout (seconds)   | `30`                 | No       |

### Configuration Structure

```go
type Config struct {
    Kafka KafkaConfig  // Kafka connection settings
    CDC   CDCConfig    // CDC processing settings
}

type KafkaConfig struct {
    Host           string
    ConsumerGroup  string
    Topics         []string
    Username       string
    Password       string
    SASLMechanism  string
    Protocol       string
}

type CDCConfig struct {
    BatchSize      int
    ProcessTimeout int
}
```

## 🔍 Customizing Event Processing

To customize how CDC events are processed, modify the handler methods in `internal/consumer/kafka_consumer.go`:

### Example: Custom Sales Order Processing

```go
func (h *CDCHandler) processSalesOrderInsert(data map[string]interface{}) error {
    orderID := data["id"]
    customerID := data["customer_id"]
    amount := data["total_amount"]

    // 1. Update customer statistics
    if err := h.updateCustomerStats(customerID, amount); err != nil {
        return fmt.Errorf("failed to update customer stats: %w", err)
    }

    // 2. Send order confirmation
    if err := h.sendOrderConfirmation(orderID, customerID); err != nil {
        log.Printf("Warning: failed to send order confirmation: %v", err)
        // Don't fail the entire process for notification failures
    }

    // 3. Update inventory
    if err := h.updateInventory(data); err != nil {
        return fmt.Errorf("failed to update inventory: %w", err)
    }

    // 4. Trigger fulfillment
    if err := h.triggerFulfillment(orderID); err != nil {
        log.Printf("Warning: failed to trigger fulfillment: %v", err)
    }

    log.Printf("✅ Successfully processed sales order insert: %v", orderID)
    return nil
}
```

### Example: Customer Profile Sync

```go
func (h *CDCHandler) processCustomerUpdate(data map[string]interface{}, changes map[string]interface{}) error {
    customerID := data["id"]

    // Sync to CRM system
    if err := h.syncToCRM(customerID, data); err != nil {
        return fmt.Errorf("failed to sync to CRM: %w", err)
    }

    // Update search index
    if err := h.updateSearchIndex("customers", customerID, data); err != nil {
        log.Printf("Warning: failed to update search index: %v", err)
    }

    // Check for significant changes
    if emailChanged := changes["email"]; emailChanged != nil {
        if err := h.sendEmailVerification(customerID, emailChanged.(string)); err != nil {
            log.Printf("Warning: failed to send email verification: %v", err)
        }
    }

    return nil
}
```

## 📊 Monitoring and Metrics

### Built-in Metrics

The application includes comprehensive metrics tracking:

- **Messages Processed**: Total number of successfully processed messages
- **Messages Errored**: Total number of messages that failed processing
- **Processing Duration**: Time taken to process the last message
- **Success Rate**: Percentage of successfully processed messages
- **Uptime**: Total application uptime

### Console Output

When running the consumer, you'll see detailed logs:

```
=== CDC Kafka Consumer Started ===
✅ Configuration loaded - Host: localhost:9092, Group: cdc-consumer-group, Topics: [cdc-events]
🔧 Creating Kafka consumer...
✅ Kafka consumer created successfully
🚀 Starting CDC event consumption...
📡 Consumer goroutine started - listening for CDC events...
```

### Event Processing Logs

When events are received:

```
Received message from topic cdc-events, partition 0, offset 123
CDC Event - Operation: c, Table: sales_orders, Timestamp: 1640995200000
Processing INSERT for table: sales_orders
Sales order insert - ID: 12345, Customer: 67890, Amount: 299.99
✅ Successfully processed sales order insert
```

### Metrics Reports

Metrics are logged every 5 minutes:

```
📊 === CDC Consumer Metrics ===
📈 Messages Processed: 1,247
❌ Messages Errored: 3
✅ Success Rate: 99.8%
⏱️  Last Processing Duration: 45ms
🕐 Uptime: 2h 15m 30s
```

## 🚨 Error Handling

The consumer implements several error handling strategies:

### 1. Message Parsing Errors

```go
if err := json.Unmarshal(message.Value, &cdcEvent); err != nil {
    log.Printf("❌ Failed to parse CDC event: %v", err)
    // Message is skipped, processing continues
    return nil
}
```

### 2. Processing Errors

```go
if err := h.handleInsert(&cdcEvent); err != nil {
    log.Printf("❌ Error processing INSERT event: %v", err)
    h.metrics.IncrementErrors()
    return err // Message will be retried
}
```

### 3. Connection Errors

- Automatic reconnection with exponential backoff
- Consumer group rebalancing
- Graceful degradation

### 4. Graceful Shutdown

```go
// Signal handling
c := make(chan os.Signal, 1)
signal.Notify(c, os.Interrupt, syscall.SIGTERM)
<-c

log.Println("🛑 Shutting down gracefully...")
cancel() // Cancel context
kafkaConsumer.Close() // Close consumer
```

## 🐳 Running with Docker

### Dockerfile

```dockerfile
FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o cdc-consumer main.go

FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/cdc-consumer .
CMD ["./cdc-consumer"]
```

### Build and Run

```bash
# Build Docker image
docker build -t cdc-consumer .

# Run with environment file
docker run --env-file .env cdc-consumer

# Run with environment variables
docker run -e KAFKA_HOST=kafka:9092 -e KAFKA_TOPICS=cdc-events cdc-consumer
```

## 🚀 Performance Considerations

### 1. Batch Processing

- Configure `CDC_BATCH_SIZE` for optimal throughput
- Balance between latency and throughput
- Monitor consumer lag

### 2. Parallel Processing

- Consumer uses goroutines for concurrent processing
- Each partition is processed independently
- Scale horizontally with multiple consumer instances

### 3. Memory Management

- Monitor memory usage with large message volumes
- Configure appropriate timeouts
- Implement backpressure if needed

### 4. Error Recovery

- Failed messages are logged but don't stop processing
- Implement retry logic for transient failures
- Use dead letter queues for persistent failures

## 📈 Scaling and Deployment

### Horizontal Scaling

The consumer supports horizontal scaling through Kafka consumer groups:

1. Deploy multiple instances with the same `KAFKA_CONSUMER_GROUP`
2. Kafka will automatically distribute partitions across instances
3. Monitor consumer lag to determine optimal instance count

### Production Checklist

- [ ] Configure appropriate `KAFKA_CONSUMER_GROUP` for your environment
- [ ] Set up monitoring and alerting for metrics
- [ ] Configure log aggregation (structured logging recommended)
- [ ] Set appropriate resource limits (CPU, memory)
- [ ] Configure SASL authentication for secure environments
- [ ] Set up health checks and readiness probes
- [ ] Configure auto-scaling based on consumer lag
- [ ] Implement dead letter queue handling
- [ ] Set up backup and recovery procedures

## 🔧 Development

### Running Tests

```bash
# Run all tests
go test ./...

# Run tests with coverage
go test -cover ./...

# Run specific test
go test -run TestKafkaConsumer ./internal/consumer
```

### Adding New Features

1. Create feature branches from `main`
2. Add tests for new functionality
3. Update documentation as needed
4. Submit pull requests for review

### Local Development Setup

```bash
# Start local Kafka (using Docker Compose)
docker-compose up -d kafka zookeeper

# Run the consumer in development mode
go run main.go

# Send test events
cd cmd/test-sender && go run main.go
```

## 🔍 Troubleshooting

### Common Issues

1. **Connection Failures**

   - Check Kafka broker connectivity: `telnet localhost 9092`
   - Verify SASL credentials
   - Ensure topics exist: `kafka-topics --list --bootstrap-server localhost:9092`

2. **Authentication Errors**

   - Verify `KAFKA_USERNAME` and `KAFKA_PASSWORD`
   - Check SASL mechanism configuration
   - Ensure user has proper permissions

3. **Processing Errors**

   - Review handler function implementations
   - Check data format expectations
   - Verify external service connectivity
   - Monitor resource usage

4. **Consumer Lag**
   - Increase number of consumer instances
   - Optimize processing logic
   - Increase `CDC_BATCH_SIZE`
   - Check partition distribution

### Debug Mode

Enable debug logging:

```bash
export LOG_LEVEL=debug
go run main.go
```

### Health Checks

Monitor consumer health:

```bash
# Check if consumer is processing messages
tail -f logs/consumer.log | grep "Successfully processed"

# Monitor consumer lag
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group cdc-consumer-group
```

## 🎉 Success!

You now have a fully functional CDC consumer that:

✅ **Connects** to Kafka brokers  
✅ **Processes** CDC events in real-time  
✅ **Routes** events to appropriate handlers  
✅ **Executes** your business logic  
✅ **Handles** errors gracefully  
✅ **Provides** detailed monitoring  
✅ **Scales** horizontally  
✅ **Supports** production deployment

The consumer function in `main.go` is ready to process incoming events from your handler file!

## 📚 Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Debezium CDC Documentation](https://debezium.io/documentation/)
- [Sarama Kafka Client](https://github.com/Shopify/sarama)
- [Go Context Package](https://golang.org/pkg/context/)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.
