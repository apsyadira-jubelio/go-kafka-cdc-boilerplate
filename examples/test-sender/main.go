package main

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/json"
	"fmt"
	"hash"
	"log"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/joho/godotenv"
	"github.com/xdg-go/scram"
)

// XDGSCRAMClient implements the SCRAM client for Kafka authentication
type XDGSCRAMClient struct {
	*scram.Client
	*scram.ClientConversation
	HashGeneratorFcn func() hash.Hash
}

func (x *XDGSCRAMClient) Begin(userName, password, authzID string) (err error) {
	x.Client, err = scram.HashGeneratorFcn(x.HashGeneratorFcn).NewClient(userName, password, authzID)
	if err != nil {
		return err
	}
	x.ClientConversation = x.Client.NewConversation()
	return nil
}

func (x *XDGSCRAMClient) Step(challenge string) (response string, err error) {
	response, err = x.ClientConversation.Step(challenge)
	return
}

func (x *XDGSCRAMClient) Done() bool {
	return x.ClientConversation.Done()
}

// CDCEvent represents a sample CDC event structure
type CDCEvent struct {
	Operation string                 `json:"op"`
	Before    map[string]interface{} `json:"before"`
	After     map[string]interface{} `json:"after"`
	Source    CDCSource              `json:"source"`
	Timestamp int64                  `json:"ts_ms"`
}

type CDCSource struct {
	Version   string `json:"version"`
	Connector string `json:"connector"`
	Name      string `json:"name"`
	Database  string `json:"db"`
	Table     string `json:"table"`
	ServerID  int64  `json:"server_id"`
}

func main() {
	// Load environment variables from project root
	if err := godotenv.Load("../../.env"); err != nil {
		// Try current directory as fallback
		if err2 := godotenv.Load(); err2 != nil {
			log.Printf("Warning: .env file not found in project root or current directory: %v", err)
		}
	}

	log.Println("=== CDC Event Test Sender ===")
	log.Println("This tool sends sample CDC events to test your consumer")
	log.Println()

	// Get Kafka configuration
	kafkaHost := getEnv("KAFKA_HOST", "localhost:9092")
	topic := getEnv("KAFKA_TOPICS", "cdc-events")

	log.Printf("Kafka Host: %s", kafkaHost)
	log.Printf("Topic: %s", topic)
	log.Println()

	// Create Kafka producer
	producer, err := createProducer(kafkaHost)
	if err != nil {
		log.Fatalf("Failed to create producer: %v", err)
	}
	defer producer.Close()

	log.Println("✅ Kafka producer created successfully")
	log.Println()

	// Send sample events
	log.Println("📤 Sending sample CDC events...")

	// 1. INSERT event for sales_orders
	insertEvent := createSampleInsertEvent()
	if err := sendEvent(producer, topic, insertEvent, "INSERT Event - New Sales Order"); err != nil {
		log.Printf("❌ Failed to send INSERT event: %v", err)
	}

	time.Sleep(2 * time.Second)

	// 2. UPDATE event for customers
	updateEvent := createSampleUpdateEvent()
	if err := sendEvent(producer, topic, updateEvent, "UPDATE Event - Customer Profile Change"); err != nil {
		log.Printf("❌ Failed to send UPDATE event: %v", err)
	}

	time.Sleep(2 * time.Second)

	// 3. DELETE event for products
	deleteEvent := createSampleDeleteEvent()
	if err := sendEvent(producer, topic, deleteEvent, "DELETE Event - Product Removal"); err != nil {
		log.Printf("❌ Failed to send DELETE event: %v", err)
	}

	log.Println()
	log.Println("✅ All sample events sent successfully!")
	log.Println("🔍 Check your consumer logs to see how events are processed")
	log.Println()
	log.Println("Expected Consumer Processing:")
	log.Println("1. INSERT → handleInsert() → processSalesOrderInsert()")
	log.Println("2. UPDATE → handleUpdate() → processCustomerUpdate()")
	log.Println("3. DELETE → handleDelete() → processProductDelete()")
}

func createProducer(kafkaHost string) (sarama.SyncProducer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3

	// Add SASL configuration if needed
	username := os.Getenv("KAFKA_USERNAME")
	password := os.Getenv("KAFKA_PASSWORD")
	saslMechanism := getEnv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")

	if username != "" && password != "" {
		config.Net.SASL.Enable = true
		config.Net.SASL.User = username
		config.Net.SASL.Password = password

		// Set SASL mechanism based on configuration
		switch saslMechanism {
		case "SCRAM-SHA-512":
			config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &XDGSCRAMClient{HashGeneratorFcn: sha512.New}
			}
		case "SCRAM-SHA-256":
			config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &XDGSCRAMClient{HashGeneratorFcn: sha256.New}
			}
		case "PLAIN":
			config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		default:
			config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &XDGSCRAMClient{HashGeneratorFcn: sha512.New}
			}
		}
	}

	return sarama.NewSyncProducer([]string{kafkaHost}, config)
}

func createSampleInsertEvent() CDCEvent {
	return CDCEvent{
		Operation: "c", // CREATE/INSERT
		Before:    nil,
		After: map[string]interface{}{
			"id":           12345,
			"customer_id":  67890,
			"total_amount": 299.99,
			"status":       "pending",
			"created_at":   time.Now().Format(time.RFC3339),
			"items": []map[string]interface{}{
				{
					"product_id": 101,
					"quantity":   2,
					"price":      149.99,
				},
			},
		},
		Source: CDCSource{
			Version:   "1.0.0",
			Connector: "mysql",
			Name:      "ecommerce-connector",
			Database:  "ecommerce",
			Table:     "sales_orders",
			ServerID:  1,
		},
		Timestamp: time.Now().UnixMilli(),
	}
}

func createSampleUpdateEvent() CDCEvent {
	return CDCEvent{
		Operation: "u", // UPDATE
		Before: map[string]interface{}{
			"id":    67890,
			"email": "old.email@example.com",
			"tier":  "bronze",
		},
		After: map[string]interface{}{
			"id":          67890,
			"email":       "new.email@example.com",
			"tier":        "silver",
			"total_spent": 1250.00,
			"last_login":  time.Now().Format(time.RFC3339),
			"updated_at":  time.Now().Format(time.RFC3339),
		},
		Source: CDCSource{
			Version:   "1.0.0",
			Connector: "mysql",
			Name:      "ecommerce-connector",
			Database:  "ecommerce",
			Table:     "customers",
			ServerID:  1,
		},
		Timestamp: time.Now().UnixMilli(),
	}
}

func createSampleDeleteEvent() CDCEvent {
	return CDCEvent{
		Operation: "d", // DELETE
		Before: map[string]interface{}{
			"id":       101,
			"name":     "Discontinued Product",
			"price":    149.99,
			"category": "electronics",
			"stock":    0,
			"status":   "discontinued",
		},
		After: nil,
		Source: CDCSource{
			Version:   "1.0.0",
			Connector: "mysql",
			Name:      "ecommerce-connector",
			Database:  "ecommerce",
			Table:     "products",
			ServerID:  1,
		},
		Timestamp: time.Now().UnixMilli(),
	}
}

func sendEvent(producer sarama.SyncProducer, topic string, event CDCEvent, description string) error {
	// Marshal event to JSON
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	// Create Kafka message
	message := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(eventJSON),
		Headers: []sarama.RecordHeader{
			{
				Key:   []byte("event_type"),
				Value: []byte("cdc"),
			},
			{
				Key:   []byte("table"),
				Value: []byte(event.Source.Table),
			},
		},
	}

	// Send message
	partition, offset, err := producer.SendMessage(message)
	if err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}

	log.Printf("✅ %s", description)
	log.Printf("   📍 Sent to partition %d, offset %d", partition, offset)
	log.Printf("   📋 Table: %s, Operation: %s", event.Source.Table, event.Operation)
	log.Printf("   📄 Event size: %d bytes", len(eventJSON))
	log.Println()

	return nil
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
