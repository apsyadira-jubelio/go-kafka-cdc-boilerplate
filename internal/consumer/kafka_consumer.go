package consumer

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/json"
	"fmt"
	"hash"
	"log"
	"sync"
	"time"

	"go-cdc-kafka/internal/config"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"
)

// XDGSCRAMClient implements sarama.SCRAMClient interface using xdg-go/scram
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

// KafkaConsumer represents a Kafka consumer for CDC events
type KafkaConsumer struct {
	config        *config.Config
	consumerGroup sarama.ConsumerGroup
	handler       *CDCHandler
	wg            sync.WaitGroup
}

// MessageProcessor defines interface for custom message processing
type MessageProcessor interface {
	ProcessMessage(event *CDCEvent, message *sarama.ConsumerMessage) error
}

// CDCHandler implements sarama.ConsumerGroupHandler for processing CDC events
type CDCHandler struct {
	ready     chan bool
	metrics   *Metrics
	processor MessageProcessor // Custom processor for handling messages
}

// CDCEvent represents a Change Data Capture event
type CDCEvent struct {
	Operation string                 `json:"op"`     // INSERT, UPDATE, DELETE
	Before    map[string]interface{} `json:"before"` // Previous state (for UPDATE/DELETE)
	After     map[string]interface{} `json:"after"`  // New state (for INSERT/UPDATE)
	Source    CDCSource              `json:"source"` // Source metadata
	Timestamp int64                  `json:"ts_ms"`  // Timestamp in milliseconds
	Schema    map[string]interface{} `json:"schema"` // Schema information
}

// CDCSource contains metadata about the source of the CDC event
type CDCSource struct {
	Version   string `json:"version"`
	Connector string `json:"connector"`
	Name      string `json:"name"`
	Database  string `json:"db"`
	Table     string `json:"table"`
	ServerID  int64  `json:"server_id"`
	File      string `json:"file"`
	Position  int64  `json:"pos"`
	Row       int    `json:"row"`
}

// NewKafkaConsumer creates a new Kafka consumer with default configuration
func NewKafkaConsumer(cfg *config.Config) (*KafkaConsumer, error) {
	// Configure Sarama
	saramaConfig := sarama.NewConfig()
	saramaConfig.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	saramaConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
	saramaConfig.Consumer.Group.Session.Timeout = 10000000000   // 10 seconds
	saramaConfig.Consumer.Group.Heartbeat.Interval = 3000000000 // 3 seconds
	saramaConfig.Version = sarama.V2_6_0_0

	// Configure SASL authentication
	if cfg.Kafka.Username != "" && cfg.Kafka.Password != "" {
		saramaConfig.Net.SASL.Enable = true
		saramaConfig.Net.SASL.User = cfg.Kafka.Username
		saramaConfig.Net.SASL.Password = cfg.Kafka.Password

		// Set SASL mechanism based on configuration
		switch cfg.Kafka.SASLMechanism {
		case "SCRAM-SHA-512":
			saramaConfig.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			saramaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &XDGSCRAMClient{HashGeneratorFcn: sha512.New}
			}
		case "SCRAM-SHA-256":
			saramaConfig.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
			saramaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &XDGSCRAMClient{HashGeneratorFcn: sha256.New}
			}
		case "PLAIN":
			saramaConfig.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		default:
			saramaConfig.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			saramaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &XDGSCRAMClient{HashGeneratorFcn: sha512.New}
			}
		}
	}

	// Create broker list from host
	brokers := []string{cfg.Kafka.Host}

	// Create consumer group
	consumerGroup, err := sarama.NewConsumerGroup(brokers, cfg.Kafka.ConsumerGroup, saramaConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer group: %w", err)
	}

	metrics := NewMetrics()

	// Start periodic metrics logging
	metrics.StartPeriodicLogging(time.Minute * 5)

	return &KafkaConsumer{
		config:        cfg,
		consumerGroup: consumerGroup,
		handler: &CDCHandler{
			ready:   make(chan bool),
			metrics: metrics,
		},
	}, nil
}

// GetConsumerGroup returns the underlying Sarama consumer group for external consumption control
func (kc *KafkaConsumer) GetConsumerGroup() sarama.ConsumerGroup {
	return kc.consumerGroup
}

// GetHandler returns the CDC handler for message processing
func (kc *KafkaConsumer) GetHandler() sarama.ConsumerGroupHandler {
	return kc.handler
}

// GetTopics returns the configured topics
func (kc *KafkaConsumer) GetTopics() []string {
	return kc.config.Kafka.Topics
}

// SetProcessor sets a custom message processor for the CDC handler
func (kc *KafkaConsumer) SetProcessor(processor MessageProcessor) {
	kc.handler.processor = processor
}

// ProcessMessage processes a single Kafka message using the CDC handler
func (kc *KafkaConsumer) ProcessMessage(message *sarama.ConsumerMessage) error {
	return kc.handler.processCDCEvent(message)
}

// Close gracefully shuts down the Kafka consumer
func (kc *KafkaConsumer) Close() error {
	log.Println("Closing Kafka consumer...")
	if err := kc.consumerGroup.Close(); err != nil {
		return fmt.Errorf("failed to close consumer group: %w", err)
	}
	kc.wg.Wait()
	log.Println("Kafka consumer closed successfully")
	return nil
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (h *CDCHandler) Setup(session sarama.ConsumerGroupSession) error {
	log.Printf("CDC Handler setup completed - Member ID: %s", session.MemberID())
	log.Printf("Claims: %v", session.Claims())
	return nil
}

// Cleanup is called when a consumer group session is ending
func (h *CDCHandler) Cleanup(sarama.ConsumerGroupSession) error {
	log.Println("CDC Handler cleanup completed")
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages().
func (h *CDCHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {

	// NOTE: Do not move the code below to a goroutine.
	// The `ConsumeClaim` itself is called within a goroutine
	for {
		select {
		case message := <-claim.Messages():
			if message == nil {
				log.Println("Received nil message, returning")
				return nil
			}

			log.Printf("📨 Received message from topic: %s, partition: %d, offset: %d",
				message.Topic, message.Partition, message.Offset)

			// Process the CDC event
			if err := h.processCDCEvent(message); err != nil {
				log.Printf("Error processing CDC event: %v", err)
				h.metrics.IncrementErrored()
			} else {
				h.metrics.IncrementProcessed()
			}

			// Mark message as processed
			session.MarkMessage(message, "")

		case <-session.Context().Done():
			return nil
		}
	}
}

// processCDCEvent handles individual CDC events
func (h *CDCHandler) processCDCEvent(message *sarama.ConsumerMessage) error {
	startTime := time.Now()

	log.Printf("Received message from topic %s, partition %d, offset %d",
		message.Topic, message.Partition, message.Offset)

	// Parse the CDC event
	var cdcEvent CDCEvent
	if err := json.Unmarshal(message.Value, &cdcEvent); err != nil {
		h.metrics.IncrementErrored()
		return fmt.Errorf("failed to unmarshal CDC event: %w", err)
	}

	// Use custom processor if available, otherwise use default processing
	if h.processor != nil {
		if err := h.processor.ProcessMessage(&cdcEvent, message); err != nil {
			h.metrics.IncrementErrored()
			return fmt.Errorf("custom processor error: %w", err)
		}
	} else {
		// Default processing - just log the CDC event details
		log.Printf("CDC Event - Operation: %s, Table: %s, Timestamp: %d",
			cdcEvent.Operation, cdcEvent.Source.Table, cdcEvent.Timestamp)
	}

	h.metrics.IncrementProcessed()
	h.metrics.ProcessingDuration = time.Since(startTime)

	return nil
}
