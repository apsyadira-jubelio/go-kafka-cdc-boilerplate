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

	// Get consumer group and handler for manual control
	consumerGroup := kafkaConsumer.GetConsumerGroup()
	cdcHandler := kafkaConsumer.GetHandler()
	topics := kafkaConsumer.GetTopics()

	// Start consuming in a goroutine
	log.Printf("🚀 Starting CDC event consumption for topics: %v", topics)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("📡 Consumer goroutine started - listening for CDC events...")
		for {
			select {
			case <-ctx.Done():
				log.Println("Consumer context cancelled")
				return
			default:
				if err := consumerGroup.Consume(ctx, topics, cdcHandler); err != nil {
					log.Printf("❌ Error consuming messages: %v", err)
					cancel()
					return
				}
			}
		}
	}()

	// Handle consumer group errors
	go func() {
		for err := range consumerGroup.Errors() {
			log.Printf("❌ Consumer group error: %v", err)
		}
	}()

	log.Println("🎯 CDC Kafka consumer started and ready to process events!")
	log.Println("⏹️  Press Ctrl+C to stop...")

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigChan:
		log.Println("Received interrupt signal, shutting down...")
	case <-ctx.Done():
		log.Println("Context cancelled, shutting down...")
	}

	// Graceful shutdown
	cancel()
	wg.Wait()
	kafkaConsumer.Close()
	log.Println("CDC Kafka consumer stopped")
}
