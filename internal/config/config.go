package config

import (
	"os"
	"strconv"
	"strings"
)

// Config holds the configuration for the CDC Kafka consumer
type Config struct {
	Kafka KafkaConfig
	CDC   CDCConfig
}

// KafkaConfig holds Kafka-specific configuration
type KafkaConfig struct {
	Host          string
	ConsumerGroup string
	Topics        []string
	Username      string
	Password      string
	SASLMechanism string
	Protocol      string
}

// CDCConfig holds CDC-specific configuration
type CDCConfig struct {
	BatchSize      int
	ProcessTimeout int // in seconds
}

// Load loads configuration from environment variables with sensible defaults
func Load() (*Config, error) {
	cfg := &Config{
		Kafka: KafkaConfig{
			Host:          getEnv("KAFKA_HOST", "localhost:9092"),
			ConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", "cdc-consumer-group"),
			Topics:        getEnvAsSlice("KAFKA_TOPICS", []string{"cdc-events"}),
			Username:      getEnv("KAFKA_USERNAME", ""),
			Password:      getEnv("KAFKA_PASSWORD", ""),
			SASLMechanism: getEnv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
			Protocol:      getEnv("KAFKA_PROTOCOL", "SASL_PLAINTEXT"),
		},
		CDC: CDCConfig{
			BatchSize:      getEnvAsInt("CDC_BATCH_SIZE", 100),
			ProcessTimeout: getEnvAsInt("CDC_PROCESS_TIMEOUT", 30),
		},
	}

	return cfg, nil
}

// Helper functions for environment variable parsing
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		return strings.Split(value, ",")
	}
	return defaultValue
}

func getEnvAsInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvAsBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolValue, err := strconv.ParseBool(value); err == nil {
			return boolValue
		}
	}
	return defaultValue
}
