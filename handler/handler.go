package handler

import (
	"encoding/json"
	"go-cdc-kafka/internal/consumer"
	"go-cdc-kafka/service"
	"log"

	"github.com/IBM/sarama"
)

type Handler struct {
	service *service.Service
}

func NewHandler(service *service.Service) *Handler {
	return &Handler{
		service: service,
	}
}

// ProcessMessage processes CDC events and calls appropriate handlers
func (h *Handler) ProcessMessage(event *consumer.CDCEvent, message *sarama.ConsumerMessage) error {
	log.Printf("Processing message from topic: %s, partition: %d, offset: %d",
		message.Topic, message.Partition, message.Offset)

	// First, process data by table type
	if err := processDataByTable(event); err != nil {
		log.Printf("Error processing data by table: %v", err)
		return err
	}

	// Then process based on operation type
	switch event.Operation {
	case "c", "r": // Create/Read (Insert)
		return h.handleInsert(event, message)
	case "u": // Update
		return h.handleUpdate(event, message)
	case "d": // Delete
		return h.handleDelete(event, message)
	default:
		log.Printf("Unknown operation: %s", event.Operation)
		return nil
	}
}

// handleInsert processes INSERT operations
func (h *Handler) handleInsert(event *consumer.CDCEvent, message *sarama.ConsumerMessage) error {
	log.Printf("Handling INSERT operation for table: %s", event.Source.Table)

	// Convert After data to JSON for logging
	if afterData, err := json.Marshal(event.After); err == nil {
		log.Printf("New record data: %s", string(afterData))
	}

	// Add your custom insert logic here
	// For example: save to database, send to another service, etc.

	return nil
}

// handleUpdate processes UPDATE operations
func (h *Handler) handleUpdate(event *consumer.CDCEvent, message *sarama.ConsumerMessage) error {
	log.Printf("Handling UPDATE operation for table: %s", event.Source.Table)

	// Convert Before and After data to JSON for logging
	if beforeData, err := json.Marshal(event.Before); err == nil {
		log.Printf("Previous record data: %s", string(beforeData))
	}
	if afterData, err := json.Marshal(event.After); err == nil {
		log.Printf("Updated record data: %s", string(afterData))
	}

	// Add your custom update logic here

	return nil
}

// handleDelete processes DELETE operations
func (h *Handler) handleDelete(event *consumer.CDCEvent, message *sarama.ConsumerMessage) error {
	log.Printf("Handling DELETE operation for table: %s", event.Source.Table)

	// Convert Before data to JSON for logging
	if beforeData, err := json.Marshal(event.Before); err == nil {
		log.Printf("Deleted record data: %s", string(beforeData))
	}

	// Add your custom delete logic here

	return nil
}

// ProcessUserData processes user-related CDC events
func ProcessUserData(event *consumer.CDCEvent) error {
	log.Printf("Processing user data for operation: %s", event.Operation)

	// Extract user ID if available
	var userID interface{}
	if event.After != nil {
		userID = event.After["id"]
	} else if event.Before != nil {
		userID = event.Before["id"]
	}

	if userID != nil {
		log.Printf("Processing user ID: %v", userID)
		// Add your user-specific processing logic here
	}

	return nil
}

// ProcessOrderData processes order-related CDC events
func ProcessOrderData(event *consumer.CDCEvent) error {
	log.Printf("Processing order data for operation: %s", event.Operation)

	// Extract order ID if available
	var orderID interface{}
	if event.After != nil {
		orderID = event.After["order_id"]
	} else if event.Before != nil {
		orderID = event.Before["order_id"]
	}

	if orderID != nil {
		log.Printf("Processing order ID: %v", orderID)
		// Add your order-specific processing logic here
	}

	return nil
}

// processDataByTable processes CDC events based on table name
func processDataByTable(event *consumer.CDCEvent) error {
	switch event.Source.Table {
	case "users":
		return ProcessUserData(event)
	case "orders":
		return ProcessOrderData(event)
	case "products":
		return processProductData(event)
	default:
		log.Printf("Processing data for table: %s", event.Source.Table)
		return nil
	}
}

// processProductData processes product-related CDC events
func processProductData(event *consumer.CDCEvent) error {
	log.Printf("Processing product data for operation: %s", event.Operation)

	// Extract product ID if available
	var productID interface{}
	if event.After != nil {
		productID = event.After["product_id"]
	} else if event.Before != nil {
		productID = event.Before["product_id"]
	}

	if productID != nil {
		log.Printf("Processing product ID: %v", productID)
		// Add your product-specific processing logic here
	}

	return nil
}
