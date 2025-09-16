.PHONY: build run test clean deps fmt vet lint docker-build docker-run

# Application name
APP_NAME := cdc-consumer

# Build the application
build:
	go build -o $(APP_NAME) main.go

# Run the application
run:
	go run main.go

# Run tests
test:
	go test -v ./...

# Run tests with coverage
test-coverage:
	go test -v -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

# Clean build artifacts
clean:
	rm -f $(APP_NAME)
	rm -f coverage.out coverage.html

# Download dependencies
deps:
	go mod download
	go mod tidy

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Run linter (requires golangci-lint)
lint:
	golangci-lint run

# Build Docker image
docker-build:
	docker build -t $(APP_NAME) .

# Run Docker container
docker-run:
	docker run --env-file .env $(APP_NAME)

# Development setup
dev-setup: deps
	cp .env.example .env
	@echo "Development environment set up. Please edit .env file with your configuration."

# Help
help:
	@echo "Available commands:"
	@echo "  build         - Build the application binary"
	@echo "  run           - Run the application"
	@echo "  test          - Run tests"
	@echo "  test-coverage - Run tests with coverage report"
	@echo "  clean         - Clean build artifacts"
	@echo "  deps          - Download and tidy dependencies"
	@echo "  fmt           - Format code"
	@echo "  vet           - Run go vet"
	@echo "  lint          - Run linter"
	@echo "  docker-build  - Build Docker image"
	@echo "  docker-run    - Run Docker container"
	@echo "  dev-setup     - Set up development environment"
	@echo "  help          - Show this help message"