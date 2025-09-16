package consumer

import (
	"log"
	"sync/atomic"
	"time"
)

// Metrics holds various metrics for monitoring the CDC consumer
type Metrics struct {
	MessagesProcessed   int64
	MessagesErrored     int64
	LastProcessedTime   time.Time
	ProcessingDuration  time.Duration
	StartTime          time.Time
}

// NewMetrics creates a new metrics instance
func NewMetrics() *Metrics {
	return &Metrics{
		StartTime: time.Now(),
	}
}

// IncrementProcessed atomically increments the processed message counter
func (m *Metrics) IncrementProcessed() {
	atomic.AddInt64(&m.MessagesProcessed, 1)
	m.LastProcessedTime = time.Now()
}

// IncrementErrored atomically increments the error counter
func (m *Metrics) IncrementErrored() {
	atomic.AddInt64(&m.MessagesErrored, 1)
}

// GetProcessed returns the current processed message count
func (m *Metrics) GetProcessed() int64 {
	return atomic.LoadInt64(&m.MessagesProcessed)
}

// GetErrored returns the current error count
func (m *Metrics) GetErrored() int64 {
	return atomic.LoadInt64(&m.MessagesErrored)
}

// LogStats logs current statistics
func (m *Metrics) LogStats() {
	processed := m.GetProcessed()
	errored := m.GetErrored()
	uptime := time.Since(m.StartTime)
	
	log.Printf("CDC Consumer Stats - Processed: %d, Errors: %d, Uptime: %v, Last Processed: %v",
		processed, errored, uptime, m.LastProcessedTime.Format(time.RFC3339))
}

// StartPeriodicLogging starts logging stats at regular intervals
func (m *Metrics) StartPeriodicLogging(interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		for range ticker.C {
			m.LogStats()
		}
	}()
}