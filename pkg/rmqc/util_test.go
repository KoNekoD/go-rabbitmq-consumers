package rmqc

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRetryExpiration(t *testing.T) {
	const limit = 14 * 24 * time.Hour

	now := time.Now()
	failedAgo := func(d time.Duration) amqp.Table { return headersWithRetry(nil, 1, now.Add(-d)) }

	tests := []struct {
		name    string
		headers amqp.Table
		limit   time.Duration
		want    bool
	}{
		{"never failed before", nil, limit, false},
		{"retried before the header existed", amqp.Table{retryAttemptHeader: int32(5000)}, limit, false},
		{"limit is not reached", failedAgo(limit - time.Minute), limit, false},
		{"limit is reached", failedAgo(limit + time.Minute), limit, true},
		{"no limit", failedAgo(100 * limit), 0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isRetryExpired(getFirstFailedAt(tt.headers, now), now, tt.limit)
			if got != tt.want {
				t.Fatalf("expired = %v, want %v", got, tt.want)
			}
		})
	}
}
