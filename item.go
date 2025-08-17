package main

import "time"

// Item represents a DynamoDB record.
type Item struct {
	Key         string    `dynamodbav:"key"`
	Value       string    `dynamodbav:"value"`
	ExpiresAt   time.Time `dynamodbav:"expiresAt"`
	IsProcessing bool      `dynamodbav:"isProcessing"`
	TTL          int64     `dynamodbav:"ttl"` // TTL is the Unix epoch timestamp for automatic deletion.
}
