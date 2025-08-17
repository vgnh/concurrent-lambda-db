package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// DDBService is an interface for DynamoDB operations.
type DDBService interface {
	GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

func GetAndRefreshKey(ctx context.Context, ddbClient DDBService, key string) (string, error) {
	const (
		maxRetries     = 5
		initialWaitMs  = 100
		maxWaitMs      = 2000
		lockTTLSeconds = 300 // 5 minutes
	)

	for attempt := 0; attempt < maxRetries; attempt++ {
		// 1. READ the item
		input := &dynamodb.GetItemInput{
			TableName: aws.String("MyKeyTable"),
			Key: map[string]types.AttributeValue{
				"key": &types.AttributeValueMemberS{Value: key},
			},
		}
		result, err := ddbClient.GetItem(ctx, input)
		if err != nil {
			return "", fmt.Errorf("failed to get item: %w", err)
		}

		var item Item
		if result.Item != nil {
			err = attributevalue.UnmarshalMap(result.Item, &item)
			if err != nil {
				return "", fmt.Errorf("failed to unmarshal item: %w", err)
			}
		}

		// 2. CHECK if it's expired or needs processing
		isExpired := item.ExpiresAt.Before(time.Now())
		if !isExpired && !item.IsProcessing {
			// Found a valid, non-expired key. Return it immediately.
			log.Printf("Found a valid key for '%s'. Returning value: %s", key, item.Value)
			return item.Value, nil
		}

		// 3. ATTEMPT to acquire the lock
		// Only proceed if it's expired and not already being processed.
		if isExpired && !item.IsProcessing {
			log.Printf("Key '%s' is expired. Attempting to acquire lock...", key)

			// Try to acquire the lock with a conditional update
			_, err := ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String("MyKeyTable"),
				Key: map[string]types.AttributeValue{
					"key": &types.AttributeValueMemberS{Value: key},
				},
				UpdateExpression:    aws.String("SET isProcessing = :true_val, ttl = :ttl_val"),
				ConditionExpression: aws.String("attribute_not_exists(isProcessing) OR isProcessing = :false_val"),
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":true_val":  &types.AttributeValueMemberBOOL{Value: true},
					":false_val": &types.AttributeValueMemberBOOL{Value: false},
					":ttl_val":   &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", time.Now().Add(time.Second*lockTTLSeconds).Unix())},
				},
			})

			// If the lock was successfully acquired
			if err == nil {
				log.Printf("Successfully acquired lock for '%s'. Performing business logic...", key)
				// 4. PERFORM EXPENSIVE BUSINESS LOGIC
				// This is the single, expensive API call.
				newValue, newExpiry, apiErr := performExpensiveAPICall()
				if apiErr != nil {
					// Handle API call failure and release the lock
					log.Printf("API call failed for '%s', releasing lock: %v", key, apiErr)
					releaseLock(ctx, ddbClient, key)
					return "", apiErr
				}

				// 5. UPDATE the item with the new value and release the lock
				_, updateErr := ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: aws.String("MyKeyTable"),
					Key: map[string]types.AttributeValue{
						"key": &types.AttributeValueMemberS{Value: key},
					},
					UpdateExpression: aws.String("SET #val = :new_val, #exp = :new_exp, #proc = :false_val"),
					ExpressionAttributeNames: map[string]string{
						"#val":  "value",
						"#exp":  "expiresAt",
						"#proc": "isProcessing",
					},
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":new_val":   &types.AttributeValueMemberS{Value: newValue},
						":new_exp":   &types.AttributeValueMemberS{Value: newExpiry.Format(time.RFC3339)},
						":false_val": &types.AttributeValueMemberBOOL{Value: false},
					},
				})
				if updateErr != nil {
					return "", fmt.Errorf("failed to update item after API call: %w", updateErr)
				}
				log.Printf("Successfully updated key '%s' and released lock.", key)
				return newValue, nil
			}

			// If the conditional update failed, check the error type.
			if _, ok := err.(*types.ConditionalCheckFailedException); ok {
				log.Printf("Lock for '%s' is busy. Backing off...", key)
			} else {
				return "", fmt.Errorf("failed to update item with lock: %w", err)
			}
		}

		// 6. BACKOFF AND RETRY for waiting Lambdas
		waitMs := initialWaitMs * (1 << attempt)
		if waitMs > maxWaitMs {
			waitMs = maxWaitMs
		}
		jitter := rand.Intn(waitMs / 2)
		sleepDuration := time.Duration(waitMs+jitter) * time.Millisecond
		log.Printf("Waiting for %v before retrying...", sleepDuration)
		time.Sleep(sleepDuration)
	}

	return "", fmt.Errorf("failed to get a valid key after %d retries", maxRetries)
}

// releaseLock is a helper function to reset the isProcessing flag.
func releaseLock(ctx context.Context, ddbClient DDBService, key string) {
	_, err := ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String("MyKeyTable"),
		Key: map[string]types.AttributeValue{
			"key": &types.AttributeValueMemberS{Value: key},
		},
		UpdateExpression: aws.String("SET isProcessing = :false_val REMOVE ttl"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":false_val": &types.AttributeValueMemberBOOL{Value: false},
		},
	})
	if err != nil {
		log.Printf("Failed to release lock for '%s': %v", key, err)
	}
}

// performExpensiveAPICall is a placeholder for your actual business logic.
func performExpensiveAPICall() (string, time.Time, error) {
	// Simulate a slow, expensive API call
	time.Sleep(2 * time.Second)
	// Return a new key and an expiration 5 minutes from now
	return "new-api-key-" + time.Now().String(), time.Now().Add(5 * time.Minute), nil
}
