package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9092"},
		Topic:    "orders",
		Balancer: &kafka.LeastBytes{},
	})
	defer writer.Close()

	testOrder := map[string]interface{}{
		"order_uid":    "test123456789",
		"track_number": "TEST123456",
		"entry":        "WBIL",
		"delivery": map[string]interface{}{
			"name":    "John Doe",
			"phone":   "+79161234567",
			"zip":     "123456",
			"city":    "Moscow",
			"address": "Lenina st. 1",
			"region":  "Moscow region",
			"email":   "john@example.com",
		},
		"payment": map[string]interface{}{
			"transaction":   "test123456789",
			"request_id":    "",
			"currency":      "USD",
			"provider":      "wbpay",
			"amount":        2000,
			"payment_dt":    1637907727,
			"bank":          "sberbank",
			"delivery_cost": 500,
			"goods_total":   1500,
			"custom_fee":    0,
		},
		"items": []map[string]interface{}{
			{
				"chrt_id":      123456,
				"track_number": "TEST123456",
				"price":        500,
				"rid":          "test_rid_123",
				"name":         "Test Product",
				"sale":         10,
				"size":         "M",
				"total_price":  450,
				"nm_id":        789012,
				"brand":        "Test Brand",
				"status":       202,
			},
		},
		"locale":             "en",
		"internal_signature": "",
		"customer_id":        "test_customer",
		"delivery_service":   "post",
		"shardkey":           "1",
		"sm_id":              100,
		"date_created":       time.Now().Format(time.RFC3339),
		"oof_shard":          "1",
	}

	message, _ := json.Marshal(testOrder)

	err := writer.WriteMessages(context.Background(),
		kafka.Message{
			Value: message,
		},
	)

	if err != nil {
		log.Fatal("failed to write messages:", err)
	}

	fmt.Println("✅ Test message sent to Kafka")
}
