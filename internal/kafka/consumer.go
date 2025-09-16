package kafka

import (
	"context"
	"encoding/json"
	"log"
	"order-service/internal/cache"
	"time"

	"order-service/internal/database"
	"order-service/internal/models"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
	db     *database.DB
	cache  *cache.Cache
}

func NewConsumer(db *database.DB, cache *cache.Cache) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  []string{"localhost:9092"},
			Topic:    "orders",
			GroupID:  "order-service-group",
			MinBytes: 10e3, // 10KB
			MaxBytes: 10e6, // 10MB
			MaxWait:  1 * time.Second,
		}),
		db:    db,
		cache: cache,
	}
}

func (c *Consumer) Start() {
	for {
		msg, err := c.reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Kafka read error: %v", err)
			continue
		}

		var order models.Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("Failed to unmarshal order: %v", err)
			continue
		}

		// Сохранение в базу данных
		if err := c.db.SaveOrder(&order); err != nil {
			log.Printf("Failed to save order to DB: %v", err)
			continue
		}

		// Сохранение в кэш
		c.cache.Set(&order)

		log.Printf("Processed order: %s", order.OrderUID)
	}
}
