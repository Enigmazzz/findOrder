package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	_ "github.com/lib/pq"           // PostgreSQL драйвер
	"github.com/segmentio/kafka-go" // Kafka клиент
)

// Модели данных
type Order struct {
	OrderUID          string    `json:"order_uid"`
	TrackNumber       string    `json:"track_number"`
	Entry             string    `json:"entry"`
	Delivery          Delivery  `json:"delivery"`
	Payment           Payment   `json:"payment"`
	Items             []Item    `json:"items"`
	Locale            string    `json:"locale"`
	InternalSignature string    `json:"internal_signature"`
	CustomerID        string    `json:"customer_id"`
	DeliveryService   string    `json:"delivery_service"`
	Shardkey          string    `json:"shardkey"`
	SmID              int       `json:"sm_id"`
	DateCreated       time.Time `json:"date_created"`
	OofShard          string    `json:"oof_shard"`
}

type Delivery struct {
	Name    string `json:"name"`
	Phone   string `json:"phone"`
	Zip     string `json:"zip"`
	City    string `json:"city"`
	Address string `json:"address"`
	Region  string `json:"region"`
	Email   string `json:"email"`
}

type Payment struct {
	Transaction  string `json:"transaction"`
	RequestID    string `json:"request_id"`
	Currency     string `json:"currency"`
	Provider     string `json:"provider"`
	Amount       int    `json:"amount"`
	PaymentDt    int64  `json:"payment_dt"`
	Bank         string `json:"bank"`
	DeliveryCost int    `json:"delivery_cost"`
	GoodsTotal   int    `json:"goods_total"`
	CustomFee    int    `json:"custom_fee"`
}

type Item struct {
	ChrtID      int    `json:"chrt_id"`
	TrackNumber string `json:"track_number"`
	Price       int    `json:"price"`
	Rid         string `json:"rid"`
	Name        string `json:"name"`
	Sale        int    `json:"sale"`
	Size        string `json:"size"`
	TotalPrice  int    `json:"total_price"`
	NmID        int    `json:"nm_id"`
	Brand       string `json:"brand"`
	Status      int    `json:"status"`
}

// Кэш в памяти
type Cache struct {
	mu     sync.RWMutex
	orders map[string]*Order
}

func NewCache() *Cache {
	return &Cache{
		orders: make(map[string]*Order),
	}
}

func (c *Cache) Set(order *Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.orders[order.OrderUID] = order
}

func (c *Cache) Get(orderUID string) (*Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	order, exists := c.orders[orderUID]
	return order, exists
}

// База данных
type Database struct {
	*sql.DB
}

//нач сохраняем в кэш

func (db *Database) RestoreCache(cache *Cache) error {
	query := `
        SELECT 
            o.order_uid, o.track_number, o.entry, o.locale, o.internal_signature,
            o.customer_id, o.delivery_service, o.shardkey, o.sm_id, o.date_created, o.oof_shard,
            d.name, d.phone, d.zip, d.city, d.address, d.region, d.email,
            p.transaction, p.request_id, p.currency, p.provider, p.amount, p.payment_dt,
            p.bank, p.delivery_cost, p.goods_total, p.custom_fee
        FROM orders o
        LEFT JOIN deliveries d ON o.order_uid = d.order_uid
        LEFT JOIN payments p ON o.order_uid = p.order_uid
        WHERE o.order_uid = $1`

	rows, err := db.Query(query, "b563feb7b2b84b6test")
	if err != nil {
		return fmt.Errorf("failed to query order: %v", err)
	}
	defer rows.Close()

	if rows.Next() {
		var order Order
		err := rows.Scan(
			&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale, &order.InternalSignature,
			&order.CustomerID, &order.DeliveryService, &order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
			&order.Delivery.Name, &order.Delivery.Phone, &order.Delivery.Zip, &order.Delivery.City,
			&order.Delivery.Address, &order.Delivery.Region, &order.Delivery.Email,
			&order.Payment.Transaction, &order.Payment.RequestID, &order.Payment.Currency, &order.Payment.Provider,
			&order.Payment.Amount, &order.Payment.PaymentDt, &order.Payment.Bank, &order.Payment.DeliveryCost,
			&order.Payment.GoodsTotal, &order.Payment.CustomFee,
		)
		if err != nil {
			return fmt.Errorf("failed to scan order: %v", err)
		}

		// Получаем items отдельно
		itemsQuery := `SELECT chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status 
                      FROM items WHERE order_uid = $1`
		itemRows, err := db.Query(itemsQuery, "b563feb7b2b84b6test")
		if err != nil {
			return fmt.Errorf("failed to query items: %v", err)
		}
		defer itemRows.Close()

		for itemRows.Next() {
			var item Item
			err := itemRows.Scan(
				&item.ChrtID, &item.TrackNumber, &item.Price, &item.Rid, &item.Name,
				&item.Sale, &item.Size, &item.TotalPrice, &item.NmID, &item.Brand, &item.Status,
			)
			if err != nil {
				return fmt.Errorf("failed to scan item: %v", err)
			}
			order.Items = append(order.Items, item)
		}

		cache.Set(&order)
		log.Printf("✅ Order %s restored to cache from database", order.OrderUID)
	}

	return nil
}

// кон
func ConnectDB() (*Database, error) {

	connStr := "user=order_user password=secure_password_123 dbname=order_service host=localhost port=5432 sslmode=disable"

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %v", err)
	}

	// Проверяем подключение
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping database: %v", err)
	}

	log.Println("✅ Successfully connected to PostgreSQL")
	return &Database{db}, nil
}

func (db *Database) SaveOrder(order *Order) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	// Сохраняем основной заказ
	_, err = tx.Exec(`
		INSERT INTO orders (order_uid, track_number, entry, locale, internal_signature, 
						  customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (order_uid) DO NOTHING`,
		order.OrderUID, order.TrackNumber, order.Entry, order.Locale, order.InternalSignature,
		order.CustomerID, order.DeliveryService, order.Shardkey, order.SmID, order.DateCreated, order.OofShard)
	if err != nil {
		return fmt.Errorf("failed to insert order: %v", err)
	}

	// Сохраняем доставку
	_, err = tx.Exec(`
		INSERT INTO deliveries (order_uid, name, phone, zip, city, address, region, email)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		order.OrderUID, order.Delivery.Name, order.Delivery.Phone, order.Delivery.Zip,
		order.Delivery.City, order.Delivery.Address, order.Delivery.Region, order.Delivery.Email)
	if err != nil {
		return fmt.Errorf("failed to insert delivery: %v", err)
	}

	// Сохраняем платеж
	_, err = tx.Exec(`
		INSERT INTO payments (order_uid, transaction, request_id, currency, provider, 
							 amount, payment_dt, bank, delivery_cost, goods_total, custom_fee)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		order.OrderUID, order.Payment.Transaction, order.Payment.RequestID, order.Payment.Currency,
		order.Payment.Provider, order.Payment.Amount, order.Payment.PaymentDt, order.Payment.Bank,
		order.Payment.DeliveryCost, order.Payment.GoodsTotal, order.Payment.CustomFee)
	if err != nil {
		return fmt.Errorf("failed to insert payment: %v", err)
	}

	// Сохраняем товары
	for _, item := range order.Items {
		_, err = tx.Exec(`
			INSERT INTO items (order_uid, chrt_id, track_number, price, rid, name, 
							  sale, size, total_price, nm_id, brand, status)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
			order.OrderUID, item.ChrtID, item.TrackNumber, item.Price, item.Rid, item.Name,
			item.Sale, item.Size, item.TotalPrice, item.NmID, item.Brand, item.Status)
		if err != nil {
			return fmt.Errorf("failed to insert item: %v", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %v", err)
	}

	log.Printf("✅ Order %s saved to database", order.OrderUID)
	return nil
}

type KafkaConsumer struct {
	reader *kafka.Reader
	db     *Database
	cache  *Cache
}

func NewKafkaConsumer(db *Database, cache *Cache) *KafkaConsumer {
	return &KafkaConsumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  []string{"localhost:9094"}, // Используем порт 9094
			Topic:    "orders",
			GroupID:  "order-service-group",
			MinBytes: 10e3,
			MaxBytes: 10e6,
			MaxWait:  1 * time.Second,
		}),
		db:    db,
		cache: cache,
	}
}

func (kc *KafkaConsumer) Start() {
	log.Println("📡 Starting Kafka consumer...")

	for {
		msg, err := kc.reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("❌ Kafka read error: %v", err)
			continue
		}

		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("❌ Failed to unmarshal order: %v", err)
			continue
		}

		// Сохраняем в базу данных
		if err := kc.db.SaveOrder(&order); err != nil {
			log.Printf("❌ Failed to save order to DB: %v", err)
			continue
		}

		// Сохраняем в кэш
		kc.cache.Set(&order)

		log.Printf("✅ Processed order: %s", order.OrderUID)
	}
}

// HTTP Handler
type Handler struct {
	cache *Cache
}

func NewHandler(cache *Cache) *Handler {
	return &Handler{cache: cache}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/order":
		h.getOrder(w, r)
	case "/":
		http.ServeFile(w, r, "web/index.html")
	default:
		http.NotFound(w, r)
	}
}

func (h *Handler) getOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	orderUID := r.URL.Query().Get("id")
	if orderUID == "" {
		http.Error(w, "Order UID required", http.StatusBadRequest)
		return
	}

	order, exists := h.cache.Get(orderUID)
	if !exists {
		http.Error(w, "Order not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}

// Главная функция
func main() {
	log.Println("🚀 Starting Order Service...")

	// Подключение к базе данных
	db, err := ConnectDB()
	if err != nil {

		log.Fatalf("❌ Failed to connect to database: %v", err)
	}
	defer db.Close()

	// Инициализация кэша
	orderCache := NewCache()
	// ВОССТАНОВЛЕНИЕ КЭША ИЗ БАЗЫ ДАННЫХ
	if err := db.RestoreCache(orderCache); err != nil {
		log.Printf("⚠️ Failed to restore cache from DB: %v", err)
	}
	// Запуск Kafka consumer (в отдельной goroutine)
	kafkaConsumer := NewKafkaConsumer(db, orderCache)
	go kafkaConsumer.Start()

	// Настройка HTTP handler
	httpHandler := NewHandler(orderCache)

	// Настройка HTTP сервера
	server := &http.Server{
		Addr:         ":8081",
		Handler:      httpHandler,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Запуск HTTP сервера в отдельной goroutine
	go func() {
		log.Println("🌐 HTTP server starting on http://localhost:8081")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("❌ HTTP server error: %v", err)
		}
	}()

	// Ожидание сигналов для graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM, os.Interrupt)
	<-quit

	log.Println("🛑 Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("❌ Server shutdown failed: %v", err)
	}

	log.Println("✅ Server exited gracefully")
}
