package handler

import (
	"encoding/json"
	"net/http"
	"order-service/internal/cache"
)

type Handler struct {
	cache *cache.Cache
}

func NewHandler(cache *cache.Cache) *Handler {
	return &Handler{cache: cache}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/order/":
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
