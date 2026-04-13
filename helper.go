package mqredisstarter

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	mqredis "github.com/kordar/mq-redis"
	"github.com/spf13/cast"
)

var (
	clientMu sync.RWMutex
	clients  = make(map[string]*mqredis.Client)
)

func Provide(id string, client *mqredis.Client) error {
	if id == "" {
		return fmt.Errorf("mq module id cannot be empty")
	}
	if client == nil {
		return fmt.Errorf("mq client cannot be nil")
	}

	clientMu.Lock()
	defer clientMu.Unlock()

	if _, ok := clients[id]; ok {
		return fmt.Errorf("mq client already exists: %s", id)
	}
	clients[id] = client
	return nil
}

func GetClient(id string) *mqredis.Client {
	clientMu.RLock()
	defer clientMu.RUnlock()
	return clients[id]
}

func HasClient(id string) bool {
	clientMu.RLock()
	defer clientMu.RUnlock()
	_, ok := clients[id]
	return ok
}

func CloseClient(id string) error {
	clientMu.Lock()
	client := clients[id]
	delete(clients, id)
	clientMu.Unlock()

	if client == nil {
		return nil
	}
	return client.Shutdown(context.Background())
}

func parseOptions(cfg map[string]string) (mqredis.Options, error) {
	block, err := parseDuration(cfg["block"])
	if err != nil {
		return mqredis.Options{}, fmt.Errorf("invalid block: %w", err)
	}
	claimIdle, err := parseDuration(cfg["claim_idle"])
	if err != nil {
		return mqredis.Options{}, fmt.Errorf("invalid claim_idle: %w", err)
	}
	recoverInterval, err := parseDuration(cfg["recover_interval"])
	if err != nil {
		return mqredis.Options{}, fmt.Errorf("invalid recover_interval: %w", err)
	}
	delayCheckInterval, err := parseDuration(cfg["delay_check_interval"])
	if err != nil {
		return mqredis.Options{}, fmt.Errorf("invalid delay_check_interval: %w", err)
	}
	idempotencyTTL, err := parseDuration(cfg["idempotency_ttl"])
	if err != nil {
		return mqredis.Options{}, fmt.Errorf("invalid idempotency_ttl: %w", err)
	}

	return mqredis.Options{
		Addr:               strings.TrimSpace(cfg["addr"]),
		Addrs:              splitCSV(cfg["addrs"]),
		Password:           cfg["password"],
		DB:                 cast.ToInt(cfg["db"]),
		MasterName:         cfg["master_name"],
		Group:              cfg["group"],
		Consumer:           cfg["consumer"],
		Concurrency:        cast.ToInt(cfg["concurrency"]),
		MaxRetry:           cast.ToInt(cfg["max_retry"]),
		Block:              block,
		MaxLen:             cast.ToInt64(cfg["max_len"]),
		ClaimIdle:          claimIdle,
		ClaimBatch:         cast.ToInt64(cfg["claim_batch"]),
		RecoverInterval:    recoverInterval,
		DelayCheckInterval: delayCheckInterval,
		DelayBatch:         cast.ToInt64(cfg["delay_batch"]),
		IdempotencyTTL:     idempotencyTTL,
	}, nil
}

func parseDuration(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}

	if d, err := time.ParseDuration(raw); err == nil {
		return d, nil
	}

	sec, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("unsupported duration value %q", raw)
	}
	if sec <= 0 {
		return 0, nil
	}
	return time.Duration(sec) * time.Second, nil
}

func splitCSV(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}

	items := strings.Split(raw, ",")
	result := make([]string, 0, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		result = append(result, item)
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func Subscribe(mq *mqredis.Client, subs []MQRedisSubscriber) {
	if mq == nil {
		slog.Warn("skip subscribe because mq client is nil")
		return
	}

	if len(subs) == 0 {
		return
	}

	handlers := make(map[string]mqredis.Handler)
	for _, s := range subs {
		if s == nil {
			continue
		}

		for _, t := range s.Topic() {
			topic := strings.TrimSpace(t)
			if topic == "" {
				continue
			}

			if _, exists := handlers[topic]; exists {
				slog.Warn("duplicated subscribe topic found, keep first handler", "topic", topic)
				continue
			}

			handlers[topic] = s.Subscribe
		}
	}

	if len(handlers) == 0 {
		slog.Warn("skip subscribe because no valid topic handlers found")
		return
	}

	go func() {
		if err := mq.SubscribeMany(context.Background(), handlers); err != nil {
			slog.Error("subscribe many failed", "err", err)
		}
	}()
}
