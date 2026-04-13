// Package mqredisstarter provides starter integration for mqredis clients.
package mqredisstarter

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	mqredis "github.com/kordar/mq-redis"
	"github.com/spf13/cast"
)

type MQRedisModule struct {
	name      string
	load      func(moduleName string, itemId string, item map[string]string, client *mqredis.Client)
	afterLoad func()
}

func NewMQRedisModule(name string, load func(moduleName string, itemId string, item map[string]string, client *mqredis.Client), afterLoad ...any) *MQRedisModule {
	if name == "" {
		name = "mq_redis_starter"
	}
	module := &MQRedisModule{name: name, load: load}
	if len(afterLoad) > 0 {
		module.afterLoad = afterLoad[0].(func())
	}
	return module
}

func (m *MQRedisModule) AfterLoad() {
	if m.afterLoad != nil {
		m.afterLoad()
	}
}

func (m MQRedisModule) Name() string {
	if m.name == "" {
		return "mq_redis_starter"
	}
	return m.name
}

func (m MQRedisModule) loadOne(id string, cfg map[string]string) error {
	if id == "" {
		return fmt.Errorf("[%s] attribute id cannot be empty", m.Name())
	}

	opt, err := parseOptions(cfg)
	if err != nil {
		return fmt.Errorf("[%s] parse config for %s failed: %w", m.Name(), id, err)
	}

	client := mqredis.NewClient(opt)
	if err := client.Ping(context.Background()); err != nil {
		_ = client.Shutdown(context.Background())
		return fmt.Errorf("[%s] ping mq client failed for %s: %w", m.Name(), id, err)
	}

	if err := Provide(id, client); err != nil {
		_ = client.Shutdown(context.Background())
		return fmt.Errorf("[%s] register mq client failed for %s: %w", m.Name(), id, err)
	}

	if m.load != nil {
		m.load(m.Name(), id, cfg, client)
		slog.Debug("triggering custom loader completion", "module", m.Name(), "id", id)
	}

	slog.Info("loading module successfully", "module", m.Name(), "id", id)
	return nil
}

func (m MQRedisModule) Load(value any) {
	if value == nil {
		return
	}

	items := cast.ToStringMap(value)
	if items["id"] != nil {
		id := cast.ToString(items["id"])
		if err := m.loadOne(id, cast.ToStringMapString(items)); err != nil {
			slog.Error("load mq module failed", "module", m.Name(), "id", id, "err", err)
			os.Exit(1)
		}
		return
	}

	for key, item := range items {
		if err := m.loadOne(key, cast.ToStringMapString(item)); err != nil {
			slog.Error("load mq module failed", "module", m.Name(), "id", key, "err", err)
			os.Exit(1)
		}
	}
}

func (m MQRedisModule) Close() {
	clientMu.Lock()
	items := make(map[string]*mqredis.Client, len(clients))
	for id, client := range clients {
		items[id] = client
		delete(clients, id)
	}
	clientMu.Unlock()

	for id, client := range items {
		if client == nil {
			continue
		}
		if err := client.Shutdown(context.Background()); err != nil {
			slog.Error("close mq client failed", "module", m.Name(), "id", id, "err", err)
		}
	}
}
