# mq-redis-starter

`mq-redis-starter` 用于把 `mqredis` 客户端按配置方式初始化并注册到内存实例池，方便统一获取与订阅。

## 安装

```bash
go get github.com/kordar/mq-redis-starter
```

## 快速使用

```go
package main

import (
	"context"

	"github.com/kordar/mqredis"
	mqredisstarter "github.com/kordar/mq-redis-starter"
)

func main() {
	module := mqredisstarter.NewMQRedisModule("mq_redis_starter", nil)

	// 单实例配置
	module.Load(map[string]any{
		"id":         "default",
		"addr":       "127.0.0.1:6379",
		"group":      "order-group",
		"consumer":   "consumer-1",
		"concurrency": 8,
	})

	client := mqredisstarter.GetClient("default")
	_ = client.Subscribe(context.Background(), "order.created", func(ctx context.Context, msg *mqredis.Message) error {
		return nil
	})
}
```

## 配置结构

`Load(value any)` 支持两种形态：

1. 单实例：包含 `id` 字段。
2. 多实例：外层 key 作为实例 ID，value 为该实例配置。

单实例示例：

```yaml
mq_redis_starter:
  id: default
  addr: 127.0.0.1:6379
  group: order-group
  consumer: consumer-1
```

多实例示例：

```yaml
mq_redis_starter:
  order:
    addr: 127.0.0.1:6379
    group: order-group
    consumer: consumer-1
  user:
    addrs: 10.0.0.1:6379,10.0.0.2:6379
    group: user-group
    consumer: consumer-1
```

## 配置参数（重点）

以下参数会被映射到 `mqredis.Options`：

| 参数 | 类型 | 说明 | 示例 |
| --- | --- | --- | --- |
| `id` | string | 实例 ID（单实例模式必填） | `default` |
| `addr` | string | 单机 Redis 地址 | `127.0.0.1:6379` |
| `addrs` | string | 多地址，逗号分隔 | `10.0.0.1:6379,10.0.0.2:6379` |
| `password` | string | Redis 密码 | `redis-pass` |
| `db` | int | Redis DB 索引 | `0` |
| `master_name` | string | Sentinel 主节点名 | `mymaster` |
| `group` | string | Consumer Group 名称 | `order-group` |
| `consumer` | string | Consumer 名称 | `consumer-1` |
| `concurrency` | int | 消费并发数 | `8` |
| `max_retry` | int | 最大重试次数 | `3` |
| `block` | duration/int | 拉取阻塞时长 | `3s` / `3` |
| `max_len` | int64 | Stream 最大长度 | `100000` |
| `claim_idle` | duration/int | Pending 超过多久可接管 | `10s` / `10` |
| `claim_batch` | int64 | 每次恢复 Pending 的数量 | `10` |
| `recover_interval` | duration/int | Pending 扫描间隔 | `5s` / `5` |
| `delay_check_interval` | duration/int | 延迟消息扫描间隔 | `1s` / `1` |
| `delay_batch` | int64 | 每次搬运延迟消息数量 | `100` |
| `idempotency_ttl` | duration/int | 幂等锁 TTL | `24h` / `86400` |

## 参数解析规则

时长类参数（`block`、`claim_idle`、`recover_interval`、`delay_check_interval`、`idempotency_ttl`）支持两种写法：

1. Go Duration 字符串，例如 `500ms`、`3s`、`1m`、`24h`。
2. 纯数字字符串或数字，按秒解释，例如 `5` 表示 `5s`。

`addrs` 会按逗号拆分并自动去除空白。

## 生命周期与扩展点

- `load` 回调：每个实例初始化成功后触发，可用于自定义注册逻辑。
- `afterLoad` 回调：模块全部加载后触发，可用于统一订阅启动。

```go
module := mqredisstarter.NewMQRedisModule(
	"mq_redis_starter",
	func(moduleName, itemID string, cfg map[string]string, client *mqredis.Client) {
		// 每个实例加载成功后的处理
	},
	func() {
		// 所有实例加载完成后的处理
	},
)
```

## 实例管理 API

- `Provide(id string, client *mqredis.Client) error`
- `GetClient(id string) *mqredis.Client`
- `HasClient(id string) bool`
- `CloseClient(id string) error`

## 统一订阅辅助

实现 `MQRedisSubscriber` 后可通过 `Subscribe` 批量注册：

```go
type MQRedisSubscriber interface {
	Topic() []string
	Subscribe(ctx context.Context, msg *mqredis.Message) error
}
```

```go
mqredisstarter.Subscribe(client, []mqredisstarter.MQRedisSubscriber{
	orderSubscriber{},
	userSubscriber{},
})
```

## 注意事项

- `group` 与 `consumer` 建议显式配置，避免消费组冲突。
- `Subscribe` 内部是异步启动，错误会写日志，需要结合日志观测。
- 如果同一批订阅中出现重复 topic，当前实现会保留第一个 handler。
