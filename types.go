package mqredisstarter

import (
	"context"

	mqredis "github.com/kordar/mq-redis"
)

type MQRedisSubscriber interface {
	Topic() []string
	Subscribe(ctx context.Context, msg *mqredis.Message) error
}
