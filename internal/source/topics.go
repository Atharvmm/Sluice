package source

import (
	"context"
	"fmt"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"time"
)

// CreateTopics provisions the local single-node demo even when automatic topic
// creation is disabled. Existing partition counts are never modified.
func CreateTopics(ctx context.Context, k *kgo.Client, tables ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := kmsg.NewPtrCreateTopicsRequest()
	for _, table := range tables {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic = table
		topic.NumPartitions = 1
		topic.ReplicationFactor = 1
		req.Topics = append(req.Topics, topic)
	}
	resp, err := req.RequestWith(ctx, k)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, t := range resp.Topics {
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil && err != kerr.TopicAlreadyExists {
			return fmt.Errorf("create %s: %w", t.Topic, err)
		}
	}
	return nil
}
