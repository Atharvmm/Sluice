//go:build integration

package integration

import (
	"bytes"
	"context"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"sluice/internal/event"
	"sluice/internal/source"
)

// SL-F3, SL-F4, SL-N1: exercise the production publisher against Apache Kafka
// in KRaft mode. All faults target only the container created by this test.
func TestKafkaKRaft(t *testing.T) {
	if os.Getenv("SLUICE_KRAFT") != "1" {
		t.Skip("set SLUICE_KRAFT=1 for the isolated Apache Kafka test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	// Keep the advertised port stable across a hard restart. Docker owns the
	// loopback binding after startup and refuses creation if the port was taken.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(err)
	address := listener.Addr().String()
	_, port, err := net.SplitHostPort(address)
	check(err)
	check(listener.Close())
	broker, err := tc.Run(ctx, "apache/kafka:3.9.1",
		tc.WithEnv(map[string]string{
			"KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "INTERNAL:PLAINTEXT,CLIENT:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_LISTENERS":                      "INTERNAL://:29092,CLIENT://:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS":           "INTERNAL://localhost:29092,CLIENT://" + address,
			"KAFKA_INTER_BROKER_LISTENER_NAME":     "INTERNAL", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
			"KAFKA_LOG_DIRS": "/tmp/sluice-kraft", "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
			"KAFKA_LOG_CLEANER_DEDUPE_BUFFER_SIZE": "16777216",
			"KAFKA_HEAP_OPTS":                      "-Xms96m -Xmx256m", "KAFKA_JVM_PERFORMANCE_OPTS": "-XX:ActiveProcessorCount=2 -XX:+UseSerialGC",
		}),
		tc.WithExposedPorts("9092/tcp"),
		tc.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Memory = 512 << 20
			h.NanoCPUs = 1e9
			h.PortBindings = network.PortMap{network.MustParsePort("9092/tcp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: port}}}
		}),
		tc.WithWaitStrategy(wait.ForLog("Kafka Server started").WithStartupTimeout(60*time.Second)))
	tc.CleanupContainer(t, broker)
	check(err)
	docker, err := tc.NewDockerClientWithOpts(ctx)
	check(err)
	defer docker.Close()
	id := broker.GetContainerID()
	const topic = "public.kraft"
	k, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(15*time.Second))
	check(err)
	defer k.Close()
	check(source.CreateTopics(ctx, k, topic))
	codec := event.JSON{}
	publish := source.Publisher(k, codec)
	rows := make([]event.Event, 3)
	for i, value := range []string{"before", "paused", "restarted"} {
		rows[i] = event.Event{
			Table: topic, Op: "u", SchemaVersion: 1, LSN: []string{"0/1", "0/2", "0/3"}[i],
			TS: time.Unix(1700000000+int64(i), 0).UTC(), TxID: uint32(i + 1),
			Key: map[string]any{"id": "1"}, After: map[string]any{"id": "1", "value": value},
		}
	}
	rows[0].Op = "c"
	check(publish(ctx, rows[:1]))
	_, err = docker.ContainerPause(ctx, id, client.ContainerPauseOptions{})
	check(err)
	done := make(chan error, 1)
	go func() { done <- publish(ctx, rows[1:2]) }()
	select {
	case err := <-done:
		_, _ = docker.ContainerUnpause(ctx, id, client.ContainerUnpauseOptions{})
		t.Fatalf("publisher returned while Kafka was paused: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	_, err = docker.ContainerUnpause(ctx, id, client.ContainerUnpauseOptions{})
	check(err)
	check(<-done)
	start := time.Now()
	_, err = docker.ContainerKill(ctx, id, client.ContainerKillOptions{Signal: "SIGKILL"})
	check(err)
	_, err = docker.ContainerStart(ctx, id, client.ContainerStartOptions{})
	check(err)
	check(publish(ctx, rows[2:]))
	t.Logf("same producer acknowledged after SIGKILL and restart in %s", time.Since(start))
	offsets, err := kadm.NewClient(k).ListEndOffsets(ctx, topic)
	check(err)
	end, ok := offsets.Lookup(topic, 0)
	if !ok || end.Err != nil || end.Offset != int64(len(rows)) {
		t.Fatalf("unexpected high watermark %+v", end)
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NoResetOffset().At(0)}}))
	check(err)
	defer reader.Close()
	for i := 0; i < len(rows); {
		fetch := reader.PollRecords(ctx, len(rows)-i)
		check(fetch.Err())
		for _, r := range fetch.Records() {
			key, value, err := codec.Encode(rows[i])
			check(err)
			if r.Partition != 0 || r.Offset != int64(i) || !bytes.Equal(r.Key, key) || !bytes.Equal(r.Value, value) {
				t.Fatalf("incorrect record at offset %d", i)
			}
			i++
		}
	}
}
