package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/AfzalRaja001/kafka-go/internal/broker"
	"github.com/AfzalRaja001/kafka-go/internal/group"
	"github.com/AfzalRaja001/kafka-go/internal/offsets"
	"github.com/AfzalRaja001/kafka-go/internal/protocol"
	"github.com/AfzalRaja001/kafka-go/internal/storage"
)

const (
	listenAddr = ":9092"

	dataDir = "data"

	// topicsFile lists the topics that exist, inside dataDir. The partition
	// directories next to it hold the records but cannot say which of them
	// are topics, so without this file a restart would leave Metadata empty.
	topicsFile = "topics.json"

	// segmentMaxBytes and indexEvery are deliberately small for now, while
	// this is being tested at hand-run scale - real Kafka defaults to
	// ~1GB segments. Worth revisiting once there's an actual reason to
	// (a benchmark, a real workload) rather than guessing at a number now.
	segmentMaxBytes = 16 * 1024 * 1024
	indexEvery      = 100

	// reapInterval is how often the broker checks every consumer group for
	// members that have gone silent past their session timeout. It doesn't
	// need to be fine-grained - a member's actual eviction can lag its true
	// expiry by up to this long, which is fine given session timeouts
	// themselves are measured in seconds.
	reapInterval = 1 * time.Second

	// initialRebalanceDelay matches real Kafka's own default for
	// group.initial.rebalance.delay.ms: how long a fresh group's join
	// window stays open for other members before finalizing with whoever
	// showed up. Deliberately not derived from any client's session
	// timeout - see the comment on group.NewCoordinator.
	initialRebalanceDelay = 3 * time.Second

	// offsetsCompactInterval is much slower than reapInterval on purpose:
	// this is disk-space housekeeping on a low-traffic internal topic, not
	// correctness-critical the way reaping stale group members is.
	offsetsCompactInterval = 5 * time.Minute

	// retentionCheckInterval matches real Kafka's own default
	// log.retention.check.interval.ms - this is disk-space housekeeping,
	// not latency-sensitive, so it doesn't need to be any more frequent.
	retentionCheckInterval = 5 * time.Minute

	// retentionMaxAge matches real Kafka's own default retention.ms (7
	// days). The size limit is not a constant: it comes from
	// KAFKA_RETENTION_MAX_BYTES (see limitsFromEnv), 0 meaning unlimited,
	// matching real Kafka's retention.bytes=-1 convention.
	retentionMaxAge = 7 * 24 * time.Hour

	// flushEveryMessages and flushInterval are the fsync policy's two
	// independent triggers - whichever fires first flushes a partition's
	// active segment. Real Kafka's own defaults for these are effectively
	// disabled (it relies on replication, not fsync, for durability); this
	// project has no replication yet, so an unflushed page-cache write is
	// the only copy of that data if the machine crashes, not just the
	// process. 1000 messages / 5 seconds bounds worst-case data loss to
	// roughly that much without fsync-ing on every single append, which
	// would tank throughput.
	flushEveryMessages = 1000
	flushInterval      = 5 * time.Second
)

func main() {
	diskLog := storage.NewDiskLog(dataDir, segmentMaxBytes, indexEvery, flushEveryMessages)
	defer diskLog.Close()

	self, err := brokerConfigFromEnv(os.Getenv)
	if err != nil {
		log.Fatalf("broker config: %v", err)
	}
	brokers := []protocol.Broker{self}

	lim, err := limitsFromEnv(os.Getenv)
	if err != nil {
		log.Fatalf("broker limits: %v", err)
	}

	// CreateTopics (api_key 19) provisions topics for real, in both the
	// registry and storage, and every change is saved to the topics file. A
	// broker that has never created a topic has no file and starts with
	// none, matching real Kafka; one that has restarts with its topics. The
	// registry takes the configured node ID so that every partition's
	// leader matches the node Metadata advertises.
	registry, err := protocol.OpenTopicRegistry(filepath.Join(dataDir, topicsFile), self.NodeID)
	if err != nil {
		log.Fatalf("topic registry: %v", err)
	}
	if err := ensureStorage(registry, diskLog); err != nil {
		log.Fatalf("topic storage: %v", err)
	}
	registry.SetMaxPartitions(lim.MaxPartitions)
	if n := len(registry.All()); n > 0 {
		log.Printf("restored %d topic(s) from %s", n, filepath.Join(dataDir, topicsFile))
	}

	offsetStore, err := offsets.NewLogBackedStore(diskLog)
	if err != nil {
		log.Fatalf("offset store: %v", err)
	}
	coord := group.NewCoordinator(initialRebalanceDelay)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	go runReaper(ctx, coord)
	go runOffsetsCompactor(ctx, offsetsCompactInterval, offsetStore)
	go runRetention(ctx, retentionCheckInterval, registry, diskLog, retentionMaxAge, lim.RetentionMaxBytes)
	go runFlush(ctx, flushInterval, registry, diskLog)

	log.Printf("kafka-go broker listening on %s, advertising %s:%d", listenAddr, self.Host, self.Port)
	log.Printf("limits: max partitions %s, retention max bytes per partition %s", describeLimit(int64(lim.MaxPartitions)), describeLimit(lim.RetentionMaxBytes))
	if err := broker.Serve(ctx, listenAddr, registry, brokers, diskLog, offsetStore, coord); err != nil {
		log.Fatalf("broker: %v", err)
	}
	log.Println("kafka-go broker stopped")
}

// runReaper periodically evicts consumer group members that have gone
// silent past their session timeout, until ctx is canceled.
func runReaper(ctx context.Context, coord *group.Coordinator) {
	ticker := time.NewTicker(reapInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			coord.ReapExpiredMembers(now)
		}
	}
}

// runOffsetsCompactor periodically reclaims __consumer_offsets' disk space
// by rewriting it down to one record per key, until ctx is canceled. A
// failed compaction is logged, not fatal - offsetStore.latest already holds
// the correct in-memory answer regardless, so a compaction that fails
// leaves the broker no less correct, just no smaller on disk until the next
// tick tries again.
func runOffsetsCompactor(ctx context.Context, interval time.Duration, offsetStore *offsets.LogBackedStore) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := offsetStore.Compact(); err != nil {
				log.Printf("offsets compactor: %v", err)
			}
		}
	}
}
