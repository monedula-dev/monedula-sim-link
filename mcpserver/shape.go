package mcpserver

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/monedula-dev/monedula-sim-link/mapping"
)

// This file maps a declarative cluster shape onto the free-play `cluster` +
// `size` URL parameters (docs/playground-url-api.md §9–§14). It targets the
// generator-safe subset of §13 — base (brokers x partitions x rf), the
// extraTopics tail segment, rackAware, and the primary-topic config — and
// VALIDATES against the §12 clamps instead of emitting a slug the playground
// would silently correct, so a generated link always loads exactly the shape
// that was asked for.

// ClusterShape declares the free-play starting cluster.
type ClusterShape struct {
	Brokers        int          `json:"brokers,omitempty" jsonschema:"total broker count for a single-zone topology (single-dc). For multi-zone topologies use brokersPerZone instead"`
	BrokersPerZone []int        `json:"brokersPerZone,omitempty" jsonschema:"broker count per zone in topology order (active-passive: [primary, dr]; active-active: [west, east]; stretched-3: [dc-a, dc-b, dc-c])"`
	Topics         []TopicShape `json:"topics,omitempty" jsonschema:"topics to create. A topic named 'orders' shapes the primary topic; every other topic becomes an extra topic (at most 6). Omit to keep the default single 'orders' topic"`
	RackAware      bool         `json:"rackAware,omitempty" jsonschema:"true turns on rack-aware placement (single-dc)"`
	// DisklessTiming is KIP-1163 draft (v2.0+): the session-wide
	// diskless timing override, feeding size tail index 17 alongside the
	// primary diskless flag. Mirrors FreePlaySize.disklessTiming in
	// freePlayTopologies.ts. Requires at least one topic with DisklessEnable
	// (validateDisklessTiming); rejected otherwise, mirroring the TS store's
	// "kept only when some topic is diskless" rule.
	DisklessTiming *DisklessTimingShape `json:"disklessTiming,omitempty" jsonschema:"optional diskless timing override (v2.0+); requires a diskless topic (disklessEnable, or a diskless preset: diskless-3az, inkless-3az, kafscale-3b, automq-3az, warpstream-3az, redpanda-3az, nisshi-3b, or ursa-3az while a topic there is diskless). kafscale-3b and nisshi-3b take uploadMs only (neither has a commit interval; on nisshi-3b uploadMs is the S3 engine's batch PUT); on automq-3az commitIntervalMs is the WAL batch interval, on warpstream-3az the Agent's batchTimeout, on redpanda-3az the L0 upload interval, on ursa-3az the write buffer close"`
	// SchemaRegistry turns the session's schema registry on (size tail index
	// 14). Mirrors FreePlaySize.schemaRegistry / srInstancesPerDc /
	// srFollowerOnlyDcs in freePlayTopologies.ts.
	SchemaRegistry *SchemaRegistryShape `json:"schemaRegistry,omitempty" jsonschema:"optional Schema Registry for the session: a <topic>-value subject per topic, seeded at v1 with backward compatibility. Present ({}) = the registry with no SR instances; instancesPerDc (v2.2 preview) adds SR instances the SR actions (kill_sr, restart_sr, set_sr_eligibility, sr_failover) act on. The streamhouse preset always has the registry: omitted there means the preset's (no instances)"`
	// ConnectSink is the Streamhouse preset's Iceberg sink (size tail index
	// 18; v3.0). Mirrors FreePlaySize.streamhouse /
	// StreamhouseSinkSize in freePlayTopologies.ts.
	ConnectSink *ConnectSinkShape `json:"connectSink,omitempty" jsonschema:"streamhouse only (v3.0): the Kafka Connect Iceberg sink orders-sink. Omitted fields keep the preset's value: 2 workers, tasksMax 2, commit interval 2000 ms, commit timeout 6000 ms, schema evolution on"`
	// FlinkJob runs the playground's Apache Flink job on the Streamhouse
	// preset (size tail index 19; v3.1), at its defaults: the block
	// DEFAULT_FLINK_FREE_PLAY encodes to, `ke.2.2.1` (encodeFlinkBlock in
	// src/sim/flink/freePlay.ts). Off by default here, although a fresh
	// streamhouse free play in the playground (no `size`) runs the job from
	// v3.1: the tool always writes the streamhouse size, so its links keep the
	// cluster the shape describes (see shapeToParams).
	FlinkJob bool `json:"flinkJob,omitempty" jsonschema:"streamhouse only (v3.1): true adds the Apache Flink job orders-totals at the playground's defaults (exactly-once, parallelism 2, 2 TaskManagers with 1 slot, checkpoints every 3 s): it reads orders and writes the topic orders-totals, read by the groups totals-reader (read_committed) and totals-raw (read_uncommitted). Omitted or false = no job, the v3.0 Streamhouse cluster. The playground's own fresh streamhouse (no size in the URL) runs the job from v3.1, so the tool always writes the size on streamhouse"`
	// Nisshi is the Nisshi preset's storage engine and maintenance interval
	// (size tail index 17: `s` and `m<ms>`; v2.3). Mirrors
	// FreePlaySize.nisshiEngine / nisshiMaintenanceMs in freePlayTopologies.ts.
	Nisshi *NisshiShape `json:"nisshi,omitempty" jsonschema:"nisshi-3b only (v2.3): the storage engine and, on PostgreSQL, the maintenance interval. Omitted = PostgreSQL with the preset's 10 s maintenance sweep"`
}

// NisshiShape is the Nisshi preset's storage engine. Both fields are optional
// and validated against the playground's clamp instead of being clamped.
type NisshiShape struct {
	Engine        string `json:"engine,omitempty" jsonschema:"the storage engine every broker shares: postgres (default; Nisshi's production engine, one transaction per write holding the partition's watermark row lock; stop_coordinator_db / start_coordinator_db stop and start it) or s3 (experimental in Nisshi's docs: a conditional write of the partition's watermark.json, then the batch as its own object; stop_object_storage, slow_object_storage and start_object_storage act on it)"`
	MaintenanceMs *int   `json:"maintenanceMs,omitempty" jsonschema:"postgres only: the maintenance sweep interval in ms (retention and compaction), 2000-600000. Unset = the preset's 10000 (Nisshi's own default is 600000). Refused with engine s3, which runs no maintenance sweep"`
}

// ConnectSinkShape is the Streamhouse sink's editable knobs, by the real
// connector keys. Each field is optional (unset = the preset's value) and is
// validated against the playground's clamp instead of being clamped, so a
// link never loads a different sink from the one asked for.
type ConnectSinkShape struct {
	Workers          *int  `json:"workers,omitempty" jsonschema:"Kafka Connect workers, 1-4 (preset 2), named connect-1..connect-<n>"`
	TasksMax         *int  `json:"tasksMax,omitempty" jsonschema:"the connector's tasks.max, from 1 to the partitions of the source topic orders (preset 2)"`
	CommitIntervalMs *int  `json:"commitIntervalMs,omitempty" jsonschema:"iceberg.control.commit.interval-ms, 1000-30000 in steps of 500 (preset 2000)"`
	CommitTimeoutMs  *int  `json:"commitTimeoutMs,omitempty" jsonschema:"iceberg.control.commit.timeout-ms, 2000-60000 in steps of 500 (preset 6000); may be below the interval"`
	EvolveSchema     *bool `json:"evolveSchema,omitempty" jsonschema:"iceberg.tables.evolve-schema-enabled (preset true)"`
}

// SchemaRegistryShape is the free-play schema registry. With no instances it
// is the abstract registry (subjects and compatibility only, size segment
// "1"); v2.2 preview: 1-3 SR instances in every DC (segment "2"-"4"),
// optionally with follower-only DCs ("r" + their indexes).
type SchemaRegistryShape struct {
	InstancesPerDc  int   `json:"instancesPerDc,omitempty" jsonschema:"v2.2 preview: SR instances in every DC, 1-3, named sr-<dc>-<n> in one deployment named sr; every producer and consumer group then serializes through SR with a warm schema cache. 0/omitted = the abstract registry with no instances"`
	FollowerOnlyDcs []int `json:"followerOnlyDcs,omitempty" jsonschema:"v2.2 preview: indexes (0-based, topology zone order: brokersPerZone order) of the DCs whose SR instances are follower-only (leader.eligibility=false). Needs instancesPerDc >= 1"`
}

// DisklessTimingShape is the editable diskless timing (ms), mirroring
// DisklessTiming in freePlayTopologies.ts. Both fields are optional and
// independently clamped to [100, 5000].
type DisklessTimingShape struct {
	CommitIntervalMs *int `json:"commitIntervalMs,omitempty" jsonschema:"diskless.append.commit.interval.ms override, in [100, 5000]"`
	UploadMs         *int `json:"uploadMs,omitempty" jsonschema:"object-storage WAL upload latency override, in [100, 5000]"`
}

// TopicShape is one topic's structure.
type TopicShape struct {
	Name              string `json:"name" jsonschema:"topic name: letters, digits, '.', '_', '-', at most 40 chars. Note: a name containing '.' cannot be referenced by produce/reassign actions (the action grammar reserves '.'), so prefer '_' or '-'"`
	Partitions        int    `json:"partitions" jsonschema:"partition count (>= 1)"`
	ReplicationFactor int    `json:"replicationFactor" jsonschema:"replication factor (>= 1, at most the broker count of the hosting zone set)"`
	MinInSyncReplicas *int   `json:"minInSyncReplicas,omitempty" jsonschema:"optional min.insync.replicas (1..replicationFactor). Unset means the simulator's default: 1 for an extra topic (Kafka's own default), max(1, replicationFactor-1) for the primary topic 'orders'"`
	CleanupPolicy     string `json:"cleanupPolicy,omitempty" jsonschema:"optional cleanup policy: delete, compact, or compact,delete. Unset means delete"`
	// DisklessEnable is KIP-1163 draft `diskless.enable` (v2.0+).
	// On the primary ("orders") topic it sets the free-play session's primary
	// diskless flag (size tail index 17); on any other topic it appends the
	// extraTopics chunk's 10th field. Rejected (validateTopicConfig) together
	// with a compacted cleanupPolicy or on a mirror topology
	// (active-passive/active-active), mirroring disklessAllowed in
	// freePlayTopologies.ts. A pointer because ursa-3az's primary is diskless
	// unless the shape says false: unset there is the preset's choice, not off.
	// Everywhere else unset and false are the same.
	DisklessEnable *bool `json:"disklessEnable,omitempty" jsonschema:"optional KIP-1163 draft diskless.enable (v2.0+); not compatible with a compacted cleanupPolicy or a mirror topology. On kafscale-3b and automq-3az every topic is diskless already; on inkless-3az the primary 'orders' stays classic. On ursa-3az it is ursa.storage.enable, chosen per topic: 'orders' is diskless unless this is false, any other topic is a disk topic unless this is true, and a diskless topic has replication factor 1. On warpstream-3az every topic is in object storage already; on redpanda-3az every topic is a cloud topic by the cluster, so disklessEnable true is refused there. On nisshi-3b every topic is kept by the storage engine already"`
}

// disklessSet reports whether a topic asks for diskless.enable=true.
func disklessSet(t TopicShape) bool { return t.DisklessEnable != nil && *t.DisklessEnable }

// topicDiskless is a topic's effective diskless choice on topo: every topic on
// KafScale, AutoMQ, WarpStream and Nisshi, the primary on ursa-3az unless the shape
// turns it off, and otherwise whatever the topic asks for. (On redpanda-3az
// every topic is a cloud topic by the cluster, with no topic flag: see
// clusterDiskless.)
func topicDiskless(topo topology, t TopicShape, isPrimary bool) bool {
	if allDiskless(topo) {
		return true
	}
	if isPrimary && topo.primaryDisklessDefault && t.DisklessEnable == nil {
		return true
	}
	return disklessSet(t)
}

// topology mirrors the §10 table.
type topology struct {
	slug              string
	zones             []string
	defaultBrokers    []int
	defaultPartitions int
	defaultRF         int
	brokerCap         int // total across zones (§12: 10 single-dc, 9 otherwise)
	// brokerMin is the smallest total the playground keeps (0 = one per zone):
	// warpstream-3az runs one to two Agents in each of its three zones, so it
	// raises fewer than 3 to 3.
	brokerMin    int
	partitionCap int // 0 = derived (stretched-3)
	mrc          bool
	// templateDiskless is true when the preset always materializes a fixed
	// diskless topic of its own (diskless-3az's `clicks`), independent of
	// anything the caller's shape.topics declare. Mirrors templateTopics(...)
	// .some((t) => t.disklessEnable) in freePlayTopologies.ts, which
	// freePlaySizeHasDiskless folds into its "any topic is diskless" check.
	templateDiskless bool
	// fixedTopics are the preset's own topics next to `orders` (TEMPLATES[type]
	// .extraTopics in freePlayTopologies.ts). clampExtraTopics renames a caller
	// topic that takes one of these names, so the shape refuses it instead.
	fixedTopics []string
	// impl is the diskless implementation the preset runs (v2.2,
	// TEMPLATES[type].disklessImpl): "" for the KIP-1163 draft and the classic
	// topologies, else "inkless", "kafscale", "automq", "warpstream",
	// "redpanda", "ursa" or "nisshi".
	impl string
	// agentZones are the fixed zones a WarpStream preset cycles its Agents over
	// (WARPSTREAM_ZONES, freePlayAgentZones). Past one Agent per zone the
	// playground always stores the per-Agent zone list in tail index 4
	// (clampRackFields), so the slug carries the cycle az-a, az-b, az-c, az-a, ...
	agentZones []string
	// primaryDisklessDefault is true when the preset's primary `orders` is
	// diskless through the size's primary diskless flag (DEFAULT_FREE_PLAY_SIZE
	// [type].primaryDiskless): ursa-3az. Its slugs then carry the flag `d` at
	// tail index 17, since a slug without it decodes as a disk `orders`.
	primaryDisklessDefault bool
	// sink is true for the Streamhouse preset (v3.0; freePlayHasSink):
	// the Iceberg Connect sink on `orders`, a Schema Registry from the
	// template, classic topics only, and the sink knobs in tail index 18.
	sink bool
	// reservedTopics are internal topic names an extra topic may not take
	// (reservedTopicNames: the sink's control topic). The playground renames
	// such a topic, so the shape refuses it.
	reservedTopics []string
}

// flinkSinkTopic is the Flink job's output topic (FLINK_SINK_TOPIC). With the
// job on, the playground replaces an extra topic of that name with the job's
// own (addFlinkJob), so the shape refuses one.
const flinkSinkTopic = "orders-totals"

// flinkDefaultBlock is size tail index 19 (v3.1) for the Flink job at its
// defaults: encodeFlinkBlock(DEFAULT_FLINK_FREE_PLAY).
const flinkDefaultBlock = "ke.2.2.1"

// topologyOrder lists the topologies in the playground's own order, for errors.
var topologyOrder = []string{"single-dc", "active-passive", "active-active", "stretched-2-5", "stretched-3", "diskless-3az", "inkless-3az", "kafscale-3b", "automq-3az", "warpstream-3az", "redpanda-3az", "ursa-3az", "nisshi-3b", "streamhouse"}

// ursaRF1Reason is URSA_RF1_REASON in the website's disklessImpl.ts: Ursa's
// own rule for diskless topics.
const ursaRF1Reason = "Ursa forces replication factor 1 on diskless topics; object storage holds the data"

// allDiskless mirrors primaryDisklessByConstruction in freePlayTopologies.ts:
// KafScale, AutoMQ, WarpStream and Nisshi have no classic topics, so every
// topic is diskless and RF 1 (rfMaxFor), whatever the shape says.
func allDiskless(t topology) bool {
	return t.impl == "kafscale" || t.impl == "automq" || t.impl == "warpstream" || t.impl == "nisshi"
}

// clusterDiskless mirrors disklessByClusterConfig in freePlayTopologies.ts:
// on Redpanda the cluster's implementation makes every topic a cloud topic
// (redpanda.storage.mode=cloud) with no diskless.enable on any topic, so the
// diskless timing applies with no diskless topic and a topic flag is refused.
func clusterDiskless(t topology) bool { return t.impl == "redpanda" }

// warpstreamNoReplicasReason is WARPSTREAM_NO_REPLICAS_REASON in the website's
// disklessImpl.ts.
const warpstreamNoReplicasReason = "WarpStream partitions have no replicas; object storage replicates the data and any Agent serves any partition."

// hasCommitInterval mirrors disklessHasCommitInterval: KafScale flushes per
// produce request and the simulator's Nisshi writes each produce request with
// no buffer interval, so the playground drops a commit interval on both.
func hasCommitInterval(t topology) bool { return t.impl != "kafscale" && t.impl != "nisshi" }

// nisshiNoReplicasReason is NISSHI_NO_REPLICAS_REASON in the website's
// disklessImpl.ts.
const nisshiNoReplicasReason = "Every Nisshi broker reports itself as the only replica (node 111) and serves every partition; the storage engine holds the data."

// The Nisshi maintenance interval's bounds (NISSHI_MAINTENANCE_MIN_MS /
// NISSHI_MAINTENANCE_MAX_MS in freePlayTopologies.ts).
const (
	nisshiMaintenanceMinMs = 2000
	nisshiMaintenanceMaxMs = 600000
)

var topologies = map[string]topology{
	"single-dc":      {slug: "single-dc", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 3, defaultRF: 3, brokerCap: 10, partitionCap: 24},
	"active-passive": {slug: "active-passive", zones: []string{"primary", "dr"}, defaultBrokers: []int{2, 2}, defaultPartitions: 1, defaultRF: 2, brokerCap: 9, partitionCap: 6},
	"active-active":  {slug: "active-active", zones: []string{"west", "east"}, defaultBrokers: []int{2, 2}, defaultPartitions: 1, defaultRF: 2, brokerCap: 9, partitionCap: 6},
	"stretched-2-5":  {slug: "stretched-2-5", zones: []string{"dc-a", "dc-b"}, brokerCap: 9, mrc: true},
	"stretched-3":    {slug: "stretched-3", zones: []string{"dc-a", "dc-b", "dc-c"}, defaultBrokers: []int{1, 1, 1}, defaultPartitions: 3, defaultRF: 3, brokerCap: 9},
	// KIP-1163/1164 draft (v2.0+): one cluster whose AZs are racks,
	// not zones (FREE_PLAY_ZONES['diskless-3az'] in freePlayTopologies.ts is the
	// same single 'single' zone as single-dc) - the three AZs are the preset's
	// fixed rack cycle (az-a/az-b/az-c) and rack-aware placement, both intrinsic
	// to the type and never URL-encoded, plus a fixed diskless `clicks` extra
	// topic alongside the classic `orders` primary. None of that is a `size`
	// concern for this tool: it materializes automatically once `cluster
	// =diskless-3az` is set, the same way single-dc's template producer/consumer
	// do. brokerCap/partitionCap follow the shared multi-DC caps
	// (MAX_FREE_PLAY_BROKERS=9, MAX_FREE_PLAY_PARTITIONS=6) - diskless-3az does
	// NOT get single-dc's higher caps (freePlayBrokerCap/maxFreePlayPartitions
	// both gate on the exact string "single-dc").
	"diskless-3az": {slug: "diskless-3az", zones: []string{"single"}, defaultBrokers: []int{6}, defaultPartitions: 3, defaultRF: 3, brokerCap: 9, partitionCap: 6, templateDiskless: true, fixedTopics: []string{"clicks"}},
	// v2.2 diskless implementations, each one cluster in the single 'single'
	// zone with the shared multi-DC caps, like diskless-3az. Their racks, the
	// Inkless PostgreSQL zone and the template clients are intrinsic to the
	// preset and never URL-encoded.
	//
	// inkless-3az: diskless-3az on Aiven Inkless. `orders` stays classic (the
	// primary diskless toggle is not offered), `clicks` is diskless at RF 1, and
	// PostgreSQL in az-a is the batch coordinator (actions DB:0/DB:1).
	"inkless-3az": {slug: "inkless-3az", zones: []string{"single"}, defaultBrokers: []int{6}, defaultPartitions: 3, defaultRF: 3, brokerCap: 9, partitionCap: 6, templateDiskless: true, fixedTopics: []string{"clicks"}, impl: "inkless"},
	// kafscale-3b: three brokers on KafScale 2.0, every topic diskless at RF 1
	// in S3 behind etcd partition leases (actions ET:0/ET:1), clients through a
	// proxy with a 60 s etcd cache TTL; no commit interval.
	"kafscale-3b": {slug: "kafscale-3b", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 3, defaultRF: 1, brokerCap: 9, partitionCap: 6, impl: "kafscale"},
	// automq-3az: three brokers on AutoMQ cycling racks az-a/b/c, every topic
	// S3-backed at RF 1 behind a per-broker WAL; six partitions by default.
	"automq-3az": {slug: "automq-3az", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 6, defaultRF: 1, brokerCap: 9, partitionCap: 6, impl: "automq"},
	// ursa-3az (v2.3): three brokers on StreamNative Ursa
	// for Kafka cycling racks az-a/b/c (rack-aware), three KRaft controllers,
	// and a per-topic choice (ursa.storage.enable). `orders` is diskless at RF 1
	// (the size's primary diskless flag); the fixed `payments` is a disk topic
	// (3 partitions, RF 3, min.insync.replicas 2). At most 6 brokers
	// (MAX_URSA_FREE_PLAY_BROKERS), the shared 6-partition cap.
	// warpstream-3az (v2.3): three WarpStream Agents, one
	// per zone az-a/b/c, the control plane hosted outside the account (actions
	// CP:0/CP:1), no KRaft controllers. Every topic is in object storage at RF
	// 1. One to two Agents per zone: 3 to 6 Agents
	// (MAX_WARPSTREAM_FREE_PLAY_AGENTS), the shared 6-partition cap.
	"warpstream-3az": {slug: "warpstream-3az", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 3, defaultRF: 1, brokerCap: 6, brokerMin: 3, partitionCap: 6, impl: "warpstream", agentZones: []string{"az-a", "az-b", "az-c"}},
	// redpanda-3az (v2.3): three Redpanda v26.2.2 brokers
	// cycling racks az-a/b/c (rack-aware), no KRaft (the controller Raft group
	// is not drawn). Every topic is a cloud topic by the cluster, at its own
	// replication factor: orders has 6 partitions at RF 3. The shared multi-DC
	// caps (9 brokers, 6 partitions).
	"redpanda-3az": {slug: "redpanda-3az", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 6, defaultRF: 3, brokerCap: 9, partitionCap: 6, impl: "redpanda"},
	"ursa-3az":     {slug: "ursa-3az", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 3, defaultRF: 1, brokerCap: 6, partitionCap: 6, fixedTopics: []string{"payments"}, impl: "ursa", primaryDisklessDefault: true},
	// nisshi-3b (v2.3): three Nisshi brokers (formerly
	// Tansu), no zones and no KRaft controllers: every broker answers as node
	// 111, any broker serves any partition, and the storage engine holds every
	// record, offset and group. PostgreSQL by default (actions DB:0/DB:1), S3
	// through shape.nisshi (actions OS:0/OS:s/OS:1). Every topic is a Nisshi
	// topic at RF 1. One to five brokers (MAX_NISSHI_FREE_PLAY_BROKERS), the
	// shared 6-partition cap.
	"nisshi-3b": {slug: "nisshi-3b", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 3, defaultRF: 1, brokerCap: 5, partitionCap: 6, impl: "nisshi"},
	// v3.0 Streamhouse: a classic single cluster with a
	// Schema Registry, Kafka Connect and Apache Iceberg's sink connector
	// orders-sink writing `orders` to the Iceberg table `orders`. It has the
	// shared multi-DC caps (9 brokers, 6 partitions): the playground's larger
	// caps key on the exact type single-dc.
	"streamhouse": {slug: "streamhouse", zones: []string{"single"}, defaultBrokers: []int{3}, defaultPartitions: 3, defaultRF: 3, brokerCap: 9, partitionCap: 6, sink: true, reservedTopics: []string{"control-iceberg"}},
}

// rfMax is §12's rfMaxFor: the broker set a single RF must fit into.
func rfMax(t topology, brokers []int) int {
	if allDiskless(t) {
		return 1
	}
	total := 0
	for _, b := range brokers {
		total += b
	}
	switch t.slug {
	case "active-passive":
		return brokers[0]
	case "active-active":
		min := brokers[0]
		for _, b := range brokers[1:] {
			if b < min {
				min = b
			}
		}
		return min
	default: // single-dc, stretched-3
		return total
	}
}

// The stretched-3 partition rule, ported from the simulator's
// maxFreePlayPartitions (src/sim/freePlayTopologies.ts). Its DC bands do not
// grow, so the count is bounded by how many partition strips the busiest
// broker holds under the engine's contiguous round-robin placement, not by a
// closed form.
const (
	// maxBandPartitions is MAX_FREE_PLAY_PARTITIONS: the absolute partition cap
	// of every multi-DC topology, and the upper end of the stretched-3 search.
	maxBandPartitions = 6
	// partitionStripsPerBroker is PARTITION_STRIPS_PER_BROKER: the strips a
	// non-growing band broker can show without clipping.
	partitionStripsPerBroker = 3
)

// busiestBrokerLoad mirrors busiestBrokerLoad in freePlayTopologies.ts: partition
// i's replicas are brokers i..i+rf-1 (mod brokers), so each broker sits in rf of
// every `brokers` consecutive partitions.
func busiestBrokerLoad(partitions, rf, brokers int) int {
	if brokers <= 0 {
		return partitions
	}
	return rf*(partitions/brokers) + min(rf, partitions%brokers)
}

// maxPartitions is §12's partition clamp. For stretched-3 it mirrors the
// simulator's maxFreePlayPartitions exactly: the largest count in 1..6 that
// keeps the busiest broker within 3 partition strips at the chosen RF
// (busiestBrokerLoad is monotonic in the count, so the first count that
// overflows ends the search). The result never exceeds 6; the closed form
// 3*brokers/rf this replaced allowed up to 9 on 9 brokers at RF 3, a count the
// simulator clamps back to 6.
func maxPartitions(t topology, brokers []int, rf int) int {
	if t.partitionCap > 0 {
		return t.partitionCap
	}
	total := 0
	for _, b := range brokers {
		total += b
	}
	rf = max(1, rf)
	best := 1
	for p := 1; p <= maxBandPartitions; p++ {
		if busiestBrokerLoad(p, rf, total) > partitionStripsPerBroker {
			break
		}
		best = p
	}
	return best
}

var topicNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,40}$`)

const maxExtraTopics = 6

var cleanupCodes = map[string]string{"delete": "d", "compact": "c", "compact,delete": "cd"}

// escapeSizeName applies §11.4's name escaping: the slug splits on lowercase
// "x", so a name's "x" is emitted as "*" and restored on decode.
func escapeSizeName(name string) string { return strings.ReplaceAll(name, "x", "*") }

// clusterAliases maps retired free-play topology ids to the type the
// playground opens for them now. kafscale-2-3b was the KafScale 2.0 preview
// next to a KafScale 1.6.3 kafscale-3b; KafScale 2.0 is released, the
// simulator dropped 1.6.3, and kafscale-3b runs 2.0 (the playground itself
// opens a kafscale-2-3b link as kafscale-3b).
var clusterAliases = map[string]string{"kafscale-2-3b": "kafscale-3b"}

// shapeToParams turns (cluster, shape) into the cluster/size query params.
// Both returns are "" when the shape equals the topology default (the store
// omits default params, §10/§14.1). notes carry non-fatal explanations.
//
// Streamhouse is the exception: its size is always written, also for an
// omitted shape. From v3.1 the playground's omitted streamhouse size is the
// fresh free play with the Flink job (freshFreePlaySize, website PR #1561), so
// the tool writes the job-free default 3x3x3xxxxxxxxxxxxxxx1 explicitly and the
// job only when shape.flinkJob asks for it, as 3x3x3xxxxxxxxxxxxxxx1xxxxxke.2.2.1.
// A link then means the same cluster whatever the playground's default is.
func shapeToParams(cluster string, shape *ClusterShape) (clusterParam, sizeParam string, notes []string, err error) {
	if cluster == "" {
		cluster = "single-dc"
	}
	if to, ok := clusterAliases[cluster]; ok {
		notes = append(notes, fmt.Sprintf("cluster %q is an older name of %q (KafScale 2.0); the URL uses %q", cluster, to, to))
		cluster = to
	}
	topo, ok := topologies[cluster]
	if !ok {
		return "", "", nil, fmt.Errorf("cluster %q is not a free-play topology; expected one of %s", cluster, strings.Join(topologyOrder, ", "))
	}
	if cluster != "single-dc" {
		clusterParam = cluster
	}
	if shape == nil {
		if !topo.sink {
			return clusterParam, "", notes, nil
		}
		shape = &ClusterShape{}
	}
	if shape.FlinkJob && !topo.sink {
		return "", "", nil, fmt.Errorf("shape.flinkJob: cluster %q has no Flink job here; flinkJob applies to streamhouse only (v3.1)", cluster)
	}
	if topo.mrc {
		return "", "", nil, fmt.Errorf("shape: cluster %q uses the MRC sync/observer size form, which this tool does not generate yet; omit shape to open its default (2 sync + 1 observer per DC), or use stretched-3 for a shaped multi-DC cluster", cluster)
	}

	// --- brokers per zone -----------------------------------------------
	brokers, err := resolveBrokers(topo, shape)
	if err != nil {
		return "", "", nil, err
	}

	// --- topics: primary ("orders") vs extras ----------------------------
	var primary *TopicShape
	var extras []TopicShape
	seen := map[string]bool{"orders": true}
	fixed := map[string]bool{}
	for _, n := range topo.fixedTopics {
		fixed[n] = true
	}
	reserved := map[string]bool{}
	for _, n := range topo.reservedTopics {
		reserved[n] = true
	}
	for i, t := range shape.Topics {
		if !topicNameRe.MatchString(t.Name) {
			return "", "", nil, fmt.Errorf("shape.topics[%d].name %q: must match [A-Za-z0-9._-], at most 40 chars", i, t.Name)
		}
		if strings.Contains(t.Name, "!") || strings.Contains(t.Name, "~") {
			return "", "", nil, fmt.Errorf("shape.topics[%d].name %q: contains a size-slug separator", i, t.Name)
		}
		if t.Name == "orders" {
			tt := t
			primary = &tt
			continue
		}
		if fixed[t.Name] {
			return "", "", nil, fmt.Errorf("shape.topics[%d].name %q: cluster %q already has a topic of that name (the playground would rename yours)", i, t.Name, cluster)
		}
		if reserved[t.Name] {
			return "", "", nil, fmt.Errorf("shape.topics[%d].name %q: an internal topic on cluster %q (the Iceberg sink's control topic; the playground would rename yours)", i, t.Name, cluster)
		}
		if shape.FlinkJob && t.Name == flinkSinkTopic {
			return "", "", nil, fmt.Errorf("shape.topics[%d].name %q: the Flink job's output topic (shape.flinkJob; the playground would replace yours with the job's)", i, t.Name)
		}
		if seen[t.Name] {
			return "", "", nil, fmt.Errorf("shape.topics[%d].name %q: duplicate topic name (the playground would rename it)", i, t.Name)
		}
		seen[t.Name] = true
		extras = append(extras, t)
	}
	if len(extras) > maxExtraTopics {
		return "", "", nil, fmt.Errorf("shape.topics: %d extra topics beyond the primary 'orders', the free-play cap is %d (MAX_FREE_PLAY_TOPICS)", len(extras), maxExtraTopics)
	}

	// Nisshi builds every topic at RF 1 (nisshiNormalizeConfig): the shape
	// follows the playground and says so in a note instead of refusing.
	if topo.impl == "nisshi" {
		if primary != nil {
			notes = append(notes, nisshiNormalizeTopic(primary)...)
		}
		for i := range extras {
			notes = append(notes, nisshiNormalizeTopic(&extras[i])...)
		}
	}
	nisshiEnc, nisshiNotes, err := encodeNisshi(topo, shape, primary, extras)
	if err != nil {
		return "", "", nil, err
	}
	notes = append(notes, nisshiNotes...)

	partitions, rf := topo.defaultPartitions, topo.defaultRF
	primaryDiskless := topo.primaryDisklessDefault || allDiskless(topo)
	if primary != nil {
		partitions, rf = primary.Partitions, primary.ReplicationFactor
		primaryDiskless = topicDiskless(topo, *primary, true)
	} else if m := rfMax(topo, brokers); rf > m {
		// Default RF does not fit the requested (smaller) broker set; follow
		// the §12 clamp rather than erroring on a field the caller never set.
		rf = m
		notes = append(notes, fmt.Sprintf("primary topic replication factor lowered to %d to fit %d broker(s)", rf, m))
	}
	if err := validateTopic(topo, brokers, partitions, rf, primaryDiskless); err != nil {
		return "", "", nil, fmt.Errorf("shape.topics (primary 'orders'): %w", err)
	}
	if primary != nil {
		if err := validateTopicConfig(topo, *primary, true); err != nil {
			return "", "", nil, fmt.Errorf("shape.topics (primary 'orders'): %w", err)
		}
	}
	for _, t := range extras {
		if err := validateTopic(topo, brokers, t.Partitions, t.ReplicationFactor, topicDiskless(topo, t, false)); err != nil {
			return "", "", nil, fmt.Errorf("shape.topics (%q): %w", t.Name, err)
		}
		if err := validateTopicConfig(topo, t, false); err != nil {
			return "", "", nil, fmt.Errorf("shape.topics (%q): %w", t.Name, err)
		}
	}
	if topo.impl == "ursa" {
		total := 0
		for _, b := range brokers {
			total += b
		}
		if total < 3 {
			notes = append(notes, fmt.Sprintf("the preset's disk topic payments (3 partitions, RF 3, min.insync.replicas 2) is created at RF %d on %d broker(s), min.insync.replicas %d", total, total, min(2, total)))
		}
	}

	// --- assemble the slug ------------------------------------------------
	zoneParts := make([]string, len(brokers))
	for i, b := range brokers {
		zoneParts[i] = strconv.Itoa(b)
	}
	base := strings.Join(zoneParts, "-") + "x" + strconv.Itoa(partitions) + "x" + strconv.Itoa(rf)

	// --- diskless timing (KIP-1163 draft, v2.0+) -------------
	anyDiskless := primaryDiskless || topo.templateDiskless || allDiskless(topo) || clusterDiskless(topo)
	for _, t := range extras {
		if disklessSet(t) {
			anyDiskless = true
		}
	}
	if err := validateDisklessTiming(topo, shape.DisklessTiming, anyDiskless); err != nil {
		return "", "", nil, fmt.Errorf("shape.disklessTiming: %w", err)
	}

	// --- Streamhouse sink (v3.0) -----------------------------------
	sinkEnc, sinkNotes, err := encodeConnectSink(topo, shape.ConnectSink, partitions)
	if err != nil {
		return "", "", nil, fmt.Errorf("shape.connectSink: %w", err)
	}
	notes = append(notes, sinkNotes...)

	// --- schema registry --------------------------------------------------
	// The Streamhouse template carries a registry, but a slug without tail
	// index 14 decodes as "no registry" there too, so every slug the tool
	// writes for it carries at least the abstract registry ("1").
	sr := shape.SchemaRegistry
	if sr == nil && topo.sink {
		sr = &SchemaRegistryShape{}
	}
	srEnc, srNotes, err := encodeSchemaRegistry(topo, sr)
	if err != nil {
		return "", "", nil, fmt.Errorf("shape.schemaRegistry: %w", err)
	}
	notes = append(notes, srNotes...)

	// The tail is positional (§11.3): index 0 extraTopics, 3 rackAware,
	// 10 primary-topic config, 14 schemaRegistry, and - KIP-1163 draft, v2.0+ -
	// 17 the primary diskless flag + diskless timing. Emit the shortest
	// accepted tail length that carries the highest present index.
	tail := map[int]string{}
	if len(extras) > 0 {
		chunks := make([]string, len(extras))
		for i, t := range extras {
			chunks[i] = topicChunk(t, topicDiskless(topo, t, false))
		}
		tail[0] = strings.Join(chunks, "!")
	}
	if shape.RackAware {
		tail[3] = "1"
	}
	if zones := agentZoneList(topo, brokers); zones != "" {
		tail[4] = zones
	}
	if primary != nil {
		if chunk := primaryConfigChunk(*primary); chunk != "" {
			tail[10] = chunk
		}
	}
	if srEnc != "" {
		tail[14] = srEnc
	}
	var commitMs, uploadMs *int
	if shape.DisklessTiming != nil {
		commitMs, uploadMs = shape.DisklessTiming.CommitIntervalMs, shape.DisklessTiming.UploadMs
	}
	// The primary diskless flag exists only for the KIP-1163 draft and Ursa: on
	// KafScale and AutoMQ the primary is diskless by construction and the
	// playground drops the flag, so writing it would not be canonical. On Ursa
	// the flag is what makes `orders` diskless, so it is written whenever it is.
	primaryFlag := primaryDiskless && (topo.impl == "" || topo.impl == "ursa")
	if topo.impl == "nisshi" {
		if nisshiEnc != "" {
			tail[17] = nisshiEnc
		}
	} else if disklessEnc := mapping.EncodeDisklessTail(primaryFlag, commitMs, uploadMs); disklessEnc != "" {
		tail[17] = disklessEnc
	}
	if sinkEnc != "" {
		tail[18] = sinkEnc
	}
	if shape.FlinkJob {
		tail[19] = flinkDefaultBlock
	}

	slug := base
	if len(tail) > 0 {
		maxIdx := 0
		for i := range tail {
			if i > maxIdx {
				maxIdx = i
			}
		}
		// Accepted tail lengths (§11.3): 1, 3, 5, 7, 8, 10, 11, …, 17, 18, 19 -
		// the index-17 diskless field needs the full 18-segment tail (index 17
		// is the slug's 18th element), which "17" alone cannot hold. 19 (the
		// Streamhouse sink, index 18) and 20 (the Flink job, index 19, v3.1)
		// are accepted on cluster streamhouse only, the one topology that
		// writes index 18 or 19 here.
		accepted := []int{1, 3, 5, 7, 8, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
		length := 0
		for _, l := range accepted {
			if l >= maxIdx+1 {
				length = l
				break
			}
		}
		segs := make([]string, length)
		for i, v := range tail {
			segs[i] = v
		}
		slug += "x" + strings.Join(segs, "x")
	}

	// Streamhouse always carries its size (see the function comment): the
	// playground's omitted size runs the Flink job from v3.1.
	if topo.sink {
		return clusterParam, slug, notes, nil
	}

	// A default-equal slug is omitted from the URL (§14.1).
	defParts := make([]string, len(topo.defaultBrokers))
	for i, b := range topo.defaultBrokers {
		defParts[i] = strconv.Itoa(b)
	}
	defaultBase := strings.Join(defParts, "-") + "x" + strconv.Itoa(topo.defaultPartitions) + "x" + strconv.Itoa(topo.defaultRF)
	if topo.primaryDisklessDefault {
		// The Ursa default carries the primary diskless flag (index 17).
		defaultBase += strings.Repeat("x", 18) + "d"
	}
	if slug == defaultBase {
		return clusterParam, "", notes, nil
	}
	return clusterParam, slug, notes, nil
}

func resolveBrokers(topo topology, shape *ClusterShape) ([]int, error) {
	zones := len(topo.zones)
	var brokers []int
	switch {
	case shape.Brokers > 0 && len(shape.BrokersPerZone) > 0:
		return nil, fmt.Errorf("shape: set either brokers or brokersPerZone, not both")
	case len(shape.BrokersPerZone) > 0:
		if len(shape.BrokersPerZone) != zones {
			return nil, fmt.Errorf("shape.brokersPerZone has %d entries but cluster %q has %d zones (%s)", len(shape.BrokersPerZone), topo.slug, zones, strings.Join(topo.zones, ", "))
		}
		brokers = append(brokers, shape.BrokersPerZone...)
	case shape.Brokers > 0:
		if zones != 1 {
			return nil, fmt.Errorf("shape.brokers is for single-zone topologies; cluster %q has %d zones — use shape.brokersPerZone with exactly %d entries", topo.slug, zones, zones)
		}
		brokers = []int{shape.Brokers}
	default:
		brokers = append(brokers, topo.defaultBrokers...)
	}
	total := 0
	for i, b := range brokers {
		if b < 1 {
			return nil, fmt.Errorf("shape: zone %q broker count %d must be >= 1", topo.zones[i], b)
		}
		total += b
	}
	if total > topo.brokerCap {
		return nil, fmt.Errorf("shape: %d total brokers exceeds the %s cap of %d", total, topo.slug, topo.brokerCap)
	}
	if total < topo.brokerMin {
		return nil, fmt.Errorf("shape: %d total brokers is below the %s minimum of %d (one to two Agents in each of the zones %s)", total, topo.slug, topo.brokerMin, strings.Join(topo.agentZones, ", "))
	}
	return brokers, nil
}

// agentZoneList is size tail index 4 on a WarpStream preset: the per-Agent
// zone list clampAgentZones builds with no custom zones (the cycle over
// agentZones), which the playground stores once there is more than one Agent
// per zone. "" otherwise.
func agentZoneList(topo topology, brokers []int) string {
	if len(topo.agentZones) == 0 {
		return ""
	}
	total := 0
	for _, b := range brokers {
		total += b
	}
	if total <= len(topo.agentZones) {
		return ""
	}
	zones := make([]string, total)
	for i := range zones {
		zones[i] = topo.agentZones[i%len(topo.agentZones)]
	}
	return strings.Join(zones, "!")
}

func validateTopic(topo topology, brokers []int, partitions, rf int, diskless bool) error {
	if partitions < 1 {
		return fmt.Errorf("partitions %d must be >= 1", partitions)
	}
	if rf < 1 {
		return fmt.Errorf("replicationFactor %d must be >= 1", rf)
	}
	if topo.impl == "warpstream" && rf > 1 {
		return fmt.Errorf("replicationFactor %d: every topic on %s has replication factor 1. %s", rf, topo.slug, warpstreamNoReplicasReason)
	}
	if allDiskless(topo) && rf > 1 {
		return fmt.Errorf("replicationFactor %d: every topic on %s has replication factor 1, since S3 holds the data", rf, topo.slug)
	}
	// Ursa holds a diskless topic at RF 1 (freePlayTopicRfMax), disk topics
	// take any factor.
	if topo.impl == "ursa" && diskless && rf > 1 {
		return fmt.Errorf("replicationFactor %d: %s (set disklessEnable false for a disk topic with replicas)", rf, ursaRF1Reason)
	}
	if m := rfMax(topo, brokers); rf > m {
		return fmt.Errorf("replicationFactor %d exceeds the maximum %d for this broker layout (§12)", rf, m)
	}
	if m := maxPartitions(topo, brokers, rf); partitions > m {
		return fmt.Errorf("partitions %d exceeds the %s cap of %d (§12)", partitions, topo.slug, m)
	}
	return nil
}

// isMirrorType mirrors isMirrorType in freePlayTopologies.ts: the two
// region-axis multi-DC topologies that replicate via mirror links, on which a
// diskless topic (KIP-1163 draft) is never allowed.
func isMirrorType(slug string) bool {
	return slug == "active-passive" || slug == "active-active"
}

func validateTopicConfig(topo topology, t TopicShape, isPrimary bool) error {
	if t.MinInSyncReplicas != nil {
		if *t.MinInSyncReplicas < 1 || *t.MinInSyncReplicas > t.ReplicationFactor {
			return fmt.Errorf("minInSyncReplicas %d must be within 1..replicationFactor (%d)", *t.MinInSyncReplicas, t.ReplicationFactor)
		}
	}
	if t.CleanupPolicy != "" {
		if _, ok := cleanupCodes[t.CleanupPolicy]; !ok {
			return fmt.Errorf("cleanupPolicy %q: expected delete, compact, or compact,delete", t.CleanupPolicy)
		}
	}
	// KIP-1163 draft `diskless.enable` (v2.0+): mirrors
	// disklessAllowed in freePlayTopologies.ts - not with a compacted cleanup
	// policy, not on a mirror topology. (This tool never sets
	// remoteStorageEnable, the third exclusion, so there is nothing to check
	// for it.)
	// v2.2: every topic on KafScale and AutoMQ is diskless, and the simulator
	// models neither one's compaction (KafScale has none; AutoMQ has it, the
	// simulator does not model it yet), so a compacted topic is refused there.
	// WarpStream: the engine creates a compacted topic with cleanup.policy=delete
	// (warpstreamConfigIssues), so the shape refuses it, with the engine's copy.
	if topo.impl == "warpstream" && strings.Contains(t.CleanupPolicy, "compact") {
		return fmt.Errorf("cleanupPolicy %q: WarpStream supports compacted topics, but the simulator does not model file compaction yet (the playground would create the topic with cleanup.policy=delete)", t.CleanupPolicy)
	}
	// Redpanda: every topic is a cloud topic by the cluster. The playground
	// drops a topic's diskless flag (disklessAllowed), and the engine creates a
	// compacted topic with cleanup.policy=delete (redpandaConfigIssues).
	if clusterDiskless(topo) {
		if disklessSet(t) {
			return fmt.Errorf("disklessEnable: in a Redpanda cluster every topic is a cloud topic (redpanda.storage.mode=cloud), so a topic on %s takes no diskless.enable; leave it unset", topo.slug)
		}
		if strings.Contains(t.CleanupPolicy, "compact") {
			return fmt.Errorf("cleanupPolicy %q: Redpanda compacts cloud topics in L1, but the simulator does not model it yet (the playground would create the topic with cleanup.policy=delete)", t.CleanupPolicy)
		}
		return nil
	}
	// Nisshi stores a compacted cleanup policy on any engine (applied by the
	// PostgreSQL maintenance sweep; encodeNisshi notes it on S3).
	if topo.impl == "nisshi" {
		return nil
	}
	if allDiskless(topo) {
		if strings.Contains(t.CleanupPolicy, "compact") {
			return fmt.Errorf("cleanupPolicy %q: the simulator does not model compacted topics on %s, where every topic is diskless", t.CleanupPolicy, topo.slug)
		}
		return nil
	}
	// Ursa: ursa.storage.enable with a compacted cleanup policy is refused
	// (diskless.ts validateDisklessConfig), and the playground builds such a
	// topic as a disk topic (disklessAllowed), so the shape refuses it.
	if topo.impl == "ursa" {
		if topicDiskless(topo, t, isPrimary) && strings.Contains(t.CleanupPolicy, "compact") {
			return fmt.Errorf("cleanupPolicy %q: Ursa does not support compacted diskless topics yet; disk topics support them (set disklessEnable false)", t.CleanupPolicy)
		}
		return nil
	}
	if disklessSet(t) {
		// D5: the Iceberg sink runs on classic topics only, so the playground
		// drops the flag on Streamhouse (disklessAllowed).
		if topo.sink {
			return fmt.Errorf("disklessEnable: not available on %s, where the Iceberg sink runs on classic topics only (v3.0)", topo.slug)
		}
		if isPrimary && topo.impl == "inkless" {
			return fmt.Errorf("disklessEnable: on %s the primary 'orders' stays a classic topic next to the diskless 'clicks'; make an extra topic diskless instead", topo.slug)
		}
		if strings.Contains(t.CleanupPolicy, "compact") {
			return fmt.Errorf("disklessEnable: not compatible with cleanupPolicy %q (KIP-1163 draft, v2.0+)", t.CleanupPolicy)
		}
		if isMirrorType(topo.slug) {
			return fmt.Errorf("disklessEnable: not available on mirror topology %q (KIP-1163 draft, v2.0+)", topo.slug)
		}
	}
	return nil
}

// validateDisklessTiming mirrors the TS store's clampDisklessTiming rule
// (freePlayTopologies.ts): each set field must be an integer in [100, 5000],
// and a timing override is only meaningful when at least one topic is
// diskless - reject it outright instead of silently dropping it, so a caller
// never gets a slug that omits a field it asked for.
func validateDisklessTiming(topo topology, dt *DisklessTimingShape, anyDiskless bool) error {
	if dt == nil || (dt.CommitIntervalMs == nil && dt.UploadMs == nil) {
		return nil
	}
	if !anyDiskless {
		return fmt.Errorf("requires a diskless topic (disklessEnable, or a diskless preset: diskless-3az, inkless-3az, kafscale-3b, automq-3az, warpstream-3az, redpanda-3az, nisshi-3b, or ursa-3az with a diskless topic) (KIP-1163 draft, v2.0+)")
	}
	if dt.CommitIntervalMs != nil && topo.impl == "nisshi" {
		return fmt.Errorf("commitIntervalMs: %s has no commit interval (the simulator writes each Nisshi produce request to the storage engine with no buffer interval); set uploadMs only", topo.slug)
	}
	if dt.CommitIntervalMs != nil && !hasCommitInterval(topo) {
		return fmt.Errorf("commitIntervalMs: %s has no commit interval (KafScale flushes the segment per produce request); set uploadMs only", topo.slug)
	}
	if dt.CommitIntervalMs != nil && (*dt.CommitIntervalMs < 100 || *dt.CommitIntervalMs > 5000) {
		return fmt.Errorf("commitIntervalMs %d must be within [100, 5000]", *dt.CommitIntervalMs)
	}
	if dt.UploadMs != nil && (*dt.UploadMs < 100 || *dt.UploadMs > 5000) {
		return fmt.Errorf("uploadMs %d must be within [100, 5000]", *dt.UploadMs)
	}
	return nil
}

// topicChunk renders one extraTopics item: 9 "~"-joined fields (§11.4), the
// four retention/tier fields left empty, plus - KIP-1163 draft, v2.0+ -
// a 10th `~1` field appended when the topic is diskless (a
// classic topic omits it, so every pre-diskless chunk stays byte-identical).
//
// min.ISR and cleanup are always written, as the simulator's own encoder does.
// An unset min.ISR is Kafka's default 1 (what the cluster mapping writes for an
// unread value too) and an unset cleanup is delete: the simulator's decoder drops
// a whole extra topic whose min.ISR field is not a number, so leaving the field
// empty for "unset" silently lost the topic from the link.
//
// forceDiskless is the KafScale/AutoMQ case: every topic there is diskless, and
// the playground's own encoder writes the `~1` for it, so the canonical chunk
// carries it even when the shape leaves disklessEnable unset.
func topicChunk(t TopicShape, forceDiskless bool) string {
	minISR := "1"
	if t.MinInSyncReplicas != nil {
		minISR = strconv.Itoa(*t.MinInSyncReplicas)
	}
	cleanup := cleanupCodes[t.CleanupPolicy]
	if cleanup == "" {
		cleanup = cleanupCodes["delete"]
	}
	chunk := strings.Join([]string{
		escapeSizeName(t.Name),
		strconv.Itoa(t.Partitions),
		strconv.Itoa(t.ReplicationFactor),
		minISR,
		cleanup,
		"", "", "", "",
	}, "~")
	if disklessSet(t) || forceDiskless {
		chunk += "~1"
	}
	return chunk
}

// primaryConfigChunk renders tail index 10 (5 "~"-joined fields) in the
// simulator's canonical form, through the helper the cluster mapping uses
// (mapping.EncodePrimaryConfigTail): a field equal to the simulator's default is
// left out, because clampPrimaryTopic drops it on decode. That is cleanup
// `delete` and a min.ISR equal to max(1, RF-1) for the primary's RF; "" when
// nothing is left, in which case the caller leaves tail index 10 out. The shape
// carries no retention.
func primaryConfigChunk(t TopicShape) string {
	minISR := 0
	if t.MinInSyncReplicas != nil {
		minISR = *t.MinInSyncReplicas
	}
	return mapping.EncodePrimaryConfigTail(t.ReplicationFactor, minISR, t.CleanupPolicy, nil, nil)
}

// maxSRInstancesPerDc is clampSr's upper bound in freePlayTopologies.ts.
const maxSRInstancesPerDc = 3

// encodeSchemaRegistry renders size tail index 14 (§11.3) the way
// encodeFreePlaySize does: "" without a registry, "1" for the abstract
// registry, and - v2.2 preview - "<instancesPerDc+1>" followed by "r" and the
// sorted follower-only DC indexes. It validates instead of clamping, so a link
// never silently loses a field: the playground would clamp the instance count
// to 0-3 and drop follower-only DCs without instances, and an index past the
// topology's DCs would be a silent no-op.
func encodeSchemaRegistry(topo topology, sr *SchemaRegistryShape) (string, []string, error) {
	if sr == nil {
		return "", nil, nil
	}
	if sr.InstancesPerDc < 0 || sr.InstancesPerDc > maxSRInstancesPerDc {
		return "", nil, fmt.Errorf("instancesPerDc %d must be within 0..%d (v2.2 preview)", sr.InstancesPerDc, maxSRInstancesPerDc)
	}
	if sr.InstancesPerDc == 0 {
		if len(sr.FollowerOnlyDcs) > 0 {
			return "", nil, fmt.Errorf("followerOnlyDcs needs instancesPerDc >= 1 (the abstract registry has no instances)")
		}
		return "1", nil, nil
	}
	dcs := len(topo.zones)
	seen := map[int]bool{}
	for _, i := range sr.FollowerOnlyDcs {
		if i < 0 || i >= dcs {
			return "", nil, fmt.Errorf("followerOnlyDcs index %d is out of range: cluster %q has %d DC(s) (%s), indexes 0..%d", i, topo.slug, dcs, strings.Join(topo.zones, ", "), dcs-1)
		}
		if seen[i] {
			return "", nil, fmt.Errorf("followerOnlyDcs index %d is listed twice", i)
		}
		seen[i] = true
	}
	enc := strconv.Itoa(sr.InstancesPerDc + 1)
	notes := []string{"schemaRegistry: SR deployment sr with instances " + strings.Join(srInstanceIDs(topo, sr.InstancesPerDc), ", ") + " (v2.2 preview)"}
	if len(seen) > 0 {
		idx := make([]int, 0, len(seen))
		for i := range seen {
			idx = append(idx, i)
		}
		sort.Ints(idx)
		var b strings.Builder
		b.WriteString("r")
		for _, i := range idx {
			b.WriteString(strconv.Itoa(i))
		}
		enc += b.String()
		if len(idx) == dcs {
			notes = append(notes, "schemaRegistry: every DC is follower-only, so no SR instance can lead and the registry takes no writes until set_sr_eligibility makes one eligible")
		}
	}
	return enc, notes, nil
}

// srInstanceIDs lists the SR instance ids the playground builds for a
// topology (addSrInstances in freePlayTopologies.ts): sr-<dc>-<n> per DC in
// zone order, where a single-zone topology's one DC is named dc-1.
func srInstanceIDs(topo topology, perDc int) []string {
	dcs := topo.zones
	if len(dcs) == 1 {
		dcs = []string{"dc-1"}
	}
	ids := make([]string, 0, len(dcs)*perDc)
	for _, dc := range dcs {
		for k := 1; k <= perDc; k++ {
			ids = append(ids, "sr-"+dc+"-"+strconv.Itoa(k))
		}
	}
	return ids
}

// The Streamhouse sink's preset values and limits (DEFAULT_STREAMHOUSE_SINK and
// STREAMHOUSE_SINK_LIMITS in freePlayTopologies.ts).
const (
	sinkDefaultWorkers    = 2
	sinkDefaultTasksMax   = 2
	sinkDefaultIntervalMs = 2000
	sinkDefaultTimeoutMs  = 6000
	sinkMaxWorkers        = 4
	sinkStepMs            = 500
)

// encodeConnectSink renders size tail index 18 (v3.0) the way
// encodeStreamhouseSink does: "<workers>.<tasksMax>.<commitIntervalMs>.
// <commitTimeoutMs>.<1|0>", or "" when the sink equals the preset's (the
// playground then writes nothing). It validates against clampStreamhouseSink
// instead of clamping: workers 1-4, tasksMax 1 to the primary topic's
// partitions, the interval 1000-30000 and the timeout 2000-60000, both in
// steps of 500.
//
// An unset tasksMax is the preset's 2, lowered to the partitions of orders
// when it has fewer, as the playground's clamp does. On a 1-partition orders
// that makes the sink differ from the preset's, so the segment is written
// even when the shape names no sink field: the playground itself rewrites
// "3x1x3...x1" to "3x1x3...x1xxxx2.1.2000.6000.1".
func encodeConnectSink(topo topology, cs *ConnectSinkShape, partitions int) (string, []string, error) {
	if !topo.sink {
		if cs != nil {
			return "", nil, fmt.Errorf("cluster %q has no Kafka Connect sink; connectSink applies to streamhouse only (v3.0)", topo.slug)
		}
		return "", nil, nil
	}
	if cs == nil {
		cs = &ConnectSinkShape{}
	}
	val := func(p *int, def int) int {
		if p == nil {
			return def
		}
		return *p
	}
	var notes []string
	workers := val(cs.Workers, sinkDefaultWorkers)
	tasks := val(cs.TasksMax, min(sinkDefaultTasksMax, partitions))
	if cs.TasksMax == nil && partitions < sinkDefaultTasksMax {
		notes = append(notes, fmt.Sprintf("connectSink: tasksMax lowered to %d to fit the %d-partition source topic orders", tasks, partitions))
	}
	interval := val(cs.CommitIntervalMs, sinkDefaultIntervalMs)
	timeout := val(cs.CommitTimeoutMs, sinkDefaultTimeoutMs)
	evolve := cs.EvolveSchema == nil || *cs.EvolveSchema
	if workers < 1 || workers > sinkMaxWorkers {
		return "", nil, fmt.Errorf("workers %d must be within 1..%d", workers, sinkMaxWorkers)
	}
	if tasks < 1 || tasks > partitions {
		return "", nil, fmt.Errorf("tasksMax %d must be within 1..%d (the partitions of the source topic orders)", tasks, partitions)
	}
	if interval < 1000 || interval > 30000 || interval%sinkStepMs != 0 {
		return "", nil, fmt.Errorf("commitIntervalMs %d must be within [1000, 30000] in steps of %d", interval, sinkStepMs)
	}
	if timeout < 2000 || timeout > 60000 || timeout%sinkStepMs != 0 {
		return "", nil, fmt.Errorf("commitTimeoutMs %d must be within [2000, 60000] in steps of %d", timeout, sinkStepMs)
	}
	if workers == sinkDefaultWorkers && tasks == sinkDefaultTasksMax && interval == sinkDefaultIntervalMs && timeout == sinkDefaultTimeoutMs && evolve {
		return "", notes, nil
	}
	flag := "0"
	if evolve {
		flag = "1"
	}
	return fmt.Sprintf("%d.%d.%d.%d.%s", workers, tasks, interval, timeout, flag), notes, nil
}
