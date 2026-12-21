// Package mcpserver exposes the monedula-sim-link codec as a Model Context Protocol
// server over stdio, so LLM clients (Claude Code, Claude Desktop, any MCP
// client) can generate monedula.dev kafka-simulator playground URLs — curated
// scenario links and bespoke free-play sessions built from a declarative
// description.
//
// Every tool goes through the fail-fast codec (actionlog + simurl): action
// logs are validated field by field, config_change paths are checked against
// the §6 whitelist, the MAX_URL_ACTIONS cap and the §12 size clamps are
// enforced, and no URL is returned unless its actions value self-decodes back
// to the same log.
package mcpserver

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/monedula-dev/monedula-sim-link/actionlog"
	"github.com/monedula-dev/monedula-sim-link/simurl"
)

// ServerVersion is reported to MCP clients; the CLI sets it to its build
// version before serving.
var ServerVersion = "dev"

// Options configures New.
type Options struct {
	// BaseURL overrides the playground endpoint in every generated link
	// (default simurl.DefaultBaseURL).
	BaseURL string
	// Security is the cluster_to_url connection policy: server-side TLS files
	// and the broker allow-list for server-held credentials.
	Security Security
}

// New assembles the MCP server with all tools registered. Run it over stdio
// with srv.Run(ctx, &mcp.StdioTransport{}), or connect it to an in-memory
// transport in tests.
func New(opts Options) *mcp.Server {
	base := opts.BaseURL
	if base == "" {
		base = simurl.DefaultBaseURL
	}

	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "monedula-sim-link",
		Title:   "monedula-sim-link — Kafka simulator playground link builder",
		Version: ServerVersion,
	}, nil)

	mcp.AddTool(srv, &mcp.Tool{
		Name: "build_playground_url",
		Description: `Build a monedula.dev kafka-simulator free-play playground URL from a declarative description: an optional cluster topology + shape (brokers, topics, an optional Schema Registry) and an ordered list of timed actions (produce records, kill/restart brokers, add producers/consumer groups/share groups, whitelisted config changes, partition reassignment, replication-factor changes, tiered-storage offload, replica throttling, and - v2.2 preview - Schema Registry failures: kill/restart an SR instance, SR failover, SR leader eligibility, restarting a producer with an empty schema cache or the next schema version, and - v2.2 - stopping and starting the control plane of a diskless implementation preset: PostgreSQL on inkless-3az, etcd on kafscale-3b (and, v2.3, the PostgreSQL storage engine on nisshi-3b and the hosted WarpStream control plane on warpstream-3az: stop_control_plane / start_control_plane), pausing and resuming a KafScale broker (and, v2.3, an Ursa broker that holds only diskless partitions), and stopping, slowing and starting the object storage of a diskless cluster (not on ursa-3az or warpstream-3az, or on nisshi-3b with the PostgreSQL engine, where the playground refuses stop and slow), and - v3.0 - on cluster streamhouse: Iceberg table operations, killing and restarting a Kafka Connect worker, and restarting the Iceberg sink connector; v3.1: shape.flinkJob adds the Flink job orders-totals there, off unless set).

The link opens a live, animated sandbox that replays the actions on the described cluster. Every input is validated against the playground's URL grammar before a URL is returned (the playground itself silently DROPS anything malformed, so validation errors here name the offending field instead). The response echoes the action list decoded back out of the generated URL — confirm it matches your intent.

Defaults when omitted: single-dc topology, 3 brokers (broker-1..broker-3), topic "orders" with 3 partitions / RF 3, one producer p1 and one consumer c1. Reference those ids in actions, or create your own with add_broker/add_producer/add_group first. Space actions ~1000ms apart.`,
	}, buildPlaygroundURLHandler(base))

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "open_scenario",
		Description: `Build the URL that opens one of the playground's curated, scripted walkthrough scenarios, paused on its first step. Input is the scenario id in dotted form, e.g. "00.1.3" (track 00, module 1, scenario 3); tracks range 00 (Kafka anatomy) through 26 (authorization); track 08 is KafScale 2.0 (08.1.1, 08.2.1-08.2.7). From v2.3 (a playground before v2.3 does not have these scenarios): track 10 is WarpStream (10.1.1 the write path, 10.1.2 zones and a leader per client, 10.1.3 an Agent dies, 10.1.4 the control plane is unreachable, 10.1.5 Ripcord, 10.1.6 lightning topics, 10.1.7 transactions in the control plane); track 11 is Redpanda Cloud Topics (11.1.1 the write path, 11.1.2 the leader crashes, an election, nothing to replay, 11.1.3 object storage goes down, 11.1.4 from L0 to L1 and who serves a read, 11.1.5 exactly-once on Cloud Topics); track 13 is StreamNative Ursa for Kafka (13.1.1 the write path, 13.1.2 zones and the zonal owner, 13.1.3 from WAL to Parquet, 13.1.4 a broker dies and a broker goes silent, 13.1.5 diskless and disk topics side by side). Also from v2.3: track 12 is Nisshi, formerly Tansu (12.1.1 the write path, 12.1.2 on PostgreSQL: one transaction per write, 12.1.3 two brokers, one partition, 12.1.4 reading through another broker, 12.1.5 a broker dies, 12.1.6 PostgreSQL unavailable, 12.1.7 what it refuses). The id is validated for format only — an id the deployed release does not include falls back gracefully in the playground.`,
	}, openScenarioHandler(base))

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "validate_actions",
		Description: `Preview what the kafka-simulator playground would ACTUALLY load from a raw actions string — the playground's decoder silently drops anything it cannot parse, so use this to check a hand-written or third-party actions value (or a full playground URL; the actions parameter is extracted automatically). Returns the surviving decoded actions, each dropped entry with the reason, whether the value used the plain or the "~1" compressed form, and the length/count against the codec caps (1500-char compression threshold, 2000-action MAX_URL_ACTIONS).`,
	}, validateActionsHandler())

	mcp.AddTool(srv, &mcp.Tool{
		Name: "cluster_to_url",
		Description: `Connect READ-ONLY to a real Kafka cluster and build the playground URL that visualizes it — brokers, topics, partition placement, offline brokers, ISR gaps and a sample of data volume. The live-cluster counterpart to build_playground_url's declarative shape; it mirrors the "monedula-sim-link connect" CLI.

The connection is strictly read-only by construction: the ONLY Kafka requests issued are ApiVersions (the client handshake), Metadata (sent with AllowAutoTopicCreation=false, so a topic lookup can never create it), ListOffsets, ListGroups, DescribeGroups, OffsetFetch and DescribeConfigs (with the client's own FindCoordinator lookups for the group requests) - all read requests - plus DescribeProducers, only when the producers input is true (it needs READ on every selected topic, so it is off by default and is never sent otherwise). No records are produced, no topic or config is created or altered, no consumer group is joined, no offset is committed.

A Nisshi cluster (formerly Tansu) is refused: every Nisshi broker reports itself as node 111, so a snapshot cannot count its brokers. When Metadata lists that single broker 111, one more ApiVersions request tells Nisshi (no CreatePartitions) from a Kafka broker with node.id 111; for Nisshi the call fails and names build_playground_url with cluster nisshi-3b instead.

Inputs mirror the CLI: bootstrap brokers (required), an exact topic list and/or a regex, TLS (the CA and client certificate files are flags on the MCP server, not inputs), SASL (leave the password empty to use the server's MONEDULA_SIM_LINK_PASSWORD, which is sent only to brokers on its --allowed-brokers list; with that list set, the server connects to no other broker), a timeout, the record-volume cap, and the opt-in producers flag (add up to 4 of the idempotent or transactional producers that wrote lately; other producers are invisible to Kafka's DescribeProducers). A selection wider than the 6 extra topics the simulator renders keeps the exact topics you listed, then the most eventful of the rest (partitions under-replicated or offline, then consumer lag, then how many groups read the topic, then retained records), and a warning names what was kept and why; more than 4 consumer groups on the rendered topics keeps the 4 with the most lag the same way. Over the broker (10) or per-topic partition (24) cap, or with more than 6 exact topics besides orders, the call fails unless clamp is set, listing every violation at once; a selection matching nothing is an actionable error, never a silent empty link.

Returns the URL, the size param, the real→simulator broker/topic name tables, any warnings/approximations, and the actions decoded back OUT of the URL so you can confirm the mapping is lossless.`,
	}, clusterToURLHandler(base, opts.Security))

	return srv
}

// ---------------------------------------------------------------------------
// build_playground_url

// BuildPlaygroundURLInput describes the free-play session to encode.
type BuildPlaygroundURLInput struct {
	Cluster string        `json:"cluster,omitempty" jsonschema:"free-play topology: single-dc (default), active-passive, active-active, stretched-2-5, stretched-3, diskless-3az (v2.0+, KIP-1163 draft), or a diskless implementation (v2.2): inkless-3az (Aiven Inkless), kafscale-3b (KafScale 2.0: etcd leases, lease fencing and a proxy with a 60 s etcd cache TTL; kafscale-2-3b is accepted as an older name for it) or automq-3az (AutoMQ), or, v2.3 (a playground before v2.3 opens them as single-dc): warpstream-3az (WarpStream: 3 Agents, one per zone az-a, az-b, az-c, 3 to 6 Agents with one or two per zone; the control plane is hosted outside the account, so no KRaft controllers; every topic in object storage at replication factor 1, orders 3 partitions; producers p-a (orders, zone az-a, idempotent) and p-c (orders, zone az-c), acks=all, and group g-orders (member c1, zone az-b, read_committed) on orders), redpanda-3az (Redpanda Cloud Topics, Redpanda v26.2.2: 3 brokers in zones az-a, az-b, az-c (rack-aware), no KRaft controllers; every topic a cloud topic by the cluster at its own replication factor, orders 6 partitions at RF 3; producers p-all (acks=all, idempotent) and p-one (acks=1), both in az-a, and group g-orders (member c1, zone az-b) on orders; at most 9 brokers), or ursa-3az: StreamNative Ursa for Kafka, 3 brokers in zones az-a, az-b, az-c (rack-aware) and 3 KRaft controllers, with a per-topic choice (ursa.storage.enable): orders is diskless (3 partitions, replication factor 1; Oxia assigns the offsets, producers write through a zonal owner in their zone) and payments is a disk topic (3 partitions, RF 3, min.insync.replicas 2); producers p-a (orders, client.id zone_id=az-a, idempotent), p-c (orders, zone_id=az-c) and p-pay (payments, zone_id=az-b), all acks=all, and group g-orders (member c1, zone_id=az-b) on orders; at most 6 brokers, or, v2.3 (a playground before v2.3 opens it as single-dc), nisshi-3b: Nisshi (formerly Tansu), 3 brokers that each answer as node 111 (no zones, no KRaft controllers; any broker serves any partition), every topic kept by the storage engine at replication factor 1 (a higher factor is built as 1, with a note), orders 3 partitions; the engine is PostgreSQL unless shape.nisshi.engine is s3; producer p-orders (orders, acks=all, idempotent) and group g-orders (member c1) on orders; 1 to 5 brokers, or streamhouse (v3.0; a playground before v3.0 falls back to single-dc): 3 brokers, orders 3 partitions RF 3, a Schema Registry, and 2 Kafka Connect workers running the Apache Iceberg sink connector orders-sink into the Iceberg table orders, with no Flink job unless shape.flinkJob (v3.1) adds it. The URL always carries size on streamhouse (3x3x3xxxxxxxxxxxxxxx1 for this default), because from v3.1 the playground opens a streamhouse without size with the Flink job running"`
	Shape   *ClusterShape `json:"shape,omitempty" jsonschema:"starting cluster shape (brokers, topics, Schema Registry, and on streamhouse the Connect sink and the Flink job). Omit for the topology default. Not supported for stretched-2-5"`
	Actions []ActionInput `json:"actions,omitempty" jsonschema:"ordered list of timed actions to replay on the starting cluster (may be empty to just open the cluster)"`
}

// BuildPlaygroundURLOutput is the generated link plus the lossless-ness echo.
type BuildPlaygroundURLOutput struct {
	URL            string        `json:"url" jsonschema:"the full playground URL (actions percent-encoded; compressed automatically past the plain threshold)"`
	Cluster        string        `json:"cluster,omitempty" jsonschema:"the cluster query param the URL carries, if any"`
	Size           string        `json:"size,omitempty" jsonschema:"the size query param the URL carries, if any"`
	ActionCount    int           `json:"actionCount" jsonschema:"number of encoded actions"`
	PlainLength    int           `json:"plainLength" jsonschema:"length of the plain action-log string (compressed form kicks in past 1500)"`
	Compressed     bool          `json:"compressed" jsonschema:"true when the URL carries the ~1 compressed actions form"`
	DecodedActions []ActionInput `json:"decodedActions,omitempty" jsonschema:"the actions decoded back OUT of the generated URL — compare against your input to confirm losslessness"`
	Notes          []string      `json:"notes,omitempty" jsonschema:"non-fatal adjustments or hints"`
}

func buildPlaygroundURLHandler(base string) mcp.ToolHandlerFor[BuildPlaygroundURLInput, BuildPlaygroundURLOutput] {
	return func(_ context.Context, _ *mcp.CallToolRequest, in BuildPlaygroundURLInput) (*mcp.CallToolResult, BuildPlaygroundURLOutput, error) {
		var zero BuildPlaygroundURLOutput

		clusterParam, sizeParam, notes, err := shapeToParams(in.Cluster, in.Shape)
		if err != nil {
			return nil, zero, err
		}
		entries, err := toEntries(in.Actions)
		if err != nil {
			return nil, zero, err
		}
		ursaNotes, err := ursaActionChecks(in.Cluster, in.Shape, in.Actions)
		if err != nil {
			return nil, zero, err
		}
		notes = append(notes, ursaNotes...)
		if err := warpstreamActionChecks(in.Cluster, in.Actions); err != nil {
			return nil, zero, err
		}
		redpandaNotes, err := redpandaActionChecks(in.Cluster, in.Shape, in.Actions)
		if err != nil {
			return nil, zero, err
		}
		notes = append(notes, redpandaNotes...)
		nisshiNotes, err := nisshiActionChecks(in.Cluster, in.Shape, in.Actions)
		if err != nil {
			return nil, zero, err
		}
		notes = append(notes, nisshiNotes...)

		// Build self-checks: the emitted actions value must decode back to the
		// identical log, or Build errors instead of returning a URL.
		full, err := simurl.Build(simurl.Params{
			BaseURL:  base,
			Scenario: "free",
			Cluster:  clusterParam,
			Size:     sizeParam,
			Actions:  entries,
		})
		if err != nil {
			return nil, zero, err
		}

		actionsVal, err := simurl.EncodeActionsForURL(entries)
		if err != nil {
			return nil, zero, err
		}
		plain, compressed, err := simurl.PlainActions(actionsVal)
		if err != nil {
			return nil, zero, err
		}
		decoded, err := simurl.DecodeActionsFromURL(actionsVal)
		if err != nil {
			return nil, zero, fmt.Errorf("self-check decode failed: %w", err)
		}
		if compressed {
			notes = append(notes, "actions exceeded the 1500-char plain threshold and were compressed (~1 raw-DEFLATE form per §4); the playground decodes this alongside its own lz-string form. The plain form is still the most portable, so trimming the log under 1500 chars is preferred where practical")
		}

		return nil, BuildPlaygroundURLOutput{
			URL:            full,
			Cluster:        clusterParam,
			Size:           sizeParam,
			ActionCount:    len(entries),
			PlainLength:    len(plain),
			Compressed:     compressed,
			DecodedActions: fromEntries(decoded),
			Notes:          notes,
		}, nil
	}
}

// ---------------------------------------------------------------------------
// open_scenario

// OpenScenarioInput selects a curated scenario.
type OpenScenarioInput struct {
	ScenarioID string `json:"scenarioId" jsonschema:"scenario id in dotted form, e.g. 00.1.3"`
}

// OpenScenarioOutput is the scripted-walkthrough link.
type OpenScenarioOutput struct {
	URL        string `json:"url" jsonschema:"URL that opens the scenario paused on its scripted walkthrough"`
	ScenarioID string `json:"scenarioId"`
	Note       string `json:"note,omitempty"`
}

var scenarioIDRe = regexp.MustCompile(`^\d{2}\.\d+\.\d+$`)

func openScenarioHandler(base string) mcp.ToolHandlerFor[OpenScenarioInput, OpenScenarioOutput] {
	return func(_ context.Context, _ *mcp.CallToolRequest, in OpenScenarioInput) (*mcp.CallToolResult, OpenScenarioOutput, error) {
		var zero OpenScenarioOutput
		id := in.ScenarioID
		if id == "" {
			return nil, zero, fmt.Errorf("scenarioId is required (dotted form, e.g. \"00.1.3\")")
		}
		if !scenarioIDRe.MatchString(id) {
			return nil, zero, fmt.Errorf("scenarioId %q: expected the dotted form \"NN.M.S\" (two-digit track, module, scenario — e.g. \"00.1.3\"); use build_playground_url for a free-play session", id)
		}
		return nil, OpenScenarioOutput{
			URL:        base + "?scenario=" + url.QueryEscape(id),
			ScenarioID: id,
			Note:       "Opens paused on the scripted walkthrough; the id's existence is not verified against the deployed catalog.",
		}, nil
	}
}

// ---------------------------------------------------------------------------
// validate_actions

// ValidateActionsInput carries the raw string to check.
type ValidateActionsInput struct {
	Actions string `json:"actions" jsonschema:"the raw actions value — plain grammar (K:broker-2@8500,...), the ~1 compressed form, a percent-encoded value, or a full playground URL (the actions query param is extracted)"`
}

// DroppedEntry is one entry the playground would silently discard.
type DroppedEntry struct {
	Entry  string `json:"entry" jsonschema:"the raw entry text"`
	Reason string `json:"reason" jsonschema:"why the decoder rejects it"`
}

// ValidateActionsOutput reports what the playground would actually load.
type ValidateActionsOutput struct {
	Entries              []ActionInput  `json:"entries,omitempty" jsonschema:"the decoded actions the playground would load, sorted by at"`
	KeptCount            int            `json:"keptCount" jsonschema:"actions that survive (after the MAX_URL_ACTIONS truncation)"`
	DroppedCount         int            `json:"droppedCount" jsonschema:"entries the playground would silently drop"`
	Dropped              []DroppedEntry `json:"dropped,omitempty"`
	TruncatedCount       int            `json:"truncatedCount" jsonschema:"decodable actions beyond the 2000-action cap the playground would discard (earliest 2000 win)"`
	Compressed           bool           `json:"compressed" jsonschema:"true when the value used the ~1 compressed form"`
	PlainLength          int            `json:"plainLength" jsonschema:"length of the plain action-log string"`
	CompressionThreshold int            `json:"compressionThreshold" jsonschema:"plain lengths past this are emitted compressed (1500)"`
	MaxURLActions        int            `json:"maxUrlActions" jsonschema:"the action-count cap (2000)"`
	CanonicalEncoding    string         `json:"canonicalEncoding,omitempty" jsonschema:"the surviving actions re-encoded canonically (sorted, plain form); omitted, with a note, when this codec's generator rules refuse to write them back"`
	Notes                []string       `json:"notes,omitempty"`
}

func validateActionsHandler() mcp.ToolHandlerFor[ValidateActionsInput, ValidateActionsOutput] {
	return func(_ context.Context, _ *mcp.CallToolRequest, in ValidateActionsInput) (*mcp.CallToolResult, ValidateActionsOutput, error) {
		var zero ValidateActionsOutput
		raw := strings.TrimSpace(in.Actions)
		if raw == "" {
			return nil, zero, fmt.Errorf("actions is required: pass the raw actions value or a full playground URL")
		}
		var notes []string

		// A full URL: pull out the actions query parameter.
		if strings.Contains(raw, "://") {
			u, err := url.Parse(raw)
			if err != nil {
				return nil, zero, fmt.Errorf("actions looks like a URL but does not parse: %v", err)
			}
			raw = u.Query().Get("actions")
			if raw == "" {
				return nil, zero, fmt.Errorf("actions URL carries no actions query parameter")
			}
			notes = append(notes, "extracted the actions query parameter from the URL")
		} else if strings.Contains(raw, "%") {
			// A stand-alone percent-encoded value (the recommended wire form).
			if dec, err := url.QueryUnescape(raw); err == nil {
				raw = dec
				notes = append(notes, "percent-decoded the actions value")
			}
		}

		plain, compressed, err := simurl.PlainActions(raw)
		if err != nil {
			return nil, zero, fmt.Errorf("actions value has the ~1 compressed prefix but is neither valid raw-DEFLATE nor lz-string base64url data (§4): %v", err)
		}

		entries, droppedRaw := actionlog.DecodeTolerant(plain)
		truncated := 0
		if len(entries) > actionlog.MaxURLActions {
			truncated = len(entries) - actionlog.MaxURLActions
			entries = entries[:actionlog.MaxURLActions]
			notes = append(notes, fmt.Sprintf("the playground keeps only the earliest %d actions after sorting", actionlog.MaxURLActions))
		}

		dropped := make([]DroppedEntry, len(droppedRaw))
		for i, d := range droppedRaw {
			dropped[i] = DroppedEntry{Entry: d.Raw, Reason: d.Reason}
		}
		canonical := ""
		if len(entries) > 0 {
			canonical, err = actionlog.Encode(entries)
			if err != nil {
				// The playground loads these actions; only this codec's stricter
				// generator rules (e.g. no "." in a produce topic, which the
				// playground's own multi-region topics carry) refuse to write them
				// back. Report that rather than failing the whole preview.
				canonical = ""
				notes = append(notes, fmt.Sprintf("no canonicalEncoding: the surviving actions decode, but this codec's generator rules refuse to re-encode them (%v)", err))
			}
		}

		return nil, ValidateActionsOutput{
			Entries:              fromEntries(entries),
			KeptCount:            len(entries),
			DroppedCount:         len(dropped),
			Dropped:              dropped,
			TruncatedCount:       truncated,
			Compressed:           compressed,
			PlainLength:          len(plain),
			CompressionThreshold: simurl.CompressionThreshold,
			MaxURLActions:        actionlog.MaxURLActions,
			CanonicalEncoding:    canonical,
			Notes:                notes,
		}, nil
	}
}
