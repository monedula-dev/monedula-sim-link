# monedula-sim-link

[![CI](https://github.com/monedula-dev/monedula-sim-link/actions/workflows/ci.yml/badge.svg)](https://github.com/monedula-dev/monedula-sim-link/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/monedula-dev/monedula-sim-link)](https://github.com/monedula-dev/monedula-sim-link/releases)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A read-only Go CLI that turns a real Kafka cluster into a shareable [Kafka Simulator](https://monedula.dev/kafka-simulator/) link, with an MCP server for AI agents.

**Documentation:** [monedula.dev/flock/docs/sim-link](https://monedula.dev/flock/docs/sim-link/)

- [See your cluster in the simulator](https://monedula.dev/flock/docs/sim-link/tutorials/see-your-cluster-in-the-simulator/): from install to your first link
- [The read-only guarantee](https://monedula.dev/flock/docs/sim-link/concepts/read-only-guarantee/): every request the tool sends, and the tests that prove none of them writes
- [`connect` reference](https://monedula.dev/flock/docs/sim-link/reference/cli/connect/): every flag and exit code
- [Use the MCP server](https://monedula.dev/flock/docs/sim-link/how-to/use-the-mcp-server/) and its [tools](https://monedula.dev/flock/docs/sim-link/reference/mcp-tools/)

## Install

```bash
go install github.com/monedula-dev/monedula-sim-link/cmd/monedula-sim-link@latest
```

Prebuilt binaries for Linux, macOS and Windows are on the [releases page](https://github.com/monedula-dev/monedula-sim-link/releases).

## Try it

Snapshot two topics of a local cluster and print the playground link that shows them:

```bash
monedula-sim-link connect --brokers localhost:9092 --topics orders,payments
```

Add `--dry-run` to see the cluster shape, the real-to-simulator name tables and the decoded actions before the URL. Add `--producers` to also show some of the writers: it reads the idempotent and transactional producers (DescribeProducers) whose last write to the selected topics falls in the last 15 minutes (`--producers-window` changes that), and adds up to four of them to the link, named `pid-<producerId>`. It is not a list of every writer: a producer with `enable.idempotence=false` and no transaction has no producer id and never appears, the time compared is the record timestamp of its last batch (the producing client's clock on CreateTime topics, the broker's on LogAppendTime topics, so event-time or historical timestamps can fall outside the window), and brokers keep producer state only for `producer.id.expiration.ms` (24 hours by default), so a longer window shows nothing extra. It is off by default because it needs READ on each topic and Kafka 2.8 or newer; without it no producer is read. [Connect to a secured cluster](https://monedula.dev/flock/docs/sim-link/how-to/connect-to-a-secured-cluster/) covers TLS, mTLS and SASL (PLAIN and SCRAM).

## Read-only

`connect` sends only read requests: ApiVersions, Metadata, ListOffsets, ListGroups, FindCoordinator (the client's lookup of a group's coordinator for DescribeGroups and OffsetFetch), DescribeGroups, OffsetFetch and DescribeConfigs, and DescribeProducers only when you pass `--producers`. Metadata goes out with `AllowAutoTopicCreation=false`, so looking up a topic never creates it. It joins no consumer group and commits no offset. The whole client is in [`snapshot/kafka.go`](snapshot/kafka.go), plus one more ApiVersions request in [`snapshot/nisshi.go`](snapshot/nisshi.go), so the guarantee can be audited in two files.

`connect` refuses a [Nisshi](https://github.com/nisshi-io/solace-nisshi) cluster (formerly Tansu). Every Nisshi broker reports itself as node 111, so a snapshot cannot count the brokers. When Metadata lists that single broker 111, the tool sends one more ApiVersions request: Nisshi offers no CreatePartitions, while a Kafka broker with `node.id` 111 does. For Nisshi it stops with an error that points at the MCP tool `build_playground_url` and its `nisshi-3b` preset.

## MCP server

`monedula-sim-link mcp` serves the Model Context Protocol over stdio, so Claude Code, Claude Desktop or another MCP client can build links: scenario deep links, free-play sessions from a description, and a live cluster snapshotted read-only. A free-play session can include a Schema Registry and, as a v2.2 preview, its failures: SR instances per DC and the `kill_sr`, `restart_sr`, `sr_failover`, `restart_producer` and `set_sr_eligibility` actions. From v2.2 it can also run on a diskless implementation (`inkless-3az`, `kafscale-3b` on KafScale 2.0, `automq-3az`), stop and start its PostgreSQL or etcd, pause and resume a KafScale broker, and stop, slow and start its object storage ([docs/mapping.md](docs/mapping.md)). From simulator v2.3 it also builds its three diskless vendor clusters and opens their scenarios: WarpStream (`warpstream-3az`: stateless Agents, a hosted control plane it can stop and start; scenarios 10.1.1-10.1.7), Redpanda Cloud Topics (`redpanda-3az`: every topic a cloud topic at its own replication factor; scenarios 11.1.1-11.1.5) and StreamNative Ursa for Kafka (`ursa-3az`: a diskless or disk choice per topic, Oxia-assigned offsets; scenarios 13.1.1-13.1.5). From the same release it builds Nisshi, formerly Tansu (`nisshi-3b`: brokers that each answer as node 111 over a PostgreSQL or S3 storage engine; scenarios 12.1.1-12.1.7). From simulator v3.0 it also builds the Streamhouse cluster (`streamhouse`: Kafka Connect and an Apache Iceberg sink), with its sink settings, Iceberg table operations and Connect worker and connector restarts. From simulator v3.1 it can add the Flink job `orders-totals` to that cluster (`shape.flinkJob`, off unless set). A Streamhouse link always carries its `size` (`3x3x3xxxxxxxxxxxxxxx1` without the job), because from v3.1 the playground opens a Streamhouse link without `size` with the Flink job running. In Claude Code:

```bash
claude mcp add monedula-sim-link -- monedula-sim-link mcp
```

The model that drives an MCP client picks the tool arguments, and text it reads can steer it. So credentials stay with the server, set where you register it:

- `--ca-cert`, `--client-cert` and `--client-key` are flags of `mcp`, never tool arguments, and turn TLS on for every `cluster_to_url` call.
- `--allowed-brokers host:port,...` limits `cluster_to_url` to those bootstrap brokers. The client certificate needs it, and the `MONEDULA_SIM_LINK_PASSWORD` password is only sent to brokers on it.

```bash
claude mcp add monedula-sim-link -e MONEDULA_SIM_LINK_PASSWORD=... -- \
  monedula-sim-link mcp --ca-cert /path/ca.pem --allowed-brokers kafka-1:9093,kafka-2:9093
```

## Building and testing

With Go 1.26 or newer:

```bash
git clone https://github.com/monedula-dev/monedula-sim-link.git
cd monedula-sim-link
go build ./cmd/monedula-sim-link
go test ./...
```

`go test ./...` needs no Kafka: the integration tests run against an in-process fake cluster (franz-go's `kfake`). [`e2e/`](e2e/) runs the same pipeline against a real three-node KRaft cluster in Docker with `e2e/run.sh`, and checks that nothing on the cluster changed. CI runs it against Apache Kafka 4.3.1 and 3.9.2, Confluent Platform 8.3.2 and 7.9.10, and Confluent Server 8.3.2.

## Contributing

Report bugs and request features in [GitHub issues](https://github.com/monedula-dev/monedula-sim-link/issues).

## License

monedula-sim-link is licensed under the Apache License 2.0; see [LICENSE](LICENSE).

Apache Kafka, Kafka and the Kafka logo are trademarks of The Apache Software Foundation. monedula-sim-link is an independent project that works with Kafka clusters; it is not affiliated with, endorsed by or sponsored by the ASF.
