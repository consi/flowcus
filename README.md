# Flowcus

High-performance NetFlow/IPFIX flow collector with columnar storage and built-in query engine. Single binary, zero external dependencies.

![Flowcus](screenshot.jpg)

Collects NetFlow (RFC 3954) v5/v9 and IPFIX (RFC 7011) over UDP/TCP, stores flows in a compressed columnar format with automatic compaction, and serves a web UI for real-time analysis.

## Features

- **NetFlow v5/v9 + IPFIX collection** — UDP and TCP listeners, 200+ IANA IEs + 9 vendor registries (Cisco, Juniper, Palo Alto, VMware, Fortinet, ntop, Nokia, Huawei, Barracuda)
- **Columnar storage** — Time-partitioned, generation-based merge compaction, automatic codec selection (Delta, DeltaDelta, GCD), CRC32-C integrity on all formats, ZSTD compressed
- **Query engine** — FQL query language with typed AST, bloom filter point lookups, granule mark seeking
- **Embedded web UI** — React frontend compiled into the binary, no separate web server needed
- **Single binary** — All components embedded, deploy by copying one file

## Quick Start

```bash
# Run with defaults (HTTP :2137, IPFIX :4739/udp)
./flowcus

# Or with Docker
docker run -p 2137:2137 -p 4739:4739/udp ghcr.io/consi/flowcus:latest
```

Open `http://localhost:2137` for the web UI.

#### MikroTik RouterOS Configuration Example

```routeros
/ip traffic-flow
set cache-entries=1k enabled=yes interfaces=ether1-wan
/ip traffic-flow ipfix
set nat-events=yes
/ip traffic-flow target
add dst-address=192.168.1.100 port=4739 src-address=192.168.1.1 version=ipfix
```

Replace `192.168.1.100` with your Flowcus server IP, `192.168.1.1` with the router's address, and `ether1-wan` with your WAN interface name.

## Installation

**Binary** — download from [Releases](https://github.com/consi/flowcus/releases)

**Debian/Ubuntu:**
```bash
sudo dpkg -i flowcus_*.deb
sudo systemctl enable --now flowcus
```

**Docker:**
```bash
docker run -d \
  -p 2137:2137 \
  -p 4739:4739/udp \
  -v flowcus-data:/data/storage \
  ghcr.io/consi/flowcus:latest
```

## Configuration

Use WebUI to configure app. Settings are stored with flow data in `flowcus.settings`


## FQL Query Examples

Flowcus Query Language (FQL) lets you filter, select, aggregate, and sort flow records directly in the web UI. Enter a query in the **FQL** mode and click **Execute**. If you omit the time range, FQL uses the default `last 1h`.

### Filter by IP address

Match traffic where an address appears as either the source or destination:

```fql
last 1h | where host 192.168.1.10
```

The `host` shorthand is equivalent to `src 192.168.1.10 or dst 192.168.1.10`. It also accepts CIDR ranges:

```fql
last 24h | where host 192.168.1.0/24
```

To match only one direction, use `src` or `dst`:

```fql
last 1h | where src 10.0.0.0/8 and dst 192.168.1.10
```

### Filter by port and protocol

Match HTTPS traffic involving destination port 443:

```fql
last 1h | where proto tcp and dport 443
```

Match either HTTP or HTTPS destination traffic:

```fql
last 1h | where dport 80 or dport 443
```

The `port` field matches either source or destination port; `sport` and `dport` select a specific direction.

### Combine filters

FQL supports `and`, `or`, and `not`:

```fql
last 6h | where host 10.20.0.15 and proto tcp and not dport 22
```

### Filter by counters

Numeric fields can be compared using `=`, `!=`, `>`, `>=`, `<`, and `<=`:

```fql
last 1h | where bytes > 1M
```

### Aggregate traffic

Group flows by endpoints and protocol, then calculate total bytes, packets, and flow count:

```fql
last 24h | group by src, dst, sport, dport, proto | sum(bytes), sum(packets), count()
```

### Select fields

Return selected fields from matching flows:

```fql
last 1h | where proto udp | select src, dst, sport, dport, bytes
```

### Limit results

Limit the number of returned rows:

```fql
last 1h | where host 192.168.1.10 | limit 100
```

## Development

Requires: Rust 1.85+, Node 22+, [just](https://github.com/casey/just)

```bash
just dev            # Full stack (Vite HMR + Rust backend)
just test           # Unit + integration + E2E tests
just build          # Production release build
just check          # Format + lint + test
```

## License

[Apache-2.0](LICENSE)
