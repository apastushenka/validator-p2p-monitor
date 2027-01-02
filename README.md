# validator-p2p-monitor

Checks that the validators of a Substrate chain take p2p connections at the addresses they
publish through authority discovery, and exports the results as Prometheus metrics.

![Grafana dashboard](monitoring/grafana/dashboard.png)

Polkadot, 2026-12-21.

## How it works

Over the chain's RPC, the monitor reads the current validator set from `Session::Validators` and
the validators' authority discovery keys from `AuthorityDiscovery::Keys`. Through the bootnodes, it
joins the chain's DHT, where the validators publish their addresses. Each validator is checked
about once per interval, 10 minutes by default, with the checks spread evenly across the
interval. A check:

- looks up the validator's authority discovery record in the DHT and verifies its signatures;
- dials the public TCP and WebSocket addresses among the first 16 in the record until a
  connection comes up, and closes it at once. A node takes as many from the record, or 10 before
  polkadot-sdk stable2412, and `--max-addresses-per-record` sets the number;
- takes the best state among the addresses of each IP family.

The states, best first:

- `Reachable`: a connection came up.
- `Unknown`: the dial ended before it could tell anything about the node, for example when the
  monitor's host has no IPv6.
- `WrongPeerId`: a node answered, but with a peer id other than the record's.
- `HandshakeFailed`: TCP connected, but the TLS, WebSocket, Noise or Yamux handshake failed.
- `ConnectionRefused`: nothing listened on the port, or a firewall rejected the connection.
- `ConnectionTimeout`: nothing answered within 10 seconds, for example when a firewall drops the
  connection.
- `HostUnreachable`: a router on the way reported the host unreachable, or a firewall prohibited
  the connection.
- `NoPublicAddresses`: no valid record, or no public TCP address of the family in it. Non-global
  IPs such as 10.0.0.1 or 127.0.0.1 do not count.

A validator that publishes only IPv4 addresses, or a DNS name that resolves only to IPv4, is
`NoPublicAddresses` over IPv6.

The checks only dial out and need no open ports. The monitor's HTTP server with `/health`,
`/health/readiness` and `/validators` listens on port 8080 on all interfaces by default; under
Compose the address comes from `HTTP_ADDRESS`, 127.0.0.1 by default.

## Usage

[.env.example](.env.example) describes the settings and is set up for Paseo. With Docker Compose:

```bash
cp .env.example .env
docker compose up -d
```

With `--profile monitoring`, Compose also starts Prometheus and Grafana with a dashboard:

```bash
docker compose --profile monitoring up -d
```

With `--build`, Compose builds the image from the checkout instead of pulling it.

Grafana listens on 127.0.0.1:3000 by default. Log in as admin with the password from
`GRAFANA_ADMIN_PASSWORD`, which defaults to admin.

Prometheus [raises an alert](monitoring/prometheus/rules.yml) when the monitor stops responding or
finds no DHT records. To send notifications, it needs
[Alertmanager](https://prometheus.io/docs/alerting/latest/configuration/).

Without Docker:

```bash
cargo run --release -- --rpc <URL> --bootnodes <ADDR>...
```

`--help` describes the other flags.

## Metrics

The metrics are at http://127.0.0.1:8615/metrics by default, or at the address from
`METRICS_ADDRESS` under Compose:

- `validator_p2p_validators`: the number of validators in the current set, including those not
  checked yet.
- `validator_p2p_reachability`: the state of each validator's last check, labeled by `account`,
  `family` (`Ipv4` or `Ipv6`) and `state`. A checked validator has a series for every state in
  each family: 1 for the state of its last check, 0 for the others.
- `validator_p2p_peer_info`: the peers that each validator's newest records name, labeled by
  `account`, `peer_id` and `agent_version`, with the value 1. A validator has more than one while
  records without a creation time name different peers, as after a node key change. The agent
  version is what the peer said of itself in the last check, such as the client, its version and the
  node's name. It is empty if the check did not get one.
- `validator_p2p_check_duration_seconds`: a histogram of how long a check took, with the status
  of the validator's record in the `record` label (`Found`, `Invalid`, `NotFound` or `Timeout`).
- `validator_p2p_dial_backoff_addresses`: the number of addresses that failed to answer a dial.
  For one check interval after that, the DHT does not dial them again, but a check does.
- `validator_p2p_dial_filter_skipped_total`: dials skipped before they reach the network, with the
  reason in the `reason` label (`NotGlobal` or `Backoff`).
- `libp2p_*`: libp2p's own metrics of traffic, connections, Kademlia and identify.

## API

`/validators` lists the validators of the current set with their last checks: the status of the
record, as in the `record` label above, the state in each IP family, and in `checked_at` the time
the check ended, in UTC to the second. A validator not checked yet has `null` in all four. Until
the monitor reads the set, the answer is 503.

```json
{
  "validators": [
    {
      "account": "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY",
      "record": "Found",
      "ipv4": "Reachable",
      "ipv6": "NoPublicAddresses",
      "checked_at": "2026-12-16T07:24:48Z"
    }
  ]
}
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.
