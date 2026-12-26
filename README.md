# DCB HTTP API for Axon Server

A gateway that offers the [DCB HTTP API](https://github.com/dcb-events/dcb-http-api) in front of [Axon Server](https://www.axoniq.io/server).

> **Draft.** It implements version 0.1 of the specification, which may still change.

## Quick start

Building needs a Rust toolchain and a C compiler. Axon Server takes about half a minute to start.

```bash
docker run --rm -d -p 127.0.0.1:8124:8124 -e AXONIQ_AXONSERVER_STANDALONE_DCB=true axoniq/axonserver:2026.2.0
cargo run --release -- --allow-append
```

It listens on `http://127.0.0.1:8080`:

```bash
curl http://127.0.0.1:8080/append --json '{"events": [{"type": "CourseDefined", "tags": ["course:c1"], "data": "{}"}]}'
curl http://127.0.0.1:8080/read --json '{"backwards": true, "limit": 10}'
```

Without `--allow-append` the gateway only reads.

The context has to be a DCB context. The variable above makes `default` one. Axon Server is commercial software with terms and a licence of its own.

## Options

| Option | Environment variable | Default | |
| --- | --- | --- | --- |
| `--axonserver` | `DCB_HTTP_AXONSERVER_URL` | `http://127.0.0.1:8124` | Where Axon Server listens for gRPC, `https://` for TLS |
| `--axonserver-context` | `DCB_HTTP_AXONSERVER_CONTEXT` | `default` | Context with the events |
| `--axonserver-token` | `DCB_HTTP_AXONSERVER_TOKEN` | | Access token, if access control is on. Prefer the variable. |
| `--axonserver-ca` | `DCB_HTTP_AXONSERVER_CA` | those the system trusts | PEM file of the authority that signed Axon Server's certificate |
| `--axonserver-timeout` | `DCB_HTTP_AXONSERVER_TIMEOUT` | `10` | Seconds to wait for an answer of Axon Server |

The [options of every gateway](https://github.com/dcb-events/dcb-http-api/tree/main/gateway#options-of-every-gateway) apply, too, such as `--listen` and `--token`.

## Security

The API exposes every event in the context. Before you listen on anything but the loopback interface, set a token and put a reverse proxy with TLS in front, because the gateway itself speaks plain HTTP only.

## How Axon Server's events are mapped

- **Position:** Axon Server's sequence plus one, because the API has no position 0.
- **Type:** the name of the event. Its version is not exposed.
- **Tags:** `course:c1` is the tag with the key `course` and the value `c1`, as Axon Framework writes them. The first colon separates them. A tag without a colon is a key with an empty value, so a tag that ends with its only colon, such as `course:`, is rejected with `400`. Axon Server keeps a repeated tag once.
- **`id`:** Axon Server's identifier. An event appended without gets a UUID.
- **`contentType`:** kept in Axon Server's metadata under the key `content-type`, because there is no field for it. Clients therefore cannot use that key in `metadata`.
- **`recordedAt`:** the event's timestamp. The gateway sets it when it appends. Other clients set their own, so it need not grow with the position.
- **Size:** an append can take up to about 4 MiB. Larger ones are rejected with `413`.
- **Pages:** 100 events by default and at most 1000, fewer if they are large.

What Axon Server does not do by itself, the gateway makes up for:

- **Tags of events that are read** take one more call for each event. The gateway makes up to 64 of them at a time.
- **Reading backwards** reads ranges forwards, from the last to the first, which get larger until the page is full. If few events match, that takes several calls.
- **Repeated appends** are recognised by comparing the ids of the events that made the condition fail.

The gateway talks to the one node it is given. It has not been tried with a cluster.

## Docker

Every [release](https://github.com/bwaidelich/dcb-http-api-axonserver/releases) is published as an image for x86-64 and ARM:

```bash
docker run --rm -p 127.0.0.1:8080:8080 \
  -e DCB_HTTP_AXONSERVER_URL=http://host.docker.internal:8124 ghcr.io/bwaidelich/dcb-http-api-axonserver
```

On Linux, add `--add-host host.docker.internal:host-gateway` and let Axon Server listen on an address the container can reach.

To build it yourself, run `docker build -t dcb-http-api-axonserver .`. The licences of everything in the image are in `/usr/share/doc/dcb-http-api-axonserver`.

## Development

The conformance tests of the specification cover the gateway. Run them against a context whose events do not matter:

```bash
cargo run -- --allow-append &
node ../dcb-http-api/conformance/src/cli.js http://127.0.0.1:8080
```

The CI runs them against the Docker image, at the commit of the specification that `.github/workflows/ci.yml` names.

To release a version, set it in `Cargo.toml` and `Cargo.lock`, and publish a GitHub release with the tag `v` and that version, such as `v0.1.0`. A workflow then builds the image.

## Licence

[MIT](LICENSE), except for the files in [`proto`](proto), which are Axoniq's and under the Apache License 2.0. Newer versions of them are not, so do not update them.
