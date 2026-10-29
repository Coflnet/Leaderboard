# Leaderboard
Large scale leaderboard stored in cassandra.

## Architecture
Each leaderboard is split into blocks of 1000 entries called buckets.  
Buckets are indexed in acending order by their score.  
Eg. the biggest score in the board is the first in the first bucket.
The top ten are 0-10 in bucket 0.
This grouping allows for fast insertion and selection of entries.

## TLS and readiness

TLS is opt-in. `CASSANDRA:TLS:{CA_CERT_PATH,CERT_PATH,KEY_PATH}` uses Coflnet.Core's
PEM support; set `SERVER_NAME` when the server certificate identifies a DNS name
(or a legacy common name) rather than the discovered endpoint IP.

`REDIS:TLS` uses the same three file keys plus required `HOST`, optional `PORT`
(default `6380`) and optional `SERVER_NAME` (default `HOST`). The existing
`REDIS_HOST` still supplies Redis username, password and connection options.

`HTTPS:TLS` uses the same three file keys for the server certificate. It adds
HTTPS on port `8443` and retains HTTP on `8000`. Client certificates are requested;
clients presenting none remain accepted during migration, while presented
certificates must validate against the configured roots with client purpose.
Set `HTTPS:TLS:REQUIRE_CLIENT_CERTIFICATE=true` to reject HTTPS clients that
present no certificate; the default is `false`. Presented certificates always
receive strict validation. This flag does not change the HTTP listener.

Use fullchain PEM certificate files and an overlapping root-only trust bundle.
New connections reload projected certificate/key/chain files. Cassandra's older
TLS API additionally needs a writable, private, ephemeral `HOME` for public
intermediate certificates in the workload user's CA store; no machine/root trust
store is changed. Keep existing password authentication configured.

`GET /health/ready` is available on both listeners and returns `200` only after
Cassandra's read-only `SELECT key FROM system.local` and Redis `PING` succeed.
Dependency failures return `503` without exposing connection or credential data.

The Docker build runs tests without external services using
`dotnet test --filter "TestCategory!=Integration"`. CI separately runs the
`Integration` category against a digest-pinned official Cassandra 5 service;
container publication depends on that job passing. To run the business tests
locally, start a disposable Cassandra instance on `127.0.0.1:9042` and run
`dotnet test --filter "TestCategory=Integration"`.
