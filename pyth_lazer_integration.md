# Pyth Lazer Agent: Integration Guide

### Introduction

This guide provides comprehensive documentation for third-party developers integrating with the Pyth Lazer Agent. The Pyth Lazer Agent acts as a middleware service that enables publishers to submit price feeds to the Pyth Lazer network with automatic batching, signing, and transaction management.

Additional References:

GitHub Repository: <https://crates.io/crates/pyth-lazer-agent/0.9.0>

Pyth Lazer Protocol: [pyth-crosschain/lazer](https://github.com/pyth-network/pyth-crosschain/tree/main/lazer)

Publisher SDK: [pyth-lazer-publisher-sdk](https://github.com/pyth-network/pyth-crosschain/tree/main/lazer/publisher_sdk)

If you have any questions, please contact Douro Labs through your designated communication channel.

### Agent Architecture

The Pyth Lazer Agent serves as a crucial middleware component between price feed publishers and the Pyth Lazer network:

Publishers connect to Pyth Lazer Agent via WebSocket using JSON-RPC API

Pyth Lazer Agent receives price updates, batches them according to configured intervals, signs transactions using Ed25519 cryptography, and forwards them to Lazer relayers. Additionally it provides feed information including symbols, asset types, and configuration details via the Metadata Service.

Lazer Relayers receive signed transaction batches and submit them to the Pyth Lazer network

Pyth Lazer Agent handles automatic retry logic, connection management, and provides health check endpoints for monitoring.

### Setting up and running Pyth Lazer Agent

#### Install using Cargo

```bash
# Download the cargo package
cargo install pyth-lazer-agent

# Add .cargo/bin to PATH
export PATH="$PATH:~/.cargo/bin"
# Run Pyth Lazer Agent
pyth-lazer-agent --help
```

#### Building from Source

```bash
# Clone the repository
git clone <https://github.com/pyth-network/pyth-crosschain.git>
cd pyth-crosschain/apps/pyth-lazer-agent

# Build the binary
cargo build --release

# Run Pyth Lazer Agent
./target/release/pyth-lazer-agent --config /path/to/your/config.toml
```

#### Using Pre-built Images

```bash
# Pull the latest image from GitHub Container Registry
docker pull ghcr.io/pyth-network/pyth-lazer-agent:latest

# Run with mounted config
docker run -d \\
  --name pyth-lazer-agent \\
  -p 8910:8910 \\
  -v /path/to/config:/config \\
  -v /path/to/keypair.json:/keypair.json \\
  ghcr.io/pyth-network/pyth-lazer-agent:latest \\
  --config /config/config.toml
```

#### Kubernetes Deployment

For Kubernetes deployments, we recommend running the Pyth Lazer Agent as a sidecar container alongside your main publisher application.

### Configuring Pyth Lazer Agent

#### Environments

Pyth Lazer has two environments: Staging and Production.

Publishers only need to publish to Lazer Production, eliminating the need to have multiple configurations.

Lazer Staging is an internal environment used by Douro Labs. Any publishers currently publishing to Lazer Staging will be migrated to Lazer Production.

By registering a keypair, you will be able to publish directly to feeds in Production for testing purposes without affecting the quality of the feeds.

To be included in the aggregate price calculation, Douro Labs will need to permission your key per feed; said permissions will be based on uptime and data quality.

#### Configuration File

Pyth Lazer Agent uses TOML configuration files with the following structure:

```toml
# Required: WebSocket URLs for Lazer Production relayers
relayer_urls = [
"wss://relayer-0.pyth-lazer.dourolabs.app/v1/transaction",
"wss://relayer-1.pyth-lazer.dourolabs.app/v1/transaction"
]
# Required: Path to Ed25519 keypair file for signing transactions
publish_keypair_path = "/path/to/keypair.json"
# Required: Local address and port for Pyth Lazer Agent to listen on
listen_address = "0.0.0.0:8910"
# Required: Interval for batching and sending transactions
publish_interval_duration = "25ms"
# Required: Enables deduplication of updates
enable_update_deduplication = true
# Required: Sets TTL for deduplication across transactions
update_deduplication_ttl = "500ms"
# Optional: Custom history service URL for metadata retrieval
history_service_url = "<https://history.pyth-lazer.dourolabs.app/history/v1/symbols>"
```

A sample config file is available within the [Pyth Lazer Agent GitHub](https://github.com/pyth-network/pyth-crosschain/blob/main/apps/pyth-lazer-agent/config/config.toml).

#### Parameters

| Parameter | Type | Required | Description |
| --- | --- | --- | --- |
| `relayer_urls` | Array of URLs | Yes | WebSocket endpoints for Pyth Lazer relayers |
| `publish_keypair_path` | String (Path) | Yes | File path to Ed25519 keypair for transaction signing |
| `listen_address` | String (SocketAddr) | Yes | Local bind address (IP:Port) for incoming connections |
| `publish_interval_duration` | String (Duration) | Yes | Batching interval (e.g., "25ms", "100ms", "1s") |
| `enable_update_deduplication` | Bool | Yes | Enables deduplication. Should always be true unless instructed to be false |
| `update_deduplication_ttl` | String (Duration) | Yes | Sets the TTL for deduplication across transactions. |
| `history_service_url` | String (URL) | No | Custom metadata service endpoint |

The `/v1/publisher` and `/v2/publisher` paths are not supported by Pyth Lazer Agent and must not be used.

#### Logging

You can also configure Pyth Lazer Agent logging level using the `RUST_LOG=<level>` environment variable. The valid level values are, from least verbose to most: `error`, `warn`, `info` (default), `debug`, and `trace`.

You may also change the format in which logs are displayed by passing `--log-format <format>` to the process. Possible values: `json` (default), `compact` , and `pretty` .

#### Environment Variable Override

Configuration can be overridden using environment variables with the prefix `LAZER_AGENT__`:

```bash
export LAZER_AGENT__LISTEN_ADDRESS="127.0.0.1:9000"
export LAZER_AGENT__PUBLISH_INTERVAL_DURATION="50ms"
export LAZER_AGENT__AUTHORIZATION_TOKEN="new_token"
```

### Keypair Guidance

#### Generation

The Pyth Lazer Agent requires an Ed25519 keypair for signing transactions.

Existing keypairs from Core may be used in Lazer as they match the required specifications. When onboarding to Pyth Lazer, confirm with Douro Labs if your preference is to reuse the same keypairs or to generate new ones.

To generate a compatible keypair, use Solana CLI tools, as follows:

```bash
# Generate a new keypair
solana-keygen new -o /path/to/keypair.json

# Extract the public key for registration with Douro Labs
solana-keygen pubkey /path/to/keypair.json
```

#### Security

Backup keypairs to prevent data loss

Never commit keypairs to version control systems

Store keypairs securely with appropriate file permissions (600), as follows:

```bash
# Set secure permissions
chmod 600 /path/to/keypair.json

# Verify permissions
ls -la /path/to/keypair.json
```

#### Registration

Share your public key with Douro Labs before starting Pyth Lazer Agent, through your designated communication channel, so it may be registered.

### Communicating with Pyth Lazer Agent using JSON-RPC API

Connect to the WebSocket endpoint at `/v1/jrpc` for the JSON-RPC 2.0 interface.

For complete API documentation including detailed schemas, error codes, and additional examples, see the [Publisher Guide: Pyth Lazer Agent JSON-RPC API](https://pyth-network.notion.site/Publisher-Guide-Pyth-Lazer-Agent-JSON-RPC-API-2302eecaaac980978c82e08a17733736).

#### Publishing Price Updates

Send price or funding rate updates using the `push_update` method:

Standard Request (with acknowledgment):

```json
{
"jsonrpc": "2.0",
"method": "push_update",
"params": {
"feed_id": 1,
"source_timestamp": 1640995200000000,
"update": {
"type": "price",
"price": 50000000000,
"best_bid_price": 49999000000,
"best_ask_price": 50001000000,
"trading_status": "open",
"market_session": "regular"
}
},
"id": 1
}
```

Standard Response:

```json
{
"jsonrpc": "2.0",
"result": "success",
"id": 1
}
```

Notification Request (no acknowledgment):

To reduce WebSocket contention, you can omit the `id` field to send updates as notifications. Pyth Lazer Agent will not send acknowledgments for successful updates, but errors will still be returned.

```json
{
"jsonrpc": "2.0",
"method": "push_update",
"params": {
"feed_id": 1,
"source_timestamp": 1640995200000000,
"update": {
"type": "price",
"price": 50000000000,
"best_bid_price": 49999000000,
"best_ask_price": 50001000000,
"trading_status": "open",
"market_session": "regular"
}
}
}
```

No response for successful notifications - Pyth Lazer Agent will not send any acknowledgment for successful updates when `id` is omitted.

#### Publishing Funding Rate Information

You can use `push_update` method to submit funding rate updates as well. You can supply both the funding rate (via the `rate` parameter) and the funding interval (via the `funding_rate_interval` parameter in a human-readable format).

Example request:

```json
{
"jsonrpc": "2.0",
"method": "push_update",
"params": {
"feed_id": 1,
"source_timestamp": 124214124124,
"update": {
"type": "funding_rate",
"price": 1234567890,
"rate": 1234567891,
"funding_rate_interval": "8h"
}
}
}
```

#### Publishing Batch Price Updates

Available since v0.5.1

Standard Request (with acknowledgment):

```json
{
"jsonrpc": "2.0",
"method": "push_updates",
"params": [
{
"feed_id": 1,
"source_timestamp": 1640995200000000,
"update": {
"type": "price",
"price": 50000000000,
"best_bid_price": 49999000000,
"best_ask_price": 50001000000,
"trading_status": "open",
"market_session": "regular"
}
},
{
"feed_id": 1,
"source_timestamp": 1640995200000000,
"update": {
"type": "price",
"price": 50000000000,
"best_bid_price": 49999000000,
"best_ask_price": 50001000000,
"trading_status": "open",
"market_session": "regular"
}
}
],
"id": 1
}
```

Standard Response:

```json
{
"jsonrpc": "2.0",
"result": "success",
"id": 1
}
```

#### Retrieving Metadata

Get information about available price feeds using the `get_metadata` method. Note: The `get_metadata` method requires an `id` field and cannot be used as a notification.

Request Example:

```json
{
"jsonrpc": "2.0",
"method": "get_metadata",
"params": {
"names": ["BTC/USD"],
"asset_types": ["crypto"]
},
"id": 2
}
```

Response Example:

```json
{
"jsonrpc": "2.0",
"result": [
{
"pyth_lazer_id": 1,
"name": "BTC/USD",
"symbol": "BTCUSD",
"description": "Bitcoin vs US Dollar",
"asset_type": "crypto",
"exponent": -8,
"cmc_id": 1,
"funding_rate_interval": "8h",
"min_publishers": 3,
"min_channel": "fixed_rate",
"state": "stable",
"hermes_id": "e62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43",
"quote_currency": "USD"
}
],
"id": 2
}
```

#### Error Handling

Pyth Lazer Agent returns standard JSON-RPC 2.0 error responses. Error responses will always be returned, even for notification requests that omit the `id` field.

Error Response Example:

```json
{
"jsonrpc": "2.0",
"error": {
"code": -32603,
"message": "Internal error",
"data": "Additional error details"
},
"id": 1
}
```

Error Response for Notifications (no id):

When an error occurs for a notification request (without `id`), the error response will have `id: null`:

```json
{
"jsonrpc": "2.0",
"error": {
"code": -32700,
"message": "Parse error",
"data": "Invalid JSON format"
},
"id": null
}
```

Send Update Error with Original Data:

For `push_update` errors, Pyth Lazer Agent now includes the original update data to help with error correlation:

```json
{
"jsonrpc": "2.0",
"error": {
"code": -32000,
"message": "Internal error",
"data": {
"feed_id": 1,
"source_timestamp": 1640995200000000,
"update": {
"type": "price",
"price": 50000000000,
"best_bid_price": 49999000000,
"best_ask_price": 50001000000,
"trading_status": "open",
"market_session": "regular"
}
}
},
"id": null
}
```

Common error codes:

`-32700`: Parse error (malformed JSON)

`-32603`: Internal error (processing failure)

`-32000`: Send update error (includes original update data)

#### Health Check Endpoints

Pyth Lazer Agent provides HTTP endpoints for monitoring:

Readiness: `GET /ready` - Returns 200 when ready to accept connections

Liveness: `GET /live` - Returns 200 when the service is running

These endpoints are useful for Kubernetes health checks and general monitoring.

#### Best Practices

Connection Management: Implement automatic reconnection with exponential backoff

Request Correlation: Use unique request IDs for proper response matching when acknowledgments are needed

Error Handling: Handle network failures and implement retry logic

Notification Usage: Use notifications (omit `id`) for high-frequency price updates to reduce WebSocket contention - errors will still be returned with `id: null`

Error Correlation: For notification errors, use the returned update data in the error response to identify which update failed

Keeping Connections Alive: Any agent connection that has not submitted any price updates within a time window (5s at the time of writing) will be dropped by the relayer.

#### 6. Check Your Published Prices

You can verify that your updates are being received and processed correctly by querying the history service endpoint `/v1/publisher_updates`. This endpoint returns only your own updates and is limited to data from the past few days. Use it to confirm that your feed data - especially new fields like `fundingRate` - is being published as expected. For usage examples and parameter details, refer to the [Swagger documentation](https://history.pyth-lazer.dourolabs.app/docs/#/PublisherUpdates/publisher_updates_handler).

For additional support or questions about specific integration scenarios, please contact Douro Labs through your designated communication channel.
