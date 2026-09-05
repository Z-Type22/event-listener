# event-listener

> A service for receiving EVM smart-contract events and publishing them to Kafka.

The service connects to an EVM node over WebSocket RPC, listens for events emitted by configured smart contracts, and publishes the received events to Kafka. Contract ABIs and runtime configuration are provided separately.

---

## Structure

```
event-listener/       # EVM contract event listener
├── cmd/listener/     # Entry point
├── config/local.yaml # Local configuration
├── internal/         # Core
└── tools/            # Contract ABI files
.env.example          # Environment variables example
.gitignore            # Ignored local JSON and PEM files
README.md             # Project documentation
```

## Requirements

- Go 1.26.3;
- Apache Kafka;
- An EVM node with WebSocket RPC access`;
- contract ABI files.
