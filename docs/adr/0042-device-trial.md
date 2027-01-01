# 42. Try an outbound Debian device alongside a managed workspace

Experiment, 2027-01-01. Limited to the opt-in integration fixture. No production listener, migration or change to normal Workers.

A managed Session can discover its default workspace and a named Debian device. Keep the workspace snapshot and the four existing tools unchanged. Require an explicit device ID on a separate tool. Test just two operations, printing the isolated working directory and reading one explicitly shared text file. A command waiting for a disconnected peer must never move to another connection or to the default sandbox.

A trial operator grants one tenant, member, Session and workspace access in memory. Only the device initiates a WebSocket to the loopback receiver, using a single-use ticket supplied outside Pi. Accept no URLs, commands, paths or reply addresses from the model on this channel. Pin each call to one connection. Revocation closes access. Chat Stop prevents new admissions but cannot withdraw a read already sent. A new connection requires fresh pairing. A fresh receiver has no grants.

Use the existing Pi tool memo, remote admission, terminal reply and Worker handoff paths. Record the device and connection in the command digest. Only the admission winner can send. No operation replay after a lost reply. Waiting for a reply must not hold a database connection. This trial measures behavior, not the cost of replacing the faster sandbox path.

## Alternatives and limits

- [OpenSSH remote forwarding](https://man.openbsd.org/ssh.1) would introduce accounts, key management and forwarded endpoints. [MCP](https://modelcontextprotocol.io/specification/latest/basic/transports) supports client-launched stdio and remote HTTP. Our [MCP adapter](0005-mcp.md) intentionally requires public HTTPS. Keep those restrictions. Neither choice needs a new broker.
- Reuse [ws 8.23.1](https://github.com/websockets/ws/releases/tag/8.23.1) (MIT) for bounded messages and connection loss. This loopback-only test does not authorize a network deployment. Remote deployment needs server authentication, encrypted transport and enrollment/revocation that survive restart.
- Use [Bubblewrap 0.12.0](https://github.com/containers/bubblewrap/releases/tag/v0.12.0) (LGPL-2.1-or-later) on Debian 13 amd64 with isolated namespaces and a read-only file grant. The child runs our [Rust Guest and Pi Env 1.10.0](0021-resident-guest.md). No local network, host home, control credentials or unrestricted shell. This shares the host kernel. Fail closed when isolation is unavailable.

Run against disposable accounts, files and databases. Closing the fixture terminates the client and receiver. Removing the experiment requires no platform state conversion.
