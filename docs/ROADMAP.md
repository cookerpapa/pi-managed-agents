# Roadmap

The next milestone is a reproducible [multi-host capacity test](https://github.com/cookerpapa/pi-managed-agents/issues/55). Separate the write path from the full agent loop, measure each under sustained load, then inject failures at a stable rate.

The [single-host measurements](performance/tool-trace-and-soak.md) provide the baseline. Publish hardware, topology, active concurrency and latency alongside any capacity claim. Use the [backlog](BACKLOG.md) to track the open questions.

[Swarm experiments](https://github.com/cookerpapa/pi-managed-agents/issues/56) will study whether independently managed families can improve on single-agent and independent attempts under equal budgets. This is a research proposal. The runtime currently scopes delegation and mail to one family.
