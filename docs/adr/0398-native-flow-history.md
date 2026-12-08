# ADR-0398. Keep retry decisions and the root conversation in native Flow history

The #52 Projector stores the original Pi Task transition for model generation and automatic compaction, including the attempt and the earliest retry time. Worker handoff restores that transition from `pi.native` after the effective seal. Remove the second retry row and its index. The original Flow, commit and ordinal address remains the replay identity. A repeat of that address must have the same payload. A subsequent Task transition has its own native commit.

An independent Flow has one Pi root conversation. Retained history and Fork boundaries identify the source Flow and its message position. Before removing copied conversation columns, verify that every existing assigned conversation in the affected storage is the root. The storage adapter supplies the root number where required by the Pi SDK and rejects writes for another conversation.
