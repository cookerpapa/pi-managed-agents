# 17. Read one level of the agent directory at a time

Accepted 2026-12-24. Revises discovery in [decision 2](0002-platform-turn-admission.md).

Keep the family as the mail and delegation boundary. A tree records creation, names and the scope of history retirement. The question of collaboration between independent roots is tracked in [#56](https://github.com/cookerpapa/pi-managed-agents/issues/56). This change grants no cross-family access.

`list_agents` defaults to the caller's direct children. Resolve an explicit parent using the same addresses as mail. Check the live caller and ownership in the same SQL statement. Read siblings in immutable name order using the existing unique index. Skip retired members before counting the page. A cursor is an exclusive lower bound in one directory. A concurrent insert before it becomes visible on refresh.

The browser starts with roots and the selected path. Request a page only for an expanded parent. A family notification invalidates the visible view. Keep links, search, deletion scope and local drafts independent of which rows are expanded. A partial tree cannot prove that a Session disappeared. Keep the full inventory API for callers explicitly requesting it.

Ship the new directory endpoint with the web assets and drain Workers before replacing the tool definition. No database migration or new writer. Rollback restores the previous client, account service and Worker after draining.
