# ADR-0389. Retire built-in GitLab access and interactive workspace entry points

The matched #52 release retires GitLab workspace credential provisioning, project hooks, issue claim/start and note synchronization. Connector design is future work. GitHub App operations remain scoped to GitHub. Existing credentials and user files retain their owners.

Remove browser SSH ticket issuance and interactive workspace terminals. Workspace file browsing, preview, downloads and the Agent's Guest tool execution remain supported independently. Retire deployment routes and clients with their corresponding server endpoints.

The left navigation rail shows up to 20 ordered input marks for the selected visible Flow. Hover or keyboard focus exposes the first 60 characters, with delegated child links at their founding input. Activating the mark jumps to that input. Scrolling the transcript moves the active mark and requests a bounded window around the reading position. Pruning invalidates an old Flow cursor. The reader can return to the parent of a child Session.
