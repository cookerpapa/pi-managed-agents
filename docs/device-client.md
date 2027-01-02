# Connect a Debian project or local MCP server

This foreground client connects **outbound** and shares one project folder or [a local MCP service](#local-mcp-over-stdio). It never opens a listener. Pairing identifies the device. Grant the agent family access and enable environment selection for this Session in 设备与审批. Coding Sessions start with selection disabled. Selection resets to cloud on a new Turn. The Agent's normal cloud workspace stays in place.

For native providers that supply their own tools, see the [SDK guide](device-sdk.md) and [Android app](../android/README.md).

## Requirements

Use an unprivileged account on Debian 13 amd64 and Node.js 24 on PATH. Folder and isolated MCP exports also need Bubblewrap 0.12.0 with unprivileged user namespaces enabled. The client uses the Debian system Bash, GNU ls and their shared libraries. If isolation is unavailable, the client exits. Use a private, dedicated project directory with no secrets, mounts or sensitive files. Its contents may be sent to the model and retained in cloud history. **Allowing writes can affect files you open or execute later.** Only share a folder where you trust those changes.

## Pair

1. Open the Agent and choose **设备与审批** in the web app. Create a pairing invitation. Keep the one-time ticket out of chats, shell history and command arguments.
2. Unpack the companion archive into a trusted location outside the shared project, then run the following from the unpacked `pma-device` directory. Replace the endpoint and device ID with the values from your invitation. For a quick test, put a small plain text file in the directory.

```sh
sha256sum -c SHA256SUMS
mkdir -m 700 "$HOME/pma-share"
./pma-device pair --url wss://example.org/v1/device-link --id DEVICE_UUID --directory "$HOME/pma-share"
```

3. Paste the ticket at the terminal prompt. Wait for the client to report a connection. Grant access from the web app. Keep the process in the foreground. Ctrl+C disconnects the device. To reconnect later run `./pma-device run`. Revoking the device or replacing the connection ends this process. After network loss it reconnects automatically with backoff. It never resubmits pending actions.

By default the folder is mounted read-only. To enable edits, append `--writable` at pairing and grant the required access in the web app. A cloud grant cannot override a local read-only mount. For local development only, an endpoint at `ws://127.0.0.1:PORT/v1/device-link` or IPv6 loopback can use cleartext. All other endpoints require WSS. Redirects are disabled.

The device credential is stored in `~/.config/pi-managed-agents/device.json` (0600). Use `--config /absolute/path` on both commands for another file in an owner-controlled directory. Never place it under a shared project. The enrolled endpoint, device, directory identity and write setting are bound together. Changing them requires revoking the old device and pairing again with a new configuration file. The client never overwrites an existing enrollment.

## Optional development mode

Add `--development` when **pairing a new dedicated project** to allow isolated commands, device Skill summaries and binary copies. Combine it with `--writable` for changes. Existing pairings keep their original restrictions. The companion checks the directory owner, permissions and nested mounts again on reconnect and before new mounts. Use a fresh config path for another pairing. Running the client cannot upgrade an enrollment.

This mode also needs Debian system Python 3. Commands can **read every file in the project, including hidden files**, even if the grant is Read Only. Use a clean project without credentials, sockets, external hard links, mount points or sensitive files. A writable command can change any project file, including scripts and Git metadata. Do not execute unreviewed changes on the host. Commands see read-only system binaries and libraries, the client's Node executable, a private temporary directory and the shared project at `/device`. They have no host home, host network, SSH session, admin rights or cloud credentials. This is a shared-kernel boundary with no dedicated CPU, memory or disk quota. Use managed VMs for untrusted tenants.

- Each general `bash` on a selected development device starts a disposable Guest with `access` set to `read` or `write`. The local mount and the current agent grant must both allow writes. Commands have 20 seconds, up to 32 KiB of terminal text, no shared working directory changes or persistent background process. Project files persist.
- To advertise a Skill, put `SKILL.md` under `skills/<name>/` in this project. Use a short lowercase ASCII slug with digits or hyphens, matching a literal `name` and a one-line `description` between frontmatter delimiters. On connection the helper examines up to 128 children, without following links. It advertises up to 12 summaries of at most 160 characters from ordinary single-link files up to 32 KiB. No scripts run during discovery. Reconnect after changing the list.
- `transfer_file` copies between two selected targets, including directly between development devices. Specify both environment IDs and relative paths, including filenames. Parent directories must exist. No overwrite, links on the device or partial publication. A file must fit within 256 MiB and finish within five minutes. The device filesystem must support Linux anonymous temporary files for downloads. Files in use can change as they are read. Use stable sources.
- On a brief network interruption the same running client can deliver an outstanding result to the same gateway. A restart loses that opportunity. Check an unknown outcome before acting again.

## Local MCP over stdio

Use a separate invitation and config for each local server. The client starts one server inside Bubblewrap, reads its tool list and shares the selected tools as a tool-only device. A Session can select that service alongside a computer. It cannot use the service as a file or Shell target.

### Trusted MCP on this computer

Use `--host-mcp` when a server needs the signed-in user's network, files or devices. **Both inspect and pair start the program with your local user's permissions.** Only use trusted installations and launch files outside Agent-writable locations. A server can act at startup and can read what your user can read. The tool list and approval settings govern which requests PMA forwards. They cannot confine the program or prevent a powerful tool from performing other actions.

Create a private JSON file (mode 600) with `command` and optional `args` and `tools`. Point it at an installed executable. Use absolute paths to avoid accidentally selecting a different installation. The companion passes the arguments directly, without a shell. It forwards PATH, HOME, USER, LANG and desktop session variables. Keep credentials out of the file and use the server's own local authentication. Run as a regular Linux user from a trusted, stable working directory.

~~~json
{"command":"/opt/example/bin/my-server","args":["--stdio"]}
~~~

~~~sh
./pma-device inspect --host-mcp "$HOME/phone.json"
./pma-device pair --url wss://example.org/v1/device-link --id DEVICE_UUID \
  --host-mcp "$HOME/phone.json" --config "$HOME/.config/pi-managed-agents/phone.json"
~~~

Use the web app's **本机 MCP · 当前用户权限** option and paste the code at the prompt. Review the tool list, then grant the intended assistant access. Reconnect with `./pma-device run --config "$HOME/.config/pi-managed-agents/phone.json"`. The enrollment keeps the original working directory and launch settings. Switching between host and isolated execution needs a new pairing. Revoking a grant blocks new requests. Stop the companion locally to close the service. Data written on the host can outlive it.

### Isolated MCP

Install a trusted server and its dependencies in a dedicated private directory. Its contents are mounted read-only at `/device`. Use `node`, `python3` or an executable under `/device/`. Pass arguments as individual strings. The working directory and HOME are private `/tmp`. There is no host network, home, environment inheritance, desktop or hardware passthrough. Keep launch settings outside the directory in a file owned by you with mode 600. Never put credentials in arguments. The client does not install packages or scan other programs.

For a reproducible trial the following commands install the reference filesystem server in a new directory. Only its temporary filesystem is exported. Run them from the unpacked client directory.

~~~sh
umask 077
mkdir -m 700 "$HOME/pma-scope"
npm install --prefix "$HOME/pma-scope" --ignore-scripts --no-audit --no-fund --save-exact @modelcontextprotocol/server-filesystem@3.0.0
( set -C
  cat > "$HOME/scope.json" <<'JSON'
{
  "command": "node",
  "args": ["/device/node_modules/@modelcontextprotocol/server-filesystem/dist/index.js", "/tmp"],
  "tools": ["write_file", "edit_file", "read_multiple_files"]
}
JSON
)
./pma-device inspect --directory "$HOME/pma-scope" --mcp "$HOME/scope.json"
~~~

`inspect` runs the configured program locally, prints tool names and compatibility, then exits without contacting PMA. Omit `tools` to see all names. Both modes offer all compatible tools by default. The client reports how many it skipped. An explicit list must match completely. If the declaration exceeds the 256 KiB device frame, select a subset using `tools`. Large catalogs are searched on demand with Pi's `tool_search` after selecting the service. Review descriptions in the web app before granting. Input objects, arrays, scalar enums and bounds are supported. References, arbitrary maps and unions are rejected. No resource, prompt, sampling or interactive callbacks are offered.

Choose **设备与审批 → 配对设备 → 接入本地 MCP 服务（stdio）**. The web app supplies the URL and ID. Use its command or substitute the invitation values here.

~~~sh
./pma-device pair --url wss://example.org/v1/device-link --id DEVICE_UUID \
  --directory "$HOME/pma-scope" --mcp "$HOME/scope.json" \
  --config "$HOME/.config/pi-managed-agents/scope-device.json"
~~~

Paste the one-use ticket only at the prompt. Grant the assistant access and enable environment selection. Try asking it to select the service, write `hello` to `/tmp/demo`, then read it back through the MCP tools. Read Only denies all MCP actions. Ask reviews each call. Automatic and Full allow the entire paired set. A tool advertised as read-only gets no exemption.

The isolated server shares its memory and scratch files across calls and across all Sessions allowed to use this pairing. Use separate enrollments for separate trust boundaries. Scratch files disappear on exit. The companion saves a local copy of the launch settings with its credential. Reconnect using `./pma-device run --config "$HOME/.config/pi-managed-agents/scope-device.json"`. Changing the launch file does not update an enrollment. Review software updates locally. Pair again to change the command or published definitions. The client stops if the process exits or announces a catalog change.

The client waits at most 25 seconds per call and returns up to 32 KiB of text, using structured JSON when no text is provided. A lost, invalid or late reply can mean the outcome is unknown. Check before repeating a command. Stopping a wait cannot undo an action.

## What agents can access on a shared folder

The folder is mounted at `/device` inside a private Bubblewrap namespace running the Rust Guest. It must be owned by your account and not writable by group or others. Choose a nonhidden subdirectory under your home directory, `/tmp` or `/var/tmp`. Symlinked roots, nested mounts, the client installation and the config file cannot be shared. No host home, host network, management socket or platform credentials are mounted. Bubblewrap shares the Linux kernel.

The following fixed tools are available for both kinds of enrollment. Their path checks do not restrict commands in development mode.

- On an ordinary export `bash` accepts only `pwd` and `ls -la` at the root. The listing can show hidden file names.
- Device `read` accepts ordinary UTF-8 files by relative path. The client rejects hidden path components, symbolic links, hard-linked files and common key file names. This is not a content filter. Do not share secrets.
- Device `write` and `edit` need local write access. The first can replace an existing file. The second replaces a single exact text match. Requests and returned text are bounded to 32 KiB.
- Lost replies can mean an unknown outcome. Inspect the file before repeating a mutation. Revocation does not remove prior tool output or undo a completed write.

## Build from source

Run `npm ci` in the repository. With Rust 1.85 or newer, Cargo and Python 3.11+, use `python3 scripts/build-device.py /tmp/pma-device.tar.gz`. The archive includes the locked Guest build, the bundled Node client and dependency notices. Use a new output file for each build. To run without an archive, build `cargo build --release --locked --manifest-path guest/Cargo.toml` and substitute `node src/device-client.ts` for `./pma-device` in the commands above.
