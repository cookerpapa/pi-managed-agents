# Share a Debian project with Pi Managed Agents

This foreground client connects **outbound** and shares one project folder. It never opens a listener. Pairing identifies the device. You still choose which agent family can use it in the web app. The Agent's normal cloud workspace stays in place.

## Requirements

Use an unprivileged account on Debian 13 amd64, Node.js 24 on PATH and Bubblewrap 0.12.0 with unprivileged user namespaces enabled. The client uses the Debian system Bash, GNU ls and their shared libraries. If isolation is unavailable, the client exits. Use a private, dedicated project directory with no secrets, mounts or sensitive files. Its contents may be sent to the model and retained in cloud history. **Allowing writes can affect files you open or execute later.** Only share a folder where you trust those changes.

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

## What agents can access

The folder is mounted at `/device` inside a private Bubblewrap namespace running the Rust Guest. It must be owned by your account and not writable by group or others. Choose a nonhidden subdirectory under your home directory, `/tmp` or `/var/tmp`. Symlinked roots, nested mounts, the client installation and the config file cannot be shared. No host home, host network, management socket or platform credentials are mounted. Bubblewrap shares the Linux kernel.

- `device_bash` accepts only `pwd` and `ls -la` at the root. The listing can show hidden file names.
- `device_read` accepts ordinary UTF-8 files by relative path. The client rejects hidden path components, symbolic links, hard-linked files and common key file names. This is not a content filter. Do not share secrets.
- `device_write` and `device_edit` need local write access. The first can replace an existing file. The second replaces a single exact text match. Requests and returned text are bounded to 32 KiB.
- Lost replies can mean an unknown outcome. Inspect the file before repeating a mutation. Revocation does not remove prior tool output or undo a completed write.

## Build from source

Run `npm ci` in the repository. With Rust 1.85 or newer, Cargo and Python 3.11+, use `python3 scripts/build-device.py /tmp/pma-device.tar.gz`. The archive includes the locked Guest build, the bundled Node client and dependency notices. Use a new output file for each build. To run without an archive, build `cargo build --release --locked --manifest-path guest/Cargo.toml` and substitute `node src/device-client.ts` for `./pma-device` in the commands above.
