"""Build the Debian amd64 companion archive from package-lock.json and guest/Cargo.lock."""
import gzip
import hashlib
import io
import json
import os
import platform
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
if len(sys.argv) != 2 or platform.system() != "Linux" or platform.machine() != "x86_64":
    raise SystemExit("On Debian amd64, run python3 scripts/build-device.py OUTPUT.tar.gz")
out = Path(sys.argv[1]).resolve()
os.chdir(root)
files = {
    "LICENSE": Path("LICENSE").read_bytes(),
    "device-files.py": Path("src/device-files.py").read_bytes(),
    "README.md": Path("docs/device-client.md").read_bytes(),
    "licenses/pi-env.txt": Path("guest/PI-LICENSE").read_bytes(),
    "licenses/pi-mcp.txt": Path("guest/PI-LICENSE").read_bytes(),
    "licenses/mcp-sdk.txt": Path("node_modules/@earendil-works/pi-mcp/THIRD_PARTY_NOTICES/modelcontextprotocol-typescript-sdk.txt").read_bytes(),
    "licenses/typebox.txt": Path("node_modules/typebox/license").read_bytes(),
    "licenses/ws.txt": Path("node_modules/ws/LICENSE").read_bytes(),
    "pma-device": b'''#!/bin/sh
set -eu
dir=$(dirname "$(readlink -f "$0")")
exec node "$dir/client.mjs" "$@" --guest "$dir/pma-guest"
''',
}
packages = json.loads(Path("package-lock.json").read_bytes())["packages"]
bundled = ["ws", "@earendil-works/pi-env", "@earendil-works/pi-mcp", "typebox"]
for package in ["esbuild", *bundled]:
    name = "node_modules/" + package
    version = json.loads(Path(name, "package.json").read_bytes())["version"]
    if packages[name]["version"] != version:
        raise SystemExit("Install the locked dependencies with npm ci")
    files.setdefault("licenses/components.txt", b"")
    files["licenses/components.txt"] += f"{package} {version}\n".encode()

with tempfile.TemporaryDirectory() as tmp:
    target = Path(tmp)
    cargo_home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")).resolve()
    flags = f"--remap-path-prefix={root}=/pma --remap-path-prefix={cargo_home}=/cargo --remap-path-prefix={target}=/target"
    cargo = ["--locked", "--manifest-path", "guest/Cargo.toml"]
    subprocess.run(["cargo", "build", *cargo, "--release", "--target-dir", tmp],
                   env={**os.environ, "RUSTFLAGS": flags}, check=True)
    files["pma-guest"] = (target / "release/pma-guest").read_bytes()
    meta = subprocess.check_output(["cargo", "metadata", *cargo, "--format-version", "1"])
    for package in json.loads(meta)["packages"]:
        if not package["source"]:
            continue
        label = package["name"] + "-" + package["version"]
        notices = sorted(Path(package["manifest_path"]).parent.glob("LICENSE*"))
        if not notices:
            raise SystemExit("Missing license for " + label)
        for item in notices:
            files[f"licenses/{label}/{item.name}"] = item.read_bytes()

    subprocess.run([
        "node_modules/.bin/esbuild", "src/device-client.ts", "--platform=node", "--bundle", "--target=node24",
        "--format=esm", "--minify", "--define:process.env.WS_NO_BUFFER_UTIL=true",
        "--define:process.env.WS_NO_UTF_8_VALIDATE=true",
        '--banner:js=import {createRequire} from "node:module";const require=createRequire(import.meta.url);',
        f"--outfile={tmp}/client.mjs", f"--metafile={tmp}/metadata.json",
    ], check=True)
    meta = json.loads((target / "metadata.json").read_bytes())
    for name in next(iter(meta["outputs"].values()))["inputs"]:
        if not name.startswith(("src/", *(f"node_modules/{p}/" for p in bundled))):
            raise SystemExit("Check bundled license for " + name)
    files["client.mjs"] = (target / "client.mjs").read_bytes()

files["SHA256SUMS"] = "".join(f"{hashlib.sha256(data).hexdigest()}  {name}\n"
                             for name, data in sorted(files.items())).encode()
with out.open("xb") as output, gzip.GzipFile(filename="", fileobj=output, mode="wb", mtime=0) as gz:
    with tarfile.open(fileobj=gz, mode="w") as archive:
        for name, data in sorted(files.items()):
            info = tarfile.TarInfo("pma-device/" + name)
            info.mode = 0o755 if name in ("pma-guest", "pma-device") else 0o644
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
print(f"{hashlib.sha256(out.read_bytes()).hexdigest()}  {out.name}")
