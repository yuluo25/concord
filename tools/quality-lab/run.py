"""Build Concord's Linux probe and run the private loopback experiment."""

import json
import subprocess
import tempfile
import uuid
from pathlib import Path

LAB = Path(__file__).resolve().parent
ROOT = LAB.parents[1]


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True)


def linux_target():
    arch = output("docker", "version", "--format", "{{.Server.Arch}}").strip()
    cpu = {"arm64": "aarch64", "amd64": "x86_64"}.get(arch)
    if not cpu:
        raise SystemExit(f"unsupported Docker architecture: {arch}")
    return f"{cpu}-unknown-linux-musl"


def build_probe(probe, target=None):
    triple = ["--target", target] if target else []
    linker = ["-C", "linker=rust-lld"] if target else []
    build = output(
        "cargo", "build", "--locked", *triple, "--lib",
        "-p", "concord-platform", "--message-format=json-render-diagnostics",
    )
    # Follow Cargo's own artifact paths, including host-side procedural macros.
    paths = set()
    platform = None
    for line in build.splitlines():
        artifact = json.loads(line)
        if artifact["reason"] != "compiler-artifact":
            continue
        for name in artifact["filenames"]:
            path = Path(name)
            paths.add(path.parent)
            if path.name == "libconcord_platform.rlib":
                platform = path
    if platform is None:
        raise SystemExit("Cargo did not produce libconcord_platform.rlib")
    subprocess.run([
        "rustc", "--edition=2024", *triple, *linker,
        *(f"-Ldependency={path}" for path in sorted(paths)),
        "--extern", f"concord_platform={platform}", "-o", probe, LAB / "probe.rs",
    ], cwd=ROOT, check=True)


def run(probe):
    tag = f"concord-quality-lab:{uuid.uuid4().hex}"
    subprocess.run(
        ["docker", "build", "-q", "-t", tag, "-"], check=True, text=True,
        stdout=subprocess.DEVNULL,
        input="FROM alpine:3.20\nRUN apk add --no-cache python3 iproute2-tc\n",
    )
    try:
        subprocess.run([
            "docker", "run", "--rm", "--network", "none", "--read-only",
            "--cap-drop", "ALL", "--cap-add", "NET_RAW", "--cap-add", "NET_ADMIN",
            "--security-opt", "no-new-privileges",
            "--mount", f"type=bind,source={probe},target=/probe,readonly",
            "--mount", f"type=bind,source={LAB / 'check.py'},target=/check.py,readonly",
            tag, "python3", "-I", "-B", "/check.py",
        ], check=True)
    finally:
        subprocess.run(["docker", "image", "rm", tag], stdout=subprocess.DEVNULL, check=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        executable = Path(tmp).resolve() / "probe"
        build_probe(executable, linux_target())
        run(executable)
