"""Check public CLI behavior without Rust or a GPU."""

import argparse
from pathlib import Path
import subprocess
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "rf-offline-processing/rustiflow/tests/data/nmap_tcp_syn_version_two_if.pcapng"


def check(exe, folder):
    def invoke(*args, status=0):
        result = subprocess.run(
            [exe, *args], cwd=folder, capture_output=True, text=True, timeout=30
        )
        assert result.returncode == status, result
        if status:
            assert not result.stdout and result.stderr.startswith("mojopps: "), result
            assert "Unhandled exception" not in result.stderr, result
            return result.stderr
        assert not result.stderr, result
        return result.stdout

    version = tomllib.loads((ROOT / "pixi.toml").read_text())["workspace"]["version"]
    assert invoke("-V") == invoke("--version") == f"mojopps {version}\n"
    help_text = invoke()
    assert help_text == invoke("-h") == invoke("--stats", "--help")
    assert "Examples:" in help_text and "--version" in help_text
    if "CPU-only build" in help_text:
        assert "--gpu-routing" not in help_text
        assert "GPU unavailable" in invoke("--backend", "gpu", SAMPLE, status=1)
    else:
        assert "--gpu-routing" in help_text

    for args, message in [
        (["--unknown"], "Unknown option --unknown"),
        (["-f"], "Missing value for -f"),
        (["--export-path", "--stats", SAMPLE], "Missing value for --export-path"),
        (["--threads", "lots", SAMPLE], "integer for --threads"),
        (["--threads", "-1", SAMPLE], "1 to 256"),
        (["--backend", "cuda", SAMPLE], "Choose cpu or gpu"),
        (["missing.pcap"], "missing.pcap"),
    ]:
        assert message in invoke(*args, status=1), args
    assert not (folder / "--stats").exists()
    for name in ("--version", "--help"):
        (folder / name).write_bytes(SAMPLE.read_bytes())
        assert len(invoke("-f", "basic", "--", name).splitlines()) == 18
    print("CLI version, help, diagnostics and literal filenames passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    with tempfile.TemporaryDirectory() as folder:
        check(cli.parse_args().exe.resolve(), Path(folder))
