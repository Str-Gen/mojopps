"""Check an ELF binary's linked libraries, symbols and observed Linux loads."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

# CUDA driver, compiler support and the MAX runtime are expected. Do not
# mistake LD_DEBUG search attempts for successful loads.
LIBRARIES = re.compile(
    r"^(?:lib)?(?:cublas|cudnn|nccl|cusparse|curand|cufile|cufft|cusolver|"
    r"cutensor|npp[a-z]*\.|nvblas|nvshmem|torch|triton|cupy|rocblas|rccl|miopen)",
    re.IGNORECASE,
)
SYMBOLS = re.compile(
    r"\b(?:cublas|cudnn|nccl|cusparse|curand|cuFile|cufft|cusolver|cutensor|"
    r"nvshmem|rocblas|rccl|miopen)[A-Za-z0-9_]+"
)


def inspect(path, arguments):
    dynamic = subprocess.check_output(["readelf", "-d", path], text=True)
    needed = sorted(set(re.findall(r"\(NEEDED\).*?\[([^]]+)\]", dynamic)))
    symbols = subprocess.check_output(["readelf", "--wide", "-s", path], text=True)
    suspect = sorted(set(SYMBOLS.findall(symbols)))
    env = dict(os.environ, LD_DEBUG="libs")
    env.pop("LD_DEBUG_OUTPUT", None)
    # Store only library basenames. Never record the child command line,
    # environment or diagnostic streams in the report.
    with tempfile.TemporaryFile() as log:
        proc = subprocess.run([path, *arguments], stdout=subprocess.DEVNULL, stderr=log, env=env)
        if proc.returncode:
            raise RuntimeError(f"Audit workload exited with status {proc.returncode}")
        log.seek(0)
        loaded = sorted({
            Path(line.split("calling init:", 1)[1].strip()).name
            for raw in log if "calling init:" in (line := raw.decode(errors="replace"))
        })
    if not loaded:
        raise RuntimeError("No loader trace. Require a dynamically linked executable and glibc.")
    return dict(
        executable=path.name, bytes=path.stat().st_size,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        direct=needed, initialized=loaded, suspect_symbols=suspect,
        suspect_libraries=sorted(x for x in set(needed + loaded) if LIBRARIES.search(x)),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    result = inspect(args.executable.resolve(strict=True), args.arguments)
    print(json.dumps(result, indent=2))
    if result["suspect_libraries"] or result["suspect_symbols"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
