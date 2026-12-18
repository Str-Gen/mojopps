#!/bin/sh
# Use only for the MAX 26.8 PCI lookup error on a JetPack 6 integrated GPU.
set -eu
if [ "$#" -eq 0 ] || [ "$(uname -m)" != aarch64 ] ||
   ! grep -q '^# R36 ' /etc/nv_tegra_release; then
    echo "Usage on JetPack 6: tools/jetson/run.sh PROGRAM [ARGS...]" >&2
    exit 2
fi
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
nvml=$(ldconfig -p | awk '$1 == "libnvidia-ml.so.1" {print $NF; exit}')
test -f "$nvml"
cuda=${CUDA_HOME:-/usr/local/cuda}
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
helper=$tmp/libnvidia-ml.so.1
cc -fPIC -shared -O2 -Wall -Wextra -I"$cuda/include" "$root/lookup.c" \
    -ldl -lcuda "$nvml" -o "$helper"
# Only rewrite the dependency of our new helper. This keeps all other
# calls bound to the existing system NVML without a circular lookup.
patchelf --replace-needed libnvidia-ml.so.1 "$nvml" "$helper"
LD_LIBRARY_PATH="$tmp${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
MODULAR_NVPTX_COMPILER_PATH="${MODULAR_NVPTX_COMPILER_PATH:-$cuda/bin/ptxas}" \
    "$@"
