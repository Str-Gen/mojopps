# Optional MAX 26.8 test launcher for JetPack 6

Use this only when MAX 26.8.0 reports
`NVML: no device at the PCI location CUDA reports for device 0` on a
single integrated Jetson. Both tested boards ran JetPack 6, L4T 36.4.7
and CUDA 12.6. A normal installation should run the binary directly.

```sh
tools/jetson/run.sh build/mojopps --backend gpu --io uring --stats trace.pcap
```

The launcher needs a C compiler, the installed CUDA development headers,
`ptxas` and `patchelf` on PATH. Set `CUDA_HOME` if needed. The program must
be compiled with GPU support for the target. For a cross-build that means
`--target-triple aarch64-unknown-linux-gnu --target-cpu generic --target-accelerator sm_87`.

[MAX 26.8 resolves the NVML handle by PCI location](https://github.com/modular/modular/blob/10bc34d0f7556a865a901890a862fc7d1e4fe06b/MLRT/lib/Driver/DeviceContext/CUDA/CUDADeviceContext.cpp#L260-L299).
On the two boards NVML reported the GPU UUID and returned
`NVML_ERROR_NOT_SUPPORTED` for PCI queries. The launcher compiles a temporary
C adapter that forwards to the installed NVML. For this one unsupported
query it checks for exactly one integrated CUDA device, compares its
UUID with the NVML handle and reads the three attributes from CUDA.
It preserves the original error if any check fails. Other queries,
including device health checks, go to the installed driver.

The adapter applies only to the launched command and its children. The
script edits the temporary adapter's dependency, removes it on exit, and
leaves system libraries and boot settings unchanged. It is independent of
the Mojo binaries and both build systems. Do not install it as a system
library. Remove the launcher from the invocation once MAX handles this
topology directly.
