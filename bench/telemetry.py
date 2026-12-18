# /// script
# requires-python = ">=3.10"
# dependencies = ["nvidia-ml-py==13.620.70"]
# ///
"""Sample NVML around a separate workload, without changing device settings."""

import argparse
import contextlib
import json
import math
import subprocess
import time
from pathlib import Path

import pynvml as nv

# GPM identifiers from the NVML API. Bandwidth percentages use the device's
# theoretical maximum. The throughput metrics are in MiB/s.
METRICS = {
    1: "active_pct", 2: "sm_busy_pct", 3: "occupancy_pct", 4: "integer_pct",
    5: "tensor_pct", 10: "dram_bandwidth_pct", 11: "fp64_pct", 12: "fp32_pct",
    20: "pcie_tx_mib_s", 21: "pcie_rx_mib_s", 60: "link_rx_mib_s", 61: "link_tx_mib_s",
}


def optional(func, *args):
    try:
        return func(*args)
    except nv.NVMLError:
        return None


class Monitor:
    def __init__(self, resources, index):
        self.device = nv.nvmlDeviceGetHandleByIndex(index)
        self.index = index
        self.metrics = None
        self.error = None
        self.last = None
        try:
            if not nv.nvmlGpmQueryDeviceSupport(self.device).isSupportedDevice:
                self.error = "GPM unavailable"
                return
            a = nv.nvmlGpmSampleAlloc()
            resources.callback(nv.nvmlGpmSampleFree, a)
            b = nv.nvmlGpmSampleAlloc()
            resources.callback(nv.nvmlGpmSampleFree, b)
            data = nv.c_nvmlGpmMetricsGet_t()
            data.version = nv.NVML_GPM_METRICS_GET_VERSION
            data.numMetrics = len(METRICS)
            for i, metric in enumerate(METRICS):
                data.metrics[i].metricId = metric
            self.a, self.b = a, b
            self.metrics = data
        except nv.NVMLError as exc:
            self.error = str(exc)

    def metadata(self):
        h = self.device
        return dict(
            id=self.index, name=nv.nvmlDeviceGetName(h),
            total_bytes=nv.nvmlDeviceGetMemoryInfo(h).total,
            baseline_bytes=nv.nvmlDeviceGetMemoryInfo(h).used,
            max_mem_mhz=optional(nv.nvmlDeviceGetMaxClockInfo, h, nv.NVML_CLOCK_MEM),
            memory_bus_bits=optional(nv.nvmlDeviceGetMemoryBusWidth, h),
            gpm_error=self.error,
        )

    def sample(self, start):
        h = self.device
        stamp = time.monotonic() - start
        row = dict(id=self.index, t=stamp, used_bytes=nv.nvmlDeviceGetMemoryInfo(h).used)
        util = optional(nv.nvmlDeviceGetUtilizationRates, h)
        if util is not None:
            row.update(gpu_pct=util.gpu, controller_active_pct=util.memory)
        row.update(
            power_mw=optional(nv.nvmlDeviceGetPowerUsage, h),
            sm_mhz=optional(nv.nvmlDeviceGetClockInfo, h, nv.NVML_CLOCK_SM),
            mem_mhz=optional(nv.nvmlDeviceGetClockInfo, h, nv.NVML_CLOCK_MEM),
            temperature_c=optional(nv.nvmlDeviceGetTemperature, h, nv.NVML_TEMPERATURE_GPU),
        )
        # On devices that refresh the hardware sample every ~100 ms,
        # faster pairs can report a zero interval as zero traffic. Sample
        # memory frequently, but accumulate a longer interval for GPM.
        if self.metrics is not None and (self.last is None or stamp - self.last >= 0.12):
            try:
                nv.nvmlGpmSampleGet(h, self.b)
                if self.last is not None:
                    row["dt"] = stamp - self.last
                    self.metrics.sample1, self.metrics.sample2 = self.a, self.b
                    result = nv.nvmlGpmMetricsGet(self.metrics)
                    for item in result.metrics[:len(METRICS)]:
                        if item.nvmlReturn == nv.NVML_SUCCESS and math.isfinite(item.value):
                            row[METRICS[item.metricId]] = item.value
                self.a, self.b = self.b, self.a
                self.last = stamp
            except nv.NVMLError as exc:
                row["gpm_error"] = str(exc)
                self.metrics = None
        return row


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--devices", type=int, nargs="+", required=True, help="Physical NVML indices")
    cli.add_argument("--jsonl", required=True, type=Path)
    cli.add_argument("--interval-ms", type=int, default=100)
    cli.add_argument("command", nargs=argparse.REMAINDER)
    args = cli.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.interval_ms < 20 or len(set(args.devices)) != len(args.devices):
        cli.error("Use distinct devices, a sample interval of at least 20 ms, and a workload")
    nv.nvmlInit()
    with contextlib.ExitStack() as stack:
        stack.callback(nv.nvmlShutdown)
        monitors = [Monitor(stack, i) for i in args.devices]
        out = stack.enter_context(args.jsonl.open("x"))

        def save(data):
            print(json.dumps(data, allow_nan=False), file=out, flush=True)

        save(dict(devices=[m.metadata() for m in monitors],
                  driver=nv.nvmlSystemGetDriverVersion(), interval_ms=args.interval_ms))
        start = time.monotonic()
        for m in monitors:
            save(m.sample(start))
        with subprocess.Popen(command) as child:
            while child.poll() is None:
                try:
                    child.wait(timeout=args.interval_ms / 1000)
                except subprocess.TimeoutExpired:
                    pass
                for m in monitors:
                    save(m.sample(start))
        save(dict(end=time.monotonic() - start, code=child.returncode))
        return child.returncode


if __name__ == "__main__":
    raise SystemExit(main())
