"""Shared CSV and Parquet projections over common statistics."""

from std.builtin.globals import global_constant
from features import Stats, Series, Detailed, NFStream, ICMP, Flags, ratio
from packet import Packet
from parquet import RowBuffer, MICROS
from schema import BASIC, CIDDS, RUSTIFLOW, CIC, NFSTREAM, CUSTOM
from session import (
    Metrics,
    Flow,
    Session,
    Totals,
    ACTIVE,
    IDLE,
    FINISHED,
    RESET,
)
from text import (
    CAUSES,
    address,
    append_timestamp,
    port_group,
    scope,
    locality,
    flags,
)


@fieldwise_init
struct Row[typed: Bool, o: MutOrigin](ImplicitlyCopyable):
    var buf: MutPointer[RowBuffer, Self.o]
    var first: Bool

    def add[*Ts: Writable](mut self, *args: *Ts):
        comptime for i in range(len(Ts)):
            comptime if Self.typed:
                self.buf[].value(args[i])
            else:
                if not self.first:
                    self.buf[].data.append(44)
                self.first = False
                self.buf[].csv(args[i])

    def date(mut self, ts: Int64):
        comptime if Self.typed:
            self.buf[].fixed(MICROS, ts)
        else:
            if not self.first:
                self.buf[].data.append(44)
            self.first = False
            append_timestamp(self.buf[].data, ts)

    def summary(mut self, s: Stats[1]):
        comptime if not Self.typed:
            if not self.first and not s.count:
                self.buf[].data.extend(",0,0,0,0,0".as_bytes())
                return
        self.add(s.total, s.mean, s.sd(), s.high, s.low)

    def range_stats(mut self, s: Stats[1]):
        self.add(s.low, s.mean, s.sd(), s.high)

    def measures[i: Int](mut self, m: Detailed):
        self.summary(m.all.sizes.lane[i]())
        comptime if i == 2:
            var sd = m.all.sizes.lane[i]().sd()
            self.add(sd * sd)
        comptime for j in range(2):
            self.summary(m.dirs[j].series.sizes.lane[i]())

    def bits(mut self, f: Flags):
        comptime if not Self.typed:
            if not self.first and f.cast[DType.uint64]().reduce_max() < 10:
                # SAFETY: eight comma-digit pairs in little-endian order,
                # written to the 16 bytes reserved below. A negative value
                # or a multi-digit count takes the general path.
                var bytes = f.cast[DType.uint16]() * 256 + ((48 << 8) | 44)
                ref data = self.buf[].data
                var start = len(data)
                data.resize(unsafe_uninit_length=start + 16)
                data.unsafe_ptr().unsafe_offset(start).unsafe_bitcast[
                    UInt16
                ]().unsafe_store[width=8, alignment=1](bytes)
                return
        comptime for i in range(8):
            self.add(f[i])

    def control(mut self, s: Session, cause: Int):
        self.add(
            Int(s.handshake),
            Int(cause == RESET and not s.handshake),
            Int(cause == RESET and s.handshake),
        )

    def icmp(mut self, p: Packet, m: ICMP, reverse: Bool):
        var valid = p.proto() == 1 or p.proto() == 58
        var t = Int(p.detail >> 8) if valid else -1
        var c = Int(p.detail & 255) if valid else -1
        self.add(
            c if reverse else t,
            t if reverse else c,
            m.requests,
            m.replies,
            m.errors,
            m.unreachable,
        )

    def subflows(mut self, m: Detailed):
        comptime for i in range(2):
            ref s = m.dirs[i].series.sizes
            self.add(
                ratio(Float64(s.count), Float64(m.subflows)),
                ratio(s.total[2], Float64(m.subflows)),
            )

    def rusti(mut self, s: Session, m: Detailed, cause: Int, clean: Bool):
        ref a = m.dirs[0]
        ref b = m.dirs[1]
        ref f = a.series
        ref r = b.series
        ref all = m.all
        var us = s.last - s.first
        var seconds = Float64(us) / 1e6
        var v = s.key.version()
        var src = scope(s.key.src, v)
        var dst = scope(s.key.dst, v)
        self.add(v, src, dst, locality(src, dst))
        if not clean:
            self.date(s.first)
            self.date(s.last)
        self.add(us, global_constant[CAUSES]()[cause])
        self.control(s, cause)
        self.add(s.style(cause))
        if not clean:
            self.add(
                Float64(f.first) / 1000,
                Float64(r.first) / 1000,
                Float64(f.last) / 1000,
                Float64(r.last) / 1000,
            )
        self.add(f.duration(), r.duration())
        self.summary(all.iat)
        self.summary(f.iat)
        self.summary(r.iat)
        var lengths = all.sizes.lane[0]()
        self.add(
            lengths.count,
            lengths.total,
            lengths.mean,
            lengths.high,
            lengths.low,
            lengths.sd(),
            f.sizes.count,
            r.sizes.count,
        )
        self.summary(f.sizes.lane[0]())
        self.summary(r.sizes.lane[0]())
        self.measures[1](m)
        self.measures[2](m)
        self.add(
            a.nonzero,
            b.nonzero,
            a.bulk_rate(),
            b.bulk_rate(),
            a.packets.count,
            b.packets.count,
        )
        self.summary(a.packets)
        self.summary(b.packets)
        self.summary(a.size)
        self.summary(b.size)
        self.summary(a.duration)
        self.summary(b.duration)
        self.add(m.subflows)
        self.summary(m.active)
        self.summary(m.idle)
        self.icmp(s.key, m.icmp, False)
        self.add(
            a.retrans + b.retrans,
            a.retrans,
            b.retrans,
            a.duplicates + b.duplicates,
            a.duplicates,
            b.duplicates,
            a.zero_window + b.zero_window,
            a.zero_window,
            b.zero_window,
            a.initial,
            b.initial,
        )
        self.measures[3](m)
        self.bits(a.flags)
        self.bits(b.flags)
        self.bits(a.flags + b.flags)
        self.add(flags(m.flags))
        self.rates(all, seconds)
        self.rates(f, seconds)
        self.rates(r, seconds)
        self.subflows(m)
        self.add(ratio(Float64(r.sizes.count), Float64(f.sizes.count)))

    def rates(mut self, series: Series[4], seconds: Float64):
        self.add(
            ratio(series.sizes.total[2], seconds),
            ratio(Float64(series.sizes.count), seconds),
        )

    def cic(mut self, s: Session, m: Detailed, cause: Int, clean: Bool):
        ref a = m.dirs[0]
        ref b = m.dirs[1]
        var f = a.series.sizes.lane[2]()
        var r = b.series.sizes.lane[2]()
        var all = m.all.sizes.lane[2]()
        var us = s.last - s.first
        var seconds = Float64(us) / 1e6
        if not clean:
            self.date(s.first)
        self.add(us)
        self.control(s, cause)
        self.add(
            f.count,
            r.count,
            f.total,
            r.total,
            f.high,
            f.low,
            f.mean,
            f.sd(),
            r.high,
            r.low,
            r.mean,
            r.sd(),
        )
        self.rates(m.all, seconds)
        ref iat = m.all.iat
        self.add(
            iat.mean * 1000, iat.sd() * 1000, iat.high * 1000, iat.low * 1000
        )
        comptime for i in range(2):
            ref gap = m.dirs[i].series.iat
            self.add(
                gap.total * 1000,
                gap.mean * 1000,
                gap.sd() * 1000,
                gap.high * 1000,
                gap.low * 1000,
            )
        self.add(
            a.flags[3],
            b.flags[3],
            a.flags[5],
            b.flags[5],
            a.flags[2],
            b.flags[2],
        )
        self.add(
            a.series.sizes.total[1],
            b.series.sizes.total[1],
            ratio(Float64(f.count), seconds),
            ratio(Float64(r.count), seconds),
        )
        self.add(all.low, all.high, all.mean, all.sd(), all.sd() * all.sd())
        self.bits(a.flags + b.flags)
        self.add(
            ratio(Float64(r.count), Float64(f.count)), all.mean, f.mean, r.mean
        )
        comptime for i in range(2):
            ref d = m.dirs[i]
            self.add(d.size.mean, d.packets.mean, d.bulk_rate())
        self.subflows(m)
        self.add(
            a.initial,
            b.initial,
            a.nonzero,
            b.nonzero,
            a.series.sizes.low[1],
            b.series.sizes.low[1],
        )
        self.add(
            m.active.mean,
            m.active.sd(),
            m.active.high,
            m.active.low,
            m.idle.mean,
            m.idle.sd(),
            m.idle.high,
            m.idle.low,
        )
        self.icmp(s.key, m.icmp, True)
        self.add(a.retrans, b.retrans, a.retrans + b.retrans, us)

    def nf(mut self, s: Session, m: NFStream, clean: Bool):
        self.add(s.key.version())
        if not clean:
            self.add(trunc_ms(s.first), trunc_ms(s.last))
        self.add(
            (s.last - s.first) // 1000, m.all.sizes.count, m.all.sizes.total[0]
        )
        comptime for i in range(2):
            ref d = m.dirs[i].series
            if not clean:
                self.add(Float64(d.first) / 1000, Float64(d.last) / 1000)
            self.add(d.duration(), d.sizes.count, d.sizes.total[0])
        self.range_stats(m.all.sizes)
        comptime for i in range(2):
            self.range_stats(m.dirs[i].series.sizes)
        self.range_stats(m.all.iat)
        comptime for i in range(2):
            self.range_stats(m.dirs[i].series.iat)
        var f = m.dirs[0].flags
        var b = m.dirs[1].flags
        for v in [f + b, f, b]:
            self.add(v[1], v[6], v[7], v[5], v[4], v[3], v[2], v[0])

    def prefix(mut self, p: Packet, schema: Int, clean: Bool, cause: Int):
        if clean:
            if schema != CUSTOM:
                self.add(port_group(p.sport), port_group(p.dport))
        else:
            var src = address(p.src, p.version())
            var dst = address(p.dst, p.version())
            if schema != CIDDS:
                comptime if Self.typed:
                    self.add(
                        String(
                            src,
                            ":",
                            p.sport,
                            "-",
                            dst,
                            ":",
                            p.dport,
                            "-",
                            p.proto(),
                        )
                    )
                else:
                    self.buf[].write(
                        src,
                        ":",
                        p.sport,
                        "-",
                        dst,
                        ":",
                        p.dport,
                        "-",
                        p.proto(),
                    )
                    self.first = False
            if schema == NFSTREAM:
                self.add(
                    1 if cause
                    == ACTIVE else (
                        0 if cause == IDLE or cause == FINISHED else -1
                    )
                )
            if schema != CUSTOM:
                self.add(src, p.sport, dst, p.dport)
        if schema != CIDDS and schema != CUSTOM:
            self.add(p.proto())


def trunc_ms(t: Int64) -> Int64:
    return t // 1000 if t >= 0 else -((-t) // 1000)


@fieldwise_init
struct Projection(TrivialRegisterPassable):
    var schema: Int
    var clean: Bool
    var discard: Bool
    var binary: Bool

    def emit[
        M: Metrics, //
    ](self, mut buf: RowBuffer, mut flow: Flow[M], cause: Int):
        if self.discard:
            return
        if self.binary:
            self.render[True](buf, flow, cause)
        else:
            self.render[False](buf, flow, cause)

    def render[
        M: Metrics, //, typed: Bool
    ](self, mut buf: RowBuffer, mut flow: Flow[M], cause: Int):
        ref s = flow.session
        var row = Row[typed, origin_of(buf)](Pointer(to=buf), True)
        row.prefix(s.key, self.schema, self.clean, cause)
        comptime if M == Totals:
            ref m = rebind[Totals](flow.metrics)
            if self.schema == BASIC:
                if not self.clean:
                    row.date(s.first)
                    row.date(s.last)
                row.add(s.last - s.first, global_constant[CAUSES]()[cause])
            else:
                row.add(
                    "TCP" if s.key.proto()
                    == 6 else ("UDP" if s.key.proto() == 17 else "ICMP")
                )
                if not self.clean:
                    row.date(s.first)
                row.add(
                    (s.last - s.first) // 1000,
                    Float64(m.size),
                    m.count,
                    flags(m.flags),
                )
        elif M == Detailed:
            ref m = rebind[Detailed](flow.metrics)
            m.close_bulk()
            m.close_active()
            if self.schema == CIC:
                row.cic(s, m, cause, self.clean)
            else:
                row.rusti(s, m, cause, self.clean)
        elif M == NFStream:
            row.nf(s, rebind[NFStream](flow.metrics), self.clean)
        elif M == ICMP:
            row.icmp(s.key, rebind[ICMP](flow.metrics), False)
        comptime if not typed:
            buf.data.append(10)
