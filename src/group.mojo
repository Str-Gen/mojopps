"""Exact GPU grouping. Atomics assign space, never packet order."""

from std.atomic import Atomic
from std.bit import count_leading_zeros, count_trailing_zeros, pop_count
from std.sys import is_defined
from std.sys.info import CompilationTarget
from max.gpu import global_idx, thread_idx, WARP_SIZE
from max.gpu.primitives import warp
from packet import Packet

comptime Input = ImmPointer[UInt32, ImmUntrackedOrigin]
comptime Output = MutPointer[UInt32, MutUntrackedOrigin]
comptime Bytes = ImmPointer[UInt8, ImmUntrackedOrigin]
comptime MutableBytes = MutPointer[UInt8, MutUntrackedOrigin]
comptime MAX_RUN = 4096
comptime RUN_WORDS = 4
# The normal path uses a byte per record. Preserve 0 for skipped frames,
# 1 for an unresolved spill and 2 for a regular run. Higher values identify
# oversized keys. A byte lets us resume up to 253 such keys per owner.
comptime LONG_TAG = 3
comptime MAX_LONG = 256 - LONG_TAG


# A logarithmic distinct-key sketch informs allocation only. Neither a
# matching fingerprint nor a sketch collision establishes flow identity.
comptime SKETCH_BITS = 16
comptime REGISTERS = 1 << SKETCH_BITS
comptime MAX_RANK = 33 - SKETCH_BITS


def sketch(data: Bytes, registers: Output, n: UInt32):
    var i = global_idx.x
    if i < Int(n):
        var p = data.unsafe_bitcast[Packet]().unsafe_offset(i)[]
        if p.kind:
            # Routing selects a range of high hash bits. Counting leading
            # zeros on that same hash would cap every rank in the upper
            # half at one. Mix again before choosing register and rank.
            var h = p.fingerprint()
            h = (h ^ (h >> 16)) * 0x846CA68B
            h ^= h >> 16
            var index = Int(h & (REGISTERS - 1))
            var rank = count_leading_zeros(h | (1 << (SKETCH_BITS - 1))) + 1
            Atomic[UInt32].max[ordering=.relaxed](
                registers.unsafe_offset(index), rank
            )


@inline(.always)
def _find_slot(
    data: Bytes,
    slots: Output,
    totals: Output,
    n: UInt32,
    mask: UInt32,
    part: UInt32,
    partitions: UInt32,
) -> UInt32:
    var i = global_idx.x
    if i >= Int(n):
        return 0
    # SAFETY: data holds n decoded packets. There are mask+1 slots.
    # Slots hold one-based indices into immutable packet storage.
    var packets = data.unsafe_bitcast[Packet]()
    var p = packets.unsafe_offset(i)[]
    if not p.kind:
        return 0
    # Select on high bits and probe on low bits. Both directions and
    # every reopening of the same key stay in exactly one partition.
    var hash = p.fingerprint()
    if UInt32((UInt64(hash) * UInt64(partitions)) >> 32) != part:
        return 0
    var slot = hash & mask
    var probes = 0
    while True:
        # No packet fields are published by this kernel. Once installed,
        # a representative is immutable, even when a count changes.
        var seen = Atomic[UInt32].load[ordering=.relaxed](
            slots.unsafe_offset(Int(slot))
        )
        if not seen and Atomic[UInt32].compare_exchange[weak=True](
            slots.unsafe_offset(Int(slot)), seen, UInt32(i + 1)
        ):
            break
        # A weak CAS may fail spuriously on an empty slot. Retry it before
        # interpreting the one-based representative as an array index.
        if seen == 0:
            continue
        if p.matches(packets.unsafe_offset(Int(seen) - 1)[]):
            break
        probes += 1
        if probes == 128:
            # Slots never change owners. If all 128 contain other keys,
            # every packet of this key must take the same spill path.
            _ = Atomic[UInt32].fetch_add(totals.unsafe_offset(2), 1)
            return UInt32.max
        slot = (slot + 1) & mask
    return slot + 1


def assign(
    data: Bytes,
    slots: Output,
    counts: Output,
    keys: Output,
    ranks: Output,
    totals: Output,
    n: UInt32,
    mask: UInt32,
    part: UInt32,
    partitions: UInt32,
):
    # SAFETY: keys and ranks have n entries. The table bound ensures
    # one-based slots fit below the spill tag. Counts have mask+1 entries.
    var i = global_idx.x
    var key = _find_slot(data, slots, totals, n, mask, part, partitions)
    var live = key != 0 and key != UInt32.max
    # Use native match only on known targets with this instruction.
    # Other targets can issue independent increments without a group vote.
    comptime if CompilationTarget.current()._is_sm_8x_or_newer() and not is_defined[
        "MOJOPPS_SCALAR_RANKS"
    ]():
        # Every lane participates, including padding. Only keys that have
        # already matched complete representatives can share an increment.
        var peers = warp.match_any(key)
        var first = UInt32(count_trailing_zeros(peers))
        comptime Mask = Scalar[
            DType.uint32 if WARP_SIZE <= 32 else DType.uint64
        ]
        var lane = UInt32(thread_idx.x % WARP_SIZE)
        var prior = (Mask(1) << Mask(lane)) - 1
        var taken = UInt32(0)
        if live and lane == first:
            taken = Atomic[UInt32].fetch_add[ordering=.relaxed](
                counts.unsafe_offset(Int(key) - 1), UInt32(pop_count(peers))
            )
        var base = warp.shuffle_idx(taken, first)
        if i < Int(n):
            keys.unsafe_offset(i)[] = key
            if live:
                ranks.unsafe_offset(i)[] = base + UInt32(
                    pop_count(peers & prior)
                )
    else:
        if i < Int(n):
            keys.unsafe_offset(i)[] = key
            if live:
                ranks.unsafe_offset(i)[] = Atomic[UInt32].fetch_add[
                    ordering=.relaxed
                ](counts.unsafe_offset(Int(key) - 1), 1)


def allocate_runs(
    keys: Input,
    ranks: Input,
    counts: Input,
    starts: Output,
    groups: Output,
    totals: Output,
    n: UInt32,
):
    var i = global_idx.x
    if i >= Int(n):
        return
    # SAFETY: exactly one rank zero per occupied slot. Counts sum to at
    # most n. The two counters give dense group IDs and disjoint runs.
    var slot = Int(keys.unsafe_offset(i)[]) - 1
    if slot < 0 or slot == Int(UInt32.max) - 1 or ranks.unsafe_offset(i)[]:
        return
    var count = counts.unsafe_offset(slot)[]
    if count > MAX_RUN:
        # A long serial TCP history can stall an entire warp. Keep this
        # complete key on a host worker, including every re-opened session.
        _ = Atomic[UInt32].fetch_add(totals.unsafe_offset(2), count)
        # No run can start past Int32.max. Reserve the high end of starts
        # for tags, and the unused tail of groups for representatives.
        var k = Atomic[UInt32].fetch_add(totals.unsafe_offset(3), 1)
        if k < MAX_LONG:
            groups.unsafe_offset(Int(n - 1 - k))[] = UInt32(i)
        starts.unsafe_offset(slot)[] = UInt32.max - min(k, UInt32(MAX_LONG))
        return
    var offset = Atomic[UInt32].fetch_add(totals, count)
    var id = Atomic[UInt32].fetch_add(totals.unsafe_offset(1), 1)
    starts.unsafe_offset(slot)[] = offset
    groups.unsafe_offset(Int(id))[] = UInt32(slot)


def scatter(
    keys: Input,
    ranks: Input,
    starts: Input,
    order: Output,
    spill: MutableBytes,
    n: UInt32,
):
    var i = global_idx.x
    if i >= Int(n):
        return
    # SAFETY: rank is unique and below the size of this run.
    var slot = Int(keys.unsafe_offset(i)[]) - 1
    # Zero skips invalid frames and other partitions. One goes to the
    # host without a tag. Two denotes an ordinary group. Values from
    # LONG_TAG up identify distinct oversized groups for the same owner.
    if slot < 0:
        spill.unsafe_offset(i)[] = 0
    elif slot == Int(UInt32.max) - 1:
        spill.unsafe_offset(i)[] = 1
    elif starts.unsafe_offset(slot)[] > UInt32(Int32.max):
        var k = UInt32.max - starts.unsafe_offset(slot)[]
        spill.unsafe_offset(i)[] = UInt8(k + LONG_TAG) if k < MAX_LONG else 1
    else:
        spill.unsafe_offset(i)[] = 2
        var j = starts.unsafe_offset(slot)[] + ranks.unsafe_offset(i)[]
        order.unsafe_offset(Int(j))[] = UInt32(i)


def gather(data: Bytes, indices: Input, dst: MutableBytes, n: UInt32):
    var i = global_idx.x
    if i < Int(n):
        # SAFETY: selected indices come from the mask over the input and
        # the output has one slot for each index, in capture order.
        var idx = Int(indices.unsafe_offset(i)[])
        dst.unsafe_bitcast[Packet]().unsafe_offset(i)[] = data.unsafe_bitcast[
            Packet
        ]().unsafe_offset(idx)[]


def sift(a: MutPointer[UInt32, _], var i: Int, n: Int):
    # SAFETY: start at a valid parent and only visit children below n.
    var x = a.unsafe_offset(i)[]
    while i * 2 + 1 < n:
        var j = i * 2 + 1
        if j + 1 < n and a.unsafe_offset(j + 1)[] > a.unsafe_offset(j)[]:
            j += 1
        if x >= a.unsafe_offset(j)[]:
            break
        a.unsafe_offset(i)[] = a.unsafe_offset(j)[]
        i = j
    a.unsafe_offset(i)[] = x


def restore_order(
    groups: Input, counts: Input, starts: Input, order: Output, n: UInt32
):
    var i = global_idx.x
    if i >= Int(n):
        return
    # SAFETY: one thread sorts each disjoint range, by original record
    # index (not timestamp, which can move backwards).
    var slot = Int(groups.unsafe_offset(i)[])
    var a = order.unsafe_offset(Int(starts.unsafe_offset(slot)[]))
    var size = Int(counts.unsafe_offset(slot)[])
    if size < 2:
        return
    # A rare inversion should cost only the shifts it needs. Each
    # insertion restores a permutation before any fallback. Even an
    # adversarial order cannot cost more than linear work before heap sort.
    var budget = size
    # Insertion shifts the old maximum right. Its value stays the same.
    var prev = a[]
    for j in range(1, size):
        var x = a.unsafe_offset(j)[]
        if x >= prev:
            prev = x
            continue
        var k = j
        while k and a.unsafe_offset(k - 1)[] > x:
            a.unsafe_offset(k)[] = a.unsafe_offset(k - 1)[]
            k -= 1
        a.unsafe_offset(k)[] = x
        budget -= j - k
        if budget < 0:
            break
    if budget >= 0:
        return
    var j = size // 2
    while j:
        j -= 1
        sift(a, j, size)
    while size > 1:
        size -= 1
        var tmp = a[]
        a[] = a.unsafe_offset(size)[]
        a.unsafe_offset(size)[] = tmp
        sift(a, 0, size)
