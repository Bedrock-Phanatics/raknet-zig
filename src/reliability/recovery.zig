const std = @import("std");

const ack = @import("../protocol/ack.zig");
const time = @import("../util/time.zig");
const uint24 = @import("../util/uint24.zig");
const allocation_failures = @import("../util/allocation_failures.zig");

const none = std.math.maxInt(u32);
const class_count = 5;
const page_slots = 32;
/// How far reliable messages may run ahead of the oldest one that isn't acknowledged yet. Other implementations
/// give up on a connection beyond 2,048.
pub const reliable_span = 2048;
/// Buffers kept once everything is acknowledged. A larger burst is returned to the allocator.
const idle_retained_bytes = 16 * 1024;

pub const StoragePolicy = enum { exact, size_classes, mtu_slabs };

/// Reliable messages in a datagram, with consecutive indexes.
const Messages = packed struct(u32) { first: u24 = 0, count: u8 = 0 };
pub const maximum_datagram_messages = std.math.maxInt(u8);

const Slot = struct {
    occupied: bool = false,
    sequence: u32 = 0,
    block_index: u32 = none,
    data_len: u16 = 0,
    messages: Messages = .{},
    sent_ms: u64 = 0,
    deadline_ms: u64 = 0,
    in_flight_bytes: u16 = 0,
    transmissions: u8 = 1,
    timeouts: u8 = 0,
    nacked: bool = false,
    previous: u32 = none,
    forward: u32 = none,
    heap_index: u32 = none,
    active_previous: u32 = none,
    active_next: u32 = none,
    receipt: u64 = 0,
};

// Slots are allocated in pages because most sessions only have a few datagrams in flight.
const Page = struct {
    slots: [page_slots]Slot = @splat(.{}),
    live: u32 = 0,
};

const Block = struct {
    data: []u8 = undefined,
    next: u32 = none,
    allocated: bool = false,
};

pub const Acknowledged = struct { packets: usize = 0, bytes: usize = 0, rtt_sample_ms: ?u64 = null };
pub const Due = struct { sequence: u32, data: []const u8, in_flight_bytes: usize, timed_out: bool };
pub const DueBatch = struct { items: []Due, exhausted: usize, inspected: usize };

pub const Recovery = struct {
    allocator: std.mem.Allocator,
    pages: []?*Page,
    spare_page: ?*Page = null,
    slot_count: usize,
    heap: []u32,
    blocks: []Block,
    heap_len: usize = 0,
    count_value: usize = 0,
    maximum_bytes: usize,
    maximum_transmissions: u8,
    maximum_delay_ms: u32 = 5_000,
    minimum_abandon_ms: u32 = 0,
    mtu: u16,
    storage_policy: StoragePolicy,
    total_bytes: usize = 0,
    retained_bytes: usize = 0,
    allocated_blocks: usize = 0,
    unused_head: u32 = none,
    active_head: u32 = none,
    free_heads: [class_count]u32 = @splat(none),
    backed_off: bool = false,
    last_timeout_ms: u64 = 0,
    nack_budget: usize = std.math.maxInt(usize),
    oldest_message: u32 = 0,
    acknowledged_messages: std.StaticBitSet(reliable_span) = .empty,

    pub fn init(allocator: std.mem.Allocator, maximum_entries: usize, maximum_bytes: usize, maximum_transmissions: u8, mtu: usize) !Recovery {
        const slab_bytes = std.math.mul(usize, maximum_entries, mtu) catch std.math.maxInt(usize);
        const policy: StoragePolicy = if (slab_bytes <= maximum_bytes) .size_classes else .exact;
        return initWithPolicy(allocator, maximum_entries, maximum_bytes, maximum_transmissions, mtu, policy);
    }

    pub fn initWithPolicy(allocator: std.mem.Allocator, maximum_entries: usize, maximum_bytes: usize, maximum_transmissions: u8, mtu: usize, policy: StoragePolicy) !Recovery {
        if (maximum_entries == 0 or
            maximum_entries > std.math.maxInt(u32) or
            maximum_bytes == 0 or
            maximum_transmissions < 2 or
            mtu == 0 or
            mtu > std.math.maxInt(u16)) return error.InvalidConfiguration;
        if (policy != .exact and (std.math.mul(usize, maximum_entries, mtu) catch return error.InvalidConfiguration) > maximum_bytes) return error.InvalidConfiguration;
        const pages = try allocator.alloc(?*Page, (maximum_entries + page_slots - 1) / page_slots);
        @memset(pages, null);
        return .{
            .allocator = allocator,
            .pages = pages,
            .slot_count = maximum_entries,
            .heap = &.{},
            .blocks = &.{},
            .maximum_bytes = maximum_bytes,
            .maximum_transmissions = maximum_transmissions,
            .mtu = @intCast(mtu),
            .storage_policy = policy,
        };
    }

    pub fn deinit(self: *Recovery) void {
        self.releaseStorage();
        for (self.pages) |page| if (page) |value| self.allocator.destroy(value);
        self.allocator.free(self.pages);
        self.* = undefined;
    }

    pub fn clear(self: *Recovery) void {
        while (self.active_head != none) self.removeSlot(self.active_head);
        self.backed_off = false;
    }

    pub fn setReceipt(self: *Recovery, sequence: u32, id: u64) void {
        self.slotAt(@intCast(sequence % self.slot_count)).receipt = id;
    }

    /// Reliable messages in a tracked datagram, with consecutive indexes from `first`.
    pub fn setMessages(self: *Recovery, sequence: u32, first: u32, messages: u8) void {
        self.slotAt(@intCast(sequence % self.slot_count)).messages = .{ .first = @intCast(uint24.normalize(first)), .count = messages };
    }

    fn acknowledgeMessages(self: *Recovery, messages: Messages) void {
        for (0..messages.count) |offset| {
            const index = uint24.add(messages.first, @intCast(offset));
            if (uint24.distance(self.oldest_message, index) < reliable_span) self.acknowledged_messages.set(index % reliable_span);
        }
        while (self.acknowledged_messages.isSet(self.oldest_message % reliable_span)) {
            self.acknowledged_messages.unset(self.oldest_message % reliable_span);
            self.oldest_message = uint24.add(self.oldest_message, 1);
        }
    }

    fn slotAt(self: *const Recovery, index: u32) *Slot {
        return &self.pages[index / page_slots].?.slots[index % page_slots];
    }

    fn lookup(self: *const Recovery, index: u32) ?*Slot {
        const page = self.pages[index / page_slots] orelse return null;
        return &page.slots[index % page_slots];
    }

    fn isOccupied(self: *const Recovery, index: u32) bool {
        const slot = self.lookup(index) orelse return false;
        return slot.occupied;
    }

    fn mapSlot(self: *Recovery, index: u32) !*Slot {
        const entry = &self.pages[index / page_slots];
        if (entry.* == null) {
            entry.* = self.spare_page orelse blk: {
                const page = try self.allocator.create(Page);
                page.* = .{};
                break :blk page;
            };
            self.spare_page = null;
        }
        return self.slotAt(index);
    }

    fn unmapIfEmpty(self: *Recovery, index: u32) void {
        const entry = &self.pages[index / page_slots];
        const page = entry.*.?;
        if (page.live != 0) return;
        entry.* = null;
        if (self.spare_page == null) self.spare_page = page else self.allocator.destroy(page);
    }

    fn setSlot(self: *Recovery, index: u32, value: Slot) void {
        const page = self.pages[index / page_slots].?;
        const slot = &page.slots[index % page_slots];
        page.live += @intFromBool(value.occupied or value.forward != none);
        page.live -= @intFromBool(slot.occupied or slot.forward != none);
        slot.* = value;
    }

    // Forgets where an earlier sequence moved to once its datagram moved again or is gone.
    fn clearAlias(self: *Recovery, sequence: u32, target: u32) void {
        if (sequence == none) return;
        const index: u32 = @intCast(sequence % self.slot_count);
        const slot = self.lookup(index) orelse return;
        if (slot.occupied or slot.forward != target or slot.sequence != sequence) return;
        self.setSlot(index, .{});
        self.unmapIfEmpty(index);
    }

    fn releaseStorage(self: *Recovery) void {
        for (self.blocks) |block| if (block.allocated) self.allocator.free(block.data);
        self.allocator.free(self.blocks);
        self.allocator.free(self.heap);
        if (self.spare_page) |page| self.allocator.destroy(page);
        self.blocks = &.{};
        self.heap = &.{};
        self.spare_page = null;
        self.unused_head = none;
        self.free_heads = @splat(none);
        self.retained_bytes = 0;
        self.allocated_blocks = 0;
    }

    pub fn track(self: *Recovery, raw_sequence: u32, data: []const u8, in_flight_bytes: usize, now_ms: u64, rto_ms: u32) !void {
        const sequence = uint24.normalize(raw_sequence);
        if (data.len == 0 or data.len > self.mtu or in_flight_bytes > std.math.maxInt(u16)) return error.InvalidDatagram;
        const slot_index: u32 = @intCast(sequence % self.slot_count);
        if (self.lookup(slot_index)) |slot| if (slot.occupied) {
            return if (slot.sequence == sequence) error.InvalidDatagram else error.RecoveryFull;
        };
        if (self.count_value == self.slot_count) return error.RecoveryFull;
        if (data.len > self.maximum_bytes -| self.total_bytes) return error.RecoveryBytesExceeded;
        if (self.heap_len == self.heap.len) {
            self.heap = try self.allocator.realloc(self.heap, @min(self.slot_count, @max(8, self.heap.len *| 2)));
        }
        _ = try self.mapSlot(slot_index);
        errdefer self.unmapIfEmpty(slot_index);
        const block_index = try self.acquireBlock(data.len);
        @memcpy(self.blocks[block_index].data[0..data.len], data);
        self.setSlot(slot_index, .{
            .occupied = true,
            .sequence = sequence,
            .block_index = block_index,
            .data_len = @intCast(data.len),
            .sent_ms = now_ms,
            .deadline_ms = time.deadline(now_ms, rto_ms),
            .in_flight_bytes = @intCast(in_flight_bytes),
            .active_next = self.active_head,
        });
        self.total_bytes += data.len;
        self.count_value += 1;
        if (self.active_head != none) self.slotAt(self.active_head).active_previous = slot_index;
        self.active_head = slot_index;
        self.heapInsert(slot_index);
    }

    pub fn untrack(self: *Recovery, raw_sequence: u32) ?usize {
        const slot = self.find(raw_sequence) orelse return null;
        const in_flight_bytes = slot.in_flight_bytes;
        self.removeSlot(@intCast(slot.sequence % self.slot_count));
        return in_flight_bytes;
    }

    pub fn acknowledge(self: *Recovery, ranges: []const ack.Record, now_ms: u64, maximum_work: usize) !Acknowledged {
        return self.acknowledgeWithReceipts(ranges, now_ms, maximum_work, null, null);
    }

    pub fn acknowledgeWithReceipts(self: *Recovery, ranges: []const ack.Record, now_ms: u64, maximum_work: usize, context: ?*anyopaque, notify: ?*const fn (*anyopaque, u64) void) !Acknowledged {
        const range_count = try validateRanges(ranges, maximum_work);
        var result: Acknowledged = .{};
        if (range_count <= self.count_value) {
            var iterator = ack.SequenceIterator.init(ranges, maximum_work);
            while (try iterator.next()) |sequence| {
                if (self.findAcknowledged(sequence)) |index| self.ackSlot(index, now_ms, &result, self.slotAt(index).sequence != uint24.normalize(sequence), context, notify);
            }
        } else {
            var current = self.active_head;
            while (current != none) {
                const slot = self.slotAt(current);
                const next = slot.active_next;
                const original = slot.previous != none and contains(ranges, slot.previous);
                if (original or contains(ranges, slot.sequence)) self.ackSlot(current, now_ms, &result, original, context, notify);
                current = next;
            }
        }
        return result;
    }

    pub fn markNack(self: *Recovery, ranges: []const ack.Record, now_ms: u64, maximum_work: usize) !usize {
        const range_count = try validateRanges(ranges, maximum_work);
        var marked: usize = 0;
        if (range_count <= self.count_value) {
            var iterator = ack.SequenceIterator.init(ranges, maximum_work);
            while (try iterator.next()) |sequence| {
                if (marked >= self.nack_budget) break;
                if (self.find(sequence)) |slot| marked += @intFromBool(self.nackSlot(slot, now_ms));
            }
        } else {
            var current = self.active_head;
            while (current != none and marked < self.nack_budget) : (current = self.slotAt(current).active_next) {
                const slot = self.slotAt(current);
                if (contains(ranges, slot.sequence)) marked += @intFromBool(self.nackSlot(slot, now_ms));
            }
        }
        return marked;
    }

    pub fn collectDue(self: *Recovery, now_ms: u64, rto_ms: u32, output: []Due, maximum_work: usize) DueBatch {
        return self.collectDueInto(now_ms, rto_ms, output, maximum_work, null);
    }

    pub fn collectDueResequenced(self: *Recovery, now_ms: u64, rto_ms: u32, output: []Due, maximum_work: usize, next_sequence: *u32) DueBatch {
        return self.collectDueInto(now_ms, rto_ms, output, maximum_work, next_sequence);
    }

    fn collectDueInto(self: *Recovery, now_ms: u64, rto_ms: u32, output: []Due, maximum_work: usize, next_sequence: ?*u32) DueBatch {
        var due_count: usize = 0;
        var inspected: usize = 0;
        var exhausted: usize = 0;
        while (inspected < maximum_work and due_count < output.len and self.heap_len != 0) {
            const slot = self.slotAt(self.heap[0]);
            if (slot.deadline_ms > now_ms) break;
            inspected += 1;
            if (slot.transmissions >= self.maximum_transmissions and time.elapsed(now_ms, slot.sent_ms) >= self.minimum_abandon_ms) {
                exhausted = 1;
                break;
            }
            const timed_out = !slot.nacked;
            slot.transmissions +|= 1;
            slot.nacked = false;
            if (timed_out) {
                slot.timeouts +|= 1;
                self.backed_off = true;
                self.last_timeout_ms = now_ms;
            }
            const backoff = @as(u64, rto_ms) << @intCast(@min(slot.timeouts, 6));
            slot.deadline_ms = time.deadline(now_ms, @max(rto_ms, @min(backoff, self.maximum_delay_ms)));
            const moved = if (next_sequence) |next| self.resequence(self.heap[0], next) else slot;
            const block = &self.blocks[moved.block_index];
            output[due_count] = .{
                .sequence = moved.sequence,
                .data = block.data[0..moved.data_len],
                .in_flight_bytes = moved.in_flight_bytes,
                .timed_out = timed_out,
            };
            due_count += 1;
            self.siftDown(0);
        }
        return .{ .items = output[0..due_count], .exhausted = exhausted, .inspected = inspected };
    }

    fn resequence(self: *Recovery, from: u32, next: *u32) *Slot {
        var sequence = uint24.normalize(next.*);
        var to: u32 = @intCast(sequence % self.slot_count);
        var skipped: usize = 0;
        while (self.isOccupied(to) and skipped < self.slot_count) : (skipped += 1) {
            sequence = uint24.add(sequence, 1);
            to = @intCast(sequence % self.slot_count);
        }
        const source = self.slotAt(from);
        const previous = source.sequence;
        self.clearAlias(source.previous, from);
        const mapped = skipped != self.slot_count and if (self.mapSlot(to)) |_| true else |_| false;
        if (!mapped) {
            // Every slot is taken or no page is available: reuse this one with its next sequence.
            while (sequence % self.slot_count != from) sequence = uint24.add(sequence, 1);
            source.previous = previous;
        } else {
            var moved = source.*;
            moved.previous = previous;
            moved.forward = none;
            self.setSlot(to, moved);
            self.setSlot(from, .{ .sequence = previous, .forward = to });
            self.heap[moved.heap_index] = to;
            if (moved.active_previous == none) self.active_head = to else self.slotAt(moved.active_previous).active_next = to;
            if (moved.active_next != none) self.slotAt(moved.active_next).active_previous = to;
        }
        const slot = if (mapped) self.slotAt(to) else source;
        slot.sequence = sequence;
        const data = self.blocks[slot.block_index].data;
        data[1] = @truncate(sequence);
        data[2] = @truncate(sequence >> 8);
        data[3] = @truncate(sequence >> 16);
        next.* = uint24.add(sequence, 1);
        return slot;
    }

    pub fn freeSlots(self: *const Recovery, raw_first: u32, limit: usize) usize {
        const bound = @min(limit, self.slot_count - self.count_value);
        var run: usize = 0;
        while (run < bound and !self.isOccupied(@intCast(uint24.add(raw_first, @intCast(run)) % self.slot_count))) run += 1;
        return run;
    }

    pub fn expedite(self: *Recovery, raw_first: u32, free: usize, now_ms: u64) bool {
        const slot = self.lookup(@intCast(uint24.add(raw_first, @intCast(free)) % self.slot_count)) orelse return false;
        return slot.occupied and slot.transmissions == 1 and self.nackSlot(slot, now_ms);
    }

    /// New ACKs prove the path works again, so waits grown by earlier timeouts no longer apply.
    pub fn resetBackoff(self: *Recovery, now_ms: u64, rto_ms: u32) void {
        if (!self.backed_off) return;
        self.backed_off = false;
        const limit = time.deadline(now_ms, rto_ms);
        var current = self.active_head;
        while (current != none) : (current = self.slotAt(current).active_next) {
            const slot = self.slotAt(current);
            if (slot.timeouts == 0) continue;
            slot.timeouts = 0;
            if (slot.deadline_ms <= limit) continue;
            slot.deadline_ms = limit;
            self.siftUp(slot.heap_index);
        }
    }

    /// A peer that is still sending may only have lost its ACKs.
    /// Resend one datagram per RTO instead of staying silent for the whole backoff.
    pub fn probe(self: *Recovery, now_ms: u64, rto_ms: u32) void {
        if (!self.backed_off or self.heap_len == 0) return;
        const due = time.deadline(self.last_timeout_ms, rto_ms);
        const slot = self.slotAt(self.heap[0]);
        // A datagram that never timed out already waits a single RTO.
        if (slot.timeouts == 0) return;
        if (slot.deadline_ms > @max(due, now_ms)) slot.deadline_ms = @max(due, now_ms);
    }

    pub fn nextDeadline(self: Recovery) ?u64 {
        return if (self.heap_len == 0) null else self.slotAt(self.heap[0]).deadline_ms;
    }
    pub fn count(self: Recovery) usize {
        return self.count_value;
    }
    pub fn payloadBytes(self: Recovery) usize {
        return self.total_bytes;
    }
    pub fn retainedCapacity(self: Recovery) usize {
        return self.retained_bytes;
    }
    pub fn metadataBytes(self: Recovery) usize {
        var pages: usize = @intFromBool(self.spare_page != null);
        for (self.pages) |page| pages += @intFromBool(page != null);
        return self.pages.len * @sizeOf(?*Page) + pages * @sizeOf(Page) + self.heap.len * @sizeOf(u32) + self.blocks.len * @sizeOf(Block);
    }
    pub fn allocatedBlockCount(self: Recovery) usize {
        return self.allocated_blocks;
    }

    fn find(self: *Recovery, raw_sequence: u32) ?*Slot {
        const sequence = uint24.normalize(raw_sequence);
        const slot = self.lookup(@intCast(sequence % self.slot_count)) orelse return null;
        return if (slot.occupied and slot.sequence == sequence) slot else null;
    }

    fn findAcknowledged(self: *Recovery, raw_sequence: u32) ?u32 {
        const sequence = uint24.normalize(raw_sequence);
        const index: u32 = @intCast(sequence % self.slot_count);
        const slot = self.lookup(index) orelse return null;
        if (slot.occupied) return if (slot.sequence == sequence or slot.previous == sequence) index else null;
        if (slot.forward == none or slot.sequence != sequence) return null;
        const target = self.slotAt(slot.forward);
        return if (target.occupied and target.previous == sequence) slot.forward else null;
    }

    fn removeSlot(self: *Recovery, slot_index: u32) void {
        const slot = self.slotAt(slot_index);
        if (slot.active_previous == none) self.active_head = slot.active_next else self.slotAt(slot.active_previous).active_next = slot.active_next;
        if (slot.active_next != none) self.slotAt(slot.active_next).active_previous = slot.active_previous;
        self.heapRemove(slot.heap_index);
        self.releaseBlock(slot.block_index);
        self.total_bytes -= @as(usize, slot.data_len);
        self.count_value -= 1;
        const previous = slot.previous;
        self.setSlot(slot_index, .{});
        self.unmapIfEmpty(slot_index);
        self.clearAlias(previous, slot_index);
        if (self.count_value == 0) {
            self.backed_off = false;
            if (self.retained_bytes > idle_retained_bytes) self.releaseStorage();
        }
    }

    // Original-send ACKs can measure RTT after one resend.
    // A batched ACK is as late as its oldest datagram, which is what the RTO must outlast.
    fn ackSlot(self: *Recovery, slot_index: u32, now_ms: u64, result: *Acknowledged, original: bool, context: ?*anyopaque, notify: ?*const fn (*anyopaque, u64) void) void {
        const slot = self.slotAt(slot_index);
        result.packets += 1;
        result.bytes +|= slot.in_flight_bytes;
        if (slot.transmissions == 1 or (original and slot.transmissions == 2)) {
            result.rtt_sample_ms = @max(result.rtt_sample_ms orelse 0, time.elapsed(now_ms, slot.sent_ms));
        }
        self.acknowledgeMessages(slot.messages);
        if (notify) |callback| if (slot.receipt != 0) callback(context.?, slot.receipt);
        self.removeSlot(slot_index);
    }

    fn nackSlot(self: *Recovery, slot: *Slot, now_ms: u64) bool {
        if (slot.deadline_ms <= now_ms) return false;
        slot.deadline_ms = now_ms;
        slot.nacked = true;
        self.siftUp(slot.heap_index);
        return true;
    }

    fn desiredCapacity(self: Recovery, len: usize) struct { capacity: usize, class: usize } {
        if (self.storage_policy == .exact) return .{ .capacity = len, .class = 0 };
        if (self.storage_policy == .mtu_slabs) return .{ .capacity = self.mtu, .class = 0 };
        const capacities = [_]usize{ 64, 256, 576, 1200, self.mtu };
        for (capacities, 0..) |capacity, class| if (capacity >= len and capacity <= self.mtu) return .{ .capacity = capacity, .class = class };
        return .{ .capacity = self.mtu, .class = class_count - 1 };
    }

    fn acquireBlock(self: *Recovery, len: usize) !u32 {
        const desired = self.desiredCapacity(len);
        if (self.takeFree(desired.class, desired.capacity)) |index| return index;
        if (self.unused_head == none and self.blocks.len < self.slot_count) {
            const old_len = self.blocks.len;
            const capacity = @min(self.slot_count, @max(8, old_len *| 2));
            self.blocks = try self.allocator.realloc(self.blocks, capacity);
            for (self.blocks[old_len..], old_len..) |*block, index| {
                block.* = .{ .next = if (index + 1 < capacity) @intCast(index + 1) else none };
            }
            self.unused_head = @intCast(old_len);
        }
        var index = self.popUnused();
        while (self.retained_bytes > self.maximum_bytes -| desired.capacity) {
            const evicted = self.evictFree() orelse return error.RecoveryBytesExceeded;
            if (index == null) index = evicted else self.pushUnused(evicted);
        }
        if (index == null) index = self.evictFree();
        const block_index = index orelse return error.RecoveryFull;
        const data = self.allocator.alloc(u8, desired.capacity) catch |err| {
            self.pushUnused(block_index);
            return err;
        };
        self.blocks[block_index] = .{ .data = data, .allocated = true };
        self.retained_bytes += desired.capacity;
        self.allocated_blocks += 1;
        return block_index;
    }

    fn releaseBlock(self: *Recovery, block_index: u32) void {
        const block = &self.blocks[block_index];
        const class = self.desiredCapacity(block.data.len).class;
        block.next = self.free_heads[class];
        self.free_heads[class] = block_index;
    }

    fn takeFree(self: *Recovery, class: usize, capacity: usize) ?u32 {
        var previous: u32 = none;
        var current = self.free_heads[class];
        while (current != none) {
            const block = &self.blocks[current];
            if (block.data.len == capacity) {
                if (previous == none) self.free_heads[class] = block.next else self.blocks[previous].next = block.next;
                block.next = none;
                return current;
            }
            previous = current;
            current = block.next;
        }
        return null;
    }

    fn evictFree(self: *Recovery) ?u32 {
        var class: usize = class_count;
        while (class != 0) {
            class -= 1;
            const index = self.free_heads[class];
            if (index == none) continue;
            const block = &self.blocks[index];
            self.free_heads[class] = block.next;
            self.retained_bytes -= block.data.len;
            self.allocated_blocks -= 1;
            self.allocator.free(block.data);
            block.* = .{};
            return index;
        }
        return null;
    }

    fn popUnused(self: *Recovery) ?u32 {
        if (self.unused_head == none) return null;
        const index = self.unused_head;
        self.unused_head = self.blocks[index].next;
        self.blocks[index].next = none;
        return index;
    }
    fn pushUnused(self: *Recovery, index: u32) void {
        self.blocks[index] = .{ .next = self.unused_head };
        self.unused_head = index;
    }

    fn heapInsert(self: *Recovery, slot_index: u32) void {
        const index: u32 = @intCast(self.heap_len);
        self.heap[self.heap_len] = slot_index;
        self.heap_len += 1;
        self.slotAt(slot_index).heap_index = index;
        self.siftUp(index);
    }
    fn heapRemove(self: *Recovery, raw_index: u32) void {
        const index: usize = raw_index;
        self.heap_len -= 1;
        if (index == self.heap_len) return;
        const moved = self.heap[self.heap_len];
        self.heap[index] = moved;
        self.slotAt(moved).heap_index = @intCast(index);
        if (index != 0 and self.less(moved, self.heap[(index - 1) / 2])) self.siftUp(@intCast(index)) else self.siftDown(@intCast(index));
    }
    fn siftUp(self: *Recovery, raw_index: u32) void {
        var index: usize = raw_index;
        while (index != 0) {
            const parent = (index - 1) / 2;
            if (!self.less(self.heap[index], self.heap[parent])) break;
            self.swapHeap(index, parent);
            index = parent;
        }
    }
    fn siftDown(self: *Recovery, raw_index: u32) void {
        var index: usize = raw_index;
        while (true) {
            const left = index * 2 + 1;
            if (left >= self.heap_len) break;
            const right = left + 1;
            const child = if (right < self.heap_len and self.less(self.heap[right], self.heap[left])) right else left;
            if (!self.less(self.heap[child], self.heap[index])) break;
            self.swapHeap(index, child);
            index = child;
        }
    }
    fn swapHeap(self: *Recovery, a: usize, b: usize) void {
        std.mem.swap(u32, &self.heap[a], &self.heap[b]);
        self.slotAt(self.heap[a]).heap_index = @intCast(a);
        self.slotAt(self.heap[b]).heap_index = @intCast(b);
    }
    fn less(self: Recovery, a: u32, b: u32) bool {
        const left = self.slotAt(a);
        const right = self.slotAt(b);
        return left.deadline_ms < right.deadline_ms or (left.deadline_ms == right.deadline_ms and left.sequence < right.sequence);
    }
};

fn validateRanges(ranges: []const ack.Record, maximum_work: usize) !usize {
    var total: usize = 0;
    var previous: ?ack.Record = null;
    for (ranges) |record| {
        if (record.first > record.last or record.last > uint24.mask) return error.InvalidRange;
        if (previous) |prior| if (record.first <= prior.last) return error.InvalidRange;
        const amount = @as(usize, record.last - record.first) + 1;
        if (amount > maximum_work -| total) return error.WorkLimitExceeded;
        total += amount;
        previous = record;
    }
    return total;
}

fn contains(ranges: []const ack.Record, sequence: u32) bool {
    var low: usize = 0;
    var high = ranges.len;
    while (low < high) {
        const middle = low + (high - low) / 2;
        const record = ranges[middle];
        if (sequence < record.first) high = middle else if (sequence > record.last) low = middle + 1 else return true;
    }
    return false;
}

test "recovery ring, duplicate ACKs, and deadlines" {
    var recovery = try Recovery.init(std.testing.allocator, 2, 1152, 3, 576);
    defer recovery.deinit();
    try recovery.track(0xffffff, "one", 7, 10, 50);
    try recovery.track(0, "two", 8, 10, 50);
    try std.testing.expectError(error.RecoveryFull, recovery.track(1, "x", 1, 10, 50));
    const records = [_]ack.Record{.{ .first = 0xffffff, .last = 0xffffff }};
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&records, 30, 4)).packets);
    try std.testing.expectEqual(@as(usize, 0), (try recovery.acknowledge(&records, 40, 4)).packets);
    var due: [2]Due = undefined;
    try std.testing.expectEqual(@as(usize, 1), recovery.collectDue(61, 50, &due, 2).items.len);
    try std.testing.expectEqualStrings("two", due[0].data);
    try std.testing.expectEqual(@as(?u64, 161), recovery.nextDeadline());
}

test "timeouts back off while NACK retransmits do not" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 8, 576);
    defer recovery.deinit();
    recovery.maximum_delay_ms = 300;
    try recovery.track(0, "data", 4, 0, 50);
    var due: [1]Due = undefined;
    for ([_]u64{ 50, 150, 350, 650, 950 }) |deadline| {
        try std.testing.expectEqual(deadline, recovery.nextDeadline().?);
        try std.testing.expect(recovery.collectDue(deadline, 50, &due, 1).items[0].timed_out);
    }
    const now = recovery.nextDeadline().? - 1;
    try std.testing.expectEqual(@as(usize, 1), try recovery.markNack(&.{.{ .first = 0, .last = 0 }}, now, 1));
    try std.testing.expectEqual(@as(usize, 0), try recovery.markNack(&.{.{ .first = 0, .last = 0 }}, now, 1));
    const nacked = recovery.collectDue(now, 50, &due, 1);
    try std.testing.expect(!nacked.items[0].timed_out);
    try std.testing.expectEqual(now + 300, recovery.nextDeadline().?);
}

test "free slots stop at a pinned wrap alias" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 3, 576);
    defer recovery.deinit();
    try std.testing.expectEqual(@as(usize, 4), recovery.freeSlots(0, 8));
    try recovery.track(2, "pinned", 6, 0, 10);
    try std.testing.expectEqual(@as(usize, 2), recovery.freeSlots(0, 8));
    try std.testing.expectEqual(@as(usize, 0), recovery.freeSlots(6, 8));
    try std.testing.expectEqual(@as(usize, 1), recovery.freeSlots(3, 1));
    try std.testing.expectEqual(@as(usize, 3), recovery.freeSlots(0xffffff, 8));
}

test "an ACK naming the first send still samples RTT after a resend" {
    var recovery = try Recovery.init(std.testing.allocator, 8, 4608, 8, 576);
    defer recovery.deinit();
    try recovery.track(3, "\x84\x03\x00\x00a", 5, 0, 50);
    try recovery.track(4, "\x84\x04\x00\x00b", 5, 0, 50);
    var next: u32 = 5;
    var due: [2]Due = undefined;
    try std.testing.expectEqual(@as(usize, 2), recovery.collectDueResequenced(50, 50, &due, 2, &next).items.len);
    const original = try recovery.acknowledge(&.{.{ .first = 3, .last = 3 }}, 90, 8);
    try std.testing.expectEqual(@as(?u64, 90), original.rtt_sample_ms);
    const resent = try recovery.acknowledge(&.{.{ .first = 6, .last = 6 }}, 90, 8);
    try std.testing.expectEqual(@as(usize, 1), resent.packets);
    try std.testing.expectEqual(@as(?u64, null), resent.rtt_sample_ms);
}

test "resends move to a fresh sequence and keep their state" {
    var recovery = try Recovery.init(std.testing.allocator, 8, 4608, 8, 576);
    defer recovery.deinit();
    try recovery.track(3, "\x84\x03\x00\x00a", 5, 0, 50);
    try recovery.track(4, "\x84\x04\x00\x00b", 5, 0, 60);
    var next: u32 = 5;
    var due: [1]Due = undefined;
    const batch = recovery.collectDueResequenced(50, 50, &due, 1, &next);
    try std.testing.expectEqual(@as(u32, 5), batch.items[0].sequence);
    try std.testing.expectEqualSlices(u8, "\x84\x05\x00\x00a", batch.items[0].data);
    try std.testing.expectEqual(@as(u32, 6), next);
    try std.testing.expectEqual(@as(usize, 2), recovery.count());
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 3, .last = 3 }}, 60, 8)).packets);
    try std.testing.expectEqual(@as(usize, 0), (try recovery.acknowledge(&.{.{ .first = 5, .last = 5 }}, 60, 8)).packets);
    const acked = try recovery.acknowledge(&.{.{ .first = 4, .last = 5 }}, 70, 8);
    try std.testing.expectEqual(@as(usize, 1), acked.packets);
    try std.testing.expectEqual(@as(?u64, 70), acked.rtt_sample_ms);
    try std.testing.expectEqual(@as(usize, 0), recovery.count());

    next = 10;
    try recovery.track(1, "\x84\x01\x00\x00d", 5, 100, 50);
    _ = recovery.collectDueResequenced(150, 50, &due, 1, &next);
    try recovery.track(17, "\x84\x11\x00\x00e", 5, 150, 50);
    try std.testing.expectEqual(@as(usize, 0), (try recovery.acknowledge(&.{.{ .first = 1, .last = 1 }}, 160, 8)).packets);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 17, .last = 17 }}, 160, 8)).packets);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 10, .last = 10 }}, 160, 8)).packets);
    try std.testing.expectEqual(@as(usize, 0), recovery.count());
    try std.testing.expectEqual(@as(?u64, null), recovery.nextDeadline());

    next = 0xffffff;
    try recovery.track(2, "\x84\x02\x00\x00c", 5, 0, 50);
    const wrapped = recovery.collectDueResequenced(50, 50, &due, 1, &next);
    try std.testing.expectEqual(@as(u32, 0xffffff), wrapped.items[0].sequence);
    try std.testing.expectEqual(@as(u32, 0), next);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 0xffffff, .last = 0xffffff }}, 60, 8)).packets);
}

test "retransmission skips an occupied sequence slot" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 8, 576);
    defer recovery.deinit();
    try recovery.track(1, "\x84\x01\x00\x00a", 5, 0, 1);
    try recovery.track(2, "\x84\x02\x00\x00b", 5, 0, 100);
    var next: u32 = 2;
    var due: [1]Due = undefined;
    const batch = recovery.collectDueResequenced(1, 1, &due, 1, &next);
    try std.testing.expectEqual(@as(u32, 3), batch.items[0].sequence);
    try std.testing.expectEqual(@as(u32, 4), next);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 3, .last = 3 }}, 2, 4)).packets);
    try std.testing.expectEqual(@as(usize, 1), recovery.count());
}

test "full recovery ring retransmits with a fresh sequence" {
    var recovery = try Recovery.init(std.testing.allocator, 2, 1152, 8, 576);
    defer recovery.deinit();
    try recovery.track(0, "\x84\x00\x00\x00a", 5, 0, 1);
    try recovery.track(1, "\x84\x01\x00\x00b", 5, 0, 100);
    var next: u32 = 2;
    var due: [1]Due = undefined;
    const batch = recovery.collectDueResequenced(1, 1, &due, 1, &next);
    try std.testing.expectEqual(@as(u32, 4), batch.items[0].sequence);
    try std.testing.expectEqual(@as(u32, 5), next);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 4, .last = 4 }}, 2, 2)).packets);
    try std.testing.expectEqual(@as(usize, 1), recovery.count());
    try recovery.track(6, "\x84\x06\x00\x00c", 5, 2, 100);
    next = 7;
    try std.testing.expectEqual(@as(u32, 9), recovery.collectDueResequenced(100, 1, &due, 1, &next).items[0].sequence);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 1, .last = 1 }}, 101, 2)).packets);
    try std.testing.expectEqual(@as(usize, 1), recovery.count());
}

test "repeated resends survive ring collisions wrap and long abandon timeouts" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 8, 576);
    defer recovery.deinit();
    recovery.minimum_abandon_ms = std.math.maxInt(u32);
    try recovery.track(0xfffffe, "\x84\xfe\xff\xffa", 5, 0, 1);
    try recovery.track(3, "\x84\x03\x00\x00b", 5, 0, 1);
    var next: u32 = 0xffffff;
    var due: [2]Due = undefined;
    const collision = recovery.collectDueResequenced(1, 1, &due, 2, &next);
    try std.testing.expectEqual(@as(usize, 2), collision.items.len);
    try std.testing.expectEqual(@as(u32, 2), next);
    // Simulate an unreliable send using the blocked sequence.
    next = 0;
    for (0..300) |iteration| {
        const batch = recovery.collectDueResequenced((iteration + 1) * 5000, 1, &due, 2, &next);
        try std.testing.expectEqual(@as(usize, 2), batch.items.len);
        try std.testing.expectEqual(@as(usize, 0), batch.exhausted);
        try std.testing.expectEqual(@as(usize, 2), recovery.count());
        try std.testing.expectEqual(@as(usize, 10), recovery.payloadBytes());
        for (batch.items) |item| {
            const wire_sequence = @as(u32, item.data[1]) | (@as(u32, item.data[2]) << 8) | (@as(u32, item.data[3]) << 16);
            try std.testing.expectEqual(item.sequence, wire_sequence);
        }
    }
    const current = due[0].sequence;
    const previous = recovery.find(current).?.previous;
    try std.testing.expect(previous != none);
    try std.testing.expectEqual(@as(usize, 0), try recovery.markNack(&.{.{ .first = previous, .last = previous }}, 1_500_001, 4));
    const result = try recovery.acknowledge(&.{.{ .first = current, .last = current }}, 1_500_001, 4);
    try std.testing.expectEqual(@as(usize, 1), result.packets);
    try std.testing.expectEqual(@as(usize, 5), result.bytes);
    try std.testing.expectEqual(@as(?u64, null), result.rtt_sample_ms);
    const other = due[1].sequence;
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = other, .last = other }}, 1_500_001, 4)).packets);
    try std.testing.expectEqual(@as(usize, 0), recovery.count());
}

test "a pinned slot is expedited once" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 8, 576);
    defer recovery.deinit();
    try recovery.track(2, "pinned", 6, 0, 50);
    try std.testing.expect(recovery.expedite(0, 2, 1));
    var due: [1]Due = undefined;
    try std.testing.expectEqual(@as(usize, 1), recovery.collectDue(1, 50, &due, 1).items.len);
    try std.testing.expect(!recovery.expedite(0, 2, 1));
    try std.testing.expect(!recovery.expedite(0, 0, 1));
    try std.testing.expectEqual(@as(?u64, 51), recovery.nextDeadline());
}

test "ring rejects delayed wrap aliases" {
    var recovery = try Recovery.init(std.testing.allocator, 2, 1152, 3, 576);
    defer recovery.deinit();
    try recovery.track(0xffffff, "old", 3, 0, 10);
    try recovery.track(0, "new", 3, 0, 20);
    try std.testing.expectError(error.RecoveryFull, recovery.track(1, "collision", 9, 0, 10));
    const old = [_]ack.Record{.{ .first = 0xffffff, .last = 0xffffff }};
    _ = try recovery.acknowledge(&old, 1, 1);
    try recovery.track(1, "replacement", 9, 1, 10);
    try std.testing.expectEqual(@as(usize, 0), (try recovery.acknowledge(&old, 2, 1)).packets);
    try std.testing.expectEqual(@as(usize, 2), recovery.count());
}

test "wire buffers are lazy, bounded, and reused" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 3, 576);
    defer recovery.deinit();
    try std.testing.expectEqual(@as(usize, 0), recovery.retainedCapacity());
    try recovery.track(1, "first", 5, 0, 10);
    const retained = recovery.retainedCapacity();
    const record = [_]ack.Record{.{ .first = 1, .last = 1 }};
    _ = try recovery.acknowledge(&record, 1, 1);
    try recovery.track(2, "again", 5, 0, 10);
    try std.testing.expectEqual(@as(usize, 1), recovery.allocatedBlockCount());
    try std.testing.expectEqual(retained, recovery.retainedCapacity());
}

fn checkMetadataGrowth(allocator: std.mem.Allocator) !void {
    var recovery = try Recovery.init(allocator, 65, 65 * 576, 8, 576);
    defer recovery.deinit();
    try std.testing.expectEqual(@as(usize, 0), recovery.heap.len);
    try std.testing.expectEqual(@as(usize, 0), recovery.blocks.len);
    for (0..17) |sequence| try recovery.track(@intCast(sequence), "\x84\x00\x00\x00x", 5, 0, 50);
    var next: u32 = 17;
    var due: [1]Due = undefined;
    _ = recovery.collectDueResequenced(50, 50, &due, 1, &next);
    try std.testing.expectEqual(@as(u32, 17), due[0].sequence);
    for (18..41) |sequence| try recovery.track(@intCast(sequence), "\x84\x00\x00\x00x", 5, 50, 50);
    try std.testing.expectEqual(@as(usize, 40), recovery.count());
    try std.testing.expect(recovery.heap.len >= 40 and recovery.heap.len <= 65);
    try std.testing.expect(recovery.blocks.len >= 40 and recovery.blocks.len <= 65);
    try std.testing.expectEqual(@as(usize, 1), (try recovery.acknowledge(&.{.{ .first = 0, .last = 0 }}, 60, 65)).packets);
    try std.testing.expectEqual(@as(usize, 39), (try recovery.acknowledge(&.{.{ .first = 1, .last = 40 }}, 60, 65)).packets);
    try std.testing.expectEqual(@as(usize, 0), recovery.count());
    try std.testing.expectEqual(@as(?u64, null), recovery.nextDeadline());
}

test "recovery metadata grows without moving sequence slots or losing old ACK aliases" {
    try allocation_failures.check(checkMetadataGrowth);
}

test "duplicate NACKs are idempotent" {
    var recovery = try Recovery.init(std.testing.allocator, 2, 1152, 3, 576);
    defer recovery.deinit();
    try recovery.track(7, "wire", 4, 0, 100);
    const record = [_]ack.Record{.{ .first = 7, .last = 7 }};
    try std.testing.expectEqual(@as(usize, 1), try recovery.markNack(&record, 10, 1));
    try std.testing.expectEqual(@as(usize, 0), try recovery.markNack(&record, 10, 1));
    try std.testing.expectEqual(@as(?u64, 10), recovery.nextDeadline());
}

test "deadline heap inspects only due records" {
    var recovery = try Recovery.init(std.testing.allocator, 8, 4608, 3, 576);
    defer recovery.deinit();
    for (0..8) |sequence| try recovery.track(@intCast(sequence), "x", 1, 0, @intCast(10 + sequence));
    var due: [2]Due = undefined;
    const first = recovery.collectDue(10, 100, &due, 2);
    try std.testing.expectEqual(@as(usize, 1), first.inspected);
    try std.testing.expectEqual(@as(u32, 0), first.items[0].sequence);
    try std.testing.expectEqual(@as(?u64, 11), recovery.nextDeadline());
}

test "exhaustion waits for the minimum abandon age" {
    var recovery = try Recovery.init(std.testing.allocator, 1, 576, 2, 576);
    defer recovery.deinit();
    recovery.minimum_abandon_ms = 1000;
    try recovery.track(1, "x", 1, 0, 50);
    var due: [1]Due = undefined;
    var now: u64 = 0;
    for (0..6) |_| {
        now = recovery.nextDeadline().?;
        const batch = recovery.collectDue(now, 50, &due, 1);
        if (now >= 1000) break;
        try std.testing.expectEqual(@as(usize, 0), batch.exhausted);
        try std.testing.expectEqual(@as(usize, 1), batch.items.len);
    }
    try std.testing.expect(now >= 1000);
    try std.testing.expectEqual(@as(usize, 1), recovery.collectDue(now, 50, &due, 1).exhausted);
}

test "retransmission exhaustion and clock saturation" {
    var recovery = try Recovery.init(std.testing.allocator, 1, 576, 2, 576);
    defer recovery.deinit();
    try recovery.track(1, "x", 1, std.math.maxInt(u64) - 1, 50);
    var due: [1]Due = undefined;
    const timed_out = recovery.collectDue(std.math.maxInt(u64), 50, &due, 1);
    try std.testing.expectEqual(@as(usize, 1), timed_out.items.len);
    try std.testing.expectEqual(@as(usize, 1), recovery.collectDue(std.math.maxInt(u64), 50, &due, 1).exhausted);
    try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), recovery.nextDeadline());

    var timeout = try Recovery.init(std.testing.allocator, 1, 576, 3, 576);
    defer timeout.deinit();
    try timeout.track(2, "y", 1, 0, 1);
    try std.testing.expect(timeout.collectDue(2, 1, &due, 1).items[0].timed_out);
}

test "range work rejection is atomic" {
    var recovery = try Recovery.init(std.testing.allocator, 4, 2304, 3, 576);
    defer recovery.deinit();
    for (0..3) |sequence| try recovery.track(@intCast(sequence), "x", 1, 0, 10);
    const range = [_]ack.Record{.{ .first = 0, .last = 2 }};
    try std.testing.expectError(error.WorkLimitExceeded, recovery.acknowledge(&range, 1, 2));
    try std.testing.expectEqual(@as(usize, 3), recovery.count());
}

fn checkAllocationFailures(allocator: std.mem.Allocator) !void {
    var recovery = try Recovery.init(allocator, 4, 2304, 3, 576);
    defer recovery.deinit();
    try recovery.track(1, "wire", 4, 0, 10);
    const record = [_]ack.Record{.{ .first = 1, .last = 1 }};
    _ = try recovery.acknowledge(&record, 1, 1);
}

test "recovery cleans up after every allocation failure" {
    try allocation_failures.check(checkAllocationFailures);
}

test "untrack repairs deadlines and active teardown releases storage" {
    var recovery = try Recovery.init(std.testing.allocator, 2, 1152, 3, 576);
    try recovery.track(1, "one", 4, 0, 10);
    try recovery.track(2, "two", 5, 0, 20);
    try std.testing.expectEqual(@as(?usize, 4), recovery.untrack(1));
    try std.testing.expectEqual(@as(?u64, 20), recovery.nextDeadline());
    try std.testing.expectEqual(@as(?usize, null), recovery.untrack(1));
    recovery.deinit();
}

fn backedOffRecovery(count: u32) !Recovery {
    var value = try Recovery.init(std.testing.allocator, 16, 16 * 64, 8, 64);
    errdefer value.deinit();
    for (0..count) |sequence| try value.track(@intCast(sequence), "data", 4, 0, 100);
    var due: [16]Due = undefined;
    var next = count;
    var now: u64 = 100;
    // Every copy times out, as when all ACKs are lost.
    for (0..5) |_| {
        try std.testing.expectEqual(@as(usize, count), value.collectDueResequenced(now, 100, &due, 16, &next).items.len);
        now = value.nextDeadline().?;
    }
    return value;
}

test "an ACK clears the timeout backoff of everything still waiting" {
    var value = try backedOffRecovery(4);
    defer value.deinit();
    const silent_until = value.nextDeadline().?;
    try std.testing.expect(silent_until >= 6200);
    const acked = value.slotAt(value.heap[0]).sequence;
    try std.testing.expectEqual(@as(usize, 1), (try value.acknowledge(&.{.{ .first = acked, .last = acked }}, 3200, 16)).packets);
    value.resetBackoff(3200, 100);
    try std.testing.expectEqual(@as(?u64, 3300), value.nextDeadline());
    var due: [16]Due = undefined;
    try std.testing.expectEqual(@as(usize, 3), value.collectDue(3300, 100, &due, 16).items.len);
    try std.testing.expectEqual(@as(?u64, 3500), value.nextDeadline());
}

test "a peer that keeps sending gets one probe per timeout instead of silence" {
    var value = try backedOffRecovery(4);
    defer value.deinit();
    var due: [16]Due = undefined;
    const start = value.last_timeout_ms;
    value.probe(start + 1, 100);
    try std.testing.expectEqual(@as(usize, 0), value.collectDue(start + 99, 100, &due, 16).items.len);
    try std.testing.expectEqual(@as(usize, 1), value.collectDue(start + 100, 100, &due, 16).items.len);
    for (101..200) |offset| value.probe(start + offset, 100);
    try std.testing.expectEqual(@as(usize, 0), value.collectDue(start + 199, 100, &due, 16).items.len);
    try std.testing.expectEqual(@as(usize, 1), value.collectDue(start + 200, 100, &due, 16).items.len);
}

test "NACK budgets leave excess packets to their timers" {
    var value = try Recovery.init(std.testing.allocator, 16, 16 * 64, 8, 64);
    defer value.deinit();
    for (0..8) |sequence| try value.track(@intCast(sequence), "data", 4, 0, 100);
    value.nack_budget = 3;
    try std.testing.expectEqual(@as(usize, 3), try value.markNack(&.{.{ .first = 0, .last = 7 }}, 10, 16));
    value.nack_budget = 2;
    try std.testing.expectEqual(@as(usize, 2), try value.markNack(&.{.{ .first = 0, .last = 15 }}, 10, 16));
    var due: [16]Due = undefined;
    try std.testing.expectEqual(@as(usize, 5), value.collectDue(10, 100, &due, 16).items.len);
    try std.testing.expectEqual(@as(usize, 3), value.collectDue(100, 100, &due, 16).items.len);
}

test "slot pages follow the datagrams in flight" {
    var value = try Recovery.init(std.testing.allocator, 1024, 1024 * 64, 8, 64);
    defer value.deinit();
    const Pages = struct {
        fn mapped(recovery: Recovery) usize {
            var count: usize = 0;
            for (recovery.pages) |page| count += @intFromBool(page != null);
            return count;
        }
    };
    var next: u32 = 0xffff00;
    var due: [1]Due = undefined;
    for (0..4096) |round| {
        const sequence = next;
        try value.track(sequence, "\x84\x00\x00\x00x", 5, round, 10);
        next = uint24.add(next, 1);
        // Leave an alias behind on some rounds.
        if (round % 3 == 0) _ = value.collectDueResequenced(round + 10, 10, &due, 1, &next);
        try std.testing.expect(Pages.mapped(value) <= 2);
        const newest = uint24.sub(next, 1);
        const acked = if (round % 6 == 0) sequence else newest;
        try std.testing.expectEqual(@as(usize, 1), (try value.acknowledge(&.{.{ .first = acked, .last = acked }}, round + 11, 1024)).packets);
        try std.testing.expectEqual(@as(usize, 0), Pages.mapped(value));
    }
}

test "a drained burst returns its memory" {
    var value = try Recovery.init(std.testing.allocator, 1024, 1024 * 1464, 8, 1464);
    defer value.deinit();
    const wire: [1464]u8 = @splat(0x84);
    for (0..1000) |sequence| try value.track(@intCast(sequence), &wire, wire.len, 0, 10);
    try std.testing.expectEqual(@as(usize, 1000), (try value.acknowledge(&.{.{ .first = 0, .last = 999 }}, 5, 4096)).packets);
    try std.testing.expectEqual(@as(usize, 0), value.retainedCapacity());
    try std.testing.expectEqual(@as(usize, 0), value.blocks.len);
    try value.track(1000, &wire, wire.len, 0, 10);
    try std.testing.expectEqual(@as(usize, 1), value.count());
}

fn checkResendAllocationFailures(allocator: std.mem.Allocator) !void {
    var value = try Recovery.init(allocator, 128, 128 * 64, 8, 64);
    defer value.deinit();
    for (0..32) |sequence| try value.track(@intCast(sequence), "\x84\x00\x00\x00x", 5, 0, 10);
    var next: u32 = 32;
    var due: [32]Due = undefined;
    // Resends must work even when no page can be allocated.
    try std.testing.expectEqual(@as(usize, 32), value.collectDueResequenced(10, 10, &due, 32, &next).items.len);
    for (due) |item| try std.testing.expectEqual(@as(usize, 1), (try value.acknowledge(&.{.{ .first = item.sequence, .last = item.sequence }}, 20, 1)).packets);
    try std.testing.expectEqual(@as(usize, 0), value.count());
}

test "resends survive page allocation failures" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var value = try Recovery.init(failing.allocator(), 128, 128 * 64, 8, 64);
    defer value.deinit();
    try value.track(0, "\x84\x00\x00\x00x", 5, 0, 10);
    var next: u32 = 40;
    var due: [1]Due = undefined;
    failing.fail_index = failing.alloc_index;
    try std.testing.expectEqual(@as(usize, 1), value.collectDueResequenced(10, 10, &due, 1, &next).items.len);
    try std.testing.expectEqual(@as(u32, 128), due[0].sequence);
    try std.testing.expectEqual(@as(usize, 1), (try value.acknowledge(&.{.{ .first = 0, .last = 0 }}, 20, 1)).packets);
    failing.fail_index = std.math.maxInt(usize);
    try checkResendAllocationFailures(std.testing.allocator);
}

test "a slot stays within one cache line" {
    try std.testing.expect(@sizeOf(Slot) <= 64);
}
