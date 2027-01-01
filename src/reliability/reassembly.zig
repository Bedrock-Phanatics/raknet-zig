const std = @import("std");

const OwnedPayload = @import("../payload.zig").OwnedPayload;
const time = @import("../util/time.zig");
const frame = @import("../protocol/frame.zig");
const allocation_failures = @import("../util/allocation_failures.zig");

const none = std.math.maxInt(u32);
const class_sizes = [_]usize{ 64, 256, 576, 1200 };
const retained_block_parts = 256;
/// Fragment storage kept once no message is incomplete.
const idle_retained_bytes = 16 * 1024;

pub const Metadata = packed struct(u64) {
    reliability: frame.Reliability = .unreliable,
    order_index: u24 = 0,
    sequence_index: u24 = 0,
    order_channel: u8 = 0,
    padding: u5 = 0,
};

const Fragment = struct {
    data: ?[]u8 = null,
    storage: []u8 = &.{},
};

const Assembly = struct {
    active: bool = false,
    id: u16 = 0,
    count: u32 = 0,
    received: u32 = 0,
    bytes: usize = 0,
    deadline_ms: u64 = 0,
    heap_index: u32 = none,
    metadata: Metadata = .{},
};

pub const ScatterPayload = struct {
    owner: *const Reassembler,
    slot: usize,
    fragment_count: usize,
    total_bytes: usize,

    pub fn count(self: ScatterPayload) usize {
        return self.fragment_count;
    }

    pub fn get(self: ScatterPayload, index: usize) []const u8 {
        return self.owner.fragmentSlice(self.slot)[index].data.?;
    }
};

pub const ScatterFn = *const fn (*anyopaque, ScatterPayload) error{ApplicationFailure}!void;

pub const Limits = struct {
    maximum_parts: usize,
    maximum_bytes: usize,
    maximum_concurrent: usize,
    maximum_total_bytes: usize,
    maximum_total_parts: usize,
    timeout_ms: u32,

    pub fn validate(self: Limits) !void {
        if (self.maximum_parts < 2 or self.maximum_parts > std.math.maxInt(u32) or self.maximum_bytes == 0 or self.maximum_concurrent == 0 or
            self.maximum_concurrent > std.math.maxInt(u32) or self.maximum_total_bytes < self.maximum_bytes or self.timeout_ms == 0) return error.InvalidConfiguration;
        if (self.maximum_total_parts < self.maximum_parts) return error.InvalidConfiguration;
    }
};

pub const ExpiryBatch = struct { expired: usize, inspected: usize, reliable_expired: usize = 0 };

pub const Reassembler = struct {
    allocator: std.mem.Allocator,
    limits: Limits,
    assemblies: []Assembly,
    fragment_blocks: [][]Fragment,
    heap: []u32,
    assembly_count: usize = 0,
    heap_len: usize = 0,
    total_bytes: usize = 0,
    total_parts: usize = 0,
    retained_bytes: usize = 0,

    pub fn init(allocator: std.mem.Allocator, limits: Limits) !Reassembler {
        try limits.validate();
        return .{ .allocator = allocator, .limits = limits, .assemblies = &.{}, .fragment_blocks = &.{}, .heap = &.{} };
    }

    fn ensureMetadata(self: *Reassembler) !void {
        const old_len = self.assemblies.len;
        if (self.assembly_count < old_len) return;
        const allocator = self.allocator;
        const len = @min(self.limits.maximum_concurrent, @max(4, old_len * 2));
        const assemblies = try allocator.alloc(Assembly, len);
        errdefer allocator.free(assemblies);
        const fragment_blocks = try allocator.alloc([]Fragment, len);
        errdefer allocator.free(fragment_blocks);
        const heap = try allocator.alloc(u32, len);
        @memcpy(assemblies[0..old_len], self.assemblies);
        @memset(assemblies[old_len..], .{});
        @memcpy(fragment_blocks[0..old_len], self.fragment_blocks);
        @memset(fragment_blocks[old_len..], &.{});
        @memcpy(heap[0..self.heap_len], self.heap[0..self.heap_len]);
        allocator.free(self.assemblies);
        allocator.free(self.fragment_blocks);
        allocator.free(self.heap);
        self.assemblies = assemblies;
        self.fragment_blocks = fragment_blocks;
        self.heap = heap;
    }

    pub fn deinit(self: *Reassembler) void {
        for (0..self.assemblies.len) |slot| if (self.assemblies[slot].active) self.freeFragments(slot);
        for (self.fragment_blocks) |block| {
            for (block) |fragment| if (fragment.storage.len != 0) self.allocator.free(fragment.storage);
            if (block.len != 0) self.allocator.free(block);
        }
        self.allocator.free(self.heap);
        self.allocator.free(self.fragment_blocks);
        self.allocator.free(self.assemblies);
        self.* = undefined;
    }

    pub fn count(self: Reassembler) usize {
        return self.assembly_count;
    }

    pub fn payloadBytes(self: Reassembler) usize {
        return self.total_bytes;
    }

    pub fn retainedCapacity(self: Reassembler) usize {
        return self.retained_bytes;
    }

    pub fn push(self: *Reassembler, id: u16, count_value: u32, index: u32, payload: []const u8, now_ms: u64) !?OwnedPayload {
        return self.pushWithMetadata(id, count_value, index, payload, .{}, now_ms);
    }

    pub fn pushWithMetadata(self: *Reassembler, id: u16, count_value: u32, index: u32, payload: []const u8, metadata: Metadata, now_ms: u64) !?OwnedPayload {
        const slot = try self.retain(id, count_value, index, payload, metadata, now_ms);
        if (slot == null or self.assemblies[slot.?].received != self.assemblies[slot.?].count) return null;
        return try self.finish(slot.?);
    }

    pub fn pushScatter(self: *Reassembler, id: u16, count_value: u32, index: u32, payload: []const u8, now_ms: u64, context: *anyopaque, consume: ScatterFn) !bool {
        const slot = try self.retain(id, count_value, index, payload, .{}, now_ms);
        if (slot == null or self.assemblies[slot.?].received != self.assemblies[slot.?].count) return false;
        const assembly = self.assemblies[slot.?];
        try consume(context, .{ .owner = self, .slot = slot.?, .fragment_count = assembly.count, .total_bytes = assembly.bytes });
        self.remove(slot.?);
        return true;
    }

    fn retain(self: *Reassembler, id: u16, count_value: u32, index: u32, payload: []const u8, metadata: Metadata, now_ms: u64) !?usize {
        if (count_value < 2 or count_value > self.limits.maximum_parts or index >= count_value) return error.InvalidSplit;
        if (payload.len > self.limits.maximum_bytes) return error.InvalidSplit;

        var slot = self.find(id);
        if (slot != null and self.assemblies[slot.?].count != count_value) {
            // Delayed unreliable fragments can reuse split IDs.
            if (!metadata.reliability.hasReliableIndex() and !self.assemblies[slot.?].metadata.reliability.hasReliableIndex()) return null;
            self.remove(slot.?);
            return error.ConflictingFragment;
        }
        if (slot != null and !std.meta.eql(self.assemblies[slot.?].metadata, metadata)) {
            self.remove(slot.?);
            return error.ConflictingFragment;
        }
        var created = false;
        if (slot == null) {
            if (self.assembly_count == self.limits.maximum_concurrent) return error.TooManyAssemblies;
            if (count_value > self.limits.maximum_total_parts - self.total_parts) return error.SplitBudgetExceeded;
            if (payload.len > self.limits.maximum_total_bytes - self.total_bytes) return error.SplitBudgetExceeded;
            try self.ensureMetadata();
            slot = self.freeSlot() orelse return error.InternalInvariant;
            try self.ensureFragmentBlock(slot.?, count_value);
            const deadline_ms = time.deadline(now_ms, self.limits.timeout_ms);
            self.assemblies[slot.?] = .{ .active = true, .id = id, .count = count_value, .deadline_ms = deadline_ms, .metadata = metadata };
            self.assembly_count += 1;
            self.total_parts += count_value;
            self.heapInsert(slot.?);
            created = true;
        }
        errdefer if (created) self.remove(slot.?);

        const assembly = &self.assemblies[slot.?];
        const fragment = &self.fragmentSlice(slot.?)[index];
        if (fragment.data) |existing| {
            if (!std.mem.eql(u8, existing, payload)) {
                self.remove(slot.?);
                return error.ConflictingFragment;
            }
            return slot;
        }
        if (payload.len > self.limits.maximum_bytes - assembly.bytes) {
            self.remove(slot.?);
            return error.ReassemblyLimitExceeded;
        }
        if (payload.len > self.limits.maximum_total_bytes - self.total_bytes) return error.SplitBudgetExceeded;
        if (payload.len != 0) try self.ensureFragmentStorage(fragment, payload.len);
        @memcpy(fragment.storage[0..payload.len], payload);
        fragment.data = fragment.storage[0..payload.len];
        assembly.received += 1;
        assembly.bytes += payload.len;
        self.total_bytes += payload.len;
        self.updateDeadline(slot.?, now_ms);
        return slot;
    }

    fn finish(self: *Reassembler, slot: usize) !OwnedPayload {
        const assembly = self.assemblies[slot];
        const output = try self.allocator.alloc(u8, assembly.bytes);
        errdefer self.allocator.free(output);
        var offset: usize = 0;
        for (self.fragmentSlice(slot)[0..assembly.count]) |fragment| {
            const bytes = fragment.data orelse return error.InternalInvariant;
            @memcpy(output[offset..][0..bytes.len], bytes);
            offset += bytes.len;
        }
        self.remove(slot);
        return .{ .allocator = self.allocator, .bytes = output };
    }

    pub fn expire(self: *Reassembler, now_ms: u64, maximum_work: usize) ExpiryBatch {
        var expired: usize = 0;
        var reliable_expired: usize = 0;
        while (expired < maximum_work and self.heap_len != 0) {
            const slot = self.heap[0];
            if (!time.reached(now_ms, self.assemblies[slot].deadline_ms)) break;
            reliable_expired += @intFromBool(self.assemblies[slot].metadata.reliability.hasReliableIndex());
            self.remove(slot);
            expired += 1;
        }
        return .{ .expired = expired, .inspected = expired, .reliable_expired = reliable_expired };
    }

    pub fn nextDeadline(self: Reassembler) ?u64 {
        return if (self.heap_len == 0) null else self.assemblies[self.heap[0]].deadline_ms;
    }

    fn find(self: Reassembler, id: u16) ?usize {
        for (self.assemblies, 0..) |assembly, slot| if (assembly.active and assembly.id == id) return slot;
        return null;
    }

    fn freeSlot(self: Reassembler) ?usize {
        for (self.assemblies, 0..) |assembly, slot| if (!assembly.active) return slot;
        return null;
    }

    fn fragmentSlice(self: Reassembler, slot: usize) []Fragment {
        return self.fragment_blocks[slot];
    }

    fn ensureFragmentBlock(self: *Reassembler, slot: usize, count_value: u32) !void {
        const needed: usize = count_value;
        if (self.fragment_blocks[slot].len >= needed) return;
        const capacity = @min(self.limits.maximum_parts, std.math.ceilPowerOfTwo(usize, needed) catch self.limits.maximum_parts);
        const replacement = try self.allocator.alloc(Fragment, capacity);
        @memset(replacement, .{});
        if (self.fragment_blocks[slot].len != 0) {
            for (self.fragment_blocks[slot]) |fragment| {
                if (fragment.storage.len != 0) {
                    self.retained_bytes -= fragment.storage.len;
                    self.allocator.free(fragment.storage);
                }
            }
            self.allocator.free(self.fragment_blocks[slot]);
        }
        self.fragment_blocks[slot] = replacement;
    }

    fn ensureFragmentStorage(self: *Reassembler, fragment: *Fragment, len: usize) !void {
        const capacity = storageCapacity(len);
        if (fragment.storage.len == capacity) return;
        const replacement = try self.allocator.alloc(u8, capacity);
        if (fragment.storage.len != 0) {
            self.retained_bytes -= fragment.storage.len;
            self.allocator.free(fragment.storage);
        }
        fragment.storage = replacement;
        self.retained_bytes += replacement.len;
    }

    fn updateDeadline(self: *Reassembler, slot: usize, now_ms: u64) void {
        self.assemblies[slot].deadline_ms = time.deadline(now_ms, self.limits.timeout_ms);
        const position = self.assemblies[slot].heap_index;
        self.siftDown(position);
        self.siftUp(self.assemblies[slot].heap_index);
    }

    fn remove(self: *Reassembler, slot: usize) void {
        if (!self.assemblies[slot].active) return;
        self.heapRemove(self.assemblies[slot].heap_index);
        self.freeFragments(slot);
        self.total_parts -= self.assemblies[slot].count;
        self.assemblies[slot] = .{};
        self.assembly_count -= 1;
        const block = self.fragment_blocks[slot];
        if (block.len > retained_block_parts) {
            for (block) |fragment| if (fragment.storage.len != 0) {
                self.retained_bytes -= fragment.storage.len;
                self.allocator.free(fragment.storage);
            };
            self.allocator.free(block);
            self.fragment_blocks[slot] = &.{};
        }
        self.releaseIdle();
    }

    // Completed messages reuse their buffers, but a drained burst should not keep them.
    fn releaseIdle(self: *Reassembler) void {
        if (self.assembly_count != 0 or self.retained_bytes <= idle_retained_bytes) return;
        for (self.fragment_blocks) |*block| {
            for (block.*) |fragment| if (fragment.storage.len != 0) self.allocator.free(fragment.storage);
            self.allocator.free(block.*);
            block.* = &.{};
        }
        self.retained_bytes = 0;
    }

    fn freeFragments(self: *Reassembler, slot: usize) void {
        const bytes = self.assemblies[slot].bytes;
        for (self.fragmentSlice(slot)[0..self.assemblies[slot].count]) |*fragment| {
            fragment.data = null;
            if (fragment.storage.len > class_sizes[class_sizes.len - 1]) {
                self.retained_bytes -= fragment.storage.len;
                self.allocator.free(fragment.storage);
                fragment.storage = &.{};
            }
        }
        self.total_bytes -= bytes;
    }

    fn heapInsert(self: *Reassembler, slot: usize) void {
        const position = self.heap_len;
        self.heap[position] = @intCast(slot);
        self.heap_len += 1;
        self.assemblies[slot].heap_index = @intCast(position);
        self.siftUp(@intCast(position));
    }

    fn heapRemove(self: *Reassembler, raw_position: u32) void {
        const position: usize = raw_position;
        self.heap_len -= 1;
        if (position == self.heap_len) return;
        const moved = self.heap[self.heap_len];
        self.heap[position] = moved;
        self.assemblies[moved].heap_index = @intCast(position);
        self.siftDown(@intCast(position));
        self.siftUp(self.assemblies[moved].heap_index);
    }

    fn less(self: Reassembler, left: usize, right: usize) bool {
        const lhs = self.assemblies[self.heap[left]];
        const rhs = self.assemblies[self.heap[right]];
        return lhs.deadline_ms < rhs.deadline_ms or (lhs.deadline_ms == rhs.deadline_ms and lhs.id < rhs.id);
    }

    fn swapHeap(self: *Reassembler, left: usize, right: usize) void {
        const temporary = self.heap[left];
        self.heap[left] = self.heap[right];
        self.heap[right] = temporary;
        self.assemblies[self.heap[left]].heap_index = @intCast(left);
        self.assemblies[self.heap[right]].heap_index = @intCast(right);
    }

    fn siftUp(self: *Reassembler, raw_position: u32) void {
        var position: usize = raw_position;
        while (position != 0) {
            const parent = (position - 1) / 2;
            if (!self.less(position, parent)) break;
            self.swapHeap(position, parent);
            position = parent;
        }
    }

    fn siftDown(self: *Reassembler, raw_position: u32) void {
        var position: usize = raw_position;
        while (true) {
            const left = position * 2 + 1;
            if (left >= self.heap_len) break;
            const right = left + 1;
            const child = if (right < self.heap_len and self.less(right, left)) right else left;
            if (!self.less(child, position)) break;
            self.swapHeap(position, child);
            position = child;
        }
    }
};

fn storageCapacity(len: usize) usize {
    for (class_sizes) |size| if (len <= size) return size;
    return len;
}

test "split metadata conflicts discard the assembly and duplicates do not extend expiry" {
    const original: Metadata = .{ .reliability = .reliable_ordered, .order_index = 1, .sequence_index = 2, .order_channel = 3 };
    for ([_]Metadata{
        .{ .reliability = .reliable, .order_index = 1, .sequence_index = 2, .order_channel = 3 },
        .{ .reliability = .reliable_ordered, .order_index = 2, .sequence_index = 2, .order_channel = 3 },
        .{ .reliability = .reliable_ordered, .order_index = 1, .sequence_index = 3, .order_channel = 3 },
        .{ .reliability = .reliable_ordered, .order_index = 1, .sequence_index = 2, .order_channel = 4 },
    }) |conflicting| {
        var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 2, .maximum_bytes = 8, .maximum_concurrent = 1, .maximum_total_bytes = 8, .maximum_total_parts = 2, .timeout_ms = 10 });
        defer value.deinit();
        try std.testing.expect((try value.pushWithMetadata(1, 2, 1, "b", original, 0)) == null);
        try std.testing.expectError(error.ConflictingFragment, value.pushWithMetadata(1, 2, 0, "a", conflicting, 1));
        try std.testing.expectEqual(@as(usize, 0), value.count());
        try std.testing.expectEqual(@as(usize, 0), value.payloadBytes());
        try std.testing.expect((try value.pushWithMetadata(1, 2, 0, "a", original, 2)) == null);
        try std.testing.expect((try value.pushWithMetadata(1, 2, 0, "a", original, 11)) == null);
        try std.testing.expectEqual(@as(?u64, 12), value.nextDeadline());
        try std.testing.expectEqual(@as(usize, 1), value.expire(12, 1).expired);
        try std.testing.expect((try value.pushWithMetadata(1, 2, 1, "b", original, 20)) == null);
        const completed = (try value.pushWithMetadata(1, 2, 0, "a", original, 21)).?;
        defer completed.deinit();
        try std.testing.expectEqualStrings("ab", completed.bytes);
    }
}

test "split assembly handles duplicates conflicts collisions and expiry" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 4, .maximum_bytes = 16, .maximum_concurrent = 2, .maximum_total_bytes = 24, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 2, 1, "world", 0)) == null);
    try std.testing.expect((try value.push(1, 2, 1, "world", 1)) == null);
    try std.testing.expectError(error.ConflictingFragment, value.push(1, 2, 1, "evil", 2));
    try std.testing.expect((try value.push(2, 2, 0, "hello ", 3)) == null);
    const complete = (try value.push(2, 2, 1, "world", 4)).?;
    defer complete.deinit();
    try std.testing.expectEqualStrings("hello world", complete.bytes);
    try std.testing.expect((try value.push(3, 2, 0, "x", 5)) == null);
    try std.testing.expect((try value.push(3, 3, 1, "y", 6)) == null);
    try std.testing.expectEqual(@as(usize, 1), value.count());
    try std.testing.expectEqual(@as(usize, 1), value.total_bytes);
    try std.testing.expectEqual(@as(usize, 2), value.total_parts);
    try std.testing.expect((try value.push(4, 2, 0, "z", 7)) == null);
    try std.testing.expectEqual(@as(?u64, 15), value.nextDeadline());
    try std.testing.expectEqual(@as(usize, 2), value.expire(100, 2).expired);
    try std.testing.expectEqual(@as(?u64, null), value.nextDeadline());
    try std.testing.expectEqual(@as(usize, 0), value.total_parts);
}

test "reliable split count collisions cannot acknowledge discarded fragments" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 4, .maximum_bytes = 16, .maximum_concurrent = 1, .maximum_total_bytes = 16, .maximum_total_parts = 4, .timeout_ms = 10 });
    defer value.deinit();
    for ([_]frame.Reliability{ .unreliable, .reliable_ordered }) |first| {
        try std.testing.expect((try value.pushWithMetadata(7, 2, 0, "a", .{ .reliability = first }, 0)) == null);
        try std.testing.expectError(error.ConflictingFragment, value.pushWithMetadata(7, 3, 1, "b", .{ .reliability = .reliable_ordered }, 1));
        try std.testing.expectEqual(@as(usize, 0), value.count());
        try std.testing.expectEqual(@as(usize, 0), value.payloadBytes());
        try std.testing.expectEqual(@as(usize, 0), value.total_parts);
    }
}

test "conflicting split counts preserve progress deadlines and budgets across ID reuse" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 4, .maximum_bytes = 16, .maximum_concurrent = 1, .maximum_total_bytes = 16, .maximum_total_parts = 4, .timeout_ms = 10 });
    defer value.deinit();
    for ([_]u16{ 0xffff, 0, 0xffff }) |id| {
        try std.testing.expect((try value.push(id, 2, 0, "a", 0)) == null);
        const capacity = value.retainedCapacity();
        for (1..10) |now| {
            try std.testing.expect((try value.push(id, 3, 2, "old", now)) == null);
            try std.testing.expectEqual(@as(usize, 1), value.count());
            try std.testing.expectEqual(@as(usize, 1), value.total_bytes);
            try std.testing.expectEqual(@as(usize, 2), value.total_parts);
            try std.testing.expectEqual(capacity, value.retainedCapacity());
            try std.testing.expectEqual(@as(?u64, 10), value.nextDeadline());
        }
        const complete = (try value.push(id, 2, 1, "b", 9)).?;
        defer complete.deinit();
        try std.testing.expectEqualStrings("ab", complete.bytes);
        try std.testing.expectEqual(@as(usize, 0), value.count());
        try std.testing.expectEqual(@as(usize, 0), value.total_bytes);
        try std.testing.expectEqual(@as(usize, 0), value.total_parts);
        try std.testing.expect((try value.push(id, 3, 0, "new", 10)) == null);
        try std.testing.expect((try value.push(id, 2, 1, "delayed", 19)) == null);
        try std.testing.expectEqual(@as(usize, 1), value.expire(20, 1).expired);
        try std.testing.expectEqual(@as(usize, 0), value.total_bytes);
        try std.testing.expectEqual(@as(usize, 0), value.total_parts);
    }
}

test "split pressure rejects new work without disturbing existing assemblies" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 8, .maximum_bytes = 8, .maximum_concurrent = 4, .maximum_total_bytes = 10, .maximum_total_parts = 10, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 8, 0, "aaaa", 0)) == null);
    try std.testing.expectError(error.SplitBudgetExceeded, value.push(2, 3, 0, "b", 0));
    try std.testing.expect((try value.push(2, 2, 0, "bbbb", 0)) == null);
    try std.testing.expectError(error.SplitBudgetExceeded, value.push(1, 8, 1, "aaa", 0));
    try std.testing.expectEqual(@as(usize, 2), value.count());
    try std.testing.expectEqual(@as(usize, 8), value.total_bytes);
    try std.testing.expectEqual(@as(usize, 10), value.total_parts);
    const complete = (try value.push(2, 2, 1, "bb", 1)).?;
    complete.deinit();
    try std.testing.expect((try value.push(1, 8, 1, "aaa", 2)) == null);
    try std.testing.expectEqual(@as(usize, 7), value.total_bytes);
}

test "zero-length fragments are accepted without storage" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 4, .maximum_bytes = 8, .maximum_concurrent = 1, .maximum_total_bytes = 8, .maximum_total_parts = 4, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 3, 1, "", 0)) == null);
    try std.testing.expect((try value.push(1, 3, 1, "", 0)) == null);
    try std.testing.expectError(error.ConflictingFragment, value.push(1, 3, 1, "x", 0));
    try std.testing.expect((try value.push(2, 2, 0, "ab", 0)) == null);
    const complete = (try value.push(2, 2, 1, "", 0)).?;
    defer complete.deinit();
    try std.testing.expectEqualStrings("ab", complete.bytes);
}

test "large split counts are bounded and their metadata is released" {
    var value = try Reassembler.init(std.testing.allocator, .{
        .maximum_parts = 8192,
        .maximum_bytes = 4 * 1024 * 1024,
        .maximum_concurrent = 4,
        .maximum_total_bytes = 4 * 1024 * 1024,
        .maximum_total_parts = 12_000,
        .timeout_ms = 10,
    });
    defer value.deinit();
    for (0..8191) |index| try std.testing.expect((try value.push(1, 8192, @intCast(index), "x", 0)) == null);
    try std.testing.expectError(error.SplitBudgetExceeded, value.push(2, 8192, 0, "y", 0));
    const complete = (try value.push(1, 8192, 8191, "x", 0)).?;
    defer complete.deinit();
    try std.testing.expectEqual(@as(usize, 8192), complete.bytes.len);
    try std.testing.expectEqual(@as(usize, 0), value.total_parts);
    for (value.fragment_blocks) |block| try std.testing.expect(block.len <= retained_block_parts);
    try std.testing.expectEqual(@as(usize, 0), value.retainedCapacity());
}

test "split IDs wrap and are reused after completion" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 2, .maximum_bytes = 8, .maximum_concurrent = 2, .maximum_total_bytes = 8, .maximum_total_parts = 4, .timeout_ms = 10 });
    defer value.deinit();
    for ([_]u16{ 65534, 65535, 0, 1, 65535 }) |id| {
        try std.testing.expect((try value.push(id, 2, 1, "b", 0)) == null);
        const complete = (try value.push(id, 2, 0, "a", 0)).?;
        defer complete.deinit();
        try std.testing.expectEqualStrings("ab", complete.bytes);
    }
    try std.testing.expectEqual(@as(usize, 0), value.count());
}

test "scatter completion avoids a final allocation" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 2, .maximum_bytes = 16, .maximum_concurrent = 1, .maximum_total_bytes = 16, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expect((try value.push(7, 2, 0, "tiny", 0)) == null);
    const Consumer = struct {
        value: [8]u8 = undefined,
        length: usize = 0,
        fn consume(raw: *anyopaque, payload: ScatterPayload) error{ApplicationFailure}!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (0..payload.count()) |index| {
                const bytes = payload.get(index);
                @memcpy(self.value[self.length..][0..bytes.len], bytes);
                self.length += bytes.len;
            }
        }
    };
    var consumer: Consumer = .{};
    try std.testing.expect(try value.pushScatter(7, 2, 1, "!", 1, &consumer, Consumer.consume));
    try std.testing.expectEqualStrings("tiny!", consumer.value[0..consumer.length]);
    try std.testing.expectEqual(@as(usize, 0), value.count());
}

test "small fragments detach from large receive buffers" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 2, .maximum_bytes = 16, .maximum_concurrent = 1, .maximum_total_bytes = 16, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    var source: [4096]u8 = @splat(0);
    @memcpy(source[100..104], "tiny");
    try std.testing.expect((try value.push(7, 2, 0, source[100..104], 0)) == null);
    @memset(&source, 0xaa);
    const complete = (try value.push(7, 2, 1, "!", 1)).?;
    defer complete.deinit();
    try std.testing.expectEqualStrings("tiny!", complete.bytes);
}

test "fragment classes are reused and oversized storage is evicted" {
    const QuotaAllocator = @import("../util/quota_allocator.zig").QuotaAllocator;
    const Consumer = struct {
        fn consume(_: *anyopaque, _: ScatterPayload) error{ApplicationFailure}!void {}
    };
    var quota = QuotaAllocator.init(std.testing.allocator, std.math.maxInt(usize));
    var value = try Reassembler.init(quota.allocator(), .{ .maximum_parts = 2, .maximum_bytes = 4096, .maximum_concurrent = 1, .maximum_total_bytes = 4096, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    var unused: u8 = 0;
    try std.testing.expect((try value.push(1, 2, 0, "a", 0)) == null);
    try std.testing.expect(try value.pushScatter(1, 2, 1, "b", 1, &unused, Consumer.consume));
    const retained = quota.used_bytes;
    quota.maximum_bytes = retained;
    try std.testing.expect((try value.push(2, 2, 0, "c", 2)) == null);
    try std.testing.expect(try value.pushScatter(2, 2, 1, "d", 3, &unused, Consumer.consume));
    try std.testing.expectEqual(retained, quota.used_bytes);

    quota.maximum_bytes = std.math.maxInt(usize);
    var large: [1300]u8 = @splat(1);
    try std.testing.expect((try value.push(3, 2, 0, &large, 4)) == null);
    try std.testing.expect(try value.pushScatter(3, 2, 1, &large, 5, &unused, Consumer.consume));
    try std.testing.expectEqual(@as(usize, 0), value.retainedCapacity());
}

test "split limits reject before payload allocation" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 4, .maximum_bytes = 8, .maximum_concurrent = 1, .maximum_total_bytes = 8, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expectError(error.InvalidSplit, value.push(1, 1, 0, "x", 0));
    try std.testing.expectError(error.InvalidSplit, value.push(1, 5, 0, "x", 0));
    try std.testing.expectEqual(@as(usize, 0), value.assemblies.len);
    try std.testing.expectEqual(@as(usize, 0), value.fragment_blocks.len);
    try std.testing.expectEqual(@as(usize, 0), value.heap.len);
    try std.testing.expect((try value.push(1, 2, 0, "12345678", 0)) == null);
    try std.testing.expectError(error.TooManyAssemblies, value.push(2, 2, 0, "x", 0));
    try std.testing.expectError(error.ReassemblyLimitExceeded, value.push(1, 2, 1, "x", 0));
}

test "advertised split size does not reserve final payload" {
    var value = try Reassembler.init(std.testing.allocator, .{
        .maximum_parts = 2048,
        .maximum_bytes = 4 * 1024 * 1024,
        .maximum_concurrent = 1,
        .maximum_total_bytes = 4 * 1024 * 1024,
        .maximum_total_parts = 1 << 16,
        .timeout_ms = 10,
    });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 2048, 0, "x", 0)) == null);
    try std.testing.expectEqual(@as(usize, 1), value.total_bytes);
    try std.testing.expectEqual(@as(usize, 64), value.retainedCapacity());
}

fn checkReassemblyAllocationFailures(allocator: std.mem.Allocator) !void {
    var value = try Reassembler.init(allocator, .{ .maximum_parts = 4, .maximum_bytes = 32, .maximum_concurrent = 2, .maximum_total_bytes = 64, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 2, 0, "hello ", 0)) == null);
    const complete = (try value.push(1, 2, 1, "world", 1)).?;
    defer complete.deinit();
    try std.testing.expectEqualStrings("hello world", complete.bytes);
    try std.testing.expectEqual(@as(usize, 0), value.count());
}

test "split reassembly handles every allocation failure" {
    try allocation_failures.check(checkReassemblyAllocationFailures);
}

test "expiry inspects only due assemblies" {
    const count = 8;
    var value = try Reassembler.init(std.testing.allocator, .{
        .maximum_parts = 2,
        .maximum_bytes = count,
        .maximum_concurrent = count,
        .maximum_total_bytes = count,
        .maximum_total_parts = 1 << 16,
        .timeout_ms = 10,
    });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 2, 0, "x", 0)) == null);
    for (2..count + 1) |id| try std.testing.expect((try value.push(@intCast(id), 2, 0, "x", 100)) == null);
    const batch = value.expire(11, 1);
    try std.testing.expectEqual(@as(usize, 1), batch.inspected);
    try std.testing.expectEqual(@as(usize, 1), batch.expired);
    try std.testing.expectEqual(@as(usize, count - 1), value.count());
    try std.testing.expectEqual(@as(?u64, 110), value.nextDeadline());
}

test "split expiry honors a saturated deadline" {
    var value = try Reassembler.init(std.testing.allocator, .{ .maximum_parts = 2, .maximum_bytes = 1, .maximum_concurrent = 1, .maximum_total_bytes = 1, .maximum_total_parts = 1 << 16, .timeout_ms = 10 });
    defer value.deinit();
    try std.testing.expect((try value.push(1, 2, 0, "x", std.math.maxInt(u64) - 5)) == null);
    try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), value.nextDeadline());
    try std.testing.expectEqual(@as(usize, 1), value.expire(std.math.maxInt(u64), 1).expired);
    try std.testing.expectEqual(@as(?u64, null), value.nextDeadline());
}

test "split boundaries and abandoned IDs can be reused" {
    var value = try Reassembler.init(std.testing.allocator, .{
        .maximum_parts = 4,
        .maximum_bytes = 16,
        .maximum_concurrent = 2,
        .maximum_total_bytes = 16,
        .maximum_total_parts = 1 << 16,
        .timeout_ms = 10,
    });
    defer value.deinit();
    try std.testing.expectError(error.InvalidSplit, value.push(7, 0, 0, "x", 0));
    try std.testing.expectError(error.InvalidSplit, value.push(7, 4, 4, "x", 0));
    for (0..3) |index| try std.testing.expect((try value.push(7, 4, @intCast(index), "x", 0)) == null);
    const complete = (try value.push(7, 4, 3, "y", 0)).?;
    defer complete.deinit();
    try std.testing.expectEqualStrings("xxxy", complete.bytes);
    try std.testing.expect((try value.push(7, 2, 0, "a", 1)) == null);
    try std.testing.expect((try value.push(8, 2, 0, "b", 1)) == null);
    try std.testing.expectError(error.TooManyAssemblies, value.push(9, 2, 0, "c", 1));
    try std.testing.expectEqual(@as(usize, 2), value.expire(11, 2).expired);
    try std.testing.expect((try value.push(7, 2, 0, "n", 12)) == null);
    const reused = (try value.push(7, 2, 1, "e", 12)).?;
    defer reused.deinit();
    try std.testing.expectEqualStrings("ne", reused.bytes);
}
