const std = @import("std");

pub const Key = [23]u8;

pub const Entry = struct {
    key: Key,
    deadline_ms: u64,
    order: u64,
};

/// Embedded in whatever the deadline belongs to, so finding it needs no lookup. Must not move while scheduled.
pub const Node = struct {
    key: Key,
    slot: u32 = unscheduled,

    const unscheduled = std.math.maxInt(u32);

    pub fn isScheduled(self: Node) bool {
        return self.slot != unscheduled;
    }
};

const HeapEntry = struct {
    deadline_ms: u64,
    order: u64,
    node: *Node,
    slot: u32,

    fn entry(self: HeapEntry) Entry {
        return .{ .key = self.node.key, .deadline_ms = self.deadline_ms, .order = self.order };
    }
};

pub const Queue = struct {
    allocator: std.mem.Allocator,
    /// Entries past `len` keep the slots that are free.
    items: []HeapEntry,
    /// Where each slot is in the heap. Kept together because moving an entry would otherwise touch its session.
    positions: []u32,
    len: usize = 0,
    next_order: u64 = 0,
    diagnostics: struct {
        upserts: u64 = 0,
        unchanged: u64 = 0,
        sifts: u64 = 0,
        swaps: u64 = 0,
    } = .{},

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !Queue {
        if (capacity == 0 or capacity >= Node.unscheduled) return error.InvalidCapacity;
        const items = try allocator.alloc(HeapEntry, capacity);
        errdefer allocator.free(items);
        for (items, 0..) |*item, slot| item.slot = @intCast(slot);
        return .{ .allocator = allocator, .items = items, .positions = try allocator.alloc(u32, capacity) };
    }

    pub fn deinit(self: *Queue) void {
        self.allocator.free(self.positions);
        self.allocator.free(self.items);
        self.* = undefined;
    }

    pub fn count(self: Queue) usize {
        return self.len;
    }

    pub fn upsert(self: *Queue, node: *Node, deadline_ms: u64) !void {
        self.diagnostics.upserts += 1;
        if (node.isScheduled()) {
            const index = self.positions[node.slot];
            const previous = self.items[index].deadline_ms;
            self.diagnostics.unchanged += @intFromBool(previous == deadline_ms);
            self.items[index].deadline_ms = deadline_ms;
            if (deadline_ms < previous) {
                self.siftUp(index);
            } else if (deadline_ms > previous) {
                self.siftDown(index);
            }
            return;
        }
        if (self.len == self.items.len) return error.DeadlineQueueFull;
        const index = self.len;
        self.len += 1;
        const slot = self.items[index].slot;
        node.slot = slot;
        self.items[index] = .{ .deadline_ms = deadline_ms, .order = self.takeOrder(), .node = node, .slot = slot };
        self.positions[slot] = @intCast(index);
        self.siftUp(index);
    }

    pub fn remove(self: *Queue, node: *Node) bool {
        if (!node.isScheduled()) return false;
        self.removeIndex(self.positions[node.slot]);
        return true;
    }

    pub fn peek(self: Queue) ?Entry {
        return if (self.len == 0) null else self.items[0].entry();
    }

    pub fn popDue(self: *Queue, now_ms: u64) ?Entry {
        if (self.len == 0 or self.items[0].deadline_ms > now_ms) return null;
        const removed = self.items[0].entry();
        self.removeIndex(0);
        return removed;
    }

    fn removeIndex(self: *Queue, index: usize) void {
        const slot = self.items[index].slot;
        self.items[index].node.slot = Node.unscheduled;
        self.len -= 1;
        if (index == self.len) return;

        self.items[index] = self.items[self.len];
        self.positions[self.items[index].slot] = @intCast(index);
        self.items[self.len].slot = slot;
        if (index != 0 and less(self.items[index], self.items[(index - 1) / 2])) {
            self.siftUp(index);
        } else {
            self.siftDown(index);
        }
    }

    fn siftUp(self: *Queue, start: usize) void {
        self.diagnostics.sifts += 1;
        var index = start;
        while (index != 0) {
            const parent = (index - 1) / 2;
            if (!less(self.items[index], self.items[parent])) break;
            self.swap(index, parent);
            index = parent;
        }
    }

    fn siftDown(self: *Queue, start: usize) void {
        self.diagnostics.sifts += 1;
        var index = start;
        while (true) {
            const left = index * 2 + 1;
            if (left >= self.len) return;
            const right = left + 1;
            const child = if (right < self.len and less(self.items[right], self.items[left])) right else left;
            if (!less(self.items[child], self.items[index])) return;
            self.swap(index, child);
            index = child;
        }
    }

    fn swap(self: *Queue, a: usize, b: usize) void {
        self.diagnostics.swaps += 1;
        std.mem.swap(HeapEntry, &self.items[a], &self.items[b]);
        self.positions[self.items[a].slot] = @intCast(a);
        self.positions[self.items[b].slot] = @intCast(b);
    }

    fn less(a: HeapEntry, b: HeapEntry) bool {
        if (a.deadline_ms != b.deadline_ms) return a.deadline_ms < b.deadline_ms;
        return a.order < b.order;
    }

    fn takeOrder(self: *Queue) u64 {
        const order = self.next_order;
        self.next_order +%= 1;
        return order;
    }
};

fn testNode(id: u64) Node {
    var key: Key = @splat(0);
    std.mem.writeInt(u64, key[0..8], id, .little);
    return .{ .key = key };
}

test "indexed deadlines update and remove without stale entries" {
    var queue = try Queue.init(std.testing.allocator, 3);
    defer queue.deinit();

    var first = testNode(1);
    var second = testNode(2);
    var third = testNode(3);

    try queue.upsert(&first, 100);
    try queue.upsert(&second, 50);
    try queue.upsert(&third, 75);
    try std.testing.expectEqual(second.key, queue.peek().?.key);

    var fourth = testNode(4);
    try std.testing.expectError(error.DeadlineQueueFull, queue.upsert(&fourth, 1));
    try std.testing.expect(!fourth.isScheduled());

    try queue.upsert(&first, 25);
    try std.testing.expectEqual(@as(usize, 3), queue.count());
    try std.testing.expectEqual(first.key, queue.peek().?.key);
    try std.testing.expect(queue.remove(&first));
    try std.testing.expect(!queue.remove(&first));

    try queue.upsert(&second, 200);
    try std.testing.expectEqual(third.key, queue.peek().?.key);
    try queue.upsert(&second, 50);
    try std.testing.expectEqual(second.key, queue.popDue(60).?.key);
    try std.testing.expect(queue.popDue(60) == null);
    try std.testing.expectEqual(third.key, queue.popDue(100).?.key);
    try std.testing.expectEqual(@as(usize, 0), queue.count());
}

test "equal due deadlines rotate after rescheduling" {
    var queue = try Queue.init(std.testing.allocator, 3);
    defer queue.deinit();

    var nodes = [_]Node{ testNode(0), testNode(1), testNode(2) };
    for (&nodes) |*node| try queue.upsert(node, 10);

    try std.testing.expectEqual(nodes[0].key, queue.popDue(10).?.key);
    try queue.upsert(&nodes[0], 10);
    for ([_]usize{ 1, 2, 0 }) |index| try std.testing.expectEqual(nodes[index].key, queue.popDue(10).?.key);
}

test "nodes always know their place in the heap" {
    const capacity = 1024;
    var queue = try Queue.init(std.testing.allocator, capacity);
    defer queue.deinit();
    const nodes = try std.testing.allocator.alloc(Node, capacity);
    defer std.testing.allocator.free(nodes);
    for (nodes, 0..) |*node, index| {
        node.* = testNode(index);
        try queue.upsert(node, index);
    }
    for (0..100_000) |iteration| {
        const node = &nodes[iteration *% 7919 % capacity];
        if (iteration % 5 == 0) _ = queue.remove(node) else try queue.upsert(node, iteration *% 2_654_435_761 % 100_003);
        if (iteration % 1024 == 0) for (queue.items[0..queue.len], 0..) |item, index| try std.testing.expectEqual(index, queue.positions[item.node.slot]);
    }
    var previous: u64 = 0;
    while (queue.popDue(std.math.maxInt(u64))) |entry| {
        try std.testing.expect(entry.deadline_ms >= previous);
        previous = entry.deadline_ms;
    }
    for (nodes) |node| try std.testing.expect(!node.isScheduled());
}
