const std = @import("std");

const uint24 = @import("../util/uint24.zig");

pub const Result = union(enum) {
    accepted: ?Gap,
    duplicate,
    stale,
    too_far_ahead,
    ambiguous,
};

pub const Gap = struct { first: u32, last: u32, count: usize };

pub const Window = struct {
    /// One bit per index.
    present: []usize,
    size: u32,
    expected: u32 = 0,
    next: u32 = 0,

    pub fn wordCount(size: usize) usize {
        return std.math.divCeil(usize, size, @bitSizeOf(usize)) catch unreachable;
    }

    pub fn init(storage: []usize, size: usize, initial_expected: u32) !Window {
        if (size == 0 or size >= uint24.half_range or storage.len != wordCount(size)) return error.InvalidWindowSize;
        @memset(storage, 0);
        const expected = uint24.normalize(initial_expected);
        return .{ .present = storage, .size = @intCast(size), .expected = expected, .next = expected };
    }

    pub fn inspect(self: *const Window, raw_index: u32, maximum_gap_report: usize) Result {
        const index = uint24.normalize(raw_index);
        const forward = uint24.distance(self.expected, index);
        if (forward == uint24.half_range) return .ambiguous;
        if (forward >= uint24.half_range) return .stale;
        if (forward >= self.size) return .too_far_ahead;

        if (forward != 0 and self.isPresent(index)) return .duplicate;
        const skipped = uint24.distance(self.next, index);
        if (skipped == 0 or skipped >= uint24.half_range) return .{ .accepted = null };
        const count = @min(skipped, maximum_gap_report);
        return .{ .accepted = .{
            .first = uint24.sub(index, @intCast(count)),
            .last = uint24.sub(index, 1),
            .count = count,
        } };
    }

    pub fn add(self: *Window, raw_index: u32, maximum_gap_report: usize) Result {
        const result = self.inspect(raw_index, maximum_gap_report);
        const index = uint24.normalize(raw_index);
        const forward = uint24.distance(self.expected, index);
        switch (result) {
            .accepted => {
                if (uint24.distance(self.next, index) < uint24.half_range) self.next = uint24.add(index, 1);
                if (forward != 0) {
                    const slot = index % self.size;
                    self.present[slot / @bitSizeOf(usize)] |= bit(slot);
                    return result;
                }
            },
            else => return result,
        }

        self.advanceOne();
        while (self.isPresent(self.expected)) self.advanceOne();
        return result;
    }

    pub fn skipTo(self: *Window, raw_index: u32) void {
        const index = uint24.normalize(raw_index);
        if (uint24.distance(self.expected, index) < self.size) return;
        const target = uint24.sub(index, @intCast(self.size - 1));
        const steps = uint24.distance(self.expected, target);
        if (steps >= self.size) {
            @memset(self.present, 0);
            self.expected = target;
        } else {
            for (0..steps) |_| self.advanceOne();
        }
        while (self.isPresent(self.expected)) self.advanceOne();
    }

    fn advanceOne(self: *Window) void {
        const slot = self.expected % self.size;
        self.present[slot / @bitSizeOf(usize)] &= ~bit(slot);
        self.expected = uint24.add(self.expected, 1);
    }

    fn isPresent(self: *const Window, index: u32) bool {
        const slot = index % self.size;
        return self.present[slot / @bitSizeOf(usize)] & bit(slot) != 0;
    }

    fn bit(slot: u32) usize {
        return @as(usize, 1) << @intCast(slot % @bitSizeOf(usize));
    }
};

test "receive window wraps and bounds malicious jumps" {
    var slots: [Window.wordCount(8)]usize = undefined;
    var window = try Window.init(&slots, 8, 0xfffffe);
    try std.testing.expect(window.add(0, 4) == .accepted);
    try std.testing.expectEqual(@as(u32, 0xfffffe), window.expected);
    try std.testing.expect(window.add(0, 4) == .duplicate);
    try std.testing.expect(window.add(0xfffffe, 4) == .accepted);
    try std.testing.expectEqual(@as(u32, 0xffffff), window.expected);
    try std.testing.expect(window.add(0xffffff, 4) == .accepted);
    try std.testing.expectEqual(@as(u32, 1), window.expected);
    try std.testing.expect(window.add(1000, 4) == .too_far_ahead);
    try std.testing.expect(window.add(0xffffff, 4) == .stale);
}

test "gap reports have a strict work cap" {
    var slots: [Window.wordCount(64)]usize = undefined;
    var window = try Window.init(&slots, 64, 10);
    const result = window.add(50, 5);
    try std.testing.expectEqual(@as(usize, 5), result.accepted.?.count);
    try std.testing.expectEqual(@as(u32, 45), result.accepted.?.first);
}
test "gaps are reported once as they appear" {
    var slots: [Window.wordCount(64)]usize = undefined;
    var window = try Window.init(&slots, 64, 0);
    try std.testing.expectEqual(@as(?Gap, null), window.add(0, 64).accepted);
    try std.testing.expectEqual(Gap{ .first = 1, .last = 2, .count = 2 }, window.add(3, 64).accepted.?);
    try std.testing.expectEqual(@as(?Gap, null), window.add(4, 64).accepted);
    try std.testing.expectEqual(Gap{ .first = 5, .last = 5, .count = 1 }, window.add(6, 64).accepted.?);
    try std.testing.expectEqual(@as(?Gap, null), window.add(1, 64).accepted);
    try std.testing.expectEqual(@as(?Gap, null), window.add(2, 64).accepted);
    try std.testing.expectEqual(@as(u32, 5), window.expected);
    try std.testing.expectEqual(@as(?Gap, null), window.add(5, 64).accepted);
    try std.testing.expectEqual(@as(u32, 7), window.expected);

    window = try Window.init(&slots, 64, 0xfffffe);
    try std.testing.expectEqual(Gap{ .first = 0xfffffe, .last = 0xffffff, .count = 2 }, window.add(0, 64).accepted.?);
    try std.testing.expectEqual(@as(?Gap, null), window.add(1, 64).accepted);
}

test "skipping abandons holes behind a far datagram" {
    var slots: [Window.wordCount(8)]usize = undefined;
    var window = try Window.init(&slots, 8, 0);
    try std.testing.expect(window.add(1, 8) == .accepted);
    try std.testing.expect(window.add(9, 8) == .too_far_ahead);
    window.skipTo(9);
    try std.testing.expectEqual(@as(u32, 2), window.expected);
    try std.testing.expect(window.add(9, 8) == .accepted);
    window.skipTo(0x1000);
    try std.testing.expectEqual(@as(u32, 0x1000 - 7), window.expected);
    try std.testing.expect(window.add(0x1000, 8) == .accepted);
    try std.testing.expect(window.add(9, 8) == .stale);

    window = try Window.init(&slots, 8, 0xfffffc);
    window.skipTo(5);
    try std.testing.expectEqual(@as(u32, 0xfffffe), window.expected);
    try std.testing.expect(window.add(5, 8) == .accepted);
}

test "inspection is non-mutating" {
    var slots: [Window.wordCount(8)]usize = undefined;
    var window = try Window.init(&slots, 8, 4);
    const result = window.inspect(6, 2);
    try std.testing.expect(result == .accepted);
    try std.testing.expectEqual(@as(u32, 4), window.expected);
    try std.testing.expectEqual(@as(usize, 0), slots[0]);
}

test "windows of any size keep neighbouring indices apart" {
    for ([_]usize{ 1, 63, 64, 65, 100, 4096 }) |size| {
        var storage: [Window.wordCount(4096)]usize = undefined;
        var window = try Window.init(storage[0..Window.wordCount(size)], size, 0);
        var offset: u32 = @intCast(size);
        while (offset > 1) {
            offset -= 1;
            try std.testing.expect(window.add(offset, 0) == .accepted);
            try std.testing.expect(window.add(offset, 0) == .duplicate);
        }
        try std.testing.expect(window.add(@intCast(size), 0) == .too_far_ahead);
        try std.testing.expectEqual(@as(u32, 0), window.expected);
        try std.testing.expect(window.add(0, 0) == .accepted);
        try std.testing.expectEqual(@as(u32, @intCast(size)), window.expected);
        for (window.present) |word| try std.testing.expectEqual(@as(usize, 0), word);
    }
    var storage: [1]usize = undefined;
    try std.testing.expectError(error.InvalidWindowSize, Window.init(&storage, 65, 0));
}
