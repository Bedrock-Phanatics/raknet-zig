const std = @import("std");

const uint24 = @import("../util/uint24.zig");

pub const Controller = struct {
    mtu: u32,
    window: u64,
    threshold: u64 = std.math.maxInt(u32),
    in_flight: u64 = 0,
    recovery_until: u32 = 0,
    recovering: bool = false,

    pub fn init(mtu: u16) !Controller {
        if (mtu < 400) return error.InvalidMtu;
        const initial = @min(@as(u64, 10) * mtu, @max(@as(u64, 2) * mtu, 14_600));
        return .{ .mtu = mtu, .window = initial };
    }
    pub fn available(self: Controller) u64 {
        return self.window -| self.in_flight;
    }
    pub fn sent(self: *Controller, bytes: usize) !void {
        if (bytes > self.available()) return error.CongestionWindowFull;
        self.in_flight = try std.math.add(u64, self.in_flight, bytes);
    }
    pub fn cancel(self: *Controller, bytes: usize) void {
        self.in_flight -|= bytes;
    }
    pub fn acknowledged(self: *Controller, sequence: u32, bytes: usize, packets: usize) void {
        self.in_flight -|= bytes;
        if (self.recovering and uint24.isNewer(sequence, self.recovery_until)) self.recovering = false;
        if (self.window < self.threshold) self.window +|= @min(@as(u64, bytes), @as(u64, self.mtu) *| packets) else {
            // One ACK can cover many datagrams, so grow by bytes rather than by ACK.
            const credited = @min(@as(u64, bytes), self.window);
            self.window +|= @max(@as(u64, 1), credited * self.mtu / @max(self.window, 1));
        }
    }
    pub fn lost(self: *Controller, newest_sent: u32) void {
        if (self.recovering) return;
        self.reduceThreshold();
        // Still small after a timeout, and a loss is no reason to grow it
        self.window = @min(self.window, self.threshold);
        self.recovery_until = newest_sent;
        self.recovering = true;
    }
    pub fn timeout(self: *Controller, newest_sent: u32) void {
        // Later rounds of one resent window belong to the same loss
        self.recovery_until = newest_sent;
        if (self.recovering) return;
        self.reduceThreshold();
        self.window = self.mtu;
        self.recovering = true;
    }
    // A window already cut by a timeout understates what the path carried.
    fn reduceThreshold(self: *Controller) void {
        self.threshold = @max(@as(u64, 2) * self.mtu, @max(self.window, self.in_flight) / 2);
    }
};

test "congestion accounting cannot underflow and backs off once" {
    var c = try Controller.init(1200);
    try c.sent(1000);
    c.acknowledged(0, 1000, 1);
    try std.testing.expectEqual(@as(u64, 13_000), c.window);
    c.lost(10);
    const reduced = c.window;
    c.lost(11);
    try std.testing.expectEqual(reduced, c.window);
    c.acknowledged(11, 999999, 1);
    try std.testing.expectEqual(@as(u64, 0), c.in_flight);
}

test "slow start grows per acknowledged datagram" {
    var c = try Controller.init(1200);
    c.acknowledged(0, 4 * 1200, 4);
    try std.testing.expectEqual(@as(u64, 12_000 + 4 * 1200), c.window);
}

test "congestion avoidance grows by one MTU per window however ACKs are grouped" {
    var single = try Controller.init(1200);
    single.lost(0);
    single.recovering = false;
    var grouped = single;
    const start = single.window;
    for (0..start / 1200) |_| single.acknowledged(1, 1200, 1);
    grouped.acknowledged(1, @intCast(start), @intCast(start / 1200));
    try std.testing.expect(single.window > start + 900 and single.window <= start + 1200);
    try std.testing.expectEqual(start + 1200, grouped.window);
}

test "a loss never grows a window that a timeout cut" {
    var c = try Controller.init(1200);
    try c.sent(12_000);
    c.timeout(10);
    c.acknowledged(11, 1200, 1);
    try std.testing.expectEqual(@as(u64, 2400), c.window);
    c.lost(20);
    try std.testing.expectEqual(@as(u64, 2400), c.window);
    try std.testing.expectEqual(@as(u64, 5400), c.threshold);
}

test "later rounds of a resent window don't cut it again" {
    var c = try Controller.init(1200);
    try c.sent(12_000);
    c.timeout(10);
    c.timeout(14);
    c.acknowledged(12, 2400, 2);
    try std.testing.expectEqual(@as(u64, 3600), c.window);
    c.timeout(18);
    try std.testing.expectEqual(@as(u64, 3600), c.window);
    try std.testing.expectEqual(@as(u64, 6000), c.threshold);
}

test "repeated timeouts keep a threshold based on what was in flight" {
    var c = try Controller.init(1200);
    try c.sent(12_000);
    c.timeout(10);
    try std.testing.expectEqual(@as(u64, 1200), c.window);
    c.recovering = false;
    c.timeout(20);
    try std.testing.expectEqual(@as(u64, 6000), c.threshold);
    c.cancel(12_000);
    c.recovering = false;
    c.timeout(30);
    try std.testing.expectEqual(@as(u64, 2400), c.threshold);
}
