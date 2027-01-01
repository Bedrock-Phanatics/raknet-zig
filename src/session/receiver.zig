const std = @import("std");

const Config = @import("../config.zig").Config;
pub const BorrowedPayload = @import("../payload.zig").BorrowedPayload;
pub const OwnedPayload = @import("../payload.zig").OwnedPayload;
const frame = @import("../protocol/frame.zig");
const ordered_store = @import("../reliability/ordered_store.zig");
const reassembly = @import("../reliability/reassembly.zig");
const receive_window = @import("../reliability/receive_window.zig");
const uint24 = @import("../util/uint24.zig");
const allocation_failures = @import("../util/allocation_failures.zig");

test "split frames cannot change their delivery channel" {
    const Counter = struct {
        calls: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) DeliveryError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }
    };
    var receiver = try Receiver.init(std.testing.allocator, .{});
    defer receiver.deinit();
    var counter: Counter = .{};
    var storage: [128]u8 = undefined;
    var value: frame.Frame = .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .split = .{ .count = 2, .id = 7, .index = 0 }, .payload = "a" };
    _ = try receiver.process(try @import("../protocol/datagram.zig").encodeData(0, &.{value}, &storage), 0, &counter, Counter.deliver);
    value.reliable_index = 1;
    value.order_channel = 1;
    value.split.?.index = 1;
    try std.testing.expectError(error.ConflictingFragment, receiver.process(try @import("../protocol/datagram.zig").encodeData(1, &.{value}, &storage), 1, &counter, Counter.deliver));
    try std.testing.expectEqual(@as(usize, 0), counter.calls);
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.total_bytes);
}

pub const Receipt = struct {
    acknowledge: ?u32 = null,
    missing: ?receive_window.Gap = null,
    delivered: usize = 0,
    frames: usize = 0,

    pub fn workUnits(self: Receipt) usize {
        return 1 + self.frames + self.delivered;
    }
};
pub const DeliveryError = error{
    PeerProtocolFailure,
    ResourceLimitFailure,
    TransportFailure,
    ApplicationFailure,
    InternalFailure,
};
pub const DeliverFn = *const fn (context: *anyopaque, payload: BorrowedPayload) DeliveryError!void;

pub const Receiver = struct {
    allocator: std.mem.Allocator,
    config: Config,
    datagrams: receive_window.Window,
    reliable: receive_window.Window,
    datagram_storage: []usize,
    reliable_storage: []usize,
    splits: reassembly.Reassembler,
    ordered: ordered_store.Store,
    sequenced: []ordered_store.Sequenced,
    stale: bool = false,
    pending_ordered: std.StaticBitSet(256) = .empty,

    pub fn init(allocator: std.mem.Allocator, config: Config) !Receiver {
        try config.validate();
        const datagram_storage = try allocator.alloc(usize, receive_window.Window.wordCount(config.protocol.receive_window));
        errdefer allocator.free(datagram_storage);
        const reliable_storage = try allocator.alloc(usize, receive_window.Window.wordCount(config.protocol.reliable_window));
        errdefer allocator.free(reliable_storage);
        var splits = try reassembly.Reassembler.init(allocator, .{
            .maximum_parts = config.protocol.maximum_split_parts,
            .maximum_bytes = config.protocol.maximum_split_bytes,
            .maximum_concurrent = config.session.maximum_concurrent_splits,
            .maximum_total_bytes = config.session.maximum_split_bytes_per_connection,
            .maximum_total_parts = config.session.maximum_split_parts_per_connection,
            .timeout_ms = config.timing.split_timeout_ms,
        });
        errdefer splits.deinit();
        var ordered = try ordered_store.Store.init(allocator, config.protocol.maximum_order_channels, config.session.maximum_ordered_packets, config.session.maximum_ordered_bytes, config.protocol.reliable_window);
        errdefer ordered.deinit();
        const sequenced = try allocator.alloc(ordered_store.Sequenced, config.protocol.maximum_order_channels);
        @memset(sequenced, .{});
        return .{
            .allocator = allocator,
            .config = config,
            .datagrams = try receive_window.Window.init(datagram_storage, config.protocol.receive_window, 0),
            .reliable = try receive_window.Window.init(reliable_storage, config.protocol.reliable_window, 0),
            .datagram_storage = datagram_storage,
            .reliable_storage = reliable_storage,
            .splits = splits,
            .ordered = ordered,
            .sequenced = sequenced,
        };
    }
    pub fn deinit(self: *Receiver) void {
        self.splits.deinit();
        self.ordered.deinit();
        self.allocator.free(self.sequenced);
        self.allocator.free(self.reliable_storage);
        self.allocator.free(self.datagram_storage);
        self.* = undefined;
    }

    pub fn nextSplitDeadline(self: Receiver) ?u64 {
        return self.splits.nextDeadline();
    }

    pub fn expireSplits(self: *Receiver, now_ms: u64, maximum_work: usize) reassembly.ExpiryBatch {
        return self.splits.expire(now_ms, maximum_work);
    }

    pub fn hasPendingDeliveries(self: *const Receiver) bool {
        return self.pending_ordered.findFirstSet() != null;
    }

    pub fn drainPending(self: *Receiver, maximum_work: usize, context: *anyopaque, deliver: DeliverFn) !usize {
        var delivered: usize = 0;
        while (delivered < maximum_work) {
            const channel: u8 = @intCast(self.pending_ordered.findFirstSet() orelse break);
            delivered += try self.drainChannel(channel, maximum_work - delivered, context, deliver);
        }
        return delivered;
    }

    fn drainChannel(self: *Receiver, channel: u8, maximum_work: usize, context: *anyopaque, deliver: DeliverFn) !usize {
        var delivered: usize = 0;
        while (delivered < maximum_work) {
            const owned = try self.ordered.pop(channel) orelse break;
            defer owned.deinit();
            try deliverPayload(context, owned.bytes, deliver);
            delivered += 1;
        }
        self.pending_ordered.setValue(channel, self.ordered.peek(channel, try self.ordered.expectedIndex(channel)) != null);
        return delivered;
    }

    pub fn process(self: *Receiver, data: []const u8, now_ms: u64, context: *anyopaque, deliver: DeliverFn) !Receipt {
        if (data.len > self.config.protocol.maximum_datagram_size) return error.DatagramTooLarge;

        try self.validateDatagram(data);
        var datagram = try frame.decodeDatagram(data);
        if (try self.beginDatagram(datagram.sequence)) |receipt| return receipt;

        var receipt: Receipt = .{};
        var work: usize = 0;
        while (datagram.frames.remaining() > 0) {
            if (work >= self.config.batching.maximum_packets_per_iteration) return error.PacketWorkLimitExceeded;
            work += 1;
            receipt.frames += 1;
            const value = try frame.decodeOne(&datagram.frames, self.config.protocol.maximum_frame_payload, self.config.protocol.maximum_split_parts);
            receipt.delivered += try self.processFrame(value, now_ms, context, deliver);
        }
        return self.commitDatagram(datagram.sequence, receipt);
    }

    pub fn processWithScratch(self: *Receiver, data: []const u8, now_ms: u64, scratch: []frame.Frame, context: *anyopaque, deliver: DeliverFn) !Receipt {
        if (data.len > self.config.protocol.maximum_datagram_size) return error.DatagramTooLarge;

        const datagram = try self.decodeDatagramInto(data, scratch);
        if (try self.beginDatagram(datagram.sequence)) |receipt| return receipt;

        var receipt: Receipt = .{};
        receipt.frames = datagram.frames.len;
        for (datagram.frames) |value| {
            receipt.delivered += try self.processFrame(value, now_ms, context, deliver);
        }
        return self.commitDatagram(datagram.sequence, receipt);
    }

    const ParsedDatagram = struct {
        sequence: u32,
        frames: []const frame.Frame,
    };

    fn decodeDatagramInto(self: *const Receiver, data: []const u8, scratch: []frame.Frame) !ParsedDatagram {
        var datagram = try frame.decodeDatagram(data);
        var count: usize = 0;
        while (datagram.frames.remaining() > 0) {
            if (count >= self.config.batching.maximum_packets_per_iteration) return error.PacketWorkLimitExceeded;
            if (count >= scratch.len) return error.FrameScratchTooSmall;
            const value = try frame.decodeOne(&datagram.frames, self.config.protocol.maximum_frame_payload, self.config.protocol.maximum_split_parts);
            if (value.order_channel) |channel| {
                if (channel >= self.config.protocol.maximum_order_channels) return error.InvalidOrderChannel;
            }
            scratch[count] = value;
            count += 1;
        }
        return .{ .sequence = datagram.sequence, .frames = scratch[0..count] };
    }

    fn validateDatagram(self: *const Receiver, data: []const u8) !void {
        var datagram = try frame.decodeDatagram(data);
        var work: usize = 0;
        while (datagram.frames.remaining() > 0) {
            if (work >= self.config.batching.maximum_packets_per_iteration) return error.PacketWorkLimitExceeded;
            work += 1;
            const value = try frame.decodeOne(&datagram.frames, self.config.protocol.maximum_frame_payload, self.config.protocol.maximum_split_parts);
            if (value.order_channel) |channel| {
                if (channel >= self.config.protocol.maximum_order_channels) return error.InvalidOrderChannel;
            }
        }
    }

    fn beginDatagram(self: *Receiver, sequence: u32) !?Receipt {
        self.stale = false;
        return switch (self.datagrams.inspect(sequence, self.config.protocol.maximum_acknowledged_datagrams)) {
            .accepted => null,
            .too_far_ahead => if (uint24.distance(self.datagrams.expected, sequence) <= self.config.protocol.maximum_datagram_gap)
                null
            else
                error.DatagramWindowExceeded,
            .stale => {
                self.stale = true;
                return null;
            },
            .duplicate => .{ .acknowledge = sequence },
            .ambiguous => error.DatagramWindowExceeded,
        };
    }

    fn commitDatagram(self: *Receiver, sequence: u32, receipt: Receipt) !Receipt {
        var committed = receipt;
        committed.acknowledge = sequence;
        if (self.stale) return committed;
        self.datagrams.skipTo(sequence);
        switch (self.datagrams.add(sequence, self.config.protocol.maximum_acknowledged_datagrams)) {
            .accepted => |gap| committed.missing = gap,
            else => return error.InternalInvariant,
        }
        return committed;
    }
    fn processFrame(self: *Receiver, value: frame.Frame, now_ms: u64, context: *anyopaque, deliver: DeliverFn) !usize {
        if (self.stale and value.reliable_index == null) return 0;
        if (!try self.previewReliable(value.reliable_index)) return 0;

        var payload = value.payload;
        var complete: ?OwnedPayload = null;
        defer if (complete) |owned| owned.deinit();
        if (value.split) |split| {
            complete = try self.splits.pushWithMetadata(split.id, split.count, split.index, payload, .{
                .reliability = value.reliability,
                .order_index = @intCast(value.order_index orelse 0),
                .sequence_index = @intCast(value.sequence_index orelse 0),
                .order_channel = value.order_channel orelse 0,
            }, now_ms);
            if (complete == null) {
                try self.commitReliable(value.reliable_index);
                return 0;
            }
            payload = complete.?.bytes;
        }

        if (value.reliability.hasSequenceIndex()) {
            const channel = value.order_channel.?;
            if (channel >= self.sequenced.len) return error.InvalidOrderChannel;
            try self.commitReliable(value.reliable_index);
            if (uint24.isOlder(value.order_index.?, try self.ordered.expectedIndex(channel))) return 0;
            if (!self.sequenced[channel].accept(value.order_index.?, value.sequence_index.?)) return 0;
            try deliverPayload(context, payload, deliver);
            return 1;
        }
        if (value.reliability.hasOrderIndex()) {
            const channel = value.order_channel.?;
            const index = value.order_index.?;
            if (index == try self.ordered.expectedIndex(channel)) {
                try self.commitReliable(value.reliable_index);
                try deliverPayload(context, payload, deliver);
                try self.ordered.advanceBorrowed(channel, index);
                return 1 + try self.drainChannel(channel, self.config.batching.maximum_packets_per_iteration - 1, context, deliver);
            }
            _ = try self.ordered.push(channel, index, payload);
            try self.commitReliable(value.reliable_index);
            return 0;
        }

        try self.commitReliable(value.reliable_index);
        try deliverPayload(context, payload, deliver);
        return 1;
    }

    fn deliverPayload(context: *anyopaque, payload: []const u8, deliver: DeliverFn) !void {
        if (payload.len == 0) return;
        try deliver(context, .init(payload));
    }
    fn previewReliable(self: *const Receiver, reliable_index: ?u32) !bool {
        const index = reliable_index orelse return true;
        return switch (self.reliable.inspect(index, 0)) {
            .accepted => true,
            .duplicate, .stale => false,
            .too_far_ahead, .ambiguous => error.ReliableWindowExceeded,
        };
    }

    fn commitReliable(self: *Receiver, reliable_index: ?u32) !void {
        const index = reliable_index orelse return;
        switch (self.reliable.add(index, 0)) {
            .accepted => {},
            else => return error.InternalInvariant,
        }
    }
};

test "ordered delivery resumes within its budget across channels and sequence wrap" {
    for ([_]usize{ 1, 2 }) |budget| {
        var config: Config = .{};
        config.batching.maximum_packets_per_iteration = budget;
        config.protocol.maximum_order_channels = 256;
        var value = try Receiver.init(std.testing.allocator, config);
        defer value.deinit();
        var collector: TestCollector = .{};
        var wire: [128]u8 = undefined;
        var scratch: [1]frame.Frame = undefined;
        var sequence: u32 = 0;
        for ([_]u8{ 0, 255 }) |channel| {
            value.ordered.channels[channel].expected = 0xfffffe;
            for (1..4) |offset| {
                const frames = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = sequence, .order_index = uint24.add(0xfffffe, @intCast(offset)), .order_channel = channel, .payload = "queued" }};
                _ = try value.processWithScratch(try testDatagram(sequence, &frames, &wire), 0, &scratch, &collector, TestCollector.deliver);
                sequence += 1;
            }
        }
        try std.testing.expectEqual(@as(usize, 0), collector.count);
        try std.testing.expect(!value.hasPendingDeliveries());
        for ([_]u8{ 0, 255 }) |channel| {
            const frames = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = sequence, .order_index = 0xfffffe, .order_channel = channel, .payload = "first" }};
            const encoded = try testDatagram(sequence, &frames, &wire);
            const receipt = try value.process(encoded, 1, &collector, TestCollector.deliver);
            try std.testing.expectEqual(budget, receipt.delivered);
            try std.testing.expectEqual(@as(usize, 0), (try value.process(encoded, 1, &collector, TestCollector.deliver)).delivered);
            sequence += 1;
        }
        try std.testing.expect(value.hasPendingDeliveries());
        try std.testing.expectEqual(@as(usize, 0), try value.drainPending(0, &collector, TestCollector.deliver));
        var turns: usize = 0;
        while (value.hasPendingDeliveries() and turns < 8) : (turns += 1) {
            const drained = try value.drainPending(budget, &collector, TestCollector.deliver);
            try std.testing.expect(drained > 0 and drained <= budget);
        }
        try std.testing.expect(!value.hasPendingDeliveries());
        try std.testing.expectEqual(@as(usize, 8), collector.count);
        try std.testing.expectEqual(@as(usize, 0), value.ordered.count());
        for ([_]u8{ 0, 255 }) |channel| try std.testing.expectEqual(@as(u32, 2), try value.ordered.expectedIndex(channel));
        try std.testing.expectEqualStrings("first", collector.get(0));
        try std.testing.expectEqualStrings("first", collector.get(budget));
    }
}

test "receiver delivers in order with a zero-copy fast path" {
    const Collector = struct {
        values: [2][8]u8 = undefined,
        lengths: [2]usize = @splat(0),
        count: usize = 0,
        fn add(raw: *anyopaque, payload: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.count >= self.values.len or payload.bytes.len > self.values[0].len) return error.ApplicationFailure;
            @memcpy(self.values[self.count][0..payload.bytes.len], payload.bytes);
            self.lengths[self.count] = payload.bytes.len;
            self.count += 1;
        }
    };
    var receiver = try Receiver.init(std.testing.allocator, .{});
    defer receiver.deinit();
    var collector: Collector = .{};
    var descriptors: [2]frame.Frame = undefined;
    var wire: [4096]u8 = undefined;
    const second = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 1, .order_channel = 0, .payload = "second" }};
    _ = try receiver.processWithScratch(try @import("../protocol/datagram.zig").encodeData(0, &second, &wire), 0, &descriptors, &collector, Collector.add);
    const retained = receiver.ordered.peek(0, 1).?;
    const retained_start = @intFromPtr(retained.ptr);
    const wire_start = @intFromPtr(&wire);
    try std.testing.expectEqual(second[0].payload.len, retained.len);
    try std.testing.expect(retained_start + retained.len <= wire_start or retained_start >= wire_start + wire.len);

    const first = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = 1, .order_index = 0, .order_channel = 0, .payload = "first" }};
    const receipt = try receiver.processWithScratch(try @import("../protocol/datagram.zig").encodeData(1, &first, &wire), 1, &descriptors, &collector, Collector.add);
    try std.testing.expectEqual(@as(usize, 2), receipt.delivered);
    try std.testing.expectEqual(@as(usize, 1), receipt.frames);
    try std.testing.expectEqual(@as(usize, 4), receipt.workUnits());
    try std.testing.expectEqual(@as(usize, 2), collector.count);
    try std.testing.expectEqualStrings("first", collector.values[0][0..collector.lengths[0]]);
    try std.testing.expectEqualStrings("second", collector.values[1][0..collector.lengths[1]]);
}

test "malformed suffix cannot consume sequence state or invoke callbacks" {
    const Counter = struct {
        count: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.batching.maximum_packets_per_iteration = 8;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();

    var counter: Counter = .{};
    var wire_storage: [128]u8 = undefined;
    const valid = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 0,
        .order_index = 0,
        .order_channel = 0,
        .payload = "valid",
    }};
    const prefix = try @import("../protocol/datagram.zig").encodeData(0, &valid, &wire_storage);
    const malformed_len = prefix.len + 2;
    wire_storage[prefix.len] = @as(u8, @backingInt(frame.Reliability.reliable_ordered)) << 5;
    wire_storage[prefix.len + 1] = 0;

    var datagrams_before: [1]usize = undefined;
    var reliable_before: [1]usize = undefined;
    @memcpy(&datagrams_before, receiver.datagram_storage);
    @memcpy(&reliable_before, receiver.reliable_storage);
    try std.testing.expectError(error.Truncated, receiver.process(wire_storage[0..malformed_len], 100, &counter, Counter.deliver));
    try std.testing.expectEqual(@as(usize, 0), counter.count);
    try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);
    try std.testing.expectEqualSlices(usize, &datagrams_before, receiver.datagram_storage);
    try std.testing.expectEqualSlices(usize, &reliable_before, receiver.reliable_storage);

    const corrected = try @import("../protocol/datagram.zig").encodeData(0, &valid, &wire_storage);
    const receipt = try receiver.process(corrected, 101, &counter, Counter.deliver);
    try std.testing.expectEqual(@as(usize, 1), receipt.delivered);
    try std.testing.expectEqual(@as(usize, 1), counter.count);
    try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);
}

test "invalid later frame metadata is rejected before earlier delivery" {
    const Counter = struct {
        count: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.batching.maximum_packets_per_iteration = 8;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();

    var counter: Counter = .{};
    var wire_storage: [128]u8 = undefined;
    const frames = [_]frame.Frame{
        .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .payload = "first" },
        .{ .reliability = .reliable_ordered, .reliable_index = 1, .order_index = 0, .order_channel = 32, .payload = "invalid" },
    };
    const wire = try @import("../protocol/datagram.zig").encodeData(0, &frames, &wire_storage);
    var descriptors: [2]frame.Frame = undefined;
    try std.testing.expectError(error.InvalidOrderChannel, receiver.processWithScratch(wire, 0, &descriptors, &counter, Counter.deliver));
    try std.testing.expectEqual(@as(usize, 0), counter.count);
    try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);
}
test "retained allocation failure does not consume datagram or reliable indices" {
    const Counter = struct {
        count: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.session.maximum_ordered_packets = 8;
    config.session.maximum_ordered_bytes = 128;
    config.batching.maximum_packets_per_iteration = 8;

    const QuotaAllocator = @import("../util/quota_allocator.zig").QuotaAllocator;
    var quota = QuotaAllocator.init(std.testing.allocator, std.math.maxInt(usize));
    var receiver = try Receiver.init(quota.allocator(), config);
    defer receiver.deinit();
    quota.maximum_bytes = quota.used_bytes;

    var counter: Counter = .{};
    var wire_storage: [128]u8 = undefined;
    const second = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 0,
        .order_index = 1,
        .order_channel = 0,
        .payload = "second",
    }};
    const blocked_wire = try @import("../protocol/datagram.zig").encodeData(0, &second, &wire_storage);
    try std.testing.expectError(error.OutOfMemory, receiver.process(blocked_wire, 0, &counter, Counter.deliver));
    try std.testing.expectEqual(@as(usize, 0), counter.count);
    try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);
    try std.testing.expectEqual(@as(usize, 0), receiver.ordered.count());

    quota.maximum_bytes = std.math.maxInt(usize);
    const retry_receipt = try receiver.process(blocked_wire, 1, &counter, Counter.deliver);
    try std.testing.expectEqual(@as(usize, 0), retry_receipt.delivered);
    try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);

    const first = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 1,
        .order_index = 0,
        .order_channel = 0,
        .payload = "first",
    }};
    const first_wire = try @import("../protocol/datagram.zig").encodeData(1, &first, &wire_storage);
    const final_receipt = try receiver.process(first_wire, 2, &counter, Counter.deliver);
    try std.testing.expectEqual(@as(usize, 2), final_receipt.delivered);
    try std.testing.expectEqual(@as(usize, 2), counter.count);
}
test "every truncation inside a later frame is atomic" {
    const Counter = struct {
        count: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.protocol.maximum_order_channels = 2;
    config.batching.maximum_packets_per_iteration = 8;

    const frames = [_]frame.Frame{
        .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .payload = "first" },
        .{ .reliability = .reliable_ordered, .reliable_index = 1, .order_index = 1, .order_channel = 0, .payload = "second" },
    };
    var full_storage: [128]u8 = undefined;
    const full = try @import("../protocol/datagram.zig").encodeData(0, &frames, &full_storage);

    var prefix_storage: [128]u8 = undefined;
    const prefix_frames = frames[0..1];
    const first_frame_end = (try @import("../protocol/datagram.zig").encodeData(0, prefix_frames, &prefix_storage)).len;

    for (0..full.len) |cut| {
        if (cut == first_frame_end) continue;
        var receiver = try Receiver.init(std.testing.allocator, config);
        defer receiver.deinit();
        var descriptors: [2]frame.Frame = undefined;
        var counter: Counter = .{};

        if (receiver.processWithScratch(full[0..cut], 0, &descriptors, &counter, Counter.deliver)) |_| {
            return error.ExpectedTruncationRejection;
        } else |_| {}
        try std.testing.expectEqual(@as(usize, 0), counter.count);
        try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
        try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);
        try std.testing.expectEqual(@as(usize, 0), receiver.splits.count());
        try std.testing.expectEqual(@as(usize, 0), receiver.splits.total_bytes);
        try std.testing.expectEqual(@as(usize, 0), receiver.ordered.count());
        try std.testing.expectEqual(@as(usize, 0), receiver.ordered.total_bytes);
        try std.testing.expectEqual(@as(u32, 0), try receiver.ordered.expectedIndex(0));
        try std.testing.expect(!receiver.sequenced[0].initialized);
    }
}
test "completed split can retry after final allocation failure" {
    const Collector = struct {
        value: [16]u8 = undefined,
        length: usize = 0,
        count: usize = 0,
        fn deliver(raw: *anyopaque, payload: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(self.value[0..payload.bytes.len], payload.bytes);
            self.length = payload.bytes.len;
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.protocol.maximum_order_channels = 1;
    config.protocol.maximum_frame_payload = 64;
    config.protocol.maximum_split_parts = 4;
    config.protocol.maximum_split_bytes = 64;
    config.session.maximum_split_bytes_per_connection = 64;
    config.session.maximum_concurrent_splits = 2;
    config.batching.maximum_packets_per_iteration = 8;

    const QuotaAllocator = @import("../util/quota_allocator.zig").QuotaAllocator;
    var quota = QuotaAllocator.init(std.testing.allocator, std.math.maxInt(usize));
    var receiver = try Receiver.init(quota.allocator(), config);
    defer receiver.deinit();
    var collector: Collector = .{};
    var wire_storage: [128]u8 = undefined;

    const first = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 0,
        .order_index = 0,
        .order_channel = 0,
        .split = .{ .count = 2, .id = 7, .index = 0 },
        .payload = "hello ",
    }};
    const first_wire = try @import("../protocol/datagram.zig").encodeData(0, &first, &wire_storage);
    _ = try receiver.process(first_wire, 0, &collector, Collector.deliver);
    try std.testing.expectEqual(@as(usize, 6), receiver.splits.total_bytes);

    const second = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 1,
        .order_index = 0,
        .order_channel = 0,
        .split = .{ .count = 2, .id = 7, .index = 1 },
        .payload = "world",
    }};
    const second_wire = try @import("../protocol/datagram.zig").encodeData(1, &second, &wire_storage);
    quota.maximum_bytes = quota.used_bytes + second[0].payload.len;
    try std.testing.expectError(error.OutOfMemory, receiver.process(second_wire, 1, &collector, Collector.deliver));
    try std.testing.expectEqual(@as(usize, 0), collector.count);
    try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);
    try std.testing.expectEqual(@as(usize, 1), receiver.splits.count());
    try std.testing.expectEqual(@as(usize, 6), receiver.splits.total_bytes);

    quota.maximum_bytes = std.math.maxInt(usize);
    const receipt = try receiver.process(second_wire, 2, &collector, Collector.deliver);
    try std.testing.expectEqual(@as(usize, 1), receipt.delivered);
    try std.testing.expectEqual(@as(usize, 1), collector.count);
    try std.testing.expectEqualStrings("hello world", collector.value[0..collector.length]);
    try std.testing.expectEqual(@as(u32, 2), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 2), receiver.reliable.expected);
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.count());
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.total_bytes);
}
test "small descriptor scratch is rejected before state changes" {
    const Counter = struct {
        count: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.batching.maximum_packets_per_iteration = 2;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();

    const frames = [_]frame.Frame{
        .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .payload = "first" },
        .{ .reliability = .reliable_ordered, .reliable_index = 1, .order_index = 1, .order_channel = 0, .payload = "second" },
    };
    var wire_storage: [128]u8 = undefined;
    const wire = try @import("../protocol/datagram.zig").encodeData(0, &frames, &wire_storage);
    var too_small: [1]frame.Frame = undefined;
    var counter: Counter = .{};

    try std.testing.expectError(error.FrameScratchTooSmall, receiver.processWithScratch(wire, 0, &too_small, &counter, Counter.deliver));
    try std.testing.expectEqual(@as(usize, 0), counter.count);
    try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);

    var enough: [2]frame.Frame = undefined;
    const receipt = try receiver.processWithScratch(wire, 1, &enough, &counter, Counter.deliver);
    try std.testing.expectEqual(@as(usize, 2), receipt.delivered);
    try std.testing.expectEqual(@as(usize, 2), counter.count);
}
test "callback failure before prepared state keeps stores empty" {
    const Failing = struct {
        calls: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return error.ApplicationFailure;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();

    const frames = [_]frame.Frame{.{
        .reliability = .reliable,
        .reliable_index = 0,
        .payload = "payload",
    }};
    var wire_storage: [64]u8 = undefined;
    const wire = try @import("../protocol/datagram.zig").encodeData(0, &frames, &wire_storage);
    var descriptors: [1]frame.Frame = undefined;
    var failing: Failing = .{};

    try std.testing.expectError(error.ApplicationFailure, receiver.processWithScratch(wire, 0, &descriptors, &failing, Failing.deliver));
    try std.testing.expectEqual(@as(usize, 1), failing.calls);
    try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);
    try std.testing.expectEqual(@as(usize, 0), receiver.ordered.count());
    try std.testing.expectEqual(@as(usize, 0), receiver.ordered.total_bytes);
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.count());
}

test "callback failure after prepared ordered state releases it" {
    const FailingSecond = struct {
        calls: usize = 0,
        first: [8]u8 = undefined,
        first_len: usize = 0,
        failed: [8]u8 = undefined,
        failed_len: usize = 0,

        fn deliver(raw: *anyopaque, payload: BorrowedPayload) DeliveryError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (payload.bytes.len > self.first.len) return error.ApplicationFailure;
            self.calls += 1;
            if (self.calls == 1) {
                @memcpy(self.first[0..payload.bytes.len], payload.bytes);
                self.first_len = payload.bytes.len;
                return;
            }
            @memcpy(self.failed[0..payload.bytes.len], payload.bytes);
            self.failed_len = payload.bytes.len;
            return error.ApplicationFailure;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.protocol.maximum_order_channels = 1;
    config.session.maximum_ordered_packets = 2;
    config.session.maximum_ordered_bytes = 16;
    config.batching.maximum_packets_per_iteration = 2;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();

    var callback: FailingSecond = .{};
    var descriptors: [1]frame.Frame = undefined;
    var wire_storage: [64]u8 = undefined;
    const queued = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 0,
        .order_index = 1,
        .order_channel = 0,
        .payload = "second",
    }};
    const queued_wire = try @import("../protocol/datagram.zig").encodeData(0, &queued, &wire_storage);
    const queued_receipt = try receiver.processWithScratch(queued_wire, 0, &descriptors, &callback, FailingSecond.deliver);
    try std.testing.expectEqual(@as(usize, 0), queued_receipt.delivered);
    try std.testing.expectEqual(@as(usize, 1), receiver.ordered.count());
    try std.testing.expectEqual(@as(usize, 6), receiver.ordered.total_bytes);

    const immediate = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 1,
        .order_index = 0,
        .order_channel = 0,
        .payload = "first",
    }};
    const immediate_wire = try @import("../protocol/datagram.zig").encodeData(1, &immediate, &wire_storage);
    try std.testing.expectError(error.ApplicationFailure, receiver.processWithScratch(immediate_wire, 1, &descriptors, &callback, FailingSecond.deliver));

    try std.testing.expectEqual(@as(usize, 2), callback.calls);
    try std.testing.expectEqualStrings("first", callback.first[0..callback.first_len]);
    try std.testing.expectEqualStrings("second", callback.failed[0..callback.failed_len]);
    try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 2), receiver.reliable.expected);
    try std.testing.expectEqual(@as(u32, 2), try receiver.ordered.expectedIndex(0));
    try std.testing.expectEqual(@as(usize, 0), receiver.ordered.count());
    try std.testing.expectEqual(@as(usize, 0), receiver.ordered.total_bytes);
}

fn checkOrderedReceiveAllocationFailures(allocator: std.mem.Allocator) !void {
    const Discard = struct {
        fn deliver(_: *anyopaque, _: BorrowedPayload) !void {}
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.protocol.maximum_order_channels = 1;
    config.session.maximum_ordered_packets = 4;
    config.session.maximum_ordered_bytes = 64;
    config.batching.maximum_packets_per_iteration = 2;
    var receiver = try Receiver.init(allocator, config);
    defer receiver.deinit();

    const frames = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 0,
        .order_index = 1,
        .order_channel = 0,
        .payload = "retained",
    }};
    var wire_storage: [64]u8 = undefined;
    const wire = try @import("../protocol/datagram.zig").encodeData(0, &frames, &wire_storage);
    var descriptors: [1]frame.Frame = undefined;
    var unused: u8 = 0;

    _ = receiver.processWithScratch(wire, 0, &descriptors, &unused, Discard.deliver) catch |err| {
        if (err != error.OutOfMemory) return err;
        try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
        try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);
        try std.testing.expectEqual(@as(usize, 0), receiver.ordered.count());
        try std.testing.expectEqual(@as(usize, 0), receiver.ordered.total_bytes);
        return err;
    };

    try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);
    try std.testing.expectEqual(@as(usize, 1), receiver.ordered.count());
    try std.testing.expectEqual(@as(usize, 8), receiver.ordered.total_bytes);
}

test "ordered receive state survives every allocation failure" {
    try allocation_failures.check(checkOrderedReceiveAllocationFailures);
}

fn checkSplitReceiveAllocationFailures(allocator: std.mem.Allocator) !void {
    const Counter = struct {
        count: usize = 0,
        fn deliver(raw: *anyopaque, _: BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.reliable_window = 8;
    config.protocol.maximum_order_channels = 1;
    config.protocol.maximum_frame_payload = 64;
    config.protocol.maximum_split_parts = 4;
    config.protocol.maximum_split_bytes = 64;
    config.session.maximum_split_bytes_per_connection = 64;
    config.session.maximum_concurrent_splits = 2;
    config.batching.maximum_packets_per_iteration = 2;
    var receiver = try Receiver.init(allocator, config);
    defer receiver.deinit();

    var descriptors: [1]frame.Frame = undefined;
    var wire_storage: [64]u8 = undefined;
    var counter: Counter = .{};
    const first = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 0,
        .order_index = 0,
        .order_channel = 0,
        .split = .{ .count = 2, .id = 9, .index = 0 },
        .payload = "hello ",
    }};
    const first_wire = try @import("../protocol/datagram.zig").encodeData(0, &first, &wire_storage);
    _ = receiver.processWithScratch(first_wire, 0, &descriptors, &counter, Counter.deliver) catch |err| {
        if (err != error.OutOfMemory) return err;
        try std.testing.expectEqual(@as(u32, 0), receiver.datagrams.expected);
        try std.testing.expectEqual(@as(u32, 0), receiver.reliable.expected);
        try std.testing.expectEqual(@as(usize, 0), receiver.splits.count());
        try std.testing.expectEqual(@as(usize, 0), receiver.splits.total_bytes);
        return err;
    };

    const second = [_]frame.Frame{.{
        .reliability = .reliable_ordered,
        .reliable_index = 1,
        .order_index = 0,
        .order_channel = 0,
        .split = .{ .count = 2, .id = 9, .index = 1 },
        .payload = "world",
    }};
    const second_wire = try @import("../protocol/datagram.zig").encodeData(1, &second, &wire_storage);
    _ = receiver.processWithScratch(second_wire, 1, &descriptors, &counter, Counter.deliver) catch |err| {
        if (err != error.OutOfMemory) return err;
        try std.testing.expectEqual(@as(usize, 0), counter.count);
        try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
        try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);
        try std.testing.expectEqual(@as(usize, 1), receiver.splits.count());
        try std.testing.expect(receiver.splits.total_bytes == 6 or receiver.splits.total_bytes == 11);
        return err;
    };

    try std.testing.expectEqual(@as(usize, 1), counter.count);
    try std.testing.expectEqual(@as(u32, 2), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(u32, 2), receiver.reliable.expected);
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.count());
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.total_bytes);
}

test "split receive state survives every allocation failure" {
    try allocation_failures.check(checkSplitReceiveAllocationFailures);
}

const TestCollector = struct {
    values: [8][16]u8 = undefined,
    lengths: [8]usize = @splat(0),
    count: usize = 0,
    fn deliver(raw: *anyopaque, payload: BorrowedPayload) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (payload.bytes.len == 0) return error.ApplicationFailure;
        @memcpy(self.values[self.count][0..payload.bytes.len], payload.bytes);
        self.lengths[self.count] = payload.bytes.len;
        self.count += 1;
    }
    fn get(self: *const @This(), index: usize) []const u8 {
        return self.values[index][0..self.lengths[index]];
    }
};

fn testDatagram(sequence: u32, frames: []const frame.Frame, storage: []u8) ![]u8 {
    var writer: @import("../protocol/cursor.zig").Writer = .{ .data = storage };
    try writer.byte(0x84);
    try writer.u24le(sequence);
    for (frames) |value| {
        if (value.payload.len != 0) {
            try frame.encode(value, &writer);
            continue;
        }
        const start = writer.offset;
        var padded = value;
        padded.payload = "x";
        try frame.encode(padded, &writer);
        writer.offset -= 1;
        storage[start + 1] = 0;
        storage[start + 2] = 0;
    }
    return writer.written();
}

test "split pressure leaves the datagram unacknowledged so the sender can retry" {
    var config: Config = .{};
    config.protocol.maximum_split_parts = 4;
    config.session.maximum_concurrent_splits = 1;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();
    var collector: TestCollector = .{};
    var storage: [128]u8 = undefined;

    const first = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .split = .{ .count = 2, .id = 1, .index = 0 }, .payload = "ab" }};
    _ = try receiver.process(try testDatagram(0, &first, &storage), 0, &collector, TestCollector.deliver);
    const second = [_]frame.Frame{
        .{ .reliability = .reliable, .reliable_index = 1, .payload = "\xfeside" },
        .{ .reliability = .reliable_ordered, .reliable_index = 2, .order_index = 1, .order_channel = 0, .split = .{ .count = 2, .id = 2, .index = 0 }, .payload = "cd" },
    };
    var second_storage: [128]u8 = undefined;
    const second_wire = try testDatagram(1, &second, &second_storage);
    try std.testing.expectError(error.TooManyAssemblies, receiver.process(second_wire, 1, &collector, TestCollector.deliver));
    try std.testing.expectEqual(@as(u32, 1), receiver.datagrams.expected);
    try std.testing.expectEqual(@as(usize, 1), receiver.splits.count());

    const finish = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = 3, .order_index = 0, .order_channel = 0, .split = .{ .count = 2, .id = 1, .index = 1 }, .payload = "!" }};
    _ = try receiver.process(try testDatagram(2, &finish, &storage), 2, &collector, TestCollector.deliver);
    _ = try receiver.process(second_wire, 3, &collector, TestCollector.deliver);
    const last = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = 4, .order_index = 1, .order_channel = 0, .split = .{ .count = 2, .id = 2, .index = 1 }, .payload = "e" }};
    _ = try receiver.process(try testDatagram(3, &last, &storage), 4, &collector, TestCollector.deliver);
    try std.testing.expectEqual(@as(usize, 3), collector.count);
    try std.testing.expectEqualStrings("\xfeside", collector.get(0));
    try std.testing.expectEqualStrings("ab!", collector.get(1));
    try std.testing.expectEqualStrings("cde", collector.get(2));
    try std.testing.expectEqual(@as(usize, 0), receiver.splits.count());
}

test "zero-length frames consume ordering state without delivery" {
    var receiver = try Receiver.init(std.testing.allocator, .{});
    defer receiver.deinit();
    var collector: TestCollector = .{};
    var storage: [128]u8 = undefined;
    const frames = [_]frame.Frame{
        .{ .reliability = .reliable_ordered, .reliable_index = 1, .order_index = 1, .order_channel = 0, .payload = "after" },
        .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .payload = "" },
        .{ .reliability = .unreliable, .payload = "" },
        .{ .reliability = .reliable, .reliable_index = 2, .split = .{ .count = 2, .id = 3, .index = 0 }, .payload = "" },
        .{ .reliability = .reliable, .reliable_index = 3, .split = .{ .count = 2, .id = 3, .index = 1 }, .payload = "split" },
    };
    const receipt = try receiver.process(try testDatagram(0, &frames, &storage), 0, &collector, TestCollector.deliver);
    try std.testing.expectEqual(@as(?u32, 0), receipt.acknowledge);
    try std.testing.expectEqual(@as(usize, 2), collector.count);
    try std.testing.expectEqualStrings("after", collector.get(0));
    try std.testing.expectEqualStrings("split", collector.get(1));
    try std.testing.expectEqual(@as(u32, 2), try receiver.ordered.expectedIndex(0));
    try std.testing.expectEqual(@as(u32, 4), receiver.reliable.expected);
}

test "ordered and reliable indices cross the 24-bit wrap" {
    var receiver = try Receiver.init(std.testing.allocator, .{});
    defer receiver.deinit();
    receiver.reliable = try receive_window.Window.init(receiver.reliable_storage, receiver.config.protocol.reliable_window, 0xfffffe);
    receiver.ordered.channels[0].expected = 0xfffffe;
    var collector: TestCollector = .{};
    var storage: [128]u8 = undefined;
    const frames = [_]frame.Frame{
        .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .payload = "third" },
        .{ .reliability = .reliable_ordered, .reliable_index = 0xffffff, .order_index = 0xffffff, .order_channel = 0, .payload = "second" },
        .{ .reliability = .reliable_ordered, .reliable_index = 0xfffffe, .order_index = 0xfffffe, .order_channel = 0, .payload = "first" },
    };
    _ = try receiver.process(try testDatagram(0, &frames, &storage), 0, &collector, TestCollector.deliver);
    try std.testing.expectEqual(@as(usize, 3), collector.count);
    try std.testing.expectEqualStrings("first", collector.get(0));
    try std.testing.expectEqualStrings("second", collector.get(1));
    try std.testing.expectEqualStrings("third", collector.get(2));
    try std.testing.expectEqual(@as(u32, 1), try receiver.ordered.expectedIndex(0));
    try std.testing.expectEqual(@as(u32, 1), receiver.reliable.expected);
    const replay = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = 0xffffff, .order_index = 0xffffff, .order_channel = 0, .payload = "second" }};
    _ = try receiver.process(try testDatagram(1, &replay, &storage), 1, &collector, TestCollector.deliver);
    try std.testing.expectEqual(@as(usize, 3), collector.count);
}

test "datagram jumps are bounded before delivery including wrap and repeated attacks" {
    var config: Config = .{};
    config.protocol.receive_window = 8;
    config.protocol.maximum_datagram_gap = 32;
    config.protocol.maximum_acknowledged_datagrams = 4;
    for ([_]u32{ 0, 0xfffffc }) |initial| {
        var receiver = try Receiver.init(std.testing.allocator, config);
        defer receiver.deinit();
        receiver.datagrams = try receive_window.Window.init(receiver.datagram_storage, receiver.config.protocol.receive_window, initial);
        var collector: TestCollector = .{};
        var storage: [128]u8 = undefined;
        const frames = [_]frame.Frame{.{ .reliability = .unreliable, .payload = "ok" }};
        var scratch: [1]frame.Frame = undefined;
        const first = try receiver.process(try testDatagram(initial, &frames, &storage), 0, &collector, TestCollector.deliver);
        try std.testing.expectEqual(@as(?u32, initial), first.acknowledge);
        const expected = receiver.datagrams.expected;
        const next = receiver.datagrams.next;
        for (0..32) |_| {
            for ([_]u32{ 33, 0x7fffff }) |gap| {
                const wire = try testDatagram(uint24.add(expected, gap), &frames, &storage);
                try std.testing.expectError(error.DatagramWindowExceeded, receiver.process(wire, 1, &collector, TestCollector.deliver));
                try std.testing.expectError(error.DatagramWindowExceeded, receiver.processWithScratch(wire, 1, &scratch, &collector, TestCollector.deliver));
            }
        }
        try std.testing.expectEqual(expected, receiver.datagrams.expected);
        try std.testing.expectEqual(next, receiver.datagrams.next);
        try std.testing.expectEqual(@as(usize, 1), collector.count);
        const ordinary = try receiver.process(try testDatagram(uint24.add(expected, 2), &frames, &storage), 2, &collector, TestCollector.deliver);
        try std.testing.expectEqual(@as(usize, 2), ordinary.missing.?.count);
        const jump = uint24.add(expected, 32);
        const recovered = try receiver.processWithScratch(try testDatagram(jump, &frames, &storage), 3, &scratch, &collector, TestCollector.deliver);
        try std.testing.expectEqual(@as(?u32, jump), recovered.acknowledge);
        try std.testing.expectEqual(@as(usize, 4), recovered.missing.?.count);
        const stale = try receiver.process(try testDatagram(initial, &frames, &storage), 4, &collector, TestCollector.deliver);
        try std.testing.expectEqual(@as(?u32, initial), stale.acknowledge);
        try std.testing.expectEqual(@as(usize, 3), collector.count);
    }
}

test "a lost datagram does not block the datagram window" {
    var config: Config = .{};
    config.protocol.receive_window = 8;
    var receiver = try Receiver.init(std.testing.allocator, config);
    defer receiver.deinit();
    var collector: TestCollector = .{};
    var storage: [128]u8 = undefined;
    const far = [_]frame.Frame{.{ .reliability = .reliable, .reliable_index = 1, .payload = "far" }};
    const receipt = try receiver.process(try testDatagram(20, &far, &storage), 0, &collector, TestCollector.deliver);
    try std.testing.expectEqual(@as(?u32, 20), receipt.acknowledge);
    try std.testing.expectEqualStrings("far", collector.get(0));

    const late = [_]frame.Frame{
        .{ .reliability = .reliable, .reliable_index = 0, .payload = "late" },
        .{ .reliability = .unreliable, .payload = "stale" },
        .{ .reliability = .reliable, .reliable_index = 1, .payload = "far" },
    };
    const stale = try receiver.process(try testDatagram(0, &late, &storage), 1, &collector, TestCollector.deliver);
    try std.testing.expectEqual(@as(?u32, 0), stale.acknowledge);
    try std.testing.expectEqual(@as(?receive_window.Gap, null), stale.missing);
    try std.testing.expectEqual(@as(usize, 2), collector.count);
    try std.testing.expectEqualStrings("late", collector.get(1));
}
