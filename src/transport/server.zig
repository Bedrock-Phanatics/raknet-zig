const std = @import("std");
const builtin = @import("builtin");

const Config = @import("../config.zig").Config;
const net_address = @import("address.zig");
const ack = @import("../protocol/ack.zig");
const backend = @import("socket.zig");
const connected = @import("../protocol/connected.zig");
const frame = @import("../protocol/frame.zig");
const offline = @import("../protocol/offline.zig");
const recovery = @import("../reliability/recovery.zig");
const cookie = @import("../security/cookie.zig");
const rate = @import("../security/rate_limit.zig");
const core_mod = @import("../session/core.zig");
const deadline_queue = @import("../session/deadline_queue.zig");
const EndpointKey = deadline_queue.Key;
const handshake = @import("../session/offline_handshake.zig");
const receipt_batch = @import("receipt_batch.zig");
const receiver = @import("../session/receiver.zig");
const socket_emitter = @import("socket_emitter.zig");
const transmitter_mod = @import("../session/transmitter.zig");
const QuotaAllocator = @import("../util/quota_allocator.zig").QuotaAllocator;
const time = @import("../util/time.zig");
const allocation_failures = @import("../util/allocation_failures.zig");

/// A late copy of the original handshake arrives well within this time.
const reconnect_silence_ms = 1000;

const State = enum { connecting, connected, closing, closed };
pub const SessionHandle = struct { endpoint: EndpointKey, owner: u64 };

pub const Options = struct {
    config: Config = .{},
    server_guid: u64 = 0,
    protocol_version: u8 = 11,
    /// Other RakNet versions to accept, such as 10 for Minecraft 1.16. See Session.protocol_version.
    additional_protocol_versions: []const u8 = &.{},
    advertisement: []const u8,
    receive_batch_size: usize = 32,
    socket_buffers: backend.BufferOptions = if (builtin.os.tag == .linux) .{ .receive_bytes = 4 * 1024 * 1024 } else .{},
    reuse_port: bool = false,
    offline_rate_per_second: u32 = 20,
    offline_burst: u32 = 40,
    global_offline_rate_per_second: u32 = 20_000,
    global_offline_burst: u32 = 40_000,
    maximum_session_memory_bytes: usize = 512 * 1024 * 1024,
    handshake_timeout_ms: u32 = 5_000,
    maintenance_interval_ms: u32 = 10,
};

pub const Callbacks = struct {
    context: *anyopaque,
    connected: *const fn (context: *anyopaque, session: *Session) core_mod.ApplicationCallbackError!void,
    message: *const fn (context: *anyopaque, session: *Session, payload: receiver.BorrowedPayload) core_mod.ApplicationCallbackError!void,
    disconnected: ?*const fn (context: *anyopaque, session: *Session) void = null,
    /// Untrusted input; false drops or consumes the datagram.
    filter_datagram: ?*const fn (context: *anyopaque, remote: std.Io.net.IpAddress, data: []const u8, now_ms: u64) bool = null,
};

const DeliveryBridge = struct {
    callbacks: Callbacks,
    session: *Session,
    now_ms: u64,
    connected: bool = false,

    fn establish(self: *DeliveryBridge) receiver.DeliveryError!void {
        self.session.state = .connected;
        self.connected = true;
        self.callbacks.connected(self.callbacks.context, self.session) catch return error.ApplicationFailure;
    }

    fn deliver(raw: *anyopaque, payload: receiver.BorrowedPayload) receiver.DeliveryError!void {
        const self: *DeliveryBridge = @ptrCast(@alignCast(raw));
        if (self.session.state == .closed) return;
        const packet = connected.decode(payload.bytes) catch return error.PeerProtocolFailure;
        switch (packet) {
            .connected_ping => |sent| {
                var wire: [17]u8 = undefined;
                const pong = connected.encodePong(sent, self.now_ms, &wire) catch return error.InternalFailure;
                self.session.sendControl(pong, .unreliable, self.now_ms) catch |err| return core_mod.deliverySendFailure(err);
            },
            .connection_request => |request| {
                if (self.session.state != .connecting) return;
                self.session.connection_requested = true;
                var wire: [1024]u8 = undefined;
                const remote = net_address.toRakNet(self.session.address);
                var systems: [20]offline.Address = @splat(net_address.unspecified(remote));
                const accepted = connected.encodeAddressList(.accepted, remote, 0, &systems, request.request_time, self.now_ms, &wire) catch return error.InternalFailure;
                self.session.sendControl(accepted, .reliable_ordered, self.now_ms) catch |err| return core_mod.deliverySendFailure(err);
            },
            .new_incoming_connection => {
                if (self.session.state == .connecting and self.session.connection_requested) try self.establish();
            },
            .disconnect => self.session.state = .closed,
            .detect_lost_connections => {
                var wire: [9]u8 = undefined;
                const ping = connected.encodePing(self.now_ms, &wire) catch return error.InternalFailure;
                self.session.sendControl(ping, .reliable, self.now_ms) catch |err| return core_mod.deliverySendFailure(err);
            },
            .user => |user| {
                // Clients only send this once they were accepted, so their confirmation is just late. Dropping the
                // message instead would lose it for good, as it has been received and will be acknowledged.
                if (self.session.state == .connecting and self.session.connection_requested) try self.establish();
                if (self.session.state == .connected) {
                    self.callbacks.message(self.callbacks.context, self.session, .init(user)) catch return error.ApplicationFailure;
                }
            },
            .connected_pong, .connection_request_accepted => {},
        }
    }
};

pub const PollStats = struct {
    datagrams: usize = 0,
    malformed: usize = 0,
    rate_limited_or_dropped: usize = 0,
    sessions_expired: usize = 0,
    sessions_failed: usize = 0,
    resource_failures: usize = 0,
    transport_failures: usize = 0,
    application_failures: usize = 0,
    internal_failures: usize = 0,
};

pub const ListenerStatistics = struct {
    active_sessions: usize,
    session_memory_bytes: usize,
    maximum_session_memory_bytes: usize,
    socket_buffers: backend.BufferSizes,
    traffic: backend.Traffic,
    unconnected_pings: u64,
    open_connection_requests_1: u64,
    open_connection_requests_2: u64,
    handshakes_started: u64,
    handshakes_completed: u64,
    handshakes_rejected: u64,
    ack_records_received: u64,
    ack_records_sent: u64,
    nack_records_received: u64,
    nack_records_sent: u64,
    retransmitted_datagrams: u64,
    malformed_datagrams: u64,
    dropped_datagrams: u64,
    recovery_bytes: usize,
    queued_packets_high_water: usize,
};

const SessionTotals = struct {
    ack_records_received: u64 = 0,
    ack_records_sent: u64 = 0,
    nack_records_received: u64 = 0,
    nack_records_sent: u64 = 0,
    retransmitted_datagrams: u64 = 0,
    queued_packets_high_water: usize = 0,

    fn add(self: *SessionTotals, stats: core_mod.Statistics) void {
        self.ack_records_received += stats.ack_records_received;
        self.ack_records_sent += stats.ack_records_sent;
        self.nack_records_received += stats.nack_records_received;
        self.nack_records_sent += stats.nack_records_sent;
        self.retransmitted_datagrams += stats.retransmitted_datagrams;
        self.queued_packets_high_water = @max(self.queued_packets_high_water, stats.queued_packets_high_water);
    }
};

/// Working space that is only live inside one call, so all sessions of a listener share it.
pub const SharedScratch = struct {
    allocator: std.mem.Allocator,
    ack_records: []ack.Record,
    wire: []u8,
    receipts: receipt_batch.Workspace,

    pub fn init(allocator: std.mem.Allocator, config: Config) !SharedScratch {
        const ack_records = try allocator.alloc(ack.Record, config.batching.maximum_ack_records);
        errdefer allocator.free(ack_records);
        const wire = try allocator.alloc(u8, config.protocol.maximum_mtu);
        errdefer allocator.free(wire);
        return .{
            .allocator = allocator,
            .ack_records = ack_records,
            .wire = wire,
            .receipts = try receipt_batch.Workspace.init(allocator, config.batching.maximum_ack_records, config.protocol.maximum_mtu),
        };
    }
    pub fn deinit(self: *SharedScratch) void {
        self.receipts.deinit();
        self.allocator.free(self.wire);
        self.allocator.free(self.ack_records);
        self.* = undefined;
    }
};

pub const Session = struct {
    allocator: std.mem.Allocator,
    socket: *backend.Socket,
    address: std.Io.net.IpAddress,
    key: EndpointKey,
    core: core_mod.Core,
    /// Borrowed from the listener.
    scratch: []u8,
    receipts: receipt_batch.Batch,
    ack_deadline_ms: ?u64 = null,
    outbound_deadline_ms: ?u64 = null,
    timer_cursor: u8 = 0,
    scheduling_deferred: bool = false,
    scheduling_dirty: bool = false,
    deadlines: *deadline_queue.Queue,
    timer: deadline_queue.Node,
    /// Counts what this session holds of the listener's budget.
    memory: QuotaAllocator,
    client_guid: u64,
    /// RakNet version from the client's handshake.
    protocol_version: u8 = 11,
    mtu: u16,
    state: State = .connecting,
    connection_requested: bool = false,
    last_seen_ms: u64,
    handshake_deadline_ms: u64,
    idle_timeout_ms: u32,
    // The application owns this pointer.
    user_data: ?*anyopaque = null,

    fn create(
        allocator: std.mem.Allocator,
        socket: *backend.Socket,
        deadlines: *deadline_queue.Queue,
        address: std.Io.net.IpAddress,
        key: EndpointKey,
        client_guid: u64,
        mtu: u16,
        now_ms: u64,
        handshake_timeout_ms: u32,
        shared: *SharedScratch,
        config: Config,
    ) !*Session {
        const self = try allocator.create(Session);
        errdefer allocator.destroy(self);
        const overhead = net_address.ipUdpOverhead(address);
        self.memory = .init(allocator, std.math.maxInt(usize));
        const counted = self.memory.allocator();
        var core = try core_mod.Core.initShared(counted, mtu, config, overhead, shared.ack_records);
        errdefer core.deinit();
        var receipts = try receipt_batch.Batch.init(counted, &shared.receipts, config.batching.maximum_ack_records, mtu - overhead, config.protocol.maximum_acknowledged_datagrams);
        errdefer receipts.deinit();
        self.* = .{
            .allocator = allocator,
            .socket = socket,
            .address = address,
            .key = key,
            .core = core,
            .scratch = shared.wire[0..core.transmitter_state.datagramMtu()],
            .receipts = receipts,
            .deadlines = deadlines,
            .timer = .{ .key = key },
            .memory = self.memory,
            .client_guid = client_guid,
            .mtu = mtu,
            .last_seen_ms = now_ms,
            .handshake_deadline_ms = time.deadline(now_ms, handshake_timeout_ms),
            .idle_timeout_ms = config.timing.idle_timeout_ms,
        };
        return self;
    }
    fn destroy(self: *Session) void {
        self.core.deinit();
        self.receipts.deinit();
        self.allocator.destroy(self);
    }
    pub fn setUserData(self: *Session, ptr: ?*anyopaque) void {
        self.user_data = ptr;
    }
    pub fn userData(self: *const Session) ?*anyopaque {
        return self.user_data;
    }
    pub fn isConnected(self: Session) bool {
        return self.state == .connected;
    }
    pub fn sessionHandle(self: *const Session) SessionHandle {
        return .{ .endpoint = self.key, .owner = self.core.send_owner };
    }
    pub fn pollSendReceipt(self: *Session) ?core_mod.SendReceipt {
        return self.core.pollSendReceipt();
    }
    pub fn statistics(self: *const Session) core_mod.Statistics {
        var stats = self.core.statistics();
        stats.ack_records_sent = self.receipts.ack_records_sent;
        stats.nack_records_sent = self.receipts.nack_records_sent;
        return stats;
    }
    pub fn close(self: *Session) void {
        if (self.state == .closing or self.state == .closed) return;
        const now_ms = time.nowMilliseconds(self.socket.io);
        switch (self.state) {
            .closing, .closed => return,
            .connecting => return self.closeAt(now_ms),
            .connected => {},
        }
        self.state = .closing;
        self.core.beginClose(now_ms);
        self.advanceClose(now_ms) catch return self.closeAt(now_ms);
        self.schedule() catch self.closeAt(now_ms);
    }
    pub fn closeNow(self: *Session) void {
        if (self.state == .closed) return;
        self.sayFarewell();
        self.closeAt(time.nowMilliseconds(self.socket.io));
    }
    // Best effort: without it the other side only notices once its own timeout runs out
    fn sayFarewell(self: *Session) void {
        const wire = self.core.farewell(self.scratch) catch return;
        self.socket.sendLossy(self.address, wire) catch {};
    }
    fn advanceClose(self: *Session, now_ms: u64) !void {
        if (self.state != .closing) return;
        switch (try self.core.advanceClose(now_ms)) {
            .pending => {},
            .flush => _ = try self.flushQueuedAt(now_ms),
            .done => self.closeAt(now_ms),
            .timed_out => {
                self.sayFarewell();
                self.closeAt(now_ms);
            },
        }
    }
    pub fn send(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8) !void {
        if (!try self.trySend(payload, reliability, channel)) _ = try self.queueSend(payload, reliability, channel);
    }
    pub fn trySend(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8) !bool {
        if (self.state != .connected) return error.NotConnected;
        _ = self.sendAt(payload, reliability, channel, time.nowMilliseconds(self.socket.io)) catch |err| {
            if (err == error.CongestionWindowFull or err == error.OutboundQueuePending) return false;
            self.closeOnError(.application_send, err);
            return err;
        };
        return true;
    }
    pub fn queueSend(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8) !core_mod.SendHandle {
        return self.queueSendImpl(payload, reliability, channel, false);
    }
    pub fn queueSendWithReceipt(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8) !core_mod.SendHandle {
        return self.queueSendImpl(payload, reliability, channel, true);
    }
    fn queueSendImpl(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8, receipt: bool) !core_mod.SendHandle {
        if (self.state != .connected) return error.NotConnected;
        const handle = (if (receipt) self.core.enqueueWithReceipt(payload, reliability, channel) else self.core.enqueueOutbound(.application, payload, reliability, channel)) catch |err| {
            self.closeOnError(.application_send, err);
            return err;
        };
        errdefer if (receipt) {
            _ = self.core.send_receipts.swapRemove(handle.id);
        };
        const now_ms = time.nowMilliseconds(self.socket.io);
        self.outbound_deadline_ms = now_ms;
        if (try self.core.outboundReady(.application)) {
            _ = self.flushQueuedAt(now_ms) catch |err| {
                self.closeOnErrorAt(.application_send, err, now_ms);
                return err;
            };
        } else {
            try self.schedule();
        }
        return handle;
    }
    pub fn cancelSend(self: *Session, handle: core_mod.SendHandle) core_mod.CancelResult {
        if (self.state != .connected) return .not_found;
        const result = self.core.cancelOutbound(handle);
        if (result == .canceled and self.core.outboundCount(.application) == 0) self.outbound_deadline_ms = null;
        return result;
    }
    pub fn flush(self: *Session) !core_mod.FlushResult {
        if (self.state != .connected) return error.NotConnected;
        return self.flushQueuedAt(time.nowMilliseconds(self.socket.io)) catch |err| {
            self.closeOnError(.application_send, err);
            return err;
        };
    }
    fn sendAt(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8, now_ms: u64) !usize {
        return self.sendAtLane(payload, reliability, channel, now_ms, false);
    }
    fn sendAtLane(self: *Session, payload: []const u8, reliability: frame.Reliability, channel: u8, now_ms: u64, control: bool) !usize {
        if (control) try self.flushReceipts();
        var emitter: socket_emitter.Emitter = .{ .socket = self.socket, .address = self.address };
        _ = if (control)
            try self.core.sendControl(payload, reliability, channel, self.scratch, now_ms, &emitter, socket_emitter.Emitter.emit)
        else
            try self.core.send(payload, reliability, channel, self.scratch, now_ms, &emitter, socket_emitter.Emitter.emit);
        if (control and self.core.outboundCount(.control) != 0) self.outbound_deadline_ms = now_ms;
        try self.schedule();
        return emitter.count;
    }
    fn sendControl(self: *Session, payload: []const u8, reliability: frame.Reliability, now_ms: u64) !void {
        _ = try self.sendAtLane(payload, reliability, 0, now_ms, true);
    }
    fn flushQueuedAt(self: *Session, now_ms: u64) !core_mod.FlushResult {
        return self.flushQueuedAtLimit(now_ms, self.core.config.batching.maximum_packets_per_iteration);
    }
    fn flushQueuedAtLimit(self: *Session, now_ms: u64, maximum_datagrams: usize) !core_mod.FlushResult {
        var emitter: socket_emitter.Emitter = .{ .socket = self.socket, .address = self.address };
        self.outbound_deadline_ms = null;
        const sent = try self.core.flushAllOutbound(self.scratch, maximum_datagrams, now_ms, &emitter, socket_emitter.Emitter.emit);
        if (sent.datagrams == maximum_datagrams and self.core.outbound_state.countAll() != 0) self.outbound_deadline_ms = now_ms;
        if (sent.datagrams != 0) try self.schedule();
        return sent;
    }
    fn queueReceipt(self: *Session, receipt: receiver.Receipt, now_ms: u64) !void {
        self.receipts.append(receipt) catch {
            try self.flushReceipts();
            try self.receipts.append(receipt);
        };
        if (self.receipts.isEmpty()) return;
        const delay = if (receipt.missing != null) 0 else self.core.config.timing.maximum_ack_delay_ms;
        const deadline = time.deadline(now_ms, delay);
        self.ack_deadline_ms = if (self.ack_deadline_ms) |current| @min(current, deadline) else deadline;
        try self.schedule();
    }
    /// Stops taking in data until resumed, for an application that can't keep up. The sender backs off as it would
    /// for a congested link, and nothing is lost. Its idle timeout doesn't run meanwhile, but a disconnect goes
    /// unnoticed too, so keep pauses short.
    pub fn setReceivePaused(self: *Session, paused: bool) void {
        if (paused) {
            self.core.receive_paused = true;
            return;
        }
        if (!self.core.receive_paused) return;
        const missing = self.core.resumeReceive() orelse return;
        if (self.state == .closed) return;
        self.queueReceipt(.{ .missing = missing }, time.nowMilliseconds(self.socket.io)) catch return;
        self.flushReceipts() catch {};
    }
    fn flushReceipts(self: *Session) !void {
        _ = try self.flushReceiptsUpTo(self.receipts.count());
    }
    fn flushReceiptsUpTo(self: *Session, maximum_work: usize) !usize {
        const sent = try self.receipts.flush(self.socket, &self.address, maximum_work);
        if (self.receipts.isEmpty()) self.ack_deadline_ms = null;
        return sent;
    }
    fn schedule(self: *Session) !void {
        if (self.scheduling_deferred) {
            self.scheduling_dirty = true;
            return;
        }
        var deadline = time.deadline(self.last_seen_ms, self.idle_timeout_ms);
        if (self.core.receiver_state.hasPendingDeliveries()) deadline = self.last_seen_ms;
        if (self.state == .connecting) deadline = @min(deadline, self.handshake_deadline_ms);
        if (self.ack_deadline_ms) |ack_deadline| deadline = @min(deadline, ack_deadline);
        if (self.outbound_deadline_ms) |outbound| deadline = @min(deadline, outbound);
        if (self.core.nextRetransmissionDeadline()) |retransmission| deadline = @min(deadline, retransmission);
        if (self.core.nextSplitDeadline()) |split| deadline = @min(deadline, split);
        if (self.core.close_deadline_ms) |close_deadline| deadline = @min(deadline, close_deadline);
        try self.deadlines.upsert(&self.timer, deadline);
    }
    fn processDueTimers(self: *Session, now_ms: u64, maximum_work: usize, bridge: *DeliveryBridge) !usize {
        var remaining = maximum_work;
        var active: usize = @as(usize, @intFromBool(self.ack_deadline_ms != null and self.ack_deadline_ms.? <= now_ms)) +
            @intFromBool(self.outbound_deadline_ms != null and self.outbound_deadline_ms.? <= now_ms) +
            @intFromBool(if (self.core.nextSplitDeadline()) |deadline| deadline <= now_ms else false) +
            @intFromBool(if (self.core.nextRetransmissionDeadline()) |deadline| deadline <= now_ms else false) +
            @intFromBool(self.core.receiver_state.hasPendingDeliveries());
        const start = self.timer_cursor;
        var visited: usize = 0;
        while (visited < 5 and remaining != 0 and active != 0) : (visited += 1) {
            const timer = (start + visited) % 5;
            const due = switch (timer) {
                0 => self.ack_deadline_ms != null and self.ack_deadline_ms.? <= now_ms,
                1 => self.outbound_deadline_ms != null and self.outbound_deadline_ms.? <= now_ms,
                2 => if (self.core.nextSplitDeadline()) |deadline| deadline <= now_ms else false,
                3 => if (self.core.nextRetransmissionDeadline()) |deadline| deadline <= now_ms else false,
                else => self.core.receiver_state.hasPendingDeliveries(),
            };
            if (!due) continue;
            const quota = @max(@as(usize, 1), remaining / active);
            const used = switch (timer) {
                0 => try self.flushReceiptsUpTo(quota),
                1 => (try self.flushQueuedAtLimit(now_ms, quota)).datagrams,
                2 => (try self.core.expireSplits(now_ms, quota)).inspected,
                3 => try self.flushRetransmissions(now_ms, quota),
                else => try self.core.receiver_state.drainPending(quota, bridge, DeliveryBridge.deliver),
            };
            remaining -= @min(remaining, @max(@as(usize, 1), used));
            active -= 1;
            self.timer_cursor = @intCast((timer + 1) % 5);
        }
        return maximum_work - remaining;
    }
    fn flushRetransmissions(self: *Session, now_ms: u64, maximum_work: usize) !usize {
        const receipts_sent = try self.flushReceiptsUpTo(maximum_work);
        const remaining = maximum_work - receipts_sent;
        if (remaining == 0) return receipts_sent;
        var due: [256]recovery.Due = undefined;
        const batch = self.core.collectRetransmissions(now_ms, due[0..@min(due.len, remaining)], remaining);
        if (batch.exhausted != 0) return error.RetransmissionLimitExceeded;
        for (batch.items) |item| self.socket.sendLossy(self.address, item.data) catch return error.TransportFailure;
        return receipts_sent + batch.inspected;
    }

    fn closeOnError(self: *Session, transition: core_mod.SessionTransition, err: anyerror) void {
        self.closeOnErrorAt(transition, err, time.nowMilliseconds(self.socket.io));
    }

    fn closeOnErrorAt(self: *Session, transition: core_mod.SessionTransition, err: anyerror, now_ms: u64) void {
        if (core_mod.classifyTransitionError(transition, err).disposition != .close_session) return;
        self.sayFarewell();
        self.closeAt(now_ms);
    }

    fn closeAt(self: *Session, now_ms: u64) void {
        self.state = .closed;
        self.core.failSendReceipts();
        self.deadlines.upsert(&self.timer, now_ms) catch {};
    }
};

// std.HashMap leaves a tombstone for every removed key, so lookups get slower with each player that has left.
const SessionMap = std.array_hash_map.Auto(EndpointKey, *Session);

/// Memory in use, in eighths of the budget, from which the session holding most may be closed.
const pressure_eighths = 7;
const pressure_interval_ms = 100;

pub const Listener = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    config: Config,
    socket: backend.Socket,
    session_quota: QuotaAllocator,
    sessions: SessionMap = .empty,
    deadlines: deadline_queue.Queue,
    advertisement: []u8,
    rate_entries: []rate.Entry,
    retired: SessionTotals = .{},
    handshakes_started: u64 = 0,
    handshakes_completed: u64 = 0,
    capacity_rejections: u64 = 0,
    malformed_datagrams: u64 = 0,
    dropped_datagrams: u64 = 0,
    limiter: rate.Limiter,
    handshake_handler: handshake.Handler,
    source_secret: u64,
    messages: []std.Io.net.IncomingMessage,
    receive_storage: []u8,
    frame_scratch: []frame.Frame,
    timer_entries: []deadline_queue.Entry,
    handshake_output: []u8,
    send_batch: backend.SendBatch,
    pending_message_index: usize = 0,
    pending_message_count: usize = 0,
    timer_turn: bool = false,
    closed: bool = false,
    accepting: bool = true,
    closed_socket: ?struct { address: std.Io.net.IpAddress, buffers: backend.BufferSizes, traffic: backend.Traffic } = null,
    handshake_timeout_ms: u32,
    shared: SharedScratch,
    pressure_check_ms: u64 = 0,
    timer_visits: u64 = 0,
    timer_lateness_ms: u64 = 0,
    maximum_timer_lateness_ms: u64 = 0,
    deferred_receive_packets: u64 = 0,

    pub fn listen(allocator: std.mem.Allocator, io: std.Io, address: std.Io.net.IpAddress, options: Options) !*Listener {
        try validateOptions(options);
        const self = try allocator.create(Listener);
        errdefer allocator.destroy(self);
        var socket = try backend.Socket.bindWithOptions(io, address, options.config.protocol.maximum_datagram_size, options.socket_buffers, options.reuse_port);
        errdefer socket.close();
        const advertisement = try allocator.alloc(u8, options.config.protocol.maximum_datagram_size - 35);
        errdefer allocator.free(advertisement);
        @memcpy(advertisement[0..options.advertisement.len], options.advertisement);
        const limiter_count = @min(options.config.listener.maximum_pending_handshakes, 65_536);
        const rate_entries = try allocator.alloc(rate.Entry, limiter_count);
        errdefer allocator.free(rate_entries);
        const limiter = try rate.Limiter.init(
            rate_entries,
            .{
                .tokens_per_second = options.offline_rate_per_second,
                .burst = options.offline_burst,
                .global_tokens_per_second = options.global_offline_rate_per_second,
                .global_burst = options.global_offline_burst,
            },
            time.nowMilliseconds(io),
        );
        const messages = try allocator.alloc(std.Io.net.IncomingMessage, options.receive_batch_size);
        errdefer allocator.free(messages);
        const receive_size = try std.math.mul(usize, options.receive_batch_size, options.config.protocol.maximum_datagram_size);
        const receive_storage = try allocator.alloc(u8, receive_size);
        errdefer allocator.free(receive_storage);
        const handshake_output = try allocator.alloc(u8, options.config.protocol.maximum_datagram_size);
        errdefer allocator.free(handshake_output);
        const frame_scratch = try allocator.alloc(frame.Frame, options.config.batching.maximum_packets_per_iteration);
        errdefer allocator.free(frame_scratch);
        const timer_entries = try allocator.alloc(deadline_queue.Entry, options.config.batching.maximum_packets_per_iteration);
        errdefer allocator.free(timer_entries);
        var send_batch = try backend.SendBatch.init(allocator, 64, options.config.protocol.maximum_datagram_size);
        errdefer send_batch.deinit();
        var shared = try SharedScratch.init(allocator, options.config);
        errdefer shared.deinit();
        var deadlines = try deadline_queue.Queue.init(allocator, options.config.listener.maximum_connections);
        errdefer deadlines.deinit();
        var random: [80]u8 = undefined;
        io.random(&random);
        const guid = if (options.server_guid != 0) options.server_guid else std.mem.readInt(u64, random[0..8], .little);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .config = options.config,
            .socket = socket,
            .session_quota = QuotaAllocator.init(allocator, options.maximum_session_memory_bytes),
            .deadlines = deadlines,
            .advertisement = advertisement,
            .rate_entries = rate_entries,
            .limiter = limiter,
            .handshake_handler = undefined,
            .source_secret = std.mem.readInt(u64, random[72..80], .little),
            .messages = messages,
            .receive_storage = receive_storage,
            .frame_scratch = frame_scratch,
            .timer_entries = timer_entries,
            .handshake_output = handshake_output,
            .send_batch = send_batch,
            .handshake_timeout_ms = options.handshake_timeout_ms,
            .shared = shared,
        };
        self.handshake_handler = try handshake.Handler.init(
            guid,
            options.protocol_version,
            options.config.protocol.minimum_mtu,
            options.config.protocol.maximum_mtu,
            self.advertisement[0..options.advertisement.len],
            .{ .current_key = random[8..40].*, .previous_key = random[40..72].* },
            &self.limiter,
        );
        self.handshake_handler.acceptAlso(options.additional_protocol_versions) catch unreachable;
        return self;
    }

    pub fn kernelBufferSizes(self: *const Listener) backend.BufferSizes {
        if (self.closed_socket) |snapshot| return snapshot.buffers;
        return self.socket.kernelBufferSizes();
    }
    pub fn localAddress(self: *const Listener) std.Io.net.IpAddress {
        if (self.closed_socket) |snapshot| return snapshot.address;
        return self.socket.value.address;
    }
    pub fn statistics(self: *const Listener) ListenerStatistics {
        var totals = self.retired;
        var recovery_bytes: usize = 0;
        for (self.sessions.values()) |session| {
            const stats = session.statistics();
            totals.add(stats);
            recovery_bytes += stats.recovery_payload_bytes;
        }
        const handshake_counters = self.handshake_handler.counters;
        return .{
            .active_sessions = self.sessions.count(),
            .session_memory_bytes = self.session_quota.used_bytes,
            .maximum_session_memory_bytes = self.session_quota.maximum_bytes,
            .socket_buffers = self.kernelBufferSizes(),
            .traffic = if (self.closed_socket) |snapshot| snapshot.traffic else self.socket.traffic,
            .unconnected_pings = handshake_counters.unconnected_pings,
            .open_connection_requests_1 = handshake_counters.open_connection_requests_1,
            .open_connection_requests_2 = handshake_counters.open_connection_requests_2,
            .handshakes_started = self.handshakes_started,
            .handshakes_completed = self.handshakes_completed,
            .handshakes_rejected = handshake_counters.rejected + self.capacity_rejections,
            .ack_records_received = totals.ack_records_received,
            .ack_records_sent = totals.ack_records_sent,
            .nack_records_received = totals.nack_records_received,
            .nack_records_sent = totals.nack_records_sent,
            .retransmitted_datagrams = totals.retransmitted_datagrams,
            .malformed_datagrams = self.malformed_datagrams,
            .dropped_datagrams = self.dropped_datagrams,
            .recovery_bytes = recovery_bytes,
            .queued_packets_high_water = totals.queued_packets_high_water,
        };
    }

    pub fn setAdvertisement(self: *Listener, advertisement: []const u8) !void {
        if (advertisement.len > self.advertisement.len) return error.AdvertisementTooLarge;
        @memmove(self.advertisement[0..advertisement.len], advertisement);
        self.handshake_handler.advertisement = self.advertisement[0..advertisement.len];
    }
    pub fn sendRaw(self: *Listener, remote: std.Io.net.IpAddress, data: []const u8) !void {
        if (self.closed) return error.ConnectionClosed;
        if (data.len == 0) return error.EmptyPayload;
        if (data.len > self.config.protocol.maximum_mtu - net_address.ipUdpOverhead(remote)) return error.DatagramTooLarge;
        const cost: u32 = @intCast(1 + (data.len - 1) / 64);
        if (!self.limiter.allow(.query, self.sourceKey(endpointKey(remote)), cost, time.nowMilliseconds(self.io))) return error.RateLimited;
        try self.socket.send(remote, data);
    }
    pub fn lookupSession(self: *Listener, handle: SessionHandle) ?*Session {
        if (self.closed) return null;
        const found = self.sessions.get(handle.endpoint) orelse return null;
        return if (found.core.send_owner == handle.owner and found.state != .closed) found else null;
    }
    pub fn stopAccepting(self: *Listener) void {
        self.accepting = false;
    }
    pub fn beginShutdown(self: *Listener) void {
        if (self.closed) return;
        self.stopAccepting();
        for (self.sessions.values()) |session| session.close();
    }
    pub fn closeWithCallbacks(self: *Listener, callbacks: Callbacks) void {
        if (self.closed) return;
        self.stopAccepting();
        while (self.sessions.count() != 0) {
            const session = self.sessions.values()[self.sessions.count() - 1];
            session.closeNow();
            self.removeSession(session.key, callbacks);
        }
        self.close();
    }
    /// Cancel or await pending waitReadable() calls first.
    pub fn close(self: *Listener) void {
        if (self.closed) return;
        for (self.sessions.values()) |session| session.closeNow();
        self.closed_socket = .{ .address = self.socket.value.address, .buffers = self.socket.kernelBufferSizes(), .traffic = self.socket.traffic };
        self.closed = true;
        self.socket.close();
    }
    pub fn destroy(self: *Listener) void {
        self.close();
        for (self.sessions.values()) |session| session.destroy();
        self.sessions.deinit(self.session_quota.allocator());
        std.debug.assert(self.session_quota.used_bytes == 0);
        self.deadlines.deinit();
        self.send_batch.deinit();
        self.shared.deinit();
        self.allocator.free(self.timer_entries);
        self.allocator.free(self.frame_scratch);
        self.allocator.free(self.handshake_output);
        self.allocator.free(self.receive_storage);
        self.allocator.free(self.messages);
        self.allocator.free(self.rate_entries);
        self.allocator.free(self.advertisement);
        self.allocator.destroy(self);
    }

    pub fn nextDeadline(self: *const Listener) ?u64 {
        if (self.closed) return null;
        if (self.pending_message_index < self.pending_message_count) return 0;
        return self.protocolDeadline();
    }
    fn protocolDeadline(self: *const Listener) ?u64 {
        const entry = self.deadlines.peek() orelse return null;
        return entry.deadline_ms;
    }

    pub fn pollTimeout(self: *const Listener, limit: std.Io.Timeout) std.Io.Timeout {
        const deadline = self.nextDeadline() orelse return limit;
        return time.earliest(self.io, limit, time.atMilliseconds(deadline));
    }

    /// May run beside the owner; pass pollTimeout() to honor timers.
    pub fn waitReadable(self: *const Listener, timeout: std.Io.Timeout) !void {
        return self.socket.waitReadable(timeout);
    }

    pub fn processTimers(self: *Listener, now_ms: u64, callbacks: Callbacks) !PollStats {
        if (self.closed) return error.ConnectionClosed;
        self.socket.beginBatch(&self.send_batch);
        defer self.socket.endBatch();
        var stats: PollStats = .{};
        defer self.record(stats);
        self.processTimersInto(now_ms, callbacks, &stats, self.config.batching.maximum_packets_per_iteration);
        return stats;
    }

    pub fn poll(self: *Listener, timeout: std.Io.Timeout, callbacks: Callbacks) !PollStats {
        if (self.closed) return error.ConnectionClosed;
        self.socket.beginBatch(&self.send_batch);
        defer self.socket.endBatch();
        var stats: PollStats = .{};
        defer self.record(stats);
        if (self.timer_turn) {
            self.timer_turn = false;
            self.processTimersInto(time.nowMilliseconds(self.io), callbacks, &stats, self.config.batching.maximum_packets_per_iteration);
            return stats;
        }
        if (self.pending_message_index == self.pending_message_count) {
            const batch = self.socket.receiveMany(self.messages, self.receive_storage, self.pollTimeout(timeout)) catch |err| switch (err) {
                error.Timeout => {
                    self.processTimersInto(time.nowMilliseconds(self.io), callbacks, &stats, self.config.batching.maximum_packets_per_iteration);
                    return stats;
                },
                else => return err,
            };
            stats.malformed += batch.dropped_oversize;
            stats.transport_failures += @intFromBool(batch.trailing_error != null);
            self.pending_message_index = 0;
            self.pending_message_count = batch.messages.len;
        }
        var remaining = self.config.batching.maximum_packets_per_iteration;
        var now_ms = time.nowMilliseconds(self.io);
        var processed: usize = 0;
        while (self.pending_message_index < self.pending_message_count and remaining != 0) {
            if (processed != 0 and processed % 32 == 0) now_ms = time.nowMilliseconds(self.io);
            const message = self.messages[self.pending_message_index];
            self.pending_message_index += 1;
            processed += 1;
            stats.datagrams += 1;
            remaining -= 1;
            if (callbacks.filter_datagram) |filter| if (!filter(callbacks.context, message.from, message.data, now_ms)) {
                stats.rate_limited_or_dropped += 1;
                continue;
            };
            const key = endpointKey(message.from);
            if (self.sessions.get(key)) |session| {
                if (session.state != .closed and isOfflineHandshake(message.data)) {
                    self.processRepeatedHandshake(session, key, message, now_ms, callbacks, &stats);
                } else {
                    self.processExisting(session, key, message, now_ms, callbacks, &stats, &remaining);
                }
                continue;
            }

            if (!self.accepting) {
                stats.rate_limited_or_dropped += 1;
                continue;
            }

            switch (self.handleOffline(key, message, now_ms)) {
                .drop => stats.rate_limited_or_dropped += 1,
                .response => |wire| self.respond(message.from, wire, &stats),
                .accepted => |accepted| self.acceptSession(key, message.from, accepted, now_ms, &stats),
            }
        }
        if (self.pending_message_index == self.pending_message_count) {
            self.pending_message_index = 0;
            self.pending_message_count = 0;
        }
        self.deferred_receive_packets += self.pending_message_count - self.pending_message_index;
        self.processTimersInto(now_ms, callbacks, &stats, remaining);
        if (remaining == 0) if (self.protocolDeadline()) |deadline| {
            self.timer_turn = deadline <= now_ms;
        };
        return stats;
    }

    fn handleOffline(self: *Listener, key: EndpointKey, message: std.Io.net.IncomingMessage, now_ms: u64) handshake.Action {
        return self.handshake_handler.handle(
            message.data,
            net_address.toRakNet(message.from),
            &key,
            self.sourceKey(key),
            now_ms / 30_000,
            now_ms,
            self.handshake_output,
        );
    }

    // A failed reply is that client's packet loss. It must not end the turn for everyone else.
    fn respond(self: *Listener, remote: std.Io.net.IpAddress, wire: []const u8, stats: *PollStats) void {
        self.socket.sendLossy(remote, wire) catch {
            stats.transport_failures += 1;
        };
    }

    fn acceptSession(self: *Listener, key: EndpointKey, remote: std.Io.net.IpAddress, accepted: handshake.Accepted, now_ms: u64, stats: *PollStats) void {
        if (self.sessions.count() >= self.config.listener.maximum_connections) {
            stats.rate_limited_or_dropped += 1;
            self.capacity_rejections += 1;
            const response = offline.encodeNoFreeIncomingConnections(self.handshake_handler.server_guid, self.handshake_output) catch return;
            return self.respond(remote, response, stats);
        }
        self.createSession(key, remote, accepted, now_ms) catch {
            stats.rate_limited_or_dropped += 1;
            return;
        };
        self.handshakes_started += 1;
        self.respond(remote, accepted.response, stats);
    }

    fn createSession(self: *Listener, key: EndpointKey, remote: std.Io.net.IpAddress, accepted: handshake.Accepted, now_ms: u64) !void {
        const session_allocator = self.session_quota.allocator();
        try self.sessions.ensureUnusedCapacity(session_allocator, 1);
        const session = try Session.create(
            session_allocator,
            &self.socket,
            &self.deadlines,
            remote,
            key,
            accepted.client_guid,
            accepted.mtu,
            now_ms,
            self.handshake_timeout_ms,
            &self.shared,
            self.config,
        );
        errdefer session.destroy();
        session.protocol_version = accepted.protocol_version;
        try session.schedule();
        self.sessions.putAssumeCapacity(key, session);
    }

    fn processRepeatedHandshake(
        self: *Listener,
        session: *Session,
        key: EndpointKey,
        message: std.Io.net.IncomingMessage,
        now_ms: u64,
        callbacks: Callbacks,
        stats: *PollStats,
    ) void {
        session.flushReceipts() catch |err| {
            recordSessionFailure(stats, core_mod.classifyTransitionError(.receipt, err).class);
            return self.removeSession(key, callbacks);
        };
        switch (self.handleOffline(key, message, now_ms)) {
            .drop => stats.rate_limited_or_dropped += 1,
            .response => |wire| self.respond(message.from, wire, stats),
            .accepted => |accepted| {
                // The cookie proves the endpoint asked for this. Another GUID, or silence since the last
                // connected datagram, means its earlier connection is gone and would only block it.
                const replaces = accepted.client_guid != session.client_guid or
                    (session.state != .connecting and time.elapsed(now_ms, session.last_seen_ms) >= reconnect_silence_ms);
                if (!replaces) return self.respond(message.from, accepted.response, stats);
                self.removeSession(key, callbacks);
                if (!self.accepting) {
                    stats.rate_limited_or_dropped += 1;
                    return;
                }
                self.acceptSession(key, message.from, accepted, now_ms, stats);
            },
        }
    }

    fn processExisting(
        self: *Listener,
        session: *Session,
        key: EndpointKey,
        message: std.Io.net.IncomingMessage,
        now_ms: u64,
        callbacks: Callbacks,
        stats: *PollStats,
        remaining: *usize,
    ) void {
        if (session.state == .closed) {
            self.removeSession(key, callbacks);
            stats.rate_limited_or_dropped += 1;
            return;
        }
        if (session.core.dropPaused(message.data)) {
            session.last_seen_ms = now_ms;
            return;
        }
        session.scheduling_deferred = true;
        var removed = false;
        defer if (!removed) {
            session.scheduling_deferred = false;
            const dirty = session.scheduling_dirty;
            session.scheduling_dirty = false;
            if (dirty) session.schedule() catch {
                self.endSession(session, .internal, callbacks, stats);
            };
        };
        var bridge: DeliveryBridge = .{ .callbacks = callbacks, .session = session, .now_ms = now_ms };
        const processed_incoming = session.core.processIncomingCountedWithScratch(message.data, now_ms, self.frame_scratch, &bridge, DeliveryBridge.deliver) catch |err| {
            // Bill the bytes scanned before rejection so bad input is bounded without ending the turn for others.
            remaining.* -= @min(remaining.*, message.data.len / 64);
            const failure = core_mod.classifyIncomingError(err);
            if (failure.disposition == .reject) {
                if (failure.class == .resource) stats.rate_limited_or_dropped += 1 else stats.malformed += 1;
                return;
            }

            removed = true;
            self.endSession(session, failure.class, callbacks, stats);
            return;
        };
        session.last_seen_ms = now_ms;
        session.scheduling_dirty = true;
        if (bridge.connected) self.handshakes_completed += 1;
        const incoming = processed_incoming.incoming;
        const extra_work = processed_incoming.work_units -| 1;
        remaining.* -= @min(remaining.*, extra_work);
        if (incoming == .data) {
            session.queueReceipt(incoming.data, now_ms) catch |err| {
                removed = true;
                self.endSession(session, core_mod.classifyTransitionError(.receipt, err).class, callbacks, stats);
                return;
            };
        }
        if (session.state != .closed) {
            const flushed = session.flushQueuedAtLimit(now_ms, remaining.*) catch |err| {
                removed = true;
                self.endSession(session, core_mod.classifyTransitionError(.application_send, err).class, callbacks, stats);
                return;
            };
            remaining.* -= @min(remaining.*, flushed.datagrams);
            session.advanceClose(now_ms) catch |err| {
                removed = true;
                self.endSession(session, core_mod.classifyTransitionError(.application_send, err).class, callbacks, stats);
                return;
            };
        }
        if (session.state == .closed) {
            session.flushReceipts() catch |err| {
                recordSessionFailure(stats, core_mod.classifyTransitionError(.receipt, err).class);
            };
            removed = true;
            self.removeSession(key, callbacks);
        }
    }

    // Close to the budget, the next allocation would fail for whichever session needs it. Only one holding more than
    // an equal share is to blame, so end the largest of those first.
    fn relievePressure(self: *Listener, now_ms: u64, callbacks: Callbacks, stats: *PollStats) void {
        const quota = &self.session_quota;
        if (quota.used_bytes < quota.maximum_bytes / 8 * pressure_eighths or now_ms < self.pressure_check_ms) return;
        var largest: ?*Session = null;
        var largest_bytes = quota.maximum_bytes / @max(1, self.sessions.count());
        for (self.sessions.values()) |session| if (session.memory.used_bytes > largest_bytes) {
            largest_bytes = session.memory.used_bytes;
            largest = session;
        };
        if (largest) |session| return self.endSession(session, .resource, callbacks, stats);
        self.pressure_check_ms = now_ms +| pressure_interval_ms;
    }

    fn processTimersInto(self: *Listener, now_ms: u64, callbacks: Callbacks, stats: *PollStats, maximum_work: usize) void {
        self.relievePressure(now_ms, callbacks, stats);
        if (maximum_work == 0) return;
        var due_count: usize = 0;
        while (due_count < @min(self.timer_entries.len, maximum_work)) : (due_count += 1) {
            const entry = self.deadlines.popDue(now_ms) orelse break;
            self.timer_visits += 1;
            const lateness = now_ms - entry.deadline_ms;
            self.timer_lateness_ms +|= lateness;
            self.maximum_timer_lateness_ms = @max(self.maximum_timer_lateness_ms, lateness);
            self.timer_entries[due_count] = entry;
        }
        var remaining = maximum_work;
        for (self.timer_entries[0..due_count], 0..) |entry, index| {
            const session = self.sessions.get(entry.key) orelse {
                remaining -= 1;
                continue;
            };
            if (session.state == .closed) {
                self.removeSession(entry.key, callbacks);
                remaining -= 1;
                continue;
            }
            if ((session.state == .connecting and time.reached(now_ms, session.handshake_deadline_ms)) or
                time.reached(now_ms, time.deadline(session.last_seen_ms, session.idle_timeout_ms)))
            {
                stats.sessions_expired += 1;
                session.sayFarewell();
                self.removeSession(entry.key, callbacks);
                remaining -= 1;
                continue;
            }
            const sessions_left = due_count - index;
            const quota = @max(@as(usize, 1), remaining / sessions_left);
            session.scheduling_deferred = true;
            var bridge: DeliveryBridge = .{ .callbacks = callbacks, .session = session, .now_ms = now_ms };
            const used = session.processDueTimers(now_ms, quota, &bridge) catch |err| {
                self.endSession(session, if (err == error.RetransmissionLimitExceeded) .transport else core_mod.classifyIncomingError(err).class, callbacks, stats);
                continue;
            };
            if (bridge.connected) self.handshakes_completed += 1;
            remaining -= @min(remaining, @max(@as(usize, 1), used));
            session.advanceClose(now_ms) catch |err| {
                self.endSession(session, core_mod.classifyTransitionError(.application_send, err).class, callbacks, stats);
                continue;
            };
            if (session.state == .closed) {
                session.flushReceipts() catch |err| {
                    recordSessionFailure(stats, core_mod.classifyTransitionError(.receipt, err).class);
                };
                self.removeSession(entry.key, callbacks);
                continue;
            }
            session.scheduling_deferred = false;
            session.scheduling_dirty = false;
            session.schedule() catch {
                self.endSession(session, .internal, callbacks, stats);
            };
        }
    }
    fn record(self: *Listener, stats: PollStats) void {
        self.malformed_datagrams += stats.malformed;
        self.dropped_datagrams += stats.rate_limited_or_dropped;
    }

    fn sourceKey(self: *const Listener, endpoint: EndpointKey) u64 {
        var source = endpoint;
        @memset(source[17..], 0);
        // Whoever has one IPv6 address usually has all of its /64. IPv4 clients of a dual-stack socket keep theirs.
        const mapped_ipv4 = std.mem.allEqual(u8, source[1..11], 0) and source[11] == 0xff and source[12] == 0xff;
        if (source[0] == 6 and !mapped_ipv4) @memset(source[9..17], 0);
        return std.hash.Wyhash.hash(self.source_secret, &source);
    }

    // A failure on this side. The other one may be fine, so it gets to know.
    fn endSession(self: *Listener, session: *Session, class: core_mod.IncomingErrorClass, callbacks: Callbacks, stats: *PollStats) void {
        recordSessionFailure(stats, class);
        if (session.state != .closed) session.sayFarewell();
        session.state = .closed;
        self.removeSession(session.key, callbacks);
    }

    fn removeSession(self: *Listener, key: EndpointKey, callbacks: Callbacks) void {
        const removed = self.sessions.fetchSwapRemove(key) orelse return;
        _ = self.deadlines.remove(&removed.value.timer);
        removed.value.state = .closed;
        removed.value.core.failSendReceipts();
        self.retired.add(removed.value.statistics());
        if (callbacks.disconnected) |notify| notify(callbacks.context, removed.value);
        removed.value.destroy();
    }
};

fn validateOptions(options: Options) !void {
    try options.config.validate();
    try options.socket_buffers.validate();
    const invalid =
        options.receive_batch_size == 0 or
        options.receive_batch_size > 256 or
        options.advertisement.len > options.config.protocol.maximum_datagram_size -| 35 or
        options.maximum_session_memory_bytes == 0 or
        options.additional_protocol_versions.len > handshake.maximum_additional_versions or
        options.handshake_timeout_ms == 0;
    if (invalid) return error.InvalidConfiguration;
}

fn isOfflineHandshake(data: []const u8) bool {
    if (data.len == 0) return false;
    return switch (data[0]) {
        @backingInt(offline.Id.unconnected_ping),
        @backingInt(offline.Id.unconnected_ping_open_connections),
        @backingInt(offline.Id.open_connection_request_1),
        @backingInt(offline.Id.open_connection_request_2),
        => true,
        else => false,
    };
}

fn recordSessionFailure(stats: *PollStats, class: core_mod.IncomingErrorClass) void {
    stats.sessions_failed += 1;
    switch (class) {
        .protocol => stats.malformed += 1,
        .resource => stats.resource_failures += 1,
        .transport => stats.transport_failures += 1,
        .application => stats.application_failures += 1,
        .internal => stats.internal_failures += 1,
    }
}
fn endpointKey(address: std.Io.net.IpAddress) EndpointKey {
    var key: EndpointKey = @splat(0);
    switch (address) {
        .ip4 => |value| {
            key[0] = 4;
            @memcpy(key[1..5], &value.bytes);
            std.mem.writeInt(u16, key[17..19], value.port, .big);
        },
        .ip6 => |value| {
            key[0] = 6;
            @memcpy(key[1..17], &value.bytes);
            std.mem.writeInt(u16, key[17..19], value.port, .big);
            std.mem.writeInt(u32, key[19..23], value.interface.index, .big);
        },
    }
    return key;
}

test "listener asks Linux for more than the default receive buffer" {
    if (builtin.os.tag != .linux) return;
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;buffers" });
    defer listener.destroy();
    var plain = try backend.Socket.bind(io, address, 64);
    defer plain.close();
    try std.testing.expect(listener.kernelBufferSizes().receive_bytes.? > plain.kernelBufferSizes().receive_bytes.?);
}

test "listener answers an offline ping over loopback" {
    var io_instance: std.Io.Threaded = .init(std.testing.allocator, .{ .async_limit = .unlimited });
    defer io_instance.deinit();
    const io = io_instance.io();
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;zig-raknet" });
    defer listener.destroy();
    var client = try backend.Socket.bind(io, address, 2048);
    defer client.close();
    var ping: [33]u8 = undefined;
    var writer: @import("../protocol/cursor.zig").Writer = .{ .data = &ping };
    try writer.byte(@backingInt(offline.Id.unconnected_ping));
    try writer.u64be(123);
    try writer.bytes(&offline.magic);
    try writer.u64be(456);
    try client.send(listener.socket.value.address, &ping);
    const TestContext = struct { connections: usize = 0 };
    const Noop = struct {
        fn connected(raw: *anyopaque, _: *Session) !void {
            const value: *TestContext = @ptrCast(@alignCast(raw));
            value.connections += 1;
        }
        fn message(_: *anyopaque, _: *Session, _: receiver.BorrowedPayload) !void {}
    };
    var context: TestContext = .{};
    const stats = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    try std.testing.expectEqual(@as(usize, 1), stats.datagrams);
    var response: [2048]u8 = undefined;
    const message = try client.value.receive(io, &response);
    try std.testing.expectEqual(@backingInt(offline.Id.unconnected_pong), message.data[0]);

    var request1: [548]u8 = @splat(0);
    request1[0] = @backingInt(offline.Id.open_connection_request_1);
    @memcpy(request1[1..17], &offline.magic);
    request1[17] = 11;
    try client.send(listener.socket.value.address, &request1);
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    const reply1 = try client.value.receive(io, &response);
    try std.testing.expectEqual(@backingInt(offline.Id.open_connection_reply_1), reply1.data[0]);
    const cookie_value = std.mem.readInt(u32, reply1.data[26..30], .big);
    const mtu = std.mem.readInt(u16, reply1.data[30..32], .big);

    var request2_buffer: [64]u8 = undefined;
    var request2: @import("../protocol/cursor.zig").Writer = .{ .data = &request2_buffer };
    try request2.byte(@backingInt(offline.Id.open_connection_request_2));
    try request2.bytes(&offline.magic);
    try request2.u32be(cookie_value);
    try request2.byte(0);
    try offline.encodeAddress(net_address.toRakNet(listener.socket.value.address), &request2);
    try request2.u16be(mtu);
    try request2.u64be(0x8000_0000_0000_0001);
    try client.send(listener.socket.value.address, request2.written());
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    const reply2 = try client.value.receive(io, &response);
    try std.testing.expectEqual(@backingInt(offline.Id.open_connection_reply_2), reply2.data[0]);
    try std.testing.expectEqual(@as(u32, 1), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 1), listener.deadlines.count());
    const scheduled = listener.sessions.get(endpointKey(client.value.address)).?;
    try std.testing.expectEqual(scheduled.handshake_deadline_ms, listener.nextDeadline().?);

    try client.send(listener.socket.value.address, request2.written());
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    _ = try client.value.receive(io, &response);
    try std.testing.expectEqual(@as(u32, 1), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 1), listener.deadlines.count());

    scheduled.last_seen_ms = 1;
    try client.send(listener.socket.value.address, &.{0x80});
    const malformed_stats = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    try std.testing.expectEqual(@as(usize, 1), malformed_stats.malformed);
    try std.testing.expectEqual(@as(u64, 1), scheduled.last_seen_ms);

    const Sender = struct {
        socket: *backend.Socket,
        destination: std.Io.net.IpAddress,
        fn emit(raw: *anyopaque, _: u32, _: u16, wire: []const u8) transmitter_mod.EmitError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.socket.send(self.destination, wire) catch return error.TransportFailure;
        }
    };
    var sender: Sender = .{ .socket = &client, .destination = listener.socket.value.address };
    var transmitter = try transmitter_mod.Transmitter.init(std.testing.allocator, mtu, .{});
    defer transmitter.deinit();
    var send_scratch: [1492]u8 = undefined;
    var control: [512]u8 = undefined;
    const connection_request = try connected.encodeConnectionRequest(0x8000_0000_0000_0001, 1000, &control);
    _ = try transmitter.send(connection_request, .reliable_ordered, 0, send_scratch[0..mtu], &sender, Sender.emit);
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    try std.testing.expectEqual(@as(usize, 0), scheduled.receipts.count());
    const retransmission_deadline = scheduled.core.nextRetransmissionDeadline().?;
    try std.testing.expectEqual(retransmission_deadline, listener.nextDeadline().?);
    var accepted = false;
    for (0..4) |_| {
        const accepted_datagram = try client.value.receive(io, &response);
        if (accepted_datagram.data[0] & 0x40 != 0) continue;
        var decoded_datagram = try @import("../protocol/frame.zig").decodeDatagram(accepted_datagram.data);
        const accepted_frame = try @import("../protocol/frame.zig").decodeOne(&decoded_datagram.frames, 8192, 2048);
        if ((try connected.decode(accepted_frame.payload)) == .connection_request_accepted) {
            accepted = true;
            break;
        }
    }
    try std.testing.expect(accepted);

    _ = try transmitter.send(connection_request, .reliable_ordered, 0, send_scratch[0..mtu], &sender, Sender.emit);
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    accepted = false;
    for (0..4) |_| {
        const repeated_accepted = try client.value.receive(io, &response);
        if (repeated_accepted.data[0] & 0x40 != 0) continue;
        var repeated_datagram = try @import("../protocol/frame.zig").decodeDatagram(repeated_accepted.data);
        const repeated_frame = try @import("../protocol/frame.zig").decodeOne(&repeated_datagram.frames, 8192, 2048);
        if ((try connected.decode(repeated_frame.payload)) == .connection_request_accepted) {
            accepted = true;
            break;
        }
    }
    try std.testing.expect(accepted);
    try std.testing.expectEqual(@as(usize, 0), context.connections);

    const new_incoming = try connected.encodeAddressList(.incoming, net_address.toRakNet(listener.socket.value.address), 0, &.{}, 1000, 1001, &control);
    _ = try transmitter.send(new_incoming, .reliable_ordered, 0, send_scratch[0..mtu], &sender, Sender.emit);
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    try std.testing.expectEqual(@as(usize, 1), context.connections);
    _ = try transmitter.send(new_incoming, .reliable_ordered, 0, send_scratch[0..mtu], &sender, Sender.emit);
    _ = try listener.poll(.none, .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    try std.testing.expectEqual(@as(usize, 1), context.connections);
    const timer_stats = try listener.processTimers(std.math.maxInt(u64), .{ .context = &context, .connected = Noop.connected, .message = Noop.message });
    try std.testing.expectEqual(@as(usize, 1), timer_stats.sessions_expired);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expect(listener.nextDeadline() == null);
}

const HandshakePeer = struct {
    socket: backend.Socket,
    listener: *Listener,
    connected: usize = 0,
    disconnected: usize = 0,

    fn init(listener: *Listener) !HandshakePeer {
        return .{ .socket = try backend.Socket.bind(std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), 2048), .listener = listener };
    }

    fn onConnected(raw: *anyopaque, _: *Session) !void {
        const self: *HandshakePeer = @ptrCast(@alignCast(raw));
        self.connected += 1;
    }
    fn onMessage(_: *anyopaque, _: *Session, _: receiver.BorrowedPayload) !void {}
    fn onDisconnected(raw: *anyopaque, _: *Session) void {
        const self: *HandshakePeer = @ptrCast(@alignCast(raw));
        self.disconnected += 1;
    }

    fn poll(self: *HandshakePeer) !PollStats {
        return self.listener.poll(.none, .{ .context = self, .connected = onConnected, .message = onMessage, .disconnected = onDisconnected });
    }

    fn open(self: *HandshakePeer, version: u8, guid: u64) !*Session {
        const server = self.listener.socket.value.address;
        var output: [1200]u8 = undefined;
        var input: [2048]u8 = undefined;
        try self.socket.send(server, try offline.encodeOpenConnectionRequest1(version, 1200, &output));
        _ = try self.poll();
        const reply = try offline.decodeOpenConnectionReply1((try self.socket.value.receive(std.testing.io, &input)).data);
        try self.socket.send(server, try offline.encodeOpenConnectionRequest2(net_address.toRakNet(server), reply.cookie, reply.mtu, guid, &output));
        _ = try self.poll();
        const second = try offline.decodeOpenConnectionReply2((try self.socket.value.receive(std.testing.io, &input)).data, 576, 1492);
        try std.testing.expectEqual(net_address.toRakNet(self.socket.value.address), second.client_address);
        return self.listener.sessions.get(endpointKey(self.socket.value.address)).?;
    }
};

test "one listener accepts several versions and reports them per session" {
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), .{ .advertisement = "test", .additional_protocol_versions = &.{10} });
    defer listener.destroy();
    for ([_]u8{ 10, 11 }, 1..) |version, count| {
        var peer = try HandshakePeer.init(listener);
        defer peer.socket.close();
        const session = try peer.open(version, version);
        try std.testing.expectEqual(version, session.protocol_version);
        try std.testing.expectEqual(count, listener.sessions.count());
    }
}

test "a client that lost its connection can reconnect from the same endpoint at once" {
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try HandshakePeer.init(listener);
    defer peer.socket.close();

    const first = try peer.open(11, 1);
    first.state = .connected;
    const first_handle = first.sessionHandle();
    // A late copy of the handshake keeps the live connection.
    first.last_seen_ms = time.nowMilliseconds(std.testing.io);
    try std.testing.expectEqual(first_handle, (try peer.open(11, 1)).sessionHandle());
    try std.testing.expectEqual(@as(usize, 0), peer.disconnected);

    // A restarted client has a new GUID.
    const second = try peer.open(11, 2);
    try std.testing.expect(!std.meta.eql(first_handle, second.sessionHandle()));
    try std.testing.expectEqual(State.connecting, second.state);
    try std.testing.expectEqual(@as(usize, 1), peer.disconnected);

    // The same client gave up on a silent connection.
    second.state = .connected;
    const second_handle = second.sessionHandle();
    second.last_seen_ms -= reconnect_silence_ms;
    const third = try peer.open(11, 2);
    try std.testing.expect(!std.meta.eql(second_handle, third.sessionHandle()));
    try std.testing.expectEqual(@as(usize, 2), peer.disconnected);
    try std.testing.expectEqual(@as(usize, 1), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 1), listener.deadlines.count());
}

test "connected traffic requires a connection request first" {
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try HandshakePeer.init(listener);
    defer peer.socket.close();
    const session = try peer.open(11, 1);
    const callbacks: Callbacks = .{ .context = &peer, .connected = HandshakePeer.onConnected, .message = HandshakePeer.onMessage };
    var bridge: DeliveryBridge = .{ .callbacks = callbacks, .session = session, .now_ms = time.nowMilliseconds(std.testing.io) };
    var wire: [512]u8 = undefined;
    const incoming = try connected.encodeAddressList(.incoming, net_address.toRakNet(peer.socket.value.address), 0, &.{}, 1, 2, &wire);
    try DeliveryBridge.deliver(&bridge, .{ .bytes = incoming });
    try std.testing.expectEqual(State.connecting, session.state);
    try std.testing.expectEqual(@as(usize, 0), peer.connected);
}

test "a message that overtakes the end of the handshake still arrives" {
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try HandshakePeer.init(listener);
    defer peer.socket.close();
    const session = try peer.open(11, 1);
    var received: usize = 0;
    const Count = struct {
        fn connected(_: *anyopaque, _: *Session) !void {}
        fn message(raw: *anyopaque, _: *Session, _: receiver.BorrowedPayload) !void {
            const count: *usize = @ptrCast(@alignCast(raw));
            count.* += 1;
        }
    };
    var bridge: DeliveryBridge = .{ .callbacks = .{ .context = &received, .connected = Count.connected, .message = Count.message }, .session = session, .now_ms = time.nowMilliseconds(std.testing.io) };
    try DeliveryBridge.deliver(&bridge, .{ .bytes = "\xfeearly" });
    try std.testing.expectEqual(@as(usize, 0), received);
    session.connection_requested = true;
    try DeliveryBridge.deliver(&bridge, .{ .bytes = "\xfefirst" });
    try std.testing.expect(bridge.connected and session.isConnected());
    try std.testing.expectEqual(@as(usize, 1), received);
}

test "clients are limited per IPv4 address and per IPv6 network" {
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), .{ .advertisement = "test" });
    defer listener.destroy();
    const Source = struct {
        fn key(owner: *const Listener, text: []const u8) !u64 {
            return owner.sourceKey(endpointKey(try std.Io.net.IpAddress.parseLiteral(text)));
        }
    };
    try std.testing.expectEqual(try Source.key(listener, "[2001:db8:1:2::1]:1"), try Source.key(listener, "[2001:db8:1:2:ffff::9]:2"));
    try std.testing.expect(try Source.key(listener, "[2001:db8:1:2::1]:1") != try Source.key(listener, "[2001:db8:1:3::1]:1"));
    try std.testing.expect(try Source.key(listener, "[::ffff:192.0.2.1]:1") != try Source.key(listener, "[::ffff:192.0.2.2]:1"));
    try std.testing.expect(try Source.key(listener, "192.0.2.1:1") != try Source.key(listener, "192.0.2.2:1"));
}

test "the session hoarding memory is closed before others run out" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    const listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "test", .maximum_session_memory_bytes = 1 << 20 });
    defer listener.destroy();
    var harness: CloseHarness = .{};
    var peers: [4]backend.Socket = undefined;
    for (&peers) |*peer| {
        peer.* = try backend.Socket.bind(io, address, 576);
        _ = try CloseHarness.open(listener, peer);
    }
    defer for (&peers) |*peer| peer.close();
    const hoarder = listener.sessions.get(endpointKey(peers[1].value.address)).?;
    const handle = hoarder.sessionHandle();
    const payload: [1200]u8 = @splat(1);
    var index: u32 = 1;
    while (listener.session_quota.used_bytes < (1 << 20) / 8 * 7) : (index += 1) _ = try hoarder.core.receiver_state.ordered.push(0, index, &payload);
    const stats = try listener.processTimers(time.nowMilliseconds(io), harness.callbacks());
    try std.testing.expectEqual(@as(usize, 1), stats.resource_failures);
    try std.testing.expectEqual(@as(usize, 3), listener.sessions.count());
    try std.testing.expect(listener.lookupSession(handle) == null);
}

test "malformed datagrams do not end the turn for other peers" {
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0"), .{ .advertisement = "test" });
    defer listener.destroy();
    var bad = try HandshakePeer.init(listener);
    defer bad.socket.close();
    _ = try bad.open(11, 1);
    var invalid = [_]u8{0x80};
    var ping_wire: [33]u8 = undefined;
    const ping = try offline.encodeUnconnectedPing(1, 2, &ping_wire);
    const flags: std.Io.net.IncomingMessage.Flags = @bitCast(@as(u8, 0));
    for (listener.messages[0..8]) |*message| message.* = .{ .from = bad.socket.value.address, .data = &invalid, .control = &.{}, .flags = flags };
    listener.messages[8] = .{ .from = bad.socket.value.address, .data = @constCast(ping), .control = &.{}, .flags = flags };
    listener.messages[8].from.ip4.port ^= 1;
    listener.pending_message_count = 9;
    const stats = try bad.poll();
    try std.testing.expectEqual(@as(usize, 8), stats.malformed);
    try std.testing.expectEqual(@as(usize, 9), stats.datagrams);
}

test "native handles reject reconnects and shutdown fails pending sends before notification" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    const listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    var harness: CloseHarness = .{};
    const first = try CloseHarness.open(listener, &peer);
    const old = first.sessionHandle();
    try std.testing.expectEqual(first, listener.lookupSession(old).?);
    _ = try first.queueSendWithReceipt("\xfequeued", .reliable_ordered, 0);
    first.closeNow();
    try std.testing.expect(listener.lookupSession(old) == null);
    var invalid = [_]u8{0};
    try harness.inject(listener, peer.value.address, &invalid);
    try std.testing.expectEqual(@as(usize, 1), harness.failed_receipts);
    const second = try CloseHarness.open(listener, &peer);
    const current = second.sessionHandle();
    try std.testing.expect(old.owner != current.owner);
    try std.testing.expect(listener.lookupSession(old) == null);
    try std.testing.expectEqual(second, listener.lookupSession(current).?);
    _ = try second.queueSendWithReceipt("\xfepending", .reliable, 0);
    listener.beginShutdown();
    try std.testing.expect(!listener.accepting);
    try std.testing.expectError(error.NotConnected, second.send("\xferejected", .reliable, 0));
    listener.closeWithCallbacks(harness.callbacks());
    try std.testing.expectEqual(@as(usize, 2), harness.disconnected);
    try std.testing.expectEqual(@as(usize, 2), harness.failed_receipts);
    try std.testing.expect(harness.closed_on_disconnect);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 0), listener.deadlines.count());
    try std.testing.expect(listener.lookupSession(current) == null);
    try std.testing.expectEqual(@as(usize, 0), listener.statistics().active_sessions);
    try std.testing.expect(std.meta.eql(listener.localAddress(), listener.closed_socket.?.address));
    _ = listener.kernelBufferSizes();
    listener.closeWithCallbacks(harness.callbacks());
    try std.testing.expectEqual(@as(usize, 2), harness.disconnected);
}

test "stopping acceptance drops new offline requests while retaining existing sessions" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    const listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    var harness: CloseHarness = .{};
    const session = try CloseHarness.open(listener, &peer);
    listener.stopAccepting();
    var wire: [548]u8 = @splat(0);
    wire[0] = @backingInt(offline.Id.open_connection_request_1);
    @memcpy(wire[1..17], &offline.magic);
    wire[17] = 11;
    try harness.inject(listener, try std.Io.net.IpAddress.parseLiteral("127.0.0.1:1"), &wire);
    try std.testing.expectEqual(@as(u64, 0), listener.handshake_handler.counters.open_connection_requests_1);
    try std.testing.expectEqual(@as(u32, 1), listener.sessions.count());
    try std.testing.expect(session.isConnected());
    try std.testing.expectEqual(session, listener.lookupSession(session.sessionHandle()).?);
}

const CloseHarness = struct {
    disconnected: usize = 0,
    failed_receipts: usize = 0,
    closed_on_disconnect: bool = true,

    fn onConnect(_: *anyopaque, _: *Session) !void {}
    fn onMessage(_: *anyopaque, _: *Session, _: receiver.BorrowedPayload) !void {}
    fn onDisconnect(raw: *anyopaque, session: *Session) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.disconnected += 1;
        self.closed_on_disconnect = self.closed_on_disconnect and !session.isConnected();
        while (session.pollSendReceipt()) |receipt| if (receipt.outcome == .failed) {
            self.failed_receipts += 1;
        };
    }
    fn callbacks(self: *@This()) Callbacks {
        return .{ .context = self, .connected = onConnect, .message = onMessage, .disconnected = onDisconnect };
    }

    fn open(listener: *Listener, peer: *backend.Socket) !*Session {
        const key = endpointKey(peer.value.address);
        const allocator = listener.session_quota.allocator();
        const session = try Session.create(allocator, &listener.socket, &listener.deadlines, peer.value.address, key, 1, 576, time.nowMilliseconds(listener.io), 1000, &listener.shared, listener.config);
        errdefer session.destroy();
        try listener.sessions.put(allocator, key, session);
        session.state = .connected;
        try session.schedule();
        return session;
    }

    fn inject(self: *@This(), listener: *Listener, from: std.Io.net.IpAddress, wire: []u8) !void {
        listener.messages[0] = .{ .from = from, .data = wire, .control = &.{}, .flags = @bitCast(@as(u8, 0)) };
        listener.pending_message_index = 0;
        listener.pending_message_count = 1;
        _ = try listener.poll(.none, self.callbacks());
    }

    const Received = struct { sequence: u32, disconnect: bool };
    fn receive(peer: *backend.Socket) !Received {
        var storage: [576]u8 = undefined;
        while (true) {
            const message = try peer.value.receive(peer.io, &storage);
            if (message.data[0] & 0x40 != 0) continue;
            var decoded = try frame.decodeDatagram(message.data);
            const value = try frame.decodeOne(&decoded.frames, 8192, 2048);
            return .{ .sequence = decoded.sequence, .disconnect = value.payload[0] == @backingInt(offline.Id.disconnect_notification) };
        }
    }

    fn ack(self: *@This(), listener: *Listener, peer: *backend.Socket, sequence: u32) !void {
        var wire: [32]u8 = undefined;
        try self.inject(listener, peer.value.address, try @import("../protocol/datagram.zig").encodeControl(.ack, &.{.{ .first = sequence, .last = sequence }}, &wire));
    }
};

test "host filtering blocks before parsing and raw replies remain bounded" {
    const Harness = struct {
        calls: usize = 0,
        blocked_until: u64 = std.math.maxInt(u64),
        fn connected(_: *anyopaque, _: *Session) error{ApplicationFailure}!void {}
        fn message(_: *anyopaque, _: *Session, _: receiver.BorrowedPayload) error{ApplicationFailure}!void {}
        fn filter(raw: *anyopaque, _: std.Io.net.IpAddress, data: []const u8, now: u64) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return now >= self.blocked_until and std.mem.eql(u8, data, "validated");
        }
    };
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, address, .{ .advertisement = "test", .offline_burst = 2, .offline_rate_per_second = 1 });
    defer listener.destroy();
    var peer = try backend.Socket.bind(std.testing.io, address, 2048);
    defer peer.close();
    var harness: Harness = .{};
    var wire = [_]u8{0};
    for (0..2) |turn| {
        if (turn == 1) harness.blocked_until = 0;
        listener.messages[0] = .{ .from = peer.value.address, .data = &wire, .control = &.{}, .flags = @bitCast(@as(u8, 0)) };
        listener.pending_message_index = 0;
        listener.pending_message_count = 1;
        const stats = try listener.poll(.none, .{ .context = &harness, .connected = Harness.connected, .message = Harness.message, .filter_datagram = Harness.filter });
        try std.testing.expectEqual(@as(usize, 1), stats.rate_limited_or_dropped);
    }
    try std.testing.expectEqual(@as(usize, 2), harness.calls);
    try std.testing.expect(Harness.filter(&harness, peer.value.address, "validated", 0));
    try std.testing.expectEqual(@as(u64, 0), listener.malformed_datagrams);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expectError(error.EmptyPayload, listener.sendRaw(peer.value.address, ""));
    const oversized: [1492]u8 = @splat(0);
    try std.testing.expectError(error.DatagramTooLarge, listener.sendRaw(peer.value.address, &oversized));
    try listener.sendRaw(peer.value.address, "raw");
    var receive: [2048]u8 = undefined;
    const reply = try peer.receive(&receive, .{ .duration = .{ .raw = .fromMilliseconds(1000), .clock = .awake } });
    try std.testing.expectEqualStrings("raw", reply.data);
    const changed_port = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:1");
    try std.testing.expectEqual(listener.sourceKey(endpointKey(peer.value.address)), listener.sourceKey(endpointKey(changed_port)));
    const source = listener.sourceKey(endpointKey(changed_port));
    const now = time.nowMilliseconds(listener.io);
    try std.testing.expect(listener.limiter.allow(.query, source, 1, now));
    try std.testing.expect(!listener.limiter.allow(.query, source, 1, now));
    try std.testing.expectError(error.RateLimited, listener.sendRaw(changed_port, "raw"));
    const v6a = try std.Io.net.IpAddress.parseLiteral("[::1]:1");
    const v6b = try std.Io.net.IpAddress.parseLiteral("[::1]:2");
    try std.testing.expectEqual(listener.sourceKey(endpointKey(v6a)), listener.sourceKey(endpointKey(v6b)));
    listener.close();
    try std.testing.expectError(error.ConnectionClosed, listener.sendRaw(peer.value.address, "raw"));
}

test "forced close in a payload callback suppresses later frames" {
    const Harness = struct {
        calls: usize = 0,
        fn connected(_: *anyopaque, _: *Session) error{ApplicationFailure}!void {}
        fn message(raw: *anyopaque, session: *Session, _: receiver.BorrowedPayload) error{ApplicationFailure}!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            session.closeNow();
        }
    };
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    const listener = try Listener.listen(std.testing.allocator, std.testing.io, address, .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(std.testing.io, address, 576);
    defer peer.close();
    _ = try CloseHarness.open(listener, &peer);
    var harness: Harness = .{};
    var storage: [128]u8 = undefined;
    var control: [9]u8 = undefined;
    const ping = try connected.encodePing(0, &control);
    const frames = [_]frame.Frame{
        .{ .reliability = .reliable_ordered, .reliable_index = 0, .order_index = 0, .order_channel = 0, .payload = "\xfefirst" },
        .{ .reliability = .reliable_ordered, .reliable_index = 1, .order_index = 1, .order_channel = 0, .payload = "\xfesecond" },
        .{ .reliability = .unreliable, .payload = ping },
    };
    const wire = try @import("../protocol/datagram.zig").encodeData(0, &frames, &storage);
    listener.messages[0] = .{ .from = peer.value.address, .data = wire, .control = &.{}, .flags = @bitCast(@as(u8, 0)) };
    listener.pending_message_count = 1;
    _ = try listener.poll(.none, .{ .context = &harness, .connected = Harness.connected, .message = Harness.message });
    try std.testing.expectEqual(@as(usize, 1), harness.calls);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expectEqual(@as(u64, 2), listener.statistics().traffic.datagrams_sent);
}

test "graceful session close drains data and retransmits the disconnect until ACKed" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;close" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    var harness: CloseHarness = .{};
    const session = try CloseHarness.open(listener, &peer);

    _ = try session.queueSend("\xfefinal", .reliable_ordered, 0);
    session.close();
    session.close();
    try std.testing.expectEqual(State.closing, session.state);
    try std.testing.expectError(error.NotConnected, session.queueSend("\xfelate", .reliable_ordered, 0));
    try std.testing.expectError(error.NotConnected, session.send("\xfelate", .reliable_ordered, 0));

    try std.testing.expectEqual(@as(usize, 1), session.core.outbound_state.countAll());
    _ = try listener.processTimers(session.outbound_deadline_ms.?, harness.callbacks());
    const data = try CloseHarness.receive(&peer);
    try std.testing.expect(!data.disconnect);
    try std.testing.expect(!session.core.disconnect_queued);
    try harness.ack(listener, &peer, data.sequence);
    const disconnect = try CloseHarness.receive(&peer);
    try std.testing.expect(disconnect.disconnect);

    _ = try listener.processTimers(session.core.nextRetransmissionDeadline().?, harness.callbacks());
    const resent = try CloseHarness.receive(&peer);
    try std.testing.expect(resent.disconnect);
    try std.testing.expect(resent.sequence != disconnect.sequence);
    try std.testing.expectEqual(@as(u32, 1), listener.sessions.count());

    try harness.ack(listener, &peer, resent.sequence);
    try std.testing.expectEqual(@as(usize, 1), harness.disconnected);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 0), listener.deadlines.count());

    const stats = listener.statistics();
    try std.testing.expectEqual(@as(u64, 2), stats.ack_records_received);
    try std.testing.expectEqual(@as(u64, 1), stats.retransmitted_datagrams);
    try std.testing.expectEqual(@as(u64, 3), stats.traffic.datagrams_sent);
    try std.testing.expectEqual(@as(usize, 0), stats.recovery_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.queued_packets_high_water);
}

test "timers resume ordered delivery without another datagram and close on callback failure" {
    const Harness = struct {
        delivered: usize = 0,
        disconnected: usize = 0,
        fail: bool = false,
        fn connected(_: *anyopaque, _: *Session) !void {}
        fn message(raw: *anyopaque, _: *Session, payload: receiver.BorrowedPayload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail or payload.bytes.len != 2 or payload.bytes[1] != self.delivered) return error.ApplicationFailure;
            self.delivered += 1;
        }
        fn disconnectedCallback(raw: *anyopaque, _: *Session) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.disconnected += 1;
        }
        fn callbacks(self: *@This()) Callbacks {
            return .{ .context = self, .connected = @This().connected, .message = message, .disconnected = disconnectedCallback };
        }
    };
    const Mode = enum { normal, failure, disconnect };
    for ([_]Mode{ .normal, .failure, .disconnect }) |mode| {
        const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
        var config: Config = .{};
        config.batching.maximum_packets_per_iteration = 2;
        if (mode == .disconnect) config.timing.maximum_ack_delay_ms = 10;
        var listener = try Listener.listen(std.testing.allocator, std.testing.io, address, .{ .advertisement = "test", .config = config });
        defer listener.destroy();
        var peer = try backend.Socket.bind(std.testing.io, address, 576);
        defer peer.close();
        const session = try CloseHarness.open(listener, &peer);
        var harness: Harness = .{};
        var storage: [128]u8 = undefined;
        for ([_]u8{ 1, 2, 3, 4, 5, 0 }, 0..) |order, sequence| {
            const payload = [_]u8{ 0xfe, order };
            const frames = [_]frame.Frame{.{ .reliability = .reliable_ordered, .reliable_index = @intCast(sequence), .order_index = order, .order_channel = 0, .payload = if (mode == .disconnect and order == 3) &.{@backingInt(offline.Id.disconnect_notification)} else &payload }};
            const wire = try @import("../protocol/datagram.zig").encodeData(@intCast(sequence), &frames, &storage);
            listener.messages[0] = .{ .from = peer.value.address, .data = wire, .control = &.{}, .flags = @bitCast(@as(u8, 0)) };
            listener.pending_message_index = 0;
            listener.pending_message_count = 1;
            while (listener.pending_message_count != 0) _ = try listener.poll(.none, harness.callbacks());
        }
        try std.testing.expectEqual(@as(usize, 2), harness.delivered);
        try std.testing.expect(listener.nextDeadline().? <= time.nowMilliseconds(listener.io));
        harness.fail = mode == .failure;
        var failures: usize = 0;
        for (0..8) |_| {
            const stats = try listener.processTimers(time.nowMilliseconds(listener.io), harness.callbacks());
            failures += stats.application_failures;
            if (failures != 0 or harness.delivered == 6 or harness.disconnected != 0) break;
        }
        if (mode != .normal) {
            try std.testing.expectEqual(@as(usize, if (mode == .failure) 1 else 0), failures);
            try std.testing.expectEqual(@as(usize, 1), harness.disconnected);
            try std.testing.expectEqual(@as(usize, 0), listener.sessions.count());
            try std.testing.expectEqual(@as(usize, 0), listener.deadlines.count());
            if (mode == .disconnect) {
                try std.testing.expectEqual(@as(usize, 3), harness.delivered);
                var acknowledged = false;
                for (0..8) |_| {
                    const message = try peer.receive(&storage, .{ .duration = .{ .raw = .fromMilliseconds(1000), .clock = .awake } });
                    var records: [8]@import("../protocol/ack.zig").Record = undefined;
                    const packet = try @import("../protocol/datagram.zig").decode(message.data, &records, records.len, 8);
                    if (packet == .ack) for (packet.ack.records) |record| {
                        if (record.first <= 5 and record.last >= 5) acknowledged = true;
                    };
                    if (acknowledged) break;
                }
                try std.testing.expect(acknowledged);
            }
        } else {
            try std.testing.expectEqual(@as(usize, 6), harness.delivered);
            try std.testing.expectEqual(@as(usize, 0), session.core.receiver_state.ordered.count());
            try std.testing.expect(!session.core.receiver_state.hasPendingDeliveries());
            try std.testing.expect(listener.nextDeadline().? > time.nowMilliseconds(listener.io));
        }
    }
}

test "advertisement updates are bounded and used by the next pong" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;old" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 2048);
    defer peer.close();
    var harness: CloseHarness = .{};

    try listener.setAdvertisement("MCPE;Quark;11;1.21;7;100;");
    var ping: [33]u8 = undefined;
    var writer: @import("../protocol/cursor.zig").Writer = .{ .data = &ping };
    try writer.byte(@backingInt(offline.Id.unconnected_ping));
    try writer.u64be(1);
    try writer.bytes(&offline.magic);
    try writer.u64be(2);
    try harness.inject(listener, peer.value.address, &ping);
    var storage: [2048]u8 = undefined;
    const pong = try peer.value.receive(io, &storage);
    try std.testing.expectEqualStrings("MCPE;Quark;11;1.21;7;100;", pong.data[35..]);

    const too_large: [2048]u8 = @splat('x');
    try std.testing.expectError(error.AdvertisementTooLarge, listener.setAdvertisement(&too_large));
    try listener.setAdvertisement(listener.advertisement[5..8]);
    try std.testing.expectEqualStrings("Qua", listener.handshake_handler.advertisement);

    const stats = listener.statistics();
    try std.testing.expectEqual(@as(u64, 1), stats.unconnected_pings);
    try std.testing.expectEqual(@as(u64, 1), stats.traffic.datagrams_sent);
    try std.testing.expectEqual(@as(u64, pong.data.len), stats.traffic.bytes_sent);
}

test "session close is forced when the disconnect is never acknowledged" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;close" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    var harness: CloseHarness = .{};
    const session = try CloseHarness.open(listener, &peer);
    session.close();
    try std.testing.expect((try CloseHarness.receive(&peer)).disconnect);
    const deadline = session.core.close_deadline_ms.?;
    _ = try listener.processTimers(deadline - 1, harness.callbacks());
    try std.testing.expectEqual(@as(u32, 1), listener.sessions.count());
    _ = try listener.processTimers(deadline, harness.callbacks());
    try std.testing.expectEqual(@as(usize, 1), harness.disconnected);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 0), listener.deadlines.count());
}

test "remote disconnect during a local close removes the session promptly" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;close" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    var harness: CloseHarness = .{};
    const session = try CloseHarness.open(listener, &peer);
    _ = try session.queueSend("\xfeunacked", .reliable_ordered, 0);
    session.close();

    const Collector = struct {
        wire: [576]u8 = undefined,
        len: usize = 0,
        fn emit(raw: *anyopaque, _: u32, _: u16, wire: []const u8) transmitter_mod.EmitError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(self.wire[0..wire.len], wire);
            self.len = wire.len;
        }
    };
    var remote = try transmitter_mod.Transmitter.init(std.testing.allocator, 576, .{});
    defer remote.deinit();
    var collector: Collector = .{};
    var scratch: [576]u8 = undefined;
    _ = try remote.send(&.{@backingInt(offline.Id.disconnect_notification)}, .reliable_ordered, 0, &scratch, &collector, Collector.emit);
    try harness.inject(listener, peer.value.address, collector.wire[0..collector.len]);
    try std.testing.expectEqual(@as(usize, 1), harness.disconnected);
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 0), listener.deadlines.count());
}

test "closing a connecting session is immediate" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;close" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    var harness: CloseHarness = .{};
    const session = try CloseHarness.open(listener, &peer);
    session.state = .connecting;
    session.close();
    try std.testing.expectEqual(State.closed, session.state);
    _ = try listener.processTimers(time.nowMilliseconds(io), harness.callbacks());
    try std.testing.expectEqual(@as(u32, 0), listener.sessions.count());
}

test "ACK delay schedules while NACK remains urgent" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var socket = try backend.Socket.bind(io, address, 576);
    defer socket.close();
    var deadlines = try deadline_queue.Queue.init(std.testing.allocator, 1);
    defer deadlines.deinit();
    var config: Config = .{};
    config.timing.maximum_ack_delay_ms = 5;
    const key = endpointKey(socket.value.address);
    var shared = try SharedScratch.init(std.testing.allocator, config);
    defer shared.deinit();
    const session = try Session.create(std.testing.allocator, &socket, &deadlines, socket.value.address, key, 1, 576, 100, 1000, &shared, config);
    defer session.destroy();
    try session.queueReceipt(.{ .acknowledge = 1 }, 100);
    try std.testing.expectEqual(@as(?u64, 105), session.ack_deadline_ms);
    try session.queueReceipt(.{ .missing = .{ .first = 2, .last = 2, .count = 1 } }, 102);
    try std.testing.expectEqual(@as(?u64, 102), session.ack_deadline_ms);
}

test "incoming callback sends and receipts update the global deadline once" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "test" });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 576);
    defer peer.close();
    const session = try CloseHarness.open(listener, &peer);
    const Echo = struct {
        fn connected(_: *anyopaque, _: *Session) !void {}
        fn message(_: *anyopaque, target: *Session, payload: receiver.BorrowedPayload) error{ApplicationFailure}!void {
            _ = target.queueSend(payload.bytes, .reliable_ordered, 0) catch return error.ApplicationFailure;
        }
        fn emit(raw: *anyopaque, _: u32, _: u16, wire: []const u8) transmitter_mod.EmitError!void {
            const bytes: *std.ArrayList(u8) = @ptrCast(@alignCast(raw));
            bytes.appendSlice(std.testing.allocator, wire) catch return error.OutOfMemory;
        }
    };
    var transmitter = try transmitter_mod.Transmitter.init(std.testing.allocator, 576, .{});
    defer transmitter.deinit();
    var wire: std.ArrayList(u8) = .empty;
    defer wire.deinit(std.testing.allocator);
    var scratch: [576]u8 = undefined;
    _ = try transmitter.send("\xfetest", .reliable_ordered, 0, &scratch, &wire, Echo.emit);
    var unused: u8 = 0;
    var stats: PollStats = .{};
    var remaining: usize = 256;
    const before = listener.deadlines.diagnostics.upserts;
    listener.processExisting(session, session.key, .{ .from = peer.value.address, .data = wire.items, .control = &.{}, .flags = @bitCast(@as(u8, 0)) }, time.nowMilliseconds(io), .{ .context = &unused, .connected = Echo.connected, .message = Echo.message }, &stats, &remaining);
    try std.testing.expectEqual(before + 1, listener.deadlines.diagnostics.upserts);
    try std.testing.expect(!session.scheduling_deferred);
    try std.testing.expect(!session.scheduling_dirty);
    try std.testing.expectEqual(@as(usize, 1), listener.deadlines.count());
    try std.testing.expectEqual(@as(usize, 1), session.receipts.count());
}

test "every due session timer runs when several are due together" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var socket = try backend.Socket.bind(io, address, 576);
    defer socket.close();
    var deadlines = try deadline_queue.Queue.init(std.testing.allocator, 1);
    defer deadlines.deinit();
    const key = endpointKey(socket.value.address);
    var shared = try SharedScratch.init(std.testing.allocator, .{});
    defer shared.deinit();
    const session = try Session.create(std.testing.allocator, &socket, &deadlines, socket.value.address, key, 1, 576, 0, 1000, &shared, .{});
    defer session.destroy();
    try session.core.trackSent(0, "\x84\x00\x00\x00\x00\x00\x08\x01", 8, 0);
    try session.queueReceipt(.{ .acknowledge = 1 }, 0);
    session.outbound_deadline_ms = 0;
    const now = session.core.nextRetransmissionDeadline().?;
    var harness: CloseHarness = .{};
    var bridge: DeliveryBridge = .{ .callbacks = harness.callbacks(), .session = session, .now_ms = now };
    _ = try session.processDueTimers(now, 16, &bridge);
    try std.testing.expectEqual(@as(?u64, null), session.ack_deadline_ms);
    try std.testing.expectEqual(@as(?u64, null), session.outbound_deadline_ms);
    try std.testing.expect(session.core.nextRetransmissionDeadline().? > now);
}

test "continuous malformed input cannot starve a session close deadline" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var config: Config = .{};
    config.batching.maximum_packets_per_iteration = 1;
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "test", .config = config });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 2048);
    defer peer.close();
    const session = try CloseHarness.open(listener, &peer);
    session.state = .closing;
    session.core.close_deadline_ms = 0;
    try session.schedule();
    var harness: CloseHarness = .{};
    var invalid = [_]u8{0};
    for (listener.messages[0..3]) |*message| message.* = .{ .from = peer.value.address, .data = &invalid, .control = &.{}, .flags = @bitCast(@as(u8, 0)) };
    listener.pending_message_count = 3;
    _ = try listener.poll(.none, harness.callbacks());
    try std.testing.expectEqual(@as(usize, 1), listener.pending_message_index);
    try std.testing.expectEqual(@as(?u64, 0), listener.nextDeadline());
    try std.testing.expectEqual(@as(usize, 1), listener.sessions.count());
    _ = try listener.poll(.none, harness.callbacks());
    try std.testing.expectEqual(@as(usize, 1), listener.pending_message_index);
    try std.testing.expectEqual(@as(usize, 0), listener.sessions.count());
    try std.testing.expectEqual(@as(usize, 1), harness.disconnected);
    _ = try listener.poll(.none, harness.callbacks());
    try std.testing.expectEqual(@as(usize, 2), listener.pending_message_index);
}

test "global turn budget carries unread batch entries fairly" {
    const io = std.testing.io;
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var config: Config = .{};
    config.batching.maximum_packets_per_iteration = 1;
    var listener = try Listener.listen(std.testing.allocator, io, address, .{ .advertisement = "MCPE;budget", .receive_batch_size = 4, .config = config });
    defer listener.destroy();
    var peer = try backend.Socket.bind(io, address, 2048);
    defer peer.close();

    var ping: [33]u8 = undefined;
    var writer: @import("../protocol/cursor.zig").Writer = .{ .data = &ping };
    try writer.byte(@backingInt(offline.Id.unconnected_ping));
    try writer.u64be(1);
    try writer.bytes(&offline.magic);
    try writer.u64be(2);
    const flags: std.Io.net.IncomingMessage.Flags = @bitCast(@as(u8, 0));
    for (listener.messages[0..3]) |*message| message.* = .{ .from = peer.value.address, .data = &ping, .control = &.{}, .flags = flags };
    listener.pending_message_index = 0;
    listener.pending_message_count = 3;

    const Noop = struct {
        fn connected(_: *anyopaque, _: *Session) !void {}
        fn message(_: *anyopaque, _: *Session, _: receiver.BorrowedPayload) !void {}
    };
    var unused: u8 = 0;
    const callbacks: Callbacks = .{ .context = &unused, .connected = Noop.connected, .message = Noop.message };
    const first = try listener.poll(.none, callbacks);
    try std.testing.expectEqual(@as(usize, 1), first.datagrams);
    try std.testing.expectEqual(@as(usize, 1), listener.pending_message_index);
    const second = try listener.poll(.none, callbacks);
    try std.testing.expectEqual(@as(usize, 1), second.datagrams);
    try std.testing.expectEqual(@as(usize, 2), listener.pending_message_index);
    const third = try listener.poll(.none, callbacks);
    try std.testing.expectEqual(@as(usize, 1), third.datagrams);
    try std.testing.expectEqual(@as(usize, 0), listener.pending_message_count);
}

fn listenerAllocationScenario(allocator: std.mem.Allocator) !void {
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:0");
    var config: Config = .{};
    config.listener.maximum_pending_handshakes = 8;
    config.listener.maximum_connections = 1;
    config.batching.maximum_packets_per_iteration = 8;
    const listener = try Listener.listen(allocator, std.testing.io, address, .{
        .advertisement = "MCPE;allocation",
        .config = config,
        .receive_batch_size = 1,
    });
    listener.destroy();
}

test "listener initialization handles every allocation failure" {
    try allocation_failures.check(listenerAllocationScenario);
}
