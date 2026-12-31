const std = @import("std");

const offline = @import("../protocol/offline.zig");
const cookie = @import("../security/cookie.zig");
const rate = @import("../security/rate_limit.zig");

pub const Accepted = struct {
    response: []const u8,
    client_guid: u64,
    mtu: u16,
    protocol_version: u8,
    server_address: offline.Address,
};
pub const Action = union(enum) { drop, response: []const u8, accepted: Accepted };

pub const maximum_additional_versions = 7;

pub const Counters = struct {
    unconnected_pings: u64 = 0,
    open_connection_requests_1: u64 = 0,
    open_connection_requests_2: u64 = 0,
    rejected: u64 = 0,
};

pub const Handler = struct {
    server_guid: u64,
    /// Reported to clients whose version is not accepted.
    protocol_version: u8,
    additional_versions: [maximum_additional_versions]u8 = undefined,
    additional_version_count: usize = 0,
    minimum_mtu: u16,
    maximum_mtu: u16,
    advertisement: []const u8,
    cookies: cookie.Jar,
    limiter: *rate.Limiter,
    counters: Counters = .{},

    pub fn init(server_guid: u64, protocol_version: u8, minimum_mtu: u16, maximum_mtu: u16, advertisement: []const u8, cookies: cookie.Jar, limiter: *rate.Limiter) !Handler {
        if (minimum_mtu < 400 or minimum_mtu > maximum_mtu or advertisement.len > 65_535) return error.InvalidConfiguration;
        return .{
            .server_guid = server_guid,
            .protocol_version = protocol_version,
            .minimum_mtu = minimum_mtu,
            .maximum_mtu = maximum_mtu,
            .advertisement = advertisement,
            .cookies = cookies,
            .limiter = limiter,
        };
    }

    pub fn acceptAlso(self: *Handler, versions: []const u8) !void {
        if (versions.len > maximum_additional_versions) return error.InvalidConfiguration;
        @memcpy(self.additional_versions[0..versions.len], versions);
        self.additional_version_count = versions.len;
    }

    fn additionalVersions(self: *const Handler) []const u8 {
        return self.additional_versions[0..self.additional_version_count];
    }

    fn accepts(self: *const Handler, version: u8) bool {
        return version == self.protocol_version or std.mem.findScalar(u8, self.additionalVersions(), version) != null;
    }

    // Request 2 does not repeat the version, so the cookie carries it and no state is kept before then.
    fn createCookie(self: *const Handler, endpoint: []const u8, version: u8, epoch: u64) u32 {
        return self.cookies.createTagged(endpoint, version, epoch);
    }

    fn cookieVersion(self: *const Handler, value: u32, endpoint: []const u8, epoch: u64) ?u8 {
        if (self.cookies.verifyTagged(value, endpoint, self.protocol_version, epoch)) return self.protocol_version;
        for (self.additionalVersions()) |version| {
            if (self.cookies.verifyTagged(value, endpoint, version, epoch)) return version;
        }
        return null;
    }

    pub fn handle(self: *Handler, datagram: []const u8, remote: offline.Address, endpoint: []const u8, source_key: u64, epoch: u64, now_ms: u64, output: []u8) Action {
        if (datagram.len == 0 or datagram.len > 65_507) return .drop;
        return switch (datagram[0]) {
            @backingInt(offline.Id.unconnected_ping), @backingInt(offline.Id.unconnected_ping_open_connections) => self.ping(datagram, source_key, now_ms, output),
            @backingInt(offline.Id.open_connection_request_1) => self.request1(datagram, endpoint, source_key, epoch, now_ms, output),
            @backingInt(offline.Id.open_connection_request_2) => self.request2(datagram, remote, endpoint, source_key, epoch, now_ms, output),
            else => .drop,
        };
    }

    fn ping(self: *Handler, datagram: []const u8, source_key: u64, now_ms: u64, output: []u8) Action {
        self.counters.unconnected_pings += 1;
        const request = offline.decodeUnconnectedPing(datagram) catch return .drop;
        const response_size = 35 + self.advertisement.len;
        const cost: u32 = @intCast(@min(@as(usize, std.math.maxInt(u32)), (response_size + datagram.len - 1) / datagram.len));
        if (!self.limiter.allow(.query, source_key, @max(cost, 1), now_ms)) return .drop;
        const response = offline.encodeUnconnectedPong(request.time, self.server_guid, self.advertisement, output) catch return .drop;
        return .{ .response = response };
    }

    fn request1(self: *Handler, datagram: []const u8, endpoint: []const u8, source_key: u64, epoch: u64, now_ms: u64, output: []u8) Action {
        self.counters.open_connection_requests_1 += 1;
        // A larger probe still proves the path can carry the maximum.
        const request = offline.decodeOpenConnectionRequest1(datagram, self.minimum_mtu, std.math.maxInt(u16)) catch return self.reject();
        if (!self.limiter.allow(.probe, source_key, 1, now_ms)) return self.reject();
        if (!self.accepts(request.protocol_version)) {
            const response = offline.encodeIncompatibleProtocol(self.protocol_version, self.server_guid, output) catch return .drop;
            return .{ .response = response };
        }
        const value = self.createCookie(endpoint, request.protocol_version, epoch);
        const response = offline.encodeOpenConnectionReply1(self.server_guid, value, @min(request.mtu, self.maximum_mtu), true, output) catch return .drop;
        if (response.len > datagram.len) return .drop;
        return .{ .response = response };
    }

    fn request2(self: *Handler, datagram: []const u8, remote: offline.Address, endpoint: []const u8, source_key: u64, epoch: u64, now_ms: u64, output: []u8) Action {
        self.counters.open_connection_requests_2 += 1;
        const request = offline.decodeOpenConnectionRequest2(datagram, true, self.minimum_mtu, self.maximum_mtu) catch return self.reject();
        const version = self.cookieVersion(request.cookie.?, endpoint, epoch) orelse return self.reject();
        // Only counted once the cookie holds, so spoofed requests can't use up the allowance.
        if (!self.limiter.allow(.open, source_key, 1, now_ms)) return self.reject();
        const response = offline.encodeOpenConnectionReply2(self.server_guid, remote, request.mtu, output) catch return .drop;
        return .{ .accepted = .{ .response = response, .client_guid = request.client_guid, .mtu = request.mtu, .protocol_version = version, .server_address = request.server_address } };
    }

    fn reject(self: *Handler) Action {
        self.counters.rejected += 1;
        return .drop;
    }
};

const test_remote: offline.Address = .{ .ipv4 = .{ .octets = .{ 192, 0, 2, 1 }, .port = 19132 } };

test "request one is stateless, cookie bound, and non-amplifying" {
    var entries: [8]rate.Entry = undefined;
    var limiter = try rate.Limiter.init(&entries, .{ .tokens_per_second = 100, .burst = 100, .global_tokens_per_second = 100, .global_burst = 100 }, 0);
    const jar: cookie.Jar = .{ .current_key = @splat(3), .previous_key = @splat(4) };
    var handler = try Handler.init(7, 11, 576, 1492, "MCPE;server", jar, &limiter);
    var request: [548]u8 = @splat(0);
    request[0] = @backingInt(offline.Id.open_connection_request_1);
    @memcpy(request[1..17], &offline.magic);
    request[17] = 11;
    var output: [1492]u8 = undefined;
    const action = handler.handle(&request, test_remote, "192.0.2.1:19132", 1, 10, 0, &output);
    try std.testing.expect(action == .response);
    try std.testing.expect(action.response.len <= request.len);
}

test "handshake floods stay inside rate limits" {
    var entries: [4]rate.Entry = undefined;
    var limiter = try rate.Limiter.init(&entries, .{
        .tokens_per_second = 1,
        .burst = 4,
        .global_tokens_per_second = 1,
        .global_burst = 4,
    }, 0);
    const jar: cookie.Jar = .{ .current_key = @splat(3), .previous_key = @splat(4) };
    var handler = try Handler.init(7, 11, 576, 1492, "MCPE;server", jar, &limiter);
    var request: [548]u8 = @splat(0);
    request[0] = @backingInt(offline.Id.open_connection_request_1);
    @memcpy(request[1..17], &offline.magic);
    request[17] = 11;
    var output: [1492]u8 = undefined;
    var responses: usize = 0;
    for (0..10_000) |_| if (handler.handle(&request, test_remote, "192.0.2.1:19132", 1, 10, 0, &output) == .response) {
        responses += 1;
    };
    try std.testing.expectEqual(@as(usize, 4), responses);
}

test "accepted versions survive the stateless handshake and probes are clamped" {
    var entries: [8]rate.Entry = undefined;
    var limiter = try rate.Limiter.init(&entries, .{ .tokens_per_second = 100, .burst = 100, .global_tokens_per_second = 100, .global_burst = 100 }, 0);
    const jar: cookie.Jar = .{ .current_key = @splat(3), .previous_key = @splat(4) };
    var handler = try Handler.init(7, 11, 576, 1200, "MCPE;server", jar, &limiter);
    try handler.acceptAlso(&.{10});
    const endpoint = "192.0.2.1:19132";
    const server: offline.Address = .{ .ipv4 = .{ .octets = .{ 198, 51, 100, 1 }, .port = 19132 } };
    var probe: [1492]u8 = undefined;
    var output: [1492]u8 = undefined;
    var request: [128]u8 = undefined;
    for ([_]u8{ 10, 11 }) |version| {
        const first = handler.handle(try offline.encodeOpenConnectionRequest1(version, 1492, &probe), test_remote, endpoint, 1, 10, 0, &output);
        const reply = try offline.decodeOpenConnectionReply1(first.response);
        try std.testing.expectEqual(@as(u16, 1200), reply.mtu);
        const second = handler.handle(try offline.encodeOpenConnectionRequest2(server, reply.cookie, reply.mtu, 99, &request), test_remote, endpoint, 1, 11, 0, &output);
        try std.testing.expectEqual(version, second.accepted.protocol_version);
        try std.testing.expectEqual(test_remote, (try offline.decodeOpenConnectionReply2(second.accepted.response, 576, 1492)).client_address);
    }
    const refused = handler.handle(try offline.encodeOpenConnectionRequest1(9, 1200, &probe), test_remote, endpoint, 1, 10, 0, &output);
    try std.testing.expectEqual(@backingInt(offline.Id.incompatible_protocol_version), refused.response[0]);
    try std.testing.expectEqual(@as(u8, 11), refused.response[1]);
    try std.testing.expectError(error.InvalidConfiguration, handler.acceptAlso(&@as([8]u8, @splat(1))));
}
