const std = @import("std");

const backend = @import("socket.zig");
const session_core = @import("../session/core.zig");

pub const Emitter = struct {
    socket: *backend.Socket,
    address: std.Io.net.IpAddress,
    count: usize = 0,

    pub fn emit(raw: *anyopaque, wire: []const u8) session_core.SendError!void {
        const self: *Emitter = @ptrCast(@alignCast(raw));
        self.socket.sendLossy(self.address, wire) catch return error.TransportFailure;
        self.count += 1;
    }
};
