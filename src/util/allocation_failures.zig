const std = @import("std");

/// Fails every allocation `run` makes in turn. Whether an allocator can grow a block in place depends on where that
/// block landed, which would change the number of allocations between runs, so none ever does here.
pub fn check(comptime run: fn (std.mem.Allocator) anyerror!void) !void {
    var fixed: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(fixed.allocator(), run, .{});
}
