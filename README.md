# raknet-zig

A RakNet client and server library for Minecraft: Bedrock Edition, written in Zig.

> Version 0.4.0. Public APIs may change before 1.0.

## Install

Requires Zig 0.17.x and a `std.Io` provider.

```sh
zig fetch --save git+https://github.com/Bedrock-Phanatics/raknet-zig.git
```

Add the module to your `build.zig` after creating your executable as `exe`:

```zig
const raknet_dep = b.dependency("zig_raknet", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("raknet", raknet_dep.module("raknet"));
```

## Use

### Server

```zig
const std = @import("std");
const raknet = @import("raknet");

fn onConnected(_: *anyopaque, _: *raknet.Session) error{ApplicationFailure}!void {}

fn onMessage(
    _: *anyopaque,
    session: *raknet.Session,
    payload: raknet.BorrowedPayload,
) error{ApplicationFailure}!void {
    session.send(payload.bytes, .reliable_ordered, 0) catch
        return error.ApplicationFailure;
}

pub fn main(init: std.process.Init) !void {
    const address = try std.Io.net.IpAddress.parseLiteral("0.0.0.0:19132");
    const listener = try raknet.Server.listen(init.gpa, init.io, address, .{
        .advertisement = "MCPE;Example;11;1.21;0;20;0;world;Survival;1;19132;19133;",
    });
    defer listener.destroy();

    var context: u8 = 0;
    while (true) {
        _ = try listener.poll(.none, .{
            .context = &context,
            .connected = onConnected,
            .message = onMessage,
        });
    }
}
```

`poll` receives packets and advances protocol timers. Use `nextDeadline` and `processTimers` when integrating with another event loop. Sessions belong to the listener and become invalid after disconnect.

### Client

```zig
const std = @import("std");
const raknet = @import("raknet");

fn onMessage(_: *anyopaque, _: raknet.BorrowedPayload) error{ApplicationFailure}!void {}

pub fn main(init: std.process.Init) !void {
    const address = try std.Io.net.IpAddress.parseLiteral("127.0.0.1:19132");
    const client = try raknet.Client.connect(init.gpa, init.io, address, .{});
    defer client.destroy();

    try client.send("hello", .reliable_ordered, 0);

    var context: u8 = 0;
    while (true) {
        _ = client.poll(.none, &context, onMessage) catch |err| switch (err) {
            error.Timeout => continue,
            else => return err,
        };
    }
}
```

Payloads are valid only during their callback. Use `payload.toOwned(allocator)` to retain a copy and release it when done. Keep each client or listener on one event loop.

Ordered delivery that exhausts a turn budget resumes on the next deadline. External client event loops should use `processTimersWithMessages(now_ms, context, onMessage)` so buffered messages can be delivered without another datagram. `processTimers` only advances protocol timers; `poll` handles both. Advanced `Receiver` users must call `drainPending` while `hasPendingDeliveries` is true.

`send` sends immediately or queues a copy, returning an error if the queue is full. `trySend` returns `false` under backpressure without queuing. The caller can reuse its buffer after either call.

`queueSendWithReceipt` queues a reliable send and returns a `SendHandle`. Drain `pollSendReceipt()` after polling or advancing timers. Each accepted tracked send produces one `SendReceipt`: `acknowledged` after every fragment is ACKed, `canceled` when canceled before transmission, or `failed` on disconnect or timeout. An ACK confirms transport receipt, not application processing. Unreliable sends cannot request receipts. Unconsumed receipts count toward `maximum_queued_outbound_packets` and cause `SendReceiptQueueFull`; ordinary sends remain independent. Receipt storage is allocated only when requested. Tracked sends use separate datagrams; ordinary queued sends keep their existing packing.

Use `Session.sessionHandle()` and `Server.lookupSession(handle)` for commands crossing into the owner thread. Lookup returns null after removal or closure and rejects a handle from an earlier connection at the same endpoint. Handles contain no session pointer. The returned pointer is borrowed until that session is removed. Resolve it again for each command; copy `address` and `client_guid` when handling connection events. `statistics().smoothed_rtt_ms` exposes the existing transport RTT estimate.

`Client.close()` starts graceful shutdown. Keep calling `poll()` or `processTimersWithMessages()` until `isClosed()` is true. `Session.close()` requires continued listener polling. Closing rejects new sends and drains pending data until the shutdown timeout. `closeNow()` rejects sends immediately and fails outstanding receipts; listener polling removes closed server sessions. Every end other than one the peer asked for, whether forced, timed out or caused by an error, sends one unacknowledged disconnect notification. If that datagram is lost, the peer notices through its own timeout.

For staged server shutdown, call `stopAccepting()` to stop new offline handshakes, then close selected sessions, or call `beginShutdown()` to close all of them. Continue processing turns until `statistics().active_sessions` is zero or the host deadline expires. Cancel or await pending `waitReadable()` calls, then use `closeWithCallbacks(callbacks)` to force any remaining sessions closed. Drain their receipts and clear host state in `disconnected`; the session is destroyed immediately after that callback. `close()` and `destroy()` alone do not invoke callbacks. Destruction frees unconsumed receipts. Listener address, buffer sizes, and statistics remain readable after `close()`.

Keep transport operations and receipt polling on the owner thread. Do not recursively poll, close the listener, or destroy transport objects from a callback. Session callbacks may send or close their session. `nextDeadline()` returns an already-due deadline when received datagrams remain buffered; `processTimers()` does not consume those datagrams, so call `poll()` before waiting again. Compute `pollTimeout()` on the owner before starting `waitReadable()`. The host supplies its bounded command queue and cancels or rearms the wait when commands arrive.

`Callbacks.filter_datagram` runs before session lookup and RakNet parsing. Return `true` to continue validation or `false` to drop or consume the datagram. A host can use its own bounded address block table with expiry here, or validate a separate UDP query protocol. The input is untrusted and borrowed for the callback only; keep work bounded and never forward unchecked bytes to payload callbacks. `sendRaw(address, bytes)` sends a bounded UDP response using the same per-source and global rate limits as server list pings. Sources are IPv4 addresses or IPv6 /64 networks, so neither ports nor addresses within a network reset those limits. Pings, connection requests and requests that returned a valid cookie are limited separately, so a flood of one kind leaves the others their share. Cookies still bind the complete endpoint.

Negotiated MTU includes IP and UDP headers. Connected datagrams reserve 28 bytes for IPv4 and 48 for IPv6; frames also respect their 16-bit bit-length field and configured payload limit. IPv6 probes preserve RakNet's legacy 28-byte handshake convention by advertising a conservative value 20 bytes below the requested MTU. IPv6 probes below the configured minimum are rejected or omitted from the fallback ladder.

Sequenced messages (`unreliable_sequenced`, `reliable_sequenced`) are delivered on arrival unless a newer one, or a later ordered message of their channel, was delivered first. They never hold back ordered messages.

An application that cannot keep up calls `Session.setReceivePaused(true)`. Data datagrams are then dropped before they are read, so the sender slows down as it would on a congested link, and resuming asks for them again. Nothing reliable is lost. Keep pauses well below the peer's idle timeout and `split_timeout_ms`. A disconnect is not noticed during a pause.

`ServerOptions.additional_protocol_versions` accepts up to seven more RakNet versions beside `protocol_version`, for example 10 for Minecraft 1.16, and `Session.protocol_version` says which one a client used. This covers only RakNet itself: translating game packets is up to the application.

A client that lost its connection can reconnect from the same address and port at once. The listener replaces the old session when the handshake carries another client GUID, or when the old session has been silent for a second. The request must return the cookie, so it cannot be spoofed.

Expired incomplete reliable split messages close the session and fail pending send receipts: already-ACKed fragments cannot be recovered after their assembly is discarded. Unreliable split messages may expire without closing. Conflicting fragment counts involving reliable traffic also close the session. Advanced `Core` integrations must handle errors from `expireSplits()`; direct reassembler users must check `ExpiryBatch.reliable_expired`.

## Minecraft batches

Minecraft batch handling is provided by [Bedwire](https://github.com/Bedrock-Phanatics/bedwire)

## Configuration and scope

See the [configuration guide](docs/CONFIGURATION.md) for timeouts, connection limits, memory budgets, and per-poll work limits.

Applications handle Bedrock login, authentication, and encryption.

## Benchmarks vs go-raknet

Compared with [sandertv/go-raknet v1.15.2](https://github.com/sandertv/go-raknet/tree/v1.15.2)
using its own client against both servers, with reliable ordered echoes over
loopback. RTT is localhost echo time, not player ping. Medians of three samples of
0.4.0 on a shared cloud machine (4 CPUs, Xeon at 2.30 GHz), each server pinned to one CPU.

**Paced load**, one request per connection per interval:

| Workload | Server | RTT p50 / p99 (ms) | Server CPU | RSS (MiB) |
| --- | --- | --- | ---: | ---: |
| 100 conns, 128 B, 10/s | raknet-zig | 0.079 / 0.189 | 1.7% | 2.8 |
|  | go-raknet | 0.097 / 0.356 | 4.7% | 11.0 |
| 1,000 conns, 128 B, 10/s | raknet-zig | 0.112 / 0.388 | 8.8% | 13.8 |
|  | go-raknet | 0.326 / 4.586 | 26.3% | 37.1 |
| 4,096 conns, 128 B, 2.5/s | raknet-zig | 0.097 / 0.498 | 15.0% | 50.1 |
|  | go-raknet | 0.271 / 12.407 | 52.3% | 98.9 |
| 1,000 conns, 8 KiB, 1/s | raknet-zig | 0.110 / 0.302 | 5.5% | 27.8 |
|  | go-raknet | 0.160 / 3.189 | 22.2% | 41.5 |

**Overload**, with one outstanding request per connection, or 32 for 8 KiB:

| Workload | Server | Echoes/s | RTT p50 / p99 (ms) | RSS (MiB) | Completed runs |
| --- | --- | ---: | --- | ---: | ---: |
| 100 conns, 128 B | raknet-zig | 240,970 | 0.371 / 1.427 | 14.8 | 3/3 |
|  | go-raknet | 73,745 | 0.369 / 4.070 | 97.1 | 3/3 |
| 1,000 conns, 128 B | raknet-zig | 210,186 | 4.467 / 10.961 | 25.5 | 3/3 |
|  | go-raknet | 89,197 | 0.526 / 272.194 | 137.2 | 3/3 |
| 100 conns, 8 KiB | raknet-zig | 5,252 | 300 / 2,399 | 45.1 | 3/3 |
|  | go-raknet | - | - | - | 0/3 |

**Impaired network**, one outstanding request per connection. These runs are from 0.2.6 on
a Ryzen 5 5500 under WSL2 and have not been repeated, so don't compare them with the tables above:

| Workload | Server | Echoes/s | RTT p50 / p99 (ms) | Completed runs |
| --- | --- | ---: | --- | ---: |
| 100 conns, 128 B, 20 ms RTT, 1% loss | raknet-zig | 4,317 | 20.2 / 158.2 | 3/3 |
|  | go-raknet | 3,822 | 20.2 / 296.0 | 2/3 |
| 100 conns, 8 KiB, 20 ms RTT, 1% loss | raknet-zig | 1,250 | 79.6 / 279.7 | 3/3 |
|  | go-raknet | 1,338 | 20.4 / 621.4 | 0/3 |
| 100 conns, 8 KiB, 50 ms RTT | raknet-zig | 1,570 | 50.5 / 149.3 | 3/3 |
|  | go-raknet | 1,820 | 50.3 / 57.9 | 3/3 |

Both servers delivered the full paced load. Incomplete go-raknet runs had
failed connections or undrained requests. go-raknet's server has no congestion
window, which helps it on large replies to its own client. Saturated runs show
overload behavior, not healthy latency.

See the samples of [0.4.0](tests/interop/results-0.4.0.json) and [0.2.6](tests/interop/results.json), [how to reproduce them](tests/interop/README.md)
and [the performance audit](tests/interop/AUDIT.md).

## Development

```sh
zig build test
zig build
```

## License

See [LICENSE](LICENSE).
