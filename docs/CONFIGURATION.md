# Configuration Reference

`raknet.Config` values are copied into each session. Configure them before connecting or listening.

## Protocol limits

| Field | Default | Behavior |
| --- | ---: | --- |
| `minimum_mtu` | 576 B | Rejects smaller negotiated MTUs. |
| `maximum_mtu` | 1,492 B | Bounds emitted datagrams. |
| `maximum_datagram_size` | 2,048 B | Sets each receive slot. Larger datagrams are dropped. |
| `maximum_frame_payload` | 8 KiB | Oversized decoded frames are rejected. |
| `maximum_acknowledged_datagrams` | 4,096 | Bounds ACK/NACK expansion and work. |
| `receive_window` | 4,096 packets | One bit per slot. Must be a power of two. Accepted forward jumps slide past older holes. |
| `maximum_datagram_gap` | 65,536 packets | Maximum forward distance from the oldest pending datagram. Larger jumps are rejected without ACK or state changes. Must be at least `receive_window` and below the 24-bit half-range. |
| `reliable_window` | 4,096 packets | One bit per slot. Must be a power of two. A message this far ahead of the oldest missing one closes the session. Also bounds how far reliable sends run ahead of the oldest unacknowledged message, up to 2,048. |
| `maximum_order_channels` | 32 | Allocates per-channel state. Larger channel IDs are rejected. |
| `maximum_split_parts` | 8,192 | Rejects larger split counts. |
| `maximum_split_bytes` | 4 MiB | Rejects larger outbound or reassembled messages. |

The default datagram gap allows recovery across sixteen default receive windows without allocating for the gap. Window advancement stays bounded by `receive_window`, and NACK reporting by `maximum_acknowledged_datagrams`.

## Session limits

| Field | Default | Behavior |
| --- | ---: | --- |
| `maximum_retransmissions` | 1,024 packets | Slots are allocated in pages of 32, and the heap and buffer descriptors grow on demand up to this bound. Further sends wait for ACKs. |
| `maximum_recovery_bytes` | 16 MiB | Independently caps retained wire data. Further sends wait for ACKs. Must be at least `maximum_mtu`. |
| `maximum_nack_retransmissions_per_second` | 1,024 datagrams | Caps resends a peer can ask for with NACKs. Beyond it, datagrams wait for their retransmission timeout. |
| `maximum_ordered_packets` | 4,096 packets | Ordered metadata grows lazily up to this limit. Excess packets close the session. |
| `maximum_ordered_bytes` | 16 MiB | Caps buffered out-of-order payload. Excess closes the session. |
| `maximum_concurrent_splits` | 64 | Allocates assembly metadata on the first valid split. A new assembly beyond the bound is left unacknowledged for retry. |
| `maximum_split_bytes_per_connection` | 16 MiB | Caps all incomplete fragment payloads. Excess fragments are left unacknowledged for retry. |
| `maximum_split_parts_per_connection` | 16,384 | Caps fragment metadata across assemblies. Excess assemblies are left unacknowledged for retry. |
| `maximum_queued_outbound_packets` | 256 packets | Queue metadata grows on demand to this bound. Excess application sends return backpressure. |
| `maximum_queued_outbound_bytes` | 16 MiB | Caps queued owned payloads. Excess application sends return backpressure. |
| `reserved_control_queue_packets` | 16 packets | Reserves queue capacity for control traffic, including before metadata is allocated. |
| `reserved_control_queue_bytes` | 64 KiB | Reserves existing queue bytes for control traffic. |

## Listener limits

| Field | Default | Behavior |
| --- | ---: | --- |
| `maximum_pending_handshakes` | 4,096 sources | Sizes rate-limit state. A source is an IPv4 address or an IPv6 /64. Sources sharing a slot share its budget. |
| `maximum_connections` | 4,096 sessions | Sizes session/deadline tables. New clients receive a capacity response. |

`ServerOptions.maximum_session_memory_bytes` caps session memory across the listener. Allocation failure rejects a new session or closes the affected session. To keep a few peers from causing that for others, the listener closes the session holding the most once seven eighths are in use and that session holds more than an equal share.

The default is 512 MiB per listener. Lazy metadata lowers idle connection cost; it does not reserve every session's maximum recovery, split, ordered, and outbound budgets in advance. Active traffic can still exhaust the shared quota. Linux `reuse_port` shards have independent quotas and session tables; their budgets add together.

## Timing

All timing values use monotonic milliseconds.

| Field | Default | Behavior |
| --- | ---: | --- |
| `maximum_ack_delay_ms` | 0 ms | Values above 10 ms are invalid. Zero flushes after the input batch. |
| `split_timeout_ms` | 15,000 ms | Expired incomplete assemblies are released. |
| `idle_timeout_ms` | 10,000 ms | Idle sessions, and reliable datagrams unacknowledged for this long, are closed. |
| `minimum_rto_ms` | 50 ms | Minimum retransmission timeout. |
| `maximum_rto_ms` | 5,000 ms | Maximum retransmission timeout. |
| `shutdown_timeout_ms` | 5,000 ms | A local close that is not acknowledged by then is forced. |

## Batching

| Field | Default | Behavior |
| --- | ---: | --- |
| `maximum_ack_records` | 256 records | Sizes the ACK scratch shared by all sessions of a listener. Extra ranges are split across datagrams. |
| `maximum_packets_per_iteration` | 256 work units | Defers remaining packets and timers to the next turn. |

Receive batching, handshake options, additional RakNet versions, socket buffers, `reuse_port`, and rate limits are configured through `ServerOptions` or `ClientOptions`.

`offline_rate_per_second` and `global_offline_rate_per_second`, with their bursts, apply separately to pings (and `sendRaw`), first connection requests, and second connection requests that returned a valid cookie.

On Linux with `std.Io.Threaded`, queued UDP datagrams are drained with nonblocking `recvmmsg`; the provider handles waiting and cancellation when no datagram is ready. Other providers and Windows keep the portable receive path. Receive batch capacity is bounded to 256 and the default remains 32. A receive batch can span several bounded listener turns without losing its remaining datagrams.
