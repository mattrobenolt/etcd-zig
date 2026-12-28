//! A watch that survives reconnects.
//!
//! A watch is a gRPC server stream that stays open for the life of the
//! process. This module owns one connection for that stream, creates the
//! watch, tracks the last revision, and reconnects with `start_revision`
//! set past what was already delivered. A server-side cancel ends the
//! iteration; every transport failure is retried.

const std = @import("std");
const crypto = std.crypto;
const Io = std.Io;
const mem = std.mem;
const Allocator = mem.Allocator;
const testing = std.testing;

const grpc = @import("grpc");
const pb = @import("protobuf");
const time = @import("stdx").time;

const auth = @import("auth.zig");
const Client = @import("client.zig").Client;
const watch_service = @import("client.zig").watch_service;
const endpoint_mod = @import("endpoint.zig");
const Endpoint = endpoint_mod.Endpoint;
const etcdserverpb = @import("etcdserverpb.zig");
const mvccpb = @import("mvccpb.zig");
const KeyRange = @import("range.zig").KeyRange;

const log = std.log.scoped(.etcd_watch);

const Session = struct {
    client: Client,
    calls: [1]grpc.Call = undefined,
};

const Next = union(enum) {
    response: pb.Parsed(etcdserverpb.WatchResponse),
    closed,
};

pub const Event = union(enum) {
    response: pb.Parsed(etcdserverpb.WatchResponse),
    /// A transport failure or a clean stream end. The caller decides when
    /// to retry; the connection is already torn down.
    reconnecting: anyerror,
    stopped,
};

// ast-grep-ignore: public-struct-field-default -- options bag: a watcher overrides one knob
pub const Options = struct {
    target: KeyRange = .all,
    /// Zero watches live changes. A reconnect resumes from the last revision
    /// already delivered plus one, so this value only applies to the first
    /// connection.
    start_revision: i64 = 0,
    prev_kv: bool = false,
    progress_notify: bool = false,
    /// When set, every connection authenticates with these credentials.
    credentials: ?auth.Credentials = null,
    /// A token to use when credentials are not set. The watcher copies it.
    token: ?[]const u8 = null,
    retry_delay: time.Duration = .fromSecondsComptime(1),
    /// The unary reply space for the authentication calls. Small is enough.
    reply_capacity: usize = 64 * 1024,
    /// TCP keepalive applied to each watch socket on connect. Null disables it.
    tcp_keepalive: ?endpoint_mod.KeepAlive = .default,
    /// HTTP/2 PING keepalive on the watch transport. Detects dead peers,
    /// blackholed paths, and hung HTTP/2 servers without changing server flags.
    keepalive: grpc.KeepAlive = .{
        .idle_time = .fromSecondsComptime(15),
        .timeout = .fromSecondsComptime(5),
    },
    /// After this long without a WatchResponse, send a client-initiated
    /// WatchProgressRequest to confirm the etcd watch loop is still advancing.
    /// Opt-in (`.none` by default): `etcd grpc-proxy` does not support
    /// `progress_request`, and enabling this delivers empty progress responses
    /// (`watch_id = -1`, `created = false`, no events) on quiet watches.
    progress_interval: time.OptionalDuration = .none,
    /// Maximum time to wait for the initial `created` response, and for a
    /// response to WatchProgressRequest when `progress_interval` is set, before
    /// tearing down and reconnecting. Must be non-zero when `progress_interval`
    /// is set; zero disables the `created` timeout when `progress_interval` is
    /// `.none`.
    progress_timeout: time.Duration = .fromSecondsComptime(10),
    /// The largest watch message the stream accepts. Null keeps gRPC's 4 MiB
    /// default. The watch asks etcd to split large responses into fragments
    /// below `--max-request-bytes` (1.5 MiB by default); raise this when the
    /// server sets that flag above 4 MiB, or a large catch-up never arrives.
    message_limit: ?u32 = null,
};

const OwnedTarget = struct {
    buffer: []u8,
    range: KeyRange,

    fn init(gpa: Allocator, target: KeyRange) !OwnedTarget {
        const buffer = try gpa.alloc(u8, target.storageLen());
        errdefer gpa.free(buffer);

        var offset: usize = 0;
        const range: KeyRange = switch (target) {
            .single => |key| .{ .single = copyInto(buffer, &offset, key) },
            .prefix => |prefix| .{ .prefix = copyInto(buffer, &offset, prefix) },
            .range => |explicit| .{ .range = .{
                .start = copyInto(buffer, &offset, explicit.start),
                .end = copyInto(buffer, &offset, explicit.end),
            } },
            .all => .all,
        };
        return .{ .buffer = buffer, .range = range };
    }
};

fn copyInto(buffer: []u8, offset: *usize, bytes: []const u8) []const u8 {
    const start = offset.*;
    @memcpy(buffer[start..][0..bytes.len], bytes);
    offset.* = start + bytes.len;
    return buffer[start..offset.*];
}

pub const Watcher = struct {
    gpa: Allocator,
    io: Io,
    endpoint: []u8,
    target: KeyRange,
    target_buffer: []u8,
    start_revision: i64,
    prev_kv: bool,
    progress_notify: bool,
    credentials: ?auth.OwnedCredentials,
    token: ?[]u8,
    retry_delay: time.Duration,
    reply_capacity: usize,
    tcp_keepalive: ?endpoint_mod.KeepAlive,
    keepalive: grpc.KeepAlive,
    progress_interval: time.OptionalDuration,
    progress_timeout: time.Duration,
    message_limit: ?u32,
    last_revision: i64,
    awaiting_created: bool,
    progress_pending: bool,
    last_response_at: time.OptionalTimestamp,
    progress_deadline: time.OptionalTimestamp,
    session: ?*Session,
    stream: ?grpc.Stream,
    stopped: std.atomic.Value(bool),
    /// Serializes the session pointer between the watch thread and stop().
    session_lock: Io.Mutex,

    pub fn init(
        gpa: Allocator,
        // ziglint-ignore: Z023 -- the allocator stays first to mirror Client.init.
        io: Io,
        endpoint: []const u8,
        options: Options,
    ) !Watcher {
        _ = try Endpoint.parse(endpoint);
        if (options.tcp_keepalive) |ka| try ka.validate();
        if (options.keepalive.idle_time.get()) |idle| {
            if (idle.nanoseconds == 0 or options.keepalive.timeout.nanoseconds == 0) {
                return error.InvalidKeepAlive;
            }
        }
        if (options.progress_interval.get()) |interval| {
            if (interval.nanoseconds == 0) return error.InvalidProgressOptions;
            if (options.progress_timeout.nanoseconds == 0) return error.InvalidProgressOptions;
        }

        const endpoint_copy = try gpa.dupe(u8, endpoint);
        errdefer gpa.free(endpoint_copy);

        const target: OwnedTarget = try .init(gpa, options.target);
        errdefer gpa.free(target.buffer);

        var credentials: ?auth.OwnedCredentials = null;
        if (options.credentials) |value| credentials = try .init(gpa, value);
        errdefer if (credentials) |*value| value.deinit(gpa);

        var token: ?[]u8 = null;
        if (options.token) |value| token = try gpa.dupe(u8, value);
        errdefer if (token) |value| {
            crypto.secureZero(u8, value);
            gpa.free(value);
        };

        return .{
            .gpa = gpa,
            .io = io,
            .endpoint = endpoint_copy,
            .target = target.range,
            .target_buffer = target.buffer,
            .start_revision = options.start_revision,
            .prev_kv = options.prev_kv,
            .progress_notify = options.progress_notify,
            .credentials = credentials,
            .token = token,
            .retry_delay = options.retry_delay,
            .reply_capacity = options.reply_capacity,
            .tcp_keepalive = options.tcp_keepalive,
            .keepalive = options.keepalive,
            .progress_interval = options.progress_interval,
            .progress_timeout = options.progress_timeout,
            .message_limit = options.message_limit,
            .last_revision = 0,
            .awaiting_created = false,
            .progress_pending = false,
            .last_response_at = .none,
            .progress_deadline = .none,
            .session = null,
            .stream = null,
            .stopped = .init(false),
            .session_lock = .init,
        };
    }

    pub fn deinit(self: *Watcher) void {
        self.teardown();
        self.gpa.free(self.endpoint);
        self.gpa.free(self.target_buffer);
        if (self.credentials) |*credentials| credentials.deinit(self.gpa);
        if (self.token) |token| {
            crypto.secureZero(u8, token);
            self.gpa.free(token);
        }
        self.* = undefined;
    }

    /// The next watch response, or null when the server canceled the watch.
    /// A transport failure reconnects after `retry_delay`; only a fatal error
    /// (out of memory, bad credentials) returns an error.
    pub fn next(self: *Watcher) !?pb.Parsed(etcdserverpb.WatchResponse) {
        while (true) {
            switch (try self.nextEvent()) {
                .response => |response| {
                    if (response.value.canceled) {
                        log.info("watch canceled at compact revision {d}: {s}", .{
                            response.value.compact_revision,
                            response.value.cancel_reason,
                        });
                        var canceled = response;
                        canceled.deinit();
                        self.teardown();
                        return null;
                    }
                    return response;
                },
                .reconnecting => |err| {
                    log.warn("watch transport ended: {s}; retrying", .{@errorName(err)});
                    self.sleepRetry();
                },
                .stopped => return error.Stopped,
            }
        }
    }

    /// The next watch event. Unlike `next`, a transport failure returns
    /// `.reconnecting` without sleeping; the caller owns the retry policy.
    /// A server-side cancel is returned as a response with `canceled` set so
    /// the caller can read `compact_revision` and `cancel_reason`.
    pub fn nextEvent(self: *Watcher) !Event {
        if (self.stopped.load(.acquire)) return .stopped;

        if (self.stream == null) {
            self.establish() catch |err| {
                if (self.stopped.load(.acquire)) return .stopped;
                if (isFatal(err)) return err;
                self.teardown();
                return .{ .reconnecting = err };
            };
            if (self.stopped.load(.acquire)) {
                self.teardown();
                return .stopped;
            }
        }

        const outcome = self.read() catch |err| {
            if (self.stopped.load(.acquire)) return .stopped;
            self.teardown();
            return .{ .reconnecting = err };
        };

        return switch (outcome) {
            .response => |response| .{ .response = response },
            .closed => blk: {
                self.teardown();
                if (self.stopped.load(.acquire)) break :blk .stopped;
                break :blk .{ .reconnecting = error.StreamClosed };
            },
        };
    }

    /// Stop the watcher. Sets a flag and shuts the open socket down so a
    /// blocked read returns. The watch thread observes the flag and returns
    /// `.stopped` from `nextEvent`.
    pub fn stop(self: *Watcher, io: Io) void {
        self.stopped.store(true, .release);
        self.session_lock.lockUncancelable(io);
        defer self.session_lock.unlock(io);
        if (self.session) |session| {
            if (session.client.transport.socket) |*socket| {
                socket.shutdown(io, .both) catch |err| {
                    log.debug("watch socket shutdown failed: {s}", .{@errorName(err)});
                };
            }
        }
    }

    /// Send a WatchCancelRequest. The confirmation arrives from `next` as a
    /// response with `canceled` set, and then `next` returns null.
    pub fn cancel(self: *Watcher, watch_id: i64) !void {
        const stream = if (self.stream) |*stream| stream else return error.NotConnected;
        return self.send(stream, .{ .request = .{ .cancel_request = .{
            .watch_id = watch_id,
        } } });
    }

    /// The revision through which every event was delivered, or the starting
    /// revision before the first response. A reconnect resumes one past it.
    pub fn lastRevision(self: *const Watcher) i64 {
        return if (self.last_revision != 0) self.last_revision else self.start_revision;
    }

    /// Send a WatchProgressRequest. The server answers with a response whose
    /// header carries its current revision.
    pub fn requestProgress(self: *Watcher) !void {
        const stream = if (self.stream) |*stream| stream else return error.NotConnected;
        return self.send(stream, .{ .request = .{ .progress_request = .{} } });
    }

    fn read(self: *Watcher) !Next {
        const stream = if (self.stream) |*stream| stream else return error.NotConnected;
        const first = try self.receive(stream) orelse return .closed;
        var parsed = try decodeResponse(self.gpa, first);
        errdefer parsed.deinit();

        // etcd splits a large response into fragments and sets `fragment` on
        // all but the last. One revision can span two fragments, so only the
        // whole response is safe to deliver and to resume after. Copy the
        // events once at the end: growing the slice per fragment is quadratic.
        if (parsed.value.fragment) {
            const arena = parsed.arena.allocator();
            var parts: std.ArrayList([]const mvccpb.Event) = .empty;
            try parts.append(arena, parsed.value.events);
            while (parsed.value.fragment) {
                const bytes = try self.receive(stream) orelse {
                    parsed.deinit();
                    return .closed;
                };
                try parts.append(arena, try decodeFragment(&parsed, bytes));
            }
            parsed.value.events = try mem.concat(arena, mvccpb.Event, parts.items);
        }

        if (parsed.value.created) self.awaiting_created = false;
        self.observe(parsed.value);
        return .{ .response = parsed };
    }

    /// The next message on the stream, or null when the stream ended. The
    /// bytes are valid until the next call.
    fn receive(self: *Watcher, stream: *grpc.Stream) !?[]const u8 {
        while (true) {
            if (try stream.nextMessage()) |message| {
                const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
                self.progress_pending = false;
                self.progress_deadline = .none;
                self.last_response_at = try .init(now);
                return message.bytes;
            }

            if (stream.result()) |result| {
                if (result.code == .ok) return null;
                log.warn("watch stream ended: {s} {s}", .{
                    @tagName(result.code),
                    result.message,
                });
                // A token failure only heals with credentials. Without them,
                // reconnecting would replay the same rejection forever.
                if (auth.needsReauth(result.message) and self.credentials == null) {
                    return error.AuthenticationRequired;
                }
                if (messageTooLarge(result.code, result.message)) return error.MessageTooLarge;
                return null;
            }

            const wait_deadline = try self.checkProgress(stream);
            if (!try stream.advanceUntil(wait_deadline)) return null;
        }
    }

    fn checkProgress(self: *Watcher, stream: *grpc.Stream) !time.OptionalTimestamp {
        const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
        if (self.awaiting_created) {
            const deadline = self.progress_deadline.get() orelse return .none;
            if (now.compare(deadline) != .lt) {
                log.warn("watch create timed out; reconnecting", .{});
                return error.WatchCreateTimeout;
            }
            return self.progress_deadline;
        }
        if (self.progress_pending) {
            const deadline = self.progress_deadline.get() orelse return .none;
            if (now.compare(deadline) != .lt) {
                log.warn("watch progress timed out; reconnecting", .{});
                return error.WatchProgressTimeout;
            }
            return self.progress_deadline;
        }
        const interval = self.progress_interval.get() orelse return .none;
        const last = self.last_response_at.get() orelse {
            self.last_response_at = try .init(now);
            const due: time.OptionalTimestamp = try .init(try now.add(interval));
            return due;
        };
        const due = try last.add(interval);
        if (now.compare(due) != .lt) {
            // `init` guarantees `progress_timeout > 0` whenever `progress_interval` is set.
            const probe_deadline: time.OptionalTimestamp = try .init(
                try now.add(self.progress_timeout),
            );
            try self.sendBounded(
                stream,
                .{ .request = .{ .progress_request = .{} } },
                probe_deadline,
            );
            self.progress_pending = true;
            self.progress_deadline = probe_deadline;
            return self.progress_deadline;
        }
        const next_probe: time.OptionalTimestamp = try .init(due);
        return next_probe;
    }

    fn establish(self: *Watcher) !void {
        const session = try self.gpa.create(Session);
        errdefer self.gpa.destroy(session);

        try session.client.init(self.gpa, self.io, self.endpoint, .{
            .reply_capacity = self.reply_capacity,
            .tcp_keepalive = self.tcp_keepalive,
            .keepalive = self.keepalive,
        });
        errdefer session.client.deinit();

        // Publish the session before authenticating so stop() can shut down
        // the socket if authentication or watch creation blocks.
        self.session_lock.lockUncancelable(self.io);
        self.session = session;
        self.session_lock.unlock(self.io);
        errdefer {
            self.session_lock.lockUncancelable(self.io);
            self.session = null;
            self.session_lock.unlock(self.io);
        }
        if (self.stopped.load(.acquire)) return error.Stopped;

        if (self.credentials) |*credentials| {
            const result = session.client.authenticate(.{
                .username = credentials.username,
                .password = credentials.password,
            }, .{}) catch |err| {
                if (self.stopped.load(.acquire)) return error.Stopped;
                log.warn("watch authentication failed: {s}", .{@errorName(err)});
                return error.AuthenticationFailed;
            };
            if (result == .disabled) log.debug("watch: authentication is disabled", .{});
        } else if (self.token) |token| {
            try session.client.setToken(token);
        }

        session.calls[0] = try session.client.open(watch_service, "Watch", .{
            .message_limit = self.message_limit,
        });
        errdefer session.calls[0].deinit();

        var stream = session.client.stream(&session.calls[0], session.calls[0..]);
        try self.sendCreate(&stream);

        const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
        self.awaiting_created = true;
        self.progress_pending = false;
        self.last_response_at = try .init(now);
        self.progress_deadline = if (self.progress_timeout.nanoseconds > 0)
            try .init(try now.add(self.progress_timeout))
        else
            .none;

        self.session_lock.lockUncancelable(self.io);
        self.stream = stream;
        self.session_lock.unlock(self.io);
        log.info("watch established from revision {d}", .{self.lastRevision()});
    }

    fn sendCreate(self: *Watcher, stream: *grpc.Stream) !void {
        const scratch = try self.gpa.alloc(u8, self.target.bufferLen());
        defer self.gpa.free(scratch);
        const bounds = try self.target.bounds(scratch);

        const start_revision = if (self.last_revision != 0)
            self.last_revision + 1
        else
            self.start_revision;

        return self.send(stream, .{ .request = .{ .create_request = .{
            .key = bounds.key,
            .range_end = bounds.range_end,
            .start_revision = start_revision,
            .prev_kv = self.prev_kv,
            .progress_notify = self.progress_notify,
            .fragment = true,
        } } });
    }

    fn send(self: *Watcher, stream: *grpc.Stream, request: etcdserverpb.WatchRequest) !void {
        return self.sendBounded(stream, request, .none);
    }

    fn sendBounded(
        self: *Watcher,
        stream: *grpc.Stream,
        request: etcdserverpb.WatchRequest,
        deadline: time.OptionalTimestamp,
    ) !void {
        var out: Io.Writer.Allocating = .init(self.gpa);
        defer out.deinit();
        try pb.encode(etcdserverpb.WatchRequest, request, .{}, &out.writer);

        while (!try stream.send(out.written())) {
            if (!try stream.advanceUntil(deadline)) return error.WatchSendBlocked;
            if (deadline.get()) |at| {
                const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
                if (now.compare(at) != .lt) return error.WatchProgressTimeout;
            }
        }
    }

    fn observe(self: *Watcher, response: etcdserverpb.WatchResponse) void {
        // For a historical watch (`start_revision > 0`) or a reconnect
        // (`last_revision > 0`), the create confirmation carries the store's
        // current revision and no events; adopting it would resume past events
        // that were never delivered. For a live watch starting from "now"
        // (`start_revision == 0` and `last_revision == 0`), adopting it avoids
        // missing writes if the stream reconnects before the first event.
        if (response.created) {
            if (self.start_revision == 0 and self.last_revision == 0) {
                if (response.header) |header| {
                    if (header.revision > 0) self.last_revision = header.revision;
                }
            }
            return;
        }
        // A catch-up batch holds at most 1000 revisions but carries the
        // store's current revision in its header. Resume after the last event,
        // or a reconnect skips the rest of the history.
        if (response.events.len > 0) {
            self.last_revision = response.events[response.events.len - 1].kv.mod_revision;
            return;
        }
        const header = response.header orelse return;
        if (header.revision > self.last_revision) self.last_revision = header.revision;
    }

    fn teardown(self: *Watcher) void {
        self.awaiting_created = false;
        self.progress_pending = false;
        self.last_response_at = .none;
        self.progress_deadline = .none;
        self.session_lock.lockUncancelable(self.io);
        defer self.session_lock.unlock(self.io);
        if (self.stream) |*stream| {
            stream.deinit();
            self.stream = null;
        }
        if (self.session) |session| {
            session.client.deinit();
            self.gpa.destroy(session);
            self.session = null;
        }
    }

    fn sleepRetry(self: *Watcher) void {
        const delay: Io.Duration = .fromNanoseconds(self.retry_delay.nanoseconds);
        self.io.sleep(delay, .awake) catch |err|
            log.debug("watch retry sleep failed: {s}", .{@errorName(err)});
    }
};

fn decodeResponse(gpa: Allocator, bytes: []const u8) !pb.Parsed(etcdserverpb.WatchResponse) {
    var reader: Io.Reader = .fixed(bytes);
    return pb.decode(etcdserverpb.WatchResponse, gpa, &reader, .{}) catch |err| {
        // Do not skip a frame: later frames would advance the resume revision
        // past its events. Tear the stream down so `nextEvent` reports
        // `.reconnecting` and the caller replays from the last applied revision.
        log.warn("watch decode failed: {s}; reconnecting", .{@errorName(err)});
        return err;
    };
}

/// Decodes the next fragment into `parsed`'s arena, carries its `fragment`
/// flag over, and returns its events.
fn decodeFragment(
    parsed: *pb.Parsed(etcdserverpb.WatchResponse),
    bytes: []const u8,
) ![]const mvccpb.Event {
    const arena = parsed.arena.allocator();
    var reader: Io.Reader = .fixed(bytes);
    const fragment = pb.decodeLeaky(etcdserverpb.WatchResponse, arena, &reader, .{}) catch |err| {
        log.warn("watch decode failed: {s}; reconnecting", .{@errorName(err)});
        return err;
    };
    if (fragment.watch_id != parsed.value.watch_id or fragment.created or fragment.canceled) {
        log.warn("watch fragment does not continue watch {d}; reconnecting", .{
            parsed.value.watch_id,
        });
        return error.WatchFragmentMismatch;
    }
    parsed.value.fragment = fragment.fragment;
    return fragment.events;
}

/// The status grpc sets when a message exceeds the receive limit. The text is
/// the only marker: etcd's "too many requests" and a peer's ENHANCE_YOUR_CALM
/// reset share the code.
fn messageTooLarge(code: grpc.status.Code, message: []const u8) bool {
    return code == .resource_exhausted and mem.eql(u8, message, "response message too large");
}

fn isFatal(err: anyerror) bool {
    return switch (err) {
        error.OutOfMemory,
        error.AuthenticationFailed,
        error.AuthenticationRequired,
        error.InvalidTcpKeepAlive,
        error.InvalidKeepAlive,
        error.InvalidProgressOptions,
        => true,
        else => false,
    };
}

test "observe ignores create revision on historical watches and adopts it on live start" {
    var historical: Watcher = undefined;
    historical.start_revision = 5;
    historical.last_revision = 7;
    historical.observe(.{ .created = true, .header = .{ .revision = 100 } });
    try testing.expectEqual(@as(i64, 7), historical.last_revision);
    historical.observe(.{ .created = false, .header = .{ .revision = 8 } });
    try testing.expectEqual(@as(i64, 8), historical.last_revision);

    var live: Watcher = undefined;
    live.start_revision = 0;
    live.last_revision = 0;
    live.observe(.{ .created = true, .header = .{ .revision = 42 } });
    try testing.expectEqual(@as(i64, 42), live.last_revision);
}

test "observe resumes after the last event, not the batch header" {
    var watcher: Watcher = undefined;
    watcher.start_revision = 10;
    watcher.last_revision = 0;
    const events = [_]mvccpb.Event{
        .{ .kv = .{ .key = "a", .mod_revision = 10 } },
        .{ .kv = .{ .key = "b", .mod_revision = 12 } },
    };
    watcher.observe(.{ .header = .{ .revision = 900 }, .events = &events });
    try testing.expectEqual(@as(i64, 12), watcher.last_revision);
    // A progress response has no events; its header is the resume point.
    watcher.observe(.{ .header = .{ .revision = 900 } });
    try testing.expectEqual(@as(i64, 900), watcher.last_revision);
}

fn encodeResponse(gpa: Allocator, response: etcdserverpb.WatchResponse) ![]u8 {
    var out: Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    try pb.encode(etcdserverpb.WatchResponse, response, .{}, &out.writer);
    return out.toOwnedSlice();
}

test "decodeFragment returns each fragment's events until the last" {
    const gpa = testing.allocator;
    const first_events = [_]mvccpb.Event{
        .{ .kv = .{ .key = "a", .mod_revision = 5 } },
        .{ .kv = .{ .key = "b", .mod_revision = 6 } },
    };
    const last_events = [_]mvccpb.Event{.{ .kv = .{ .key = "c", .mod_revision = 6 } }};

    const first = try encodeResponse(gpa, .{
        .header = .{ .revision = 6 },
        .watch_id = 3,
        .fragment = true,
        .events = &first_events,
    });
    defer gpa.free(first);
    const last = try encodeResponse(gpa, .{
        .header = .{ .revision = 6 },
        .watch_id = 3,
        .events = &last_events,
    });
    defer gpa.free(last);

    var parsed = try decodeResponse(gpa, first);
    defer parsed.deinit();
    try testing.expect(parsed.value.fragment);
    const rest = try decodeFragment(&parsed, last);

    try testing.expect(!parsed.value.fragment);
    try testing.expectEqual(@as(usize, 2), parsed.value.events.len);
    try testing.expectEqual(@as(usize, 1), rest.len);
    try testing.expectEqualStrings("c", rest[0].kv.key);
}

test "decodeFragment rejects a message from another watch" {
    const gpa = testing.allocator;
    const first = try encodeResponse(gpa, .{ .watch_id = 3, .fragment = true });
    defer gpa.free(first);
    const other = try encodeResponse(gpa, .{ .watch_id = 4 });
    defer gpa.free(other);

    var parsed = try decodeResponse(gpa, first);
    defer parsed.deinit();
    try testing.expectError(error.WatchFragmentMismatch, decodeFragment(&parsed, other));
}

test "messageTooLarge matches only grpc's receive-limit status" {
    try testing.expect(messageTooLarge(.resource_exhausted, "response message too large"));
    try testing.expect(!messageTooLarge(.resource_exhausted, "etcdserver: too many requests"));
    // An RST_STREAM ENHANCE_YOUR_CALM maps to this code with no text.
    try testing.expect(!messageTooLarge(.resource_exhausted, ""));
    try testing.expect(!messageTooLarge(.unavailable, "response message too large"));
}

test "Watcher.init validates keepalive and progress options" {
    try testing.expectError(
        error.InvalidTcpKeepAlive,
        Watcher.init(testing.allocator, testing.io, "127.0.0.1:2379", .{
            .tcp_keepalive = .{ .idle_sec = 0 },
        }),
    );
    try testing.expectError(
        error.InvalidKeepAlive,
        Watcher.init(testing.allocator, testing.io, "127.0.0.1:2379", .{
            .keepalive = .{ .idle_time = try .init(.fromNanoseconds(0)) },
        }),
    );
    try testing.expectError(
        error.InvalidKeepAlive,
        Watcher.init(testing.allocator, testing.io, "127.0.0.1:2379", .{
            .keepalive = .{
                .idle_time = try .init(.fromSecondsComptime(10)),
                .timeout = .fromNanoseconds(0),
            },
        }),
    );
    try testing.expectError(
        error.InvalidProgressOptions,
        Watcher.init(testing.allocator, testing.io, "127.0.0.1:2379", .{
            .progress_interval = try .init(.fromSecondsComptime(10)),
            .progress_timeout = .fromNanoseconds(0),
        }),
    );
}

test "Watcher owns a copy of its target" {
    var prefix = "app/".*;
    var watcher: Watcher = try .init(testing.allocator, testing.io, "127.0.0.1:2379", .{
        .target = .{ .prefix = &prefix },
    });
    defer watcher.deinit();

    @memset(&prefix, 'x');
    try testing.expectEqualStrings("app/", watcher.target.prefix);
}

test "Watcher reconnects on WatchCreate timeout against a silent peer" {
    var address: Io.net.IpAddress = try .parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{ .reuse_address = true });
    defer listener.deinit(testing.io);

    var endpoint_buffer: [32]u8 = undefined;
    const endpoint_text = try mem.print(&endpoint_buffer, "127.0.0.1:{d}", .{
        listener.socket.address.getPort(),
    });

    var watcher: Watcher = try .init(testing.allocator, testing.io, endpoint_text, .{
        .keepalive = .{},
        .progress_interval = .none,
        .progress_timeout = try .fromMilliseconds(100),
    });
    defer watcher.deinit();

    const event = try watcher.nextEvent();
    switch (event) {
        .reconnecting => |err| try testing.expectEqual(error.WatchCreateTimeout, err),
        else => return error.TestUnexpectedResult,
    }
}

test "Watcher reconnects on HTTP/2 keepalive ping timeout against a silent peer" {
    var address: Io.net.IpAddress = try .parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{ .reuse_address = true });
    defer listener.deinit(testing.io);

    var endpoint_buffer: [32]u8 = undefined;
    const endpoint_text = try mem.print(&endpoint_buffer, "127.0.0.1:{d}", .{
        listener.socket.address.getPort(),
    });

    var watcher: Watcher = try .init(testing.allocator, testing.io, endpoint_text, .{
        .keepalive = .{
            .idle_time = try .init(try .fromMilliseconds(60)),
            .timeout = try .fromMilliseconds(60),
        },
        .progress_interval = .none,
        .progress_timeout = .fromSecondsComptime(5),
    });
    defer watcher.deinit();

    const started: time.Timestamp = try .fromStd(Io.Clock.now(.awake, testing.io));
    const event = try watcher.nextEvent();
    const elapsed: time.Timestamp = try .fromStd(Io.Clock.now(.awake, testing.io));
    switch (event) {
        .reconnecting => |err| try testing.expectEqual(error.StreamClosed, err),
        else => return error.TestUnexpectedResult,
    }
    // Keepalive (60ms idle + 60ms timeout) must trigger well before the 5s progress_timeout.
    const took = try started.durationTo(elapsed);
    try testing.expect(took.nanoseconds < time.Duration.fromSecondsComptime(2).nanoseconds);
}
