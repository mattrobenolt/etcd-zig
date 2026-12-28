//! Integration tests against a live etcd.
//!
//! `zig build test-integration -Detcd-endpoint=127.0.0.1:2379`. The justfile
//! starts a throwaway etcd and passes the endpoint. Every test makes its own
//! connection, so one test cannot leave the next one a poisoned session.

const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectEqualStrings = testing.expectEqualStrings;

const config = @import("config");
const etcd = @import("etcd");

/// `Client.init` wires internal pointers to the client's own address, so the
/// caller must initialize it where it lives. A helper returns it by value at
/// its peril.
fn connect(client: *etcd.Client) !void {
    try client.init(testing.allocator, testing.io, config.endpoint, .{});
}

test "integration: put, range, and delete" {
    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();

    var put = try client.put(.{ .key = "integration/basic", .value = "hello" }, .{});
    defer put.deinit();
    const put_value = try put.tryValue();
    try expect(put_value.header != null);

    var got = try client.range(.{ .key = "integration/basic" }, .{});
    defer got.deinit();
    const got_value = try got.tryValue();
    try expectEqual(@as(usize, 1), got_value.kvs.len);
    try expectEqualStrings("hello", got_value.kvs[0].value);

    var deleted = try client.deleteRange(.{ .key = "integration/basic" }, .{});
    defer deleted.deinit();
    const deleted_value = try deleted.tryValue();
    try expectEqual(@as(i64, 1), deleted_value.deleted);

    var empty = try client.range(.{ .key = "integration/basic" }, .{});
    defer empty.deinit();
    try expectEqual(@as(usize, 0), (try empty.tryValue()).kvs.len);
}

test "integration: lease grant, attach, and revoke" {
    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();

    var grant = try client.leaseGrant(.{ .ttl = 30 }, .{});
    defer grant.deinit();
    const grant_value = try grant.tryValue();
    try expect(grant_value.id != 0);
    try expect(grant_value.ttl > 0);
    const lease_id = grant_value.id;

    var put = try client.put(.{
        .key = "integration/lease",
        .value = "attached",
        .lease = lease_id,
    }, .{});
    defer put.deinit();
    _ = try put.tryValue();

    var ttl = try client.leaseTimeToLive(.{ .id = lease_id, .keys = true }, .{});
    defer ttl.deinit();
    const ttl_value = try ttl.tryValue();
    try expect(ttl_value.ttl > 0);
    try expectEqual(@as(usize, 1), ttl_value.keys.len);
    try expectEqualStrings("integration/lease", ttl_value.keys[0]);

    var revoke = try client.leaseRevoke(.{ .id = lease_id }, .{});
    defer revoke.deinit();
    _ = try revoke.tryValue();

    var gone = try client.range(.{ .key = "integration/lease" }, .{});
    defer gone.deinit();
    try expectEqual(@as(usize, 0), (try gone.tryValue()).kvs.len);
}

test "integration: watch delivers put and delete events" {
    const gpa = testing.allocator;

    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();

    var watcher: etcd.Watcher = try .init(gpa, testing.io, config.endpoint, .{
        .target = .{ .prefix = "integration/watch/" },
    });
    defer watcher.deinit();

    const watch_id = blk: {
        var created = (try watcher.next()) orelse return error.WatchClosed;
        defer created.deinit();
        try expect(created.value.created);
        break :blk created.value.watch_id;
    };

    try watcher.requestProgress();
    {
        var progress = (try watcher.next()) orelse return error.WatchClosed;
        defer progress.deinit();
        try expect(!progress.value.created);
        try expect(progress.value.header != null);
    }

    var put = try client.put(.{ .key = "integration/watch/key", .value = "one" }, .{});
    defer put.deinit();
    _ = try put.tryValue();

    {
        var response = (try watcher.next()) orelse return error.WatchClosed;
        defer response.deinit();
        try expectEqual(@as(usize, 1), response.value.events.len);
        try expectEqual(etcd.mvccpb.Event.Type.put, response.value.events[0].type);
        try expectEqualStrings("integration/watch/key", response.value.events[0].kv.key);
    }

    var deleted = try client.deleteRange(.{ .key = "integration/watch/key" }, .{});
    defer deleted.deinit();
    _ = try deleted.tryValue();

    {
        var response = (try watcher.next()) orelse return error.WatchClosed;
        defer response.deinit();
        try expectEqual(@as(usize, 1), response.value.events.len);
        try expectEqual(etcd.mvccpb.Event.Type.delete, response.value.events[0].type);
    }

    try watcher.cancel(watch_id);
    try expect((try watcher.next()) == null);
}

test "integration: maintenance status and member list" {
    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();

    var status = try client.maintenanceStatus(.{});
    defer status.deinit();
    const status_value = try status.tryValue();
    try expect(status_value.version.len > 0);
    try expect(status_value.leader != 0);

    var members = try client.memberList(.{});
    defer members.deinit();
    const members_value = try members.tryValue();
    try expect(members_value.members.len >= 1);
}

test "integration: authenticate against a disabled server" {
    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();

    const result = try client.authenticate(.{
        .username = "nobody",
        .password = "unused",
    }, .{});
    try expect(result == .disabled);
    try expect(client.token() == null);
}

test "integration: authenticate and call with a token" {
    if (config.auth_endpoint.len == 0) return error.SkipZigTest;

    const gpa = testing.allocator;
    var client: etcd.Client = undefined;
    try client.init(gpa, testing.io, config.auth_endpoint, .{});
    defer client.deinit();

    {
        var rejected = try client.range(.{ .key = "integration/auth" }, .{});
        defer rejected.deinit();
        try expect(!rejected.ok());
        try expect(etcd.auth.needsReauth(rejected.status.message));
    }

    const result = try client.authenticate(.{
        .username = config.auth_user,
        .password = config.auth_password,
    }, .{});
    try expect(result == .authenticated);
    try expect(client.token() != null);

    {
        var put = try client.put(.{ .key = "integration/auth", .value = "ok" }, .{});
        defer put.deinit();
        _ = try put.tryValue();
    }

    {
        var got = try client.range(.{ .key = "integration/auth" }, .{});
        defer got.deinit();
        const value = try got.tryValue();
        try expectEqual(@as(usize, 1), value.kvs.len);
        try expectEqualStrings("ok", value.kvs[0].value);
    }

    try client.setToken("not-a-token");
    {
        var rejected = try client.range(.{ .key = "integration/auth" }, .{});
        defer rejected.deinit();
        try expect(!rejected.ok());
        try expect(etcd.auth.needsReauth(rejected.status.message));
    }
}

test "integration: stop unblocks an idle watch" {
    var watcher: etcd.Watcher = try .init(testing.allocator, testing.io, config.endpoint, .{
        .target = .{ .prefix = "integration/stop/" },
    });
    defer watcher.deinit();

    const first = try watcher.nextEvent();
    switch (first) {
        .response => |response| {
            var parsed = response;
            parsed.deinit();
        },
        else => return error.WatchNotEstablished,
    }

    const Stopper = struct {
        fn run(w: *etcd.Watcher) void {
            var threaded: Io.Threaded = .init_single_threaded;
            defer threaded.deinit();
            const io = threaded.io();
            io.sleep(.fromNanoseconds(100 * std.time.ns_per_ms), .awake) catch |err| {
                std.log.warn("stopper sleep failed: {s}", .{@errorName(err)});
            };
            w.stop(io);
        }
    };
    const stopper: std.Thread = try .spawn(.{}, Stopper.run, .{&watcher});

    // A response may already be queued when stop() fires. Drain it and
    // require the next call to observe the stop.
    var stopped = false;
    var attempts: usize = 0;
    while (attempts < 16) : (attempts += 1) {
        switch (try watcher.nextEvent()) {
            .response => |response| {
                var parsed = response;
                parsed.deinit();
            },
            .reconnecting => |err| return err,
            .stopped => {
                stopped = true;
                break;
            },
        }
    }
    stopper.join();
    try expect(stopped);
}

test "integration: quiet watch receives client-driven progress probes" {
    var watcher: etcd.Watcher = try .init(testing.allocator, testing.io, config.endpoint, .{
        .target = .{ .prefix = "integration/progress-probe/" },
        .progress_interval = try .init(try .fromMilliseconds(150)),
        .progress_timeout = .fromSecondsComptime(2),
    });
    defer watcher.deinit();

    switch (try watcher.nextEvent()) {
        .response => |response| {
            var parsed = response;
            defer parsed.deinit();
            try expect(parsed.value.created);
        },
        else => return error.WatchNotEstablished,
    }

    // No keys are written under this prefix and etcd uses its default 10m
    // progress interval, so these progress responses come from Watcher's
    // client-driven WatchProgressRequest.
    var progress_seen: usize = 0;
    while (progress_seen < 2) : (progress_seen += 1) {
        switch (try watcher.nextEvent()) {
            .response => |response| {
                var parsed = response;
                defer parsed.deinit();
                try expect(!parsed.value.created);
                try expectEqual(@as(usize, 0), parsed.value.events.len);
                try expect(parsed.value.header != null);
                try expect(parsed.value.header.?.revision > 0);
            },
            .reconnecting => |err| return err,
            .stopped => return error.UnexpectedStop,
        }
    }
}

/// Puts `count` keys `<prefix>NNNN` with `value` and returns the revisions of
/// the first and the last put.
fn putKeys(
    client: *etcd.Client,
    prefix: []const u8,
    count: usize,
    value: []const u8,
) !struct { first: i64, last: i64 } {
    var first: i64 = 0;
    var last: i64 = 0;
    var key_buffer: [64]u8 = undefined;
    for (0..count) |index| {
        const key = try std.mem.print(&key_buffer, "{s}{d:0>4}", .{ prefix, index });
        var put = try client.put(.{ .key = key, .value = value }, .{});
        defer put.deinit();
        const revision = (try put.tryValue()).header.?.revision;
        if (first == 0) first = revision;
        last = revision;
    }
    return .{ .first = first, .last = last };
}

/// Deletes every key under a prefix that ends in '/'.
fn deletePrefix(client: *etcd.Client, prefix: []const u8) !void {
    var end_buffer: [64]u8 = undefined;
    const range_end = end_buffer[0..prefix.len];
    @memcpy(range_end, prefix);
    range_end[range_end.len - 1] += 1;
    var deleted = try client.deleteRange(.{ .key = prefix, .range_end = range_end }, .{});
    defer deleted.deinit();
    _ = try deleted.tryValue();
}

/// Reads events from `watcher` until the event at `last_revision` arrives,
/// then checks that `count` events came in revision order. A reconnect fails
/// the test: each reconnect replays from the same revision, so a watch that
/// cannot take a response never makes progress.
fn expectEvents(watcher: *etcd.Watcher, count: usize, last_revision: i64) !void {
    var seen: usize = 0;
    var previous: i64 = 0;
    var responses: usize = 0;
    while (previous < last_revision) : (responses += 1) {
        if (responses == count + 16) return error.TooManyResponses;
        switch (try watcher.nextEvent()) {
            .response => |response| {
                var parsed = response;
                defer parsed.deinit();
                try expect(!parsed.value.fragment);
                for (parsed.value.events) |event| {
                    try expect(event.kv.mod_revision > previous);
                    previous = event.kv.mod_revision;
                }
                seen += parsed.value.events.len;
                if (parsed.value.events.len > 0) {
                    const last_event = parsed.value.events[parsed.value.events.len - 1];
                    try expectEqual(last_event.kv.mod_revision, watcher.lastRevision());
                }
            },
            .reconnecting => |err| return err,
            .stopped => return error.UnexpectedStop,
        }
    }
    try expectEqual(last_revision, previous);
    try expectEqual(count, seen);
}

test "integration: watch replays history larger than the gRPC message limit" {
    const prefix = "integration/large-history/";
    // 300 x 20 KiB is about 6 MiB of events in one catch-up batch: over the
    // 4 MiB receive limit, under etcd's 1000-revision batch cap.
    const count = 300;
    const value: [20 * 1024]u8 = @splat('x');

    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();
    defer deletePrefix(&client, prefix) catch {};

    const revisions = try putKeys(&client, prefix, count, &value);

    var watcher: etcd.Watcher = try .init(testing.allocator, testing.io, config.endpoint, .{
        .target = .{ .prefix = prefix },
        .start_revision = revisions.first,
    });
    defer watcher.deinit();

    try expectEvents(&watcher, count, revisions.last);
}

test "integration: watch resumes after the last delivered event of a catch-up batch" {
    const prefix = "integration/catch-up-batches/";
    // etcd sends catch-up history in batches of at most 1000 revisions, each
    // stamped with the store's current revision. More than one batch makes
    // the header revision run ahead of the delivered events.
    const count = 1200;

    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();
    defer deletePrefix(&client, prefix) catch {};

    const revisions = try putKeys(&client, prefix, count, "v");

    var watcher: etcd.Watcher = try .init(testing.allocator, testing.io, config.endpoint, .{
        .target = .{ .prefix = prefix },
        .start_revision = revisions.first,
    });
    defer watcher.deinit();

    var first_batch: usize = 0;
    while (first_batch == 0) {
        switch (try watcher.nextEvent()) {
            .response => |response| {
                var parsed = response;
                defer parsed.deinit();
                first_batch = parsed.value.events.len;
            },
            .reconnecting => |err| return err,
            .stopped => return error.UnexpectedStop,
        }
    }
    try expect(first_batch < count);

    // A reconnect starts at lastRevision() + 1, so a watch from there must see
    // exactly the rest. The sentinel ends the read even if history was skipped.
    var resumed: etcd.Watcher = try .init(testing.allocator, testing.io, config.endpoint, .{
        .target = .{ .prefix = prefix },
        .start_revision = watcher.lastRevision() + 1,
    });
    defer resumed.deinit();
    const sentinel = try putKeys(&client, prefix ++ "sentinel/", 1, "v");

    try expectEvents(&resumed, count - first_batch + 1, sentinel.last);
}

test "integration: watch reports a message over its limit as MessageTooLarge" {
    const prefix = "integration/over-limit/";
    // Two 128 KiB events make one response, which etcd does not split because
    // it is under 1.5 MiB. The watcher accepts at most 64 KiB.
    const value: [128 * 1024]u8 = @splat('x');

    var client: etcd.Client = undefined;
    try connect(&client);
    defer client.deinit();
    defer deletePrefix(&client, prefix) catch {};

    const revisions = try putKeys(&client, prefix, 2, &value);

    var watcher: etcd.Watcher = try .init(testing.allocator, testing.io, config.endpoint, .{
        .target = .{ .prefix = prefix },
        .start_revision = revisions.first,
        .message_limit = 64 * 1024,
    });
    defer watcher.deinit();

    var responses: usize = 0;
    while (responses < 4) : (responses += 1) {
        switch (try watcher.nextEvent()) {
            .response => |response| {
                var parsed = response;
                defer parsed.deinit();
                try expectEqual(@as(usize, 0), parsed.value.events.len);
            },
            .reconnecting => |err| return expectEqual(error.MessageTooLarge, err),
            .stopped => return error.UnexpectedStop,
        }
    }
    return error.TooManyResponses;
}
