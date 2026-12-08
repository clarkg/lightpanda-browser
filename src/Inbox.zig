// Copyright (C) 2023-2026  Lightpanda (Selecy SAS)
//
// Francis Bouvier <francis@lightpanda.io>
// Pierre Tachoire <pierre@lightpanda.io>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as
// published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

// Thread-safe FIFO of Messages. Producer pushes from one thread,
// consumer pops from another. No wake mechanism is bundled — callers
// arrange that themselves (e.g. curl_multi_wakeup on the consumer's
// curl multi handle).
//
// Backed by a DoublyLinkedList so that pop is O(1) and the
// allowlist-during-sync-wait drain can cherry-pick messages out of
// the middle in O(1) given a node pointer.

const std = @import("std");
const lp = @import("lightpanda");

const CDP = @import("server/cdp/CDP.zig");
const BiDi = @import("server/bidi/BiDi.zig");
const Link = @import("server/Link.zig");
const http_command = @import("server/bidi/http_command.zig");

const Allocator = std.mem.Allocator;
const DoublyLinkedList = std.DoublyLinkedList;

const Inbox = @This();

// The websocket a message came from. The loop numbers each one and never
// reuses a number in a server's life.
pub const ClientId = u64;

// For the messages no websocket sends: .quit and .bidi_http.
pub const no_client: ClientId = 0;

allocator: Allocator,
mutex: std.Io.Mutex = .init,
queue: DoublyLinkedList = .{},

// Payload bytes sitting in the queue, per client. Used to disconnect a client
// that has fallen too far behind (largely to protect against a misbehaving
// client) without dropping the others. An entry goes with its client's last
// queued message, so a client that has left keeps counting what it queued
// until the worker pops it, against an id nobody reuses.
client_bytes: std.AutoHashMapUnmanaged(ClientId, usize) = .empty,

pub fn init(allocator: Allocator) Inbox {
    return .{ .allocator = allocator };
}

pub fn deinit(self: *Inbox) void {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    while (self.queue.popFirst()) |node| {
        const msg: *Message = @fieldParentPtr("node", node);
        msg.discard();
    }
    self.client_bytes.deinit(self.allocator);
}

pub fn clientBytes(self: *Inbox, client: ClientId) usize {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    return self.client_bytes.get(client) orelse 0;
}

pub fn isEmpty(self: *Inbox) bool {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    return self.queue.first == null;
}

pub fn push(self: *Inbox, arena: *lp.Arena, client: ClientId, payload: Message.Payload) void {
    const msg = arena.create(Message) catch |err| switch (err) {
        error.OutOfMemory => @panic("OOM"),
    };

    msg.* = .{ .client = client, .payload = payload, .arena = arena };
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    const size = payload.size();
    if (size > 0) {
        const bytes = self.client_bytes.getOrPutValue(self.allocator, client, 0) catch |err| switch (err) {
            error.OutOfMemory => @panic("OOM"),
        };
        bytes.value_ptr.* += size;
    }
    self.queue.append(&msg.node);
}

pub fn pop(self: *Inbox) ?*Message {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    const node = self.queue.first orelse return null;
    return self.take(node);
}

// Under the mutex.
fn take(self: *Inbox, node: *DoublyLinkedList.Node) *Message {
    self.queue.remove(node);
    const msg: *Message = @fieldParentPtr("node", node);
    const size = msg.payload.size();
    if (size > 0) {
        const bytes = self.client_bytes.getPtr(msg.client).?;
        bytes.* -= size;
        if (bytes.* == 0) {
            _ = self.client_bytes.remove(msg.client);
        }
    }
    return msg;
}

// Peek for a message matching `predicate` without removing it. Used by
// syncRequest to notice a queued teardown command (which sync_wait can't
// safely dispatch mid-parse) so it can abort the blocking fetch instead
// of stalling for the full per-request timeout.
pub fn contains(self: *Inbox, context: anytype, comptime predicate: fn (@TypeOf(context), *Message) bool) bool {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    var it = self.queue.first;
    while (it) |node| : (it = node.next) {
        const msg: *Message = @fieldParentPtr("node", node);
        if (predicate(context, msg)) return true;
    }
    return false;
}

// Cherry-pick the first message for which `predicate(msg)` returns
// true, removing it from the queue. Walks the queue in FIFO order;
// non-matching messages stay in place. Used to dispatch only the
// safe subset of messages during sync-wait paths (the allowlist),
// while leaving unsafe ones to be drained at the next safe point.
pub fn popIf(self: *Inbox, predicate: *const fn (*Message) bool) ?*Message {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    var it = self.queue.first;
    while (it) |node| : (it = node.next) {
        if (predicate(@fieldParentPtr("node", node))) {
            return self.take(node);
        }
    }
    return null;
}

// Pops the first message `holds` doesn't keep in the queue, in FIFO order. A
// client with a message kept has its later ones kept too, so no client's
// messages are taken out of order.
pub fn popUnheld(self: *Inbox, context: anytype, comptime holds: fn (@TypeOf(context), *Message) bool) ?*Message {
    self.mutex.lockUncancelable(lp.io);
    defer self.mutex.unlock(lp.io);
    var held: [32]ClientId = undefined;
    var held_count: usize = 0;
    var it = self.queue.first;
    while (it) |node| : (it = node.next) {
        const msg: *Message = @fieldParentPtr("node", node);
        if (std.mem.findScalar(ClientId, held[0..held_count], msg.client) != null) {
            continue;
        }
        if (!holds(context, msg)) {
            return self.take(node);
        }
        if (held_count == held.len) {
            return null;
        }
        held[held_count] = msg.client;
        held_count += 1;
    }
    return null;
}

pub const Message = struct {
    arena: *lp.Arena,
    // The websocket it came from, or the one it's about (.link, .disconnect).
    client: ClientId = no_client,
    payload: Payload,
    node: DoublyLinkedList.Node = .{},

    pub const Payload = union(enum) {
        // A CDP text/binary frame, parsed on the Network thread. `raw`
        // is the original JSON bytes (owned). `arena` holds any
        // auxiliary allocations from parseFromSliceLeaky (typically
        // empty for unescaped messages, but slices in `input` may
        // reference it). `input` is the parsed view; its string
        // slices reference `raw` or `arena`. Both must outlive the
        // consumer's use of `input`.
        cdp: Cdp,

        // A BiDi text/binary frame, parsed on the Network thread like
        // CDP's: the sync-wait allowlist reads input.method.
        bidi: Bidi,

        // WS ping frame body (≤125 bytes per spec). Consumer is
        // expected to echo via pong on its thread.
        ping: []u8,

        // A close frame was received from the peer. Consumer is expected to
        // send the close frame and tear the connection down. This may or may
        // not kill the worker (up to the driver, CDP: always yes, WebDriver:
        // depends)
        close: void,

        // The Session is over. Currently WebDriver only. Always kills the worker.
        // This is because for WebDriver, the Worker isn't necessarily tied to
        // a WebSocket connection, so only an explicit DELETE /session/:id (or
        // the HTTP reaper) can kill it. tl;dr an explicit "close" needed for
        // WebDriver since the implicit socket-is-gone (aka .close) is ambiguous
        // for WebDriver.
        quit: void,

        // No allocation; conveys "no more messages will arrive on
        // this inbox" plus an optional reason. The Network thread
        // pushes this on peer EOF, fatal WS framing error, or
        // (now) JSON parse failure.
        disconnect: ?anyerror,

        // A websocket for the consumer to adopt (an HTTP WebDriver session
        // gets its BiDi connection after the fact).
        link: *Link,

        // An HTTP WebDriver command, parsed on the loop. Its connection is
        // parked on the Server.Worker until the consumer responds.
        bidi_http: http_command.Command,

        pub fn size(self: Payload) usize {
            return switch (self) {
                .cdp => |c| c.raw.len,
                .bidi => |b| b.raw.len,
                .ping => |b| b.len,
                // one at a time, it never backs up
                .bidi_http => 0,
                .close, .disconnect, .link, .quit => 0,
            };
        }
    };

    pub const Cdp = struct {
        raw: []const u8,
        input: CDP.InputMessage,
    };

    // Like Cdp, except that a frame that isn't valid JSON is still pushed,
    // with a null `input`: BiDi answers it with an error instead of
    // disconnecting.
    pub const Bidi = struct {
        raw: []const u8,
        input: ?BiDi.InputMessage,
    };

    pub fn deinit(self: *const Message) void {
        self.arena.release();
    }

    // For messages that never reached the consumer (Inbox.deinit).
    fn discard(self: *const Message) void {
        switch (self.payload) {
            .link => |link| link.destroy(),
            else => {},
        }
        self.deinit();
    }
};

const testing = @import("testing.zig");
test "Inbox: push then pop returns FIFO order" {
    const arena_pool = &testing.test_app.arena_pool;

    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "first") });
    }

    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "second") });
    }

    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, no_client, .{ .disconnect = null });
    }

    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expectEqual("first", m.payload.ping);
    }
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expectEqual("second", m.payload.ping);
    }
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expectEqual(@as(?anyerror, null), m.payload.disconnect);
    }
    try testing.expect(inbox.pop() == null);
}

test "Inbox: deinit frees remaining items" {
    const arena_pool = &testing.test_app.arena_pool;

    var inbox: Inbox = .init(testing.allocator);
    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "leftover") });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, no_client, .{ .disconnect = error.PeerClosed });
    }

    inbox.deinit();
    // Memory leaks would be caught by the test runner.
}

fn testAlwaysTrue(_: *Message) bool {
    return true;
}

fn testAlwaysFalse(_: *Message) bool {
    return false;
}

fn testIsPing(msg: *Message) bool {
    return msg.payload == .ping;
}

test "Inbox: popIf on empty queue returns null" {
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();
    try testing.expect(inbox.popIf(testAlwaysTrue) == null);
}

test "Inbox: popIf with no match leaves queue intact" {
    const arena_pool = &testing.test_app.arena_pool;
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "first") });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "second") });
    }

    try testing.expect(inbox.popIf(testAlwaysFalse) == null);

    // Original FIFO order preserved.
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expectEqual("first", m.payload.ping);
    }
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expectEqual("second", m.payload.ping);
    }
    try testing.expect(inbox.pop() == null);
}

test "Inbox: popIf with always-true predicate behaves like pop" {
    const arena_pool = &testing.test_app.arena_pool;
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "a") });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "b") });
    }

    {
        const m = inbox.popIf(testAlwaysTrue).?;
        defer m.deinit();
        try testing.expectEqual("a", m.payload.ping);
    }
    {
        const m = inbox.popIf(testAlwaysTrue).?;
        defer m.deinit();
        try testing.expectEqual("b", m.payload.ping);
    }
    try testing.expect(inbox.popIf(testAlwaysTrue) == null);
}

test "Inbox: popIf cherry-picks middle, preserves order of remainder" {
    const arena_pool = &testing.test_app.arena_pool;
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .disconnect = null });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "middle") });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .disconnect = error.PeerClosed });
    }

    // testIsPing skips the disconnect at the head and picks the middle.
    {
        const m = inbox.popIf(testIsPing).?;
        defer m.deinit();
        try testing.expectEqual("middle", m.payload.ping);
    }

    // Remaining two disconnects pop in original order.
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expect(m.payload.disconnect == null);
    }
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expect(m.payload.disconnect.? == error.PeerClosed);
    }
    try testing.expect(inbox.pop() == null);
}

test "Inbox: popIf picks first match in FIFO order" {
    const arena_pool = &testing.test_app.arena_pool;
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "first") });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .disconnect = null });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "popif test");
        inbox.push(arena, no_client, .{ .ping = try arena.dupe(u8, "second") });
    }

    const m = inbox.popIf(testIsPing).?;
    defer m.deinit();
    try testing.expectEqual("first", m.payload.ping);
}

test "Inbox: queued bytes are counted per client" {
    const arena_pool = &testing.test_app.arena_pool;

    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    try testing.expectEqual(0, inbox.clientBytes(1));

    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, 1, .{ .ping = try arena.dupe(u8, "12345") });
    }
    try testing.expectEqual(5, inbox.clientBytes(1));

    {
        // control payloads are free; only what the peer sends counts
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, 1, .{ .disconnect = null });
    }
    try testing.expectEqual(5, inbox.clientBytes(1));

    {
        // another client's bytes are its own
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, 2, .{ .bidi = .{ .raw = try arena.dupe(u8, "abc"), .input = null } });
    }
    try testing.expectEqual(5, inbox.clientBytes(1));
    try testing.expectEqual(3, inbox.clientBytes(2));

    // popIf cherry-picks out of the middle, and has to pay the same toll
    {
        const m = inbox.popIf(struct {
            fn f(msg: *Message) bool {
                return msg.payload == .bidi;
            }
        }.f).?;
        defer m.deinit();
        try testing.expectEqual(2, m.client);
    }
    try testing.expectEqual(5, inbox.clientBytes(1));
    try testing.expectEqual(0, inbox.clientBytes(2));

    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expectEqual(1, m.client);
    }
    try testing.expectEqual(0, inbox.clientBytes(1));
}

// A client whose websocket has left can still have messages queued (a sync
// wait pops its .disconnect ahead of them). They count against its own id
// until popped, never against the client that comes next.
test "Inbox: a departed client's queued bytes stay its own" {
    const arena_pool = &testing.test_app.arena_pool;

    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, 1, .{ .ping = try arena.dupe(u8, "left behind") });
    }
    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, 1, .{ .disconnect = null });
    }
    {
        const m = inbox.popIf(struct {
            fn f(msg: *Message) bool {
                return msg.payload == .disconnect;
            }
        }.f).?;
        m.deinit();
    }
    {
        const arena = try arena_pool.acquire(.tiny, "inbox test");
        inbox.push(arena, 2, .{ .ping = try arena.dupe(u8, "next") });
    }
    try testing.expectEqual(11, inbox.clientBytes(1));
    try testing.expectEqual(4, inbox.clientBytes(2));

    while (inbox.pop()) |m| {
        m.deinit();
    }
    try testing.expectEqual(0, inbox.clientBytes(1));
    try testing.expectEqual(0, inbox.clientBytes(2));
}

test "Inbox: popUnheld keeps a held client's later messages and takes the others in order" {
    const arena_pool = &testing.test_app.arena_pool;
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    // client 1: a held disconnect, then a ping; client 2: two pings
    const pushes = [_]struct { client: ClientId, ping: ?[]const u8 }{
        .{ .client = 1, .ping = null },
        .{ .client = 2, .ping = "2a" },
        .{ .client = 1, .ping = "1b" },
        .{ .client = 2, .ping = "2b" },
    };
    for (pushes) |p| {
        const arena = try arena_pool.acquire(.tiny, "popUnheld test");
        inbox.push(arena, p.client, if (p.ping) |ping| .{ .ping = try arena.dupe(u8, ping) } else .{ .disconnect = null });
    }

    const Holds = struct {
        fn disconnects(_: void, msg: *Message) bool {
            return msg.payload == .disconnect;
        }
    };
    for ([_][]const u8{ "2a", "2b" }) |expected| {
        const m = inbox.popUnheld({}, Holds.disconnects).?;
        defer m.deinit();
        try testing.expectEqual(expected, m.payload.ping);
    }
    try testing.expect(inbox.popUnheld({}, Holds.disconnects) == null);

    // once nothing is held, client 1's come in their order
    {
        const m = inbox.pop().?;
        defer m.deinit();
        try testing.expect(m.payload == .disconnect);
    }
    const m = inbox.pop().?;
    defer m.deinit();
    try testing.expectEqual("1b", m.payload.ping);
}
