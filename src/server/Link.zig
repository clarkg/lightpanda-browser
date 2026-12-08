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

const std = @import("std");
const lp = @import("lightpanda");

const App = @import("../App.zig");
const Inbox = @import("../Inbox.zig");
const sys_net = @import("../sys/net.zig");
const ArenaPool = @import("../ArenaPool.zig");
const repeat = @import("../string.zig").repeat;

const WS = @import("WS.zig");
const CDP = @import("cdp/CDP.zig");
const Server = @import("Server.zig");
const BiDi = @import("bidi/BiDi.zig");
const Driver = @import("Driver.zig");
const Watchdog = @import("../Watchdog.zig");
const json_input = @import("json_input.zig");

const posix = std.posix;
const Allocator = std.mem.Allocator;
const ArenaAllocator = std.heap.ArenaAllocator;

// An upgraded connection, one of its Server.Worker's links. Reads/framing
// happen on the server run loop (readAvailable → inbox); the worker thread is
// the sole writer (send*). The two sides touch disjoint state (reader+inbox+
// the loop's fields below vs send_arena+socket write) so no lock is needed
// beyond the inbox's own.
const Link = @This();

// A send that hits WouldBlock waits at most this long for the peer to take
// more bytes. For a shared link it's a budget its sends share (see
// STALL_PAYBACK).
const SEND_TIMEOUT_MS = 5_000;

// A shared link's stall budget: each wait on the peer spends from it, and each
// STALL_PAYBACK ms without one pays 1 ms back, up to send_timeout_ms. At 0 the
// link closes. So a peer holds the worker, and every other client, at most
// send_timeout_ms at once, and a fifth of the time over a longer stretch. A
// peer that keeps up is waited on only for a burst larger than the kernel's
// send buffer, a small share of the time.
const STALL_PAYBACK = 4;

// The loop reads as fast as it can. The worker _can_ be slow to process its
// inbox (e.g. stuck in a syncRequest). Still, we want _some_ limit on how much
// data is queued. This is 32 * the configured max message size. Which should
// be plenty for a well-behaving client.
const INBOX_BACKLOG_MESSAGES = 32;

inbox: *Inbox,
allocator: Allocator,
arena_pool: *ArenaPool,
socket: posix.socket_t,
protocol: Driver.Protocol,
reader: WS.Reader,
send_arena: ArenaAllocator,
// Nested serialization must not reset an outer message's storage.
send_depth: u32,
send_timeout_ms: i32,
// A shared link's: how long its sends may still wait for the peer (see
// STALL_PAYBACK), and up to when the time between waits has paid it back.
stall_budget_ms: u64,
stall_paid_to: u64,
max_inbox_backlog: usize,
// Nothing more is sent: the peer went away, or a shared link's send failed.
closed: bool,
// The worker's: one of several clients of a shared browser (CDP.join). Its
// sends share a budget (stall_budget_ms), so a peer that doesn't keep up holds
// the worker, and every other client, only so long. A send that fails closes
// it rather than failing the caller, whose work is often another client's.
// The loop then sees the socket shut and pushes its .disconnect, and the
// client leaves.
shared: bool,
// A shared link's: the browser's watchdog heartbeat. A wait on the peer is no
// page stall, so the watchdog, which would end the browser for every client,
// doesn't count it.
heartbeat: ?*Watchdog.Heartbeat,

// The loop's, set when it adds the link to its worker (Server.addLink): a
// link the loop hands over has them before the worker pops its .link, and
// they never change after.
client: Inbox.ClientId,
worker: *Server.Worker,

// The loop's: threads worker.links until the worker hands the link back.
server_node: std.DoublyLinkedList.Node,
// The loop's: whether the socket is in the poll set. Makes sure we don't
// double-remove.
monitored: bool,

pub fn init(
    self: *Link,
    app: *App,
    socket: posix.socket_t,
    protocol: Driver.Protocol,
    inbox: *Inbox,
) !void {
    // The Link owns the socket from here on
    errdefer sys_net.close(socket);

    if (lp.IS_TEST == false) {
        const socket_flags = try sys_net.fcntl(socket, posix.F.GETFL, 0);
        const nonblocking = @as(u32, @bitCast(posix.O{ .NONBLOCK = true }));
        lp.assert(socket_flags & nonblocking == nonblocking, "Link.init blocking", .{});
    }

    const config = app.config;
    const allocator = app.allocator;

    self.* = .{
        .inbox = inbox,
        .socket = socket,
        .protocol = protocol,
        .allocator = allocator,
        .arena_pool = &app.arena_pool,
        .reader = try .init(allocator, config.cdpMaxMessageSize()),
        .send_arena = ArenaAllocator.init(allocator),
        .send_depth = 0,
        .send_timeout_ms = SEND_TIMEOUT_MS,
        .stall_budget_ms = SEND_TIMEOUT_MS,
        .stall_paid_to = 0,
        .max_inbox_backlog = @as(usize, config.cdpMaxMessageSize()) * INBOX_BACKLOG_MESSAGES,
        .closed = false,
        .shared = false,
        .heartbeat = null,
        .client = Inbox.no_client,
        .worker = undefined,
        .server_node = .{},
        .monitored = false,
    };
}

pub fn deinit(self: *Link) void {
    self.reader.deinit();
    self.send_arena.deinit();
    sys_net.close(self.socket);
}

pub fn create(app: *App, socket: posix.socket_t, protocol: Driver.Protocol, inbox: *Inbox) !*Link {
    const link = app.allocator.create(Link) catch |err| {
        sys_net.close(socket);
        return err;
    };
    errdefer app.allocator.destroy(link);

    // init immediately takes ownership of the socket
    try link.init(app, socket, protocol, inbox);
    return link;
}

pub fn destroy(self: *Link) void {
    const allocator = self.allocator;
    self.deinit();
    allocator.destroy(self);
}

// Pair every call with sendDone.
pub fn acquireSendArena(self: *Link) Allocator {
    self.send_depth += 1;
    return self.send_arena.allocator();
}

pub fn releaseSendArena(self: *Link) void {
    self.send_depth -= 1;
    if (self.send_depth == 0) {
        _ = self.send_arena.reset(.{ .retain_with_limit = 1024 * 32 });
    }
}

pub fn send(self: *Link, data: []const u8) !void {
    if (self.closed) {
        return;
    }
    self.write(data) catch |err| {
        if (!self.shared) {
            return err;
        }
        lp.log.info(.app, "link send failed", .{ .err = err, .client = self.client });
        self.closed = true;
        // A partial frame may be out: nothing more can go on this socket.
        sys_net.shutdown(self.socket, .both) catch {};
    };
}

fn write(self: *Link, data: []const u8) !void {
    var pos: usize = 0;
    const socket = self.socket;
    while (pos < data.len) {
        const written = sys_net.write(socket, data[pos..]) catch |err| switch (err) {
            // The socket is nonblocking so loop reads never stall. Writes are
            // simpler if they can wait: no per-connection pending-write queue
            // with its own allocations. Waiting is done with poll rather than
            // by flipping the fd to blocking: O_NONBLOCK lives on the open
            // file description, so a flip would reach the loop's reads too.
            // Should virtually never happen.
            error.WouldBlock => {
                // The socket is nonblocking so that the main read loop doesn't
                // block. But we don't want to make writes truly async, because
                // then we'd need to allocate the message and hook that back into
                // the main thread, so...we'll just pull until the we can write
                // or we hit our send timeout
                const wait_ms: i32 = if (self.shared) @intCast(self.stallBudget()) else self.send_timeout_ms;
                var fds = [_]posix.pollfd{.{ .fd = socket, .events = posix.POLL.OUT, .revents = 0 }};
                if (self.heartbeat) |heartbeat| heartbeat.enterWait();
                defer if (self.heartbeat) |heartbeat| heartbeat.exitWait();
                const start = lp.datetime.milliTimestamp(.boot);
                const ready = wait_ms > 0 and (try posix.poll(&fds, wait_ms)) != 0;
                if (self.shared) {
                    const waited = lp.datetime.milliTimestamp(.boot) - start;
                    self.stall_budget_ms -|= waited;
                    // the wait pays nothing back
                    self.stall_paid_to += waited;
                }
                if (!ready) {
                    return error.Timeout;
                }
                continue;
            },
            // a signal landed mid-write; nothing was written
            error.Interrupted => continue,
            error.BrokenPipe, error.ConnectionResetByPeer => {
                lp.log.debug(.app, "link peer closed", .{ .err = err });
                self.closed = true;
                // A peer that only shut its read side (a Unix socket) sends
                // no end: shutting ours lets the loop read one.
                sys_net.shutdown(socket, .both) catch {};
                return;
            },
            else => return err,
        };

        if (written == 0) {
            return error.Closed;
        }
        pos += written;
    }
}

// A shared link's stall budget, once the time since its last wait has paid
// back what it can. Only the time it paid for moves stall_paid_to, so short
// gaps add up.
fn stallBudget(self: *Link) u64 {
    const payback = (lp.datetime.milliTimestamp(.boot) - self.stall_paid_to) / STALL_PAYBACK;
    self.stall_paid_to += payback * STALL_PAYBACK;
    self.stall_budget_ms = @min(@as(u64, @intCast(self.send_timeout_ms)), self.stall_budget_ms + payback);
    return self.stall_budget_ms;
}

pub fn sendPong(self: *Link, data: []const u8) !void {
    if (data.len == 0) {
        return self.send(&WS.EMPTY_PONG);
    }
    var header_buf: [10]u8 = undefined;
    const header = WS.frameHeader(&header_buf, .pong, data.len);

    const allocator = self.acquireSendArena();
    defer self.releaseSendArena();
    const framed = try allocator.alloc(u8, header.len + data.len);
    @memcpy(framed[0..header.len], header);
    @memcpy(framed[header.len..], data);
    return self.send(framed);
}

// Websocket frames have a variable-length header (2-10 bytes server->client).
// We serialize into a buffer whose first 10 bytes are reserved, then
// backfill the header right-aligned and send the slice.
pub const SendOpts = struct {
    stringify: std.json.Stringify.Options = .{},
    size_hint: usize = 0,
};
pub fn sendJSON(self: *Link, message: anytype, opts: SendOpts) !void {
    const allocator = self.acquireSendArena();
    defer self.releaseSendArena();

    // 512 covers the envelope (id, sessionId, field names) around the payload.
    var aw = try std.Io.Writer.Allocating.initCapacity(allocator, 512 + opts.size_hint);
    try aw.writer.writeAll(&@as([10]u8, @splat(0)));
    try std.json.Stringify.value(message, opts.stringify, &aw.writer);
    const framed = WS.fillHeader(aw.toArrayList());
    return self.send(framed);
}

pub fn sendJSONRaw(self: *Link, buf: std.ArrayList(u8)) !void {
    // Dangerous API! Assumes the caller reserved the first 10 bytes in buf.
    const framed = WS.fillHeader(buf);
    return self.send(framed);
}

pub const Read = struct {
    // false once a close frame was consumed: stop reading, the worker
    // replies and disconnects itself
    keep: bool,
    // at least one frame landed in the inbox
    pushed: bool,
};

// Server loop. The socket is readable
pub fn readAvailable(self: *Link, budget: usize) !Read {
    if (self.inbox.clientBytes(self.client) >= self.max_inbox_backlog) {
        lp.metrics.serve_inbox_backlog.incr();
        return error.InboxBacklog;
    }

    var pushed = false;
    var remaining = budget;
    while (remaining > 0) {
        const dst = self.reader.readBuf();
        if (dst.len == 0) {
            // a partial message already fills the buffer
            return error.TooLarge;
        }
        const want = dst[0..@min(dst.len, remaining)];
        const n = posix.read(self.socket, want) catch |err| switch (err) {
            error.WouldBlock => break,
            else => return err,
        };
        if (n == 0) {
            return error.Closed;
        }
        self.reader.len += n;
        if ((try self.processMessages(&pushed)) == false) {
            return .{ .keep = false, .pushed = pushed };
        }
        remaining -= n;
        if (n < want.len) {
            // a short read: the socket is (very likely) drained
            break;
        }
    }
    return .{ .keep = true, .pushed = pushed };
}

fn processMessages(self: *Link, pushed: *bool) !bool {
    var reader = &self.reader;
    while (true) {
        const msg = (try reader.next()) orelse break;

        const keep = switch (msg.type) {
            .pong => true,
            .ping, .text, .binary => try self.handleMessage(msg, pushed),
            .close => blk: {
                _ = try self.handleMessage(msg, pushed);
                break :blk false;
            },
        };

        if (msg.cleanup_fragment) {
            reader.cleanup();
        }
        if (!keep) {
            return false;
        }
    }
    reader.compact();
    return true;
}

fn handleMessage(self: *Link, msg: WS.Message, pushed: *bool) !bool {
    switch (msg.type) {
        .text, .binary => return switch (self.protocol) {
            .cdp => self.pushCdp(msg.data, pushed),
            .bidi => self.pushBiDi(msg.data, pushed),
        },
        .ping => {
            const arena = try self.arena_pool.acquire(.tiny, "ws ping");
            errdefer arena.release();
            self.inbox.push(arena, self.client, .{ .ping = try arena.dupe(u8, msg.data) });
            pushed.* = true;
            return true;
        },
        .close => {
            const arena = try self.arena_pool.acquire(.tiny, "ws close");
            self.inbox.push(arena, self.client, .close);
            pushed.* = true;
            return true;
        },
        .pong => unreachable, // processMessages skips pong
    }
}

// Parse a CDP JSON frame on the run loop and push it already-parsed: the
// consumer's allowlist works on input.method directly and the worker
// doesn't re-parse. On parse failure push .disconnect(InvalidJSON) so the
// worker tears down, same as a fatal framing error.
fn pushCdp(self: *Link, bytes: []const u8, pushed: *bool) !bool {
    const arena = try self.arena_pool.acquire(bytes.len, "cdp data");
    errdefer arena.release();

    var raw: []const u8 = try arena.dupe(u8, bytes);
    const input = json_input.parseLeaky(CDP.InputMessage, arena.allocator(), &raw, .{
        .ignore_unknown_fields = true,
    }) catch {
        self.inbox.push(arena, self.client, .{ .disconnect = error.InvalidJSON });
        pushed.* = true;
        return false;
    };

    self.inbox.push(arena, self.client, .{ .cdp = .{ .raw = raw, .input = input } });
    pushed.* = true;
    return true;
}

// Parse a BiDi JSON frame on the run loop, like pushCdp. Unlike CDP, a frame
// that isn't valid JSON doesn't disconnect: it's pushed with a null input,
// and the worker answers it with an error, as the spec says.
fn pushBiDi(self: *Link, bytes: []const u8, pushed: *bool) !bool {
    const arena = try self.arena_pool.acquire(bytes.len, "bidi data");
    errdefer arena.release();

    var raw: []const u8 = try arena.dupe(u8, bytes);
    const input = try BiDi.parseInput(arena.allocator(), &raw);
    self.inbox.push(arena, self.client, .{ .bidi = .{ .raw = raw, .input = input } });
    pushed.* = true;
    return true;
}

// Server loop, closing only the  read side. The worker can still send a message
// (e.g. a close frame).
pub fn shutdown(self: *Link) void {
    sys_net.shutdown(self.socket, .recv) catch {};
}

const testing = @import("../testing.zig");

test "link: send gives up when the peer stops reading" {
    var pair: [2]posix.socket_t = undefined;
    if (std.c.socketpair(posix.AF.LOCAL, posix.SOCK.STREAM, 0, &pair) != 0) {
        return error.SocketPairFailed;
    }
    // pair[1] is the link's, closed by its deinit
    defer sys_net.close(pair[0]);

    const small = std.mem.toBytes(@as(c_int, 4096));
    try posix.setsockopt(pair[0], posix.SOL.SOCKET, posix.SO.RCVBUF, &small);
    try posix.setsockopt(pair[1], posix.SOL.SOCKET, posix.SO.SNDBUF, &small);

    const nonblocking = @as(u32, @bitCast(posix.O{ .NONBLOCK = true }));
    const flags = try sys_net.fcntl(pair[1], posix.F.GETFL, 0);
    _ = try sys_net.fcntl(pair[1], posix.F.SETFL, flags | nonblocking);

    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    var link: Link = undefined;
    try link.init(testing.test_app, pair[1], .cdp, &inbox);
    defer link.deinit();

    // shorten the wait so the test doesn't sit out the real one
    link.send_timeout_ms = 50;

    const payload = try testing.allocator.alloc(u8, 1024 * 1024);
    defer testing.allocator.free(payload);
    @memset(payload, 'a');

    // Nobody drains pair[0]. send() waits for writability to finish the
    // write; unbounded, that parks the worker forever and, because shutdown
    // only half-closes the read side, hangs the whole process on SIGINT.
    try testing.expectError(error.Timeout, link.send(payload));

    // and the run loop's reads share the fd: it must still be non-blocking.
    // Bit test, not equality: macOS adds an internal bit to F_GETFL after a write.
    const after = try sys_net.fcntl(pair[1], posix.F.GETFL, 0);
    try testing.expect(after & nonblocking != 0);
}

test "link: nested serialization preserves complete frames and recovers from errors" {
    const Nested = struct {
        link: *Link,
        fail: bool,

        pub fn jsonStringify(self: @This(), w: anytype) error{WriteFailed}!void {
            try w.beginObject();
            try w.objectField("head");
            try w.write("outer head");
            self.link.sendJSON(.{ .nested = repeat("x", 64) }, .{}) catch return error.WriteFailed;
            self.link.sendPong("ping") catch return error.WriteFailed;
            self.link.sendJSON(.{ .nested = repeat("y", 64) }, .{}) catch return error.WriteFailed;
            if (self.fail) return error.WriteFailed;
            try w.objectField("tail");
            try w.write(repeat("outer tail", 128));
            try w.endObject();
        }
    };

    var ctx = try @import("cdp/testing.zig").context();
    defer ctx.deinit();
    const link = ctx.client().link;

    try link.sendJSON(Nested{ .link = link, .fail = false }, .{});
    try ctx.expectSent(.{ .nested = repeat("x", 64) }, .{ .index = 0 });
    try ctx.expectSent(.{ .nested = repeat("y", 64) }, .{ .index = 1 });
    try ctx.expectSent(.{ .head = "outer head", .tail = repeat("outer tail", 128) }, .{ .index = 2 });
    try testing.expectEqual(0, link.send_depth);

    try testing.expectError(error.WriteFailed, link.sendJSON(Nested{ .link = link, .fail = true }, .{}));
    try testing.expectEqual(0, link.send_depth);
    try link.sendJSON(.{ .recovered = true }, .{});
    try testing.expectJson(.{ .nested = repeat("x", 64) }, (try ctx.getSentMessage(3)).?);
    try testing.expectJson(.{ .nested = repeat("y", 64) }, (try ctx.getSentMessage(4)).?);
    try ctx.expectSent(.{ .recovered = true }, .{ .index = 5 });
    try testing.expectEqual(6, ctx.received.items.len);
}

test "link: stops reading once its frames back up the worker's inbox" {
    var pair: [2]posix.socket_t = undefined;
    if (std.c.socketpair(posix.AF.LOCAL, posix.SOCK.STREAM, 0, &pair) != 0) {
        return error.SocketPairFailed;
    }
    // pair[1] is the link's, closed by its deinit
    defer sys_net.close(pair[0]);

    const nonblocking = @as(u32, @bitCast(posix.O{ .NONBLOCK = true }));
    const flags = try sys_net.fcntl(pair[1], posix.F.GETFL, 0);
    _ = try sys_net.fcntl(pair[1], posix.F.SETFL, flags | nonblocking);

    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    var link: Link = undefined;
    try link.init(testing.test_app, pair[1], .cdp, &inbox);
    defer link.deinit();

    // a ceiling below one max-size message would refuse what was configured
    try testing.expect(link.max_inbox_backlog > testing.test_app.config.cdpMaxMessageSize());

    // an empty inbox reads normally (nothing pending, so nothing pushed)
    const read = try link.readAvailable(1024);
    try testing.expectEqual(true, read.keep);
    try testing.expectEqual(false, read.pushed);

    // two frames the worker hasn't taken are as far behind as it may fall
    const command = "{\"id\":1,\"method\":\"Browser.getVersion\"}";
    link.max_inbox_backlog = 2 * command.len;
    for (0..2) |_| {
        try writeTestFrame(pair[0], command);
        try testing.expect((try link.readAvailable(1024)).pushed);
    }

    // a worker that has fallen this far behind isn't going to catch up
    try writeTestFrame(pair[0], command);
    try testing.expectError(error.InboxBacklog, link.readAvailable(1024));

    // and it recovers once the worker drains
    while (inbox.pop()) |msg| {
        msg.deinit();
    }
    try testing.expect((try link.readAvailable(1024)).pushed);
}

// A client's text frame: masked, with a zero mask that leaves the payload as is.
fn writeTestFrame(socket: posix.socket_t, payload: []const u8) !void {
    var frame: [131]u8 = undefined;
    frame[0] = 129; // fin | text
    frame[1] = 128 | @as(u8, @intCast(payload.len));
    @memset(frame[2..6], 0);
    @memcpy(frame[6..][0..payload.len], payload);
    try sys_net.writeAll(socket, frame[0 .. 6 + payload.len]);
}

// A link on one end of a socket pair, numbered as Server.addLink would.
// Returns the peer's end.
fn initTestLink(link: *Link, inbox: *Inbox, client: Inbox.ClientId) !posix.socket_t {
    var pair: [2]posix.socket_t = undefined;
    if (std.c.socketpair(posix.AF.LOCAL, posix.SOCK.STREAM, 0, &pair) != 0) {
        return error.SocketPairFailed;
    }
    errdefer sys_net.close(pair[0]);
    {
        errdefer sys_net.close(pair[1]);
        const nonblocking = @as(u32, @bitCast(posix.O{ .NONBLOCK = true }));
        const flags = try sys_net.fcntl(pair[1], posix.F.GETFL, 0);
        _ = try sys_net.fcntl(pair[1], posix.F.SETFL, flags | nonblocking);
    }
    try link.init(testing.test_app, pair[1], .cdp, inbox);
    link.client = client;
    return pair[0];
}

test "link: one link backing up the inbox leaves the others reading" {
    var inbox: Inbox = .init(testing.allocator);
    defer inbox.deinit();

    var flooding: Link = undefined;
    const flooding_peer = try initTestLink(&flooding, &inbox, 1);
    defer sys_net.close(flooding_peer);
    defer flooding.deinit();

    var quiet: Link = undefined;
    const quiet_peer = try initTestLink(&quiet, &inbox, 2);
    defer sys_net.close(quiet_peer);
    defer quiet.deinit();

    const command = "{\"id\":1,\"method\":\"Browser.getVersion\"}";
    flooding.max_inbox_backlog = 2 * command.len;
    quiet.max_inbox_backlog = 2 * command.len;

    for (0..2) |_| {
        try writeTestFrame(flooding_peer, command);
        try testing.expect((try flooding.readAvailable(1024)).pushed);
    }
    try writeTestFrame(flooding_peer, command);
    try testing.expectError(error.InboxBacklog, flooding.readAvailable(1024));

    // the inbox holds more than the quiet link's cap, none of it the quiet link's
    try writeTestFrame(quiet_peer, command);
    try testing.expect((try quiet.readAvailable(1024)).pushed);
    try testing.expectEqual(2 * command.len, inbox.clientBytes(1));
    try testing.expectEqual(command.len, inbox.clientBytes(2));

    // each message names its link, and draining settles both counts
    var from: [3]Inbox.ClientId = undefined;
    for (&from) |*client| {
        const msg = inbox.pop().?;
        defer msg.deinit();
        client.* = msg.client;
    }
    try testing.expectEqualSlices(Inbox.ClientId, &.{ 1, 1, 2 }, &from);
    try testing.expectEqual(0, inbox.clientBytes(1));
    try testing.expectEqual(0, inbox.clientBytes(2));

    // and the flooding link reads its waiting frame
    try testing.expect((try flooding.readAvailable(1024)).pushed);
}

// A shared link on one end of a socket pair with small buffers, and a thread
// that reads the other end with `read` until the link's socket shuts.
const SlowPeer = struct {
    inbox: Inbox,
    link: Link,
    peer: posix.socket_t,
    reader: std.Thread,

    fn init(self: *SlowPeer, send_timeout_ms: i32, comptime read: fn (posix.socket_t) void) !void {
        var pair: [2]posix.socket_t = undefined;
        if (std.c.socketpair(posix.AF.LOCAL, posix.SOCK.STREAM, 0, &pair) != 0) {
            return error.SocketPairFailed;
        }
        errdefer sys_net.close(pair[0]);
        {
            // pair[1] is the link's once its init runs
            errdefer sys_net.close(pair[1]);
            const small = std.mem.toBytes(@as(c_int, 4096));
            try posix.setsockopt(pair[0], posix.SOL.SOCKET, posix.SO.RCVBUF, &small);
            try posix.setsockopt(pair[1], posix.SOL.SOCKET, posix.SO.SNDBUF, &small);
            const nonblocking = @as(u32, @bitCast(posix.O{ .NONBLOCK = true }));
            const flags = try sys_net.fcntl(pair[1], posix.F.GETFL, 0);
            _ = try sys_net.fcntl(pair[1], posix.F.SETFL, flags | nonblocking);
        }

        self.inbox = .init(testing.allocator);
        errdefer self.inbox.deinit();
        try self.link.init(testing.test_app, pair[1], .cdp, &self.inbox);
        errdefer self.link.deinit();
        self.link.shared = true;
        self.link.send_timeout_ms = send_timeout_ms;
        self.peer = pair[0];
        self.reader = try std.Thread.spawn(.{}, read, .{pair[0]});
    }

    fn deinit(self: *SlowPeer) void {
        // first, so the reader sees the end of the socket however the test ends
        sys_net.shutdown(self.link.socket, .both) catch {};
        self.reader.join();
        self.link.deinit();
        self.inbox.deinit();
        sys_net.close(self.peer);
    }

    // 4 KB every 20 ms, about 200 KB/s.
    fn readSlowly(fd: posix.socket_t) void {
        var buf: [4096]u8 = undefined;
        while (true) {
            const n = posix.read(fd, &buf) catch return;
            if (n == 0) return;
            lp.io.sleep(.fromMilliseconds(20), .awake) catch {};
        }
    }

    // Whole 1 KB blocks only, one a millisecond: a peer that keeps up, but
    // always leaves the last bytes sent in flight, as a remote TCP peer always
    // has some it hasn't acknowledged yet.
    fn readBlocks(fd: posix.socket_t) void {
        var buf: [1024]u8 = undefined;
        while (true) {
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
            _ = posix.poll(&pfd, 1) catch return;
            if (pfd[0].revents & posix.POLL.HUP != 0) return;
            var queued: c_int = 0;
            if (std.c.ioctl(fd, std.c.T.FIONREAD, &queued) != 0) return;
            if (queued >= buf.len) {
                _ = posix.read(fd, &buf) catch return;
            }
            lp.io.sleep(.fromMilliseconds(1), .awake) catch {};
        }
    }
};

// A peer that reads, but too slowly: each partial write resets a per-poll
// wait, so only a deadline across partial writes bounds the send.
test "link: a shared link's send waits one deadline across partial writes, and failing closes the link" {
    var slow: SlowPeer = undefined;
    try slow.init(200, SlowPeer.readSlowly);
    defer slow.deinit();

    // 1 MB takes the peer about 5 s
    const payload = try testing.allocator.alloc(u8, 1024 * 1024);
    defer testing.allocator.free(payload);
    @memset(payload, 'a');

    const start = lp.datetime.milliTimestamp(.boot);
    // The caller doesn't fail: the link does.
    try slow.link.send(payload);
    try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 1000);
    try testing.expect(slow.link.closed);
}

// A peer that reads, but never catches up: each message gets through within
// the deadline, but the time the sends wait adds up. Once it reaches the
// deadline, less what the time between sends paid back, the link closes: the
// peer costs the other clients one deadline in all, however many messages it
// is sent.
test "link: a shared link's sends to a peer that never catches up stop after one deadline in all" {
    var slow: SlowPeer = undefined;
    try slow.init(200, SlowPeer.readSlowly);
    defer slow.deinit();

    // each 24 KB message waits about 100 ms
    const payload = try testing.allocator.alloc(u8, 24 * 1024);
    defer testing.allocator.free(payload);
    @memset(payload, 'a');

    const start = lp.datetime.milliTimestamp(.boot);
    for (0..10) |_| {
        try slow.link.send(payload);
    }
    try testing.expect(slow.link.closed);
    try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 600);
}

// A peer that holds each send up most of a deadline, then takes everything,
// doesn't keep up: what its sends wait is paid back only at a quarter of the
// time between them. Its link closes after about one deadline of waiting in
// all, however often it catches up.
test "link: a shared link's peer that stalls each send, then catches up, is let go" {
    var slow: SlowPeer = undefined;
    try slow.init(200, SlowPeer.readSlowly);
    defer slow.deinit();

    // each 36 KB message waits about 140 ms
    const payload = try testing.allocator.alloc(u8, 36 * 1024);
    defer testing.allocator.free(payload);
    @memset(payload, 'a');

    var waited: u64 = 0;
    for (0..10) |_| {
        const start = lp.datetime.milliTimestamp(.boot);
        try slow.link.send(payload);
        waited += lp.datetime.milliTimestamp(.boot) - start;
        if (slow.link.closed) {
            break;
        }
        // the peer takes what's left
        try lp.io.sleep(.fromMilliseconds(100), .awake);
    }
    try testing.expect(slow.link.closed);
    try testing.expect(waited < 400);
}

// A peer that keeps up with what it's sent keeps its link, though some of it is
// still in flight each time a send starts, and each burst of sends waits a
// little. The waits add up past the deadline, but they are a small share of
// the time.
test "link: a shared link's peer that keeps up keeps its link, with bytes always in flight" {
    var peer: SlowPeer = undefined;
    try peer.init(100, SlowPeer.readBlocks);
    defer peer.deinit();
    // room for a burst
    const room = std.mem.toBytes(@as(c_int, 32 * 1024));
    try posix.setsockopt(peer.link.socket, posix.SOL.SOCKET, posix.SO.SNDBUF, &room);

    // The peer takes whole 1 KB blocks only, so after these 100 bytes the
    // last 100 sent are always in flight.
    try peer.link.send(repeat("a", 100));

    const message = repeat("a", 1024);
    for (0..10) |_| {
        // a burst of 64 KB, which waits about 50 ms
        for (0..64) |_| {
            try peer.link.send(message);
        }
        try lp.io.sleep(.fromMilliseconds(400), .awake);
    }
    try testing.expect(peer.link.closed == false);
}
