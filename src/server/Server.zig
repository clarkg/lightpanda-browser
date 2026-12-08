// Copyright (C) 2023-2026 Lightpanda (Selecy SAS)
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
const builtin = @import("builtin");

const App = @import("../App.zig");
const Config = @import("../Config.zig");
const sys_net = @import("../sys/net.zig");

const CDP = @import("cdp/CDP.zig");
const BiDi = @import("bidi/BiDi.zig");

const WS = @import("WS.zig");
const http = @import("http.zig");
const Link = @import("Link.zig");
const Driver = @import("Driver.zig");

const Inbox = @import("../Inbox.zig");
const http_command = @import("bidi/http_command.zig");
const repeat = @import("../string.zig").repeat;

const log = lp.log;
const posix = std.posix;
const Connection = http.Connection;
const Allocator = std.mem.Allocator;
const DoublyLinkedList = std.DoublyLinkedList;

// Which protocol-specific routes we serve
const Protocols = struct {
    cdp: bool = false,
    webdriver: bool = false,
};

const Server = @This();

// fds the process needs beyond client connections and the HTTP client's
const FD_HEADROOM = 128;

// How much one readable websocket may pull in per loop iteration; sized so a
// large driver message (Playwright sends ~400KB) takes a couple of turns
// rather than dozens, without starving the other connections.
const WS_READ_BUDGET = 256 * 1024;

app: *App,
io_engine: IOEngine,
listener: posix.socket_t,
unix_path: ?[:0]const u8,

listener_paused: bool,

// # of client connections we can have alive. Not --cdp-max-connections which
// limits drivers (which cost a lot of memory). We need a higher limit to support
// keepalive and hits to /json/version,  /metrics, etc.
max_connections: usize,

advertise_host: ?[]const u8,
remote_allow_origins: []const []const u8,

// the protocols (cdp/bidi) we support
protocols: Protocols,

// Live connections still in the HTTP phase, ordered by deadline
http_connections: DoublyLinkedList,
http_connection_pool: Connection.Pool,

// Live workers, attached or not
workers: DoublyLinkedList,
worker_pool: Worker.Pool,

// The next websocket's number, see Inbox.ClientId.
next_client_id: Inbox.ClientId,

// Links beyond each worker's first. A worker counts as one connection whether
// it has a link or not (an HTTP session can have none), so only these add to
// it.
extra_links: usize,

// Workers a URL resolves, by id: WebDriver HTTP sessions (/session/{id}) and
// shared CDP browsers (/devtools/browser/{id}). Sized to the pool at init, so
// no allocation per request.
sessions: std.AutoHashMapUnmanaged([36]u8, *Worker),

// Where a shared CDP browser's id comes from (POST /devtools/browser). A test
// swaps in an Io whose entropy fails.
entropy: std.Io,

// HTTP sessions and shared CDP browsers with no link, ordered by deadline:
// every deadline is
// now + session_timeout_ms, so appending keeps the order (the same trick
// as http_connections), reaping pops the head and the wait timeout is a
// head read.
idle_sessions: DoublyLinkedList,

// --http-session-timeout, see Worker.deadline. Null disables the reaper.
session_timeout_ms: ?u64,

// Worker communicates with the main loop through this queue, protected by the
// mutex.
worker_mutex: std.Io.Mutex,
worker_queue: std.ArrayList(WorkerRequest),
// the queue is a double-buffer so that we don't have to hold worker_mutex while
// draining it, just need to swap the two.
worker_drain: std.ArrayList(WorkerRequest),

// A shutdown has been signaled AND the loop has started to process it
shutdown_begun: bool,

// Will block on this until all workers are shutdown
worker_wg: lp.WaitGroup,

// Dynamic responses (/metrics, ...) are built here. If they can't be written
// immediately, it will be copied to the Connection's pending
scratch: std.Io.Writer.Allocating,

// Request-scoped allocations (parsed bodies, ...), handed to handlers as
// Request.arena and reset once the request is answered.
request_arena: std.heap.ArenaAllocator,

// ws://host:port/session/ — what POST /session advertises, the id goes on the end
bidi_session_url: []const u8,

// ws://host:port/devtools/browser/ — what POST /devtools/browser answers, the
// id goes on the end
cdp_browser_url: []const u8,

json_version_response: []const u8,

pub const Address = union(enum) {
    ip: sys_net.IpAddress,
    unix: [:0]const u8, // Absolute path, validated by Config
};

pub fn init(app: *App, address: Address) !*Server {
    const config = app.config;
    const allocator = app.allocator;

    const io_engine = try IOEngine.init();
    errdefer io_engine.deinit();

    var scratch = try std.Io.Writer.Allocating.initCapacity(allocator, 8192);
    errdefer scratch.deinit();

    const max_connections = fdBudget(config);

    const listener = switch (address) {
        .ip => |ip| try listenIp(ip, config.maxPendingConnections()),
        .unix => |path| try listenUnix(path, config.maxPendingConnections()),
    };
    const unix_path: ?[:0]const u8 = switch (address) {
        .ip => null,
        .unix => |path| path,
    };
    errdefer closeListener(listener, unix_path);

    const ws_url = switch (address) {
        .ip => try allocator.print("ws://{s}:{d}/", .{ config.advertiseHost(), (try sys_net.boundAddress(listener)).getPort() }),
        .unix => |path| try allocator.print("ws+unix://{s}:/", .{path}),
    };
    defer allocator.free(ws_url);

    const json_version_response = try http.buildJSONVersionResponse(app, ws_url);
    errdefer allocator.free(json_version_response);

    const bidi_session_url = try allocator.print("{s}session/", .{ws_url});
    errdefer allocator.free(bidi_session_url);

    const cdp_browser_url = try allocator.print("{s}devtools/browser/", .{ws_url});
    errdefer allocator.free(cdp_browser_url);

    switch (address) {
        .ip => log.note(.note, "server running", .{
            .address = try sys_net.boundAddress(listener),
            .max_connections = max_connections,
            .max_browser_connections = config.maxConnections(),
        }),
        .unix => |path| log.note(.note, "server running", .{
            .path = path,
            .max_connections = max_connections,
            .max_browser_connections = config.maxConnections(),
        }),
    }

    var http_connection_pool = try Connection.Pool.init(app);
    errdefer http_connection_pool.deinit();

    var protocols: Protocols = .{};
    for (config.protocols()) |p| switch (p) {
        .cdp => protocols.cdp = true,
        .webdriver => protocols.webdriver = true,
    };

    const request_capacity = 3 * config.maxConnections();
    var worker_queue: std.ArrayList(WorkerRequest) = try .initCapacity(allocator, request_capacity);
    errdefer worker_queue.deinit(allocator);

    var worker_drain: std.ArrayList(WorkerRequest) = try .initCapacity(allocator, request_capacity);
    errdefer worker_drain.deinit(allocator);

    var worker_pool = try Worker.Pool.init(allocator, config.maxConnections());
    errdefer worker_pool.deinit(allocator);

    var sessions: std.AutoHashMapUnmanaged([36]u8, *Worker) = .empty;
    if ((comptime lp.IS_TEST) or protocols.webdriver or protocols.cdp) {
        try sessions.ensureTotalCapacity(allocator, config.maxConnections());
    }
    errdefer sessions.deinit(allocator);

    const self = try allocator.create(Server);
    errdefer allocator.destroy(self);

    self.* = .{
        .app = app,
        .io_engine = io_engine,
        .listener = listener,
        .unix_path = unix_path,
        .listener_paused = false,
        .scratch = scratch,
        .request_arena = std.heap.ArenaAllocator.init(allocator),
        .protocols = protocols,
        .http_connections = .{},
        .http_connection_pool = http_connection_pool,
        .json_version_response = json_version_response,
        .bidi_session_url = bidi_session_url,
        .cdp_browser_url = cdp_browser_url,
        .max_connections = max_connections,
        .workers = .{},
        .worker_pool = worker_pool,
        .next_client_id = 1,
        .extra_links = 0,
        .sessions = sessions,
        .entropy = lp.io,
        .idle_sessions = .{},
        .session_timeout_ms = config.httpSessionTimeout(),
        .worker_mutex = .init,
        .worker_queue = worker_queue,
        .worker_drain = worker_drain,
        .shutdown_begun = false,
        .worker_wg = .{},
        .advertise_host = config.explicitAdvertiseHost(),
        .remote_allow_origins = config.remoteAllowOrigins(),
    };
    return self;
}

fn listenIp(address: sys_net.IpAddress, backlog: u31) !posix.socket_t {
    const flags = posix.SOCK.STREAM | posix.SOCK.CLOEXEC | posix.SOCK.NONBLOCK;
    const l = try sys_net.socket(sys_net.family(&address), flags, posix.IPPROTO.TCP);
    errdefer sys_net.close(l);

    try posix.setsockopt(l, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
    if (@hasDecl(posix.TCP, "NODELAY")) {
        try posix.setsockopt(l, posix.IPPROTO.TCP, posix.TCP.NODELAY, &std.mem.toBytes(@as(c_int, 1)));
    }

    const sa = sys_net.sockaddrFromAddress(&address);
    try sys_net.bind(l, sa.ptr(), sa.len);
    try sys_net.listen(l, backlog);
    return l;
}

// An existing file at `path` fails the bind with AddressInUse: it may be
// another server's socket, so it is never removed.
fn listenUnix(path: [:0]const u8, backlog: u31) !posix.socket_t {
    var sa = std.mem.zeroes(posix.sockaddr.un);
    lp.assert(path.len < sa.path.len, "unix socket path too long", .{ .len = path.len });
    sa.family = posix.AF.UNIX;
    @memcpy(sa.path[0..path.len], path);

    const flags = posix.SOCK.STREAM | posix.SOCK.CLOEXEC | posix.SOCK.NONBLOCK;
    const l = try sys_net.socket(posix.AF.UNIX, flags, 0);
    errdefer sys_net.close(l);

    try sys_net.bind(l, @ptrCast(&sa), @intCast(@offsetOf(posix.sockaddr.un, "path") + path.len + 1));
    errdefer std.Io.Dir.cwd().deleteFile(lp.io, path) catch {};

    // Not atomic with the bind, but connecting needs write permission,
    // which a umask rarely grants to anyone but the owner.
    if (std.c.chmod(path.ptr, 0o600) != 0) {
        return error.SocketPermissions;
    }
    try sys_net.listen(l, backlog);
    return l;
}

fn closeListener(listener: posix.socket_t, unix_path: ?[:0]const u8) void {
    sys_net.close(listener);
    if (unix_path) |path| {
        std.Io.Dir.cwd().deleteFile(lp.io, path) catch {};
    }
}

pub fn deinit(self: *Server) void {
    const allocator = self.app.allocator;

    self.worker_wg.wait();
    lp.assert(self.workers.first == null, "Server.deinit workers", .{});
    while (self.http_connections.first) |node| {
        http.disconnect(self, @fieldParentPtr("node", node));
    }

    self.scratch.deinit();
    self.request_arena.deinit();
    self.worker_pool.deinit(allocator);
    self.sessions.deinit(allocator);
    self.worker_queue.deinit(allocator);
    self.worker_drain.deinit(allocator);
    self.http_connection_pool.deinit();
    allocator.free(self.json_version_response);
    allocator.free(self.bidi_session_url);
    allocator.free(self.cdp_browser_url);
    closeListener(self.listener, self.unix_path);
    self.io_engine.deinit();
    allocator.destroy(self);
}

// Any thread (signal handler, mcp).
pub fn shutdown(self: *Server) void {
    self.io_engine.stop();
}

// blocks the caller
pub fn run(self: *Server) void {
    self.io_engine.monitorListener(self.listener) catch |err| {
        log.fatal(.serve, "io listen", .{ .err = err });
        return;
    };

    while (self.runOnce()) {}
}

fn runOnce(self: *Server) bool {
    const timeout: ?u64 = if (self.nextDeadline()) |deadline| deadline -| lp.datetime.milliTimestamp(.boot) else null;

    var events = self.io_engine.wait(timeout);
    const now = lp.datetime.milliTimestamp(.boot);

    var pending_accept = false;
    var pending_signal = false;
    var pending_shutdown = false;
    while (events.next()) |event| {
        switch (event) {
            .accept => pending_accept = true,
            .read_write => |rw| switch (rw.target) {
                .http => |conn| http.processEvent(self, conn, rw, now),
                .link => |link| self.processWebSocketEvent(link, rw),
            },
            .signal => pending_signal = true,
            .shutdown => pending_shutdown = true,
        }
    }

    // Worker requests wait for the whole batch: once a release is answered
    // the worker frees the link, which an event above may name.
    // signal first: a worker that released frees a slot the accept can use.
    if (pending_signal) {
        self.drainWorkerQueue(now);
    }
    if (pending_accept) {
        self.accept(now) catch |err| log.err(.serve, "accept", .{ .err = err });
    }
    // shutdown last: it's terminal, and draining the queue first keeps it from
    // walking a websocket whose worker has already gone.
    if (pending_shutdown) {
        self.beginShutdown();
    }

    // evict http connections that have passed their deadline
    while (self.http_connections.first) |node| {
        const conn: *Connection = @fieldParentPtr("node", node);
        if (conn.deadline > now) {
            // self.http_connections is ordered by deadline, so as soon as we find one
            // that hasn't reach its deadline, none of the ones after can.
            break;
        }
        lp.metrics.serve_http_evictions.incr();
        http.disconnect(self, conn);
    }
    self.reapSessions(now);

    if (self.shutdown_begun and self.worker_pool.live == 0) {
        return false;
    }
    return true;
}

fn accept(self: *Server, now: u64) !void {
    if (self.liveConnections() >= self.max_connections) {
        return self.saturated();
    }

    while (true) {
        var address: posix.sockaddr.storage = undefined;
        var address_len: posix.socklen_t = @sizeOf(posix.sockaddr.storage);
        const socket = sys_net.accept(self.listener, @ptrCast(&address), &address_len, posix.SOCK.NONBLOCK) catch |err| {
            switch (err) {
                error.WouldBlock => break,
                error.ConnectionAborted => {
                    log.debug(.serve, "accept connection aborted", .{});
                    continue;
                },
                error.ProcessFdQuotaExceeded, error.SystemFdQuotaExceeded => {
                    log.warn(.serve, "accept fd limit", .{ .err = err });
                    return self.saturated();
                },
                else => {
                    log.err(.serve, "accept error", .{ .err = err });
                    continue;
                },
            }
        };
        errdefer sys_net.close(socket);
        // A Unix socket has neither TCP options nor a peer IP.
        var peer: sys_net.IpAddress = .{ .ip4 = .unspecified(0) };
        if (self.unix_path == null) {
            configureSocket(socket);
            peer = sys_net.addressFromSockaddr(@ptrCast(&address));
        }
        if (comptime lp.IS_DEBUG) {
            log.debug(.serve, "client connected", .{ .address = peer });
        }

        const conn = try self.http_connection_pool.acquire();
        errdefer self.http_connection_pool.release(conn);
        conn.socket = socket;
        conn.address = peer;

        try self.io_engine.monitorHTTP(conn);
        conn.deadline = now + http.IDLE_TIMEOUT_MS;
        self.http_connections.append(&conn.node);

        if (self.liveConnections() == self.max_connections) {
            return;
        }
    }
}

// A peer that goes away without a FIN (a killed VM, a NAT timeout) leaves an
// upgraded connection holding a worker, a browser and a --cdp-max-connections
// slot; nothing above the socket notices. Keepalive is what ends it, and
// Driver.tick's wait cadence is built on that. Best effort: a socket we can't
// configure is still a usable socket.
fn configureSocket(socket: posix.socket_t) void {
    setSocketOption(socket, posix.SOL.SOCKET, posix.SO.KEEPALIVE, @as(c_int, 1), "SO_KEEPALIVE");

    const idle_opt = switch (builtin.target.os.tag) {
        .macos, .ios => posix.TCP.KEEPALIVE,
        else => posix.TCP.KEEPIDLE,
    };
    setSocketOption(socket, posix.IPPROTO.TCP, idle_opt, Config.CDP_KEEPALIVE_IDLE_S, "TCP_KEEPIDLE");
    setSocketOption(socket, posix.IPPROTO.TCP, posix.TCP.KEEPINTVL, Config.CDP_KEEPALIVE_INTVL_S, "TCP_KEEPINTVL");
    setSocketOption(socket, posix.IPPROTO.TCP, posix.TCP.KEEPCNT, Config.CDP_KEEPALIVE_CNT, "TCP_KEEPCNT");

    if (comptime builtin.target.os.tag == .linux) {
        setSocketOption(socket, posix.IPPROTO.TCP, std.os.linux.TCP.USER_TIMEOUT, Config.CDP_TCP_USER_TIMEOUT_MS, "TCP_USER_TIMEOUT");
    }
}

fn setSocketOption(socket: posix.socket_t, level: i32, option: u32, value: anytype, comptime name: []const u8) void {
    posix.setsockopt(socket, level, option, &std.mem.toBytes(value)) catch |err| {
        log.warn(.serve, "setsockopt", .{ .err = err, .option = name });
    };
}

fn liveConnections(self: *const Server) usize {
    return self.http_connection_pool.live + self.worker_pool.live + self.extra_links;
}

// We want to accept a connection, but have reached the connection limit. See
// If there is any we can disconnect.
fn saturated(self: *Server) !void {
    lp.metrics.serve_connection_limit.incr();
    var node = self.http_connections.first;
    while (node) |n| : (node = n.next) {
        const conn: *Connection = @fieldParentPtr("node", n);
        if (conn.isIdle()) {
            // we found an idle connection, bye.
            http.disconnect(self, conn);
            return;
        }
    }

    // there isn't an available slot, we need to pause the listener (so that
    // new connections sit in the OS backlog)
    if (self.listener_paused) {
        // ...we already did that
        return;
    }
    try self.io_engine.pauseListener(self.listener);
    self.listener_paused = true;
}

fn processWebSocketEvent(self: *Server, link: *Link, rw: IOEvent.ReadWrite) void {
    if (link.monitored == false) {
        // only monitorLink puts a websocket in the poll set; an unmonitored
        // link has no business here.
        return;
    }

    if (rw.readable) {
        const read = link.readAvailable(WS_READ_BUDGET) catch |err| switch (err) {
            error.Closed => return self.dropWebSocket(link, null, true), // peer EOF
            // read error or fatal framing error: the worker doesn't know, so notify
            else => return self.dropWebSocket(link, err, true),
        };
        if (read.pushed) {
            // before the attach there's nobody to wake; the first tick drains
            if (link.worker.driver) |driver| {
                driver.wakeup();
            }
        }
        if (read.keep == false) {
            // Close frame consumed: the framer already pushed .close, the
            // worker will reply and let go of the link itself.
            return self.dropWebSocket(link, null, false);
        }
    } else if (rw.hangup) {
        return self.dropWebSocket(link, null, true);
    }
}

pub fn slotFreed(self: *Server) void {
    if (self.listener_paused and !self.shutdown_begun) {
        // the listener was paused (since we had no free slots)
        // unpause it (we now have a free slot).
        self.io_engine.monitorListener(self.listener) catch |err| {
            // the next recycle retries
            log.err(.serve, "resume listener", .{ .err = err });
            return;
        };
        self.listener_paused = false;
    }
}

// An HTTP connection is being upgraded to a WebSocket connection for use with
// a new Worker. CDP goes this route as do some WebDriver libraries.
pub fn upgradeConnection(self: *Server, conn: *Connection, protocol: Driver.Protocol) void {
    self.detachConnection(conn); // removes from the loop, will get re-added
    _ = self.spawnWorker(protocol, .{ .socket = conn.socket }) catch |err| {
        log.err(.serve, "worker spawn", .{ .err = err });
        sys_net.close(conn.socket);
    };
}

// An HTTP connection is being upgraded to a WebSocket connection for use with
// a *EXISTING* Worker. Some WebDrivers (e.g. Selenium) go this route.
pub fn attachConnection(self: *Server, worker: *Worker, conn: *Connection) void {
    self.detachConnection(conn); // removes from the loop, will get re-added

    const link = Link.create(self.app, conn.socket, worker.protocol, &worker.inbox) catch |err| {
        // the socket is closed and nothing is counted
        log.err(.serve, "link create", .{ .err = err });
        return;
    };

    self.addLink(worker, link);
    // precedes anything read off the socket
    self.push(worker, link.client, .{ .link = link });
    self.clearIdle(worker);
    // a failure here pushes .disconnect: the worker adopts the link and then
    // hands it back
    self.monitorLink(link);
}

fn detachConnection(self: *Server, conn: *Connection) void {
    self.io_engine.remove(conn.socket);
    self.http_connections.remove(&conn.node);
}

// Takes a slot and starts the thread.
pub fn spawnWorker(self: *Server, protocol: Driver.Protocol, origin: Worker.Origin) !*Worker {
    const worker = self.worker_pool.acquire() catch |err| {
        if (comptime lp.IS_DEBUG) {
            // should not be reachable, callers check isFull()
            unreachable;
        }
        // but, let's be safe..
        return err;
    };

    worker.* = .{
        .node = .{},
        .server = self,
        .protocol = protocol,
        .inbox = .init(self.app.allocator),
        .session_id = switch (origin) {
            .socket => null,
            .session => |session| session.id,
        },
    };
    self.workers.append(&worker.node);
    if (origin == .session) {
        // because we sized self.sessions to config.maxConnections()
        self.sessions.putAssumeCapacityNoClobber(origin.session.id, worker);
    }

    lp.metrics.serve_connections.incr(protocol);
    lp.metrics.serve_active_connections.incr(protocol);

    self.worker_wg.start();
    const thread = std.Thread.spawn(.{}, Worker.start, .{ worker, origin }) catch |err| {
        // cleanup what we just did prior to spawning.
        self.worker_wg.finish();
        self.releaseWorkerSlot(worker);
        return err;
    };
    thread.detach();
    return worker;
}

// Find an HTTP session (.bidi) or a shared CDP browser (.cdp) by ID. Each
// route resolves only its own kind.
pub fn findSession(self: *Server, id: *const [36]u8, protocol: Driver.Protocol) ?*Worker {
    const worker = self.sessions.get(id.*) orelse return null;
    return if (worker.protocol == protocol) worker else null;
}

// Ends an HTTP session or a shared CDP browser: DELETE, or the idle reaper.
pub fn quitSession(self: *Server, worker: *Worker) void {
    self.forgetSession(worker);
    self.push(worker, Inbox.no_client, .quit);
    if (worker.driver) |driver| {
        // the message is in the inbox before the flag is observed
        driver.browser.env.requestTerminate();
    } else {
        // What if there's no driver? It means it's still starting up or that
        // we haven't processed it's attach message yet. Either way, we've
        // queued the .quit message. Attach will send a .wakeup() so that it
        // gets picked up promptly.
    }
}

// An HTTP command for a session's worker. We need to park the connection, push
// the request to the worker, and park the connection until we get the response
// to send back as the HTTP response.
pub fn parkRequest(self: *Server, worker: *Worker, conn: *Connection, keepalive: bool, arena: *lp.Arena, command: http_command.Command) void {
    if (comptime lp.IS_DEBUG) {
        lp.assert(worker.http_request == null, "Server.parkRequest busy", .{});
    }

    // stop monitoring the socket
    self.detachConnection(conn);

    worker.http_request = .{ .conn = conn, .keepalive = keepalive };
    // a session with a command in flight isn't idle, whatever its link
    self.clearIdle(worker);
    // the command lives in arena, which the message now owns
    worker.inbox.push(arena, Inbox.no_client, .{ .bidi_http = command });
    if (worker.driver) |driver| {
        driver.wakeup();
    }
}

fn deliverResponse(self: *Server, worker: *Worker, response: Connection.Writing.Pooled, now: u64) void {
    const parked = worker.http_request orelse {
        // the worker answers only what it was sent, once
        if (comptime lp.IS_DEBUG) {
            lp.assert(false, "Server.deliverResponse unparked", .{});
        }
        response.arena.release();
        return;
    };
    worker.http_request = null;
    http.resumeParked(self, parked.conn, parked.keepalive, .{ .pooled = response }, now);
    if (worker.links.first == null) {
        self.markIdle(worker, now);
    }
}

// Into the worker's mailbox.
fn push(self: *Server, worker: *Worker, client: Inbox.ClientId, payload: Inbox.Message.Payload) void {
    const arena = self.app.arena_pool.acquire(.tiny, "worker push") catch |err| switch (err) {
        error.OutOfMemory => @panic("OOM"),
    };
    worker.inbox.push(arena, client, payload);
    if (worker.driver) |driver| {
        driver.wakeup();
    }
}

// The link is the worker's, and counted, until the worker hands it back
// (releaseLink, releaseWorker).
fn addLink(self: *Server, worker: *Worker, link: *Link) void {
    link.client = self.next_client_id;
    self.next_client_id += 1;
    link.worker = worker;
    if (worker.links.first != null) {
        self.extra_links += 1;
    }
    worker.links.append(&link.server_node);
}

fn removeLink(self: *Server, worker: *Worker, link: *Link) void {
    self.unmonitorLink(link);
    worker.links.remove(&link.server_node);
    if (worker.links.first != null) {
        self.extra_links -= 1;
        self.slotFreed();
    }
}

fn monitorLink(self: *Server, link: *Link) void {
    self.io_engine.monitorWebSocket(link) catch |err| {
        log.err(.serve, "ws monitor", .{ .err = err });
        // never monitored, so this only tells the worker
        return self.dropWebSocket(link, err, true);
    };
    link.monitored = true;
}

fn drainWorkerQueue(self: *Server, now: u64) void {
    self.worker_mutex.lockUncancelable(lp.io);
    std.mem.swap(std.ArrayList(WorkerRequest), &self.worker_queue, &self.worker_drain);
    self.worker_mutex.unlock(lp.io);

    for (self.worker_drain.items) |request| {
        switch (request.op) {
            .attach => |attach| self.attachWorker(request.worker, attach.driver, attach.link, now),
            .release_link => |release| self.releaseLink(request.worker, release.link, release.notify, now),
            .release => |notify| self.releaseWorker(request.worker, notify, now),
            .respond => |response| self.deliverResponse(request.worker, response, now),
        }
    }
    self.worker_drain.clearRetainingCapacity();
}

// The Worker is spawned, the Driver is setup. It has signaled us that it's
// ready to receive messages and given us the driver to associate to the
// connection.
fn attachWorker(self: *Server, worker: *Worker, driver: Driver, link: ?*Link, now: u64) void {
    if (comptime lp.IS_DEBUG) {
        // a worker attaches exactly once
        lp.assert(worker.driver == null, "Server.attachWorker attached", .{});
    }
    worker.driver = driver;

    if (worker.inbox.isEmpty() == false) {
        // we might have pushed message before we had the driver, so we weren't
        // able to wakeup the worker.
        driver.wakeup();
    }

    // The worker's own link (cdp, bidi-only); an HTTP session's may already
    // be here, delivered while the worker was starting up.
    if (link) |l| {
        self.addLink(worker, l);
        self.monitorLink(l);
    }

    if (self.shutdown_begun) {
        driver.shutdown();
        worker.shutdownLinks();
    }

    if (worker.links.first == null) {
        // This is an HTTP session, we need to watch it and reap it if it
        // stays idle too long.
        self.markIdle(worker, now);
    }
}

// A HTTP session or shared CDP browser without a link: the reaper's clock
// starts.
fn markIdle(self: *Server, worker: *Worker, now: u64) void {
    if (worker.session_id == null) {
        // ending already (or never a HTTP session)
        return;
    }

    if (worker.deadline != null) {
        // already running: a shared browser's starts at its last drop
        // (lastClientLeft), before the worker hands the link back
        return;
    }

    if (worker.http_request != null) {
        // waiting for a response, not idle, once we [start] to deliver the
        // response, then the clock will start ticking again.
        return;
    }

    const timeout = self.session_timeout_ms orelse {
        // reaping disabled: the session lives until DELETE /session/{id}
        return;
    };

    worker.deadline = now + timeout;
    self.idle_sessions.append(&worker.idle_node);
}

fn clearIdle(self: *Server, worker: *Worker) void {
    if (worker.deadline != null) {
        worker.deadline = null;
        self.idle_sessions.remove(&worker.idle_node);
    }
}

// The session id stops resolving; the worker may still be running.
fn forgetSession(self: *Server, worker: *Worker) void {
    self.clearIdle(worker);
    if (worker.session_id) |id| {
        worker.session_id = null;
        _ = self.sessions.remove(id);
    }
}

fn releaseLink(self: *Server, worker: *Worker, link: *Link, notify: *std.Io.Event, now: u64) void {
    self.removeLink(worker, link);
    if (worker.links.first == null) {
        self.markIdle(worker, now);
    }
    // The worker is free to destroy the link from here.
    notify.set(lp.io);
}

fn releaseWorker(self: *Server, worker: *Worker, notify: *std.Io.Event, now: u64) void {
    while (worker.links.first) |node| {
        self.removeLink(worker, @fieldParentPtr("server_node", node));
    }
    if (worker.http_request) |parked| {
        // the worker stopped without answering (DELETE, shutdown, a failed init)
        worker.http_request = null;
        http.resumeParked(self, parked.conn, false, .{ .static = http.session_ended_response }, now);
    }
    self.releaseWorkerSlot(worker);
    // The worker is free to deinit its driver and close the fd from here.
    notify.set(lp.io);
}

fn unmonitorLink(self: *Server, link: *Link) void {
    if (link.monitored) {
        link.monitored = false;
        self.io_engine.remove(link.socket);
    }
}

// Frees the slot once the loop is done with the fd. The fd itself is closed
// by whoever owns the end of its life: the worker after its driver's deinit,
// or the inbox's deinit for a link the worker never adopted.
fn releaseWorkerSlot(self: *Server, worker: *Worker) void {
    // still registered when the worker ended on its own (session.end, a
    // failed init)
    self.forgetSession(worker);
    self.workers.remove(&worker.node);
    worker.driver = null;
    worker.inbox.deinit();
    lp.metrics.serve_active_connections.decr(worker.protocol);
    self.worker_pool.release(worker);
    self.slotFreed();
}

// unlike close above, this stops the polling on the socket and, optionally,
// informs the Worker that it should let go of the link. Ultimately, when it
// does, releaseLink or releaseWorker above will be called.
fn dropWebSocket(self: *Server, link: *Link, err: ?anyerror, notify: bool) void {
    // only turned on in monitorLink, so it'll never be turned on again
    // for this link
    self.unmonitorLink(link);

    const worker = link.worker;
    if (notify) {
        // Some closes the drivers knows about, some it doesn't. But the driver
        // is always the final authority on cleanup, so we always inform it of
        // the close.
        self.push(worker, link.client, .{ .disconnect = err });
        if (worker.driver) |driver| {
            if (driver.connectionScoped()) {
                // nobody is left to hear the result of whatever is running;
                // the message is in the inbox before the flag is observed
                driver.browser.env.requestTerminate();
            }
        }
    }

    if (worker.protocol == .cdp and worker.session_id != null and !worker.hasPolledLink()) {
        self.lastClientLeft(worker);
    }
}

// A shared CDP browser's last client is gone. The clock starts now, not when
// the worker hands the link back: a worker stuck in page JS would never do
// that, and would never be reaped. Its pages keep running until then.
fn lastClientLeft(self: *Server, worker: *Worker) void {
    if (worker.close_on_last_disconnect) {
        // decided here on the loop, so no join can race it: one before this
        // is a client, so this isn't the last leave, and one after gets 404
        return self.quitSession(worker);
    }
    self.markIdle(worker, lp.datetime.milliTimestamp(.boot));
}

fn beginShutdown(self: *Server) void {
    if (self.shutdown_begun) {
        return;
    }
    self.shutdown_begun = true;

    if (!self.listener_paused) {
        self.io_engine.pauseListener(self.listener) catch {};
        self.listener_paused = true;
    }
    while (self.http_connections.first) |node| {
        http.disconnect(self, @fieldParentPtr("node", node));
    }

    var node = self.workers.first;
    while (node) |n| : (node = n.next) {
        const worker: *Worker = @fieldParentPtr("node", n);
        // not attached yet: attachWorker terminates it on arrival
        const driver = worker.driver orelse continue;
        driver.shutdown();
        worker.shutdownLinks();
    }
}

// HTTP sessions nobody has talked to for --session-timeout.
fn reapSessions(self: *Server, now: u64) void {
    while (self.idle_sessions.first) |node| {
        const worker: *Worker = @fieldParentPtr("idle_node", node);
        if (worker.deadline.? > now) {
            // ordered by deadline: none after this one is due either
            return;
        }
        // the id is a bearer secret: enough of it to tell sessions apart
        log.info(.serve, "session timeout", .{ .id = worker.session_id.?[0..8] });
        lp.metrics.serve_session_timeouts.incr();
        self.quitSession(worker);
    }
}

// The earliest of the http connections' idle deadline and the idle
// sessions' reap deadline; null when there's nothing to wait for. Both
// lists are ordered, so this is two head reads.
fn nextDeadline(self: *const Server) ?u64 {
    var next: ?u64 = null;
    if (self.http_connections.first) |node| {
        const conn: *Connection = @fieldParentPtr("node", node);
        next = conn.deadline;
    }
    if (self.idle_sessions.first) |node| {
        const worker: *Worker = @fieldParentPtr("idle_node", node);
        const deadline = worker.deadline.?;
        next = @min(next orelse deadline, deadline);
    }
    return next;
}

fn fdBudget(config: *const Config) usize {
    const reserve: usize = @as(usize, config.httpMaxConcurrent()) + config.wsMaxConcurrent() + FD_HEADROOM;
    const soft: u64 = blk: {
        const limit = posix.getrlimit(.NOFILE) catch |err| {
            log.warn(.serve, "getrlimit", .{ .err = err });
            break :blk 1024;
        };
        break :blk limit.cur;
    };
    // put some limit incase of a unlimited or very large rlimit. A connection
    // only commits INITIAL_BUFFER_SIZE up front
    const ceiling = (64 * 1024 * 1024) / http.INITIAL_BUFFER_SIZE;
    const budget = @min(soft, ceiling) -| reserve;
    return @intCast(@max(budget, 8));
}

const IOEngine = switch (builtin.target.os.tag) {
    .linux => EPoll,
    .macos, .ios, .tvos, .watchos, .freebsd, .netbsd, .dragonfly, .openbsd => KQueue,
    else => unreachable,
};

// Abstraction over an EPoll or KQueue event
pub const IOEvent = union(enum) {
    accept: void,
    signal: void,
    shutdown: void,
    read_write: ReadWrite,

    pub const ReadWrite = struct {
        target: union(enum) {
            link: *Link,
            http: *Connection,
        },
        hangup: bool,
        readable: bool,
        writable: bool,
    };
};

const EPoll = struct {
    fd: posix.socket_t,
    close_fd: posix.socket_t, // to signal shutdown
    signal_fd: posix.socket_t, // to signal external
    event_list: [128]EpollEvent,

    const linux = std.os.linux;
    const EpollEvent = linux.epoll_event;

    fn init() !EPoll {
        const fd = try sys_net.epoll_create1(0);
        errdefer sys_net.close(fd);

        const close_fd = try sys_net.eventfd(0, std.os.linux.EFD.CLOEXEC | std.os.linux.EFD.NONBLOCK);
        errdefer sys_net.close(close_fd);

        const signal_fd = try sys_net.eventfd(0, std.os.linux.EFD.CLOEXEC | std.os.linux.EFD.NONBLOCK);
        errdefer sys_net.close(signal_fd);

        // Both eventfds are edge-triggered and never read: every write is its
        // own edge, and one delivery services everything that arrived.
        {
            var event = linux.epoll_event{
                .data = .{ .ptr = 1 },
                .events = linux.EPOLL.IN | linux.EPOLL.ET,
            };
            try sys_net.epoll_ctl(fd, linux.EPOLL.CTL_ADD, close_fd, &event);
        }

        {
            var event = linux.epoll_event{
                .data = .{ .ptr = 2 },
                .events = linux.EPOLL.IN | linux.EPOLL.ET,
            };
            try sys_net.epoll_ctl(fd, linux.EPOLL.CTL_ADD, signal_fd, &event);
        }

        return .{
            .fd = fd,
            .close_fd = close_fd,
            .signal_fd = signal_fd,
            .event_list = undefined,
        };
    }

    fn deinit(self: *const EPoll) void {
        sys_net.close(self.close_fd);
        sys_net.close(self.signal_fd);
        sys_net.close(self.fd);
    }

    fn stop(self: *const EPoll) void {
        const increment: u64 = 1;
        _ = sys_net.write(self.close_fd, std.mem.asBytes(&increment)) catch |err| {
            log.fatal(.serve, "network close", .{ .err = err, .type = "epoll" });
        };
    }

    fn signal(self: *const EPoll) void {
        const increment: u64 = 1;
        _ = sys_net.write(self.signal_fd, std.mem.asBytes(&increment)) catch |err| {
            log.err(.serve, "network signal", .{ .err = err, .type = "epoll" });
        };
    }

    fn monitorListener(self: *const EPoll, fd: posix.fd_t) !void {
        var event = linux.epoll_event{ .events = linux.EPOLL.IN | linux.EPOLL.EXCLUSIVE, .data = .{ .ptr = 0 } };
        return sys_net.epoll_ctl(self.fd, linux.EPOLL.CTL_ADD, fd, &event);
    }

    fn pauseListener(self: *const EPoll, fd: posix.fd_t) !void {
        return sys_net.epoll_ctl(self.fd, linux.EPOLL.CTL_DEL, fd, null);
    }

    const READ_EVENTS = linux.EPOLL.IN | linux.EPOLL.RDHUP;

    // No RDHUP while writing: it's level-triggered, so a half-closed peer
    // would wake us continuously while the send buffer is full. A gone peer
    // surfaces as a write error instead.
    const WRITE_EVENTS = linux.EPOLL.OUT;

    // Poll data carries the owner: an http Connection as-is, a Link with
    // the low bit set (both are word-aligned, so the bit is free).
    const WS_TAG: usize = 1;

    pub fn monitorHTTP(self: *const EPoll, conn: *Connection) !void {
        var event = linux.epoll_event{
            .data = .{ .ptr = @intFromPtr(conn) },
            .events = READ_EVENTS,
        };
        return sys_net.epoll_ctl(self.fd, linux.EPOLL.CTL_ADD, conn.socket, &event);
    }

    fn monitorWebSocket(self: *const EPoll, link: *Link) !void {
        var event = linux.epoll_event{
            .data = .{ .ptr = @intFromPtr(link) | WS_TAG },
            .events = READ_EVENTS,
        };
        return sys_net.epoll_ctl(self.fd, linux.EPOLL.CTL_ADD, link.socket, &event);
    }

    pub fn waitWritable(self: *const EPoll, conn: *Connection) !void {
        return self.modify(conn, WRITE_EVENTS);
    }

    pub fn waitReadable(self: *const EPoll, conn: *Connection) !void {
        return self.modify(conn, READ_EVENTS);
    }

    fn modify(self: *const EPoll, conn: *Connection, events: u32) !void {
        var event = linux.epoll_event{
            .data = .{ .ptr = @intFromPtr(conn) },
            .events = events,
        };
        return sys_net.epoll_ctl(self.fd, linux.EPOLL.CTL_MOD, conn.socket, &event);
    }

    pub fn remove(self: *const EPoll, socket: posix.socket_t) void {
        sys_net.epoll_ctl(self.fd, linux.EPOLL.CTL_DEL, socket, null) catch {};
    }

    // null blocks until an event arrives
    fn wait(self: *EPoll, timeout_ms: ?u64) Iterator {
        const event_list = &self.event_list;
        const timeout: i32 = if (timeout_ms) |ms| @intCast(@min(ms, std.math.maxInt(i32))) else -1;

        const event_count = sys_net.epoll_wait(self.fd, event_list, timeout);
        return .{
            .index = 0,
            .events = event_list[0..event_count],
        };
    }

    const Iterator = struct {
        index: usize,
        events: []EpollEvent,

        fn next(self: *Iterator) ?IOEvent {
            const index = self.index;
            const events = self.events;
            if (index == events.len) {
                return null;
            }
            self.index = index + 1;

            const event = &events[index];
            switch (event.data.ptr) {
                0 => return .{ .accept = {} },
                1 => return .{ .shutdown = {} },
                2 => return .{ .signal = {} },
                else => |nptr| {
                    const flags = event.events;
                    return .{ .read_write = .{
                        .target = if (nptr & WS_TAG == 0)
                            .{ .http = @ptrFromInt(nptr) }
                        else
                            .{ .link = @ptrFromInt(nptr & ~WS_TAG) },
                        .readable = flags & linux.EPOLL.IN != 0,
                        .writable = flags & linux.EPOLL.OUT != 0,
                        .hangup = flags & (linux.EPOLL.RDHUP | linux.EPOLL.HUP | linux.EPOLL.ERR) != 0,
                    } };
                },
            }
        }
    };
};

const KQueue = struct {
    fd: i32,
    event_list: [128]Kevent,

    const EV = std.c.EV;
    const NOTE = std.c.NOTE;
    const EVFILT = std.c.EVFILT;
    const Kevent = std.c.Kevent;

    // Poll data carries the owner: an http Connection as-is, a Link with
    // the low bit set (both are word-aligned, so the bit is free).
    const WS_TAG: usize = 1;

    // The listener carries 0. The two wake channels are EVFILT_USER events,
    // whose ident only has to be unique amongst user events, so it doubles as
    // the udata sentinel.
    const LISTENER: usize = 0;
    const SHUTDOWN: usize = 1;
    const SIGNAL: usize = 2;

    fn init() !KQueue {
        const fd = try sys_net.kqueue();
        errdefer sys_net.close(fd);

        var self = KQueue{ .fd = fd, .event_list = undefined };

        // Both wake channels are edge-triggered and never drained: every
        // NOTE_TRIGGER is its own edge, EV_CLEAR resets the event as it is
        // delivered, and one delivery services everything that arrived.
        try self.change(&.{
            userEvent(SHUTDOWN, EV.ADD | EV.CLEAR, 0),
            userEvent(SIGNAL, EV.ADD | EV.CLEAR, 0),
        });

        return self;
    }

    fn deinit(self: *const KQueue) void {
        sys_net.close(self.fd);
    }

    fn stop(self: *const KQueue) void {
        self.change(&.{userEvent(SHUTDOWN, 0, NOTE.TRIGGER)}) catch |err| {
            log.fatal(.serve, "network close", .{ .err = err, .type = "kqueue" });
        };
    }

    fn signal(self: *const KQueue) void {
        self.change(&.{userEvent(SIGNAL, 0, NOTE.TRIGGER)}) catch |err| {
            log.err(.serve, "network signal", .{ .err = err, .type = "kqueue" });
        };
    }

    fn monitorListener(self: *const KQueue, fd: posix.fd_t) !void {
        return self.monitor(fd, EVFILT.READ, LISTENER);
    }

    fn pauseListener(self: *const KQueue, fd: posix.fd_t) !void {
        return self.change(&.{socketEvent(fd, EVFILT.READ, EV.DELETE, 0)});
    }

    pub fn monitorHTTP(self: *const KQueue, conn: *Connection) !void {
        return self.monitor(conn.socket, EVFILT.READ, @intFromPtr(conn));
    }

    fn monitorWebSocket(self: *const KQueue, link: *Link) !void {
        return self.monitor(link.socket, EVFILT.READ, @intFromPtr(link) | WS_TAG);
    }

    // A socket only ever has one of the two filters registered, so flipping is
    // a delete plus an add. The callers only ever flip a connection that is
    // registered for the filter being dropped, so the delete can't fail and
    // abort the rest of the list.
    pub fn waitWritable(self: *const KQueue, conn: *Connection) !void {
        return self.flip(conn, EVFILT.READ, EVFILT.WRITE);
    }

    pub fn waitReadable(self: *const KQueue, conn: *Connection) !void {
        return self.flip(conn, EVFILT.WRITE, EVFILT.READ);
    }

    fn flip(self: *const KQueue, conn: *Connection, from: i16, to: i16) !void {
        return self.change(&.{
            socketEvent(conn.socket, from, EV.DELETE, 0),
            socketEvent(conn.socket, to, EV.ADD | EV.ENABLE, @intFromPtr(conn)),
        });
    }

    pub fn remove(self: *const KQueue, socket: posix.socket_t) void {
        // We don't track which of the two a socket is registered for, and it
        // might not be registered at all.
        self.unmonitor(socket, EVFILT.READ);
        self.unmonitor(socket, EVFILT.WRITE);
    }

    // No EV_CLEAR, no EV_DISPATCH: socket filters stay level-triggered, the
    // loop relies on an unread remainder waking us again.
    fn monitor(self: *const KQueue, socket: posix.socket_t, filter: i16, udata: usize) !void {
        return self.change(&.{socketEvent(socket, filter, EV.ADD | EV.ENABLE, udata)});
    }

    fn unmonitor(self: *const KQueue, socket: posix.socket_t, filter: i16) void {
        self.change(&.{socketEvent(socket, filter, EV.DELETE, 0)}) catch {};
    }

    // Registrations go through their own kevent call rather than riding along
    // with the next wait: an empty event list makes kqueue report a bad change
    // through errno, so the callers above can keep an honest error union.
    fn change(self: *const KQueue, changes: []const Kevent) !void {
        var none: [0]Kevent = .{};
        _ = try sys_net.kevent(self.fd, changes, &none, null);
    }

    fn userEvent(ident: usize, flags: u16, fflags: u32) Kevent {
        return .{
            .ident = ident,
            .filter = EVFILT.USER,
            .flags = flags,
            .fflags = fflags,
            .data = 0,
            .udata = ident,
        };
    }

    fn socketEvent(socket: posix.socket_t, filter: i16, flags: u16, udata: usize) Kevent {
        return .{
            .ident = @intCast(socket),
            .filter = filter,
            .flags = flags,
            .fflags = 0,
            .data = 0,
            .udata = udata,
        };
    }

    // null blocks until an event arrives
    fn wait(self: *KQueue, timeout_ms: ?u64) Iterator {
        const event_list = &self.event_list;

        var ts: std.c.timespec = undefined;
        const timeout: ?*const std.c.timespec = if (timeout_ms) |ms| blk: {
            ts = .{ .sec = @intCast(ms / 1000), .nsec = @intCast((ms % 1000) * std.time.ns_per_ms) };
            break :blk &ts;
        } else null;

        // With no changes to apply, only programmer errors are possible.
        const event_count = sys_net.kevent(self.fd, &.{}, event_list, timeout) catch unreachable;
        return .{
            .index = 0,
            .events = event_list[0..event_count],
        };
    }

    const Iterator = struct {
        index: usize,
        events: []Kevent,

        fn next(self: *Iterator) ?IOEvent {
            const index = self.index;
            const events = self.events;
            if (index == events.len) {
                return null;
            }
            self.index = index + 1;

            const event = &events[index];
            switch (event.udata) {
                LISTENER => return .{ .accept = {} },
                SHUTDOWN => return .{ .shutdown = {} },
                SIGNAL => return .{ .signal = {} },
                else => |nptr| {
                    return .{
                        .read_write = .{
                            .target = if (nptr & WS_TAG == 0)
                                .{ .http = @ptrFromInt(nptr) }
                            else
                                .{ .link = @ptrFromInt(nptr & ~WS_TAG) },
                            .readable = event.filter == EVFILT.READ,
                            .writable = event.filter == EVFILT.WRITE,
                            // EV_EOF on a read filter can still come with buffered
                            // bytes; readers deal with the two together.
                            .hangup = event.flags & (EV.EOF | EV.ERROR) != 0,
                        },
                    };
                },
            }
        }
    };
};

// One thread driving a Browser. Once the thread spawns, this will get
// associated with a Driver (CDP or WebDriver) and optionally a Link which is
// the Worker's side of the WebSocket connection. A worker can be Linkless, in
// the case of an HTTP Session, though that Link could be attached at some point
// in the future.
pub const Worker = struct {
    server: *Server,
    // threads `workers` while live, the pool's free list otherwise
    node: DoublyLinkedList.Node,
    protocol: Driver.Protocol,

    // The worker's mailbox, how the loop talks to it. Alive from spawn, so
    // the loop can push before the worker has attached (it drains on its
    // first tick); deinit'd with the slot, after the worker released it.
    inbox: Inbox,

    // null until the worker thread attaches
    driver: ?Driver = null,

    // The WebSocket connections, of Link.server_node, from the loop taking
    // one until the worker hands it back. Empty for an HTTP session or a
    // shared CDP browser between connections. A private CDP worker is born
    // with its link and refuses another (Driver.onLink), an HTTP session
    // takes a new one only once the last is back (http.upgradeSession), and
    // a shared CDP browser takes up to CDP.MAX_CLIENTS (http.joinBrowser).
    links: DoublyLinkedList = .{},

    // The id /session/{id} (HTTP WebDriver) or /devtools/browser/{id} (a
    // shared CDP browser) resolves. Null for private CDP and bidi-only
    // workers, and once the id stops resolving.
    session_id: ?[36]u8 = null,

    // A shared CDP browser ends when its last client leaves
    // (POST /devtools/browser {"closeOnLastDisconnect": true}).
    close_on_last_disconnect: bool = false,

    // A HTTP session or shared CDP browser without a link is reaped at this
    // time, and threads `idle_sessions` until then. Null while a link is
    // attached (TCP keepalive covers a dead peer then).
    deadline: ?u64 = null,
    idle_node: DoublyLinkedList.Node = .{},

    // The HTTP WebDriver command the worker is answering.
    http_request: ?ParkedRequest = null,

    const ParkedRequest = struct {
        conn: *Connection,
        keepalive: bool,
    };

    const Pool = struct {
        slab: []Worker,
        free: DoublyLinkedList,
        live: usize, // acquired and not yet released

        fn init(allocator: Allocator, capacity: usize) !Pool {
            const slab = try allocator.alloc(Worker, capacity);
            var free: DoublyLinkedList = .{};
            for (slab) |*worker| {
                worker.node = .{};
                free.append(&worker.node);
            }
            return .{ .slab = slab, .free = free, .live = 0 };
        }

        fn deinit(self: *Pool, allocator: Allocator) void {
            allocator.free(self.slab);
        }

        fn acquire(self: *Pool) !*Worker {
            const node = self.free.popFirst() orelse return error.NoWorkerSlot;
            self.live += 1;
            return @fieldParentPtr("node", node);
        }

        pub fn isFull(self: *const Pool) bool {
            return self.live == self.slab.len;
        }

        fn release(self: *Pool, worker: *Worker) void {
            self.live -= 1;
            worker.node = .{};
            self.free.append(&worker.node);
        }
    };

    // What a worker is born from: the upgraded socket, or an id (an HTTP
    // session, a shared CDP browser) whose websockets, if any, come later
    // (see attachConnection).
    pub const Origin = union(enum) {
        socket: posix.socket_t,
        session: Session,

        pub const Session = struct {
            id: [36]u8,
            // WebDriver only
            accept_insecure_certs: bool = false,
        };
    };

    pub fn linkDropping(self: *const Worker) bool {
        // There's a window where the loop has stopped reading a link but the
        // worker hasn't handed it back yet. A driver that tries to re-establish
        // the link will get an error and will have to retry.
        var node = self.links.first;
        while (node) |n| : (node = n.next) {
            const link: *const Link = @fieldParentPtr("server_node", n);
            if (link.monitored == false) {
                return true;
            }
        }
        return false;
    }

    // Loop. Whether the loop still reads one of its links.
    fn hasPolledLink(self: *const Worker) bool {
        var node = self.links.first;
        while (node) |n| : (node = n.next) {
            const link: *const Link = @fieldParentPtr("server_node", n);
            if (link.monitored) {
                return true;
            }
        }
        return false;
    }

    // Loop. Closes the read side of every link; the worker can still send
    // (e.g. a close frame).
    fn shutdownLinks(self: *const Worker) void {
        var node = self.links.first;
        while (node) |n| : (node = n.next) {
            const link: *Link = @fieldParentPtr("server_node", n);
            link.shutdown();
        }
    }

    // -- Worker thread from here down --

    // The origin travels as an argument: the loop owns session_id and may
    // clear it while the thread starts up.
    fn start(self: *Worker, origin: Origin) void {
        defer self.server.worker_wg.finish();
        self._start(origin) catch |err| {
            log.err(.serve, "worker init", .{ .err = err });
            self.releaseConnection();
        };
        // The connection's browser, pages and isolate are freed: hand that
        // memory back, or the process keeps its largest page's footprint.
        lp.malloc_tuning.trim();
    }

    fn _start(self: *Worker, origin: Origin) !void {
        const server = self.server;
        const allocator = server.app.allocator;
        switch (self.protocol) {
            .cdp => {
                // GET / makes a private browser for the socket. A shared one
                // (POST /devtools/browser) starts with no client: they join
                // by URL (Driver.onLink).
                const socket: ?posix.socket_t = switch (origin) {
                    .socket => |socket| socket,
                    .session => null,
                };
                const cdp = allocator.create(CDP) catch |err| {
                    // init didn't get to own the socket
                    if (socket) |s| {
                        sys_net.close(s);
                    }
                    return err;
                };
                defer allocator.destroy(cdp);
                try cdp.init(server.app, socket, &self.inbox);
                defer cdp.deinit();
                self.run(.init(.{ .cdp = cdp }, &self.inbox), if (socket == null) null else cdp.connection().link);
            },
            .bidi => {
                const bidi = allocator.create(BiDi) catch |err| {
                    // init didn't get to own the socket
                    if (origin == .socket) {
                        sys_net.close(origin.socket);
                    }
                    return err;
                };
                defer allocator.destroy(bidi);
                try bidi.init(server.app, &self.inbox, switch (origin) {
                    .socket => |socket| .{ .socket = socket },
                    .session => |session| .{ .session = .{
                        .id = session.id,
                        .worker = self,
                        .accept_insecure_certs = session.accept_insecure_certs,
                    } },
                });
                defer bidi.deinit();
                self.run(.init(.{ .bidi = bidi }, &self.inbox), bidi.link);
            },
        }
    }

    fn run(self: *Worker, driver: Driver, link: ?*Link) void {
        self.notifyLoop(.{ .attach = .{ .driver = driver, .link = link } });
        driver.run();
        // Release first: until the loop has let go of this worker it can
        // still drop the link, and dropWebSocket requests a terminate.
        self.releaseConnection();

        // CDP/BiDi close the session before Browser.deinit, so disarm now.
        driver.browser.prepareForTeardown();
    }

    // Worker -> loop: synchronous release. Blocks until the loop has dropped the
    // fd and won't read it again, so the caller can safely deinit the driver
    // (which frees the link).
    fn releaseConnection(self: *Worker) void {
        var notify: std.Io.Event = .unset;
        self.notifyLoop(.{ .release = &notify });
        notify.waitUncancelable(lp.io);
    }

    // Worker -> loop: the worker is dropping one of its links but carrying
    // on (a HTTP session whose BiDi client went away, a link it refuses).
    // Blocks until the loop has stopped reading from it, so the caller can
    // destroy it.
    pub fn releaseLink(self: *Worker, link: *Link) void {
        var notify: std.Io.Event = .unset;
        self.notifyLoop(.{ .release_link = .{ .link = link, .notify = &notify } });
        notify.waitUncancelable(lp.io);
    }

    // Worker -> loop: the answer to http_request, a complete HTTP response in
    // a pooled arena. The loop releases it once it's written.
    pub fn respond(self: *Worker, response: Connection.Writing.Pooled) void {
        self.notifyLoop(.{ .respond = response });
    }

    fn notifyLoop(self: *Worker, op: WorkerRequest.Op) void {
        const server = self.server;
        server.worker_mutex.lockUncancelable(lp.io);
        server.worker_queue.appendAssumeCapacity(.{ .worker = self, .op = op });
        server.worker_mutex.unlock(lp.io);
        server.io_engine.signal();
    }
};

// Worker -> loop request, see worker_queue.
const WorkerRequest = struct {
    op: Op,
    worker: *Worker,

    const Op = union(enum) {
        release: *std.Io.Event,
        release_link: struct { link: *Link, notify: *std.Io.Event },
        attach: struct { driver: Driver, link: ?*Link },
        respond: Connection.Writing.Pooled,
    };
};

const testing = @import("../testing.zig");
test "server: buildJSONVersionResponse" {
    const res = try http.buildJSONVersionResponse(testing.test_app, "ws://127.0.0.1:9222/");
    defer testing.test_app.allocator.free(res);

    // The response includes the build version, so check structure rather than exact bytes.
    try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));
    try testing.expect(std.mem.find(u8, res, "Content-Type: application/json") != null);
    // HTTP connections are kept alive now
    try testing.expect(std.mem.find(u8, res, "Connection: Close") == null);

    // Verify all required JSON fields are present in the body
    try testing.expect(std.mem.find(u8, res, "\"Browser\": \"Lightpanda/") != null);
    try testing.expect(std.mem.find(u8, res, "\"Protocol-Version\": \"1.3\"") != null);
    try testing.expect(std.mem.find(u8, res, "\"User-Agent\": \"Lightpanda/") != null);
    try testing.expect(std.mem.find(u8, res, "\"Lightpanda-Version\": \"" ++ lp.build_config.version ++ "\"") != null);
    try testing.expect(std.mem.find(u8, res, "\"webSocketDebuggerUrl\": \"ws://127.0.0.1:9222/\"") != null);

    const unix = try http.buildJSONVersionResponse(testing.test_app, "ws+unix:///tmp/a\"b.sock:/");
    defer testing.test_app.allocator.free(unix);
    try testing.expect(std.mem.find(u8, unix, "\"webSocketDebuggerUrl\": \"ws+unix:///tmp/a\\\"b.sock:/\"}") != null);
}

test "Client: http header past the initial buffer" {
    var c = try createTestClient();
    defer c.deinit();

    // A header this size doesn't fit the buffer a connection starts with; it
    // grows to take it rather than rejecting the request.
    const res = try c.httpRequest("GET /over/9000 HTTP/1.1\r\n" ++ "Header: " ++ (repeat("a", 4100)) ++ "\r\n\r\n");
    try testing.expectEqual("HTTP/1.1 404 \r\n" ++
        "Connection: Close\r\n" ++
        "Content-Length: 9\r\n\r\n" ++
        "Not found", res);
}

test "Client: http request past the limit" {
    var c = try createTestClient();
    defer c.deinit();

    // The body never arrives: Content-Length alone is enough to turn it down,
    // so we never read (or make room for) any of it.
    var buf: [128]u8 = undefined;
    const request = try std.mem.print(&buf, "POST /session HTTP/1.1\r\nContent-Length: {d}\r\n\r\n", .{
        @as(u64, testing.test_app.config.cdpMaxHTTPMessageSize()) + 1,
    });
    const res = try c.httpRequest(request);
    try testing.expectEqual("HTTP/1.1 413 \r\n" ++
        "Connection: Close\r\n" ++
        "Content-Length: 17\r\n\r\n" ++
        "Request too large", res);
}

test "Client: http invalid handshake" {
    try assertHTTPError(
        400,
        "Invalid request",
        "\r\n\r\n",
    );

    try assertHTTPError(
        404,
        "Not found",
        "GET /over/9000 HTTP/1.1\r\n\r\n",
    );

    // A known path with the wrong method is a 405 now (it used to 404).
    try assertHTTPError(
        405,
        "Method not allowed",
        "POST / HTTP/1.1\r\n\r\n",
    );

    try assertHTTPError(
        400,
        "Invalid HTTP protocol",
        "GET / HTTP/1.0\r\n\r\n",
    );

    try assertHTTPError(
        400,
        "Missing required header",
        "GET / HTTP/1.1\r\n\r\n",
    );

    try assertHTTPError(
        400,
        "Missing required header",
        "GET / HTTP/1.1\r\nConnection:  upgrade\r\n\r\n",
    );

    try assertHTTPError(
        400,
        "Missing required header",
        "GET / HTTP/1.1\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n",
    );

    try assertHTTPError(
        400,
        "Missing required header",
        "GET / HTTP/1.1\r\nConnection: upgrade\r\nUpgrade: websocket\r\nsec-websocket-version:13\r\n\r\n",
    );
}

test "Client: http handshake origin" {
    testing.expectLog(&.{ .serve, .serve, .serve, .serve });

    const with_origin =
        "GET / HTTP/1.1\r\n" ++
        "Connection: upgrade\r\n" ++
        "Upgrade: websocket\r\n" ++
        "sec-websocket-version:13\r\n" ++
        "sec-websocket-key: this is my key\r\n" ++
        "Origin: {s}\r\n\r\n";

    for ([_][]const u8{
        "https://evil.com",
        // Being served from loopback yourself doesn't make you trusted.
        "http://127.0.0.1:8080",
        "http://localhost:8080",
        // Sandboxed iframes and data: URLs.
        "null",
    }) |origin| {
        var c = try createTestClient();
        defer c.deinit();

        var buf: [256]u8 = undefined;
        const res = try c.httpRequest(try std.mem.print(&buf, with_origin, .{origin}));
        try testing.expectEqual("HTTP/1.1 403 \r\n" ++
            "Connection: Close\r\n" ++
            "Content-Length: 18\r\n\r\n" ++
            "Origin not allowed", res);
    }

    // A second one can't ride along unchecked: the request is malformed.
    try assertHTTPError(
        400,
        "Invalid request",
        "GET / HTTP/1.1\r\n" ++
            "Connection: upgrade\r\n" ++
            "Upgrade: websocket\r\n" ++
            "sec-websocket-version:13\r\n" ++
            "sec-websocket-key: this is my key\r\n" ++
            "Origin: https://evil.com\r\n" ++
            "Origin: https://evil.com\r\n\r\n",
    );
}

test "Client: http handshake host" {
    testing.expectLog(&.{ .serve, .serve, .serve, .serve });

    // Any name in Host means something resolved to us that shouldn't
    // have (rebinding); only an IP literal gets through.
    const with_host =
        "GET / HTTP/1.1\r\n" ++
        "Connection: upgrade\r\n" ++
        "Upgrade: websocket\r\n" ++
        "sec-websocket-version:13\r\n" ++
        "sec-websocket-key: this is my key\r\n" ++
        "Host: {s}\r\n\r\n";

    for ([_][]const u8{
        "rebind.evil.com:9583",
        // Only the exact `localhost:<port>` form is allowed.
        "localhost",
        "LOCALHOST:9583",
        "localhost.evil.com:9583",
    }) |host| {
        var buf: [256]u8 = undefined;
        try assertHTTPError(
            403,
            "Host not allowed",
            try std.mem.print(&buf, with_host, .{host}),
        );
    }

    // `localhost:<port>` is hardwired to loopback by browsers, no DNS
    // lookup involved, so it gets through like an IP literal.
    {
        var c = try createTestClient();
        defer c.deinit();
        var buf: [256]u8 = undefined;
        const res = try c.httpRequest(try std.mem.print(&buf, with_host, .{"localhost:9583"}));
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 101 Switching Protocols\r\n"));
    }
}

// --cdp-max-connections caps websockets only. Drivers (chromedp, for one) hit
// /json/version on a keepalive connection and then upgrade on a fresh one;
// with a single shared pool, X drivers needed 2X slots and the Xth upgrade
// was refused.
test "Client: idle http connections don't consume websocket slots" {
    const cap: usize = testing.test_app.config.maxConnections();
    const idle = try testing.allocator.alloc(TestClient, cap + 4);
    defer testing.allocator.free(idle);

    var opened: usize = 0;
    defer for (idle[0..opened]) |*c| c.deinit();
    for (idle) |*c| {
        c.* = try createTestClient();
        opened += 1;
        const res = try c.httpRequest("GET /json/version HTTP/1.1\r\n\r\n");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));
    }

    // more idle http connections than the websocket cap, and the upgrade
    // still goes through
    var ws = try createTestClient();
    defer ws.deinit();
    try ws.handshake("/");
}

test "server: bidi session lifecycle" {
    var c = try createTestClient();
    defer c.deinit();
    try c.handshake("/session");

    try c.bidiCommand("{\"id\":1,\"method\":\"session.status\"}");
    try assertBidiMessage(&c, .{ .type = "success", .id = 1, .result = .{ .ready = true, .message = "" } });

    // capture the sessionId from session.new by hand — it's random
    try c.bidiCommand("{\"id\":2,\"method\":\"session.new\",\"params\":{\"capabilities\":{}}}");
    {
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();

        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{});
        defer parsed.deinit();

        const obj = parsed.value.object;
        try testing.expectEqual("success", obj.get("type").?.string);
        try testing.expectEqual(2, obj.get("id").?.integer);

        const result = obj.get("result").?.object;
        try testing.expectEqual(36, result.get("sessionId").?.string.len);

        const capabilities = result.get("capabilities").?.object;
        try testing.expectEqual("Lightpanda", capabilities.get("browserName").?.string);
        try testing.expectEqual(lp.build_config.version, capabilities.get("browserVersion").?.string);
        try testing.expectEqual(false, capabilities.get("acceptInsecureCerts").?.bool);
    }

    try c.bidiCommand("{\"id\":3,\"method\":\"session.status\"}");
    try assertBidiMessage(&c, .{ .type = "success", .id = 3, .result = .{ .ready = false, .message = "session already started" } });

    try c.bidiCommand("{\"id\":4,\"method\":\"session.new\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 4, .@"error" = "session not created", .message = "session already exists" });

    try c.bidiCommand("{\"id\":5,\"method\":\"session.subscribe\",\"params\":{\"events\":[\"log.entryAdded\"]}}");
    {
        // the subscription id is random
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();

        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{});
        defer parsed.deinit();
        try testing.expectEqual("success", parsed.value.object.get("type").?.string);
        try testing.expectEqual(36, parsed.value.object.get("result").?.object.get("subscription").?.string.len);
    }

    try c.bidiCommand("{\"id\":6,\"method\":\"session.unsubscribe\",\"params\":{\"events\":[\"log.entryAdded\"]}}");
    // an empty result must serialize as {}, not [] — struct {}{} on the
    // expected side asserts the object-ness
    try assertBidiMessage(&c, .{ .type = "success", .id = 6, .result = struct {}{} });

    try c.bidiCommand("{\"id\":7,\"method\":\"session.end\"}");
    try assertBidiMessage(&c, .{ .type = "success", .id = 7, .result = struct {}{} });

    // ending the session closes the connection
    {
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();
        try testing.expectEqual(.close, msg.type);
    }
}

test "server: bidi errors" {
    var c = try createTestClient();
    defer c.deinit();
    try c.handshake("/session");

    try c.bidiCommand("this is not json");
    try assertBidiMessage(&c, .{ .type = "error", .id = null, .@"error" = "invalid argument", .message = "invalid JSON message" });

    try c.bidiCommand("{\"method\":\"session.status\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = null, .@"error" = "invalid argument", .message = "missing command id" });

    try c.bidiCommand("{\"id\":1}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 1, .@"error" = "invalid argument", .message = "missing command method" });

    try c.bidiCommand("{\"id\":2,\"method\":\"browsingContext.getTree\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 2, .@"error" = "invalid session id", .message = "no active session" });

    // session-scoped commands before session.new
    try c.bidiCommand("{\"id\":3,\"method\":\"session.subscribe\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 3, .@"error" = "invalid session id", .message = "no active session" });

    try c.bidiCommand("{\"id\":4,\"method\":\"session.end\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 4, .@"error" = "invalid session id", .message = "no active session" });

    // an unknown command is reported as such even before session.new; only
    // known commands in known modules reach the session gate
    try c.bidiCommand("{\"id\":5,\"method\":\"session.over9000\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 5, .@"error" = "unknown command", .message = "session.over9000" });

    try c.bidiCommand("{\"id\":6,\"method\":\"bluetooth.simulateAdapter\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 6, .@"error" = "unknown command", .message = "bluetooth.simulateAdapter" });

    try c.bidiCommand("{\"id\":7,\"method\":\"nodothere\"}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 7, .@"error" = "unknown command", .message = "nodothere" });
}

test "server: bidi browsingContext" {
    testing.silenceLog(&.{.not_implemented});

    var c = try createTestClient();
    defer c.deinit();
    try c.handshake("/session");

    try c.bidiCommand("{\"id\":1,\"method\":\"session.new\",\"params\":{\"capabilities\":{}}}");
    try discardBidiMessage(&c); // response shape covered by the lifecycle test

    var context_id: [36]u8 = undefined;
    try c.bidiCommand("{\"id\":2,\"method\":\"browsingContext.create\",\"params\":{\"type\":\"tab\"}}");
    {
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();

        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{});
        defer parsed.deinit();
        const obj = parsed.value.object;
        try testing.expectEqual("success", obj.get("type").?.string);
        const context = obj.get("result").?.object.get("context").?.string;
        try testing.expectEqual(36, context.len);
        @memcpy(&context_id, context);
    }

    try c.bidiCommand("{\"id\":3,\"method\":\"browsingContext.getTree\"}");
    try assertBidiMessage(&c, .{ .type = "success", .id = 3, .result = .{ .contexts = .{.{
        .context = &context_id,
        .url = "about:blank",
        .userContext = "default",
        .originalOpener = null,
        .children = .{},
    }} } });

    try c.bidiCommand("{\"id\":4,\"method\":\"session.subscribe\",\"params\":{\"events\":[\"browsingContext.domContentLoaded\",\"browsingContext.load\"]}}");
    try discardBidiMessage(&c);

    const url = "http://127.0.0.1:9582/src/browser/tests/cdp/dom2.html";
    var buf: [256]u8 = undefined;
    try c.bidiCommand(try std.mem.print(
        &buf,
        "{{\"id\":5,\"method\":\"browsingContext.navigate\",\"params\":{{\"context\":\"{s}\",\"url\":\"" ++ url ++ "\",\"wait\":\"complete\"}}}}",
        .{&context_id},
    ));
    try assertBidiEvent(&c, "browsingContext.domContentLoaded", &context_id, url);
    try assertBidiEvent(&c, "browsingContext.load", &context_id, url);
    {
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();

        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{});
        defer parsed.deinit();
        const obj = parsed.value.object;
        try testing.expectEqual("success", obj.get("type").?.string);
        try testing.expectEqual(5, obj.get("id").?.integer);
        const result = obj.get("result").?.object;
        try testing.expectEqual(url, result.get("url").?.string);
        try testing.expectEqual(36, result.get("navigation").?.string.len);
    }

    try c.bidiCommand("{\"id\":6,\"method\":\"browsingContext.navigate\",\"params\":{\"context\":\"00000000-0000-0000-0000-000000000000\",\"url\":\"about:blank\"}}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 6, .@"error" = "no such frame", .message = "unknown context" });

    try c.bidiCommand("{\"id\":7,\"method\":\"browsingContext.create\",\"params\":{\"type\":\"tab\"}}");
    try assertBidiMessage(&c, .{ .type = "error", .id = 7, .@"error" = "unsupported operation" });

    try c.bidiCommand(try std.mem.print(
        &buf,
        "{{\"id\":8,\"method\":\"browsingContext.close\",\"params\":{{\"context\":\"{s}\"}}}}",
        .{&context_id},
    ));
    try assertBidiMessage(&c, .{ .type = "success", .id = 8, .result = struct {}{} });

    try c.bidiCommand("{\"id\":9,\"method\":\"browsingContext.getTree\"}");
    try assertBidiMessage(&c, .{ .type = "success", .id = 9, .result = .{ .contexts = .{} } });
}

test "server: HTTP session bootstrap" {
    // What Selenium does before it speaks BiDi: a POST /session
    // that hands back the websocket URL, then a DELETE on quit.
    const session_id = try createHTTPSession("{\"capabilities\":{\"firstMatch\":[{}],\"alwaysMatch\":{\"browserName\":\"firefox\",\"webSocketUrl\":true}}}", true);
    errdefer deleteHTTPSession(&session_id, true) catch {};

    var c = try createTestClient();
    defer c.deinit();
    {
        // The session already exists on the advertised URL: no session.new
        // needed (or possible), everything else works as usual.
        var path_buf: [64]u8 = undefined;
        try c.handshake(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));

        try c.bidiCommand("{\"id\":1,\"method\":\"session.status\"}");
        try assertBidiMessage(&c, .{ .type = "success", .id = 1, .result = .{ .ready = false, .message = "session already started" } });

        try c.bidiCommand("{\"id\":2,\"method\":\"session.new\",\"params\":{\"capabilities\":{}}}");
        try assertBidiMessage(&c, .{ .type = "error", .id = 2, .@"error" = "session not created", .message = "session already exists" });

        try c.bidiCommand("{\"id\":3,\"method\":\"browsingContext.getTree\"}");
        try assertBidiMessage(&c, .{ .type = "success", .id = 3, .result = .{ .contexts = .{} } });
    }

    // one websocket per session
    {
        var c2 = try createTestClient();
        defer c2.deinit();
        var path_buf: [64]u8 = undefined;
        const res = try c2.upgradeRequest(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
        try testing.expectEqual("HTTP/1.1 409 \r\nConnection: Close\r\nContent-Length: 25\r\n\r\nSession already connected", res);
    }

    try deleteHTTPSession(&session_id, true);

    // ending the session closes the websocket
    {
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();
        try testing.expectEqual(.close, msg.type);
    }

    // and it's gone
    try deleteHTTPSession(&session_id, false);
    {
        var c2 = try createTestClient();
        defer c2.deinit();
        var path_buf: [64]u8 = undefined;
        const res = try c2.upgradeRequest(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
        try testing.expectEqual("HTTP/1.1 404 \r\nConnection: Close\r\nContent-Length: 9\r\n\r\nNot found", res);
    }
}

test "server: HTTP session acceptInsecureCerts" {
    const cases = [_]struct { []const u8, bool }{
        .{ "{\"capabilities\":{\"alwaysMatch\":{\"acceptInsecureCerts\":true}}}", true },
        .{ "{\"capabilities\":{\"alwaysMatch\":{\"acceptInsecureCerts\":false}}}", false },
        .{ "{\"capabilities\":{\"firstMatch\":[{\"acceptInsecureCerts\":true},{}]}}", true },
        // only the first firstMatch is the one we match
        .{ "{\"capabilities\":{\"firstMatch\":[{},{\"acceptInsecureCerts\":true}]}}", false },
        // alwaysMatch wins
        .{ "{\"capabilities\":{\"alwaysMatch\":{\"acceptInsecureCerts\":false},\"firstMatch\":[{\"acceptInsecureCerts\":true}]}}", false },
    };
    for (cases) |case| {
        const session = try postHTTPSession(case[0]);
        defer deleteHTTPSession(&session.id, true) catch |err| @panic(@errorName(err));
        testing.expectEqual(case[1], session.capabilities.get("acceptInsecureCerts").?.bool) catch |err| {
            std.debug.print("body: {s}\n", .{case[0]});
            return err;
        };
    }
}

test "server: HTTP session outlives its websocket" {
    // Without webSocketUrl the session is driven over HTTP alone; asking for
    // it later still works, and closing the websocket doesn't end the session.
    const session_id = try createHTTPSession("{\"capabilities\":{\"alwaysMatch\":{\"browserName\":\"chrome\"}}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var path_buf: [64]u8 = undefined;
    const path = try std.mem.print(&path_buf, "/session/{s}", .{&session_id});

    {
        var c = try createTestClient();
        defer c.deinit();
        try c.handshake(path);

        try c.bidiCommand("{\"id\":1,\"method\":\"browsingContext.create\",\"params\":{\"type\":\"tab\"}}");
        try discardBidiMessage(&c);

        // a client-initiated close is answered and the session carries on
        try sys_net.writeAll(c.socket, &[_]u8{ 136, 128, 0, 0, 0, 0 });
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        defer if (msg.cleanup_fragment) c.reader.cleanup();
        try testing.expectEqual(.close, msg.type);
    }

    var c = try reattachSession(path);
    defer c.deinit();

    // same worker: the context created over the first websocket is there
    try c.bidiCommand("{\"id\":2,\"method\":\"browsingContext.getTree\"}");
    const res = try c.readWebsocketMessage() orelse return error.NoMessage;
    defer if (res.cleanup_fragment) c.reader.cleanup();
    try testing.expect(std.mem.find(u8, res.data, "\"url\":\"about:blank\"") != null);
}

// Upgrades to an HTTP session's websocket. The worker lets go of its previous
// link right after replying; the loop learns of it a moment later, and asks
// for a retry (429, not the 409 of a session someone else is actually
// connected to) until then.
fn reattachSession(path: []const u8) !TestClient {
    var attempts: usize = 0;
    while (true) : (attempts += 1) {
        var c = try createTestClient();
        errdefer c.deinit();
        const res = try c.upgradeRequest(path);
        if (std.mem.startsWith(u8, res, "HTTP/1.1 101 ")) {
            return c;
        }
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 429 "));
        try testing.expect(attempts < 100);
        c.deinit();
        lp.io.sleep(.fromMilliseconds(10), .awake) catch {};
    }
}

test "server: HTTP session idle timeout" {
    const server = testing.test_cdp_server.?;
    const original = server.session_timeout_ms;
    defer server.session_timeout_ms = original;
    server.session_timeout_ms = 50;

    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);

    // reaped: the DELETE has nothing to find
    var attempts: usize = 0;
    while (true) : (attempts += 1) {
        var c = try createTestClient();
        defer c.deinit();
        var request_buf: [128]u8 = undefined;
        const res = try c.httpRequest(try std.mem.print(&request_buf, "DELETE /session/{s} HTTP/1.1\r\nContent-Length: 0\r\n\r\n", .{&session_id}));
        if (std.mem.startsWith(u8, res, "HTTP/1.1 404 ")) {
            break;
        }
        // DELETE on a live session ends it, which is what the reaper was
        // about to do: only a still-running session can answer 200 here
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 "));
        try testing.expect(attempts == 0);
        lp.io.sleep(.fromMilliseconds(20), .awake) catch {};
    }
}

test "server: HTTP session idle timeout disabled" {
    const server = testing.test_cdp_server.?;
    const original = server.session_timeout_ms;
    defer server.session_timeout_ms = original;
    // what --http-session-timeout 0 gives us
    server.session_timeout_ms = null;

    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    errdefer deleteHTTPSession(&session_id, true) catch {};

    // never idle-listed, so nothing reaps it: it's still there to DELETE
    lp.io.sleep(.fromMilliseconds(50), .awake) catch {};
    try deleteHTTPSession(&session_id, true);
}

test "server: HTTP session ended before its worker attached" {
    // The mailbox is alive from spawn: a DELETE that lands while the worker
    // is still starting up is a plain push, drained on its first tick.
    // A deleted session's worker exits after the 200, so an earlier test's
    // can still be winding down: a snapshot of the gauge would count it.
    try waitForNoBidiWorkers();

    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    try deleteHTTPSession(&session_id, true);

    // the worker exited and gave its slot back
    try waitForNoBidiWorkers();
}

/// worker_pool.live is the loop's; the gauge is the cross-thread view of it.
fn waitForNoBidiWorkers() !void {
    const gauge = &lp.metrics.serve_active_connections;
    var attempts: usize = 0;
    while (gauge.get(.bidi) != 0) : (attempts += 1) {
        try testing.expect(attempts < 200);
        lp.io.sleep(.fromMilliseconds(10), .awake) catch {};
    }
}

test "server: HTTP session bootstrap errors" {
    {
        var c = try createTestClient();
        defer c.deinit();
        const res = try c.httpRequest("POST /session HTTP/1.1\r\nContent-Length: 8\r\n\r\nnot json");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"invalid argument\",\"message\":\"invalid JSON body\",\"stacktrace\":\"\"}}"));
    }

    try assertHTTPError(404, "Not found", "POST /session/abc HTTP/1.1\r\nContent-Length: 0\r\n\r\n");
    // the path exists (POST), the method doesn't
    try assertHTTPError(405, "Method not allowed", "DELETE /session HTTP/1.1\r\nContent-Length: 0\r\n\r\n");
    // a websocket upgrade on /session/<id> needs a real session id
    try assertHTTPError(404, "Not found", "GET /session/abc HTTP/1.1\r\n\r\n");
    try assertHTTPError(404, "Not found", "GET /session/00000000-0000-4000-8000-000000000000 HTTP/1.1\r\n" ++
        "Connection: upgrade\r\nUpgrade: websocket\r\nsec-websocket-version:13\r\nsec-websocket-key: k\r\n\r\n");
    try deleteHTTPSession("00000000-0000-4000-8000-000000000000", false);
}

test "server: HTTP navigate" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    // One keepalive connection throughout: an answered command's connection
    // is back on the loop, ready for the next.
    var c = try createTestClient();
    defer c.deinit();
    {
        const res = try sessionCommand(&c, "POST", &session_id, "/url", "not json");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"invalid argument\",\"message\":\"invalid body\",\"stacktrace\":\"\"}}"));
    }

    const url = "http://127.0.0.1:9582/src/browser/tests/cdp/dom2.html";
    {
        const res = try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}");
        try testing.expectEqual("HTTP/1.1 200 OK\r\n" ++
            "Content-Length: 14\r\n" ++
            "Content-Type: application/json; charset=UTF-8\r\n\r\n" ++
            "{\"value\":null}", res);
    }

    // it's the browsing context a websocket on the session sees
    var ws = try createTestClient();
    defer ws.deinit();
    var path_buf: [64]u8 = undefined;
    try ws.handshake(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
    try ws.bidiCommand("{\"id\":1,\"method\":\"browsingContext.getTree\"}");
    const msg = try ws.readWebsocketMessage() orelse return error.NoMessage;
    defer if (msg.cleanup_fragment) ws.reader.cleanup();
    try testing.expect(std.mem.find(u8, msg.data, "\"url\":\"" ++ url ++ "\"") != null);
}

test "server: HTTP page commands" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    // the browsing context is opened by the first command that needs it
    try testing.expectEqual("{\"value\":\"about:blank\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));

    const handle = blk: {
        const body = responseBody(try sessionCommand(&c, "GET", &session_id, "/window", ""));
        try testing.expect(std.mem.startsWith(u8, body, "{\"value\":\""));
        break :blk try testing.arena_allocator.dupe(u8, body[10..46]);
    };
    {
        const body = responseBody(try sessionCommand(&c, "GET", &session_id, "/window/handles", ""));
        try testing.expectEqual(try testing.arena_allocator.print("{{\"value\":[\"{s}\"]}}", .{handle}), body);
    }

    // The W3C switch-to-window command accepts only the existing handle.
    const select_current = try testing.arena_allocator.print("{{\"handle\":\"{s}\"}}", .{handle});
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/window", select_current)));
    // A wrong handle must not create or switch to a new context.
    const bad = try sessionCommand(&c, "POST", &session_id, "/window", "{\"handle\":\"not-a-window\"}");
    try testing.expect(std.mem.startsWith(u8, bad, "HTTP/1.1 404 Not Found\r\n"));
    try testing.expect(std.mem.find(u8, responseBody(bad), "\"no such window\"") != null);
    try testing.expectEqual(try testing.arena_allocator.print("{{\"value\":\"{s}\"}}", .{handle}), responseBody(try sessionCommand(&c, "GET", &session_id, "/window", "")));

    const url = "http://127.0.0.1:9582/src/browser/tests/bidi/input.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));
    try testing.expectEqual("{\"value\":\"" ++ url ++ "\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));
    try testing.expectEqual("{\"value\":\"bidi input\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/title", "")));
    {
        const body = responseBody(try sessionCommand(&c, "GET", &session_id, "/source", ""));
        try testing.expect(std.mem.startsWith(u8, body, "{\"value\":\"<!DOCTYPE html>\\n<html><head><title>bidi input</title>"));
    }
    {
        const res = try c.httpRequestAlloc(try testing.arena_allocator.print("GET /session/{s}/screenshot HTTP/1.1\r\n\r\n", .{&session_id}));
        defer testing.allocator.free(res);
        // base64 of the PNG signature
        try testing.expect(std.mem.startsWith(u8, responseBody(res), "{\"value\":\"iVBORw0KGgo"));
    }

    // a click on the button, then a held key. The element origin is
    // resolved after the pause parks the actions.
    {
        const actions = "{\"actions\":[" ++
            "{\"type\":\"pointer\",\"id\":\"mouse\",\"parameters\":{\"pointerType\":\"mouse\"},\"actions\":[" ++
            "{\"type\":\"pause\",\"duration\":20}," ++
            "{\"type\":\"pointerMove\",\"x\":0,\"y\":0,\"origin\":{\"" ++ http_command.element_key ++ "\":\"1\"}}," ++
            "{\"type\":\"pointerDown\",\"button\":0},{\"type\":\"pointerUp\",\"button\":0}]}," ++
            "{\"type\":\"key\",\"id\":\"kb\",\"actions\":[{\"type\":\"pause\"},{\"type\":\"pause\"},{\"type\":\"pause\"},{\"type\":\"keyDown\",\"value\":\"a\"}]}]}";

        // an element reference is a sharedId, so take #btn's over BiDi
        var ws = try createTestClient();
        defer ws.deinit();
        var path_buf: [64]u8 = undefined;
        try ws.handshake(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
        try ws.bidiCommand(try testing.arena_allocator.print(
            \\{{"id":1,"method":"browsingContext.locateNodes","params":{{"context":"{s}","locator":{{"type":"css","value":"#btn"}}}}}}
        , .{handle}));
        try expectWebsocketContains(&ws, "\"sharedId\":\"1\"");

        try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/actions", actions)));
        try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "DELETE", &session_id, "/actions", "")));

        try ws.bidiCommand(try testing.arena_allocator.print(
            \\{{"id":2,"method":"script.evaluate","params":{{"expression":"window.events.join(' ')","awaitPromise":false,"target":{{"context":"{s}"}}}}}}
        , .{handle}));
        try expectWebsocketContains(&ws, "\"value\":\"mousemove@btn mousedown@btn mouseup@btn click@btn keydown:a@btn keyup:a@btn\"");
    }
    {
        const res = try sessionCommand(&c, "POST", &session_id, "/actions", "{\"actions\":[{\"type\":\"key\",\"id\":\"kb\",\"actions\":[{\"type\":\"keyDown\"}]}]}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"invalid argument\"") != null);
    }

    // the reload lands on the same document
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/refresh", "{}")));
    try testing.expectEqual("{\"value\":\"" ++ url ++ "\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));
}

test "server: HTTP history commands" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    // nothing to go back to yet
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/back", "{}")));
    try testing.expectEqual("{\"value\":\"about:blank\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));

    const first = "http://127.0.0.1:9582/src/browser/tests/webdriver/elements.html";
    const second = "http://127.0.0.1:9582/src/browser/tests/webdriver/input.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ first ++ "\"}")));
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ second ++ "\"}")));

    // cross-document: answered once the other document is loaded
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/back", "{}")));
    try testing.expectEqual("{\"value\":\"" ++ first ++ "\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));
    try testing.expectEqual("{\"value\":\"complete\"}", responseBody(try sessionCommand(&c, "POST", &session_id, "/execute/sync", "{\"script\":\"return document.readyState\",\"args\":[]}")));

    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/forward", "{}")));
    try testing.expectEqual("{\"value\":\"" ++ second ++ "\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));

    // nothing to go forward to
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/forward", "{}")));
    try testing.expectEqual("{\"value\":\"" ++ second ++ "\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));

    // same-document: no load to wait for, the document stays
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/execute/sync",
        \\{"script":"window.pops = []; window.onpopstate = function(e) { pops.push(location.hash) }; history.pushState(null, '', '#pushed')","args":[]}
    )));
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/back", "{}")));
    try testing.expectEqual("{\"value\":\"" ++ second ++ "\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/forward", "{}")));
    try testing.expectEqual("{\"value\":\"" ++ second ++ "#pushed\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")));
    try testing.expectEqual("{\"value\":\",#pushed\"}", responseBody(try sessionCommand(&c, "POST", &session_id, "/execute/sync", "{\"script\":\"return pops.join()\",\"args\":[]}")));
}

test "server: HTTP element displayed, role and label" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/displayed.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    const cases = [_]struct { []const u8, []const u8 }{
        .{ "#plain", "true" },
        .{ "#gone_child", "false" },
        .{ "#faded_child", "false" },
        .{ "#hidden", "false" },
        .{ "#hidden_child", "false" },
        .{ "#shown_again", "true" },
        .{ "#secret", "false" },
        // an option or optgroup is displayed when its <select> is
        .{ "#group", "true" },
        .{ "#opt", "true" },
        .{ "#gone_group", "false" },
        .{ "#gone_opt", "false" },
    };
    for (cases) |case| {
        const id = try findElement(&c, &session_id, "css selector", case[0]);
        const expected = try testing.arena_allocator.print("{{\"value\":{s}}}", .{case[1]});
        testing.expectEqual(expected, try elementCommand(&c, &session_id, id, "/displayed")) catch |err| {
            std.debug.print("displayed: {s}\n", .{case[0]});
            return err;
        };
    }

    const named = try findElement(&c, &session_id, "css selector", "#named");
    try testing.expectEqual("{\"value\":\"textbox\"}", try elementCommand(&c, &session_id, named, "/computedrole"));
    try testing.expectEqual("{\"value\":\"Your name\"}", try elementCommand(&c, &session_id, named, "/computedlabel"));

    const save = try findElement(&c, &session_id, "css selector", "#save");
    try testing.expectEqual("{\"value\":\"button\"}", try elementCommand(&c, &session_id, save, "/computedrole"));
    try testing.expectEqual("{\"value\":\"Save draft\"}", try elementCommand(&c, &session_id, save, "/computedlabel"));

    const menu = try findElement(&c, &session_id, "css selector", "#menu");
    try testing.expectEqual("{\"value\":\"navigation\"}", try elementCommand(&c, &session_id, menu, "/computedrole"));
    try testing.expectEqual("{\"value\":\"\"}", try elementCommand(&c, &session_id, menu, "/computedlabel"));

    // an explicit role is a fallback list: the first token wins
    const landmark = try findElement(&c, &session_id, "css selector", "#landmark");
    try testing.expectEqual("{\"value\":\"region\"}", try elementCommand(&c, &session_id, landmark, "/computedrole"));
}

test "server: HTTP shadow roots" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/shadow.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    const open_host = try findElement(&c, &session_id, "css selector", "#open_host");
    const open_root = try shadowRootReference(elementCommand(&c, &session_id, open_host, "/shadow"));

    // a document search doesn't reach into a shadow tree
    {
        const res = try findElements(&c, &session_id, "css selector", "#in_open");
        try testing.expectEqual(0, (try elementReferences(responseBody(res))).len);
    }

    {
        const res = try shadowFind(&c, &session_id, open_root, "/element", "css selector", ".inner");
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, res, .{});
        const inner = parsed.object.get("value").?.object.get(http_command.element_key).?.string;
        try testing.expectEqual("{\"value\":\"open text\"}", try elementCommand(&c, &session_id, inner, "/text"));
    }
    {
        const res = try shadowFind(&c, &session_id, open_root, "/elements", "css selector", ".inner");
        try testing.expectEqual(2, (try elementReferences(res)).len);
    }
    {
        const res = try shadowFind(&c, &session_id, open_root, "/elements", "tag name", "span");
        try testing.expectEqual(1, (try elementReferences(res)).len);
    }
    {
        const res = try shadowFind(&c, &session_id, open_root, "/elements", "link text", "shadow link");
        try testing.expectEqual(1, (try elementReferences(res)).len);
    }

    // closed roots too: the spec reads the element's shadow root, not what
    // script's shadowRoot exposes
    {
        const closed_host = try findElement(&c, &session_id, "css selector", "#closed_host");
        const closed_root = try shadowRootReference(elementCommand(&c, &session_id, closed_host, "/shadow"));
        const res = try shadowFind(&c, &session_id, closed_root, "/elements", "css selector", ".inner");
        try testing.expectEqual(1, (try elementReferences(res)).len);
    }

    {
        const plain = try findElement(&c, &session_id, "css selector", "#plain");
        const path = try testing.arena_allocator.print("/element/{s}/shadow", .{plain});
        const res = try sessionCommand(&c, "GET", &session_id, path, "");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"no such shadow root\"") != null);

        // an element reference isn't a shadow root reference
        const find = try sessionCommand(&c, "POST", &session_id, try testing.arena_allocator.print("/shadow/{s}/element", .{plain}), "{\"using\":\"css selector\",\"value\":\"span\"}");
        try testing.expect(std.mem.find(u8, find, "\"error\":\"no such shadow root\"") != null);

        // nor the other way around
        const text = try sessionCommand(&c, "GET", &session_id, try testing.arena_allocator.print("/element/{s}/text", .{open_root}), "");
        try testing.expect(std.mem.find(u8, text, "\"error\":\"no such element\"") != null);
    }

    // through execute, both ways
    {
        const body = try testing.arena_allocator.print(
            \\{{"script":"return arguments[0].querySelector('a').textContent","args":[{{"{s}":"{s}"}}]}}
        , .{ http_command.shadow_key, open_root });
        try testing.expectEqual("{\"value\":\"shadow link\"}", responseBody(try sessionCommand(&c, "POST", &session_id, "/execute/sync", body)));

        const res = responseBody(try sessionCommand(&c, "POST", &session_id, "/execute/sync", "{\"script\":\"return document.getElementById('open_host').shadowRoot\",\"args\":[]}"));
        try testing.expectEqual(open_root, try shadowRootReference(res));
    }

    // the host leaving the document detaches its root
    {
        _ = try sessionCommand(&c, "POST", &session_id, "/execute/sync", "{\"script\":\"document.getElementById('open_host').remove()\",\"args\":[]}");
        const res = try sessionCommand(&c, "POST", &session_id, try testing.arena_allocator.print("/shadow/{s}/element", .{open_root}), "{\"using\":\"css selector\",\"value\":\"span\"}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"detached shadow root\"") != null);
    }
}

test "server: HTTP element commands" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/elements.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    // a reference nothing ever handed out
    {
        const res = try sessionCommand(&c, "GET", &session_id, "/element/99/text", "");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"no such element\"") != null);
    }

    {
        const res = try findElements(&c, &session_id, "css selector", "[");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"invalid selector\"") != null);
    }

    const msg = try findElement(&c, &session_id, "css selector", "#msg");
    try testing.expectEqual("{\"value\":\"hello\"}", try elementCommand(&c, &session_id, msg, "/text"));
    try testing.expectEqual("{\"value\":\"p\"}", try elementCommand(&c, &session_id, msg, "/name"));
    try testing.expectEqual("{\"value\":\"msg\"}", try elementCommand(&c, &session_id, msg, "/property/id"));
    try testing.expectEqual("{\"value\":\"P\"}", try elementCommand(&c, &session_id, msg, "/property/tagName"));
    try testing.expectEqual("{\"value\":\"rgb(1, 2, 3)\"}", try elementCommand(&c, &session_id, msg, "/css/color"));
    try testing.expectEqual("{\"value\":null}", try elementCommand(&c, &session_id, msg, "/attribute/nope"));

    // The textarea's default text remains in the element tree after editing.
    {
        const row = try findElement(&c, &session_id, "css selector", "#memo-row");
        const memo = try findElement(&c, &session_id, "css selector", "#memo");
        try testing.expectEqual("{\"value\":\"Memo Lottery Won\"}", try elementCommand(&c, &session_id, row, "/text"));
        try testing.expectEqual("{\"value\":\"Lottery Won\"}", try elementCommand(&c, &session_id, memo, "/text"));
        try testing.expectEqual("{\"value\":\"Lottery Won Twice\"}", try elementCommand(&c, &session_id, memo, "/property/value"));
        try testing.expectEqual("{\"value\":\"\"}", try elementCommand(&c, &session_id, memo, "/property/innerText"));
    }

    // the same node keeps its reference
    try testing.expectEqual(msg, try findElement(&c, &session_id, "css selector", "#msg"));

    const box = try findElement(&c, &session_id, "css selector", "#box");
    try testing.expectEqual("{\"value\":\"1\"}", try elementCommand(&c, &session_id, box, "/attribute/data-x"));
    {
        const body = try elementCommand(&c, &session_id, box, "/rect");
        try testing.expect(std.mem.startsWith(u8, body, "{\"value\":{\"x\":"));
        try testing.expect(std.mem.find(u8, body, "\"width\":40") != null);
        try testing.expect(std.mem.find(u8, body, "\"height\":20") != null);
    }

    // a boolean attribute is "true", never its value
    const check = try findElement(&c, &session_id, "css selector", "#check");
    try testing.expectEqual("{\"value\":\"true\"}", try elementCommand(&c, &session_id, check, "/attribute/checked"));
    try testing.expectEqual("{\"value\":true}", try elementCommand(&c, &session_id, check, "/selected"));
    try testing.expectEqual("{\"value\":true}", try elementCommand(&c, &session_id, check, "/enabled"));
    try testing.expectEqual("{\"value\":false}", try elementCommand(&c, &session_id, msg, "/selected"));

    const off = try findElement(&c, &session_id, "css selector", "#off");
    try testing.expectEqual("{\"value\":false}", try elementCommand(&c, &session_id, off, "/enabled"));

    {
        const selected = try findElement(&c, &session_id, "css selector", "#opt_a");
        try testing.expectEqual("{\"value\":true}", try elementCommand(&c, &session_id, selected, "/selected"));
        const other = try findElement(&c, &session_id, "css selector", "#opt_b");
        try testing.expectEqual("{\"value\":false}", try elementCommand(&c, &session_id, other, "/selected"));
    }

    // the strategies no selector engine covers
    {
        const link = try findElement(&c, &session_id, "link text", "first link");
        try testing.expectEqual("{\"value\":\"first link\"}", try elementCommand(&c, &session_id, link, "/text"));

        const partial = try findElement(&c, &session_id, "partial link text", "second");
        try testing.expectEqual("{\"value\":\"second link\"}", try elementCommand(&c, &session_id, partial, "/text"));

        // tag names match whatever case they're asked in
        const res = try findElements(&c, &session_id, "tag name", "A");
        try testing.expectEqual(2, (try elementReferences(responseBody(res))).len);

        // a tag the Tag enum doesn't know takes the string-compare path
        const custom = try findElement(&c, &session_id, "tag name", "my-widget");
        try testing.expectEqual("{\"value\":\"custom\"}", try elementCommand(&c, &session_id, custom, "/text"));
    }
    {
        const first = try findElement(&c, &session_id, "xpath", "//p[@class='item']");
        try testing.expectEqual("{\"value\":\"hello\"}", try elementCommand(&c, &session_id, first, "/text"));
    }

    // scoped to an element: the two <p> inside #box, not the rest of the page
    {
        const path = try testing.arena_allocator.print("/element/{s}/elements", .{box});
        const res = responseBody(try sessionCommand(&c, "POST", &session_id, path, "{\"using\":\"css selector\",\"value\":\".item\"}"));
        const references = try elementReferences(res);
        try testing.expectEqual(2, references.len);
        try testing.expectEqual(msg, references[0]);
    }
    {
        const path = try testing.arena_allocator.print("/element/{s}/element", .{box});
        const res = responseBody(try sessionCommand(&c, "POST", &session_id, path, "{\"using\":\"tag name\",\"value\":\"p\"}"));
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, res, .{});
        try testing.expectEqual(msg, parsed.object.get("value").?.object.get(http_command.element_key).?.string);
    }

    // nothing is focused, so the active element is the body
    {
        const body = responseBody(try sessionCommand(&c, "GET", &session_id, "/element/active", ""));
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, body, .{});
        const active = parsed.object.get("value").?.object.get(http_command.element_key).?.string;
        try testing.expectEqual("{\"value\":\"body\"}", try elementCommand(&c, &session_id, active, "/name"));
    }

    // a reference to a node that's been taken out of the document
    {
        const handle = blk: {
            const body = responseBody(try sessionCommand(&c, "GET", &session_id, "/window", ""));
            break :blk try testing.arena_allocator.dupe(u8, body[10..46]);
        };

        var ws = try createTestClient();
        defer ws.deinit();
        var path_buf: [64]u8 = undefined;
        try ws.handshake(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
        try ws.bidiCommand(try testing.arena_allocator.print(
            \\{{"id":1,"method":"script.evaluate","params":{{"expression":"document.getElementById('msg').remove()","awaitPromise":false,"target":{{"context":"{s}"}}}}}}
        , .{handle}));
        try expectWebsocketContains(&ws, "\"type\":\"success\"");

        const path = try testing.arena_allocator.print("/element/{s}/text", .{msg});
        const res = try sessionCommand(&c, "GET", &session_id, path, "");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"stale element reference\"") != null);
    }
}

test "server: HTTP element input" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/input.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    const take_events = "var e = window.events.join(' '); window.events = []; return e;";

    const btn = try findElement(&c, &session_id, "css selector", "#btn");
    try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, btn, "/click", "{}")));
    try testing.expectEqual("{\"value\":\"focus@btn click@btn\"}", try executeSync(&c, &session_id, take_events, "[]"));
    // The pointer arrives before the press: no button is held yet.
    try testing.expectEqual("{\"value\":\"pointerover:-1:0@btn mouseover:0:0@btn\"}", try executeSync(&c, &session_id, "return window.over.join(' ');", "[]"));

    {
        const gone = try findElement(&c, &session_id, "css selector", "#gone");
        const res = try elementPost(&c, &session_id, gone, "/click", "{}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"element not interactable\"") != null);
    }

    // clear: focus, the edit's input and change, blur
    const name = try findElement(&c, &session_id, "css selector", "#name");
    try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, name, "/clear", "{}")));
    try testing.expectEqual("{\"value\":\"\"}", try elementCommand(&c, &session_id, name, "/property/value"));
    try testing.expectEqual("{\"value\":\"blur@btn focus@name input@name change@name blur@name\"}", try executeSync(&c, &session_id, take_events, "[]"));

    // already empty: nothing happens at all
    try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, name, "/clear", "{}")));
    try testing.expectEqual("{\"value\":\"\"}", try executeSync(&c, &session_id, take_events, "[]"));

    for ([_][]const u8{ "#ro", "#check" }) |selector| {
        const element = try findElement(&c, &session_id, "css selector", selector);
        const res = try elementPost(&c, &session_id, element, "/clear", "{}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"invalid element state\"") != null);
    }

    // a modifier stays down until it's typed again
    try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, name, "/value", "{\"text\":\"\\uE008a\\uE008b\"}")));
    try testing.expectEqual("{\"value\":\"Ab\"}", try elementCommand(&c, &session_id, name, "/property/value"));
    try testing.expectEqual(
        "{\"value\":\"focus@name keydown:S-Shift@name keydown:S-A@name input@name keydown:b@name input@name\"}",
        try executeSync(&c, &session_id, take_events, "[]"),
    );

    // focusing puts the caret at the end
    {
        const area = try findElement(&c, &session_id, "css selector", "#area");
        try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, area, "/value", "{\"text\":\"!\"}")));
        try testing.expectEqual("{\"value\":\"text!\"}", try elementCommand(&c, &session_id, area, "/property/value"));
    }

    {
        const plain = try findElement(&c, &session_id, "css selector", "#plain");
        const res = try elementPost(&c, &session_id, plain, "/value", "{\"text\":\"x\"}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"element not interactable\"") != null);
    }

    // an option is clicked by selecting it
    {
        _ = try executeSync(&c, &session_id, take_events, "[]");
        const opt_b = try findElement(&c, &session_id, "css selector", "#opt_b");
        try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, opt_b, "/click", "{}")));
        try testing.expectEqual("{\"value\":true}", try elementCommand(&c, &session_id, opt_b, "/selected"));
        const opt_a = try findElement(&c, &session_id, "css selector", "#opt_a");
        try testing.expectEqual("{\"value\":false}", try elementCommand(&c, &session_id, opt_a, "/selected"));
        try testing.expectEqual("{\"value\":\"change@area blur@area focus@pick click@opt_b input@pick change@pick\"}", try executeSync(&c, &session_id, take_events, "[]"));
    }

    // a click that navigates is answered once the new page has loaded
    {
        const next = try findElement(&c, &session_id, "css selector", "#next");
        try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, next, "/click", "{}")));
        try testing.expectEqual("{\"value\":\"webdriver elements\"}", responseBody(try sessionCommand(&c, "GET", &session_id, "/title", "")));
    }

    // and so is Enter in a form
    {
        try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));
        const q = try findElement(&c, &session_id, "css selector", "#q");
        try testing.expectEqual("{\"value\":null}", responseBody(try elementPost(&c, &session_id, q, "/value", "{\"text\":\"hi\\n\"}")));
        try testing.expectEqual(
            "{\"value\":\"http://127.0.0.1:9582/src/browser/tests/webdriver/elements.html?q=hi\"}",
            responseBody(try sessionCommand(&c, "GET", &session_id, "/url", "")),
        );
    }
}

fn elementPost(c: *TestClient, session_id: *const [36]u8, id: []const u8, suffix: []const u8, body: []const u8) ![]const u8 {
    const path = try testing.arena_allocator.print("/element/{s}{s}", .{ id, suffix });
    return sessionCommand(c, "POST", session_id, path, body);
}

test "server: HTTP execute script" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/elements.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    try testing.expectEqual(
        "{\"value\":{\"script\":30000,\"pageLoad\":300000,\"implicit\":0}}",
        responseBody(try sessionCommand(&c, "GET", &session_id, "/timeouts", "")),
    );

    // the script is a function body, so `arguments` is bound and `return` works
    try testing.expectEqual("{\"value\":5}", try executeSync(&c, &session_id, "return arguments[0] + arguments[1];", "[2,3]"));
    try testing.expectEqual("{\"value\":\"hi\"}", try executeSync(&c, &session_id, "return 'hi';", "[]"));
    try testing.expectEqual("{\"value\":true}", try executeSync(&c, &session_id, "return 1 < 2;", "[]"));

    // a whole number isn't 2e0, and what JSON can't hold is null
    try testing.expectEqual("{\"value\":2}", try executeSync(&c, &session_id, "return 2.0;", "[]"));
    try testing.expectEqual("{\"value\":1.5}", try executeSync(&c, &session_id, "return 1.5;", "[]"));
    try testing.expectEqual("{\"value\":null}", try executeSync(&c, &session_id, "return 0/0;", "[]"));

    // undefined, and a body that doesn't return at all
    try testing.expectEqual("{\"value\":null}", try executeSync(&c, &session_id, "return undefined;", "[]"));
    try testing.expectEqual("{\"value\":null}", try executeSync(&c, &session_id, "var x = 1;", "[]"));

    try testing.expectEqual(
        "{\"value\":{\"a\":1,\"b\":[true,null,\"x\"]}}",
        try executeSync(&c, &session_id, "return {a: 1, b: [true, null, 'x']};", "[]"),
    );

    // a function has no own enumerable properties, so it clones to {}
    try testing.expectEqual("{\"value\":{}}", try executeSync(&c, &session_id, "return function() {};", "[]"));

    // toJSON wins over the property walk
    try testing.expectEqual(
        "{\"value\":\"1970-01-01T00:00:00.000Z\"}",
        try executeSync(&c, &session_id, "return new Date(0);", "[]"),
    );

    // an element comes back as a reference, and goes back in as the node
    {
        const body = try executeSync(&c, &session_id, "return document.getElementById('msg');", "[]");
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, body, .{});
        const reference = parsed.object.get("value").?.object.get(http_command.element_key).?.string;

        // the same node the find endpoints hand out
        try testing.expectEqual(reference, try findElement(&c, &session_id, "css selector", "#msg"));
        try testing.expectEqual("{\"value\":\"hello\"}", try elementCommand(&c, &session_id, reference, "/text"));

        const args = try testing.arena_allocator.print("[{{\"" ++ http_command.element_key ++ "\":\"{s}\"}}]", .{reference});
        try testing.expectEqual("{\"value\":\"msg\"}", try executeSync(&c, &session_id, "return arguments[0].id;", args));
    }

    // a collection is an array of references, a non-element node is a bare {}
    {
        const body = try executeSync(&c, &session_id, "return document.querySelectorAll('.item');", "[]");
        try testing.expectEqual(2, (try elementReferences(body)).len);
        try testing.expectEqual("{\"value\":[{}]}", try executeSync(&c, &session_id, "return [document.getElementById('msg').firstChild];", "[]"));
    }

    // a reference nothing handed out
    {
        const res = try executeRaw(&c, &session_id, "sync", "return 1;", "[{\"" ++ http_command.element_key ++ "\":\"99\"}]");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"no such element\"") != null);
    }

    // a node in another document is stale, connected or not
    {
        const body = try executeSync(&c, &session_id, "return document.getElementById('child').contentDocument.getElementById('inner');", "[]");
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, body, .{});
        const reference = parsed.object.get("value").?.object.get(http_command.element_key).?.string;

        const path = try testing.arena_allocator.print("/element/{s}/text", .{reference});
        const res = try sessionCommand(&c, "GET", &session_id, path, "");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"stale element reference\"") != null);

        const args = try testing.arena_allocator.print("[{{\"" ++ http_command.element_key ++ "\":\"{s}\"}}]", .{reference});
        const arg_res = try executeRaw(&c, &session_id, "sync", "return 1;", args);
        try testing.expect(std.mem.find(u8, arg_res, "\"error\":\"stale element reference\"") != null);
    }

    // a throw fails the command; it isn't reported inside a successful result
    {
        const res = try executeRaw(&c, &session_id, "sync", "throw new Error('nope');", "[]");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 500 Internal Server Error\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "Error: nope") != null);
    }

    {
        const res = try executeRaw(&c, &session_id, "sync", "return (", "[]");
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "SyntaxError") != null);
    }

    // a cycle is an error, not a collapsed value like a RemoteValue's
    {
        const res = try executeRaw(&c, &session_id, "sync", "var a = {}; a.self = a; return a;", "[]");
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "circular reference") != null);
    }

    // a returned promise is resolved before we answer
    try testing.expectEqual("{\"value\":7}", try executeSync(&c, &session_id, "return Promise.resolve(7);", "[]"));
    try testing.expectEqual(
        "{\"value\":8}",
        try executeSync(&c, &session_id, "return new Promise(function(r) { setTimeout(function() { r(8); }, 5); });", "[]"),
    );
    {
        const res = try executeRaw(&c, &session_id, "sync", "return Promise.reject(new Error('late'));", "[]");
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "Error: late") != null);
    }

    // async: the callback is the last argument, and only its first call counts
    try testing.expectEqual("{\"value\":42}", try executeAsync(&c, &session_id, "arguments[0](42);", "[]"));
    try testing.expectEqual(
        "{\"value\":42}",
        try executeAsync(&c, &session_id, "var cb = arguments[arguments.length - 1]; cb(arguments[0] * 2);", "[21]"),
    );
    try testing.expectEqual(
        "{\"value\":\"late\"}",
        try executeAsync(&c, &session_id, "var cb = arguments[0]; setTimeout(function() { cb('late'); cb('again'); }, 5);", "[]"),
    );
    // what an async body returns is ignored
    try testing.expectEqual("{\"value\":null}", try executeAsync(&c, &session_id, "arguments[0](); return 9;", "[]"));

    // only the first call counts; the rest are a no-op on a settled promise
    try testing.expectEqual("{\"value\":1}", try executeAsync(&c, &session_id, "arguments[0](1); arguments[0](2);", "[]"));

    // The body is promise-called, so throwing rejects it and fails the
    // command even though the callback already ran -- and that failure must
    // not be a *second* answer on a connection we already handed back.
    {
        const res = try executeRaw(&c, &session_id, "async", "arguments[0](1); throw new Error('too late');", "[]");
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "Error: too late") != null);
    }
    try testing.expectEqual("{\"value\":2}", try executeSync(&c, &session_id, "return 2;", "[]"));

    // a throw before the callback still fails the command
    {
        const res = try executeRaw(&c, &session_id, "async", "throw new Error('early');", "[]");
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "Error: early") != null);
    }

    // a script that never completes is answered by the script timeout
    {
        try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/timeouts", "{\"script\":50}")));
        try testing.expectEqual(
            "{\"value\":{\"script\":50,\"pageLoad\":300000,\"implicit\":0}}",
            responseBody(try sessionCommand(&c, "GET", &session_id, "/timeouts", "")),
        );

        const res = try executeRaw(&c, &session_id, "async", "// never calls back", "[]");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 500 Internal Server Error\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"script timeout\"") != null);

        // a sync script whose promise never settles times out the same way
        const promise = try executeRaw(&c, &session_id, "sync", "return new Promise(function() {});", "[]");
        try testing.expect(std.mem.find(u8, promise, "\"error\":\"script timeout\"") != null);

        // A script that resolves AFTER it timed out: answering is not the
        // promise settling, so the Pending has to outlive its own answer.
        // Freeing it on the timeout leaves V8 holding our callbacks on a
        // live promise and the late resolve lands in freed memory -- which a
        // release build segfaults on, but the debug allocator here does not
        // trap, so this covers the path rather than proving the invariant.
        // selenium/http/demo.js in ../demo is what actually catches it.
        const late = try executeRaw(&c, &session_id, "async", "var cb = arguments[0]; setTimeout(function() { window.__late = true; cb('way late'); }, 150);", "[]");
        try testing.expect(std.mem.find(u8, late, "\"error\":\"script timeout\"") != null);
        // the assertion only means anything if the stale resolve actually ran
        var ran = false;
        for (0..200) |_| {
            if (std.mem.eql(u8, "{\"value\":true}", try executeSync(&c, &session_id, "return window.__late === true;", "[]"))) {
                ran = true;
                break;
            }
            lp.io.sleep(.fromMilliseconds(10), .awake) catch {};
        }
        try testing.expect(ran);
        try testing.expectEqual("{\"value\":\"alive\"}", try executeSync(&c, &session_id, "return 'alive';", "[]"));
    }

    // null turns the script timeout off
    {
        try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/timeouts", "{\"script\":null}")));
        try testing.expectEqual(
            "{\"value\":{\"script\":null,\"pageLoad\":300000,\"implicit\":0}}",
            responseBody(try sessionCommand(&c, "GET", &session_id, "/timeouts", "")),
        );
        try testing.expectEqual("{\"value\":1}", try executeSync(&c, &session_id, "return 1;", "[]"));
    }

    // Navigating out from under a running script answers it. The Pending
    // stays alive past that answer -- V8 still holds its callback -- until
    // the frame, and with it the context, is destroyed.
    {
        const handle = blk: {
            const body = responseBody(try sessionCommand(&c, "GET", &session_id, "/window", ""));
            break :blk try testing.arena_allocator.dupe(u8, body[10..46]);
        };

        var ws = try createTestClient();
        defer ws.deinit();
        var path_buf: [64]u8 = undefined;
        try ws.handshake(try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));

        // the script never calls back, so its connection parks
        var parked = try createTestClient();
        defer parked.deinit();
        try writeSessionCommand(&parked, "POST", &session_id, "/execute/async", "{\"script\":\"// never calls back\",\"args\":[]}");
        lp.io.sleep(.fromMilliseconds(50), .awake) catch {};

        try ws.bidiCommand(try testing.arena_allocator.print(
            \\{{"id":1,"method":"browsingContext.navigate","params":{{"context":"{s}","url":"about:blank","wait":"complete"}}}}
        , .{handle}));

        const res = try parked.httpRequest("");
        try testing.expect(std.mem.find(u8, res, "\"error\":\"javascript error\"") != null);
        try testing.expect(std.mem.find(u8, res, "document was unloaded") != null);
    }
}

// POST /execute/{sync,async}: the raw response, so a test can assert on an
// error too.
fn executeRaw(c: *TestClient, session_id: *const [36]u8, kind: []const u8, script: []const u8, args: []const u8) ![]const u8 {
    const arena = testing.arena_allocator;
    const quoted = try std.json.Stringify.valueAlloc(arena, script, .{});
    const body = try arena.print("{{\"script\":{s},\"args\":{s}}}", .{ quoted, args });
    const path = try arena.print("/execute/{s}", .{kind});
    return sessionCommand(c, "POST", session_id, path, body);
}

fn executeSync(c: *TestClient, session_id: *const [36]u8, script: []const u8, args: []const u8) ![]const u8 {
    return responseBody(try executeRaw(c, session_id, "sync", script, args));
}

fn executeAsync(c: *TestClient, session_id: *const [36]u8, script: []const u8, args: []const u8) ![]const u8 {
    return responseBody(try executeRaw(c, session_id, "async", script, args));
}

fn findElement(c: *TestClient, session_id: *const [36]u8, using: []const u8, value: []const u8) ![]const u8 {
    const body = try testing.arena_allocator.print("{{\"using\":\"{s}\",\"value\":\"{s}\"}}", .{ using, value });
    const res = responseBody(try sessionCommand(c, "POST", session_id, "/element", body));
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, res, .{});
    const reference = parsed.object.get("value").?.object;
    return reference.get(http_command.element_key).?.string;
}

// The raw response, so a test can assert on an error too.
fn findElements(c: *TestClient, session_id: *const [36]u8, using: []const u8, value: []const u8) ![]const u8 {
    const body = try testing.arena_allocator.print("{{\"using\":\"{s}\",\"value\":\"{s}\"}}", .{ using, value });
    return sessionCommand(c, "POST", session_id, "/elements", body);
}

fn elementReferences(body: []const u8) ![]const []const u8 {
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, body, .{});
    const values = parsed.object.get("value").?.array;
    const references = try testing.arena_allocator.alloc([]const u8, values.items.len);
    for (values.items, references) |value, *reference| {
        reference.* = value.object.get(http_command.element_key).?.string;
    }
    return references;
}

fn shadowFind(c: *TestClient, session_id: *const [36]u8, root: []const u8, suffix: []const u8, using: []const u8, value: []const u8) ![]const u8 {
    const path = try testing.arena_allocator.print("/shadow/{s}{s}", .{ root, suffix });
    const body = try testing.arena_allocator.print("{{\"using\":\"{s}\",\"value\":\"{s}\"}}", .{ using, value });
    return responseBody(try sessionCommand(c, "POST", session_id, path, body));
}

// The id out of a {"value": {"shadow-6066-…": id}} body.
fn shadowRootReference(body: anyerror![]const u8) ![]const u8 {
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, try body, .{});
    return parsed.object.get("value").?.object.get(http_command.shadow_key).?.string;
}

fn elementCommand(c: *TestClient, session_id: *const [36]u8, id: []const u8, suffix: []const u8) ![]const u8 {
    const path = try testing.arena_allocator.print("/element/{s}{s}", .{ id, suffix });
    return responseBody(try sessionCommand(c, "GET", session_id, path, ""));
}

fn responseBody(res: []const u8) []const u8 {
    return res[std.mem.find(u8, res, "\r\n\r\n").? + 4 ..];
}

fn expectWebsocketContains(ws: *TestClient, expected: []const u8) !void {
    const msg = try ws.readWebsocketMessage() orelse return error.NoMessage;
    defer if (msg.cleanup_fragment) ws.reader.cleanup();
    if (std.mem.find(u8, msg.data, expected) == null) {
        std.debug.print("expected {s} in {s}\n", .{ expected, msg.data });
        return error.UnexpectedMessage;
    }
}

test "server: HTTP cookies" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    {
        const res = try sessionCommand(&c, "POST", &session_id, "/cookie", "{\"cookie\":{\"name\":\"a\",\"value\":\"1\"}}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"invalid cookie domain\"") != null);
    }

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/elements.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/cookie", "{\"cookie\":{\"name\":\"a\",\"value\":\"1\",\"secure\":false}}")));
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/cookie", "{\"cookie\":{\"name\":\"b\",\"value\":\"2\",\"domain\":\"127.0.0.1\",\"httpOnly\":true,\"expiry\":4102444800,\"sameSite\":\"Strict\"}}")));
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/cookie", "{\"cookie\":{\"name\":\"c\",\"value\":\"3\",\"path\":\"/elsewhere\"}}")));
    {
        const res = try sessionCommand(&c, "POST", &session_id, "/cookie", "{\"cookie\":{\"name\":\"d\",\"value\":\"4\",\"domain\":\"example.com\"}}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"invalid cookie domain\"") != null);
    }
    {
        const res = try sessionCommand(&c, "POST", &session_id, "/cookie", "{\"cookie\":{\"name\":\"d\",\"value\":\"4\",\"sameSite\":\"None\"}}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 500 Internal Server Error\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"unable to set cookie\"") != null);
    }

    // c's path doesn't cover the document, so it isn't the document's
    const a_json = "{\"name\":\"a\",\"value\":\"1\",\"path\":\"/\",\"domain\":\"127.0.0.1\",\"secure\":false,\"httpOnly\":false,\"sameSite\":\"Lax\"}";
    const b_json = "{\"name\":\"b\",\"value\":\"2\",\"path\":\"/\",\"domain\":\"127.0.0.1\",\"secure\":false,\"httpOnly\":true,\"expiry\":4102444800,\"sameSite\":\"Strict\"}";
    try testing.expectEqual("{\"value\":[" ++ a_json ++ "," ++ b_json ++ "]}", responseBody(try sessionCommand(&c, "GET", &session_id, "/cookie", "")));
    try testing.expectEqual("{\"value\":" ++ b_json ++ "}", responseBody(try sessionCommand(&c, "GET", &session_id, "/cookie/b", "")));
    for ([_][]const u8{ "/cookie/c", "/cookie/nope" }) |path| {
        const res = try sessionCommand(&c, "GET", &session_id, path, "");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.find(u8, res, "\"error\":\"no such cookie\"") != null);
    }

    // the page sees them, bar the HttpOnly one
    try testing.expectEqual("{\"value\":\"a=1\"}", try executeSync(&c, &session_id, "return document.cookie", "[]"));

    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "DELETE", &session_id, "/cookie/a", "")));
    try testing.expectEqual("{\"value\":[" ++ b_json ++ "]}", responseBody(try sessionCommand(&c, "GET", &session_id, "/cookie", "")));
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "DELETE", &session_id, "/cookie", "")));
    try testing.expectEqual("{\"value\":[]}", responseBody(try sessionCommand(&c, "GET", &session_id, "/cookie", "")));
}

test "server: HTTP window rect" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var c = try createTestClient();
    defer c.deinit();

    try testing.expectEqual("{\"value\":{\"x\":0,\"y\":0,\"width\":1920,\"height\":1080}}", responseBody(try sessionCommand(&c, "GET", &session_id, "/window/rect", "")));

    const url = "http://127.0.0.1:9582/src/browser/tests/webdriver/elements.html";
    try testing.expectEqual("{\"value\":null}", responseBody(try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"" ++ url ++ "\"}")));

    const small = "{\"value\":{\"x\":0,\"y\":0,\"width\":375,\"height\":812}}";
    try testing.expectEqual(small, responseBody(try sessionCommand(&c, "POST", &session_id, "/window/rect", "{\"x\":10,\"y\":10,\"width\":375,\"height\":812}")));
    try testing.expectEqual("{\"value\":\"375x812\"}", try executeSync(&c, &session_id, "return innerWidth + 'x' + innerHeight", "[]"));

    // a partial update keeps the rest
    try testing.expectEqual("{\"value\":{\"x\":0,\"y\":0,\"width\":400,\"height\":812}}", responseBody(try sessionCommand(&c, "POST", &session_id, "/window/rect", "{\"width\":400}")));

    for ([_][]const u8{ "/window/maximize", "/window/minimize", "/window/fullscreen" }) |path| {
        try testing.expectEqual("{\"value\":{\"x\":0,\"y\":0,\"width\":400,\"height\":812}}", responseBody(try sessionCommand(&c, "POST", &session_id, path, "{}")));
    }

    const res = try sessionCommand(&c, "POST", &session_id, "/window/rect", "{\"width\":1.5}");
    try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 400 Bad Request\r\n"));
}

test "server: HTTP command errors" {
    {
        var c = try createTestClient();
        defer c.deinit();
        const res = try sessionCommand(&c, "POST", "00000000-0000-4000-8000-000000000000", "/url", "{}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"invalid session id\",\"message\":\"no such session\",\"stacktrace\":\"\"}}"));
    }

    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    errdefer deleteHTTPSession(&session_id, true) catch {};

    // routing errors are the loop's, in W3C form. A known path with the wrong
    // method is an unknown command like any other.
    {
        var c = try createTestClient();
        defer c.deinit();
        var request_buf: [128]u8 = undefined;
        const res = try c.httpRequest(try std.mem.print(&request_buf, "DELETE /session/{s}/url HTTP/1.1\r\n\r\n", .{&session_id}));
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"unknown command\",\"message\":\"unknown command\",\"stacktrace\":\"\"}}"));
    }
    {
        var c = try createTestClient();
        defer c.deinit();
        const res = try sessionCommand(&c, "POST", &session_id, "/nope", "{}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"unknown command\",\"message\":\"unknown command\",\"stacktrace\":\"\"}}"));
    }

    // dialogs never block, so no user prompt is ever open
    for ([_][3][]const u8{
        .{ "POST", "/alert/dismiss", "{}" },
        .{ "POST", "/alert/accept", "{}" },
        .{ "GET", "/alert/text", "" },
        .{ "POST", "/alert/text", "{\"text\":\"hi\"}" },
    }) |command| {
        var c = try createTestClient();
        defer c.deinit();
        const res = try sessionCommand(&c, command[0], &session_id, command[1], command[2]);
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"no such alert\",\"message\":\"no user prompt is open\",\"stacktrace\":\"\"}}"));
    }

    // a slow page keeps the navigate parked on the worker
    var slow = try createTestClient();
    defer slow.deinit();
    try writeSessionCommand(&slow, "POST", &session_id, "/url", "{\"url\":\"http://127.0.0.1:9582/src/browser/tests/hi.html?delay_ms=500\"}");
    lp.io.sleep(.fromMilliseconds(50), .awake) catch {};

    // one command at a time
    {
        var c = try createTestClient();
        defer c.deinit();
        const res = try sessionCommand(&c, "POST", &session_id, "/url", "{\"url\":\"about:blank\"}");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 500 Internal Server Error\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"unknown error\",\"message\":\"a command is already in progress\",\"stacktrace\":\"\"}}"));
    }

    // ending the session answers the parked command
    try deleteHTTPSession(&session_id, true);
    const res = try slow.httpRequest("");
    try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
    try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"invalid session id\",\"message\":\"session ended\",\"stacktrace\":\"\"}}"));
}

fn sessionCommand(c: *TestClient, method: []const u8, session_id: *const [36]u8, command: []const u8, body: []const u8) ![]const u8 {
    try writeSessionCommand(c, method, session_id, command, body);
    return c.httpRequest("");
}

fn writeSessionCommand(c: *TestClient, method: []const u8, session_id: *const [36]u8, command: []const u8, body: []const u8) !void {
    var head_buf: [128]u8 = undefined;
    try sys_net.writeAll(c.socket, try std.mem.print(&head_buf, "{s} /session/{s}{s} HTTP/1.1\r\nContent-Length: {d}\r\n\r\n", .{ method, session_id, command, body.len }));
    try sys_net.writeAll(c.socket, body);
}

// POST /session; asserts the response and whether it advertised a websocket
fn createHTTPSession(body: []const u8, expect_ws_url: bool) ![36]u8 {
    const session = try postHTTPSession(body);
    const id: []const u8 = &session.id;
    const capabilities = session.capabilities;
    try testing.expectEqual(false, capabilities.get("acceptInsecureCerts").?.bool);
    if (expect_ws_url) {
        const ws_url = capabilities.get("webSocketUrl").?.string;
        const expected = try testing.arena_allocator.print("ws://127.0.0.1:{d}/session/", .{testing.test_cdp_port});
        try testing.expectEqual(expected, ws_url[0 .. ws_url.len - 36]);
        try testing.expectEqual(id, ws_url[ws_url.len - 36 ..]);
    } else {
        try testing.expectEqual(null, capabilities.get("webSocketUrl"));
    }
    return session.id;
}

const PostedSession = struct {
    id: [36]u8,
    capabilities: std.json.ObjectMap,
};

// POST /session; asserts it succeeded. The capabilities live in the test arena.
fn postHTTPSession(body: []const u8) !PostedSession {
    var c = try createTestClient();
    defer c.deinit();

    const res = try c.httpRequest(try testing.arena_allocator.print("POST /session HTTP/1.1\r\n" ++
        "Content-Type: application/json;charset=UTF-8\r\n" ++
        "Content-Length: {d}\r\n\r\n{s}", .{ body.len, body }));
    try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));

    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, testing.arena_allocator, responseBody(res), .{});
    const value = parsed.object.get("value").?.object;
    const id = value.get("sessionId").?.string;
    try testing.expectEqual(36, id.len);

    const capabilities = value.get("capabilities").?.object;
    try testing.expectEqual("Lightpanda", capabilities.get("browserName").?.string);
    return .{ .id = id[0..36].*, .capabilities = capabilities };
}

fn deleteHTTPSession(session_id: *const [36]u8, expect_live: bool) !void {
    var c = try createTestClient();
    defer c.deinit();
    var request_buf: [128]u8 = undefined;
    const res = try c.httpRequest(try std.mem.print(&request_buf, "DELETE /session/{s} HTTP/1.1\r\nContent-Length: 0\r\n\r\n", .{session_id}));
    if (expect_live) {
        try testing.expectEqual("HTTP/1.1 200 OK\r\n" ++
            "Content-Length: 14\r\n" ++
            "Content-Type: application/json; charset=UTF-8\r\n\r\n" ++
            "{\"value\":null}", res);
    } else {
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 404 Not Found\r\n"));
        try testing.expect(std.mem.endsWith(u8, res, "{\"value\":{\"error\":\"invalid session id\",\"message\":\"no such session\",\"stacktrace\":\"\"}}"));
    }
}

test "server: protocol gate" {
    // The test server serves both; --protocol picks which a real server does.
    const protocols = &testing.test_cdp_server.?.protocols;
    defer protocols.* = .{ .cdp = true, .webdriver = true };

    protocols.* = .{ .cdp = true };
    try assertHTTPError(404, "Not found", "GET /status HTTP/1.1\r\n\r\n");
    try assertHTTPError(404, "Not found", "POST /session HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}");
    try assertHTTPError(404, "Not found", "DELETE /session/x HTTP/1.1\r\nContent-Length: 0\r\n\r\n");
    try assertHTTPError(404, "Not found", "GET /session HTTP/1.1\r\n" ++
        "Connection: upgrade\r\nUpgrade: websocket\r\nsec-websocket-version:13\r\nsec-websocket-key: k\r\n\r\n");
    {
        var c = try createTestClient();
        defer c.deinit();
        const res = try c.httpRequest("GET /json/version HTTP/1.1\r\n\r\n");
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));
    }

    protocols.* = .{ .webdriver = true };
    try assertHTTPError(404, "Not found", "GET /json/version HTTP/1.1\r\n\r\n");
    try assertHTTPError(404, "Not found", "GET /json/list HTTP/1.1\r\n\r\n");
    try assertHTTPError(404, "Not found", "GET / HTTP/1.1\r\n" ++
        "Connection: upgrade\r\nUpgrade: websocket\r\nsec-websocket-version:13\r\nsec-websocket-key: k\r\n\r\n");
    {
        var c = try createTestClient();
        defer c.deinit();
        const res = try c.httpRequest("GET /status HTTP/1.1\r\n\r\n");
        try testing.expectEqual("HTTP/1.1 200 OK\r\n" ++
            "Content-Length: 37\r\n" ++
            "Content-Type: application/json; charset=UTF-8\r\n\r\n" ++
            "{\"value\":{\"ready\":true,\"message\":\"\"}}", res);
    }
    {
        // /metrics is protocol-neutral
        var c = try createTestClient();
        defer c.deinit();
        const res = try c.httpRequestAlloc("GET /metrics HTTP/1.1\r\n\r\n");
        defer testing.allocator.free(res);
        try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));
    }
}

test "Client: http valid handshake" {
    var c = try createTestClient();
    defer c.deinit();

    // No Origin (i.e. not a browser) and a Host we're reachable at: what
    // every CDP driver sends.
    const request =
        "GET /   HTTP/1.1\r\n" ++
        "Host: 127.0.0.1:9583\r\n" ++
        "Connection: upgrade\r\n" ++
        "Upgrade: websocket\r\n" ++
        "sec-websocket-version:13\r\n" ++
        "sec-websocket-key: this is my key\r\n" ++
        "Custom:  Header-Value\r\n\r\n";

    const res = try c.httpRequest(request);
    try testing.expectEqual("HTTP/1.1 101 Switching Protocols\r\n" ++
        "Upgrade: websocket\r\n" ++
        "Connection: upgrade\r\n" ++
        "Sec-Websocket-Accept: flzHu2DevQ2dSCSVqKSii5e9C2o=\r\n\r\n", res);
}

// A frame larger than WS_READ_BUDGET takes the loop more than one turn to
// assemble; the body isn't JSON, so the worker answers with a protocol error
// once it has the whole thing.
test "Client: websocket message larger than the read budget" {
    const payload_len = WS_READ_BUDGET + WS_READ_BUDGET / 2;
    const frame = try testing.allocator.alloc(u8, 14 + payload_len);
    defer testing.allocator.free(frame);

    frame[0] = 129; // fin | text
    frame[1] = 255; // masked | 127: 8-byte length follows
    std.mem.writeInt(u64, frame[2..10], payload_len, .big);
    @memset(frame[10..14], 0); // mask
    @memset(frame[14..], 'x');

    try assertWebSocketError(1002, frame);
}

test "Client: read invalid websocket message" {
    // 131 = 128 (fin) | 3  where 3 isn't a valid type
    try assertWebSocketError(
        1002,
        &.{ 131, 128, 'm', 'a', 's', 'k' },
    );

    for ([_]u8{ 16, 32, 64 }) |rsv| {
        // none of the reserve flags should be set
        try assertWebSocketError(
            1002,
            &.{ rsv, 128, 'm', 'a', 's', 'k' },
        );

        // as a bitmask
        try assertWebSocketError(
            1002,
            &.{ rsv + 4, 128, 'm', 'a', 's', 'k' },
        );
    }

    // client->server messages must be masked
    try assertWebSocketError(
        1002,
        &.{ 129, 1, 'a' },
    );

    // control types (ping/ping/close) can't be > 125 bytes
    for ([_]u8{ 136, 137, 138 }) |op| {
        try assertWebSocketError(
            1002,
            &.{ op, 254, 1, 1 },
        );
    }

    {
        testing.expectLog(&.{.cdp});
        // length of message is 0, 0, 0, 0, 0, 16, 0, 1 i.e: 1024 * 1024 + 1
        try assertWebSocketError(1009, &.{ 129, 255, 0, 0, 0, 0, 0, 16, 0, 1, 'm', 'a', 's', 'k' });
    }

    // continuation type message must come after a normal message
    // even when not a fin frame
    try assertWebSocketError(
        1002,
        &.{ 0, 129, 'm', 'a', 's', 'k', 'd' },
    );

    // continuation type message must come after a normal message
    // even as a fin frame
    try assertWebSocketError(
        1002,
        &.{ 128, 129, 'm', 'a', 's', 'k', 'd' },
    );

    // text (non-fin) - text (non-fin)
    try assertWebSocketError(
        1002,
        &.{ 1, 129, 'm', 'a', 's', 'k', 'd', 1, 128, 'k', 's', 'a', 'm' },
    );

    // text (non-fin) - text (fin) should always been continuation after non-fin
    try assertWebSocketError(
        1002,
        &.{ 1, 129, 'm', 'a', 's', 'k', 'd', 129, 128, 'k', 's', 'a', 'm' },
    );

    // close must be fin
    try assertWebSocketError(
        1002,
        &.{
            8, 129, 'm', 'a', 's', 'k', 'd',
        },
    );

    // ping must be fin
    try assertWebSocketError(
        1002,
        &.{
            9, 129, 'm', 'a', 's', 'k', 'd',
        },
    );

    // pong must be fin
    try assertWebSocketError(
        1002,
        &.{
            10, 129, 'm', 'a', 's', 'k', 'd',
        },
    );
}

test "Client: ping reply" {
    try assertWebSocketMessage(
        // fin | pong, len
        &.{ 138, 0 },

        // fin | ping, masked | len, 4-byte mask
        &.{ 137, 128, 0, 0, 0, 0 },
    );

    try assertWebSocketMessage(
        // fin | pong, len, payload
        &.{ 138, 5, 100, 96, 97, 109, 104 },

        // fin | ping, masked | len, 4-byte mask, 5 byte payload
        &.{ 137, 133, 0, 5, 7, 10, 100, 101, 102, 103, 104 },
    );
}

test "Client: close message" {
    try assertWebSocketMessage(
        // fin | close, len, close code (normal)
        &.{ 136, 2, 3, 232 },

        // fin | close, masked | len, 4-byte mask
        &.{ 136, 128, 0, 0, 0, 0 },
    );
}

test "server: 404" {
    var c = try createTestClient();
    defer c.deinit();

    const res = try c.httpRequest("GET /unknown HTTP/1.1\r\n\r\n");
    try testing.expectEqual("HTTP/1.1 404 \r\n" ++
        "Connection: Close\r\n" ++
        "Content-Length: 9\r\n\r\n" ++
        "Not found", res);
}

test "server: get /json/version" {
    {
        // twice on the same connection
        var c = try createTestClient();
        defer c.deinit();

        const res1 = try c.httpRequest("GET /json/version HTTP/1.1\r\n\r\n");
        try testing.expect(std.mem.startsWith(u8, res1, "HTTP/1.1 200 OK\r\n"));
        try testing.expect(std.mem.find(u8, res1, "\"Browser\": \"Lightpanda/") != null);
        try testing.expect(std.mem.find(u8, res1, "\"Protocol-Version\": \"1.3\"") != null);
        const ws_url = try testing.arena_allocator.print("\"webSocketDebuggerUrl\": \"ws://127.0.0.1:{d}/\"", .{testing.test_cdp_port});
        try testing.expect(std.mem.find(u8, res1, ws_url) != null);
    }

    {
        // again on a new connection
        var c = try createTestClient();
        defer c.deinit();

        const res1 = try c.httpRequest("GET /json/version HTTP/1.1\r\n\r\n");
        try testing.expect(std.mem.startsWith(u8, res1, "HTTP/1.1 200 OK\r\n"));
        try testing.expect(std.mem.find(u8, res1, "\"Browser\": \"Lightpanda/") != null);
    }
}

test "server: get /json/protocol" {
    var c = try createTestClient();
    defer c.deinit();

    const res = try c.httpRequestAlloc("GET /json/protocol HTTP/1.1\r\n\r\n");
    defer testing.allocator.free(res);

    try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));
    try testing.expect(std.mem.find(u8, res, "Content-Type: application/json") != null);

    const body_start = std.mem.find(u8, res, "\r\n\r\n").? + 4;
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, res[body_start..], .{});
    defer parsed.deinit();

    const domains = parsed.value.object.get("domains").?.array;
    try testing.expectEqual(22, domains.items.len);

    var found_dom = false;
    var found_lp = false;
    for (domains.items) |domain| {
        const name = domain.object.get("domain").?.string;
        if (std.mem.eql(u8, name, "DOM")) found_dom = true;
        if (std.mem.eql(u8, name, "LP")) found_lp = true;
    }
    try testing.expect(found_dom);
    try testing.expect(found_lp);
}

test "server: get /metrics" {
    var c = try createTestClient();
    defer c.deinit();

    const res = try c.httpRequest("GET /metrics HTTP/1.1\r\n\r\n");
    try testing.expect(std.mem.startsWith(u8, res, "HTTP/1.1 200 OK\r\n"));
    try testing.expect(std.mem.find(u8, res, "Content-Type: text/plain; version=0.0.4") != null);
    try testing.expect(std.mem.find(u8, res, "build_info{version=") != null);
    try testing.expect(std.mem.find(u8, res, "# TYPE serve_http_requests_total counter") != null);
    try testing.expect(std.mem.find(u8, res, "# TYPE serve_connections_total counter") != null);
}

fn discardBidiMessage(c: *TestClient) !void {
    const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
    if (msg.cleanup_fragment) {
        c.reader.cleanup();
    }
}

fn assertBidiEvent(c: *TestClient, method: []const u8, context: []const u8, url: []const u8) !void {
    const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
    defer if (msg.cleanup_fragment) {
        c.reader.cleanup();
    };

    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{});
    defer parsed.deinit();
    const obj = parsed.value.object;
    try testing.expectEqual("event", obj.get("type").?.string);
    try testing.expectEqual(method, obj.get("method").?.string);

    const p = obj.get("params").?.object;
    try testing.expectEqual(context, p.get("context").?.string);
    try testing.expectEqual(url, p.get("url").?.string);
    try testing.expectEqual(36, p.get("navigation").?.string.len);
}

fn assertBidiMessage(c: *TestClient, expected: anytype) !void {
    const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
    defer if (msg.cleanup_fragment) {
        c.reader.cleanup();
    };

    try testing.expectEqual(.text, msg.type);
    try testing.expectJson(expected, msg.data);
}

fn assertHTTPError(
    comptime expected_status: u16,
    comptime expected_body: []const u8,
    input: []const u8,
) !void {
    var c = try createTestClient();
    defer c.deinit();

    const res = try c.httpRequest(input);
    const expected_response = std.fmt.comptimePrint(
        "HTTP/1.1 {d} \r\nConnection: Close\r\nContent-Length: {d}\r\n\r\n{s}",
        .{ expected_status, expected_body.len, expected_body },
    );

    try testing.expectEqual(expected_response, res);
}

fn assertWebSocketError(close_code: u16, input: []const u8) !void {
    var c = try createTestClient();
    defer c.deinit();

    try c.handshake("/");
    try sys_net.writeAll(c.socket, input);

    const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
    defer if (msg.cleanup_fragment) {
        c.reader.cleanup();
    };

    try testing.expectEqual(.close, msg.type);
    try testing.expectEqual(2, msg.data.len);
    const code = std.mem.readInt(u16, msg.data[0..2], .big);
    try testing.expectEqual(close_code, code);
}

fn assertWebSocketMessage(expected: []const u8, input: []const u8) !void {
    var c = try createTestClient();
    defer c.deinit();

    try c.handshake("/");
    try sys_net.writeAll(c.socket, input);

    const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
    defer if (msg.cleanup_fragment) {
        c.reader.cleanup();
    };

    const actual = c.reader.buf[0 .. msg.data.len + 2];
    try testing.expectEqualSlices(u8, expected, actual);
}

const MockCDP = struct {
    messages: std.ArrayList([]const u8) = .empty,

    allocator: Allocator = testing.allocator,

    fn init(_: Allocator, client: anytype) MockCDP {
        _ = client;
        return .{};
    }

    fn deinit(self: *MockCDP) void {
        const allocator = self.allocator;
        for (self.messages.items) |msg| {
            allocator.free(msg);
        }
        self.messages.deinit(allocator);
    }

    fn handleMessage(self: *MockCDP, message: []const u8) bool {
        const owned = self.allocator.dupe(u8, message) catch unreachable;
        self.messages.append(self.allocator, owned) catch unreachable;
        return true;
    }
};

fn createTestClient() !TestClient {
    const address: sys_net.IpAddress = .{ .ip4 = .loopback(testing.test_cdp_port) };
    const socket = try sys_net.connect(&address);

    const timeout = std.mem.toBytes(posix.timeval{
        .sec = 10,
        .usec = 0,
    });
    try posix.setsockopt(socket, posix.SOL.SOCKET, posix.SO.RCVTIMEO, &timeout);
    try posix.setsockopt(socket, posix.SOL.SOCKET, posix.SO.SNDTIMEO, &timeout);
    if (@hasDecl(posix.TCP, "NODELAY")) {
        try posix.setsockopt(socket, posix.IPPROTO.TCP, posix.TCP.NODELAY, &std.mem.toBytes(@as(c_int, 1)));
    }
    return .{
        .socket = socket,
        .reader = .{
            .max_message_size = 1024,
            .allocator = testing.allocator,
            .buf = try testing.allocator.alloc(u8, 1024 * 16),
        },
    };
}

const TestClient = struct {
    socket: posix.socket_t,
    buf: [8192 * 2]u8 = undefined,
    reader: WS.ReaderNoMask,

    fn deinit(self: *TestClient) void {
        sys_net.close(self.socket);
        self.reader.deinit();
    }

    fn httpRequest(self: *TestClient, req: []const u8) ![]const u8 {
        try sys_net.writeAll(self.socket, req);

        var pos: usize = 0;
        var total_length: ?usize = null;
        while (true) {
            const n = try posix.read(self.socket, self.buf[pos..]);
            if (n == 0) {
                return if (pos == self.buf.len) error.MessageTooLarge else error.NoMoreData;
            }
            pos += n;
            const response = self.buf[0..pos];
            if (total_length == null) {
                total_length = try responseLength(response) orelse continue;
            }

            if (total_length) |tl| {
                if (pos == tl) {
                    return response;
                }
                if (pos > tl) {
                    return error.DataExceedsContentLength;
                }
            }
        }
    }

    // Reads until the server closes the connection, for responses larger
    // than buf (e.g. /json/protocol).
    fn httpRequestAlloc(self: *TestClient, req: []const u8) ![]const u8 {
        try sys_net.writeAll(self.socket, req);

        var response: std.ArrayList(u8) = .empty;
        defer response.deinit(testing.allocator);
        var total_length: ?usize = null;
        while (true) {
            const n = try posix.read(self.socket, &self.buf);
            if (n == 0) {
                return error.NoMoreData;
            }
            try response.appendSlice(testing.allocator, self.buf[0..n]);
            if (total_length == null) {
                total_length = try responseLength(response.items) orelse continue;
            }
            if (response.items.len >= total_length.?) {
                return response.toOwnedSlice(testing.allocator);
            }
        }
    }

    // Header + Content-Length once the header block is complete, else null.
    // The server keeps HTTP/1.1 connections open, so EOF never marks the end
    // of a response.
    fn responseLength(response: []const u8) !?usize {
        const header_end = std.mem.find(u8, response, "\r\n\r\n") orelse return null;
        const header = response[0 .. header_end + 4];

        const cl_header = "Content-Length: ";
        const start = (std.mem.find(u8, header, cl_header) orelse return header.len) + cl_header.len;
        const end = std.mem.findScalarPos(u8, header, start, '\r') orelse {
            return error.InvalidContentLength;
        };
        const cl = std.fmt.parseInt(usize, header[start..end], 10) catch {
            return error.InvalidContentLength;
        };
        return cl + header.len;
    }

    fn upgradeRequest(self: *TestClient, path: []const u8) ![]const u8 {
        var request_buf: [256]u8 = undefined;
        const request = try std.mem.print(&request_buf, "GET {s}   HTTP/1.1\r\n" ++
            "Connection: upgrade\r\n" ++
            "Upgrade: websocket\r\n" ++
            "sec-websocket-version:13\r\n" ++
            "sec-websocket-key: this is my key\r\n" ++
            "Custom:  Header-Value\r\n\r\n", .{path});
        return self.httpRequest(request);
    }

    fn handshake(self: *TestClient, path: []const u8) !void {
        const res = try self.upgradeRequest(path);
        try testing.expectEqual("HTTP/1.1 101 Switching Protocols\r\n" ++
            "Upgrade: websocket\r\n" ++
            "Connection: upgrade\r\n" ++
            "Sec-Websocket-Accept: flzHu2DevQ2dSCSVqKSii5e9C2o=\r\n\r\n", res);
    }

    // client->server frames must be masked; a zero mask leaves the payload
    // bytes unchanged.
    fn bidiCommand(self: *TestClient, payload: []const u8) !void {
        var frame: [1024]u8 = undefined;
        frame[0] = 129; // fin | text
        var header_len: usize = 2;
        if (payload.len <= 125) {
            frame[1] = 128 | @as(u8, @intCast(payload.len));
        } else {
            frame[1] = 128 | 126;
            std.mem.writeInt(u16, frame[2..4], @intCast(payload.len), .big);
            header_len = 4;
        }
        @memset(frame[header_len..][0..4], 0);
        @memcpy(frame[header_len + 4 ..][0..payload.len], payload);
        try sys_net.writeAll(self.socket, frame[0 .. header_len + 4 + payload.len]);
    }

    fn readWebsocketMessage(self: *TestClient) !?WS.Message {
        while (true) {
            // two frames can arrive in one read; drain buffered ones first
            if (try self.reader.next()) |msg| {
                return msg;
            }
            const n = try posix.read(self.socket, self.reader.readBuf());
            if (n == 0) {
                return error.Closed;
            }
            self.reader.len += n;
        }
    }
};

// A server of our own, bound to an ephemeral port and never run(): these
// tests drive its handlers by hand to reproduce what one event batch does.
// The real test server is shared and can't be torn down.
const LoopTest = struct {
    server: *Server,
    address: sys_net.IpAddress,
    // The listener's path, for a server on a Unix socket.
    unix_path: ?[:0]const u8 = null,

    fn init() !LoopTest {
        const server = try initServer(.{ .ip = .{ .ip4 = .loopback(0) } });
        return .{ .server = server, .address = try sys_net.boundAddress(server.listener) };
    }

    // A server on the Unix socket at `path`.
    fn initUnix(path: [:0]const u8) !LoopTest {
        return .{ .server = try initServer(.{ .unix = path }), .address = undefined, .unix_path = path };
    }

    fn initServer(address: Address) !*Server {
        const server = try Server.init(testing.test_app, address);
        errdefer server.deinit();
        server.protocols = .{ .cdp = true, .webdriver = true };
        // run() does this; runOnce() on its own would never see an accept
        try server.io_engine.monitorListener(server.listener);
        return server;
    }

    fn deinit(self: *LoopTest) void {
        if (self.server.worker_pool.live != 0) {
            // a failed test left a worker running: stop it, or deinit waits on it forever
            self.server.shutdown();
            while (self.server.runOnce()) {}
        }
        self.server.deinit();
    }

    // One turn of the loop that never blocks: a wakeup that doesn't come
    // fails the test instead of hanging it.
    fn turn(self: *LoopTest) void {
        self.server.io_engine.signal();
        _ = self.server.runOnce();
    }

    // Runs the loop until `fd` is readable: replies and close frames come
    // from the worker while the loop keeps feeding it.
    fn runUntilReadable(self: *LoopTest, fd: posix.socket_t) !void {
        for (0..2000) |_| {
            self.turn();
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&pfd, 5) != 0) {
                return;
            }
        }
        return error.Timeout;
    }

    fn runFor(self: *LoopTest, ms: u64) void {
        const end = lp.datetime.milliTimestamp(.boot) + ms;
        while (lp.datetime.milliTimestamp(.boot) < end) {
            self.turn();
            lp.io.sleep(.fromMilliseconds(5), .awake) catch {};
        }
    }

    fn runUntilNoWorkers(self: *LoopTest) !void {
        for (0..2000) |_| {
            if (self.server.worker_pool.live == 0) {
                return;
            }
            self.turn();
            lp.io.sleep(.fromMilliseconds(5), .awake) catch {};
        }
        return error.Timeout;
    }

    // POST /session: an HTTP WebDriver session, returning its id.
    fn postSession(self: *LoopTest) ![36]u8 {
        const client, _ = try self.accept();
        defer sys_net.close(client);
        const body = "{\"capabilities\":{}}";
        try sys_net.writeAll(client, std.fmt.comptimePrint("POST /session HTTP/1.1\r\nContent-Length: {d}\r\n\r\n{s}", .{ body.len, body }));
        try self.runUntilReadable(client);
        var buf: [1024]u8 = undefined;
        const n = try posix.read(client, &buf);
        const marker = "\"sessionId\":\"";
        const start = (std.mem.find(u8, buf[0..n], marker) orelse return error.NoSession) + marker.len;
        return buf[start..][0..36].*;
    }

    const Reply = struct {
        buf: [4096]u8 = undefined,
        len: usize = 0,

        fn status(self: *const Reply) !u16 {
            return statusOf(self.buf[0..self.len]);
        }

        fn body(self: *const Reply) []const u8 {
            const response = self.buf[0..self.len];
            const end = std.mem.find(u8, response, "\r\n\r\n") orelse return "";
            return response[end + 4 ..];
        }
    };

    fn statusOf(response: []const u8) !u16 {
        const prefix = "HTTP/1.1 ";
        if (!std.mem.startsWith(u8, response, prefix) or response.len < prefix.len + 3) {
            return error.NoStatus;
        }
        return std.fmt.parseInt(u16, response[prefix.len..][0..3], 10);
    }

    // `request` on a connection of its own, and the whole response.
    fn send(self: *LoopTest, request: []const u8) !Reply {
        const client, _ = try self.accept();
        defer sys_net.close(client);
        try sys_net.writeAll(client, request);

        var reply: Reply = .{};
        while (true) {
            try self.runUntilReadable(client);
            const n = try posix.read(client, reply.buf[reply.len..]);
            if (n == 0) {
                return reply;
            }
            reply.len += n;
            const length = try TestClient.responseLength(reply.buf[0..reply.len]) orelse continue;
            if (reply.len >= length) {
                return reply;
            }
        }
    }

    const PostedBrowser = struct {
        id: [36]u8,
        path_buf: [64]u8 = undefined,

        // /devtools/browser/{id}
        fn path(self: *PostedBrowser) []const u8 {
            return std.mem.print(&self.path_buf, "/devtools/browser/{s}", .{&self.id}) catch unreachable;
        }
    };

    // POST /devtools/browser with `body`: a browser clients join by URL.
    fn postBrowser(self: *LoopTest, body: []const u8) !PostedBrowser {
        var request_buf: [256]u8 = undefined;
        const reply = try self.send(try std.mem.print(&request_buf, "POST /devtools/browser HTTP/1.1\r\nContent-Length: {d}\r\n\r\n{s}", .{ body.len, body }));
        try testing.expectEqual(200, try reply.status());

        const parsed = try std.json.parseFromSlice(struct {
            browserId: []const u8,
            webSocketDebuggerUrl: []const u8,
        }, testing.allocator, reply.body(), .{});
        defer parsed.deinit();
        try testing.expectEqual(36, parsed.value.browserId.len);
        var browser: PostedBrowser = .{ .id = parsed.value.browserId[0..36].* };

        var url_buf: [256]u8 = undefined;
        const url = if (self.unix_path) |path|
            try std.mem.print(&url_buf, "ws+unix://{s}:{s}", .{ path, browser.path() })
        else
            try std.mem.print(&url_buf, "ws://127.0.0.1:{d}{s}", .{ self.address.getPort(), browser.path() });
        try testing.expectEqualSlices(u8, url, parsed.value.webSocketDebuggerUrl);
        return browser;
    }

    fn expectResponse(self: *const LoopTest, client: posix.socket_t, prefix: []const u8) !void {
        _ = self;
        var buf: [512]u8 = undefined;
        const n = try posix.read(client, &buf);
        try testing.expect(std.mem.startsWith(u8, buf[0..n], prefix));
    }

    // Connects a client and runs the accept the loop would have run,
    // returning the client's end and the Connection the loop now owns.
    fn accept(self: *LoopTest) !struct { posix.socket_t, *Connection } {
        const client = if (self.unix_path) |path| try connectUnix(path) else try sys_net.connect(&self.address);
        errdefer sys_net.close(client);
        // never block the suite on a response that isn't coming
        const timeout = std.mem.toBytes(posix.timeval{ .sec = 5, .usec = 0 });
        try posix.setsockopt(client, posix.SOL.SOCKET, posix.SO.RCVTIMEO, &timeout);

        const before = self.server.http_connections.last;
        try pollReadable(self.server.listener);
        try self.server.accept(lp.datetime.milliTimestamp(.boot));

        const node = self.server.http_connections.last orelse return error.NotAccepted;
        if (node == before) {
            return error.NotAccepted;
        }
        return .{ client, @fieldParentPtr("node", node) };
    }

    fn connectUnix(path: [:0]const u8) !posix.socket_t {
        const client = try sys_net.socket(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.CLOEXEC, 0);
        errdefer sys_net.close(client);
        var address: posix.sockaddr.un = std.mem.zeroes(posix.sockaddr.un);
        address.family = posix.AF.UNIX;
        @memcpy(address.path[0..path.len], path);
        if (std.c.connect(client, @ptrCast(&address), @intCast(@offsetOf(posix.sockaddr.un, "path") + path.len + 1)) != 0) {
            return error.ConnectFailed;
        }
        return client;
    }

    // macOS delivers loopback traffic asynchronously: right after connect()
    // or write() returns, the peer's accept queue or read buffer can still be
    // empty. Linux processes it inline, so these tests never waited there.
    fn pollReadable(fd: posix.socket_t) !void {
        var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
        if (try posix.poll(&pfd, 1000) == 0) {
            return error.Timeout;
        }
    }
};

// epoll and kqueue both report in the order things became ready, so making the
// deferred event ready first and the socket readable second puts the batch in
// the order that used to be fatal: the recycle before the event that names it.
test "server: a shutdown in the same batch as a readable connection" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    const client, const conn = try lt.accept();
    defer sys_net.close(client);

    // shutdown first...
    lt.server.shutdown();
    // ...then the request, so it lands behind it in the batch
    try sys_net.writeAll(client, "GET /json/version HTTP/1.1\r\n\r\n");
    try LoopTest.pollReadable(conn.socket);

    // beginShutdown drops every http connection, so running it where it
    // arrived left the rest of the batch pointing at a recycled (or freed)
    // Connection. The request has to be answered first.
    try testing.expectEqual(false, lt.server.runOnce());
    try lt.expectResponse(client, "HTTP/1.1 200 OK\r\n");
    try testing.expect(lt.server.shutdown_begun);
}

test "server: an accept at the connection limit in the same batch as a readable connection" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    const client, const conn = try lt.accept();
    defer sys_net.close(client);

    // one connection, and no room for another: the next accept has to make
    // room by disconnecting an idle connection
    lt.server.max_connections = 1;
    try testing.expectEqual(1, lt.server.liveConnections());

    // the accept first...
    const second = try sys_net.connect(&lt.address);
    defer sys_net.close(second);
    // the listener has to be in the batch too, or runOnce() sees the request
    // alone and saturated() -- the thing under test -- never runs
    try LoopTest.pollReadable(lt.server.listener);
    // ...then the request, so it lands behind it in the batch
    try sys_net.writeAll(client, "GET /json/version HTTP/1.1\r\n\r\n");
    try LoopTest.pollReadable(conn.socket);

    // saturated() picks the idle connection to drop, which is the one the
    // batch is still holding a pointer to. Its request comes first.
    _ = lt.server.runOnce();
    try lt.expectResponse(client, "HTTP/1.1 200 OK\r\n");
}

// Why the ordering matters rather than a flag on the connection: past the
// pool's retain count a release doesn't recycle, it destroys, so a stale
// pointer isn't merely pointing at the wrong client -- it's dangling.
test "server: releasing past the pool's retain destroys the connection" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    const pool = &lt.server.http_connection_pool;
    const retain = pool.retain;

    const clients = try testing.allocator.alloc(posix.socket_t, retain + 1);
    defer testing.allocator.free(clients);
    var doomed: *Connection = undefined;
    for (clients, 0..) |*client, i| {
        client.*, const conn = try lt.accept();
        if (i == clients.len - 1) {
            doomed = conn;
        }
    }
    defer for (clients) |client| sys_net.close(client);
    try testing.expectEqual(retain + 1, pool.live);
    try testing.expectEqual(0, pool.free_count);

    while (lt.server.http_connections.first) |node| {
        http.disconnect(lt.server, @fieldParentPtr("node", node));
    }

    // retain + 1 released but only retain came back, and `doomed` is not among
    // them: it was destroyed, not pooled.
    try testing.expectEqual(0, pool.live);
    try testing.expectEqual(retain, pool.free_count);
    var node = pool.free.first;
    while (node) |n| : (node = n.next) {
        try testing.expect(@as(*Connection, @fieldParentPtr("node", n)) != doomed);
    }
}

test "server: the connection budget is bounded by buffer memory" {
    // whatever NOFILE happens to be, we never sign up for more read buffers
    // than fdBudget's ceiling pays for (kept in step with it by hand). Only
    // the initial size is committed; --cdp-max-http-message-size caps what a
    // request in flight may grow one to, and doesn't enter into the budget.
    const ceiling = 64 * 1024 * 1024;
    const budget = fdBudget(testing.test_app.config);
    try testing.expect(budget * http.INITIAL_BUFFER_SIZE <= ceiling);
    try testing.expect(budget >= 8);
}

test "server: accepted sockets get TCP keepalive" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    const client, const conn = try lt.accept();
    defer sys_net.close(client);

    // Driver.tick leans on this for liveness: without it a peer that goes
    // away without a FIN holds a worker and a connection slot forever.
    var value: c_int = 0;
    var len: posix.socklen_t = @sizeOf(c_int);
    try testing.expectEqual(0, std.c.getsockopt(conn.socket, posix.SOL.SOCKET, posix.SO.KEEPALIVE, &value, &len));
    // BSD reports the option bit (8), Linux reports 1
    try testing.expect(value != 0);

    http.disconnect(lt.server, conn);
}

test "server: --cdp-max-http-message-size is a limit, not an allocation" {
    // the pool is built in Server.init, so this has to move first
    const opts = &testing.test_config.mode.serve;
    const original = opts.cdp_max_http_message_size;
    defer opts.cdp_max_http_message_size = original;
    opts.cdp_max_http_message_size = 512 * 1024;

    var lt = try LoopTest.init();
    defer lt.deinit();

    const client, const conn = try lt.accept();
    defer sys_net.close(client);

    // a connection costs the initial buffer whatever the limit is; only a
    // request that needs the room grows it
    try testing.expectEqual(http.INITIAL_BUFFER_SIZE, conn.buffer.buf.len);
    try testing.expectEqual(512 * 1024, conn.buffer.max);

    http.disconnect(lt.server, conn);
}

test "server: http connections stay ordered by deadline" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    // A connects and completes a request, so it gets the served deadline...
    const client_a, const conn_a = try lt.accept();
    defer sys_net.close(client_a);
    try sys_net.writeAll(client_a, "GET /json/version HTTP/1.1\r\n\r\n");
    try LoopTest.pollReadable(conn_a.socket);
    const readable: IOEvent.ReadWrite = .{ .target = .{ .http = conn_a }, .readable = true, .writable = false, .hangup = false };
    http.processEvent(lt.server, conn_a, readable, lp.datetime.milliTimestamp(.boot));

    // ...and B connects after it, so it sits behind A in the list.
    const client_b, const conn_b = try lt.accept();
    defer sys_net.close(client_b);

    // run() reads the wait timeout off the head and the eviction sweep stops
    // at the first unexpired entry, so a later node may never hold an earlier
    // deadline.
    var node = lt.server.http_connections.first;
    var previous: u64 = 0;
    while (node) |n| : (node = n.next) {
        const conn: *Connection = @fieldParentPtr("node", n);
        try testing.expect(conn.deadline >= previous);
        previous = conn.deadline;
    }

    http.disconnect(lt.server, conn_a);
    http.disconnect(lt.server, conn_b);
}

test "server: unix listener accepts a client and removes owned socket on shutdown" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const absolute_dir = try tmp.dir.realPathFileAlloc(testing.io, ".", testing.allocator);
    defer testing.allocator.free(absolute_dir);
    const path = try std.fmt.allocPrintSentinel(testing.allocator, "{s}/cdp.sock", .{absolute_dir}, 0);
    defer testing.allocator.free(path);

    const server = try Server.init(testing.test_app, .{ .unix = path });
    var live = true;
    defer if (live) server.deinit();
    try testing.expectEqual(0, std.c.access(path.ptr, 0));
    try testing.expect(std.mem.indexOf(u8, server.json_version_response, "\"ws+unix://") != null);
    try testing.expectError(error.AddressInUse, Server.init(testing.test_app, .{ .unix = path }));
    try server.io_engine.monitorListener(server.listener);

    const client = try LoopTest.connectUnix(path);
    defer sys_net.close(client);
    try server.accept(lp.datetime.milliTimestamp(.boot));
    try testing.expect(server.http_connections.first != null);

    // There's no name to rebind on a unix socket, and its clients (curl
    // --unix-socket, for one) send the bare `Host: localhost` that the TCP
    // listener refuses.
    const conn: *Connection = @fieldParentPtr("node", server.http_connections.first.?);
    const timeout = std.mem.toBytes(posix.timeval{ .sec = 5, .usec = 0 });
    try posix.setsockopt(client, posix.SOL.SOCKET, posix.SO.RCVTIMEO, &timeout);
    try sys_net.writeAll(client, "GET /json/version HTTP/1.1\r\nHost: localhost\r\n\r\n");
    try LoopTest.pollReadable(conn.socket);
    _ = server.runOnce();
    var buf: [512]u8 = undefined;
    const n = try posix.read(client, &buf);
    try testing.expect(std.mem.startsWith(u8, buf[0..n], "HTTP/1.1 200 OK\r\n"));

    server.deinit();
    live = false;
    try testing.expect(std.c.access(path.ptr, 0) != 0);
}

// A websocket client of a LoopTest server. The loop runs on the test's thread,
// so every wait for the server runs it.
const LoopClient = struct {
    lt: *LoopTest,
    socket: posix.socket_t,
    reader: WS.ReaderNoMask,
    // the last id command() used
    next_id: i64 = 100,

    // Connects and upgrades to `path`.
    fn open(lt: *LoopTest, path: []const u8) !LoopClient {
        switch (try tryOpen(lt, path, "")) {
            .open => |c| return c,
            .refused => |status| {
                try testing.expectEqual(101, status);
                unreachable;
            },
        }
    }

    // Joins a shared browser at `path`. A join that comes before the browser
    // has handed its previous client's link back gets 503, and retries.
    fn rejoin(lt: *LoopTest, path: []const u8) !LoopClient {
        for (0..400) |_| {
            switch (try tryOpen(lt, path, "")) {
                .open => |c| return c,
                .refused => |status| {
                    try testing.expectEqual(503, status);
                    lt.runFor(5);
                },
            }
        }
        return error.Timeout;
    }

    const Opened = union(enum) {
        open: LoopClient,
        // the status that refused the upgrade
        refused: u16,
    };

    // Connects and asks to upgrade to `path`, with `headers` (each ending in
    // \r\n) added to the request.
    fn tryOpen(lt: *LoopTest, path: []const u8, headers: []const u8) !Opened {
        const socket, _ = try lt.accept();
        errdefer sys_net.close(socket);

        var request_buf: [512]u8 = undefined;
        try sys_net.writeAll(socket, try std.mem.print(&request_buf, "GET {s} HTTP/1.1\r\n" ++
            "Connection: upgrade\r\n" ++
            "Upgrade: websocket\r\n" ++
            "sec-websocket-version:13\r\n" ++
            "{s}" ++
            "sec-websocket-key: this is my key\r\n\r\n", .{ path, headers }));
        try lt.runUntilReadable(socket);
        // the 101 is one write, and nothing follows it until we send a command;
        // a refusal is one write too
        var response_buf: [256]u8 = undefined;
        const n = try posix.read(socket, &response_buf);
        const status = try LoopTest.statusOf(response_buf[0..n]);
        if (status != 101) {
            sys_net.close(socket);
            return .{ .refused = status };
        }
        return .{ .open = .{ .lt = lt, .socket = socket, .reader = try .init(testing.allocator, 64 * 1024) } };
    }

    fn deinit(self: *LoopClient) void {
        self.reader.deinit();
        sys_net.close(self.socket);
    }

    // Sends each frame at once. With Nagle, a small frame waits for the ACK of
    // the one before it, so two frames sent in a row reach the loop apart.
    fn noDelay(self: *const LoopClient) !void {
        try posix.setsockopt(self.socket, posix.IPPROTO.TCP, posix.TCP.NODELAY, &std.mem.toBytes(@as(c_int, 1)));
    }

    // A masked frame with a zero mask, which leaves the payload as is.
    fn sendFrame(self: *const LoopClient, opcode: u8, payload: []const u8) !void {
        var frame: [512]u8 = undefined;
        frame[0] = 128 | opcode; // fin
        var header_len: usize = 2;
        if (payload.len <= 125) {
            frame[1] = 128 | @as(u8, @intCast(payload.len));
        } else {
            frame[1] = 128 | 126;
            std.mem.writeInt(u16, frame[2..4], @intCast(payload.len), .big);
            header_len = 4;
        }
        @memset(frame[header_len..][0..4], 0);
        @memcpy(frame[header_len + 4 ..][0..payload.len], payload);
        try sys_net.writeAll(self.socket, frame[0 .. header_len + 4 + payload.len]);
    }

    fn send(self: *const LoopClient, payload: []const u8) !void {
        return self.sendFrame(1, payload);
    }

    fn next(self: *LoopClient) !WS.Message {
        while (true) {
            if (try self.reader.next()) |msg| {
                return msg;
            }
            self.reader.compact();
            try self.lt.runUntilReadable(self.socket);
            const n = try posix.read(self.socket, self.reader.readBuf());
            if (n == 0) {
                return error.Closed;
            }
            self.reader.len += n;
        }
    }

    // Sends a command and returns its reply, skipping the events before it.
    fn call(self: *LoopClient, id: i64, payload: []const u8) !std.json.Parsed(std.json.Value) {
        try self.send(payload);
        return self.replyTo(id);
    }

    // The reply to command `id`, skipping what comes before it.
    fn replyTo(self: *LoopClient, id: i64) !std.json.Parsed(std.json.Value) {
        while (true) {
            const parsed = try self.nextJson();
            if (parsed.value.object.get("id")) |got| {
                if (got.integer == id) {
                    return parsed;
                }
            }
            parsed.deinit();
        }
    }

    // The reply to command `id` if it comes within `ms` and before the socket
    // ends, else null.
    fn replyWithin(self: *LoopClient, id: i64, ms: u64) !?std.json.Parsed(std.json.Value) {
        const end = lp.datetime.milliTimestamp(.boot) + ms;
        while (try self.textBefore(end)) |data| {
            const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, data, .{ .allocate = .alloc_always });
            if (parsed.value.object.get("id")) |got| {
                if (got.integer == id) {
                    return parsed;
                }
            }
            parsed.deinit();
        }
        return null;
    }

    // The next text message if it comes before `end` and before the socket
    // ends, else null. Valid until the next read.
    fn textBefore(self: *LoopClient, end: u64) !?[]const u8 {
        while (true) {
            if (try self.reader.next()) |msg| {
                if (msg.type != .text) continue;
                return msg.data;
            }
            self.reader.compact();
            if (lp.datetime.milliTimestamp(.boot) >= end) {
                return null;
            }
            self.lt.turn();
            var pfd = [_]posix.pollfd{.{ .fd = self.socket, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&pfd, 5) == 0) {
                continue;
            }
            const n = posix.read(self.socket, self.reader.readBuf()) catch |err| switch (err) {
                error.ConnectionResetByPeer => return null,
                else => return err,
            };
            if (n == 0) {
                return null;
            }
            self.reader.len += n;
        }
    }

    // The next message, parsed.
    fn nextJson(self: *LoopClient) !std.json.Parsed(std.json.Value) {
        const msg = try self.next();
        try testing.expectEqual(.text, msg.type);
        return std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{ .allocate = .alloc_always });
    }

    // The next message, which must be event `method`.
    fn expectEvent(self: *LoopClient, method: []const u8) !std.json.Parsed(std.json.Value) {
        const parsed = try self.nextJson();
        errdefer parsed.deinit();
        const got = parsed.value.object.get("method") orelse std.json.Value{ .string = "(a reply)" };
        try testing.expectEqualSlices(u8, method, got.string);
        return parsed;
    }

    // The next message, which must be the reply to command `id`.
    fn expectReply(self: *LoopClient, id: i64) !std.json.Parsed(std.json.Value) {
        const parsed = try self.nextJson();
        errdefer parsed.deinit();
        const got = parsed.value.object.get("id") orelse std.json.Value{ .integer = -1 };
        try testing.expectEqual(id, got.integer);
        return parsed;
    }

    // A blank page with a session on it; returns the session id in `buf`.
    fn attachPage(self: *LoopClient, buf: []u8) ![]const u8 {
        const created = try self.call(1, "{\"id\":1,\"method\":\"Target.createTarget\",\"params\":{\"url\":\"about:blank\"}}");
        defer created.deinit();
        const target_id = created.value.object.get("result").?.object.get("targetId").?.string;

        var command_buf: [256]u8 = undefined;
        const attached = try self.call(2, try std.mem.print(&command_buf, "{{\"id\":2,\"method\":\"Target.attachToTarget\",\"params\":{{\"targetId\":\"{s}\",\"flatten\":true}}}}", .{target_id}));
        defer attached.deinit();
        const session_id = attached.value.object.get("result").?.object.get("sessionId").?.string;
        @memcpy(buf[0..session_id.len], session_id);
        return buf[0..session_id.len];
    }

    // Sends `method` with `params` (a JSON object, or "{}") on `session_id`,
    // or on the root, and returns its reply.
    fn command(self: *LoopClient, method: []const u8, params: []const u8, session_id: ?[]const u8) !std.json.Parsed(std.json.Value) {
        return self.replyTo(try self.sendCommand(method, params, session_id));
    }

    // Sends what command() sends, reads nothing, and returns its id.
    fn sendCommand(self: *LoopClient, method: []const u8, params: []const u8, session_id: ?[]const u8) !i64 {
        self.next_id += 1;
        var command_buf: [2048]u8 = undefined;
        var w: std.Io.Writer = .fixed(&command_buf);
        try w.print("{{\"id\":{d},\"method\":\"{s}\",\"params\":{s}", .{ self.next_id, method, params });
        if (session_id) |sid| {
            try w.print(",\"sessionId\":\"{s}\"", .{sid});
        }
        try w.writeAll("}");
        try self.send(w.buffered());
        return self.next_id;
    }

    // The JSON of `expression`'s value on `session_id`, in `buf`.
    fn evaluate(self: *LoopClient, session_id: []const u8, expression: []const u8, buf: []u8) ![]const u8 {
        var params_buf: [1024]u8 = undefined;
        const params = try std.mem.print(&params_buf, "{{\"expression\":{f},\"returnByValue\":true}}", .{std.json.fmt(expression, .{})});
        const reply = try self.command("Runtime.evaluate", params, session_id);
        defer reply.deinit();
        const result = reply.value.object.get("result") orelse return error.NoResult;
        const value = result.object.get("result").?.object.get("value") orelse return error.NoValue;
        return std.mem.print(buf, "{f}", .{std.json.fmt(value, .{})});
    }

    // Until the document on `session_id` has loaded.
    fn waitLoaded(self: *LoopClient, session_id: []const u8) !void {
        var buf: [64]u8 = undefined;
        for (0..300) |_| {
            if (std.mem.eql(u8, try self.evaluate(session_id, "document.readyState", &buf), "\"complete\"")) {
                return;
            }
            self.lt.runFor(10);
        }
        return error.Timeout;
    }

    // Until the document on `session_id` is `url` and has loaded. A blank
    // page is complete before a navigation away from it commits.
    fn waitUrl(self: *LoopClient, session_id: []const u8, url: []const u8) !void {
        var expected_buf: [256]u8 = undefined;
        const expected = try std.mem.print(&expected_buf, "\"{s}|complete\"", .{url});
        var buf: [256]u8 = undefined;
        var got: []const u8 = "";
        for (0..300) |_| {
            got = try self.evaluate(session_id, "location.href + '|' + document.readyState", &buf);
            if (std.mem.eql(u8, got, expected)) {
                break;
            }
            self.lt.runFor(10);
        }
        try testing.expectEqualSlices(u8, expected, got);
    }

    const Page = struct {
        target_buf: [32]u8 = undefined,
        target_len: usize = 0,
        session_buf: [32]u8 = undefined,
        session_len: usize = 0,

        // A target and a session on it, copied.
        fn init(target_id: []const u8, session_id: []const u8) Page {
            var page: Page = .{ .target_len = target_id.len, .session_len = session_id.len };
            @memcpy(page.target_buf[0..target_id.len], target_id);
            @memcpy(page.session_buf[0..session_id.len], session_id);
            return page;
        }

        fn target(self: *const Page) []const u8 {
            return self.target_buf[0..self.target_len];
        }

        fn session(self: *const Page) []const u8 {
            return self.session_buf[0..self.session_len];
        }
    };

    // A new tab at `url`, with a session of ours on it.
    fn newPage(self: *LoopClient, url: []const u8) !Page {
        var page: Page = .{};
        var params_buf: [256]u8 = undefined;
        {
            const created = try self.command("Target.createTarget", try std.mem.print(&params_buf, "{{\"url\":\"{s}\"}}", .{url}), null);
            defer created.deinit();
            const target_id = created.value.object.get("result").?.object.get("targetId").?.string;
            @memcpy(page.target_buf[0..target_id.len], target_id);
            page.target_len = target_id.len;
        }
        try self.attach(&page);
        return page;
    }

    // A session of ours on `page`'s target.
    fn attach(self: *LoopClient, page: *Page) !void {
        var params_buf: [256]u8 = undefined;
        const attached = try self.command("Target.attachToTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\",\"flatten\":true}}", .{page.target()}), null);
        defer attached.deinit();
        const session_id = attached.value.object.get("result").?.object.get("sessionId").?.string;
        @memcpy(page.session_buf[0..session_id.len], session_id);
        page.session_len = session_id.len;
    }

    // Navigates the page of `session` to a fixture whose fetch Fetch on
    // `pauser`'s `pause_session` pauses, so its network doesn't idle. Returns
    // the paused request's id, in `buf`.
    fn busyPage(self: *LoopClient, session: []const u8, pauser: *LoopClient, pause_session: []const u8, buf: []u8) ![]const u8 {
        (try pauser.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/sync_import.js\"}]}", pause_session)).deinit();
        _ = try self.sendCommand("Page.navigate", "{\"url\":\"http://127.0.0.1:9582/src/browser/tests/cdp/async_fetch.html\"}", session);
        const paused = try pauser.waitEvent("Fetch.requestPaused");
        defer paused.deinit();
        const id = paused.value.object.get("params").?.object.get("requestId").?.string;
        @memcpy(buf[0..id.len], id);
        return buf[0..id.len];
    }

    // Sends `method` with `params` wrapped in Target.sendMessageToTarget on
    // `session_id`, reads nothing, and returns the wrapped command's id.
    fn sendWrapped(self: *LoopClient, session_id: []const u8, method: []const u8, params: []const u8) !i64 {
        self.next_id += 1;
        var message_buf: [512]u8 = undefined;
        const message = try std.mem.print(&message_buf, "{{\"id\":{d},\"method\":\"{s}\",\"params\":{s}}}", .{ self.next_id, method, params });
        var params_buf: [1024]u8 = undefined;
        const wrapper = try std.mem.print(&params_buf, "{{\"sessionId\":\"{s}\",\"message\":{f}}}", .{ session_id, std.json.fmt(message, .{}) });
        const id = self.next_id;
        _ = try self.sendCommand("Target.sendMessageToTarget", wrapper, null);
        return id;
    }

    // The reply to wrapped command `id` (see sendWrapped), carried by a
    // Target.receivedMessageFromTarget, if it comes within `ms`, else null.
    fn wrappedReplyWithin(self: *LoopClient, id: i64, ms: u64) !?std.json.Parsed(std.json.Value) {
        const end = lp.datetime.milliTimestamp(.boot) + ms;
        while (try self.textBefore(end)) |data| {
            const event = try std.json.parseFromSlice(std.json.Value, testing.allocator, data, .{ .allocate = .alloc_always });
            defer event.deinit();
            const method = event.value.object.get("method") orelse continue;
            if (!std.mem.eql(u8, method.string, "Target.receivedMessageFromTarget")) {
                continue;
            }
            const message = event.value.object.get("params").?.object.get("message").?.string;
            const reply = try std.json.parseFromSlice(std.json.Value, testing.allocator, message, .{ .allocate = .alloc_always });
            if (reply.value.object.get("id")) |got| {
                if (got.integer == id) {
                    return reply;
                }
            }
            reply.deinit();
        }
        return null;
    }

    // Reads until an event `method` arrives, and returns it.
    fn waitEvent(self: *LoopClient, method: []const u8) !std.json.Parsed(std.json.Value) {
        while (true) {
            const msg = try self.next();
            if (msg.type != .text) continue;
            const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, msg.data, .{ .allocate = .alloc_always });
            if (parsed.value.object.get("method")) |got| {
                if (std.mem.eql(u8, got.string, method)) {
                    return parsed;
                }
            }
            parsed.deinit();
        }
    }

    const Rest = struct {
        // what the server's close frame said, if it sent one
        close_code: ?u16 = null,
        // whether the script returned its 42
        finished: bool = false,
    };

    // Reads until the server hangs up.
    fn readToEnd(self: *LoopClient) !Rest {
        var rest: Rest = .{};
        while (true) {
            const msg = self.next() catch |err| switch (err) {
                error.Closed, error.ConnectionResetByPeer => return rest,
                else => return err,
            };
            switch (msg.type) {
                .close => rest.close_code = std.mem.readInt(u16, msg.data[0..2], .big),
                .text => if (std.mem.find(u8, msg.data, "\"value\":42") != null) {
                    rest.finished = true;
                },
                else => {},
            }
        }
    }
};

// A private browser's websocket from upgrade to exit, counted as one
// connection throughout.
test "server: a private browser's websocket lifecycle" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    const idle, const conn = try lt.accept();
    defer sys_net.close(idle);
    try testing.expectEqual(1, lt.server.liveConnections());

    var ws = try LoopClient.open(&lt, "/");
    defer ws.deinit();
    // the upgraded connection is now the worker
    try testing.expectEqual(2, lt.server.liveConnections());
    try testing.expectEqual(1, lt.server.worker_pool.live);

    {
        const version = try ws.call(1, "{\"id\":1,\"method\":\"Browser.getVersion\"}");
        defer version.deinit();
        try testing.expect(version.value.object.get("result") != null);
    }
    // the worker has adopted its websocket, which doesn't count twice
    try testing.expectEqual(2, lt.server.liveConnections());

    try ws.sendFrame(8, "");
    try testing.expectEqual(1000, (try ws.readToEnd()).close_code);
    try lt.runUntilNoWorkers();
    try testing.expectEqual(null, lt.server.workers.first);
    try testing.expectEqual(1, lt.server.liveConnections());

    http.disconnect(lt.server, conn);
    try testing.expectEqual(0, lt.server.liveConnections());
}

// What ends a private browser's running script (design 7.5). A close frame
// or invalid JSON leaves it running, and the worker answers once it returns.
// EOF or a read error stops it.
test "server: only EOF or a read error stops a private browser's script" {
    const Ending = enum { close_frame, invalid_json, eof, bad_frame };
    const cases = [_]struct { Ending, ?u16 }{
        .{ .close_frame, 1000 },
        .{ .invalid_json, 1002 },
        .{ .eof, null },
        .{ .bad_frame, 1002 },
    };
    for (cases) |case| {
        const ending, const close_code = case;
        errdefer std.debug.print("ending: {s}\n", .{@tagName(ending)});

        var lt = try LoopTest.init();
        defer lt.deinit();
        var ws = try LoopClient.open(&lt, "/");
        defer ws.deinit();

        var session_buf: [32]u8 = undefined;
        const session_id = try ws.attachPage(&session_buf);

        // a script only a terminate ends, or one that ends on its own after
        // the ending has arrived
        const stops = ending == .eof or ending == .bad_frame;
        const script = if (stops) "while (true) {}" else "const end = Date.now() + 500; while (Date.now() < end) {} 42";
        var command_buf: [256]u8 = undefined;
        try ws.send(try std.mem.print(&command_buf, "{{\"id\":3,\"method\":\"Runtime.evaluate\",\"params\":{{\"expression\":\"{s}\"}},\"sessionId\":\"{s}\"}}", .{ script, session_id }));
        // the worker is in the script by the time the ending arrives
        lt.runFor(100);

        switch (ending) {
            .close_frame => try ws.sendFrame(8, ""),
            .invalid_json => try ws.send("not json"),
            .eof => try sys_net.shutdown(ws.socket, .send),
            // 3 isn't a frame type
            .bad_frame => try sys_net.writeAll(ws.socket, &.{ 131, 128, 'm', 'a', 's', 'k' }),
        }

        const rest = try ws.readToEnd();
        try testing.expectEqual(!stops, rest.finished);
        try testing.expectEqual(close_code, rest.close_code);
        try lt.runUntilNoWorkers();
    }
}

test "server: shutdown ends every worker that has a live websocket" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    var cdp = try LoopClient.open(&lt, "/");
    defer cdp.deinit();
    {
        const version = try cdp.call(1, "{\"id\":1,\"method\":\"Browser.getVersion\"}");
        defer version.deinit();
    }

    const session_id = try lt.postSession();
    var path_buf: [64]u8 = undefined;
    var bidi = try LoopClient.open(&lt, try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
    defer bidi.deinit();
    {
        const status = try bidi.call(1, "{\"id\":1,\"method\":\"session.status\"}");
        defer status.deinit();
    }
    try testing.expectEqual(2, lt.server.worker_pool.live);

    lt.server.shutdown();
    // each worker hangs up and gives its slot back
    _ = try cdp.readToEnd();
    _ = try bidi.readToEnd();
    try lt.runUntilNoWorkers();
    try testing.expect(lt.server.shutdown_begun);
    try testing.expectEqual(0, lt.server.liveConnections());
}

// A BiDi HTTP session hands its websocket back however the client leaves,
// and takes the next one.
test "server: HTTP session survives each way its websocket can end" {
    const session_id = try createHTTPSession("{\"capabilities\":{}}", false);
    defer deleteHTTPSession(&session_id, true) catch |err| @panic(@errorName(err));

    var path_buf: [64]u8 = undefined;
    const path = try std.mem.print(&path_buf, "/session/{s}", .{&session_id});

    {
        var c = try reattachSession(path);
        defer c.deinit();
        try c.bidiCommand("{\"id\":1,\"method\":\"browsingContext.create\",\"params\":{\"type\":\"tab\"}}");
        try discardBidiMessage(&c);
        // and hang up: EOF, with no close frame
    }

    {
        var c = try reattachSession(path);
        defer c.deinit();
        // a read error: client frames must be masked
        try sys_net.writeAll(c.socket, &.{ 129, 1, 'a' });
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        try testing.expectEqual(.close, msg.type);
        try testing.expectEqual(1002, std.mem.readInt(u16, msg.data[0..2], .big));
    }

    {
        var c = try reattachSession(path);
        defer c.deinit();
        try sys_net.writeAll(c.socket, &[_]u8{ 136, 128, 0, 0, 0, 0 });
        const msg = try c.readWebsocketMessage() orelse return error.NoMessage;
        try testing.expectEqual(.close, msg.type);
        try testing.expectEqual(1000, std.mem.readInt(u16, msg.data[0..2], .big));
    }

    // the same session, with the context the first websocket created
    var c = try reattachSession(path);
    defer c.deinit();
    try c.bidiCommand("{\"id\":2,\"method\":\"browsingContext.getTree\"}");
    const res = try c.readWebsocketMessage() orelse return error.NoMessage;
    defer if (res.cleanup_fragment) c.reader.cleanup();
    try testing.expect(std.mem.find(u8, res.data, "\"url\":\"about:blank\"") != null);
}

// No route offers a CDP worker a second link, so this does what an upgrade
// would. The worker refuses it (Driver.onLink) and hands it back, and until
// then the loop counts it as a socket of its own.
test "server: a CDP worker hands back a second link" {
    testing.expectLog(&.{.cdp});

    var lt = try LoopTest.init();
    defer lt.deinit();

    var ws = try LoopClient.open(&lt, "/");
    defer ws.deinit();
    {
        const version = try ws.call(1, "{\"id\":1,\"method\":\"Browser.getVersion\"}");
        defer version.deinit();
    }
    const worker: *Worker = @fieldParentPtr("node", lt.server.workers.first.?);

    const second, const conn = try lt.accept();
    defer sys_net.close(second);
    try testing.expectEqual(2, lt.server.liveConnections());
    lt.server.attachConnection(worker, conn);
    // what serving the upgrade does next (http.recycle)
    lt.server.http_connection_pool.release(conn);
    // one worker, two sockets
    try testing.expectEqual(2, lt.server.liveConnections());

    // the worker closes it once the loop has it back
    try lt.runUntilReadable(second);
    var buf: [16]u8 = undefined;
    try testing.expectEqual(0, try posix.read(second, &buf));
    try testing.expectEqual(1, lt.server.liveConnections());

    // and keeps serving its own
    const version = try ws.call(2, "{\"id\":2,\"method\":\"Browser.getVersion\"}");
    defer version.deinit();
}

// Monitoring is the one step that can fail after the .link push. The worker
// adopts the link, hands it back and closes it, so nothing stays open or
// counted, and the session takes its next websocket.
test "server: a websocket the loop can't poll goes back to its session" {
    // epoll refuses /dev/null
    if (comptime builtin.target.os.tag != .linux) {
        return error.SkipZigTest;
    }
    testing.expectLog(&.{.serve});

    var lt = try LoopTest.init();
    defer lt.deinit();

    const session_id = try lt.postSession();
    const worker: *Worker = @fieldParentPtr("node", lt.server.workers.first.?);

    const fd = std.c.open("/dev/null", .{ .ACCMODE = .RDWR, .CLOEXEC = true });
    try testing.expect(fd >= 0);
    const conn = try lt.server.http_connection_pool.acquire();
    conn.socket = fd;
    lt.server.http_connections.append(&conn.node);
    lt.server.attachConnection(worker, conn);
    // what serving the upgrade does next (http.recycle)
    lt.server.http_connection_pool.release(conn);

    var proc_buf: [32]u8 = undefined;
    const proc_path = try std.fmt.bufPrintSentinel(&proc_buf, "/proc/self/fd/{d}", .{fd}, 0);
    for (0..2000) |_| {
        var target_buf: [64]u8 = undefined;
        const n = std.c.readlink(proc_path, &target_buf, target_buf.len);
        if (n < 0 or !std.mem.eql(u8, target_buf[0..@intCast(n)], "/dev/null")) {
            break;
        }
        lt.turn();
        lp.io.sleep(.fromMilliseconds(5), .awake) catch {};
    } else return error.Timeout;
    try testing.expectEqual(null, worker.links.first);

    var path_buf: [64]u8 = undefined;
    var ws = try LoopClient.open(&lt, try std.mem.print(&path_buf, "/session/{s}", .{&session_id}));
    defer ws.deinit();
    const status = try ws.call(1, "{\"id\":1,\"method\":\"session.status\"}");
    defer status.deinit();
}

// A browser that outlives its connection (design 7.1, 7.4). POST
// /devtools/browser makes one, its URL joins it, and it ends on DELETE, the
// idle reaper or shutdown. GET / stays a private browser nobody can join.

const test_page = "http://127.0.0.1:9582/src/browser/tests/cdp/dom1.html";

fn expectJoinRefused(lt: *LoopTest, path: []const u8, headers: []const u8, status: u16) !void {
    switch (try LoopClient.tryOpen(lt, path, headers)) {
        .open => |c| {
            var joined = c;
            joined.deinit();
            return error.TestUnexpectedResult;
        },
        .refused => |got| try testing.expectEqual(status, got),
    }
}

fn deleteBrowser(lt: *LoopTest, path: []const u8) !LoopTest.Reply {
    var request_buf: [128]u8 = undefined;
    return lt.send(try std.mem.print(&request_buf, "DELETE {s} HTTP/1.1\r\n\r\n", .{path}));
}

test "server: POST /devtools/browser makes a browser a client joins by URL" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    var browser = try lt.postBrowser("");
    // a worker with no socket yet
    try testing.expectEqual(1, lt.server.worker_pool.live);

    var ws = try LoopClient.rejoin(&lt, browser.path());
    defer ws.deinit();
    {
        const version = try ws.command("Browser.getVersion", "{}", null);
        defer version.deinit();
        try testing.expect(version.value.object.get("result") != null);
    }

    // Only the POST's answer names the browser.
    for ([_][]const u8{ "/json/version", "/json/list", "/json" }) |path| {
        var request_buf: [64]u8 = undefined;
        const reply = try lt.send(try std.mem.print(&request_buf, "GET {s} HTTP/1.1\r\n\r\n", .{path}));
        try testing.expectEqual(200, try reply.status());
        try testing.expectEqual(null, std.mem.find(u8, reply.buf[0..reply.len], &browser.id));
    }
}

// The id is the browser's only key: without fresh entropy there is no
// browser, and nothing is started or registered.
test "server: POST /devtools/browser starts nothing without secure entropy or with a bad body" {
    testing.expectLog(&.{.serve});
    var lt = try LoopTest.init();
    defer lt.deinit();

    lt.server.entropy = std.Io.failing;
    const reply = try lt.send("POST /devtools/browser HTTP/1.1\r\nContent-Length: 0\r\n\r\n");
    try testing.expectEqual(500, try reply.status());
    try testing.expectEqual(0, lt.server.worker_pool.live);
    try testing.expectEqual(0, lt.server.sessions.count());

    lt.server.entropy = lp.io;
    const bad = try lt.send("POST /devtools/browser HTTP/1.1\r\nContent-Length: 3\r\n\r\n{x}");
    try testing.expectEqual(400, try bad.status());
    try testing.expectEqual(0, lt.server.worker_pool.live);
}

// The pages, their documents and their cookies stay with the browser when its
// client leaves, whichever way it leaves, and the next client finds them.
test "server: a joinable browser keeps its pages across a leave and a rejoin" {
    const Ending = enum { close_frame, eof };
    for ([_]Ending{ .close_frame, .eof }) |ending| {
        errdefer std.debug.print("ending: {s}\n", .{@tagName(ending)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");

        var page: LoopClient.Page = undefined;
        {
            var a = try LoopClient.rejoin(&lt, browser.path());
            defer a.deinit();
            page = try a.newPage(test_page);
            try a.waitLoaded(page.session());
            var buf: [64]u8 = undefined;
            _ = try a.evaluate(page.session(), "document.cookie = 'k=v'; window.x = 42; 1", &buf);
            switch (ending) {
                .close_frame => try a.sendFrame(8, ""),
                .eof => try sys_net.shutdown(a.socket, .send),
            }
            const close_code: ?u16 = if (ending == .close_frame) 1000 else null;
            try testing.expectEqual(close_code, (try a.readToEnd()).close_code);
        }
        try testing.expectEqual(1, lt.server.worker_pool.live);

        var b = try LoopClient.rejoin(&lt, browser.path());
        defer b.deinit();
        {
            const targets = try b.command("Target.getTargets", "{}", null);
            defer targets.deinit();
            const infos = targets.value.object.get("result").?.object.get("targetInfos").?.array.items;
            try testing.expectEqual(1, infos.len);
            try testing.expectEqualSlices(u8, page.target(), infos[0].object.get("targetId").?.string);
        }
        try b.attach(&page);
        var buf: [64]u8 = undefined;
        try testing.expectEqualSlices(u8, "\"k=v|42\"", try b.evaluate(page.session(), "document.cookie + '|' + window.x", &buf));
    }
}

// Each socket joined counts until the worker hands its link back, so a
// client that leaves frees its slot for the next join.
test "server: a joinable browser takes 16 clients at once and refuses the 17th with 503" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");

    var clients: [16]LoopClient = undefined;
    var joined: usize = 0;
    defer for (clients[0..joined]) |*c| c.deinit();
    clients[0] = try LoopClient.rejoin(&lt, browser.path());
    joined = 1;
    while (joined < clients.len) : (joined += 1) {
        clients[joined] = try LoopClient.open(&lt, browser.path());
    }
    try expectJoinRefused(&lt, browser.path(), "", 503);

    for (&clients) |*c| {
        const version = try c.command("Browser.getVersion", "{}", null);
        defer version.deinit();
        try testing.expect(version.value.object.get("result") != null);
    }

    try clients[0].sendFrame(8, "");
    _ = try clients[0].readToEnd();
    var again = try LoopClient.rejoin(&lt, browser.path());
    defer again.deinit();
    const version = try again.command("Browser.getVersion", "{}", null);
    defer version.deinit();
    try testing.expect(version.value.object.get("result") != null);
}

// A server out of connections stops accepting until one ends. A joined
// client's leave ends one, so the server accepts again.
test "server: a server out of connections accepts again once a joined client leaves" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    var b = try LoopClient.open(&lt, browser.path());
    defer b.deinit();

    lt.server.max_connections = lt.server.liveConnections();
    const waiting = try sys_net.connect(&lt.address);
    defer sys_net.close(waiting);
    try sys_net.writeAll(waiting, "GET /json/version HTTP/1.1\r\n\r\n");
    lt.runFor(50);
    try testing.expect(lt.server.listener_paused);

    try b.sendFrame(8, "");
    _ = try b.readToEnd();
    lt.runFor(300);
    var pfd = [_]posix.pollfd{.{ .fd = waiting, .events = posix.POLL.IN, .revents = 0 }};
    try testing.expectEqual(1, try posix.poll(&pfd, 0));
    try lt.expectResponse(waiting, "HTTP/1.1 200 OK\r\n");
}

// A bad id answers like a path that doesn't exist, whatever is wrong with it.
// WebDriver's /session/{id} doesn't resolve a browser, nor the reverse.
test "server: a wrong, malformed or deleted browser id gets 404" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    const session_id = try lt.postSession();

    var suffixed_buf: [96]u8 = undefined;
    var short_buf: [96]u8 = undefined;
    var webdriver_buf: [96]u8 = undefined;
    var crossed_buf: [96]u8 = undefined;
    const paths = [_][]const u8{
        "/devtools/browser/0b6a2c1e-6d0e-4c9a-9c5e-2f1d3e4a5b6c",
        "/devtools/browser/abc",
        try std.mem.print(&suffixed_buf, "{s}/x", .{browser.path()}),
        try std.mem.print(&short_buf, "/devtools/browser/{s}", .{browser.id[0..35]}),
        try std.mem.print(&webdriver_buf, "/session/{s}", .{&browser.id}),
        try std.mem.print(&crossed_buf, "/devtools/browser/{s}", .{&session_id}),
    };
    for (paths) |path| {
        errdefer std.debug.print("path: {s}\n", .{path});
        try expectJoinRefused(&lt, path, "", 404);
        try testing.expectEqual(404, try (try deleteBrowser(&lt, path)).status());
    }

    {
        const reply = try deleteBrowser(&lt, browser.path());
        try testing.expectEqual(200, try reply.status());
        try testing.expectEqualSlices(u8, "{}", reply.body());
    }
    try expectJoinRefused(&lt, browser.path(), "", 404);
    try testing.expectEqual(404, try (try deleteBrowser(&lt, browser.path())).status());
}

// A web page on the same machine can send a POST or a DELETE without a CORS
// preflight, so those routes check Origin themselves, as the upgrade does.
test "server: the browser routes refuse a disallowed Origin or Host" {
    var lt = try LoopTest.init();
    defer lt.deinit();

    for ([_][]const u8{ "Origin: http://evil.test\r\n", "Host: evil.test\r\n" }) |header| {
        var request_buf: [128]u8 = undefined;
        const reply = try lt.send(try std.mem.print(&request_buf, "POST /devtools/browser HTTP/1.1\r\n{s}Content-Length: 0\r\n\r\n", .{header}));
        try testing.expectEqual(403, try reply.status());
        try testing.expectEqual(0, lt.server.worker_pool.live);
    }

    var browser = try lt.postBrowser("");
    try expectJoinRefused(&lt, browser.path(), "Origin: http://evil.test\r\n", 403);
    {
        var request_buf: [128]u8 = undefined;
        const reply = try lt.send(try std.mem.print(&request_buf, "DELETE {s} HTTP/1.1\r\nOrigin: http://evil.test\r\n\r\n", .{browser.path()}));
        try testing.expectEqual(403, try reply.status());
    }

    // still there
    var ws = try LoopClient.rejoin(&lt, browser.path());
    defer ws.deinit();
}

test "server: DELETE ends a joinable browser and closes its client with a close frame" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");

    var ws = try LoopClient.rejoin(&lt, browser.path());
    defer ws.deinit();
    _ = try ws.newPage(test_page);

    const reply = try deleteBrowser(&lt, browser.path());
    try testing.expectEqual(200, try reply.status());
    try testing.expectEqual(@as(?u16, 1000), (try ws.readToEnd()).close_code);
    try lt.runUntilNoWorkers();
}

// The clock starts when the worker attaches with no client, and again at the
// leave of its last client.
test "server: a joinable browser with no client is reaped after the timeout, not before" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    lt.server.session_timeout_ms = 300;

    const posted = lp.datetime.milliTimestamp(.boot);
    _ = try lt.postBrowser("");
    lt.runFor(150);
    try testing.expectEqual(1, lt.server.worker_pool.live);
    try lt.runUntilNoWorkers();
    try testing.expect(lp.datetime.milliTimestamp(.boot) - posted >= 300);

    var browser = try lt.postBrowser("");
    {
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        // a client holds it past the timeout
        lt.runFor(400);
        try testing.expectEqual(1, lt.server.worker_pool.live);
        try a.sendFrame(8, "");
        _ = try a.readToEnd();
    }
    const left = lp.datetime.milliTimestamp(.boot);
    lt.runFor(150);
    try testing.expectEqual(1, lt.server.worker_pool.live);
    try lt.runUntilNoWorkers();
    // the clock started at the drop, a little before `left`
    try testing.expect(lp.datetime.milliTimestamp(.boot) - left >= 250);
}

test "server: a rejoin before the deadline keeps a joinable browser" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    lt.server.session_timeout_ms = 300;
    var browser = try lt.postBrowser("");

    {
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        try a.sendFrame(8, "");
        _ = try a.readToEnd();
    }
    lt.runFor(150);
    var b = try LoopClient.rejoin(&lt, browser.path());
    defer b.deinit();
    lt.runFor(400);
    try testing.expectEqual(1, lt.server.worker_pool.live);
    const version = try b.command("Browser.getVersion", "{}", null);
    defer version.deinit();
    try testing.expect(version.value.object.get("result") != null);
}

// A leave doesn't stop the leaver's script, as in Chrome. The clock starts at
// the drop, not when the worker gets to the leave, so a browser stuck in page
// JS is still reaped, and the reaper's terminate stops the script.
test "server: a joinable browser stuck in page JS is reaped after its client left" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    lt.server.session_timeout_ms = 300;
    var browser = try lt.postBrowser("");

    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    const page = try a.newPage("about:blank");
    var command_buf: [256]u8 = undefined;
    try a.send(try std.mem.print(&command_buf, "{{\"id\":1,\"method\":\"Runtime.evaluate\",\"params\":{{\"expression\":\"while (true) {{}}\"}},\"sessionId\":\"{s}\"}}", .{page.session()}));
    lt.runFor(100);
    try sys_net.shutdown(a.socket, .send);
    try lt.runUntilNoWorkers();
    _ = try a.readToEnd();
}

// The loop decides at the drop, so a join racing the leave gets 503 (before
// the drop) or 404 (after), never the browser that is ending.
// The browser ends at its last client's leave, not at its first. A join that
// races the last leave either comes before it, and is then a client and the
// last to leave, or after it and gets 404.
test "server: closeOnLastDisconnect ends a joinable browser when its last client leaves" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("{\"closeOnLastDisconnect\":true}");

    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    var b = try LoopClient.open(&lt, browser.path());
    defer b.deinit();
    try a.sendFrame(8, "");
    try testing.expectEqual(@as(?u16, 1000), (try a.readToEnd()).close_code);
    {
        const version = try b.command("Browser.getVersion", "{}", null);
        defer version.deinit();
        try testing.expect(version.value.object.get("result") != null);
    }

    try b.sendFrame(8, "");
    switch (try LoopClient.tryOpen(&lt, browser.path(), "")) {
        .open => |c| {
            var joined = c;
            defer joined.deinit();
            const version = try joined.command("Browser.getVersion", "{}", null);
            version.deinit();
            try joined.sendFrame(8, "");
            _ = try joined.readToEnd();
        },
        .refused => |status| try testing.expectEqual(404, status),
    }
    try testing.expectEqual(@as(?u16, 1000), (try b.readToEnd()).close_code);
    try expectJoinRefused(&lt, browser.path(), "", 404);
    try lt.runUntilNoWorkers();
}

// The client pauses the request its page waits on synchronously, then leaves.
// Its leave hands the request on at once, inside the wait, and the page goes
// on, as in Chrome. In a private browser the same drop ends the browser.
test "server: a client's leave during a sync wait doesn't abort the page" {
    const Wait = enum { blocking_script, sync_xhr };
    for ([_]Wait{ .blocking_script, .sync_xhr }) |wait| {
        errdefer std.debug.print("wait: {s}\n", .{@tagName(wait)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");

        var page: LoopClient.Page = undefined;
        {
            var a = try LoopClient.rejoin(&lt, browser.path());
            defer a.deinit();
            var command_buf: [512]u8 = undefined;
            switch (wait) {
                .blocking_script => {
                    page = try a.newPage("about:blank");
                    (try a.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/sync_script.js\"}]}", page.session())).deinit();
                    try a.send(try std.mem.print(&command_buf, "{{\"id\":1,\"method\":\"Page.navigate\",\"params\":{{\"url\":\"http://127.0.0.1:9582/src/browser/tests/cdp/sync_script.html\"}},\"sessionId\":\"{s}\"}}", .{page.session()}));
                },
                .sync_xhr => {
                    page = try a.newPage(test_page);
                    try a.waitLoaded(page.session());
                    (try a.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/xhr\"}]}", page.session())).deinit();
                    // its own Runtime.evaluate runs the XHR, so the leave
                    // comes inside the evaluate, on the inspector session
                    // that runs it
                    const xhr = "const x = new XMLHttpRequest(); x.open('GET', 'http://127.0.0.1:9582/xhr', false); x.send(); window.syncStatus = x.status;";
                    try a.send(try std.mem.print(&command_buf, "{{\"id\":1,\"method\":\"Runtime.evaluate\",\"params\":{{\"expression\":{f}}},\"sessionId\":\"{s}\"}}", .{ std.json.fmt(xhr, .{}), page.session() }));
                },
            }
            (try a.waitEvent("Fetch.requestPaused")).deinit();
            try sys_net.shutdown(a.socket, .send);
            _ = try a.readToEnd();
        }

        var b = try LoopClient.rejoin(&lt, browser.path());
        defer b.deinit();
        try b.attach(&page);
        var buf: [64]u8 = undefined;
        const expression, const expected = switch (wait) {
            .blocking_script => .{ "window.syncScriptRan === true", "true" },
            .sync_xhr => .{ "window.syncStatus", "200" },
        };
        try testing.expectEqualSlices(u8, expected, try b.evaluate(page.session(), expression, &buf));
    }
}

test "server: shutdown ends a joinable browser, with or without a client" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    _ = try lt.postBrowser("");
    var browser = try lt.postBrowser("");
    var ws = try LoopClient.rejoin(&lt, browser.path());
    defer ws.deinit();
    {
        const version = try ws.command("Browser.getVersion", "{}", null);
        defer version.deinit();
    }

    lt.server.shutdown();
    // The close frame is best effort, as for a private browser: the loop
    // shuts the link's read side, and the worker may see that EOF (the
    // client's leave) before its pending terminate.
    const close_code = (try ws.readToEnd()).close_code;
    try testing.expect(close_code == null or close_code == 1001);
    try lt.runUntilNoWorkers();
    try testing.expect(lt.server.shutdown_begun);
    try testing.expectEqual(0, lt.server.liveConnections());
}

// Open fds, counted by probing.
fn countFds() usize {
    var n: usize = 0;
    for (0..4096) |fd| {
        if (std.c.fcntl(@intCast(fd), posix.F.GETFD) != -1) {
            n += 1;
        }
    }
    return n;
}

// One client's join, command and leave, ending as `i` says.
fn joinAndLeave(lt: *LoopTest, path: []const u8, i: usize) !void {
    var c = try LoopClient.rejoin(lt, path);
    defer c.deinit();
    {
        const version = try c.command("Browser.getVersion", "{}", null);
        defer version.deinit();
    }
    if (i % 2 == 0) {
        try c.sendFrame(8, "");
    } else {
        try sys_net.shutdown(c.socket, .send);
    }
    _ = try c.readToEnd();
}

// Each leave frees its client and its link with its socket, so join and leave
// cycles leave the fd count where it was. The leak check covers memory.
test "server: join and leave cycles leave no fd behind" {
    if (comptime builtin.target.os.tag != .linux) {
        return error.SkipZigTest;
    }
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");

    // whatever the first join sets up for good
    try joinAndLeave(&lt, browser.path(), 0);
    lt.runFor(20);
    const before = countFds();
    for (1..41) |i| {
        try joinAndLeave(&lt, browser.path(), i);
    }
    lt.runFor(20);
    try testing.expectEqual(before, countFds());
}

const auto_attach = "{\"autoAttach\":true,\"waitForDebuggerOnStart\":false,\"flatten\":true}";
const auto_attach_waiting = "{\"autoAttach\":true,\"waitForDebuggerOnStart\":true,\"flatten\":true}";

// The string at `path` in the JSON object `value`.
fn jsonString(value: std.json.Value, path: []const []const u8) []const u8 {
    var v = value;
    for (path) |key| {
        v = v.object.get(key) orelse return "";
    }
    return if (v == .string) v.string else "";
}

// As in Chrome 158, measured with three sockets: each client's own scopes
// decide what it hears. A new tab is attached to each client whose root
// auto-attaches, each with a session of its own, and only a client with
// discovery on hears it was created; the creator's reply follows its own
// events. A close is told on each session, and the target's end only to
// discovery. A client that asked for nothing hears nothing.
test "server: each client of a joinable browser gets its own sessions and events" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    var b = try LoopClient.open(&lt, browser.path());
    defer b.deinit();
    var c = try LoopClient.open(&lt, browser.path());
    defer c.deinit();

    (try a.command("Target.setDiscoverTargets", "{\"discover\":true}", null)).deinit();
    (try a.command("Target.setAutoAttach", auto_attach, null)).deinit();
    (try b.command("Target.setAutoAttach", auto_attach, null)).deinit();

    const create = try a.sendCommand("Target.createTarget", "{\"url\":\"about:blank\"}", null);
    (try a.expectEvent("Target.targetCreated")).deinit();
    var page_a: LoopClient.Page = blk: {
        const attached = try a.expectEvent("Target.attachedToTarget");
        defer attached.deinit();
        try testing.expectEqualSlices(u8, "", jsonString(attached.value, &.{"sessionId"}));
        break :blk .init(jsonString(attached.value, &.{ "params", "targetInfo", "targetId" }), jsonString(attached.value, &.{ "params", "sessionId" }));
    };
    {
        const created = try a.expectReply(create);
        defer created.deinit();
        try testing.expectEqualSlices(u8, page_a.target(), jsonString(created.value, &.{ "result", "targetId" }));
    }
    var page_b: LoopClient.Page = blk: {
        const attached = try b.expectEvent("Target.attachedToTarget");
        defer attached.deinit();
        break :blk .init(jsonString(attached.value, &.{ "params", "targetInfo", "targetId" }), jsonString(attached.value, &.{ "params", "sessionId" }));
    };
    try testing.expectEqualSlices(u8, page_a.target(), page_b.target());
    try testing.expect(!std.mem.eql(u8, page_a.session(), page_b.session()));

    // Each session answers its own client only.
    var buf: [64]u8 = undefined;
    try testing.expectEqualSlices(u8, "\"about:blank\"", try a.evaluate(page_a.session(), "location.href", &buf));
    try testing.expectEqualSlices(u8, "\"about:blank\"", try b.evaluate(page_b.session(), "location.href", &buf));
    {
        const foreign = try a.command("Runtime.evaluate", "{\"expression\":\"1\"}", page_b.session());
        defer foreign.deinit();
        try testing.expectEqual(-32001, foreign.value.object.get("error").?.object.get("code").?.integer);
    }

    var params_buf: [128]u8 = undefined;
    const close = try b.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page_b.target()}), null);
    (try b.expectReply(close)).deinit();
    for ([_]*LoopClient{ &a, &b }, [_][]const u8{ page_a.session(), page_b.session() }) |client, session_id| {
        {
            const detached = try client.expectEvent("Inspector.detached");
            defer detached.deinit();
            try testing.expectEqualSlices(u8, session_id, jsonString(detached.value, &.{"sessionId"}));
        }
        const detached = try client.expectEvent("Target.detachedFromTarget");
        defer detached.deinit();
        try testing.expectEqualSlices(u8, session_id, jsonString(detached.value, &.{ "params", "sessionId" }));
    }
    (try a.expectEvent("Target.targetDestroyed")).deinit();

    // Nothing else came to anyone: each one's next message is its reply.
    for ([_]*LoopClient{ &a, &b, &c }) |client| {
        const version = try client.sendCommand("Browser.getVersion", "{}", null);
        (try client.expectReply(version)).deinit();
    }
}

// A leaves, by close frame or EOF. B's sessions, on a page A attached to and
// on one A's auto-attach made, keep answering, B hears nothing of A's
// sessions, and the pages stay.
test "server: one client's leave changes nothing for another" {
    const Ending = enum { close_frame, eof };
    for ([_]Ending{ .close_frame, .eof }) |ending| {
        errdefer std.debug.print("ending: {s}\n", .{@tagName(ending)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        var b = try LoopClient.open(&lt, browser.path());
        defer b.deinit();

        var page = try b.newPage(test_page);
        try b.waitLoaded(page.session());
        var page_a = page;
        try a.attach(&page_a);
        (try a.command("Target.setAutoAttach", auto_attach, null)).deinit();
        var second = try a.newPage("about:blank");
        var buf: [128]u8 = undefined;
        _ = try a.evaluate(page_a.session(), "window.fromA = 1; 1", &buf);

        switch (ending) {
            .close_frame => try a.sendFrame(8, ""),
            .eof => try sys_net.shutdown(a.socket, .send),
        }
        _ = try a.readToEnd();

        {
            const targets_id = try b.sendCommand("Target.getTargets", "{}", null);
            const targets = try b.expectReply(targets_id);
            defer targets.deinit();
            try testing.expectEqual(2, targets.value.object.get("result").?.object.get("targetInfos").?.array.items.len);
        }
        try testing.expectEqualSlices(u8, "1", try b.evaluate(page.session(), "window.fromA", &buf));
        try b.attach(&second);
        try testing.expectEqualSlices(u8, "\"about:blank\"", try b.evaluate(second.session(), "location.href", &buf));
    }
}

// As in Chrome 158: a request pauses first at the session attached last, here
// A's, then at the one attached before it, B's, in another client, when A
// continues it or leaves.
test "server: a paused request moves on to another client's session" {
    const Hand = enum { continue_request, leave };
    for ([_]Hand{ .continue_request, .leave }) |hand| {
        errdefer std.debug.print("hand: {s}\n", .{@tagName(hand)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var b = try LoopClient.rejoin(&lt, browser.path());
        defer b.deinit();
        var a = try LoopClient.open(&lt, browser.path());
        defer a.deinit();

        var page = try b.newPage("about:blank");
        var page_a = page;
        try a.attach(&page_a);
        const patterns = "{\"patterns\":[{\"urlPattern\":\"*dom1.html\"}]}";
        (try b.command("Fetch.enable", patterns, page.session())).deinit();
        (try a.command("Fetch.enable", patterns, page_a.session())).deinit();

        var params_buf: [128]u8 = undefined;
        _ = try b.sendCommand("Page.navigate", try std.mem.print(&params_buf, "{{\"url\":\"{s}\"}}", .{test_page}), page.session());
        {
            const paused = try a.waitEvent("Fetch.requestPaused");
            defer paused.deinit();
            try testing.expectEqualSlices(u8, page_a.session(), jsonString(paused.value, &.{"sessionId"}));
            switch (hand) {
                .continue_request => (try a.command("Fetch.continueRequest", try std.mem.print(&params_buf, "{{\"requestId\":\"{s}\"}}", .{jsonString(paused.value, &.{ "params", "requestId" })}), page_a.session())).deinit(),
                .leave => {
                    try sys_net.shutdown(a.socket, .send);
                    _ = try a.readToEnd();
                },
            }
        }
        {
            const paused = try b.waitEvent("Fetch.requestPaused");
            defer paused.deinit();
            try testing.expectEqualSlices(u8, page.session(), jsonString(paused.value, &.{"sessionId"}));
            (try b.command("Fetch.continueRequest", try std.mem.print(&params_buf, "{{\"requestId\":\"{s}\"}}", .{jsonString(paused.value, &.{ "params", "requestId" })}), page.session())).deinit();
        }
        try b.waitUrl(page.session(), test_page);
    }
}

// As in Chrome 158: with two clients waiting for the debugger, a new blank
// page's navigation goes out only once both have let it go, the second by
// resuming its own session or by leaving. One resume is not enough.
test "server: a new page waits for every client that waits for the debugger" {
    const Release = enum { resume_session, leave };
    for ([_]Release{ .resume_session, .leave }) |release| {
        errdefer std.debug.print("release: {s}\n", .{@tagName(release)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        var b = try LoopClient.open(&lt, browser.path());
        defer b.deinit();

        (try a.command("Target.setAutoAttach", auto_attach_waiting, null)).deinit();
        (try b.command("Target.setAutoAttach", auto_attach_waiting, null)).deinit();
        _ = try a.sendCommand("Target.createTarget", "{\"url\":\"about:blank\"}", null);
        var sessions: [2]LoopClient.Page = undefined;
        for ([_]*LoopClient{ &a, &b }, &sessions) |client, *session| {
            const attached = try client.waitEvent("Target.attachedToTarget");
            defer attached.deinit();
            try testing.expectEqual(true, attached.value.object.get("params").?.object.get("waitingForDebugger").?.bool);
            session.* = .init(jsonString(attached.value, &.{ "params", "targetInfo", "targetId" }), jsonString(attached.value, &.{ "params", "sessionId" }));
        }

        var params_buf: [128]u8 = undefined;
        _ = try a.sendCommand("Page.navigate", try std.mem.print(&params_buf, "{{\"url\":\"{s}\"}}", .{test_page}), sessions[0].session());
        (try a.command("Runtime.runIfWaitingForDebugger", "{}", sessions[0].session())).deinit();
        lt.runFor(200);
        var buf: [128]u8 = undefined;
        try testing.expectEqualSlices(u8, "\"about:blank\"", try a.evaluate(sessions[0].session(), "location.href", &buf));

        switch (release) {
            .resume_session => (try b.command("Runtime.runIfWaitingForDebugger", "{}", sessions[1].session())).deinit(),
            .leave => {
                try sys_net.shutdown(b.socket, .send);
                _ = try b.readToEnd();
            },
        }
        try a.waitUrl(sessions[0].session(), test_page);
    }
}

// Clients that join, attach, auto-attach and leave around one that stays: the
// one that stays keeps answering, and they leave no fd behind. The leak check
// covers memory.
test "server: 500 clients joining and leaving around one that stays leave nothing behind" {
    if (comptime builtin.target.os.tag != .linux) {
        return error.SkipZigTest;
    }
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var stays = try LoopClient.rejoin(&lt, browser.path());
    defer stays.deinit();
    (try stays.command("Target.setAutoAttach", auto_attach, null)).deinit();
    var page = try stays.newPage("about:blank");

    const cycle = struct {
        fn run(t: *LoopTest, path: []const u8, target: *LoopClient.Page, i: usize) !void {
            var c = try LoopClient.open(t, path);
            defer c.deinit();
            (try c.command("Target.setAutoAttach", auto_attach, null)).deinit();
            var mine = target.*;
            try c.attach(&mine);
            var buf: [32]u8 = undefined;
            _ = try c.evaluate(mine.session(), "1", &buf);
            if (i % 3 == 0) {
                (try c.command("Target.detachFromTarget", "{}", null)).deinit();
            }
            if (i % 2 == 0) {
                try c.sendFrame(8, "");
            } else {
                try sys_net.shutdown(c.socket, .send);
            }
            _ = try c.readToEnd();
        }
    }.run;

    try cycle(&lt, browser.path(), &page, 0);
    lt.runFor(20);
    const before = countFds();
    for (1..501) |i| {
        try cycle(&lt, browser.path(), &page, i);
    }
    lt.runFor(20);
    try testing.expectEqual(before, countFds());
    var buf: [32]u8 = undefined;
    try testing.expectEqualSlices(u8, "2", try stays.evaluate(page.session(), "1 + 1", &buf));
}

// A leave frees its client and hands its link back (CDP.reap) between the
// worker's ticks. With a page open a tick waits on it for up to a second, so
// that wait ends as soon as a client has left: its socket closes and its
// slot is free at once, not up to a second later.
test "server: a client that leaves while a page is open is let go at once" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var stays = try LoopClient.rejoin(&lt, browser.path());
    defer stays.deinit();
    var page = try stays.newPage(test_page);
    try stays.waitLoaded(page.session());

    const start = lp.datetime.milliTimestamp(.boot);
    for (0..10) |_| {
        var c = try LoopClient.open(&lt, browser.path());
        defer c.deinit();
        const version = try c.command("Browser.getVersion", "{}", null);
        version.deinit();
        try c.sendFrame(8, "");
        _ = try c.readToEnd();
    }
    // Each cycle takes milliseconds; a cycle that waits out the tick takes
    // up to a second.
    try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 2000);
}

// A client that stops reading: the first send to it that can't finish within
// the deadline lets it go, once. The others' commands then neither wait for
// it again nor fail on it: a new page is attached to it by its auto-attach
// too, and the creator still gets its reply. Chrome buffers for a slow
// client instead, so its other clients never wait (measured, Chrome 158).
test "server: a client that stops reading holds the others up once, then is let go" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var b = try LoopClient.rejoin(&lt, browser.path());
    defer b.deinit();
    var a = try LoopClient.open(&lt, browser.path());
    defer a.deinit();
    // A takes little at a time, so one message fills its socket.
    const small = std.mem.toBytes(@as(c_int, 64 * 1024));
    try posix.setsockopt(a.socket, posix.SOL.SOCKET, posix.SO.RCVBUF, &small);

    var page = try b.newPage(test_page);
    try b.waitLoaded(page.session());
    var page_a = page;
    try a.attach(&page_a);
    (try a.command("Runtime.enable", "{}", page_a.session())).deinit();
    (try a.command("Target.setAutoAttach", auto_attach, null)).deinit();

    // From here A reads nothing. Each console message, which goes to A's
    // session, is larger than A's socket holds.
    const flood = "console.log('x'.repeat(8 << 20)); 1";
    var buf: [64]u8 = undefined;
    try testing.expectEqualSlices(u8, "1", try b.evaluate(page.session(), flood, &buf));

    const start = lp.datetime.milliTimestamp(.boot);
    try testing.expectEqualSlices(u8, "1", try b.evaluate(page.session(), flood, &buf));
    try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 1000);
    {
        const created = try b.command("Target.createTarget", "{\"url\":\"about:blank\"}", null);
        defer created.deinit();
        try testing.expect(created.value.object.get("result") != null);
    }

    // The browser closed A's socket: what it holds, then EOF.
    var drain: [64 * 1024]u8 = undefined;
    while (try posix.read(a.socket, &drain) != 0) {}
}

// The worker's waits on clients' sockets aren't page JS, so the watchdog,
// whose stall ends the browser for every client, doesn't count them. Two
// clients stop reading, and B's console message waits on each in turn, for
// longer in all than the watchdog allows. The browser lives on: B gets its
// result, waits on the stalled clients once, and is answered at once after.
test "server: waits on clients that stop reading don't trip the watchdog" {
    const app = testing.test_app;
    const saved = app.watchdog;
    app.watchdog = .init(1_000);
    try app.watchdog.start();
    defer {
        app.watchdog.deinit();
        app.watchdog = saved;
    }

    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var b = try LoopClient.rejoin(&lt, browser.path());
    defer b.deinit();
    var page = try b.newPage(test_page);
    try b.waitLoaded(page.session());

    var stalled: [2]LoopClient = undefined;
    var joined: usize = 0;
    defer for (stalled[0..joined]) |*c| c.deinit();
    for (&stalled) |*c| {
        c.* = try LoopClient.open(&lt, browser.path());
        joined += 1;
        const small = std.mem.toBytes(@as(c_int, 64 * 1024));
        try posix.setsockopt(c.socket, posix.SOL.SOCKET, posix.SO.RCVBUF, &small);
        var page_c = page;
        try c.attach(&page_c);
        (try c.command("Runtime.enable", "{}", page_c.session())).deinit();
    }

    // From here the two read nothing.
    const start = lp.datetime.milliTimestamp(.boot);
    const flood = try b.sendCommand("Runtime.evaluate", "{\"expression\":\"console.log('x'.repeat(8 << 20)); 1\"}", page.session());
    const flooded = try b.replyWithin(flood, 15_000);
    try testing.expect(flooded != null);
    defer flooded.?.deinit();
    try testing.expectEqual(1, flooded.?.value.object.get("result").?.object.get("result").?.object.get("value").?.integer);
    // one 5 s wait each
    try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 12_000);

    const version = try b.replyWithin(try b.sendCommand("Browser.getVersion", "{}", null), 1_000);
    try testing.expect(version != null);
    version.?.deinit();
}

// The watchdog doesn't count the worker's waits on a client's socket, but it
// still counts the page JS before and after each one. A script that spins
// longer in all than the watchdog allows, logging between spins to a client
// whose socket each message overfills, is ended as one that never logs is.
test "server: a script that logs to a client between spins still trips the watchdog" {
    const app = testing.test_app;
    const saved = app.watchdog;
    app.watchdog = .init(1_000);
    try app.watchdog.start();
    defer {
        app.watchdog.deinit();
        app.watchdog = saved;
    }

    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var b = try LoopClient.rejoin(&lt, browser.path());
    defer b.deinit();
    var page = try b.newPage(test_page);
    try b.waitLoaded(page.session());

    var reader = try LoopClient.open(&lt, browser.path());
    defer reader.deinit();
    const small = std.mem.toBytes(@as(c_int, 64 * 1024));
    try posix.setsockopt(reader.socket, posix.SOL.SOCKET, posix.SO.RCVBUF, &small);
    var page_r = page;
    try reader.attach(&page_r);
    (try reader.command("Runtime.enable", "{}", page_r.session())).deinit();

    // From here a thread takes what the reader is sent, as fast as it can.
    const draining = try std.Thread.spawn(.{}, drainSocket, .{reader.socket});
    defer draining.join();
    defer sys_net.shutdown(reader.socket, .both) catch {};

    // 8 spins of 400 ms, 3.2 s of JS in all, each followed by a message larger
    // than the reader's socket holds.
    const spinning = try b.sendCommand("Runtime.evaluate", "{\"expression\":\"for (let i = 0; i < 8; i++) { const end = Date.now() + 400; while (Date.now() < end); console.log('x'.repeat(8 << 20)); } 8\"}", page.session());
    const reply = try b.replyWithin(spinning, 15_000);
    defer if (reply) |r| r.deinit();
    const finished = blk: {
        const result = (reply orelse break :blk false).value.object.get("result") orelse break :blk false;
        const value = result.object.get("result").?.object.get("value") orelse break :blk false;
        break :blk value == .integer and value.integer == 8;
    };
    try testing.expectEqual(false, finished);
}

// Reads `socket`, as fast as it can, until it ends.
fn drainSocket(socket: posix.socket_t) void {
    var buf: [64 * 1024]u8 = undefined;
    while (true) {
        const n = posix.read(socket, &buf) catch |err| switch (err) {
            error.WouldBlock => continue,
            else => return,
        };
        if (n == 0) {
            return;
        }
    }
}

// A command that waits (LP.waitUntil, LP.waitForSelector) keeps serving the
// inbox while it runs, other clients' commands included. A teardown of its
// page or of its context there is answered at once, as in Chrome (measured,
// Chrome 158), whether sent directly or wrapped in Target.sendMessageToTarget.
// It frees nothing that command still uses: the command ends with an error
// once its page is gone, and the context goes once it has (CDP.reap). Under
// the test allocator a use after free crashes and a leak fails.
test "server: a teardown under another client's command that waits is answered at once and frees nothing it uses" {
    const Wait = enum { wait_until, wait_for_selector };
    const Teardown = enum { dispose, dispose_wrapped, close_target, close_target_wrapped, page_close, page_close_wrapped };
    for ([_]Wait{ .wait_until, .wait_for_selector }) |wait| {
        for (std.enums.values(Teardown)) |teardown| {
            errdefer std.debug.print("wait: {s}, teardown: {s}\n", .{ @tagName(wait), @tagName(teardown) });
            var lt = try LoopTest.init();
            defer lt.deinit();
            var browser = try lt.postBrowser("");
            var a = try LoopClient.rejoin(&lt, browser.path());
            defer a.deinit();
            var b = try LoopClient.open(&lt, browser.path());
            defer b.deinit();

            var page = try a.newPage("about:blank");
            var page_b = page;
            try b.attach(&page_b);
            const contexts = try b.command("Target.getBrowserContexts", "{}", null);
            defer contexts.deinit();
            var id_buf: [64]u8 = undefined;
            _ = try a.busyPage(page.session(), &a, page.session(), &id_buf);

            const waiting = switch (wait) {
                .wait_until => try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":3000}", page.session()),
                .wait_for_selector => try a.sendCommand("LP.waitForSelector", "{\"selector\":\"#never\",\"timeout\":3000}", page.session()),
            };
            lt.runFor(100);

            var params_buf: [128]u8 = undefined;
            const params = switch (teardown) {
                .dispose, .dispose_wrapped => try std.mem.print(&params_buf, "{{\"browserContextId\":\"{s}\"}}", .{contexts.value.object.get("result").?.object.get("browserContextIds").?.array.items[0].string}),
                .close_target, .close_target_wrapped => try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page.target()}),
                .page_close, .page_close_wrapped => "{}",
            };
            const closed = switch (teardown) {
                .dispose => try b.replyWithin(try b.sendCommand("Target.disposeBrowserContext", params, null), 500),
                .close_target => try b.replyWithin(try b.sendCommand("Target.closeTarget", params, null), 500),
                .page_close => try b.replyWithin(try b.sendCommand("Page.close", params, page_b.session()), 500),
                .dispose_wrapped => try b.wrappedReplyWithin(try b.sendWrapped(page_b.session(), "Target.disposeBrowserContext", params), 500),
                .close_target_wrapped => try b.wrappedReplyWithin(try b.sendWrapped(page_b.session(), "Target.closeTarget", params), 500),
                .page_close_wrapped => try b.wrappedReplyWithin(try b.sendWrapped(page_b.session(), "Page.close", params), 500),
            };
            try testing.expect(closed != null);
            defer closed.?.deinit();
            if (teardown != .dispose_wrapped) {
                // Chrome refuses a dispose sent on a page session ("Not
                // allowed"). Here it runs, and must free nothing A uses.
                try testing.expect(closed.?.value.object.get("result") != null);
            }

            // A's command ends, with an error: its page is gone.
            const waited = try a.replyWithin(waiting, 500);
            try testing.expect(waited != null);
            defer waited.?.deinit();
            try testing.expect(waited.?.value.object.get("error") != null);

            // The browser goes on: B makes a tab, in a new context after a
            // dispose, and runs script in it.
            const fresh = try b.newPage("about:blank");
            var buf: [16]u8 = undefined;
            try testing.expectEqualSlices(u8, "2", try b.evaluate(fresh.session(), "1 + 1", &buf));
        }
    }
}

// A private browser's client whose command waits (LP.waitUntil, 6 s) closes
// its page and leaves, or the server shuts down. Each ends the wait at once,
// and the browser with it.
test "server: a private browser's client that closes its page under its own wait, then leaves, is let go at once" {
    const End = enum { leave, shutdown };
    for ([_]End{ .leave, .shutdown }) |end| {
        errdefer std.debug.print("end: {s}\n", .{@tagName(end)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var a = try LoopClient.open(&lt, "/");
        defer a.deinit();
        var page = try a.newPage("about:blank");
        var id_buf: [64]u8 = undefined;
        _ = try a.busyPage(page.session(), &a, page.session(), &id_buf);

        _ = try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":6000}", page.session());
        lt.runFor(100);
        _ = try a.sendCommand("Page.close", "{}", page.session());
        const start = lp.datetime.milliTimestamp(.boot);
        switch (end) {
            .leave => try a.sendFrame(8, ""),
            .shutdown => lt.server.shutdown(),
        }
        try lt.runUntilNoWorkers();
        try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 3000);
    }
}

// C pauses, at its session, the request A's wait waits on, then closes a tab
// of its own and leaves. Its leave hands the paused request on, so A's page
// goes idle and the wait ends at once.
test "server: a client's leave after its own teardown releases another client's wait at once" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    var c = try LoopClient.open(&lt, browser.path());
    defer c.deinit();

    var page = try a.newPage("about:blank");
    var page_c = page;
    try c.attach(&page_c);
    const own = try c.newPage("about:blank");
    var id_buf: [64]u8 = undefined;
    _ = try a.busyPage(page.session(), &c, page_c.session(), &id_buf);

    const waiting = try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":6000}", page.session());
    lt.runFor(100);
    var params_buf: [64]u8 = undefined;
    _ = try c.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{own.target()}), null);
    try c.sendFrame(8, "");

    const waited = try a.replyWithin(waiting, 3000);
    try testing.expect(waited != null);
    defer waited.?.deinit();
    try testing.expect(waited.?.value.object.get("result") != null);
}

// A waits on a request it paused itself, closes another tab of its own, then
// continues the request. The continue reaches the waiting page, so the wait
// ends at once.
test "server: a teardown doesn't hold back the Fetch.continueRequest a wait needs" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();

    var page = try a.newPage("about:blank");
    const other = try a.newPage("about:blank");
    var id_buf: [64]u8 = undefined;
    const request_id = try a.busyPage(page.session(), &a, page.session(), &id_buf);

    const waiting = try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":6000}", page.session());
    lt.runFor(100);
    var params_buf: [128]u8 = undefined;
    _ = try a.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{other.target()}), null);
    _ = try a.sendCommand("Fetch.continueRequest", try std.mem.print(&params_buf, "{{\"requestId\":\"{s}\"}}", .{request_id}), page.session());

    const waited = try a.replyWithin(waiting, 3000);
    try testing.expect(waited != null);
    defer waited.?.deinit();
    try testing.expect(waited.?.value.object.get("result") != null);
}

// Under A's command that waits, B's commands run in the order B sent them, a
// teardown among them: a listing after a close no longer has the closed tab,
// and one after a create has the new one. Replies come in that order too.
test "server: a client's commands around a teardown run in its order under another client's wait" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    var b = try LoopClient.open(&lt, browser.path());
    defer b.deinit();

    var page = try a.newPage("about:blank");
    const own = try b.newPage("about:blank");
    var id_buf: [64]u8 = undefined;
    const request_id = try a.busyPage(page.session(), &a, page.session(), &id_buf);
    const waiting = try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":6000}", page.session());
    lt.runFor(100);

    var params_buf: [128]u8 = undefined;
    const closing = try b.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{own.target()}), null);
    const listing = try b.sendCommand("Target.getTargets", "{}", null);
    const creating = try b.sendCommand("Target.createTarget", "{\"url\":\"about:blank\"}", null);
    const relisting = try b.sendCommand("Target.getTargets", "{}", null);

    // Each read skips what comes before it, so a reply out of order is missed.
    const closed = try b.replyWithin(closing, 1000);
    try testing.expect(closed != null);
    defer closed.?.deinit();
    try testing.expect(closed.?.value.object.get("result") != null);
    const listed = try b.replyWithin(listing, 1000);
    try testing.expect(listed != null);
    defer listed.?.deinit();
    try testing.expectEqual(false, listsTarget(listed.?.value, own.target()));
    const created = try b.replyWithin(creating, 1000);
    try testing.expect(created != null);
    defer created.?.deinit();
    const created_id = created.?.value.object.get("result").?.object.get("targetId").?.string;
    const relisted = try b.replyWithin(relisting, 1000);
    try testing.expect(relisted != null);
    defer relisted.?.deinit();
    try testing.expectEqual(true, listsTarget(relisted.?.value, created_id));

    _ = try a.sendCommand("Fetch.continueRequest", try std.mem.print(&params_buf, "{{\"requestId\":\"{s}\"}}", .{request_id}), page.session());
    const waited = try a.replyWithin(waiting, 3000);
    try testing.expect(waited != null);
    waited.?.deinit();
}

// Whether Target.getTargets' `reply` lists `target_id`.
fn listsTarget(reply: std.json.Value, target_id: []const u8) bool {
    for (reply.object.get("result").?.object.get("targetInfos").?.array.items) |info| {
        if (std.mem.eql(u8, info.object.get("targetId").?.string, target_id)) {
            return true;
        }
    }
    return false;
}

// A client that the browser let go, because a send to it failed, has its
// commands still queued dropped with it: a tab it asked for would be made
// with a reply that can't reach it, and nobody would close it.
test "server: the queued commands of a client that was let go are dropped" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var b = try LoopClient.rejoin(&lt, browser.path());
    defer b.deinit();
    var a = try LoopClient.open(&lt, browser.path());
    defer a.deinit();
    const small = std.mem.toBytes(@as(c_int, 64 * 1024));
    try posix.setsockopt(a.socket, posix.SOL.SOCKET, posix.SO.RCVBUF, &small);

    var page = try b.newPage(test_page);
    try b.waitLoaded(page.session());
    var page_a = page;
    try a.attach(&page_a);
    (try a.command("Runtime.enable", "{}", page_a.session())).deinit();

    // From here A reads nothing. B's console message is larger than A's
    // socket holds, and while the send to A waits, A asks for a tab.
    const flood = try b.sendCommand("Runtime.evaluate", "{\"expression\":\"console.log('x'.repeat(8 << 20)); 1\"}", page.session());
    lt.runFor(100);
    _ = try a.sendCommand("Target.createTarget", "{\"url\":\"about:blank\"}", null);
    (try b.replyTo(flood)).deinit();

    const targets = try b.command("Target.getTargets", "{}", null);
    defer targets.deinit();
    try testing.expectEqual(1, targets.value.object.get("result").?.object.get("targetInfos").?.array.items.len);
}

// On a Unix socket, a client that shuts its read side makes the next send to
// it fail (EPIPE), while its write side stays open, so the loop reads no end.
// The failed send shuts the link's socket, so the loop sees one and the
// client leaves: the request paused at its Fetch goes on.
test "server: a Unix-socket client that stops taking messages leaves" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(testing.io, ".", testing.allocator);
    defer testing.allocator.free(dir);
    const path = try std.fmt.allocPrintSentinel(testing.allocator, "{s}/cdp.sock", .{dir}, 0);
    defer testing.allocator.free(path);

    var lt = try LoopTest.initUnix(path);
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var b = try LoopClient.rejoin(&lt, browser.path());
    defer b.deinit();
    var a = try LoopClient.open(&lt, browser.path());
    defer a.deinit();

    var page = try b.newPage("about:blank");
    var page_a = page;
    try a.attach(&page_a);
    (try a.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/dom1.html\"}]}", page_a.session())).deinit();
    try sys_net.shutdown(a.socket, .recv);

    const url = "http://127.0.0.1:9582/src/browser/tests/cdp/dom1.html";
    _ = try b.sendCommand("Page.navigate", "{\"url\":\"" ++ url ++ "\"}", page.session());
    try b.waitUrl(page.session(), url);
}

// A pauses a parser-blocking script, so its page waits with the script's
// caller on the stack. B closes another page: the close waits for A's page
// to go on instead of breaking its wait, so the script runs once A lets it
// go, and B's page closes after. Chrome closes B's page at once, while A's
// stays paused (measured, Chrome 158); here a page can't go while another's
// script is on the stack. B closing A's page itself ends the wait.
test "server: closing another page doesn't break a page's sync wait" {
    const Close = enum { close_target, page_close, waiting_page };
    for ([_]Close{ .close_target, .page_close, .waiting_page }) |close| {
        errdefer std.debug.print("close: {s}\n", .{@tagName(close)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        var b = try LoopClient.open(&lt, browser.path());
        defer b.deinit();

        var page = try a.newPage("about:blank");
        var other = try b.newPage("about:blank");
        (try a.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/sync_script.js\"}]}", page.session())).deinit();
        _ = try a.sendCommand("Page.navigate", "{\"url\":\"http://127.0.0.1:9582/src/browser/tests/cdp/sync_script.html\"}", page.session());
        const paused = try a.waitEvent("Fetch.requestPaused");
        defer paused.deinit();

        var params_buf: [128]u8 = undefined;
        const closing = switch (close) {
            .close_target => try b.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{other.target()}), null),
            .page_close => try b.sendCommand("Page.close", "{}", other.session()),
            .waiting_page => try b.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page.target()}), null),
        };
        // the loop queues it, and the wait sees it queued
        lt.runFor(300);

        const left = switch (close) {
            .waiting_page => other.target(),
            .close_target, .page_close => blk: {
                (try a.command("Fetch.continueRequest", try std.mem.print(&params_buf, "{{\"requestId\":\"{s}\"}}", .{jsonString(paused.value, &.{ "params", "requestId" })}), page.session())).deinit();
                var buf: [64]u8 = undefined;
                try testing.expectEqualSlices(u8, "true", try a.evaluate(page.session(), "window.syncScriptRan === true", &buf));
                break :blk page.target();
            },
        };
        (try b.replyTo(closing)).deinit();
        const targets = try b.command("Target.getTargets", "{}", null);
        defer targets.deinit();
        const infos = targets.value.object.get("result").?.object.get("targetInfos").?.array.items;
        try testing.expectEqual(1, infos.len);
        try testing.expectEqualSlices(u8, left, infos[0].object.get("targetId").?.string);
    }
}

// A page's Worker, or an iframe the page removed while its script runs, waits
// on a request A paused. B closing that page ends the wait as it does for the
// page's own script, so the close is answered at once.
test "server: closing a page ends a sync wait of its worker or of its removed iframe" {
    const fixtures = [_][]const u8{ "worker_sync.html", "discarded_sync.html" };
    for (fixtures) |fixture| {
        errdefer std.debug.print("fixture: {s}\n", .{fixture});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        var b = try LoopClient.open(&lt, browser.path());
        defer b.deinit();

        var page = try a.newPage("about:blank");
        (try a.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/sync_import.js\"}]}", page.session())).deinit();
        var params_buf: [256]u8 = undefined;
        _ = try a.sendCommand("Page.navigate", try std.mem.print(&params_buf, "{{\"url\":\"http://127.0.0.1:9582/src/browser/tests/cdp/{s}\"}}", .{fixture}), page.session());
        (try a.waitEvent("Fetch.requestPaused")).deinit();

        const closing = try b.sendCommand("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page.target()}), null);
        const closed = try b.replyWithin(closing, 2000);
        try testing.expect(closed != null);
        closed.?.deinit();
        const targets = try b.command("Target.getTargets", "{}", null);
        defer targets.deinit();
        try testing.expectEqual(0, targets.value.object.get("result").?.object.get("targetInfos").?.array.items.len);
    }
}

// A pauses a parser-blocking script of its page. A teardown of that page that
// dispatch then refuses, or that closes nothing, doesn't end the wait: one
// sent on A's session by B, on an unknown session, on B's detached session or
// on STARTUP. Nor does Page.close on B's browser session, which Chrome
// refuses with -32601 and leaves the tab open (measured, Chrome 158).
test "server: a teardown that dispatch refuses doesn't end a sync wait" {
    const Session = enum { a_page, unknown, b_detached, startup, b_browser };
    const Case = struct { method: []const u8, session: Session, code: ?i64 };
    const cases = [_]Case{
        .{ .method = "Target.closeTarget", .session = .a_page, .code = -32001 },
        .{ .method = "Target.closeTarget", .session = .unknown, .code = -32001 },
        .{ .method = "Target.closeTarget", .session = .b_detached, .code = -32001 },
        .{ .method = "Target.closeTarget", .session = .startup, .code = null },
        .{ .method = "Target.disposeBrowserContext", .session = .a_page, .code = -32001 },
        .{ .method = "Page.close", .session = .b_browser, .code = -32601 },
    };
    for (cases) |case| {
        errdefer std.debug.print("case: {s} on {s}\n", .{ case.method, @tagName(case.session) });
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        var b = try LoopClient.open(&lt, browser.path());
        defer b.deinit();

        var page = try a.newPage("about:blank");
        var params_buf: [256]u8 = undefined;
        var b_page = page;
        try b.attach(&b_page);
        (try b.command("Target.detachFromTarget", try std.mem.print(&params_buf, "{{\"sessionId\":\"{s}\"}}", .{b_page.session()}), null)).deinit();
        const b_browser = try b.command("Target.attachToBrowserTarget", "{}", null);
        defer b_browser.deinit();
        const contexts = try b.command("Target.getBrowserContexts", "{}", null);
        defer contexts.deinit();

        (try a.command("Fetch.enable", "{\"patterns\":[{\"urlPattern\":\"*/sync_script.js\"}]}", page.session())).deinit();
        _ = try a.sendCommand("Page.navigate", "{\"url\":\"http://127.0.0.1:9582/src/browser/tests/cdp/sync_script.html\"}", page.session());
        const paused = try a.waitEvent("Fetch.requestPaused");
        defer paused.deinit();

        const params = if (std.mem.eql(u8, case.method, "Target.closeTarget"))
            try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page.target()})
        else if (std.mem.eql(u8, case.method, "Target.disposeBrowserContext"))
            try std.mem.print(&params_buf, "{{\"browserContextId\":\"{s}\"}}", .{contexts.value.object.get("result").?.object.get("browserContextIds").?.array.items[0].string})
        else
            "{}";
        const closing = try b.sendCommand(case.method, params, switch (case.session) {
            .a_page => page.session(),
            .unknown => "SID-NOPE",
            .b_detached => b_page.session(),
            .startup => "STARTUP",
            .b_browser => jsonString(b_browser.value, &.{ "result", "sessionId" }),
        });
        // the loop queues it, and the wait sees it queued
        lt.runFor(300);

        var continue_buf: [128]u8 = undefined;
        (try a.command("Fetch.continueRequest", try std.mem.print(&continue_buf, "{{\"requestId\":\"{s}\"}}", .{jsonString(paused.value, &.{ "params", "requestId" })}), page.session())).deinit();
        const reply = try b.replyTo(closing);
        defer reply.deinit();
        const code: ?i64 = if (reply.value.object.get("error")) |err| err.object.get("code").?.integer else null;
        try testing.expectEqual(case.code, code);

        var buf: [64]u8 = undefined;
        try testing.expectEqualSlices(u8, "true", try a.evaluate(page.session(), "window.syncScriptRan === true", &buf));
        const targets = try b.command("Target.getTargets", "{}", null);
        defer targets.deinit();
        const infos = targets.value.object.get("result").?.object.get("targetInfos").?.array.items;
        try testing.expectEqual(1, infos.len);
        try testing.expectEqualSlices(u8, page.target(), infos[0].object.get("targetId").?.string);
    }
}

// Once a browser's last page closes or its context is disposed, no page JS can
// run: Driver.tick falls back to http_client.tick without entering Runner._tick.
// If the watchdog heartbeat stays armed there, non-poll time across pageless
// commands accumulates until the watchdog kills the browser.
test "server: a pageless browser after closing its last page does not trip the watchdog" {
    const CloseKind = enum { dispose_context, close_target };
    for ([_]CloseKind{ .dispose_context, .close_target }) |kind| {
        errdefer std.debug.print("kind: {s}\n", .{@tagName(kind)});
        const app = testing.test_app;
        const saved = app.watchdog;
        app.watchdog = .init(1_000);
        try app.watchdog.start();
        defer {
            app.watchdog.deinit();
            app.watchdog = saved;
        }

        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();

        // Create a blank page so Runner._tick arms the watchdog heartbeat; no JS runs.
        var page = try a.newPage("about:blank");
        lt.runFor(50);

        // Close the only page or dispose the context so Driver.pageWait returns null.
        var params_buf: [128]u8 = undefined;
        switch (kind) {
            .close_target => {
                (try a.command("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page.target()}), null)).deinit();
                // Wait for the current 1 s waitForFrameCDP tick to return.
                lt.runFor(1_100);
            },
            .dispose_context => {
                const contexts = try a.command("Target.getBrowserContexts", "{}", null);
                defer contexts.deinit();
                const ctx_id = contexts.value.object.get("result").?.object.get("browserContextIds").?.array.items[0].string;
                (try a.command("Target.disposeBrowserContext", try std.mem.print(&params_buf, "{{\"browserContextId\":\"{s}\"}}", .{ctx_id}), null)).deinit();
            },
        }

        const Poller = struct {
            sock: posix.socket_t,
            stop: std.atomic.Value(bool) = .init(false),
            closed: std.atomic.Value(bool) = .init(false),
            calls: usize = 0,

            fn run(self: *@This()) void {
                var reader = WS.ReaderNoMask.init(testing.allocator, 64 * 1024) catch return;
                defer reader.deinit();
                const payload = "{\"id\":1,\"method\":\"Target.getTargets\",\"params\":{}}";
                var frame: [128]u8 = undefined;
                frame[0] = 0x81;
                frame[1] = 0x80 | @as(u8, @intCast(payload.len));
                frame[2..6].* = .{ 0, 0, 0, 0 };
                @memcpy(frame[6..][0..payload.len], payload);
                const msg_bytes = frame[0 .. 6 + payload.len];

                while (!self.stop.load(.acquire)) {
                    for (0..8) |_| {
                        sys_net.writeAll(self.sock, msg_bytes) catch {
                            self.closed.store(true, .release);
                            return;
                        };
                    }
                    var got: usize = 0;
                    while (got < 8 and !self.stop.load(.acquire)) {
                        if (reader.next() catch {
                            self.closed.store(true, .release);
                            return;
                        }) |msg| {
                            if (msg.type == .close) {
                                self.closed.store(true, .release);
                                return;
                            }
                            if (msg.type == .text) {
                                got += 1;
                                self.calls += 1;
                            }
                            continue;
                        }
                        reader.compact();
                        var pfd = [_]posix.pollfd{.{ .fd = self.sock, .events = posix.POLL.IN, .revents = 0 }};
                        const r = posix.poll(&pfd, 50) catch {
                            self.closed.store(true, .release);
                            return;
                        };
                        if (r == 0) continue;
                        const n = posix.read(self.sock, reader.readBuf()) catch |err| switch (err) {
                            error.WouldBlock => continue,
                            else => {
                                self.closed.store(true, .release);
                                return;
                            },
                        };
                        if (n == 0) {
                            self.closed.store(true, .release);
                            return;
                        }
                        reader.len += n;
                    }
                }
            }
        };

        var poller: Poller = .{ .sock = a.socket };
        const thread = try std.Thread.spawn(.{}, Poller.run, .{&poller});
        const run_end = lp.datetime.milliTimestamp(.boot) + 4_000;
        while (lp.datetime.milliTimestamp(.boot) < run_end and !poller.closed.load(.acquire)) {
            lt.turn();
        }
        poller.stop.store(true, .release);
        thread.join();

        try testing.expect(poller.calls > 0);
        try testing.expectEqual(false, poller.closed.load(.acquire));
    }
}

// A browser with no page is still watched. A client that sends a page's
// creation and a script for it in one batch has the script run in the drain
// that creates the page, before the worker's loop ticks it. An endless one is
// ended as on any other page, on a browser that never had a page and on one
// whose last page closed.
test "server: a script sent with its page's creation to a pageless browser still trips the watchdog" {
    const Start = enum { fresh, after_close };
    for ([_]Start{ .fresh, .after_close }) |start| {
        errdefer std.debug.print("start: {s}\n", .{@tagName(start)});
        const app = testing.test_app;
        const saved = app.watchdog;
        app.watchdog = .init(1_000);
        try app.watchdog.start();
        defer {
            app.watchdog.deinit();
            app.watchdog = saved;
        }

        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();

        // Each browser numbers its sessions from 1.
        var session_id: []const u8 = "SID-1";
        if (start == .after_close) {
            const page = try a.newPage("about:blank");
            var params_buf: [128]u8 = undefined;
            (try a.command("Target.closeTarget", try std.mem.print(&params_buf, "{{\"targetId\":\"{s}\"}}", .{page.target()}), null)).deinit();
            // until the worker's loop is past its wait on the closed page
            lt.runFor(1_100);
            session_id = "SID-2";
        }

        // One batch: no loop turn until all three are sent.
        _ = try a.sendCommand("Target.setAutoAttach", "{\"autoAttach\":true,\"waitForDebuggerOnStart\":false,\"flatten\":true}", null);
        _ = try a.sendCommand("Target.createTarget", "{\"url\":\"about:blank\"}", null);
        _ = try a.sendCommand("Runtime.evaluate", "{\"expression\":\"for (;;) {}\"}", session_id);

        // The watchdog ends the script, and with it the browser, which hangs up.
        const end = lp.datetime.milliTimestamp(.boot) + 5_000;
        while (try a.textBefore(end)) |_| {}
        try testing.expect(lp.datetime.milliTimestamp(.boot) < end);
    }
}

// While A waits in LP.waitUntil, B disposes the browser context, waits for its
// reply (not pipelining), and then calls Target.createTarget. If another
// client's commands are queued behind B's dispose, drainInbox(.all) keeps
// popping at command_depth >= 2 and refuses B's createTarget with -32000 even
// though disposeBrowserContext already replied {}.
test "server: Target.createTarget after awaiting Target.disposeBrowserContext succeeds while another client waits" {
    var lt = try LoopTest.init();
    defer lt.deinit();
    var browser = try lt.postBrowser("");
    var a = try LoopClient.rejoin(&lt, browser.path());
    defer a.deinit();
    var b = try LoopClient.open(&lt, browser.path());
    defer b.deinit();
    var c = try LoopClient.open(&lt, browser.path());
    defer c.deinit();

    var page = try a.newPage("about:blank");
    const contexts = try b.command("Target.getBrowserContexts", "{}", null);
    defer contexts.deinit();
    var id_buf: [64]u8 = undefined;
    _ = try a.busyPage(page.session(), &a, page.session(), &id_buf);

    const waiting = try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":3000}", page.session());
    lt.runFor(100);

    const ClientB = struct {
        sock: posix.socket_t,
        dispose_id: i64,
        got_dispose_reply: bool = false,
        got_create_reply: std.atomic.Value(bool) = .init(false),
        got_error: bool = false,
        err_msg: [256]u8 = undefined,
        err_len: usize = 0,

        fn readMsg(sock: posix.socket_t, reader: *WS.ReaderNoMask) ?[]const u8 {
            const deadline = lp.datetime.milliTimestamp(.boot) + 2_000;
            while (true) {
                if (reader.next() catch return null) |msg| {
                    if (msg.type != .text) continue;
                    return msg.data;
                }
                reader.compact();
                const now = lp.datetime.milliTimestamp(.boot);
                if (now >= deadline) return null;
                var pfd = [_]posix.pollfd{.{ .fd = sock, .events = posix.POLL.IN, .revents = 0 }};
                const r = posix.poll(&pfd, @intCast(deadline - now)) catch return null;
                if (r == 0) return null;
                const n = posix.read(sock, reader.readBuf()) catch |err| switch (err) {
                    error.WouldBlock => continue,
                    else => return null,
                };
                if (n == 0) return null;
                reader.len += n;
            }
        }

        fn run(self: *@This()) void {
            var reader = WS.ReaderNoMask.init(testing.allocator, 64 * 1024) catch return;
            defer reader.deinit();
            while (readMsg(self.sock, &reader)) |data| {
                const parsed = std.json.parseFromSlice(std.json.Value, testing.allocator, data, .{}) catch continue;
                defer parsed.deinit();
                if (parsed.value.object.get("id")) |id| {
                    if (id.integer == self.dispose_id) {
                        self.got_dispose_reply = true;
                        break;
                    }
                }
            }
            if (!self.got_dispose_reply) return;

            // Strictly sequential: send Target.createTarget only after receiving dispose's reply.
            const payload = "{\"id\":9999,\"method\":\"Target.createTarget\",\"params\":{\"url\":\"about:blank\"}}";
            var frame_buf: [256]u8 = undefined;
            frame_buf[0] = 0x81;
            frame_buf[1] = 0x80 | @as(u8, @intCast(payload.len));
            frame_buf[2..6].* = .{ 0, 0, 0, 0 };
            @memcpy(frame_buf[6..][0..payload.len], payload);
            sys_net.writeAll(self.sock, frame_buf[0 .. 6 + payload.len]) catch return;

            while (readMsg(self.sock, &reader)) |data| {
                const parsed = std.json.parseFromSlice(std.json.Value, testing.allocator, data, .{}) catch continue;
                defer parsed.deinit();
                if (parsed.value.object.get("id")) |id| {
                    if (id.integer == 9999) {
                        if (parsed.value.object.get("error")) |e| {
                            self.got_error = true;
                            const s = std.mem.print(&self.err_msg, "{f}", .{std.json.fmt(e, .{})}) catch "";
                            self.err_len = s.len;
                        }
                        self.got_create_reply.store(true, .release);
                        return;
                    }
                }
            }
        }
    };

    var cb: ClientB = .{ .sock = b.socket, .dispose_id = b.next_id + 1 };
    const tb = try std.Thread.spawn(.{}, ClientB.run, .{&cb});
    lp.io.sleep(.fromMilliseconds(10), .awake) catch {};

    var params_buf: [128]u8 = undefined;
    const ctx_id = contexts.value.object.get("result").?.object.get("browserContextIds").?.array.items[0].string;
    const dispose_params = try std.mem.print(&params_buf, "{{\"browserContextId\":\"{s}\"}}", .{ctx_id});
    const dispose_id = try b.sendCommand("Target.disposeBrowserContext", dispose_params, null);
    try testing.expectEqual(cb.dispose_id, dispose_id);
    // Harmless commands from C behind B's dispose keep LP.waitUntil's
    // drainInbox(.all) running while B receives {} and sends Target.createTarget.
    for (0..4000) |_| {
        _ = try c.sendCommand("Browser.getVersion", "{}", null);
    }

    const end = lp.datetime.milliTimestamp(.boot) + 2_000;
    while (lp.datetime.milliTimestamp(.boot) < end and !cb.got_create_reply.load(.acquire)) {
        lt.turn();
    }
    tb.join();

    errdefer std.debug.print("createTarget error: {s}\n", .{cb.err_msg[0..cb.err_len]});
    try testing.expect(cb.got_dispose_reply);
    try testing.expect(cb.got_create_reply.load(.acquire));
    try testing.expectEqual(false, cb.got_error);

    const waited = try a.replyWithin(waiting, 1_000);
    try testing.expect(waited != null);
    waited.?.deinit();
}

// B sends Target.createTarget right behind its dispose of the context A's
// command waits in, without reading the dispose's answer. The dispose ends
// A's command, and the create runs once it has. As in Chrome (measured,
// Chrome 158) it makes the tab, here in a new context.
test "server: a create pipelined right behind a dispose under another client's wait makes the tab" {
    const Wait = enum { wait_until, wait_for_selector };
    for ([_]Wait{ .wait_until, .wait_for_selector }) |wait| {
        errdefer std.debug.print("wait: {s}\n", .{@tagName(wait)});
        var lt = try LoopTest.init();
        defer lt.deinit();
        var browser = try lt.postBrowser("");
        var a = try LoopClient.rejoin(&lt, browser.path());
        defer a.deinit();
        var b = try LoopClient.open(&lt, browser.path());
        defer b.deinit();
        try b.noDelay();

        var page = try a.newPage("about:blank");
        const contexts = try b.command("Target.getBrowserContexts", "{}", null);
        defer contexts.deinit();
        var id_buf: [64]u8 = undefined;
        _ = try a.busyPage(page.session(), &a, page.session(), &id_buf);
        const waiting = switch (wait) {
            .wait_until => try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":6000}", page.session()),
            .wait_for_selector => try a.sendCommand("LP.waitForSelector", "{\"selector\":\"#never\",\"timeout\":6000}", page.session()),
        };
        lt.runFor(100);

        var params_buf: [128]u8 = undefined;
        const context_id = contexts.value.object.get("result").?.object.get("browserContextIds").?.array.items[0].string;
        const disposing = try b.sendCommand("Target.disposeBrowserContext", try std.mem.print(&params_buf, "{{\"browserContextId\":\"{s}\"}}", .{context_id}), null);
        const creating = try b.sendCommand("Target.createTarget", "{\"url\":\"about:blank\"}", null);

        const disposed = try b.replyWithin(disposing, 500);
        try testing.expect(disposed != null);
        defer disposed.?.deinit();
        try testing.expect(disposed.?.value.object.get("result") != null);
        const created = try b.replyWithin(creating, 500);
        try testing.expect(created != null);
        defer created.?.deinit();
        errdefer std.debug.print("createTarget: {f}\n", .{std.json.fmt(created.?.value, .{})});
        try testing.expect(created.?.value.object.get("result") != null);

        const waited = try a.replyWithin(waiting, 500);
        try testing.expect(waited != null);
        defer waited.?.deinit();
        try testing.expect(waited.?.value.object.get("error") != null);

        // The new tab runs script.
        var fresh: LoopClient.Page = .init(created.?.value.object.get("result").?.object.get("targetId").?.string, "");
        try b.attach(&fresh);
        var buf: [16]u8 = undefined;
        try testing.expectEqualSlices(u8, "2", try b.evaluate(fresh.session(), "1 + 1", &buf));
    }
}

// A client leaves right behind its dispose of the context a command waits in:
// B under A's wait on a shared browser, or A under its own wait on a private
// one. Its close or hang-up comes while the drain that ran the dispose has
// stopped for the waiting command to end, and is handled once it has: the
// client is let go at once, not after the wait's 6 s.
test "server: a client that leaves right behind a dispose under a wait is let go at once" {
    const Kind = enum { shared, private };
    const Leave = enum { close, hang_up };
    for ([_]Kind{ .shared, .private }) |kind| {
        for ([_]Leave{ .close, .hang_up }) |leave| {
            errdefer std.debug.print("kind: {s}, leave: {s}\n", .{ @tagName(kind), @tagName(leave) });
            var lt = try LoopTest.init();
            defer lt.deinit();
            var browser = switch (kind) {
                .shared => try lt.postBrowser(""),
                .private => undefined,
            };
            var a = switch (kind) {
                .shared => try LoopClient.rejoin(&lt, browser.path()),
                .private => try LoopClient.open(&lt, "/"),
            };
            defer a.deinit();
            var b = switch (kind) {
                .shared => try LoopClient.open(&lt, browser.path()),
                .private => undefined,
            };
            defer if (kind == .shared) b.deinit();
            const leaver = switch (kind) {
                .shared => &b,
                .private => &a,
            };
            try leaver.noDelay();

            var page = try a.newPage("about:blank");
            const contexts = try a.command("Target.getBrowserContexts", "{}", null);
            defer contexts.deinit();
            var id_buf: [64]u8 = undefined;
            _ = try a.busyPage(page.session(), &a, page.session(), &id_buf);
            const waiting = try a.sendCommand("LP.waitUntil", "{\"until\":\"networkidle\",\"timeout\":6000}", page.session());
            lt.runFor(100);

            var params_buf: [128]u8 = undefined;
            const context_id = contexts.value.object.get("result").?.object.get("browserContextIds").?.array.items[0].string;
            const start = lp.datetime.milliTimestamp(.boot);
            _ = try leaver.sendCommand("Target.disposeBrowserContext", try std.mem.print(&params_buf, "{{\"browserContextId\":\"{s}\"}}", .{context_id}), null);
            switch (leave) {
                .close => try leaver.sendFrame(8, ""),
                .hang_up => try sys_net.shutdown(leaver.socket, .send),
            }

            switch (kind) {
                .private => try lt.runUntilNoWorkers(),
                // B's socket ends once the browser has let B go.
                .shared => while (try b.textBefore(start + 2_000)) |_| {},
            }
            try testing.expect(lp.datetime.milliTimestamp(.boot) - start < 2_000);

            if (kind == .shared) {
                const waited = try a.replyWithin(waiting, 500);
                try testing.expect(waited != null);
                defer waited.?.deinit();
                try testing.expect(waited.?.value.object.get("error") != null);
            }
        }
    }
}
