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

const lp = @import("lightpanda");

const Inbox = @import("../Inbox.zig");
const HttpClient = @import("../network/HttpClient.zig");
const Browser = @import("../browser/Browser.zig");
const Session = @import("../browser/Session.zig");

const WS = @import("WS.zig");
const Link = @import("Link.zig");

const CDP = @import("cdp/CDP.zig");
const BiDi = @import("bidi/BiDi.zig");
const http_command = @import("bidi/http_command.zig");

const log = lp.log;

// Parts of the driver are owned by the server loop, parts are owned by
// the worker thread. The run loop reads messages and pushes to the inbox,
// the worker mostly just writes to the socket.
const Driver = @This();

// Doubles as the metrics label
pub const Protocol = enum { cdp, bidi };

const Impl = union(Protocol) {
    cdp: *CDP,
    bidi: *BiDi,
};

impl: Impl,

browser: *Browser,

// The worker's mailbox, owned by the loop's connection slot (it outlives
// the link). The loop pushes, the worker's HttpClient drains through us.
inbox: *Inbox,

// The protocol's log scope, so shared code still logs as .cdp / .bidi.
scope: log.Scope,

pub fn init(impl: Impl, inbox: *Inbox) Driver {
    return switch (impl) {
        inline else => |d, tag| .{
            .impl = impl,
            .inbox = inbox,
            .browser = &d.browser, // browser will still be undefined at this point, but its address is known
            .scope = @field(log.Scope, @tagName(tag)), // The tag names line up with the log scopes of the same name.
        },
    };
}

// server loop. Whether losing the link ends the worker.
pub fn connectionScoped(self: *const Driver) bool {
    return switch (self.impl) {
        .cdp => |cdp| cdp.kind == .private, // a shared browser outlives its clients
        .bidi => |bidi| bidi.mode == .bidi_only, // depends if this is BiDi-only WebDriver session
    };
}

// Worker thread, in sync wait `wait`. Whether queued `msg`, which the wait
// can't dispatch, ends it.
pub fn interruptsSyncWait(self: *const Driver, msg: *Inbox.Message, wait: *const HttpClient.SyncWait) bool {
    return switch (self.impl) {
        .cdp => |cdp| switch (cdp.kind) {
            .private => HttpClient.isSyncWaitInterrupt(msg),
            .shared => cdp.interruptsSyncWait(msg, wait),
        },
        .bidi => HttpClient.isSyncWaitInterrupt(msg),
    };
}

// server loop. The loop shuts the link's read side itself (Server.Worker
// owns that pointer); this only stops the JS.
pub fn shutdown(self: *const Driver) void {
    self.browser.env.requestTerminate();
}

// server loop. Something was pushed to the inbox; wake the worker from its poll.
pub fn wakeup(self: *const Driver) void {
    self.browser.http_client.handles.wakeup() catch |err| {
        log.err(self.scope, "wakeup", .{ .err = err });
    };
}

// Worker thread. The link of WebSocket `client`, while its client is live.
// Note that (for bidi at least) the link can come and go
fn link(self: *const Driver, client: Inbox.ClientId) ?*Link {
    return switch (self.impl) {
        .cdp => |cdp| (cdp.liveClient(client) orelse return null).link,
        .bidi => |bidi| bidi.link,
    };
}

// Worker thread. Sends `frame` on every live link, best effort.
fn sendAll(self: *const Driver, frame: []const u8) void {
    switch (self.impl) {
        .cdp => |cdp| for (cdp.clients.values()) |client| {
            if (client.state == .live) {
                client.link.send(frame) catch |err| {
                    log.debug(self.scope, "close frame", .{ .err = err });
                };
            }
        },
        .bidi => |bidi| if (bidi.link) |l| {
            l.send(frame) catch |err| {
                log.debug(self.scope, "close frame", .{ .err = err });
            };
        },
    }
}

// Worker thread. We're processing messages from the inbox.
pub fn onMessage(self: *const Driver, msg: *Inbox.Message) anyerror!void {
    return switch (self.impl) {
        .cdp => |cdp| cdp.onMessage(msg.client, &msg.payload.cdp),
        .bidi => |bidi| bidi.onMessage(&msg.payload.bidi),
    };
}

// Worker Thread. We're processing messages from the inbox.
pub fn onPing(self: *const Driver, client: Inbox.ClientId, body: []const u8) void {
    const l = self.link(client) orelse return;
    l.sendPong(body) catch |err| {
        log.debug(self.scope, "pong", .{ .err = err });
    };
}

// Worker Thread. The worker is being given a link
pub fn onLink(self: *const Driver, l: *Link) void {
    const adopted = switch (self.impl) {
        .bidi => |bidi| bidi.adoptLink(l),
        // a client joins a shared browser; a private one has its link
        .cdp => |cdp| cdp.join(l),
    };
    if (adopted == false) {
        log.err(self.scope, "unexpected link", .{});
        // the loop reads it until it has it back
        l.worker.releaseLink(l);
        l.destroy();
    }
}

// Worker Thread. An HTTP WebDriver command; its connection waits on our answer.
pub fn onHttp(self: *const Driver, command: http_command.Command) void {
    switch (self.impl) {
        .bidi => |bidi| bidi.onHttpCommand(command),
        .cdp => {
            if (comptime lp.IS_DEBUG) {
                lp.assert(false, "Driver.onHttp cdp", .{});
            }
        },
    }
}

// Worker Thread. WebSocket `client` is closing. Should we kill the worker?
// That's up to the implementation (hint: for CDP, it's "yes" for a private
// browser and for WebDriver it's "yes" for a BiDi-only session)
pub fn onClose(self: *const Driver, client: Inbox.ClientId) bool {
    if (self.link(client)) |l| {
        l.send(&WS.CLOSE_NORMAL) catch |err| {
            log.debug(self.scope, "close reply", .{ .err = err });
        };
    }
    return self.onDisconnect(client, null);
}

// Worker Thread. Unlike onClose, this is an unconditional termination:
// DELETE /session/{id}, DELETE /devtools/browser/{id}, or the idle reaper.
pub fn onQuit(self: *const Driver) void {
    self.sendAll(&WS.CLOSE_NORMAL);
    log.info(self.scope, "session ended", .{});
}

// Worker Thread. Returns true when the worker is done.
pub fn onDisconnect(self: *const Driver, client: Inbox.ClientId, err: ?anyerror) bool {
    if (err) |e| {
        if (WS.errorReply(e)) |close_frame| {
            if (self.link(client)) |l| {
                l.send(close_frame) catch {};
            }
        }
    }
    log.info(self.scope, "disconnect", .{ .err = err });
    return switch (self.impl) {
        .cdp => |cdp| cdp.disconnect(client),
        .bidi => |bidi| bidi.onLinkGone(),
    };
}

// Worker thread.
pub fn run(self: *const Driver) void {
    self.attach(); // make HttpClient aware of our inbox
    defer self.detach(); // make HttpClient forget our inbox
    while (self.step()) {}
}

// Worker thread. One pass of the worker loop: a tick, then, with nothing on
// the stack, freeing what ended during it (see CDP.reap). Returns false once
// the worker is done.
pub fn step(self: *const Driver) bool {
    const alive = self.tick() catch |err| {
        log.err(self.scope, "tick", .{ .err = err });
        return false;
    };
    if (alive) {
        switch (self.impl) {
            .cdp => |cdp| cdp.reap(),
            .bidi => {},
        }
    }
    return alive;
}

// Worker thread. Something ended that only the next step frees (CDP.reap):
// the page wait of this tick ends early for it.
pub fn reapDue(self: *const Driver) bool {
    return switch (self.impl) {
        .cdp => |cdp| cdp.reap_due,
        .bidi => false,
    };
}

// Worker thread. A command on the stack can only end, so a drain inside it
// stops (see CDP.unwinding).
pub fn unwinding(self: *const Driver) bool {
    return switch (self.impl) {
        .cdp => |cdp| cdp.unwinding(),
        .bidi => false,
    };
}

// Worker thread. Tell the http_client about us (so it can monitor our inbox)
pub fn attach(self: *const Driver) void {
    self.browser.http_client.driver = self.*;
}

// Worker thread.
pub fn detach(self: *const Driver) void {
    self.browser.http_client.driver = null;
}

// One iteration of the worker loop. Returns false to disconnect.
fn tick(self: *const Driver) !bool {
    if (self.browser.env.terminatePending()) {
        // Our own requestTerminate from Server.dropWebSocket: the peer is gone or
        // sent garbage. Report it with its own close code, nothing to warn
        // about. Pops close/disconnect only: nothing else may be dispatched
        // in a shutting-down state.
        self.browser.http_client.drainTerminal() catch |err| switch (err) {
            error.ClientDisconnected => return false,
        };

        // Anything else means someone decided this browser must die (e.g.
        // shutdown, or the heap limit was reached).
        log.warn(self.scope, "closing connection", .{ .reason = "pending terminate" });
        // The worker thread is the sole writer of its sockets, so sending
        // the close frame here can't interleave with another write.
        self.sendAll(&WS.CLOSE_GOING_AWAY);
        return false;
    }

    // Liveness is enforced by TCP keepalive configured in
    // Server.configureSocket; the wakeup lets V8 run or terminate.
    const wait_ms: u32 = 1000; // 1s

    if (self.pageWait()) |wait| {
        var runner = wait.session.runner(.{});
        runner.waitForFrameCDP(wait.frame_id, wait_ms, .done) catch |err| switch (err) {
            error.ClientDisconnected => return false,
            else => return err,
        };
        return true;
    }

    // No active page yet (or a teardown is in flight). Fall back to ticking
    // the http client directly so commands still get dispatched. No JS runs
    // here, so this arms the watchdog as a Runner tick does: a command in this
    // drain that makes a page and runs its script is watched.
    self.browser.http_client.heartbeat.touch();
    _ = self.browser.http_client.tick(wait_ms) catch |err| switch (err) {
        error.ClientDisconnected => return false,
        else => {
            log.err(self.scope, "http tick", .{ .err = err });
            return false;
        },
    };
    return true;
}

const PageWait = struct {
    session: *Session,
    frame_id: u32,
};

// The page this connection's tick should wait on, null when there isn't one.
fn pageWait(self: *const Driver) ?PageWait {
    switch (self.impl) {
        .cdp => |cdp| {
            // Any page: the runner ticks every page of the session.
            const bc = &(cdp.browser_context orelse return null);
            for (bc.targets.items) |target| {
                const page = target.pageHandle() orelse continue;
                return .{ .session = bc.session, .frame_id = page.frame_id };
            }
            return null;
        },
        .bidi => |bidi| {
            const context = bidi.browsing_context orelse return null;
            return .{ .session = bidi.user_context.session, .frame_id = context.frame_id };
        },
    }
}
