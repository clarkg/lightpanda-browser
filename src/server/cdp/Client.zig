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

//! One CDP connection to a browser, and the state Chrome keeps per
//! connection: its scopes, the STARTUP placeholder and its browser sessions.
//! Its page sessions sit with the browser context's, each naming its client
//! (BrowserContext.AttachedSession.client). Another client can't name them.

const std = @import("std");
const lp = @import("lightpanda");

const CDP = @import("CDP.zig");
const Link = @import("../Link.zig");
const Inbox = @import("../../Inbox.zig");

const log = lp.log;

const Client = @This();

// Its link's number (Link.client), which the loop never gives again, so a
// record that names a client that left never names a new one. A private
// browser's one client is 0: the loop numbers that link only after the worker
// made it (see CDP.liveClient).
pub const Id = Inbox.ClientId;

id: Id,
cdp: *CDP,
// The worker is its only writer.
link: *Link,

// Leaving once phase 1 of its leave ran (CDP.leave): nothing more is sent to
// it, and none of its messages resolve. CDP.reap hands its link back to the
// loop and frees it.
state: enum { live, leaving } = .live,

// Target.setAutoAttach and Target.setDiscoverTargets sent with no session.
// Each browser session has its own (see browser_sessions).
root_scope: CDP.Scope = .{},

// The placeholder page target Target.setAutoAttach announces (see
// CDP.dispatchStartupCommand). Once closed, it isn't announced again.
startup_target: enum { none, attached, closed } = .none,

// Sessions from Target.attachToBrowserTarget, one per call, in attach order,
// each with its own scope. Distinct from the page sessions as they target the
// browser itself and outlive any browser context.
browser_sessions: std.ArrayList(CDP.BrowserSession) = .empty,

// Takes `link` on success.
pub fn create(cdp: *CDP, link: *Link) !*Client {
    const self = try cdp.allocator.create(Client);
    self.* = .{ .id = link.client, .cdp = cdp, .link = link };
    return self;
}

pub fn destroy(self: *Client) void {
    const allocator = self.cdp.allocator;
    self.browser_sessions.deinit(allocator);
    self.link.destroy();
    allocator.destroy(self);
}

pub fn sendJSON(self: *Client, message: anytype, opts: CDP.SendJSONOpts) !void {
    if (self.state == .leaving) {
        return;
    }
    try self.link.sendJSON(message, .{
        .size_hint = opts.size_hint,
        .stringify = .{ .emit_null_optional_fields = false },
    });
}

pub fn sendEvent(self: *Client, method: []const u8, p: anytype, opts: CDP.SendEventOpts) !void {
    return self.sendJSON(.{
        .method = method,
        .params = if (comptime @typeInfo(@TypeOf(p)) == .null) struct {}{} else p,
        .sessionId = opts.session_id,
    }, .{});
}

// The index of browser session `session_id` in browser_sessions.
pub fn findBrowserSession(self: *const Client, session_id: []const u8) ?usize {
    for (self.browser_sessions.items, 0..) |*browser_session, i| {
        if (std.mem.eql(u8, browser_session.id.slice(), session_id)) {
            return i;
        }
    }
    return null;
}

// Whether `session_id` names one of this client's browser or page sessions.
pub fn ownsSession(self: *const Client, session_id: []const u8) bool {
    if (self.findBrowserSession(session_id) != null) {
        return true;
    }
    const bc = if (self.cdp.browser_context) |*bc| bc else return false;
    return bc.findSession(self, session_id) != null;
}

// This is hacky x 2. First, we create the JSON payload by gluing the
// session_id onto it. Second, we're much more client/websocket aware than
// we should be.
pub fn sendInspectorMessage(self: *Client, msg: []const u8, session_id: []const u8) !void {
    if (self.state == .leaving) {
        return;
    }
    const allocator = self.link.acquireSendArena();
    defer self.link.releaseSendArena();

    const field = ",\"sessionId\":\"";

    // + 1 for the closing quote after the session id
    // + 10 for the max websocket header
    const message_len = msg.len + session_id.len + 1 + field.len + 10;

    var buf: std.ArrayList(u8) = .empty;
    buf.ensureTotalCapacityPrecise(allocator, message_len) catch |err| {
        log.err(.cdp, "inspector buffer", .{ .err = err });
        return;
    };

    // reserve 10 bytes for websocket header
    buf.appendSliceAssumeCapacity(&.{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 });

    // -1  because we don't want the closing brace '}'
    buf.appendSliceAssumeCapacity(msg[0 .. msg.len - 1]);
    buf.appendSliceAssumeCapacity(field);
    buf.appendSliceAssumeCapacity(session_id);
    buf.appendSliceAssumeCapacity("\"}");
    if (comptime lp.IS_DEBUG) {
        std.debug.assert(buf.items.len == message_len);
    }

    try self.link.sendJSONRaw(buf);
}
