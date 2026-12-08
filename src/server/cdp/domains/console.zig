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

const CDP = @import("../CDP.zig");
const Notification = @import("../../../Notification.zig");

const Allocator = std.mem.Allocator;

pub fn processMessage(cmd: *CDP.Command) !void {
    const action = std.meta.stringToEnum(enum {
        enable,
        disable,
        clearMessages,
    }, cmd.input.action) orelse return error.UnknownMethod;

    switch (action) {
        .enable => return enable(cmd),
        .disable => return disable(cmd),
        .clearMessages => return cmd.sendResult(null, .{}),
    }
}

fn enable(cmd: *CDP.Command) !void {
    const target = try cmd.target();
    if (cmd.attachedSession()) |attached| {
        try target.consoleEnable(attached);
    }
    return cmd.sendResult(null, .{});
}

fn disable(cmd: *CDP.Command) !void {
    const target = try cmd.target();
    if (cmd.attachedSession()) |attached| {
        target.consoleDisable(attached);
    }
    return cmd.sendResult(null, .{});
}

const ConsoleMessage = struct {
    source: []const u8,
    level: []const u8,
    text: []const u8,
    url: ?[]const u8 = null,
    line: ?u32 = null,
    columns: ?u32 = null,
};

pub fn consoleMessage(arena: Allocator, target: *CDP.Target, event: *const Notification.ConsoleMessage) !void {
    // A closing target's sessions are already detached, and its page may be gone.
    if (!target.enabled(.console)) {
        return;
    }

    // format values
    var aw: std.Io.Writer.Allocating = .init(arena);
    const w = &aw.writer;
    for (event.values, 0..) |v, i| {
        if (i != 0) try w.writeByte(' ');
        try v.format(w);
    }

    return target.emit(.console, "Console.messageAdded", ConsoleMessage{
        .source = @tagName(event.source),
        .level = @tagName(event.type),
        .text = aw.written(),
    });
}

const testing = @import("../testing.zig");
const js = @import("../../../browser/js/js.zig");

// As in Chrome, each session that enabled Console gets its own copy of each
// message, and no other session does.
test "cdp.Console: messages go to each session that enabled Console" {
    testing.silenceLog(&.{.js});

    var ctx = try testing.context();
    defer ctx.deinit();

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-CON", .url = "hi.html", .target_id = "FID-0000000CON".*, .session_id = "SID-PRIMARY" });
    const target = try testing.firstTarget(bc);
    _ = try bc.attachSession(target, ctx.client(), "SID-AUX", null);

    const frame = target.mainFrame() orelse unreachable;
    var ls: js.Local.Scope = undefined;
    frame.js.localScope(&ls);
    defer ls.deinit();

    // Only the second session enables Console.
    try ctx.processMessage(.{ .id = 1, .method = "Console.enable", .sessionId = "SID-AUX" });
    _ = try ls.local.exec("console.log('aux')", null);
    try testing.expectEqual(1, try ctx.countSentEvents("Console.messageAdded", "SID-AUX"));
    try testing.expectEqual(0, try ctx.countSentEvents("Console.messageAdded", "SID-PRIMARY"));
    try ctx.expectSentEvent("Console.messageAdded", .{ .level = "log", .text = "aux" }, .{ .session_id = "SID-AUX" });

    // Both enable it: one copy each.
    try ctx.processMessage(.{ .id = 2, .method = "Console.enable", .sessionId = "SID-PRIMARY" });
    _ = try ls.local.exec("console.log('both')", null);
    try testing.expectEqual(2, try ctx.countSentEvents("Console.messageAdded", "SID-AUX"));
    try testing.expectEqual(1, try ctx.countSentEvents("Console.messageAdded", "SID-PRIMARY"));
    try ctx.expectSentEvent("Console.messageAdded", .{ .level = "log", .text = "both" }, .{ .session_id = "SID-PRIMARY" });

    // The first disables it. The second keeps getting them.
    try ctx.processMessage(.{ .id = 3, .method = "Console.disable", .sessionId = "SID-PRIMARY" });
    _ = try ls.local.exec("console.log('disabled')", null);
    try testing.expectEqual(3, try ctx.countSentEvents("Console.messageAdded", "SID-AUX"));
    try testing.expectEqual(1, try ctx.countSentEvents("Console.messageAdded", "SID-PRIMARY"));
}

test "cdp.Console: a session that never enabled Console gets no messages" {
    testing.silenceLog(&.{.js});

    var ctx = try testing.context();
    defer ctx.deinit();

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-CON", .url = "hi.html", .target_id = "FID-0000000CON".*, .session_id = "SID-PRIMARY" });
    const target = try testing.firstTarget(bc);
    _ = try bc.attachSession(target, ctx.client(), "SID-AUX", null);

    try ctx.processMessage(.{ .id = 1, .method = "Console.enable", .sessionId = "SID-AUX" });
    try ctx.processMessage(.{ .id = 2, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-AUX" } });
    try ctx.expectSentResult(null, .{ .id = 2 });

    const frame = target.mainFrame() orelse unreachable;
    var ls: js.Local.Scope = undefined;
    frame.js.localScope(&ls);
    defer ls.deinit();
    _ = try ls.local.exec("console.log('detached')", null);
    try testing.expectEqual(0, try ctx.countSentEvents("Console.messageAdded", "SID-PRIMARY"));
}
