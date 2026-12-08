// Copyright (C) 2023-2024  Lightpanda (Selecy SAS)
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

const id = @import("../id.zig");
const CDP = @import("../CDP.zig");

const URL = @import("../../../browser/URL.zig");
const js = @import("../../../browser/js/js.zig");

const log = lp.log;

pub fn processMessage(cmd: *CDP.Command) !void {
    const action = std.meta.stringToEnum(enum {
        getTargets,
        attachToTarget,
        attachToBrowserTarget,
        closeTarget,
        createBrowserContext,
        createTarget,
        detachFromTarget,
        disposeBrowserContext,
        getBrowserContexts,
        getTargetInfo,
        sendMessageToTarget,
        setAutoAttach,
        setDiscoverTargets,
        activateTarget,
    }, cmd.input.action) orelse return error.UnknownMethod;

    switch (action) {
        .getTargets => return getTargets(cmd),
        .attachToTarget => return attachToTarget(cmd),
        .attachToBrowserTarget => return attachToBrowserTarget(cmd),
        .closeTarget => return closeTarget(cmd),
        .createBrowserContext => return createBrowserContext(cmd),
        .createTarget => return createTarget(cmd),
        .detachFromTarget => return detachFromTarget(cmd),
        .disposeBrowserContext => return disposeBrowserContext(cmd),
        .getBrowserContexts => return getBrowserContexts(cmd),
        .getTargetInfo => return getTargetInfo(cmd),
        .sendMessageToTarget => return sendMessageToTarget(cmd),
        .setAutoAttach => return setAutoAttach(cmd),
        .setDiscoverTargets => return setDiscoverTargets(cmd),
        .activateTarget => return cmd.sendResult(null, .{}),
    }
}

fn getTargets(cmd: *CDP.Command) !void {
    // If no context available, return an empty array.
    const bc = cmd.browser_context orelse {
        return cmd.sendResult(.{
            .targetInfos = [_]TargetInfo{},
        }, .{});
    };

    var infos: std.ArrayList(TargetInfo) = .empty;
    for (bc.targets.items) |target| {
        const info = targetInfo(target) orelse continue;
        try infos.append(cmd.arena, info);
    }
    return cmd.sendResult(.{ .targetInfos = infos.items }, .{});
}

fn targetInfo(target: *const CDP.Target) ?TargetInfo {
    const target_id = if (target.target_id) |*tid| tid else return null;
    return .{
        .targetId = target_id,
        .title = target.getTitle() orelse "",
        .url = target.getURL() orelse "about:blank",
        .browserContextId = target.bc.id,
    };
}

/// Clients such as Browser Use track a tab's URL and title only through this
/// event, as Chrome sends it whenever either changes.
pub fn sendTargetInfoChanged(target: *const CDP.Target, frame_id: u32) !void {
    const main = target.mainFrame() orelse return;
    if (main._frame_id != frame_id) return;
    const info = targetInfo(target) orelse return;
    try target.cdp.sendDiscoveryEvent("Target.targetInfoChanged", .{ .targetInfo = info });
}

fn getBrowserContexts(cmd: *CDP.Command) !void {
    var browser_context_ids: []const []const u8 = undefined;
    if (cmd.browser_context) |bc| {
        browser_context_ids = &.{bc.id};
    } else {
        browser_context_ids = &.{};
    }

    return cmd.sendResult(.{
        .browserContextIds = browser_context_ids,
    }, .{});
}

fn createBrowserContext(cmd: *CDP.Command) !void {
    const params = try cmd.params(struct {
        disposeOnDetach: bool = false,
        proxyServer: ?[:0]const u8 = null,
        proxyBypassList: ?[]const u8 = null,
        originsWithUniversalNetworkAccess: ?[]const []const u8 = null,
    });
    if (params) |p| {
        if (p.disposeOnDetach or p.proxyBypassList != null or p.originsWithUniversalNetworkAccess != null) {
            log.debug(.not_implemented, "Target.createBrowserContext", .{ .disposeOnDetach = p.disposeOnDetach, .has_proxyBypassList = p.proxyBypassList != null, .has_originsWithUniversalNetworkAccess = p.originsWithUniversalNetworkAccess != null });
        }
    }

    const bc = cmd.createBrowserContext() catch |err| switch (err) {
        error.AlreadyExists => return cmd.sendError(-32000, "Cannot have more than one browser context at a time", .{}),
        else => return err,
    };

    if (params) |p| {
        if (p.proxyServer) |proxy| {
            // For now the http client is not in the browser context so we assume there is just 1.
            try cmd.cdp.browser.http_client.changeProxy(proxy);
            bc.http_proxy_changed = true;
        }
    }

    return cmd.sendResult(.{
        .browserContextId = bc.id,
    }, .{});
}

fn disposeBrowserContext(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        browserContextId: []const u8,
    })) orelse return error.InvalidParams;

    const bc = cmd.browser_context orelse return sendContextNotFound(cmd, params.browserContextId);
    if (std.mem.eql(u8, bc.id, params.browserContextId) == false) {
        return sendContextNotFound(cmd, params.browserContextId);
    }

    // Disposing a context closes its targets; drivers wait on those events.
    // closeTarget removes the target from bc.targets.
    while (bc.targets.items.len > 0) {
        try bc.closeTarget(bc.targets.items[0]);
    }
    cmd.cdp.disposeBrowserContext();
    try cmd.sendResult(null, .{});
}

fn sendContextNotFound(cmd: *CDP.Command, context_id: []const u8) !void {
    const message = try std.fmt.allocPrint(cmd.arena, "Failed to find context with id {s}", .{context_id});
    return cmd.sendError(-32000, message, .{});
}

fn createTarget(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        url: [:0]const u8 = "about:blank",
        // width: ?u64 = null,
        // height: ?u64 = null,
        browserContextId: ?[]const u8 = null,
        // enableBeginFrameControl: bool = false,
        // newWindow: bool = false,
        // background: bool = false,
        // forTab: ?bool = null,
    })) orelse return error.InvalidParams;

    const bc = cmd.browser_context orelse cmd.createBrowserContext() catch |err| switch (err) {
        // a context disposed under another command that still runs
        error.AlreadyExists => return cmd.sendError(-32000, "Cannot have more than one browser context at a time", .{}),
        else => return err,
    };

    if (params.browserContextId) |param_browser_context_id| {
        if (std.mem.eql(u8, param_browser_context_id, bc.id) == false) {
            return error.UnknownBrowserContextId;
        }
    }

    if (bc.targets.items.len >= CDP.Target.max_targets) {
        const message = try cmd.arena.print("Cannot have more than {d} targets at a time", .{CDP.Target.max_targets});
        return cmd.sendError(-32000, message, .{});
    }

    // Creating the page creates its target, see BrowserContext.onFrameCreated.
    const page = try bc.session.createPage();
    const frame = page.frame().?;
    const target = bc.findTargetByRootFrameId(page.frame_id) orelse {
        // TODO we keep the assert in release builds, but this should only fail on
        // OOM in BrowserContext.onFrameCreated (the notification dispatch logs its
        // error instead of returning it), and we generally don't handle OOMs. Move
        // it to debug builds only later; release would then close `page` and return
        // an error.
        lp.assert(false, "CDP.target.createTarget no target", .{ .frame_id = page.frame_id });
    };

    // the target_id == the frame_id of the "root" frame
    target.target_id = id.toFrameId(page.frame_id);
    const target_id = &target.target_id.?;
    {
        var ls: js.Local.Scope = undefined;
        frame.js.localScope(&ls);
        defer ls.deinit();

        const aux_data = try cmd.arena.print("{{\"isDefault\":true,\"type\":\"default\",\"frameId\":\"{s}\"}}", .{target_id});
        try bc.inspector().contextCreated(
            target.group_id,
            &ls.local,
            "",
            "", // @ZIGDOM
            // try frame.origin(arena),
            aux_data,
            true,
        );
    }

    // change CDP state
    target.security_origin = "://";
    target.secure_context_type = "InsecureScheme";

    try cmd.cdp.sendDiscoveryEvent("Target.targetCreated", .{
        .targetInfo = TargetInfo{
            .attached = false,
            .targetId = target_id,
            .title = "",
            .browserContextId = bc.id,
            .url = "about:blank",
        },
    });

    // Each scope with auto-attach on gets a session of its own. Only an
    // explicit blank page waits for the debugger.
    var scopes = cmd.cdp.scopes();
    while (scopes.next()) |scope| {
        if (scope.scope.auto_attach == .disabled) continue;
        try autoAttach(cmd.cdp, bc, target, scope, scope.scope.auto_attach == .waiting and URL.isAboutBlank(params.url));
    }

    if (URL.isAboutBlank(params.url) == false) {
        const encoded_url = try URL.resolveNavigation(frame.call_arena, params.url, .{});
        try frame.navigate(
            encoded_url,
            .{ .reason = .address_bar, .kind = .{ .push = null } },
        );
    }

    try cmd.sendResult(.{
        .targetId = target_id,
    }, .{});
}

// The target the client knows by `target_id`. When there's none, the error
// is the one of the single-target code: TargetNotLoaded when no target was
// reported to the client yet, else UnknownTargetId.
fn resolveTarget(bc: *const CDP.BrowserContext, target_id: []const u8) !*CDP.Target {
    if (bc.findTarget(target_id)) |target| {
        return target;
    }
    for (bc.targets.items) |target| {
        if (target.target_id != null) {
            return error.UnknownTargetId;
        }
    }
    return error.TargetNotLoaded;
}

fn attachToTarget(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        targetId: []const u8,
        flatten: bool = true,
    })) orelse return error.InvalidParams;

    const bc = cmd.browser_context orelse return error.BrowserContextNotLoaded;
    const target = try resolveTarget(bc, params.targetId);

    // attachedToTarget is sent to the parent session. Use the message's own
    // sessionId, not cmd.routing_session_id: a message wrapped by
    // Target.sendMessageToTarget has none, so the event is sent with no
    // sessionId, where that client reads it. Events are never wrapped, so
    // an event with the wrapped session's id would be missed.
    const parent_id = if (cmd.input.session_id) |session_id|
        if (cmd.client.ownsSession(session_id)) session_id else return error.UnknownSessionId
    else
        null;
    const session = try bc.attachSession(target, cmd.client, cmd.cdp.session_id_gen.next(), parent_id);

    try cmd.sendEvent("Target.attachedToTarget", AttachToTarget{
        .sessionId = session.id.slice(),
        .targetInfo = targetInfo(target).?,
    }, .{ .session_id = session.parentId() });

    return cmd.sendResult(.{ .sessionId = session.id.slice() }, .{});
}

fn attachToBrowserTarget(cmd: *CDP.Command) !void {
    const cdp = cmd.cdp;
    // As in Chrome, each call opens a session of its own. Browser-target
    // sessions are independent from page-target sessions and can be created
    // before a browser context exists.
    const session_id: CDP.SessionId = .init(cdp.browser_session_id_gen.next());
    try cmd.client.browser_sessions.append(cdp.allocator, .{ .id = session_id });

    try cmd.sendEvent("Target.attachedToTarget", AttachToTarget{
        .sessionId = session_id.slice(),
        .targetInfo = TargetInfo{
            .targetId = "browser",
            .title = "",
            .url = "",
            .type = "browser",
            // Chrome doesn't send a browserContextId in this case.
            .browserContextId = null,
        },
    }, .{});

    return cmd.sendResult(.{ .sessionId = session_id.slice() }, .{});
}

fn closeTarget(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        targetId: []const u8,
    })) orelse return error.InvalidParams;

    if (cmd.client.startup_target == .attached and std.mem.eql(u8, params.targetId, startup_target_id)) {
        return closeStartupTarget(cmd, .{ .success = true });
    }

    const bc = cmd.browser_context orelse return error.BrowserContextNotLoaded;
    const target = try resolveTarget(bc, params.targetId);

    try cmd.sendResult(.{ .success = true }, .{});
    try bc.closeTarget(target);
}

const startup_target_id = "TID-STARTUP";

/// Closes the STARTUP placeholder page, which Playwright lists as the first
/// page of its default context: page.close() settles on its detach, as for
/// a real target (see Target.close). Target.closeTarget and Page.close on
/// the STARTUP session, each answered with its own `result`.
pub fn closeStartupTarget(cmd: *CDP.Command, result: anytype) !void {
    const client = cmd.client;
    if (client.startup_target != .attached) {
        return error.TargetNotLoaded;
    }
    client.startup_target = .closed;

    try cmd.sendResult(result, .{});
    try cmd.sendEvent("Target.detachedFromTarget", .{
        .targetId = startup_target_id,
        .sessionId = "STARTUP",
    }, .{});
    // The placeholder is the root's (see setAutoAttach).
    if (client.root_scope.discover) {
        try cmd.sendEvent("Target.targetDestroyed", .{ .targetId = startup_target_id }, .{});
    }
}

fn getTargetInfo(cmd: *CDP.Command) !void {
    const Params = struct {
        targetId: ?[]const u8 = null,
    };
    const params = (try cmd.params(Params)) orelse Params{};

    if (params.targetId) |param_target_id| {
        const bc = cmd.browser_context orelse return error.BrowserContextNotLoaded;
        const target = try resolveTarget(bc, param_target_id);
        return cmd.sendResult(.{ .targetInfo = targetInfo(target).? }, .{});
    }

    return cmd.sendResult(.{
        .targetInfo = TargetInfo{
            .targetId = "TID-STARTUP",
            .type = "browser",
            .title = "",
            .url = "about:blank",
            .attached = true,
            .canAccessOpener = false,
        },
    }, .{});
}

fn sendMessageToTarget(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        message: []const u8,
        sessionId: []const u8,
    })) orelse return error.InvalidParams;

    // As in Chrome. With no browser context, no session exists. Another
    // client's session is unknown too.
    const bc = cmd.browser_context orelse return cmd.sendError(-32602, "No session with given id", .{});
    if (bc.findSession(cmd.client, params.sessionId) == null) {
        return cmd.sendError(-32602, "No session with given id", .{});
    }

    var aw = std.Io.Writer.Allocating.init(cmd.arena);
    cmd.cdp.dispatch(cmd.arena, cmd.client, .{ .capture = &aw.writer }, params.message, params.sessionId) catch |err| {
        log.debug(.cdp, "internal dispatch error", .{ .err = err, .id = cmd.input.id, .message = params.message });
        return err;
    };

    try cmd.sendEvent("Target.receivedMessageFromTarget", .{
        .message = aw.written(),
        .sessionId = params.sessionId,
    }, .{});
}

fn detachFromTarget(cmd: *CDP.Command) !void {
    const Params = struct {
        sessionId: ?[]const u8 = null,
        targetId: ?[]const u8 = null,
    };
    const params = (try cmd.params(Params)) orelse Params{};

    if (params.sessionId) |session_id| {
        // As Chrome's first tab, which the placeholder stands for: its next
        // setAutoAttach attaches it again.
        if (cmd.client.startup_target == .attached and std.mem.eql(u8, session_id, "STARTUP")) {
            cmd.client.startup_target = .none;
            try cmd.sendEvent("Target.detachedFromTarget", .{
                .targetId = startup_target_id,
                .sessionId = "STARTUP",
            }, .{});
            return cmd.sendResult(null, .{});
        }
        // A browser session's detach ends its scope. The other browser
        // sessions and the root keep theirs.
        if (cmd.client.findBrowserSession(session_id)) |i| {
            const scope_id = cmd.client.browser_sessions.orderedRemove(i).id;
            if (cmd.browser_context) |bc| {
                bc.endScope(cmd.client, scope_id.slice());
            }
            try cmd.sendEvent("Target.detachedFromTarget", .{
                .sessionId = scope_id.slice(),
            }, .{});
            return cmd.sendResult(null, .{});
        }
    }

    const bc = cmd.browser_context orelse {
        return cmd.sendResult(null, .{});
    };

    // Without a sessionId, detach the client's oldest session on the target
    // (if any).
    // Without a targetId either, the target is the command's: the one of
    // the session it was sent through, else the first one.
    const requested_session_id: ?[]const u8 = blk: {
        // params.sessionId is set, ignore targetId.
        if (params.sessionId) |session_id| {
            break :blk session_id;
        }

        const target = if (params.targetId) |target_id|
            try resolveTarget(bc, target_id)
        else
            cmd.target() catch break :blk null;
        const oldest = bc.defaultSession(target, cmd.client) orelse break :blk null;
        break :blk oldest.id.slice();
    };

    if (requested_session_id) |requested| {
        const session = bc.findSession(cmd.client, requested) orelse {
            return cmd.sendError(-32602, "No session with given id", .{});
        };
        try cmd.sendEvent("Target.detachedFromTarget", .{
            .sessionId = session.id.slice(),
        }, .{ .session_id = session.parentId() });
        _ = bc.detachSession(session.id.slice());
    }

    return cmd.sendResult(null, .{});
}

fn setDiscoverTargets(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        discover: bool,
        filter: ?[]const TargetFilter = null,
    })) orelse return error.InvalidParams;

    // Each scope has its own: the root, a browser session, or a page session.
    const discover: *bool = if (commandScope(cmd)) |scope|
        &scope.scope.discover
    else if (cmd.attachedSession()) |attached|
        &attached.discover
    else
        return cmd.sendResult(null, .{});
    const was_on = discover.*;
    discover.* = params.discover and filterIncludesPage(params.filter);

    // As in Chrome, turning it on reports the existing pages to that scope.
    if (discover.* and !was_on) {
        if (cmd.browser_context) |bc| {
            for (bc.targets.items) |target| {
                const info = targetInfo(target) orelse continue;
                try cmd.sendEvent("Target.targetCreated", .{ .targetInfo = info }, .{ .session_id = cmd.routing_session_id });
            }
        }
    }
    return cmd.sendResult(null, .{});
}

/// One entry of Target.setAutoAttach's `filter`: `type`
/// selects the target type it matches (absent matches any
/// type), `exclude` turns the entry into an exclusion.
const TargetFilter = struct {
    type: ?[]const u8 = null,
    exclude: bool = false,
};

/// Does the client's target filter include page targets?
/// Entries are checked in order: the first entry matching the
/// target type decides; an absent type matches any type.
fn filterIncludesPage(filter: ?[]const TargetFilter) bool {
    for (filter orelse return true) |f| {
        const t = f.type orelse return !f.exclude;
        if (std.mem.eql(u8, t, "page")) return !f.exclude;
    }
    return false;
}

fn setAutoAttach(cmd: *CDP.Command) !void {
    const params = (try cmd.params(struct {
        autoAttach: bool,
        waitForDebuggerOnStart: bool,
        flatten: bool = true,
        filter: ?[]const TargetFilter = null,
    })) orelse return error.InvalidParams;

    // Sent on a page session, it's about the page's own children (iframes,
    // workers), which aren't targets here. Only the browser-level call
    // decides whether new pages are auto-attached: chromedp sends it on its
    // first tab, then attaches each new tab itself.
    const scope = commandScope(cmd) orelse return cmd.sendResult(null, .{});

    // A filter that excludes pages only stops the wait: Puppeteer's startup
    // filter must still get new pages.
    scope.scope.auto_attach = if (!params.autoAttach)
        .disabled
    else if (params.waitForDebuggerOnStart and filterIncludesPage(params.filter))
        .waiting
    else
        .running;

    if (cmd.browser_context) |bc| {
        if (scope.scope.auto_attach == .disabled) {
            try bc.stopAutoAttach(scope.client, scope.id);
            return cmd.sendResult(null, .{});
        }
        // As in Chrome, each existing page this scope has no automatic
        // session on is attached, without a wait.
        for (bc.targets.items) |target| {
            if (target.target_id == null) {
                const frame = target.mainFrame() orelse continue;
                // the target_id == the frame_id of the "root" frame
                target.target_id = id.toFrameId(frame._frame_id);
            }
            if (bc.autoAttachedSession(target, scope.client, scope.id) != null) continue;
            try autoAttach(cmd.cdp, bc, target, scope, false);
        }
        return cmd.sendResult(null, .{});
    }

    // This is a hack. Puppeteer, and probably others, expect the Browser to
    // automatically started creating targets. Things like an empty tab, or
    // a blank frame. And they block until this happens. So we send an event
    // telling them that they've been attached to our Browser. Hopefully, the
    // first thing they'll do is create a real BrowserContext and progress from
    // there.
    // This hack requires the main cdp dispatch handler to special case
    // messages from this "STARTUP" session.
    //
    // The placeholder stands for the root's first tab: a browser session
    // isn't told about it, so the root's STARTUP session is the only one.
    //
    // A client that excluded page targets from auto-attach
    // (puppeteer does) must not hear about this placeholder:
    // navigating it would land on the page-less STARTUP session.
    //
    // Once the client closed the placeholder, it stays closed.
    if (scope.id == null and scope.scope.auto_attach != .disabled and filterIncludesPage(params.filter) and cmd.client.startup_target != .closed) {
        cmd.client.startup_target = .attached;
        try cmd.sendEvent("Target.attachedToTarget", AttachToTarget{
            .sessionId = "STARTUP",
            .targetInfo = TargetInfo{
                .type = "page",
                .targetId = startup_target_id,
                .title = "",
                .url = "about:blank",
                .browserContextId = "BID-STARTUP",
            },
        }, .{});
    }

    try cmd.sendResult(null, .{});
}

// The scope a Target.setAutoAttach or setDiscoverTargets applies to: the
// client's root with no session, else the browser session's. Null for a
// page session.
fn commandScope(cmd: *const CDP.Command) ?CDP.ScopeRef {
    const client = cmd.client;
    const session_id = cmd.routing_session_id orelse return .{ .client = client, .id = null, .scope = &client.root_scope };
    const browser_session = &client.browser_sessions.items[client.findBrowserSession(session_id) orelse return null];
    return .{ .client = client, .id = browser_session.id.slice(), .scope = &browser_session.scope };
}

// Attaches `target` with a session of `scope`'s own, and reports it on that
// scope. With `wait`, the page's first navigation waits until that session
// resumes it.
fn autoAttach(cdp: *CDP, bc: *CDP.BrowserContext, target: *CDP.Target, scope: CDP.ScopeRef, wait: bool) !void {
    const attached = try bc.attachSession(target, scope.client, cdp.session_id_gen.next(), scope.id);
    attached.auto_attached = true;
    if (wait) {
        try target.addDebuggerWait(attached);
    }
    try scope.client.sendEvent("Target.attachedToTarget", AttachToTarget{
        .sessionId = attached.id.slice(),
        .targetInfo = targetInfo(target).?,
        .waitingForDebugger = wait,
    }, .{ .session_id = scope.id });
}

const AttachToTarget = struct {
    sessionId: []const u8,
    targetInfo: TargetInfo,
    waitingForDebugger: bool = false,
};

const TargetInfo = struct {
    url: []const u8,
    title: []const u8,
    targetId: []const u8,
    attached: bool = true,
    type: []const u8 = "page",
    canAccessOpener: bool = false,
    browserContextId: ?[]const u8 = null,
};

const testing = @import("../testing.zig");
test "cdp.target: getBrowserContexts" {
    var ctx = try testing.context();
    defer ctx.deinit();

    // {
    //     // no browser context
    //     try ctx.processMessage(.{.id = 4, .method = "Target.getBrowserContexts"});

    //     try ctx.expectSentResult(.{
    //         .browserContextIds = &.{},
    //     }, .{ .id = 4, .session_id = null });
    // }

    {
        // with a browser context
        _ = try ctx.loadBrowserContext(.{ .id = "BID-X" });
        try ctx.processMessage(.{ .id = 5, .method = "Target.getBrowserContexts" });

        try ctx.expectSentResult(.{
            .browserContextIds = &.{"BID-X"},
        }, .{ .id = 5, .session_id = null });
    }
}

test "cdp.target: createBrowserContext" {
    var ctx = try testing.context();
    defer ctx.deinit();

    {
        try ctx.processMessage(.{ .id = 4, .method = "Target.createBrowserContext" });
        try ctx.expectSentResult(.{
            .browserContextId = ctx.cdp().browser_context.?.id,
        }, .{ .id = 4, .session_id = null });
    }

    {
        // we already have one now
        try ctx.processMessage(.{ .id = 5, .method = "Target.createBrowserContext" });
        try ctx.expectSentError(-32000, "Cannot have more than one browser context at a time", .{ .id = 5 });
    }
}

test "cdp.target: disposeBrowserContext" {
    var ctx = try testing.context();
    defer ctx.deinit();

    {
        try ctx.processMessage(.{ .id = 7, .method = "Target.disposeBrowserContext" });
        try ctx.expectSentError(-31998, "InvalidParams", .{ .id = 7 });
    }

    {
        try ctx.processMessage(.{
            .id = 8,
            .method = "Target.disposeBrowserContext",
            .params = .{ .browserContextId = "BID-10" },
        });
        try ctx.expectSentError(-32000, "Failed to find context with id BID-10", .{ .id = 8 });
    }

    {
        _ = try ctx.loadBrowserContext(.{ .id = "BID-20" });
        try ctx.processMessage(.{
            .id = 9,
            .method = "Target.disposeBrowserContext",
            .params = .{ .browserContextId = "BID-20" },
        });
        try ctx.expectSentResult(null, .{ .id = 9 });
        try testing.expectEqual(null, ctx.cdp().browser_context);
    }
}

test "cdp.target: disposeBrowserContext detaches target sessions" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const bc = &ctx.cdp().browser_context.?;
    const target = try testing.firstTarget(bc);
    const target_id = target.target_id.?;
    const context_id = try testing.arena_allocator.dupe(u8, bc.id);
    const primary_id = try testing.arena_allocator.dupe(u8, testing.defaultSessionId(target));
    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{
        .id = 4,
        .method = "Target.attachToTarget",
        .sessionId = "BSID-1",
        .params = .{ .targetId = target_id },
    });
    // the primary is attached first, the auxiliary session after it
    try testing.expectEqual(2, bc.attached_sessions.count());
    const auxiliary_id = try testing.arena_allocator.dupe(u8, bc.attached_sessions.keys()[1]);

    try ctx.processMessage(.{
        .id = 5,
        .method = "Target.disposeBrowserContext",
        .params = .{ .browserContextId = context_id },
    });
    // Playwright waits for detachedFromTarget to resolve Page.closedPromise,
    // even if Target.disposeBrowserContext itself has already replied.
    try ctx.expectSentEvent("Target.detachedFromTarget", .{
        .targetId = target_id,
        .sessionId = auxiliary_id,
        .reason = "Render process gone.",
    }, .{ .session_id = "BSID-1" });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{
        .targetId = target_id,
        .sessionId = primary_id,
        .reason = "Render process gone.",
    }, .{});
    try ctx.expectSentEvent("Target.targetDestroyed", .{ .targetId = target_id }, .{});
    try ctx.expectSentResult(null, .{ .id = 5 });
    try testing.expectEqual(null, ctx.cdp().browser_context);

    // The connection remains usable; stale target/session IDs are not reused.
    try ctx.processMessage(.{ .id = 6, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const new_target = try testing.firstTarget(&ctx.cdp().browser_context.?);
    try testing.expect(!std.mem.eql(u8, &target_id, &new_target.target_id.?));
    try testing.expect(!std.mem.eql(u8, primary_id, testing.defaultSessionId(new_target)));
}

test "cdp.target: disposeBrowserContext destroys an unattached target" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const bc = &ctx.cdp().browser_context.?;
    const target = try testing.firstTarget(bc);
    const target_id = target.target_id.?;
    const context_id = try testing.arena_allocator.dupe(u8, bc.id);

    // An invalid context ID must leave the live target untouched.
    try ctx.processMessage(.{ .id = 2, .method = "Target.disposeBrowserContext", .params = .{ .browserContextId = "BID-UNKNOWN" } });
    try ctx.expectSentError(-32000, "Failed to find context with id BID-UNKNOWN", .{ .id = 2 });
    try ctx.expectSentCount(4);
    try testing.expectEqual(&target_id, target.target_id.?);

    try ctx.processMessage(.{ .id = 3, .method = "Target.disposeBrowserContext", .params = .{ .browserContextId = context_id } });
    try ctx.expectSentEvent("Target.targetDestroyed", .{ .targetId = target_id }, .{ .index = 4 });
    try ctx.expectSentResult(null, .{ .id = 3, .index = 5 });
    try ctx.expectSentCount(6);
}

test "cdp.target: disposeBrowserContext after closeTarget does not repeat events" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const bc = &ctx.cdp().browser_context.?;
    const target_id = (try testing.firstTarget(bc)).target_id.?;
    const context_id = try testing.arena_allocator.dupe(u8, bc.id);

    try ctx.processMessage(.{ .id = 2, .method = "Target.closeTarget", .params = .{ .targetId = target_id } });
    try ctx.expectSentEvent("Target.targetDestroyed", .{ .targetId = target_id }, .{ .index = 4 });
    try ctx.expectSentCount(5);
    try ctx.processMessage(.{ .id = 3, .method = "Target.disposeBrowserContext", .params = .{ .browserContextId = context_id } });
    try ctx.expectSentResult(null, .{ .id = 3, .index = 5 });
    try ctx.expectSentCount(6);
}

// Issue #2472: CDP target IDs (`FID-{d:0>10}`) must stay unique for the
// lifetime of a CDP connection. Before the fix, `Session.frame_id_gen`
// reset to 0 on `tearDownActivePage` AND fresh sessions also started
// from 0, so the second `Target.createTarget` after a dispose re-issued
// the same `FID-0000000001` and Playwright clients tripped on
// `Duplicate target FID-...`. The counter now lives on `Browser` and is
// monotonic across BrowserContexts.
test "cdp.target: createTarget assigns unique IDs across BrowserContexts (issue #2472)" {
    var ctx = try testing.context();
    defer ctx.deinit();

    // Cycle 1: create context + target, capture the assigned target_id.
    try ctx.processMessage(.{
        .id = 1,
        .method = "Target.createTarget",
        .params = .{ .url = "about:blank" },
    });
    const target_id_1 = (try testing.firstTarget(&ctx.cdp().browser_context.?)).target_id.?;
    const bc_id_1 = ctx.cdp().browser_context.?.id;

    // Dispose the first context.
    try ctx.processMessage(.{
        .id = 2,
        .method = "Target.disposeBrowserContext",
        .params = .{ .browserContextId = bc_id_1 },
    });
    try testing.expectEqual(null, ctx.cdp().browser_context);

    // Cycle 2: create another context + target. The new target_id must
    // differ from cycle 1's -- duplicates here are exactly what Playwright
    // asserts on with `Duplicate target FID-...`.
    try ctx.processMessage(.{
        .id = 3,
        .method = "Target.createTarget",
        .params = .{ .url = "about:blank" },
    });
    const target_id_2 = (try testing.firstTarget(&ctx.cdp().browser_context.?)).target_id.?;

    try testing.expect(!std.mem.eql(u8, &target_id_1, &target_id_2));
}

test "cdp.target: createTarget" {
    {
        var ctx = try testing.context();
        defer ctx.deinit();
        try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
        try ctx.processMessage(.{ .id = 10, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });

        // should create a browser context
        const bc = &ctx.cdp().browser_context.?;
        try ctx.expectSentEvent("Target.targetCreated", .{ .targetInfo = .{ .url = "about:blank", .title = "", .attached = false, .type = "page", .canAccessOpener = false, .browserContextId = bc.id, .targetId = (try testing.firstTarget(bc)).target_id.? } }, .{});
    }

    {
        var ctx = try testing.context();
        defer ctx.deinit();
        // active auto attach to get the Target.attachedToTarget event.
        try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
        try ctx.processMessage(.{ .id = 9, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
        try ctx.processMessage(.{ .id = 10, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });

        // should create a browser context
        const bc = &ctx.cdp().browser_context.?;
        const target = try testing.firstTarget(bc);
        try ctx.expectSentEvent("Target.targetCreated", .{ .targetInfo = .{ .url = "about:blank", .title = "", .attached = false, .type = "page", .canAccessOpener = false, .browserContextId = bc.id, .targetId = target.target_id.? } }, .{});
        try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = testing.defaultSessionId(target), .targetInfo = .{ .url = "about:blank", .title = "", .attached = true, .type = "page", .canAccessOpener = false, .browserContextId = bc.id, .targetId = target.target_id.? } }, .{});
    }

    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.createTarget", .params = .{ .browserContextId = "BID-8" } });
        try ctx.expectSentError(-31998, "UnknownBrowserContextId", .{ .id = 10 });
    }

    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.createTarget", .params = .{ .browserContextId = "BID-9" } });
        const target = try testing.firstTarget(bc);
        try testing.expectEqual(true, target.target_id != null);
        try ctx.expectSentResult(.{ .targetId = target.target_id.? }, .{ .id = 10 });
        try ctx.expectSentEvent("Target.targetCreated", .{ .targetInfo = .{ .url = "about:blank", .title = "", .attached = false, .type = "page", .canAccessOpener = false, .browserContextId = "BID-9", .targetId = target.target_id.? } }, .{});
    }
}

// A freshly created blank target (the default CDP Target.createTarget) is
// left unnavigated until a real navigation happens, so Navigation._entries
// is empty. Reading history.state/navigation.currentEntry there used to hit
// the hard `lp.assert(len > 0, ...)` in Navigation.getCurrentEntry and crash
// the whole process instead of just failing the one command.
test "cdp.target: history.state on freshly created blank target doesn't crash" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 40, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.processMessage(.{ .id = 41, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const bc = &ctx.cdp().browser_context.?;
    const session_id = testing.defaultSessionId(try testing.firstTarget(bc));

    try ctx.processMessage(.{ .id = 42, .method = "Runtime.enable", .sessionId = session_id });
    try ctx.processMessage(.{ .id = 43, .method = "Runtime.evaluate", .sessionId = session_id, .params = .{
        .expression = "history.state",
    } });
    try ctx.expectSentResult(.{ .result = .{ .type = "object", .subtype = "null", .value = null } }, .{ .id = 43 });
}

test "cdp.target: navigation.currentEntry on freshly created blank target doesn't crash" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 40, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.processMessage(.{ .id = 41, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const bc = &ctx.cdp().browser_context.?;
    const session_id = testing.defaultSessionId(try testing.firstTarget(bc));

    try ctx.processMessage(.{ .id = 42, .method = "Runtime.enable", .sessionId = session_id });
    try ctx.processMessage(.{ .id = 43, .method = "Runtime.evaluate", .sessionId = session_id, .params = .{
        .expression = "navigation.currentEntry.url",
    } });
    try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "about:blank" } }, .{ .id = 43 });
}

// A browser-target session (Target.attachToBrowserTarget) is distinct from
// the page-target session. It used to be stored in bc.session_id, which broke
// the "no target => no session_id" invariant asserted in createTarget.
test "cdp.target: attachToBrowserTarget then createTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "BSID-1", .targetInfo = .{ .targetId = "browser", .title = "", .url = "", .attached = true, .type = "browser", .canAccessOpener = false } }, .{});
    try ctx.expectSentResult(.{ .sessionId = "BSID-1" }, .{ .id = 1 });
    try testing.expectEqual(null, ctx.cdp().browser_context);

    try ctx.processMessage(.{ .id = 2, .method = "Target.createBrowserContext" });
    const bc = &ctx.cdp().browser_context.?;
    try ctx.expectSentResult(.{ .browserContextId = bc.id }, .{ .id = 2 });
    try testing.expectEqual(0, bc.targets.items.len);

    {
        try ctx.processMessage(.{ .id = 3, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
        try ctx.expectSentResult(.{ .targetId = (try testing.firstTarget(bc)).target_id.? }, .{ .id = 3 });
    }

    {
        // the browser session id is valid on subsequent commands
        try ctx.processMessage(.{ .id = 4, .method = "Target.setDiscoverTargets", .sessionId = "BSID-1", .params = .{ .discover = true } });
        try ctx.expectSentResult(null, .{ .id = 4, .session_id = "BSID-1" });
    }

    {
        // unknown session ids are still rejected
        try ctx.processMessage(.{ .id = 5, .method = "Target.setDiscoverTargets", .sessionId = "SID-NOPE", .params = .{ .discover = true } });
        try ctx.expectSentError(-32001, "Unknown sessionId", .{ .id = 5 });
    }
}

// Playwright attaches one browser session for context.newCDPSession and one
// more per browser.newBrowserCDPSession, then detaches each on its own. As in
// Chrome, every Target.attachToBrowserTarget opens a session of its own.
test "cdp.target: each attachToBrowserTarget opens its own session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{
        .id = "BID-9",
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });

    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.expectSentResult(.{ .sessionId = "BSID-1" }, .{ .id = 1 });
    try ctx.processMessage(.{
        .id = 2,
        .method = "Target.attachToTarget",
        .sessionId = "BSID-1",
        .params = .{ .targetId = "TID-000000000B" },
    });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .targetInfo = .{ .targetId = "TID-000000000B" } }, .{ .session_id = "BSID-1" });

    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToBrowserTarget" });
    try ctx.expectSentResult(.{ .sessionId = "BSID-2" }, .{ .id = 3 });

    // each session answers on its own id
    try ctx.processMessage(.{ .id = 4, .method = "Target.getBrowserContexts", .sessionId = "BSID-1" });
    try ctx.expectSentResult(.{ .browserContextIds = &.{"BID-9"} }, .{ .id = 4, .session_id = "BSID-1" });
    try ctx.processMessage(.{ .id = 5, .method = "Target.getBrowserContexts", .sessionId = "BSID-2" });
    try ctx.expectSentResult(.{ .browserContextIds = &.{"BID-9"} }, .{ .id = 5, .session_id = "BSID-2" });

    // detaching one leaves the other attached
    try ctx.processMessage(.{ .id = 6, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-2" } });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = "BSID-2" }, .{});
    try ctx.expectSentResult(null, .{ .id = 6 });

    try ctx.processMessage(.{ .id = 7, .method = "Target.getBrowserContexts", .sessionId = "BSID-2" });
    try ctx.expectSentError(-32001, "Unknown sessionId", .{ .id = 7 });
    try ctx.processMessage(.{ .id = 8, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-2" } });
    try ctx.expectSentError(-32602, "No session with given id", .{ .id = 8 });

    try ctx.processMessage(.{ .id = 9, .method = "Target.getBrowserContexts", .sessionId = "BSID-1" });
    try ctx.expectSentResult(.{ .browserContextIds = &.{"BID-9"} }, .{ .id = 9, .session_id = "BSID-1" });
    try ctx.processMessage(.{
        .id = 10,
        .method = "Target.attachToTarget",
        .sessionId = "BSID-1",
        .params = .{ .targetId = "TID-000000000B" },
    });
    try ctx.expectSentResult(.{ .sessionId = "SID-2" }, .{ .id = 10, .session_id = "BSID-1" });
}

// Ids are never reused: an id the client dropped never names a new session.
test "cdp.target: a detached session's id is not given again" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{ .id = "BID-9", .target_id = "TID-000000000B".* });

    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.expectSentResult(.{ .sessionId = "BSID-1" }, .{ .id = 1 });
    try ctx.processMessage(.{ .id = 2, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-1" } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToBrowserTarget" });
    try ctx.expectSentResult(.{ .sessionId = "BSID-2" }, .{ .id = 3 });

    try ctx.processMessage(.{ .id = 4, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
    try ctx.expectSentResult(.{ .sessionId = "SID-1" }, .{ .id = 4 });
    try ctx.processMessage(.{ .id = 5, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-1" } });
    try ctx.expectSentResult(null, .{ .id = 5 });
    ctx.cdp().reap();
    try ctx.processMessage(.{ .id = 6, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
    try ctx.expectSentResult(.{ .sessionId = "SID-2" }, .{ .id = 6 });
    try ctx.processMessage(.{ .id = 7, .method = "Target.getBrowserContexts", .sessionId = "SID-1" });
    try ctx.expectSentError(-32001, "Unknown sessionId", .{ .id = 7 });
}

// A session's id lives in the session, so attach and detach churn, as from a
// client that reconnects all day, grows no arena that outlives it.
test "cdp.target: attaching and detaching sessions grows no arena" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{ .id = "BID-9", .target_id = "TID-000000000B".* });
    const cdp = ctx.cdp();
    const capacity = cdp.browser_context_arena.queryCapacity();

    for (0..2000) |i| {
        const n: i64 = @intCast(i);
        try ctx.processMessage(.{ .id = 2 * n, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
        const session_id = (try testing.sentResult(&ctx, 2 * n)).get("sessionId").?.string;
        try ctx.processMessage(.{ .id = 2 * n + 1, .method = "Target.detachFromTarget", .params = .{ .sessionId = session_id } });
        cdp.reap();
        ctx.received.clearRetainingCapacity();
        ctx.received_raw.clearRetainingCapacity();
    }
    try std.testing.expectEqual(capacity, cdp.browser_context_arena.queryCapacity());
}

test "cdp.target: closeTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();

    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.closeTarget", .params = .{ .targetId = "X" } });
        try ctx.expectSentError(-31998, "BrowserContextNotLoaded", .{ .id = 10 });
    }

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.closeTarget", .params = .{ .targetId = "TID-8" } });
        try ctx.expectSentError(-31998, "TargetNotLoaded", .{ .id = 10 });
    }

    // pretend we createdTarget first
    _ = try bc.session.createPage();
    (try testing.firstTarget(bc)).target_id = "TID-000000000A".*;
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.closeTarget", .params = .{ .targetId = "TID-8" } });
        try ctx.expectSentError(-31998, "UnknownTargetId", .{ .id = 10 });
    }

    {
        try ctx.processMessage(.{ .id = 11, .method = "Target.closeTarget", .params = .{ .targetId = "TID-000000000A" } });
        try ctx.expectSentResult(.{ .success = true }, .{ .id = 11 });
        try testing.expectEqual(false, bc.session.hasPage());
        try testing.expectEqual(0, bc.targets.items.len);
    }
}

test "cdp.target: attachToTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();

    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.attachToTarget", .params = .{ .targetId = "X" } });
        try ctx.expectSentError(-31998, "BrowserContextNotLoaded", .{ .id = 10 });
    }

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-8" } });
        try ctx.expectSentError(-31998, "TargetNotLoaded", .{ .id = 10 });
    }

    // pretend we createdTarget first
    _ = try bc.session.createPage();
    const target = try testing.firstTarget(bc);
    target.target_id = "TID-000000000B".*;
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-8" } });
        try ctx.expectSentError(-31998, "UnknownTargetId", .{ .id = 10 });
    }

    {
        // the first attach is the target's oldest session
        try ctx.processMessage(.{ .id = 11, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
        const session_id = testing.defaultSessionId(target);
        try ctx.expectSentResult(.{ .sessionId = session_id }, .{ .id = 11 });
        try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = session_id, .targetInfo = .{ .url = "about:blank", .title = "", .attached = true, .type = "page", .canAccessOpener = false, .browserContextId = "BID-9", .targetId = target.target_id.? } }, .{});
        try testing.expectEqual(1, bc.attached_sessions.count());
        try testing.expect(bc.attached_sessions.contains(session_id));
    }
}

test "cdp.target: auxiliary session is unique and routed through its parent" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{
        .id = "BID-9",
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });

    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{
        .id = 2,
        .method = "Target.attachToTarget",
        .sessionId = "BSID-1",
        .params = .{ .targetId = "TID-000000000B" },
    });

    // the primary is attached first, the auxiliary session after it
    try testing.expectEqual(2, bc.attached_sessions.count());
    const session_id = bc.attached_sessions.keys()[1];
    try testing.expect(!std.mem.eql(u8, session_id, testing.defaultSessionId(try testing.firstTarget(bc))));
    try ctx.expectSentEvent("Target.attachedToTarget", .{
        .sessionId = session_id,
        .targetInfo = .{
            .url = "about:blank",
            .title = "",
            .attached = true,
            .type = "page",
            .canAccessOpener = false,
            .browserContextId = "BID-9",
            .targetId = "TID-000000000B",
        },
    }, .{ .index = 2, .session_id = "BSID-1" });
    try ctx.expectSentResult(.{ .sessionId = session_id }, .{
        .id = 2,
        .session_id = "BSID-1",
    });
}

test "cdp.target: getTargetInfo" {
    var ctx = try testing.context();
    defer ctx.deinit();

    {
        try ctx.processMessage(.{ .id = 9, .method = "Target.getTargetInfo" });
        try ctx.expectSentResult(.{
            .targetInfo = .{
                .type = "browser",
                .title = "",
                .url = "about:blank",
                .attached = true,
                .canAccessOpener = false,
            },
        }, .{ .id = 9 });
    }

    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.getTargetInfo", .params = .{ .targetId = "X" } });
        try ctx.expectSentError(-31998, "BrowserContextNotLoaded", .{ .id = 10 });
    }

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.getTargetInfo", .params = .{ .targetId = "TID-8" } });
        try ctx.expectSentError(-31998, "TargetNotLoaded", .{ .id = 10 });
    }

    // pretend we createdTarget first
    _ = try bc.session.createPage();
    (try testing.firstTarget(bc)).target_id = "TID-000000000C".*;
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.getTargetInfo", .params = .{ .targetId = "TID-8" } });
        try ctx.expectSentError(-31998, "UnknownTargetId", .{ .id = 10 });
    }

    {
        try ctx.processMessage(.{ .id = 11, .method = "Target.getTargetInfo", .params = .{ .targetId = "TID-000000000C" } });
        try ctx.expectSentResult(.{
            .targetInfo = .{
                .targetId = "TID-000000000C",
                .type = "page",
                .title = "",
                .url = "about:blank",
                .attached = true,
                .canAccessOpener = false,
            },
        }, .{ .id = 11 });
    }
}

test "cdp.target: issue#474: attach to just created target" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    {
        try ctx.processMessage(.{ .id = 10, .method = "Target.createTarget", .params = .{ .browserContextId = "BID-9" } });
        const target = try testing.firstTarget(bc);
        try testing.expectEqual(true, target.target_id != null);
        try ctx.expectSentResult(.{ .targetId = target.target_id.? }, .{ .id = 10 });

        try ctx.processMessage(.{ .id = 11, .method = "Target.attachToTarget", .params = .{ .targetId = target.target_id.? } });
        const session_id = testing.defaultSessionId(target);
        try ctx.expectSentResult(.{ .sessionId = session_id }, .{ .id = 11 });
    }
}

test "cdp.target: detachFromTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    try ctx.processMessage(.{ .id = 10, .method = "Target.createTarget", .params = .{ .browserContextId = "BID-9" } });
    const target = try testing.firstTarget(bc);
    try ctx.processMessage(.{ .id = 11, .method = "Target.attachToTarget", .params = .{ .targetId = target.target_id.? } });
    const session_id = testing.defaultSessionId(target);

    try ctx.processMessage(.{ .id = 12, .method = "Target.detachFromTarget", .params = .{ .sessionId = session_id } });

    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = session_id }, .{});
    try testing.expectEqual(null, target.bc.defaultSession(target, ctx.client()));
    try ctx.expectSentResult(null, .{ .id = 12 });

    try ctx.processMessage(.{ .id = 13, .method = "Target.attachToTarget", .params = .{ .targetId = target.target_id.? } });
    try testing.expect(!std.mem.eql(u8, session_id, testing.defaultSessionId(target)));
    try ctx.expectSentResult(.{ .sessionId = testing.defaultSessionId(target) }, .{ .id = 13 });
}

test "cdp.target: detachFromTarget auxiliary session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{
        .id = "BID-9",
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });

    try ctx.processMessage(.{ .id = 10, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
    try testing.expectEqual(2, bc.attached_sessions.count());
    const session_id = bc.attached_sessions.keys()[1];
    const target = try testing.firstTarget(bc);
    try testing.expect(!std.mem.eql(u8, session_id, testing.defaultSessionId(target)));

    try ctx.processMessage(.{ .id = 11, .method = "Target.detachFromTarget", .params = .{ .sessionId = session_id } });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = session_id }, .{});
    try testing.expectEqual(1, bc.attached_sessions.count());
    try testing.expect(target.bc.defaultSession(target, ctx.client()) != null);
    try ctx.expectSentResult(null, .{ .id = 11 });
}

// A detached session's inspector session goes with it: commands on the old
// id are rejected up front and the primary is unaffected.
test "cdp.target: detachFromTarget releases the auxiliary session's inspector session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{
        .id = "BID-9",
        .url = "hi.html",
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });
    _ = try bc.attachSession(try testing.firstTarget(bc), ctx.client(), "SID-AUX", null);

    try ctx.processMessage(.{ .id = 10, .method = "Runtime.evaluate", .sessionId = "SID-AUX", .params = .{ .expression = "1 + 1", .returnByValue = true } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 2 } }, .{ .id = 10, .session_id = "SID-AUX" });

    try ctx.processMessage(.{ .id = 11, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-AUX" } });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = "SID-AUX" }, .{});
    try ctx.expectSentResult(null, .{ .id = 11 });
    try testing.expectEqual(1, bc.attached_sessions.count());

    try ctx.processMessage(.{ .id = 12, .method = "Runtime.evaluate", .sessionId = "SID-AUX", .params = .{ .expression = "1 + 1", .returnByValue = true } });
    try ctx.expectSentError(-32001, "Unknown sessionId", .{ .id = 12 });

    try ctx.processMessage(.{ .id = 13, .method = "Runtime.evaluate", .sessionId = "SID-PRIMARY", .params = .{ .expression = "2 + 2", .returnByValue = true } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 4 } }, .{ .id = 13, .session_id = "SID-PRIMARY" });
}

// Stopping an inspector session fails its pending evaluations. The client was
// already told the session is detached, so, like Chrome, nothing more is sent.
test "cdp.target: detachFromTarget drops the auxiliary session's pending responses" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{
        .id = "BID-9",
        .url = "hi.html",
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });
    _ = try bc.attachSession(try testing.firstTarget(bc), ctx.client(), "SID-AUX", null);

    try ctx.processMessage(.{ .id = 10, .method = "Runtime.enable", .sessionId = "SID-AUX" });
    try ctx.expectSentResult(null, .{ .id = 10, .session_id = "SID-AUX" });
    try ctx.processMessage(.{ .id = 11, .method = "Runtime.evaluate", .sessionId = "SID-AUX", .params = .{ .expression = "({a: 1})" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "object" } }, .{ .id = 11, .session_id = "SID-AUX" });
    try ctx.processMessage(.{ .id = 12, .method = "Runtime.evaluate", .sessionId = "SID-AUX", .params = .{ .expression = "new Promise(() => {})", .awaitPromise = true } });

    try ctx.processMessage(.{ .id = 13, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-AUX" } });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = "SID-AUX" }, .{});
    try ctx.expectSentResult(null, .{ .id = 13 });

    var i: usize = 0;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const msg_id = msg.object.get("id") orelse continue;
        try testing.expect(msg_id != .integer or msg_id.integer != 12);
    }

    try ctx.processMessage(.{ .id = 14, .method = "Runtime.evaluate", .sessionId = "SID-PRIMARY", .params = .{ .expression = "2 + 2", .returnByValue = true } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 4 } }, .{ .id = 14, .session_id = "SID-PRIMARY" });
}

test "cdp.target: detachFromTarget without session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    {
        // detach when no session is attached should not send event
        try ctx.processMessage(.{ .id = 10, .method = "Target.detachFromTarget" });
        try ctx.expectSentResult(null, .{ .id = 10 });
        try ctx.expectSentCount(1);
    }
}

// As in Chrome, a sessionId in the params that names no session, or one that
// detached, gets -32602.
test "cdp.target: an unknown sessionId in Target params answers -32602" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const message = "{\"id\":1,\"method\":\"Runtime.evaluate\",\"params\":{\"expression\":\"1\"}}";

    // No browser context yet, so no page session either.
    try ctx.processMessage(.{ .id = 1, .method = "Target.sendMessageToTarget", .params = .{ .sessionId = "SID-9", .message = message } });
    try ctx.expectSentError(-32602, "No session with given id", .{ .id = 1 });

    _ = try ctx.loadBrowserContext(.{
        .id = "BID-9",
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });
    try ctx.processMessage(.{ .id = 2, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-9" } });
    try ctx.expectSentError(-32602, "No session with given id", .{ .id = 2 });
    try ctx.processMessage(.{ .id = 3, .method = "Target.sendMessageToTarget", .params = .{ .sessionId = "SID-9", .message = message } });
    try ctx.expectSentError(-32602, "No session with given id", .{ .id = 3 });

    try ctx.processMessage(.{ .id = 4, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-PRIMARY" } });
    try ctx.expectSentResult(null, .{ .id = 4 });
    try ctx.processMessage(.{ .id = 5, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-PRIMARY" } });
    try ctx.expectSentError(-32602, "No session with given id", .{ .id = 5 });
    try ctx.processMessage(.{ .id = 6, .method = "Target.sendMessageToTarget", .params = .{ .sessionId = "SID-PRIMARY", .message = message } });
    try ctx.expectSentError(-32602, "No session with given id", .{ .id = 6 });
}

test "cdp.target: detachFromTarget without params detaches the target of its session" {
    var ctx = try testing.context();
    defer ctx.deinit();

    const targets = try createTargets(&ctx, 2);
    const a = targets[0];
    const b = targets[1];
    const a_session_id = testing.defaultSessionId(a);
    const b_session_id = testing.defaultSessionId(b);

    try ctx.processMessage(.{ .id = 2, .method = "Target.detachFromTarget", .sessionId = b_session_id });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = b_session_id }, .{});
    try testing.expectEqual(null, b.bc.defaultSession(b, ctx.client()));
    try testing.expectEqual(a_session_id, testing.defaultSessionId(a));
}

test "cdp.target: setAutoAttach false sends detachedFromTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9" });
    try ctx.processMessage(.{ .id = 10, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.processMessage(.{ .id = 11, .method = "Target.createTarget", .params = .{ .browserContextId = "BID-9" } });
    const target = try testing.firstTarget(bc);
    const session_id = testing.defaultSessionId(target);

    try ctx.processMessage(.{ .id = 12, .method = "Target.setAutoAttach", .params = .{ .autoAttach = false, .waitForDebuggerOnStart = false } });

    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = session_id }, .{});
    try testing.expectEqual(null, target.bc.defaultSession(target, ctx.client()));
    try ctx.expectSentResult(null, .{ .id = 12 });
}

test "cdp.target: targetInfoChanged reports the page's URL and title" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 1, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.expectSentResult(null, .{ .id = 1 });

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-TIC", .url = "cdp/accname.html", .target_id = "FID-000000000I".* });
    const target = try testing.firstTarget(bc);
    try ctx.expectSentEvent("Target.targetInfoChanged", .{ .targetInfo = .{
        .targetId = &target.target_id.?,
        .url = target.getURL().?,
        .title = "AccName Fixture",
        .browserContextId = "BID-TIC",
    } }, .{});
}

test "cdp.target: targetInfoChanged requires setDiscoverTargets" {
    var ctx = try testing.context();
    defer ctx.deinit();

    const bc = try ctx.loadBrowserContext(.{ .url = "cdp/accname.html" });
    // A navigation the client sees, where a targetInfoChanged would go.
    try ctx.processMessage(.{ .id = 1, .method = "Page.enable" });
    try ctx.processMessage(.{ .id = 2, .method = "Page.reload" });
    try testing.waitForPage(bc);
    try ctx.expectSentEvent("Page.loadEventFired", null, .{});
    var i: usize = 0;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const method = msg.object.get("method") orelse continue;
        try testing.expect(!std.mem.eql(u8, method.string, "Target.targetInfoChanged"));
    }
}

test "cdp.target: setAutoAttach with page-exclude filter sends no attachedToTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();

    // Puppeteer's filter: exclude page targets, include the rest.
    try ctx.processMessage(.{
        .id = 1,
        .method = "Target.setAutoAttach",
        .params = .{
            .autoAttach = true,
            .waitForDebuggerOnStart = false,
            .filter = [_]TargetFilter{
                .{ .type = "page", .exclude = true },
                .{},
            },
        },
    });
    try ctx.expectSentResult(null, .{ .id = 1 });
    // The STARTUP placeholder is a page target: with pages
    // excluded, only the result may be sent.
    try ctx.expectSentCount(1);
}

test "cdp.target: Puppeteer receives new pages with its startup filter" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{
        .autoAttach = true,
        .waitForDebuggerOnStart = true,
        .filter = [_]TargetFilter{ .{ .type = "page", .exclude = true }, .{} },
    } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const events = try sentEvents(&ctx, "Target.attachedToTarget");
    try testing.expectEqual(1, events.len);
    try testing.expectEqual(false, events[0].object.get("params").?.object.get("waitingForDebugger").?.bool);
}

test "cdp.target: setAutoAttach without filter still sends startup attachedToTarget" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{
        .id = 1,
        .method = "Target.setAutoAttach",
        .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false },
    });
    try ctx.expectSentEvent("Target.attachedToTarget", .{
        .sessionId = "STARTUP",
        .targetInfo = .{
            .targetId = "TID-STARTUP",
            .type = "page",
            .title = "",
            .url = "about:blank",
            .browserContextId = "BID-STARTUP",
        },
    }, .{ .index = 0 });
    try ctx.expectSentResult(null, .{ .id = 1, .index = 1 });
    try ctx.expectSentCount(2);
}

// Creates `count` targets with auto-attach on, returning them in order.
fn createTargets(ctx: *testing.TestContext, count: usize) ![]*CDP.Target {
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    for (0..count) |i| {
        try ctx.processMessage(.{ .id = 100 + i, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    }
    const bc = &ctx.cdp().browser_context.?;
    try testing.expectEqual(count, bc.targets.items.len);
    return bc.targets.items;
}

fn navigateTarget(ctx: *testing.TestContext, target: *CDP.Target, msg_id: usize, comptime path: []const u8) !void {
    try ctx.processMessage(.{ .id = msg_id, .method = "Page.navigate", .sessionId = testing.defaultSessionId(target), .params = .{
        .url = "http://127.0.0.1:9582/src/browser/tests/" ++ path,
    } });
    var runner = target.session.runner(.{});
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
}

// The result of the command `msg_id`, if received.
fn sentResult(ctx: *testing.TestContext, msg_id: i64) !?std.json.Value {
    var i: usize = 0;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const msg_id_value = msg.object.get("id") orelse continue;
        if (msg_id_value.integer == msg_id) {
            return msg.object.get("result");
        }
    }
    return null;
}

// Every message of `method` received so far.
fn sentEvents(ctx: *testing.TestContext, method: []const u8) ![]std.json.Value {
    var events: std.ArrayList(std.json.Value) = .empty;
    var i: usize = 0;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const m = msg.object.get("method") orelse continue;
        if (std.mem.eql(u8, m.string, method)) {
            try events.append(testing.arena_allocator, msg);
        }
    }
    return events.items;
}

test "cdp.target: startup wait reports the explicit blank target as waiting" {
    var ctx = try testing.context();
    defer ctx.deinit();

    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = true } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });

    const events = try sentEvents(&ctx, "Target.attachedToTarget");
    try testing.expectEqual(1, events.len);
    try testing.expectEqual(true, events[0].object.get("params").?.object.get("waitingForDebugger").?.bool);
}

test "cdp.target: startup wait holds Page.navigate from an untouched blank target" {
    try startupNavigation(true, .navigate, false);
}

test "cdp.target: startup wait allows evaluate but holds Page.navigate" {
    try startupNavigation(true, .navigate, true);
}

test "cdp.target: startup wait holds location.assign from a blank target" {
    try startupNavigation(true, .location, true);
}

test "cdp.target: startup wait false allows Page.navigate before resume" {
    try startupNavigation(false, .navigate, false);
}

test "cdp.target: startup wait false allows location.assign before resume" {
    try startupNavigation(false, .location, true);
}

fn startupNavigation(wait: bool, via: enum { navigate, location }, evaluate_before: bool) !void {
    var ctx = try testing.context();
    defer ctx.deinit();

    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = wait } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const target = try testing.firstTarget(&ctx.cdp().browser_context.?);
    const sid = testing.defaultSessionId(target);
    const frame_id = target.frame_id.?;

    try ctx.processMessage(.{ .id = 3, .method = "Network.enable", .sessionId = sid });
    try ctx.processMessage(.{ .id = 4, .method = "Page.enable", .sessionId = sid });
    try ctx.processMessage(.{ .id = 5, .method = "Page.addScriptToEvaluateOnNewDocument", .sessionId = sid, .params = .{
        .source = "globalThis.startupConfigured = true",
    } });
    try testing.expect((try sentResult(&ctx, 5)) != null);
    if (evaluate_before) {
        try ctx.processMessage(.{ .id = 6, .method = "Runtime.evaluate", .sessionId = sid, .params = .{ .expression = "location.href" } });
        try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "about:blank" } }, .{ .id = 6 });
    }

    const url = "http://127.0.0.1:9582/src/browser/tests/cdp/startup_navigation.html";
    switch (via) {
        .navigate => try ctx.processMessage(.{ .id = 7, .method = "Page.navigate", .sessionId = sid, .params = .{ .url = url } }),
        .location => {
            try ctx.processMessage(.{ .id = 7, .method = "Runtime.evaluate", .sessionId = sid, .params = .{
                .expression = "location.assign('" ++ url ++ "'); 'scheduled'",
            } });
            try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "scheduled" } }, .{ .id = 7 });
        },
    }

    // A runner tick processes queued JS navigation before polling HTTP.
    var runner = target.session.runner(.{});
    _ = try runner.tickForFrame(frame_id, 20, .{ .until = .done });
    if (wait) {
        try testing.expectEqual(0, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
        try testing.expectEqual(0, (try sentEvents(&ctx, "Page.frameNavigated")).len);
        if (via == .navigate) try testing.expect((try sentResult(&ctx, 7)) == null);
        try ctx.processMessage(.{ .id = 8, .method = "Runtime.evaluate", .sessionId = sid, .params = .{ .expression = "location.href" } });
        try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "about:blank" } }, .{ .id = 8 });
    } else {
        try runner.waitForFrame(frame_id, 2000, .{ .until = .done });
        try testing.expectEqual(1, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
        try testing.expect((try sentResult(&ctx, 7)) != null);
    }

    try ctx.processMessage(.{ .id = 9, .method = "Runtime.runIfWaitingForDebugger", .sessionId = sid });
    try ctx.expectSentResult(null, .{ .id = 9, .session_id = sid });
    try runner.waitForFrame(frame_id, 2000, .{ .until = .done });
    try testing.expectEqual(1, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
    try testing.expect((try sentResult(&ctx, 7)) != null);
    try ctx.processMessage(.{ .id = 10, .method = "Runtime.evaluate", .sessionId = sid, .params = .{
        .expression = "document.title + ':' + globalThis.startupRuns",
    } });
    try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "configured:1" } }, .{ .id = 10 });
}

test "cdp.target: startup wait resumes one target twice and closes another queued target" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const a = try createWaitingTarget(&ctx);
    try ctx.processMessage(.{ .id = 19, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 20, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const b = ctx.cdp().browser_context.?.targets.items[1];
    try ctx.processMessage(.{ .id = 21, .method = "Network.enable", .sessionId = testing.defaultSessionId(b) });
    try ctx.processMessage(.{ .id = 22, .method = "Page.navigate", .sessionId = testing.defaultSessionId(a), .params = .{ .url = startup_url ++ "?a" } });
    try ctx.processMessage(.{ .id = 23, .method = "Page.navigate", .sessionId = testing.defaultSessionId(b), .params = .{ .url = startup_url ++ "?b" } });
    try ctx.processMessage(.{ .id = 30, .method = "Runtime.runIfWaitingForDebugger" });
    try ctx.expectSentResult(null, .{ .id = 30 });
    try ctx.processMessage(.{ .id = 24, .method = "Runtime.runIfWaitingForDebugger", .sessionId = testing.defaultSessionId(b) });
    try ctx.processMessage(.{ .id = 25, .method = "Runtime.runIfWaitingForDebugger", .sessionId = testing.defaultSessionId(b) });
    var runner = b.session.runner(.{});
    try runner.waitForFrame(b.frame_id.?, 2000, .{ .until = .done });
    try testing.expect((try sentResult(&ctx, 22)) == null);
    try testing.expect((try sentResult(&ctx, 23)) != null);
    try std.testing.expectEqualStrings("about:blank", a.mainFrame().?.url);
    try testing.expectEqual(1, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
    const closed_id = a.target_id.?;
    try ctx.processMessage(.{ .id = 26, .method = "Target.closeTarget", .params = .{ .targetId = &closed_id } });
    _ = try runner.tickForFrame(b.frame_id.?, 20, .{ .until = .done });
    try testing.expectEqual(1, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
    try ctx.expectSentResult(.{ .success = true }, .{ .id = 26 });
    try ctx.expectSentResult(.{ .errorText = "net::ERR_ABORTED" }, .{ .id = 22 });
    try ctx.processMessage(.{ .id = 28, .method = "Target.closeTarget", .params = .{ .targetId = &closed_id } });
    try ctx.expectSentError(-31998, "UnknownTargetId", .{ .id = 28 });
    try testing.expectEqual(1, (try sentEvents(&ctx, "Target.targetDestroyed")).len);
    try ctx.expectSentEvent("Target.targetDestroyed", .{ .targetId = &closed_id }, .{});
    try ctx.processMessage(.{ .id = 27, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(b), .params = .{ .expression = "globalThis.startupRuns" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 1 } }, .{ .id = 27 });
}

test "cdp.target: startup wait replaces navigation and keeps its command session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const target = try createWaitingTarget(&ctx);
    const primary = testing.defaultSessionId(target);
    try ctx.processMessage(.{ .id = 20, .method = "Target.attachToTarget", .params = .{ .targetId = &target.target_id.? } });
    const aux = (try sentResult(&ctx, 20)).?.object.get("sessionId").?.string;
    try ctx.processMessage(.{ .id = 21, .method = "Page.navigate", .sessionId = primary, .params = .{ .url = startup_url ++ "?old" } });
    try ctx.processMessage(.{ .id = 22, .method = "Page.navigate", .sessionId = aux, .params = .{
        .url = startup_url ++ "?new",
        .referrer = "http://referrer.example/setup",
        .referrerPolicy = "unsafeUrl",
    } });
    try ctx.expectSentResult(.{ .errorText = "net::ERR_ABORTED" }, .{ .id = 21, .session_id = primary });
    try ctx.processMessage(.{ .id = 23, .method = "Runtime.evaluate", .sessionId = primary, .params = .{
        .expression = "location.assign('" ++ startup_url ++ "?ignored'); 'setup works'",
    } });
    try ctx.expectSentResult(.{ .result = .{ .value = "setup works" } }, .{ .id = 23 });
    // Only the waiting attachment's own session resumes the page.
    try ctx.processMessage(.{ .id = 24, .method = "Runtime.runIfWaitingForDebugger", .sessionId = primary });
    var runner = target.session.runner(.{});
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
    try ctx.expectSentResult(.{ .frameId = &target.target_id.? }, .{ .id = 22, .session_id = aux });
    const requests = try sentEvents(&ctx, "Network.requestWillBeSent");
    try testing.expectEqual(1, requests.len);
    try std.testing.expectEqualStrings(startup_url ++ "?new", requests[0].object.get("params").?.object.get("request").?.object.get("url").?.string);
    try ctx.processMessage(.{ .id = 25, .method = "Runtime.evaluate", .sessionId = primary, .params = .{ .expression = "document.referrer" } });
    try ctx.expectSentResult(.{ .result = .{ .value = "http://referrer.example/setup" } }, .{ .id = 25 });
}

test "cdp.target: startup wait keeps an auxiliary command after primary detach" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const target = try createWaitingTarget(&ctx);
    const primary = testing.defaultSessionId(target);
    try ctx.processMessage(.{ .id = 20, .method = "Target.attachToTarget", .params = .{ .targetId = &target.target_id.? } });
    const aux = (try sentResult(&ctx, 20)).?.object.get("sessionId").?.string;
    try ctx.processMessage(.{ .id = 26, .method = "Page.enable", .sessionId = aux });
    try ctx.processMessage(.{ .id = 21, .method = "Page.addScriptToEvaluateOnNewDocument", .sessionId = aux, .params = .{ .source = "globalThis.startupConfigured = true" } });
    try ctx.processMessage(.{ .id = 22, .method = "Page.navigate", .sessionId = aux, .params = .{ .url = startup_url } });
    try ctx.processMessage(.{ .id = 23, .method = "Target.detachFromTarget", .params = .{ .sessionId = primary } });
    // The detached waiting session can't resume the page, and the auxiliary
    // one has no wait to release. The root turning auto-attach off does.
    try ctx.processMessage(.{ .id = 24, .method = "Target.setAutoAttach", .params = .{ .autoAttach = false, .waitForDebuggerOnStart = false } });
    var runner = target.session.runner(.{});
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
    try ctx.expectSentResult(.{ .frameId = &target.target_id.? }, .{ .id = 22, .session_id = aux });
    try ctx.processMessage(.{ .id = 25, .method = "Runtime.evaluate", .sessionId = aux, .params = .{ .expression = "document.title" } });
    try ctx.expectSentResult(.{ .result = .{ .value = "configured" } }, .{ .id = 25, .session_id = aux });
}

test "cdp.target: startup wait replaces queued page navigation" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const target = try createWaitingTarget(&ctx);
    try ctx.processMessage(.{ .id = 20, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(target), .params = .{
        .expression = "location.assign('" ++ startup_url ++ "?old'); location.assign('" ++ startup_url ++ "?new')",
    } });
    var runner = target.session.runner(.{});
    _ = try runner.tickForFrame(target.frame_id.?, 20, .{ .until = .done });
    try testing.expectEqual(0, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
    try ctx.processMessage(.{ .id = 21, .method = "Runtime.runIfWaitingForDebugger", .sessionId = testing.defaultSessionId(target) });
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
    try std.testing.expectEqualStrings(startup_url ++ "?new", target.mainFrame().?.url);
    try testing.expectEqual(1, (try sentEvents(&ctx, "Network.requestWillBeSent")).len);
}

test "cdp.target: startup wait mode changes apply only to future targets" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const waiting = try createWaitingTarget(&ctx);
    try ctx.processMessage(.{ .id = 20, .method = "Page.navigate", .sessionId = testing.defaultSessionId(waiting), .params = .{ .url = startup_url } });
    try ctx.processMessage(.{ .id = 21, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.processMessage(.{ .id = 22, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const running = ctx.cdp().browser_context.?.targets.items[1];
    try ctx.processMessage(.{ .id = 23, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = true } });
    try navigateTarget(&ctx, running, 24, "cdp/startup_navigation.html");
    try testing.expect((try sentResult(&ctx, 20)) == null);
    try testing.expect((try sentResult(&ctx, 24)) != null);
    try std.testing.expectEqualStrings("about:blank", waiting.mainFrame().?.url);
    try ctx.processMessage(.{ .id = 25, .method = "Runtime.runIfWaitingForDebugger", .sessionId = testing.defaultSessionId(waiting) });
    var runner = waiting.session.runner(.{});
    try runner.waitForFrame(waiting.frame_id.?, 2000, .{ .until = .done });
    try testing.expect((try sentResult(&ctx, 20)) != null);
}

test "cdp.target: startup wait disabling auto attach releases detached navigation" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const target = try createWaitingTarget(&ctx);
    const sid = testing.defaultSessionId(target);
    try ctx.processMessage(.{ .id = 20, .method = "Page.navigate", .sessionId = sid, .params = .{ .url = startup_url } });
    try ctx.processMessage(.{ .id = 21, .method = "Target.detachFromTarget", .params = .{ .sessionId = sid } });
    var runner = target.session.runner(.{});
    _ = try runner.tickForFrame(target.frame_id.?, 20, .{ .until = .done });
    try std.testing.expectEqualStrings("about:blank", target.mainFrame().?.url);
    try ctx.processMessage(.{ .id = 22, .method = "Target.setAutoAttach", .params = .{ .autoAttach = false, .waitForDebuggerOnStart = false } });
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
    try std.testing.expectEqualStrings(startup_url, target.mainFrame().?.url);
    try testing.expect((try sentResult(&ctx, 20)) == null);
    try ctx.processMessage(.{ .id = 23, .method = "Target.attachToTarget", .params = .{ .targetId = &target.target_id.? } });
    try ctx.processMessage(.{ .id = 24, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(target), .params = .{ .expression = "globalThis.startupRuns" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 1 } }, .{ .id = 24 });
}

test "cdp.target: startup wait does not defer an initially nonblank target" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try createWaitingTarget(&ctx);
    try ctx.processMessage(.{ .id = 20, .method = "Target.createTarget", .params = .{ .url = startup_url } });
    const target = ctx.cdp().browser_context.?.targets.items[1];
    var runner = target.session.runner(.{});
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
    try std.testing.expectEqualStrings(startup_url, target.mainFrame().?.url);
    try ctx.processMessage(.{ .id = 21, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(target), .params = .{ .expression = "globalThis.startupRuns" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 1 } }, .{ .id = 21 });
}

const startup_url = "http://127.0.0.1:9582/src/browser/tests/cdp/startup_navigation.html";

fn createWaitingTarget(ctx: *testing.TestContext) !*CDP.Target {
    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = true } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const target = try testing.firstTarget(&ctx.cdp().browser_context.?);
    try ctx.processMessage(.{ .id = 3, .method = "Network.enable", .sessionId = testing.defaultSessionId(target) });
    return target;
}

// The messages sent so far.
fn sentCount(ctx: *testing.TestContext) !usize {
    try ctx.read();
    return ctx.received.items.len;
}

// The page attachments and detachments sent from message `from` on, as
// "<envelope>+<session>" and "<envelope>-<session>", where the envelope is the
// browser session the event was sent on, or "root". A trailing "!" marks
// waitingForDebugger.
fn attachLog(ctx: *testing.TestContext, from: usize) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(testing.arena_allocator);
    var i = from;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const method = (msg.object.get("method") orelse continue).string;
        const sign: u8 = if (std.mem.eql(u8, method, "Target.attachedToTarget"))
            '+'
        else if (std.mem.eql(u8, method, "Target.detachedFromTarget"))
            '-'
        else
            continue;
        const params = msg.object.get("params").?.object;
        if (params.get("targetInfo")) |info| {
            if (!std.mem.eql(u8, info.object.get("type").?.string, "page")) continue;
        }
        if (out.written().len > 0) try out.writer.writeByte(' ');
        const envelope = if (msg.object.get("sessionId")) |sid| sid.string else "root";
        try out.writer.print("{s}{c}{s}", .{ envelope, sign, params.get("sessionId").?.string });
        if (params.get("waitingForDebugger")) |waiting| {
            if (waiting.bool) try out.writer.writeByte('!');
        }
    }
    return out.written();
}

// Whether `target`'s first navigation still waits after a runner tick.
fn navigationHeld(target: *CDP.Target) !bool {
    var runner = target.session.runner(.{});
    _ = try runner.tickForFrame(target.frame_id.?, 20, .{ .until = .done });
    return std.mem.eql(u8, "about:blank", target.mainFrame().?.url);
}

fn expectNavigationRuns(target: *CDP.Target) !void {
    var runner = target.session.runner(.{});
    try runner.waitForFrame(target.frame_id.?, 2000, .{ .until = .done });
    try std.testing.expectEqualStrings(startup_url, target.mainFrame().?.url);
}

const auto_on = .{ .autoAttach = true, .waitForDebuggerOnStart = false };
const auto_wait = .{ .autoAttach = true, .waitForDebuggerOnStart = true };
const auto_off = .{ .autoAttach = false, .waitForDebuggerOnStart = false };

// Playwright keeps root auto-attach on while a helper's browser session
// turns its own on and off. As in Chrome, each scope attaches a new page with
// a session of its own, and turning one off leaves the other.
test "cdp.target: each scope auto-attaches a new page with its own session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_on });

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-1 BSID-1+SID-2", try attachLog(&ctx, mark));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 5, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_off });
    try std.testing.expectEqualStrings("BSID-1-SID-2", try attachLog(&ctx, mark));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-3", try attachLog(&ctx, mark));
}

test "cdp.target: the root turning auto-attach off keeps a browser session's" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_on });
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 5, .method = "Target.setAutoAttach", .params = auto_off });
    try std.testing.expectEqualStrings("root-SID-1", try attachLog(&ctx, mark));
    try ctx.expectSentResult(null, .{ .id = 5 });

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("BSID-1+SID-3", try attachLog(&ctx, mark));
}

// Chrome holds the page until every waiting attachment resumed through its
// own session. A resume through another session releases nothing.
test "cdp.target: a page waits until each waiting attachment resumes" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_wait });

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-1! BSID-1+SID-2!", try attachLog(&ctx, mark));
    const target = try testing.firstTarget(&ctx.cdp().browser_context.?);

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 5, .method = "Target.attachToTarget", .params = .{ .targetId = &target.target_id.? } });
    try std.testing.expectEqualStrings("root+SID-3", try attachLog(&ctx, mark));

    try ctx.processMessage(.{ .id = 6, .method = "Page.navigate", .sessionId = "SID-3", .params = .{ .url = startup_url } });
    try ctx.processMessage(.{ .id = 7, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-3" });
    try ctx.expectSentResult(null, .{ .id = 7, .session_id = "SID-3" });
    try testing.expect(try navigationHeld(target));
    try ctx.processMessage(.{ .id = 8, .method = "Runtime.runIfWaitingForDebugger" });
    try ctx.expectSentResult(null, .{ .id = 8 });
    try testing.expect(try navigationHeld(target));
    try ctx.processMessage(.{ .id = 9, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-1" });
    try ctx.expectSentResult(null, .{ .id = 9, .session_id = "SID-1" });
    try testing.expect(try navigationHeld(target));

    try ctx.processMessage(.{ .id = 10, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-2" });
    try expectNavigationRuns(target);
    try ctx.expectSentResult(.{ .frameId = &target.target_id.? }, .{ .id = 6, .session_id = "SID-3" });
}

test "cdp.target: a scope turning auto-attach off releases only its own waits" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_wait });
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const target = try testing.firstTarget(&ctx.cdp().browser_context.?);
    try ctx.processMessage(.{ .id = 5, .method = "Page.navigate", .sessionId = "SID-1", .params = .{ .url = startup_url } });

    const mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_off });
    try std.testing.expectEqualStrings("BSID-1-SID-2", try attachLog(&ctx, mark));
    try testing.expect(try navigationHeld(target));

    try ctx.processMessage(.{ .id = 7, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-1" });
    try expectNavigationRuns(target);
}

// Chrome C11. Detaching a browser session ends its scope: its waits are
// released, and every session attached through it, automatically or not,
// goes with it. Only the browser session's own detach is sent.
test "cdp.target: a browser session's detach ends its scope" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t0 = try testing.firstTarget(bc);
    try ctx.processMessage(.{ .id = 4, .method = "Target.attachToTarget", .sessionId = "BSID-1", .params = .{ .targetId = &t0.target_id.? } });
    try ctx.expectSentResult(.{ .sessionId = "SID-2" }, .{ .id = 4, .session_id = "BSID-1" });

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 5, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_wait });
    try std.testing.expectEqualStrings("BSID-1+SID-3", try attachLog(&ctx, mark));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-4 BSID-1+SID-5!", try attachLog(&ctx, mark));
    const t1 = bc.targets.items[1];
    try ctx.processMessage(.{ .id = 7, .method = "Page.navigate", .sessionId = "SID-4", .params = .{ .url = startup_url } });
    try testing.expect(try navigationHeld(t1));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 8, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-1" } });
    try ctx.expectSentResult(null, .{ .id = 8 });
    try std.testing.expectEqualStrings("root-BSID-1", try attachLog(&ctx, mark));
    try expectNavigationRuns(t1);

    for ([_][]const u8{ "SID-2", "SID-3", "SID-5" }, 20..) |sid, msg_id| {
        try ctx.processMessage(.{ .id = msg_id, .method = "Runtime.evaluate", .sessionId = sid, .params = .{ .expression = "1" } });
        try ctx.expectSentError(-32001, "Unknown sessionId", .{ .id = msg_id });
    }
    try ctx.processMessage(.{ .id = 30, .method = "Runtime.evaluate", .sessionId = "SID-1", .params = .{ .expression = "1" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 1 } }, .{ .id = 30, .session_id = "SID-1" });
}

// Chrome C3. Turning auto-attach on attaches every existing page the scope
// has no automatic session on, an explicit session notwithstanding, without
// a wait. Turning it on again attaches nothing more.
// As in Chrome, a browser session's attach to a tab with no session is
// reported on that browser session and ends with it.
test "cdp.target: a browser session's first attach to a tab ends with it" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-9", .target_id = "TID-000000000B".* });

    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToTarget", .sessionId = "BSID-1", .params = .{ .targetId = "TID-000000000B" } });
    try ctx.expectSentResult(.{ .sessionId = "SID-1" }, .{ .id = 2, .session_id = "BSID-1" });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "SID-1", .targetInfo = .{ .targetId = "TID-000000000B" } }, .{ .session_id = "BSID-1" });

    try ctx.processMessage(.{ .id = 3, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-1" } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try testing.expectEqual(0, bc.attached_sessions.count());
    try ctx.processMessage(.{ .id = 4, .method = "Runtime.evaluate", .sessionId = "SID-1", .params = .{ .expression = "1" } });
    try ctx.expectSentError(-32001, "Unknown sessionId", .{ .id = 4 });
}

test "cdp.target: turning auto-attach on attaches the existing pages" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t1 = bc.targets.items[0];
    const t2 = bc.targets.items[1];
    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToTarget", .params = .{ .targetId = &t1.target_id.? } });

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.setAutoAttach", .params = auto_wait });
    try std.testing.expectEqualStrings("root+SID-2 root+SID-3", try attachLog(&ctx, mark));
    try ctx.expectSentResult(null, .{ .id = 4, .index = mark + 2 });

    try ctx.processMessage(.{ .id = 5, .method = "Page.navigate", .sessionId = "SID-3", .params = .{ .url = startup_url } });
    try expectNavigationRuns(t2);

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.setAutoAttach", .params = auto_wait });
    try std.testing.expectEqualStrings("", try attachLog(&ctx, mark));

    try ctx.processMessage(.{ .id = 7, .method = "Target.attachToBrowserTarget" });
    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 8, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_on });
    try std.testing.expectEqualStrings("BSID-1+SID-4 BSID-1+SID-5", try attachLog(&ctx, mark));
}

// The STARTUP placeholder stands for the root's first tab. A browser
// session's auto-attach doesn't announce it, and the root's still does.
test "cdp.target: a browser session's auto-attach doesn't announce the STARTUP placeholder" {
    var ctx = try testing.context();
    defer ctx.deinit();
    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 2, .method = "Target.setAutoAttach", .sessionId = "BSID-1", .params = auto_on });
    try ctx.expectSentResult(null, .{ .id = 2, .index = 2, .session_id = "BSID-1" });
    try ctx.expectSentCount(3);

    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .params = auto_on });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "STARTUP" }, .{ .index = 3 });
    try ctx.expectSentResult(null, .{ .id = 3, .index = 4 });
}

// The Target.targetCreated (+), targetDestroyed (-) and targetInfoChanged (~)
// events sent from message `from` on, as "<envelope><sign><targetId>", where
// the envelope is the session the event was sent on, or "root".
fn discoveryLog(ctx: *testing.TestContext, from: usize) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(testing.arena_allocator);
    var i = from;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const method = (msg.object.get("method") orelse continue).string;
        const sign: u8 = if (std.mem.eql(u8, method, "Target.targetCreated"))
            '+'
        else if (std.mem.eql(u8, method, "Target.targetDestroyed"))
            '-'
        else if (std.mem.eql(u8, method, "Target.targetInfoChanged"))
            '~'
        else
            continue;
        const params = msg.object.get("params").?.object;
        const target_id = if (params.get("targetInfo")) |info| info.object.get("targetId").?.string else params.get("targetId").?.string;
        if (out.written().len > 0) try out.writer.writeByte(' ');
        const envelope = if (msg.object.get("sessionId")) |sid| sid.string else "root";
        try out.writer.print("{s}{c}{s}", .{ envelope, sign, target_id });
    }
    return out.written();
}

// Chrome C9. Discovery belongs to each scope. Turning it on reports the
// existing pages to that scope, and only scopes with it on hear of pages
// created and closed after.
test "cdp.target: discovery is per scope and replays the existing pages" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("", try discoveryLog(&ctx, mark));
    const t0 = &bc.targets.items[0].target_id.?;

    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 3, .method = "Target.setDiscoverTargets", .sessionId = "BSID-1", .params = .{ .discover = true } });
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("BSID-1+{s}", .{t0}), try discoveryLog(&ctx, mark));
    try ctx.expectSentResult(null, .{ .id = 3, .index = mark + 1, .session_id = "BSID-1" });

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t1 = &bc.targets.items[1].target_id.?;
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("BSID-1+{s}", .{t1}), try discoveryLog(&ctx, mark));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 5, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("root+{s} root+{s}", .{ t0, t1 }), try discoveryLog(&ctx, mark));

    const closed = t1.*;
    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.closeTarget", .params = .{ .targetId = &closed } });
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("root-{s} BSID-1-{s}", .{ &closed, &closed }), try discoveryLog(&ctx, mark));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 7, .method = "Target.setDiscoverTargets", .sessionId = "BSID-1", .params = .{ .discover = false } });
    try ctx.processMessage(.{ .id = 8, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t2 = bc.targets.items[1].target_id.?;
    try ctx.processMessage(.{ .id = 9, .method = "Target.closeTarget", .params = .{ .targetId = &t2 } });
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("root+{s} root-{s}", .{ &t2, &t2 }), try discoveryLog(&ctx, mark));
}

// Chrome sent neither event to a client that created, attached to and
// closed its tab with discovery off. The close still detaches each session.
test "cdp.target: with discovery off, a tab's create and close send no target events" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});
    const mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const target_id = bc.targets.items[0].target_id.?;
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToTarget", .params = .{ .targetId = &target_id } });
    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToTarget", .params = .{ .targetId = &target_id } });
    try ctx.processMessage(.{ .id = 4, .method = "Target.closeTarget", .params = .{ .targetId = &target_id } });
    try ctx.expectSentResult(.{ .success = true }, .{ .id = 4 });
    try std.testing.expectEqualStrings("", try discoveryLog(&ctx, mark));
    try std.testing.expectEqualStrings("root+SID-1 root+SID-2 root-SID-1 root-SID-2", try attachLog(&ctx, mark));
    try ctx.expectSentEvent("Inspector.detached", .{ .reason = "Render process gone." }, .{ .session_id = "SID-1" });
    try ctx.expectSentEvent("Inspector.detached", .{ .reason = "Render process gone." }, .{ .session_id = "SID-2" });
}

// In Chrome a page session's Target.setDiscoverTargets is a scope of its own.
test "cdp.target: a page session's discovery is its own" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t0 = &bc.targets.items[0].target_id.?;
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToTarget", .params = .{ .targetId = t0 } });

    var mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 3, .method = "Target.setDiscoverTargets", .sessionId = "SID-1", .params = .{ .discover = true } });
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("SID-1+{s}", .{t0}), try discoveryLog(&ctx, mark));

    mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t1 = &bc.targets.items[1].target_id.?;
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("SID-1+{s}", .{t1}), try discoveryLog(&ctx, mark));
}

// BrowserContext.endScope marks every session it ends detached, then detaches
// them one by one. A detach hands on the requests paused at its session,
// which can send events while the sessions after it are still listed. A
// session whose detach began gets nothing, discovery events included, as
// Target.sessionsWith already ensures for the page domains.
test "cdp.target: a session whose detach began gets no discovery event" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t0 = &bc.targets.items[0].target_id.?;
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToTarget", .params = .{ .targetId = t0 } });
    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToTarget", .params = .{ .targetId = t0 } });
    try ctx.processMessage(.{ .id = 4, .method = "Target.setDiscoverTargets", .sessionId = "SID-1", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 5, .method = "Target.setDiscoverTargets", .sessionId = "SID-2", .params = .{ .discover = true } });

    // where endScope leaves SID-2 while SID-1's detach runs
    bc.attached_sessions.get("SID-2").?.state = .detached;
    const mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 6, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t1 = &bc.targets.items[1].target_id.?;
    try std.testing.expectEqualStrings(try testing.arena_allocator.print("SID-1+{s}", .{t1}), try discoveryLog(&ctx, mark));
}

// Inspector.detached, Target.detachedFromTarget and Target.targetDestroyed
// sent from message `from` on, one line each: the envelope ("root" or the
// session the event was sent on), the method, and its session or target if
// it has one.
fn closeLog(ctx: *testing.TestContext, from: usize) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(testing.arena_allocator);
    var i = from;
    while (try ctx.getSentMessage(i)) |msg| : (i += 1) {
        const method = (msg.object.get("method") orelse continue).string;
        const params = msg.object.get("params").?.object;
        const subject: ?[]const u8 = if (std.mem.eql(u8, method, "Inspector.detached"))
            null
        else if (std.mem.eql(u8, method, "Target.detachedFromTarget"))
            params.get("sessionId").?.string
        else if (std.mem.eql(u8, method, "Target.targetDestroyed"))
            params.get("targetId").?.string
        else
            continue;
        const envelope = if (msg.object.get("sessionId")) |sid| sid.string else "root";
        try out.writer.print("{s} {s}", .{ envelope, method });
        if (subject) |s| try out.writer.print(" {s}", .{s});
        try out.writer.writeByte('\n');
    }
    return out.written();
}

const CloseHow = enum { close_target, page_close, dispose };

// Chrome sends nothing on a session after its detach. A closing target's own
// session with discovery on gets Inspector.detached, never the target's
// targetDestroyed. The other scopes with discovery on get it after the
// detach, in the order Chrome sent it.
fn expectOwnSessionMissesTargetDestroyed(how: CloseHow) !void {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{});
    try ctx.processMessage(.{ .id = 1, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.setDiscoverTargets", .sessionId = "BSID-1", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try ctx.processMessage(.{ .id = 5, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const t0 = bc.targets.items[0].target_id.?;
    const t1 = bc.targets.items[1].target_id.?;
    try ctx.processMessage(.{ .id = 6, .method = "Target.attachToTarget", .params = .{ .targetId = &t0 } });
    try ctx.expectSentResult(.{ .sessionId = "SID-1" }, .{ .id = 6 });
    try ctx.processMessage(.{ .id = 7, .method = "Target.attachToTarget", .params = .{ .targetId = &t1 } });
    try ctx.expectSentResult(.{ .sessionId = "SID-2" }, .{ .id = 7 });
    try ctx.processMessage(.{ .id = 8, .method = "Target.setDiscoverTargets", .sessionId = "SID-1", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 9, .method = "Target.setDiscoverTargets", .sessionId = "SID-2", .params = .{ .discover = true } });

    const mark = try sentCount(&ctx);
    switch (how) {
        .close_target => try ctx.processMessage(.{ .id = 10, .method = "Target.closeTarget", .params = .{ .targetId = &t0 } }),
        .page_close => try ctx.processMessage(.{ .id = 10, .method = "Page.close", .sessionId = "SID-1" }),
        .dispose => try ctx.processMessage(.{ .id = 10, .method = "Target.disposeBrowserContext", .params = .{ .browserContextId = bc.id } }),
    }

    const t0_closed = try testing.arena_allocator.print(
        \\SID-1 Inspector.detached
        \\root Target.detachedFromTarget SID-1
        \\root Target.targetDestroyed {s}
        \\BSID-1 Target.targetDestroyed {s}
        \\SID-2 Target.targetDestroyed {s}
        \\
    , .{ &t0, &t0, &t0 });
    // Lightpanda's one context holds both targets, so disposing it closes
    // both. SID-2 still hears of the first, as in Chrome, before its own close.
    const expected = if (how == .dispose) try testing.arena_allocator.print(
        \\{s}SID-2 Inspector.detached
        \\root Target.detachedFromTarget SID-2
        \\root Target.targetDestroyed {s}
        \\BSID-1 Target.targetDestroyed {s}
        \\
    , .{ t0_closed, &t1, &t1 }) else t0_closed;
    try std.testing.expectEqualStrings(expected, try closeLog(&ctx, mark));
}

test "cdp.target: Target.closeTarget sends no targetDestroyed on the target's own session" {
    try expectOwnSessionMissesTargetDestroyed(.close_target);
}

test "cdp.target: Page.close sends no targetDestroyed on the target's own session" {
    try expectOwnSessionMissesTargetDestroyed(.page_close);
}

test "cdp.target: disposeBrowserContext sends no targetDestroyed on a target's own session" {
    try expectOwnSessionMissesTargetDestroyed(.dispose);
}

test "cdp.target: targetInfoChanged goes to each scope with discovery on" {
    var ctx = try testing.context();
    defer ctx.deinit();
    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 2, .method = "Target.setDiscoverTargets", .sessionId = "BSID-1", .params = .{ .discover = true } });
    const mark = try sentCount(&ctx);
    const bc = try ctx.loadBrowserContext(.{ .url = "cdp/accname.html", .target_id = "FID-000000000I".* });
    const target = try testing.firstTarget(bc);
    try ctx.expectSentEvent("Target.targetInfoChanged", .{ .targetInfo = .{ .targetId = &target.target_id.?, .title = "AccName Fixture" } }, .{ .session_id = "BSID-1" });
    const events = try discoveryLog(&ctx, mark);
    try testing.expect(std.mem.indexOf(u8, events, "root") == null);
}

test "cdp.target: several targets in one browser context" {
    var ctx = try testing.context();
    defer ctx.deinit();

    const targets = try createTargets(&ctx, 2);
    const a = targets[0];
    const b = targets[1];
    try testing.expect(!std.mem.eql(u8, &a.target_id.?, &b.target_id.?));
    try testing.expect(!std.mem.eql(u8, testing.defaultSessionId(a), testing.defaultSessionId(b)));
    try testing.expect(a.group_id != b.group_id);

    try ctx.processMessage(.{ .id = 2, .method = "Target.getTargets" });
    const result = (try sentResult(&ctx, 2)).?;
    try testing.expectEqual(2, result.object.get("targetInfos").?.array.items.len);

    try navigateTarget(&ctx, a, 3, "cdp/dom1.html");
    try navigateTarget(&ctx, b, 4, "cdp/dom2.html");

    // Each session evaluates in its own page.
    try ctx.processMessage(.{ .id = 5, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(a), .params = .{ .expression = "location.pathname" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "/src/browser/tests/cdp/dom1.html" } }, .{ .id = 5 });
    try ctx.processMessage(.{ .id = 6, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(b), .params = .{ .expression = "location.pathname" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "/src/browser/tests/cdp/dom2.html" } }, .{ .id = 6 });

    // Each page has its own history: the navigation replaced the initial
    // about:blank entry.
    try ctx.processMessage(.{ .id = 7, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(a), .params = .{ .expression = "history.length" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 1 } }, .{ .id = 7 });
    try ctx.processMessage(.{ .id = 9, .method = "Runtime.evaluate", .sessionId = testing.defaultSessionId(b), .params = .{ .expression = "history.length" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "number", .value = 1 } }, .{ .id = 9 });

    // DOM node ids belong to their target.
    try ctx.processMessage(.{ .id = 8, .method = "DOM.getDocument", .sessionId = testing.defaultSessionId(a) });
    try ctx.expectSentResult(null, .{ .id = 8, .session_id = testing.defaultSessionId(a) });
    try testing.expect(a.node_registry.lookup_by_id.count() > 0);
    try testing.expectEqual(0, b.node_registry.lookup_by_id.count());
}

test "cdp.target: page events go to the session of their target" {
    var ctx = try testing.context();
    defer ctx.deinit();

    const targets = try createTargets(&ctx, 2);
    const a = targets[0];
    const b = targets[1];

    try ctx.processMessage(.{ .id = 2, .method = "Network.enable", .sessionId = testing.defaultSessionId(a) });
    try ctx.processMessage(.{ .id = 3, .method = "Network.enable", .sessionId = testing.defaultSessionId(b) });
    try ctx.processMessage(.{ .id = 4, .method = "Runtime.enable", .sessionId = testing.defaultSessionId(a) });
    try ctx.processMessage(.{ .id = 6, .method = "Page.enable", .sessionId = testing.defaultSessionId(a) });
    try ctx.processMessage(.{ .id = 7, .method = "Page.enable", .sessionId = testing.defaultSessionId(b) });

    try navigateTarget(&ctx, b, 5, "cdp/dom2.html");

    const requests = try sentEvents(&ctx, "Network.requestWillBeSent");
    try testing.expect(requests.len > 0);
    for (requests) |msg| {
        try testing.expectEqual(testing.defaultSessionId(b), msg.object.get("sessionId").?.string);
    }

    // Runtime is enabled on A only, which must not see B's contexts.
    const b_frame_id = &id.toFrameId(b.frame_id.?);
    for (try sentEvents(&ctx, "Runtime.executionContextCreated")) |msg| {
        const aux_data = msg.object.get("params").?.object.get("context").?.object.get("auxData").?;
        try testing.expect(!std.mem.eql(u8, b_frame_id, aux_data.object.get("frameId").?.string));
    }

    // Page events too.
    const navigated = try sentEvents(&ctx, "Page.frameNavigated");
    try testing.expect(navigated.len > 0);
    for (navigated) |msg| {
        try testing.expectEqual(testing.defaultSessionId(b), msg.object.get("sessionId").?.string);
    }
}

test "cdp.target: closing a target keeps the others" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    const targets = try createTargets(&ctx, 2);
    const a = targets[0];
    const b = targets[1];
    const a_target_id = a.target_id.?;
    const b_session_id = testing.defaultSessionId(b);

    try ctx.processMessage(.{ .id = 2, .method = "Target.closeTarget", .params = .{ .targetId = &a_target_id } });
    try ctx.expectSentResult(.{ .success = true }, .{ .id = 2 });
    try ctx.expectSentEvent("Target.targetDestroyed", .{ .targetId = &a_target_id }, .{});

    const bc = &ctx.cdp().browser_context.?;
    try testing.expectEqual(1, bc.targets.items.len);
    try testing.expectEqual(b, try testing.firstTarget(bc));

    try navigateTarget(&ctx, b, 3, "cdp/dom1.html");
    try ctx.processMessage(.{ .id = 4, .method = "Runtime.evaluate", .sessionId = b_session_id, .params = .{ .expression = "location.pathname" } });
    try ctx.expectSentResult(.{ .result = .{ .type = "string", .value = "/src/browser/tests/cdp/dom1.html" } }, .{ .id = 4 });

    try ctx.processMessage(.{ .id = 5, .method = "Target.closeTarget", .params = .{ .targetId = &a_target_id } });
    try ctx.expectSentError(-31998, "UnknownTargetId", .{ .id = 5 });
}

// A target's state (node registry, isolated worlds) is cleaned up with its
// own page only, so it must not take in another page's frames.
test "cdp.target: a frame id of another target is rejected" {
    var ctx = try testing.context();
    defer ctx.deinit();

    const targets = try createTargets(&ctx, 2);
    const a = targets[0];
    const b = targets[1];
    const a_frame_id = &id.toFrameId(a.frame_id.?);
    const b_frame_id = &id.toFrameId(b.frame_id.?);

    try ctx.processMessage(.{ .id = 2, .method = "Page.createIsolatedWorld", .sessionId = testing.defaultSessionId(a), .params = .{ .frameId = b_frame_id, .worldName = "utility" } });
    try ctx.expectSentError(-32000, "Frame with the given id does not belong to the target.", .{ .id = 2 });
    try testing.expectEqual(0, a.isolated_worlds.items.len);

    try ctx.processMessage(.{ .id = 3, .method = "Accessibility.getFullAXTree", .sessionId = testing.defaultSessionId(a), .params = .{ .frameId = b_frame_id } });
    try ctx.expectSentError(-32000, "Frame with the given id does not belong to the target.", .{ .id = 3 });

    // The target's own frame still works.
    try ctx.processMessage(.{ .id = 4, .method = "Page.createIsolatedWorld", .sessionId = testing.defaultSessionId(a), .params = .{ .frameId = a_frame_id, .worldName = "utility" } });
    try testing.expect(try sentResult(&ctx, 4) != null);
    try testing.expectEqual(1, a.isolated_worlds.items.len);
}

test "cdp.target: createTarget is capped" {
    var ctx = try testing.context();
    defer ctx.deinit();

    _ = try createTargets(&ctx, CDP.Target.max_targets);
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try ctx.expectSentError(-32000, "Cannot have more than 16 targets at a time", .{ .id = 2 });
}

// chromedp's flow: auto-attach set on the first tab's session, then each new
// tab created and attached explicitly. Each tab must get one session, which
// receives its page's events.
test "cdp.target: setAutoAttach on a page session doesn't attach new pages" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 1, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const bc = &ctx.cdp().browser_context.?;
    const first = try testing.firstTarget(bc);
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToTarget", .params = .{ .targetId = &first.target_id.? } });
    const first_session_id = testing.defaultSessionId(first);

    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .sessionId = first_session_id, .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false, .flatten = true } });
    try ctx.expectSentResult(null, .{ .id = 3, .session_id = first_session_id });
    try testing.expectEqual(.disabled, ctx.client().root_scope.auto_attach);

    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const second = bc.targets.items[1];
    try testing.expectEqual(null, second.bc.defaultSession(second, ctx.client()));

    try ctx.processMessage(.{ .id = 5, .method = "Target.attachToTarget", .params = .{ .targetId = &second.target_id.? } });
    try ctx.expectSentResult(.{ .sessionId = testing.defaultSessionId(second) }, .{ .id = 5 });
    try testing.expectEqual(2, bc.attached_sessions.count());
}

test "cdp.target: closeTarget closes the STARTUP placeholder" {
    var ctx = try testing.context();
    defer ctx.deinit();

    // Not announced yet: there's nothing to close.
    try ctx.processMessage(.{ .id = 1, .method = "Target.closeTarget", .params = .{ .targetId = "TID-STARTUP" } });
    try ctx.expectSentError(-31998, "BrowserContextNotLoaded", .{ .id = 1 });

    try ctx.processMessage(.{ .id = 2, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentCount(3);

    // Playwright's page.close() on browser.contexts()[0].pages()[0].
    try ctx.processMessage(.{ .id = 3, .method = "Target.closeTarget", .params = .{ .targetId = "TID-STARTUP" } });
    try ctx.expectSentResult(.{ .success = true }, .{ .id = 3, .index = 3 });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .targetId = "TID-STARTUP", .sessionId = "STARTUP" }, .{ .index = 4 });
    // Playwright has discovery off, so it hears of no targetDestroyed.
    try ctx.expectSentCount(5);

    // Closed for good: not announced again, not closed twice.
    try ctx.processMessage(.{ .id = 4, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentResult(null, .{ .id = 4, .index = 5 });
    try ctx.expectSentCount(6);
    try ctx.processMessage(.{ .id = 5, .method = "Target.closeTarget", .params = .{ .targetId = "TID-STARTUP" } });
    try ctx.expectSentError(-31998, "BrowserContextNotLoaded", .{ .id = 5 });

    // Real targets are unaffected.
    try ctx.processMessage(.{ .id = 6, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try testing.expectEqual(1, ctx.cdp().browser_context.?.targets.items.len);
}

test "cdp.target: Page.close on the STARTUP session closes the placeholder" {
    var ctx = try testing.context();
    defer ctx.deinit();

    // With discovery on, as Puppeteer has it, the close also sends targetDestroyed.
    try ctx.processMessage(.{ .id = 0, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentCount(3);

    try ctx.processMessage(.{ .id = 2, .method = "Page.close", .sessionId = "STARTUP" });
    try ctx.expectSentResult(null, .{ .id = 2, .index = 3, .session_id = "STARTUP" });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .targetId = "TID-STARTUP", .sessionId = "STARTUP" }, .{ .index = 4 });
    try ctx.expectSentEvent("Target.targetDestroyed", .{ .targetId = "TID-STARTUP" }, .{ .index = 5 });
    try ctx.expectSentCount(6);

    try ctx.processMessage(.{ .id = 3, .method = "Page.close", .sessionId = "STARTUP" });
    try ctx.expectSentError(-31999, "TargetNotLoaded", .{ .id = 3 });
}

// The STARTUP placeholder stands for Chrome's first tab. Chrome detaches that
// tab's session with a detachedFromTarget before the reply, and attaches the
// tab again when auto-attach is turned on again.
test "cdp.target: detachFromTarget detaches the STARTUP placeholder" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "STARTUP" }, .{ .index = 0 });
    try ctx.expectSentCount(2);

    try ctx.processMessage(.{ .id = 2, .method = "Target.detachFromTarget", .params = .{ .sessionId = "STARTUP" } });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .targetId = "TID-STARTUP", .sessionId = "STARTUP" }, .{ .index = 2 });
    try ctx.expectSentResult(null, .{ .id = 2, .index = 3 });

    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentResult(null, .{ .id = 3, .index = 5 });
    const again = (try ctx.getSentMessage(4)).?.object;
    try testing.expectEqualSlices(u8, "Target.attachedToTarget", again.get("method").?.string);
    try testing.expectEqualSlices(u8, "STARTUP", again.get("params").?.object.get("sessionId").?.string);
}

// Playwright attaches to the placeholder before it makes a page, so the
// placeholder is still attached once a browser context exists.
test "cdp.target: detachFromTarget detaches the STARTUP placeholder after a page exists" {
    var ctx = try testing.context();
    defer ctx.deinit();

    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentCount(2);
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "SID-1" }, .{});
    try ctx.expectSentResult(null, .{ .id = 2 });
    const sent = ctx.received.items.len;

    try ctx.processMessage(.{ .id = 3, .method = "Target.detachFromTarget", .params = .{ .sessionId = "STARTUP" } });
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .targetId = "TID-STARTUP", .sessionId = "STARTUP" }, .{ .index = sent });
    try ctx.expectSentResult(null, .{ .id = 3, .index = sent + 1 });

    // The page keeps its session, and the placeholder isn't announced now
    // that a real page exists.
    try ctx.processMessage(.{ .id = 4, .method = "Target.setAutoAttach", .params = .{ .autoAttach = true, .waitForDebuggerOnStart = false } });
    try ctx.expectSentResult(null, .{ .id = 4, .index = sent + 2 });
    try ctx.expectSentCount(sent + 3);
    try ctx.processMessage(.{ .id = 5, .method = "Runtime.evaluate", .sessionId = "SID-1", .params = .{ .expression = "1" } });
    try ctx.expectSentResult(.{ .result = .{ .value = 1 } }, .{ .id = 5, .session_id = "SID-1" });
}

// Clients of one browser, as Chrome keeps its connections apart: a
// session belongs to the client that made it, and another client can't name
// it. With one client these rules never refuse anything.

test "cdp.client: another client's sessions are unknown to it" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{ .id = "BID-9", .session_id = "SID-A", .target_id = "TID-000000000B".*, .url = "hi.html" });
    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.expectSentResult(.{ .sessionId = "BSID-1" }, .{ .id = 1 });
    const a_sent = try sentCount(&ctx);

    // As in Chrome: -32001 in the envelope, -32602 in Target params.
    const b = try ctx.addClient();
    const message = "{\"id\":1,\"method\":\"Runtime.evaluate\",\"params\":{\"expression\":\"1\"}}";
    try b.processMessage(.{ .id = 1, .method = "Runtime.evaluate", .sessionId = "SID-A", .params = .{ .expression = "1" } });
    try b.expectSentError(-32001, "Unknown sessionId", .{ .id = 1 });
    try b.processMessage(.{ .id = 2, .method = "Target.getBrowserContexts", .sessionId = "BSID-1" });
    try b.expectSentError(-32001, "Unknown sessionId", .{ .id = 2 });
    try b.processMessage(.{ .id = 3, .method = "Target.sendMessageToTarget", .params = .{ .sessionId = "SID-A", .message = message } });
    try b.expectSentError(-32602, "No session with given id", .{ .id = 3 });
    try b.processMessage(.{ .id = 4, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-A" } });
    try b.expectSentError(-32602, "No session with given id", .{ .id = 4 });
    try b.processMessage(.{ .id = 5, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-1" } });
    try b.expectSentError(-32602, "No session with given id", .{ .id = 5 });
    try b.expectSentCount(5);

    // A heard nothing of it, and its sessions still answer.
    try ctx.expectSentCount(a_sent);
    try ctx.processMessage(.{ .id = 2, .method = "Runtime.evaluate", .sessionId = "SID-A", .params = .{ .expression = "6 * 7" } });
    try ctx.expectSentResult(.{ .result = .{ .value = 42 } }, .{ .id = 2, .session_id = "SID-A" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.getBrowserContexts", .sessionId = "BSID-1" });
    try ctx.expectSentResult(.{ .browserContextIds = &.{"BID-9"} }, .{ .id = 3, .session_id = "BSID-1" });
}

// A command with no session uses its own client's oldest session on the
// first page, else gets the answer of a page nobody attached to.
test "cdp.client: a command with no session never uses another client's session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{ .id = "BID-9", .session_id = "SID-A", .target_id = "TID-000000000B".*, .url = "hi.html" });
    const a_sent = try sentCount(&ctx);
    const b = try ctx.addClient();

    try b.processMessage(.{ .id = 1, .method = "Runtime.evaluate", .params = .{ .expression = "1" } });
    try b.expectSentError(-31998, "SessionNotAttached", .{ .id = 1 });
    try b.processMessage(.{ .id = 2, .method = "Page.navigate", .params = .{ .url = "about:blank" } });
    try b.expectSentError(-31998, "SessionIdNotLoaded", .{ .id = 2 });
    try b.processMessage(.{ .id = 3, .method = "Target.detachFromTarget" });
    try b.expectSentResult(null, .{ .id = 3 });
    // A's inspector got none of them: its replies would have come to A.
    try ctx.expectSentCount(a_sent);

    try b.processMessage(.{ .id = 4, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
    try b.expectSentResult(.{ .sessionId = "SID-1" }, .{ .id = 4 });
    try b.processMessage(.{ .id = 5, .method = "Runtime.evaluate", .params = .{ .expression = "6 * 7" } });
    try b.expectSentResult(.{ .result = .{ .value = 42 } }, .{ .id = 5 });
    try ctx.processMessage(.{ .id = 1, .method = "Runtime.evaluate", .params = .{ .expression = "1 + 1" } });
    try ctx.expectSentResult(.{ .result = .{ .value = 2 } }, .{ .id = 1 });
    try ctx.expectSentCount(a_sent + 1);
}

test "cdp.client: each client's auto-attach and discovery are its own" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    const b = try ctx.addClient();
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try b.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try b.processMessage(.{ .id = 2, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });

    // Each client's root attaches the new page with a session of its own,
    // and only B, which turned discovery on, hears of the page.
    var a_mark = try sentCount(&ctx);
    var b_mark = try sentCount(b);
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-1", try attachLog(&ctx, a_mark));
    try std.testing.expectEqualStrings("root+SID-2", try attachLog(b, b_mark));
    try b.expectSentEvent("Target.targetCreated", .{ .targetInfo = .{ .url = "about:blank" } }, .{});
    try ctx.expectSentCount(a_mark + 2);

    // A turning its auto-attach off detaches only A's session.
    a_mark = try sentCount(&ctx);
    b_mark = try sentCount(b);
    try ctx.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .params = auto_off });
    try std.testing.expectEqualStrings("root-SID-1", try attachLog(&ctx, a_mark));
    try b.expectSentCount(b_mark);

    a_mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("", try attachLog(&ctx, a_mark));
    try std.testing.expectEqualStrings("root+SID-3", try attachLog(b, b_mark));
}

test "cdp.client: each client has its own STARTUP placeholder" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const b = try ctx.addClient();

    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try ctx.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "STARTUP" }, .{ .index = 0 });
    try b.expectSentCount(0);
    try b.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try b.expectSentEvent("Target.attachedToTarget", .{ .sessionId = "STARTUP" }, .{ .index = 0 });

    // A closing its placeholder leaves B's.
    try ctx.processMessage(.{ .id = 2, .method = "Target.closeTarget", .params = .{ .targetId = "TID-STARTUP" } });
    try ctx.expectSentResult(.{ .success = true }, .{ .id = 2 });
    try b.expectSentCount(2);
    try b.processMessage(.{ .id = 2, .method = "Target.closeTarget", .params = .{ .targetId = "TID-STARTUP" } });
    try b.expectSentResult(.{ .success = true }, .{ .id = 2 });
    try b.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = "STARTUP" }, .{});
}

// Chrome holds a page that two connections wait on until both resumed. Only
// a client's own session resumes its wait, and a detach alone releases none.
test "cdp.client: a page waits until each client's waiting attachment resumes" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    const b = try ctx.addClient();
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });
    try b.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });

    const a_mark = try sentCount(&ctx);
    const b_mark = try sentCount(b);
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-1!", try attachLog(&ctx, a_mark));
    try std.testing.expectEqualStrings("root+SID-2!", try attachLog(b, b_mark));
    const target = try testing.firstTarget(&ctx.cdp().browser_context.?);
    try ctx.processMessage(.{ .id = 3, .method = "Page.navigate", .sessionId = "SID-1", .params = .{ .url = startup_url } });

    try b.processMessage(.{ .id = 2, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-1" });
    try b.expectSentError(-32001, "Unknown sessionId", .{ .id = 2 });
    try ctx.processMessage(.{ .id = 4, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-1" });
    try ctx.expectSentResult(null, .{ .id = 4, .session_id = "SID-1" });
    try testing.expect(try navigationHeld(target));

    try b.processMessage(.{ .id = 3, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-2" });
    try expectNavigationRuns(target);
    try ctx.expectSentResult(.{ .frameId = &target.target_id.? }, .{ .id = 3, .session_id = "SID-1" });
}

test "cdp.client: another client's detach releases no wait" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    const b = try ctx.addClient();
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });
    try b.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });
    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const target = try testing.firstTarget(&ctx.cdp().browser_context.?);
    try ctx.processMessage(.{ .id = 3, .method = "Page.navigate", .sessionId = "SID-1", .params = .{ .url = startup_url } });
    try ctx.processMessage(.{ .id = 4, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-1" });

    try b.processMessage(.{ .id = 2, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-2" } });
    try b.expectSentResult(null, .{ .id = 2 });
    try testing.expect(try navigationHeld(target));

    // B's scope turning auto-attach off releases B's wait.
    try b.processMessage(.{ .id = 3, .method = "Target.setAutoAttach", .params = auto_off });
    try expectNavigationRuns(target);
}

// A client's leave (CDP.leave, the first of its two phases): its scopes end,
// its debugger waits go and its sessions detach, with nothing sent to it.
// Another client keeps all of its own. CDP.reap then frees the client.
test "cdp.client: a client's leave detaches its sessions and releases its waits" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{});
    const b = try ctx.addClient();
    try ctx.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_on });
    try b.processMessage(.{ .id = 1, .method = "Target.setAutoAttach", .params = auto_wait });
    try b.processMessage(.{ .id = 2, .method = "Target.setDiscoverTargets", .params = .{ .discover = true } });

    try ctx.processMessage(.{ .id = 2, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    const cdp = ctx.cdp();
    const bc = &cdp.browser_context.?;
    const target = try testing.firstTarget(bc);
    try ctx.processMessage(.{ .id = 3, .method = "Page.navigate", .sessionId = "SID-1", .params = .{ .url = startup_url } });
    try testing.expect(try navigationHeld(target));
    const b_sent = try sentCount(b);

    cdp.leave(b.client());
    // B's wait went with B, so the page runs, and A gets its reply.
    try expectNavigationRuns(target);
    try ctx.expectSentResult(.{ .frameId = &target.target_id.? }, .{ .id = 3, .session_id = "SID-1" });
    try testing.expectEqual(null, bc.findSession(b.client(), "SID-2"));

    // B's scopes are gone: a new page is A's alone, and B hears of nothing.
    const a_mark = try sentCount(&ctx);
    try ctx.processMessage(.{ .id = 4, .method = "Target.createTarget", .params = .{ .url = "about:blank" } });
    try std.testing.expectEqualStrings("root+SID-3", try attachLog(&ctx, a_mark));
    try ctx.processMessage(.{ .id = 5, .method = "Runtime.evaluate", .sessionId = "SID-1", .params = .{ .expression = "6 * 7" } });
    try ctx.expectSentResult(.{ .result = .{ .value = 42 } }, .{ .id = 5, .session_id = "SID-1" });
    try b.expectSentCount(b_sent);

    // Phase 2, with nothing on the stack.
    try testing.expectEqual(2, cdp.clients.count());
    cdp.reap();
    try testing.expectEqual(1, cdp.clients.count());
}

test "cdp.client: a session's events and inspector replies go to its own client" {
    var ctx = try testing.context();
    defer ctx.deinit();
    _ = try ctx.loadBrowserContext(.{ .id = "BID-9", .session_id = "SID-A", .target_id = "TID-000000000B".*, .url = "hi.html" });
    const a_sent = try sentCount(&ctx);
    const b = try ctx.addClient();

    try b.processMessage(.{ .id = 1, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-000000000B" } });
    try b.expectSentResult(.{ .sessionId = "SID-1" }, .{ .id = 1 });
    try b.processMessage(.{ .id = 2, .method = "Runtime.enable", .sessionId = "SID-1" });
    try b.expectSentEvent("Runtime.executionContextCreated", null, .{ .session_id = "SID-1" });
    try b.processMessage(.{ .id = 3, .method = "Runtime.evaluate", .sessionId = "SID-1", .params = .{ .expression = "console.log('to b'), 7" } });
    try b.expectSentEvent("Runtime.consoleAPICalled", .{ .args = .{.{ .value = "to b" }} }, .{ .session_id = "SID-1" });
    try b.expectSentResult(.{ .result = .{ .value = 7 } }, .{ .id = 3, .session_id = "SID-1" });
    try ctx.expectSentCount(a_sent);
}
