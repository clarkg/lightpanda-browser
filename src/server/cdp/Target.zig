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

//! A CDP page target: one top-level Page of the BrowserContext's Session and
//! the CDP state that belongs to it. A BrowserContext holds up to
//! `max_targets` of them; they share its cookies and storage.
//!
//! Notifications are dispatched session-wide, so a handler registered by a
//! target sees every page's events and keeps those of its own page.

const std = @import("std");
const lp = @import("lightpanda");

const CDP = @import("CDP.zig");
const Node = @import("Node.zig");
const AXNode = @import("AXNode.zig");
const NodeRegistry = @import("../../NodeRegistry.zig");
const Notification = @import("../../Notification.zig");

const HttpClient = @import("../../network/HttpClient.zig");

const Mime = @import("../../browser/Mime.zig");
const Page = @import("../../browser/Page.zig");
const Frame = @import("../../browser/Frame.zig");
const Session = @import("../../browser/Session.zig");
const html5ever = @import("../../browser/parser/html5ever.zig");

const fetch = @import("domains/fetch.zig");
const network_domain = @import("domains/network.zig");

const js = lp.js;
const log = lp.log;
const Allocator = std.mem.Allocator;
const BrowserContext = CDP.BrowserContext;
const AttachedSession = BrowserContext.AttachedSession;
const IsolatedWorld = CDP.IsolatedWorld;

const Target = @This();

pub const max_targets = 16;

const CapturedResponse = struct {
    body: Body,
    // null once evicted (size limit). We keep the map entry so that we
    // can give an "evicted" error instead of "unknown"
    data: ?std.ArrayList(u8),

    // How getResponseBody needs to return the body.
    const Body = union(enum) {
        binary, // base64 (not text, or a charset we can't decode)
        utf8, // utf-8 (still validated and will be base64d if not valid)
        decode: *anyopaque, // decoded with encoding_rs
        html_undeclared, // no charset, try to sniff it from the body

        fn fromCharset(label: []const u8) Body {
            const info = html5ever.EncodingInfo.forLabel(label) orelse return .binary;
            if (info.isUtf8()) {
                return .utf8;
            }
            if (std.mem.eql(u8, info.name(), "replacement")) {
                return .binary;
            }
            return .{ .decode = info.handle.? };
        }
    };
};

// Key for `captured_responses` / `captured_requests`. Documents are
// keyed by `loader_id`, everything else by `request_id` — the two
// id-spaces are independent counters and overlap numerically (loader 1
// / request 1, loader 2 / request 2, ...), so the map key has to carry
// the namespace or entries collide. The wire-format prefix (`LID-` /
// `REQ-`) provides the same disambiguation on lookup; see
// `idFromRequestId` in domains/network.zig.
pub const CapturedKey = struct {
    kind: enum { request, loader },
    id: u32,
};

bc: *BrowserContext,
cdp: *CDP,
session: *Session,

// The page's root frame id. Stable across navigations: a root navigation's
// replacement Page reuses it. null until the page exists (see
// BrowserContext.onFrameCreated).
frame_id: ?u32 = null,

// Set once the target is reported to the client: by Target.createTarget, or
// by Target.setAutoAttach for a page created another way.
target_id: ?[14]u8 = null,

// The V8 inspector context group of the page's contexts. The target's
// sessions connect to it, so they only see this page's contexts.
group_id: js.Inspector.GroupId,

// The primary CDP session's id. After the target is created, the client
// "attaches" to it (either explicitly or automatically). We return a
// "sessionId" which identifies this link. `sessionId` is the how the CDP
// client informs us what it's trying to manipulate. Also in the
// BrowserContext's `attached_sessions`.
session_id: ?[]const u8 = null,

// The auto-attached sessions that reported waitingForDebugger: true and
// have not resumed. While any is left, the page's first navigation waits
// (see Page.startup). As in Chrome, an entry outlives its session's detach:
// only a resume through that session, its scope turning auto-attach off or
// ending, or the target's close removes it.
debugger_waits: std.ArrayList(DebuggerWait) = .empty,

// Lives as long as the target.
arena: std.heap.ArenaAllocator,

// Valid for 1 page navigation (what CDP calls a "renderer").
frame_arena: std.heap.ArenaAllocator,

// A cancelled text-less keyDown drops the char message that follows it
// (chromedp's keyDown/char/keyUp split), as Chrome does.
suppress_next_char: bool = false,

// Input.setInterceptDrags. Nothing starts a drag from mouse input yet, so
// no Input.dragIntercepted is ever due.
intercept_drags: bool = false,

security_origin: []const u8 = CDP.URL_BASE,
secure_context_type: []const u8 = "Secure", // TODO = enum

node_registry: NodeRegistry,
node_search_list: Node.Search.List,

isolated_worlds: std.ArrayList(*IsolatedWorld) = .empty,

// True when Runtime.evaluate has been run in the main world. Optimization
// so that, if it has _not_ and the page is on its initial about:blank, we
// can use the existing Frame/js.Context as-is.
main_world_touched: bool = false,

// Runtime.exceptionThrown's exceptionDetails.exceptionId.
next_exception_id: u32 = 1,

// Fetch pause ids are per target: each pause of a request, at any of the
// target's sessions, gets the next one.
next_intercept_id: u32 = 1,

// Request bodies retained for Network.getRequestPostData, which can be
// called after the transfer is gone. Capped at max_post_data_size.
captured_requests: std.AutoHashMapUnmanaged(CapturedKey, []const u8) = .empty,

// When network is enabled, we'll capture the transfer.id -> body
// This is awfully memory intensive, but our underlying http client and
// its users (script manager and frame) correctly do not hold the body
// memory longer than they have to. In fact, the main request is only
// ever streamed. So if CDP is the only thing that needs bodies in
// memory for an arbitrary amount of time, then that's where we're going
// to store them.
captured_responses_size: usize = 0,
captured_responses: std.AutoArrayHashMapUnmanaged(CapturedKey, CapturedResponse) = .empty,
network_limits: network_domain.BufferLimits = .{},

// Pre-armed response for the next JS dialog (alert/confirm/prompt).
// Set by LP.handleJavaScriptDialog; consumed (and cleared) when the
// next javascript_dialog_opening notification is dispatched. Strings
// are duplicated into self.arena so they outlive the CDP command's
// own message arena.
pending_dialog_response: ?Notification.DialogResponse = null,

// Allocates the target. Its page is bound later, by onFrameCreated.
pub fn init(bc: *BrowserContext, group_id: js.Inspector.GroupId) !*Target {
    const allocator = bc.cdp.allocator;
    const self = try allocator.create(Target);
    errdefer allocator.destroy(self);

    self.* = .{
        .bc = bc,
        .cdp = bc.cdp,
        .session = bc.session,
        .group_id = group_id,
        .arena = .init(allocator),
        .frame_arena = .init(allocator),
        .node_registry = .init(allocator),
        .node_search_list = undefined,
    };
    self.node_search_list = .init(allocator, &self.node_registry);
    return self;
}

// Frees everything the target holds, its page excepted (see `close`).
pub fn deinit(self: *Target) void {
    const allocator = self.cdp.allocator;

    // Notify any CDP client waiting on an in-flight WebMCP invocation
    // before the V8 context (and its promise callbacks) get torn down.
    @import("domains/webmcp.zig").cancelAllPending(self);

    self.deinitIsolatedWorlds();
    self.bc.notification.unregisterAll(self);
    self.clearCapturedResponses();

    self.debugger_waits.deinit(allocator);
    self.node_registry.deinit();
    self.node_search_list.deinit();
    self.frame_arena.deinit();
    self.arena.deinit();
    allocator.destroy(self);
}

fn deinitIsolatedWorlds(self: *Target) void {
    for (self.isolated_worlds.items) |world| {
        world.deinit();
    }
    self.isolated_worlds.clearRetainingCapacity();
}

// Closes the page. Called by BrowserContext.closeTarget, which then frees
// the target; shared by Target.closeTarget, Page.close and
// Target.disposeBrowserContext.
// Drivers settle page.close() on detachedFromTarget and drop the target
// on targetDestroyed, so both are sent. As in Chrome, the sessions detach
// first: nothing is sent on a session after its detach, so the target's own
// sessions don't get its targetDestroyed.
// The sessions are detached and the page closed even if sending an event
// fails: the target is freed either way, and nothing may be left pointing
// to it.
pub fn close(self: *Target) !void {
    if (self.mainFrame()) |frame| frame.cancelQueuedNavigation();
    const cdp = self.cdp;
    const bc = self.bc;
    defer {
        if (self.pageHandle()) |handle| {
            handle.close();
        }
        self.deinitIsolatedWorlds();
        self.target_id = null;
    }
    const target_id = self.target_id orelse return bc.detachTargetSessions(self);
    {
        defer bc.detachTargetSessions(self);
        for (bc.attached_sessions.values()) |session| {
            if (session.target != self) {
                continue;
            }
            try cdp.sendEvent("Inspector.detached", .{
                .reason = "Render process gone.",
            }, .{ .session_id = session.id });
            try cdp.sendEvent("Target.detachedFromTarget", .{
                .targetId = &target_id,
                .sessionId = session.id,
                .reason = "Render process gone.",
            }, .{ .session_id = session.parent_id });
        }
    }
    try cdp.sendDiscoveryEvent("Target.targetDestroyed", .{ .targetId = &target_id });
}

pub fn pageHandle(self: *const Target) ?Session.PageHandle {
    return .{ .session = self.session, .frame_id = self.frame_id orelse return null };
}

// True if `frame_id` is a frame of this target's page (popups included).
pub fn ownsFrame(self: *const Target, frame_id: u32) bool {
    return self.frame_id == frame_id or self.findFrame(frame_id) != null;
}

// The frame `frame_id` of this target's page (popups included). null for a
// frame of another target's page: its state (node registry, isolated worlds)
// is cleaned up with that page, not this one.
pub fn findFrame(self: *const Target, frame_id: u32) ?*Frame {
    const frame = self.session.findFrameByFrameId(frame_id) orelse return null;
    if (self.frame_id != frame.page.frame._frame_id) {
        return null;
    }
    return frame;
}

// A transfer belongs to the page of the document that made it, a worker's
// to its owner's. By root_frame_id, not a frame lookup: a root navigation
// unlinks the old page before aborting its transfers, and the failures of its
// child frames' requests must still reach the target. Transfers with no frame
// (e.g. a test's) go to the first target.
fn ownsTransfer(self: *const Target, transfer: *const HttpClient.Transfer) bool {
    const req = &transfer.req;
    if (req.root_frame_id != 0) {
        return self.frame_id == req.root_frame_id;
    }
    const frame_id = req.document_frame_id orelse req.frame_id;
    if (frame_id == 0) {
        // self is in bc.targets, so the list isn't empty.
        const targets = self.bc.targets.items;
        return targets.len > 0 and targets[0] == self;
    }
    return self.ownsFrame(frame_id);
}

// The root frame of this target's live Page.
pub fn mainFrame(self: *const Target) ?*Frame {
    return &(self.mainPage() orelse return null).frame;
}

// True while this target's page is mid-commit (a root navigation's
// replacement is being promoted).
pub fn inCommit(self: *const Target) bool {
    return (self.pageHandle() orelse return false).inCommit();
}

// The live Page of this target, or null if no page is loaded.
pub fn mainPage(self: *const Target) ?*Page {
    return (self.pageHandle() orelse return null).page();
}

pub fn getURL(self: *const Target) ?[:0]const u8 {
    const frame = self.mainFrame() orelse return null;
    const url = frame.url;
    return if (url.len == 0) null else url;
}

pub fn getTitle(self: *const Target) ?[]const u8 {
    const frame = self.mainFrame() orelse return null;
    return frame.getTitle() catch |err| {
        log.err(.cdp, "page title", .{ .err = err });
        return null;
    };
}

pub fn reset(self: *Target) void {
    self.node_registry.reset();
    self.node_search_list.reset();
    for (self.bc.attached_sessions.values()) |attached| {
        if (attached.target == self) {
            attached.set_child_nodes_sent.clearRetainingCapacity();
        }
    }
}

const GetOrPutIsolatedWorld = struct {
    world: *IsolatedWorld,
    found_existing: bool,
};

pub fn findIsolatedWorld(self: *const Target, world_name: []const u8) ?*IsolatedWorld {
    for (self.isolated_worlds.items) |world| {
        if (std.mem.eql(u8, world.name, world_name)) {
            return world;
        }
    }
    return null;
}

pub fn createIsolatedWorld(self: *Target, world_name: []const u8, grant_universal_access: bool) !GetOrPutIsolatedWorld {
    if (self.findIsolatedWorld(world_name)) |world| {
        if (world.grant_universal_access != grant_universal_access) {
            log.debug(.cdp, "isolated world mismatch", .{ .name = world_name, .gua = grant_universal_access });
        }
        return .{ .world = world, .found_existing = true };
    }

    const browser = &self.cdp.browser;
    const arena = try browser.arena_pool.acquire(.small, "IsolatedWorld");
    errdefer arena.release();

    const world = try arena.create(IsolatedWorld);
    world.* = .{
        .arena = arena,
        .browser = browser,
        .identity = .{ .allocator = browser.allocator },
        .name = try arena.dupe(u8, world_name),
        .grant_universal_access = grant_universal_access,
    };

    try self.isolated_worlds.append(self.arena.allocator(), world);

    return .{ .world = world, .found_existing = false };
}

// only called when we fail to fully create a world (e.g. errdefer in
// Page.createIsolatedWorld).
pub fn removeIsolatedWorld(self: *Target, world: *IsolatedWorld) void {
    for (self.isolated_worlds.items, 0..) |w, i| {
        if (w == world) {
            _ = self.isolated_worlds.swapRemove(i);
            world.deinit();
            return;
        }
    }
}

pub fn nodeWriter(self: *Target, root: *const NodeRegistry.Node, opts: Node.Writer.Opts) !Node.Writer {
    return .{
        .root = root,
        .depth = opts.depth,
        .exclude_root = opts.exclude_root,
        .pierce = opts.pierce,
        .registry = &self.node_registry,
        // shadow roots are tracked per Page, any of its frames will do
        .frame = self.mainFrame() orelse return error.FrameNotLoaded,
    };
}

pub fn axnodeWriter(self: *Target, temp_arena: *lp.Arena, root: *const NodeRegistry.Node, opts: AXNode.Writer.Opts) !AXNode.Writer {
    // Bind the writer to the frame that owns the root node. Name resolution
    // (`Label.findLabelByFor` against `ownerDocument`) and visibility
    // checks (`frame._style_manager`) are per-frame; getting this wrong on
    // cross-frame queries produces names/visibility from the wrong document.
    const main_frame = self.mainFrame() orelse return error.FrameNotLoaded;
    const frame = root.dom.ownerFrame(main_frame) orelse return error.InvalidNodeId;
    return .init(frame, root, &self.node_registry, temp_arena, opts);
}

// Network is per session, as in Chrome: its events go to each session that
// enabled it. The target listens while any of its sessions has it on, and
// keeps one body capture for them all.
pub fn networkEnable(self: *Target, attached: *AttachedSession, limits: network_domain.BufferLimits) !void {
    const previous = self.network_limits;
    self.network_limits = limits;
    if (limits.resource < previous.resource) {
        // evict responses which are over the new small limit
        for (self.captured_responses.values()) |*resp| {
            const data = resp.data orelse continue;
            if (data.items.len > limits.resource) {
                self.evictCapturedResponse(resp);
            }
        }
    }
    if (limits.total < previous.total) {
        self.ensureCapturedSpace(0);
    }

    const notification = self.bc.notification;
    try notification.register(.http_request_fail, self, onHttpRequestFail);
    try notification.register(.http_request_start, self, onHttpRequestStart);
    try notification.register(.http_request_done, self, onHttpRequestDone);
    try notification.register(.http_response_data, self, onHttpResponseData);
    try notification.register(.http_response_header_done, self, onHttpResponseHeadersDone);
    try notification.register(.http_request_served_from_cache, self, onHttpRequestServedFromCache);
    attached.domains.insert(.network);
}

pub fn networkDisable(self: *Target, attached: *AttachedSession) void {
    attached.domains.remove(.network);
    // As in Chrome, Network.disable drops the session's extra headers.
    network_domain.freeExtraHeaders(self.cdp.allocator, &attached.extra_headers);
    if (self.enabled(.network)) {
        return;
    }
    const notification = self.bc.notification;
    notification.unregister(.http_request_fail, self);
    notification.unregister(.http_request_start, self);
    notification.unregister(.http_request_done, self);
    notification.unregister(.http_response_data, self);
    notification.unregister(.http_response_header_done, self);
    notification.unregister(.http_request_served_from_cache, self);
    self.clearCapturedResponses();
}

// The sessions on this target that enabled `domain`, in attach order.
pub fn sessionsWith(self: *const Target, domain: AttachedSession.Domain) SessionIterator {
    return .{ .target = self, .domain = domain };
}

pub const SessionIterator = struct {
    target: *const Target,
    domain: AttachedSession.Domain,
    index: usize = 0,

    pub fn next(self: *SessionIterator) ?*AttachedSession {
        const attached_sessions = self.target.bc.attached_sessions.values();
        while (self.index < attached_sessions.len) {
            const attached = attached_sessions[self.index];
            self.index += 1;
            if (attached.target == self.target and attached.domains.contains(self.domain)) {
                return attached;
            }
        }
        return null;
    }
};

pub fn enabled(self: *const Target, domain: AttachedSession.Domain) bool {
    var it = self.sessionsWith(domain);
    return it.next() != null;
}

// Sends the event to each session on this target that enabled `domain`.
pub fn emit(self: *Target, domain: AttachedSession.Domain, method: []const u8, params: anytype) !void {
    var it = self.sessionsWith(domain);
    while (it.next()) |attached| {
        try self.cdp.sendEvent(method, params, .{ .session_id = attached.id });
    }
}

pub fn clearCapturedResponses(self: *Target) void {
    const allocator = self.cdp.allocator;
    for (self.captured_responses.values()) |*resp| {
        if (resp.data) |*data| {
            data.deinit(allocator);
        }
    }
    self.captured_responses.deinit(allocator);
    self.captured_responses = .empty;
    self.captured_responses_size = 0;
}

fn evictCapturedResponse(self: *Target, resp: *CapturedResponse) void {
    if (resp.data) |*data| {
        self.captured_responses_size -= data.items.len;
        data.deinit(self.cdp.allocator);
        resp.data = null;
    }
}

// Evict captured responses, ordered by age, until we can fit `size` more bytes
fn ensureCapturedSpace(self: *Target, size: usize) void {
    for (self.captured_responses.values()) |*resp| {
        if (self.captured_responses_size + size <= self.network_limits.total) {
            return;
        }
        const data = resp.data orelse continue;
        if (data.items.len == 0) {
            continue;
        }
        self.evictCapturedResponse(resp);
    }
}

// Each session's Fetch.enable stays active beside the others'. Enabling it
// again replaces the session's patterns in place: like Chrome, the session
// keeps its place among the target's sessions and the requests paused at it.
pub fn fetchEnable(self: *Target, attached: *BrowserContext.AttachedSession, patterns: ?[]const fetch.RequestPattern, handle_auth: bool) !void {
    errdefer self.fetchDisable(attached);
    if (attached.fetch == null) {
        attached.fetch = fetch.FetchState.init(self.cdp.allocator);
    }
    const state = &attached.fetch.?;
    try state.setPatterns(patterns);
    state.handle_auth = handle_auth;
    const notification = self.bc.notification;
    try notification.register(.http_request_intercept, self, onHttpRequestIntercept);
    try notification.register(.http_response_intercept, self, onHttpResponseIntercept);
    try notification.register(.http_request_auth_required, self, onHttpRequestAuthRequired);
}

// The requests paused at the session move on (see fetch.release). A sync wait
// runs this, so the target stops listening only at CDP.reap.
pub fn fetchDisable(self: *Target, attached: *BrowserContext.AttachedSession) void {
    fetch.release(self, attached);
    self.cdp.reap_due = true;
}

// From CDP.reap: the target stops listening once none of its sessions has
// Fetch on. Until then its listeners pause nothing.
pub fn syncFetchListeners(self: *Target) void {
    for (self.bc.attached_sessions.values()) |other| {
        if (other.target == self and other.fetch != null) {
            return;
        }
    }
    const notification = self.bc.notification;
    notification.unregister(.http_request_intercept, self);
    notification.unregister(.http_response_intercept, self);
    notification.unregister(.http_request_auth_required, self);
}

// The target listens for the idle and settled notifications while any of its
// sessions has lifecycle events on.
pub fn lifecycleEventsEnable(self: *Target, attached: *AttachedSession) !void {
    const notification = self.bc.notification;
    try notification.register(.frame_network_idle, self, onFrameNetworkIdle);
    try notification.register(.frame_network_almost_idle, self, onFrameNetworkAlmostIdle);
    try notification.register(.frame_settled, self, onFrameSettled);
    attached.domains.insert(.lifecycle);
}

pub fn lifecycleEventsDisable(self: *Target, attached: *AttachedSession) void {
    attached.domains.remove(.lifecycle);
    if (self.enabled(.lifecycle)) {
        return;
    }
    const notification = self.bc.notification;
    notification.unregister(.frame_network_idle, self);
    notification.unregister(.frame_network_almost_idle, self);
    notification.unregister(.frame_settled, self);
}

// Console messages go to each session that enabled Console. The target
// listens for them while any of its sessions has it on.
pub fn consoleEnable(self: *Target, attached: *AttachedSession) !void {
    try self.bc.notification.register(.console_message, self, onConsoleMessage);
    attached.domains.insert(.console);
}

pub fn consoleDisable(self: *Target, attached: *AttachedSession) void {
    attached.domains.remove(.console);
    if (self.enabled(.console)) {
        return;
    }
    self.bc.notification.unregister(.console_message, self);
}

// The Log domain is enabled per session, so the session is the receiver:
// the target itself already listens to these events for Network.
pub fn logEnable(self: *Target, attached: *AttachedSession) !void {
    const notification = self.bc.notification;
    try notification.register(.http_response_header_done, attached, onLogResponseHeaderDone);
    errdefer notification.unregister(.http_response_header_done, attached);
    try notification.register(.http_request_fail, attached, onLogRequestFail);
    attached.domains.insert(.log);
}

pub fn logDisable(self: *Target, attached: *AttachedSession) void {
    const notification = self.bc.notification;
    notification.unregister(.http_response_header_done, attached);
    notification.unregister(.http_request_fail, attached);
    attached.domains.remove(.log);
}

// A detached session listens until CDP.reap, and sends nothing.
fn onLogResponseHeaderDone(ctx: *anyopaque, msg: *const Notification.ResponseHeaderDone) !void {
    const attached: *AttachedSession = @ptrCast(@alignCast(ctx));
    const self = attached.target;
    if (attached.state == .detached or !self.ownsTransfer(msg.transfer)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    return @import("domains/log.zig").httpResponseHeaderDone(arena, self, attached.id, msg);
}

fn onLogRequestFail(ctx: *anyopaque, msg: *const Notification.RequestFail) !void {
    const attached: *AttachedSession = @ptrCast(@alignCast(ctx));
    const self = attached.target;
    if (attached.state == .detached or !self.ownsTransfer(msg.transfer)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    return @import("domains/log.zig").httpRequestFail(arena, self, attached.id, msg);
}

// V8 keeps each session's Runtime.enable. The console calls and uncaught
// exceptions Lightpanda reports itself go to each session that enabled
// Runtime. The target listens for them while any of its sessions has it on.
pub fn runtimeEnable(self: *Target, attached: *AttachedSession) !void {
    const notification = self.bc.notification;
    try notification.register(.runtime_console_message, self, onRuntimeConsoleMessage);
    try notification.register(.exception_thrown, self, onExceptionThrown);
    attached.domains.insert(.runtime);
}

pub fn runtimeDisable(self: *Target, attached: *AttachedSession) void {
    attached.domains.remove(.runtime);
    if (self.enabled(.runtime)) {
        return;
    }
    const notification = self.bc.notification;
    notification.unregister(.runtime_console_message, self);
    notification.unregister(.exception_thrown, self);
}

// WebMCP events go to each session that enabled WebMCP. The target listens
// for tool changes while any of its sessions has it on.
pub fn webmcpEnable(self: *Target, attached: *AttachedSession) !void {
    const notification = self.bc.notification;
    try notification.register(.model_context_tool_added, self, onModelContextToolAdded);
    try notification.register(.model_context_tool_removed, self, onModelContextToolRemoved);
    attached.domains.insert(.webmcp);
}

pub fn webmcpDisable(self: *Target, attached: *AttachedSession) void {
    attached.domains.remove(.webmcp);
    if (self.enabled(.webmcp)) {
        return;
    }
    const notification = self.bc.notification;
    notification.unregister(.model_context_tool_added, self);
    notification.unregister(.model_context_tool_removed, self);
}

pub const DebuggerWait = struct {
    session_id: []const u8,
    // The scope that auto-attached the session: a browser session's id, or
    // null for the root.
    scope_id: ?[]const u8,

    pub const Match = union(enum) {
        session: []const u8,
        scope: ?[]const u8,
    };

    fn matches(self: DebuggerWait, match: Match) bool {
        return switch (match) {
            .session => |id| std.mem.eql(u8, self.session_id, id),
            .scope => |id| CDP.optionalEql(self.scope_id, id),
        };
    }
};

// `attached` reported waitingForDebugger: true. The page's first navigation
// waits until it resumes.
pub fn addDebuggerWait(self: *Target, attached: *const AttachedSession) !void {
    try self.debugger_waits.append(self.cdp.allocator, .{ .session_id = attached.id, .scope_id = attached.parent_id });
    if (self.mainPage()) |page| page.startup = .waiting_for_debugger;
}

// The page runs once no wait is left.
pub fn releaseDebuggerWaits(self: *Target, match: DebuggerWait.Match) void {
    var i: usize = 0;
    while (i < self.debugger_waits.items.len) {
        if (self.debugger_waits.items[i].matches(match)) {
            _ = self.debugger_waits.orderedRemove(i);
        } else {
            i += 1;
        }
    }
    if (self.debugger_waits.items.len == 0) {
        if (self.mainPage()) |page| page.startup = .running;
    }
}

/// The first session attached to the target.
pub fn attachPrimarySession(self: *Target, session_id: []const u8) !*AttachedSession {
    lp.assert(self.session_id == null, "CDP.Target.attachPrimarySession already attached", .{});
    const attached = try self.bc.attachSession(self, session_id, null);
    self.session_id = attached.id;
    return attached;
}

pub fn inspectorSession(self: *const Target, session_id: ?[]const u8) !*js.Inspector.Session {
    const id = session_id orelse self.session_id orelse return error.SessionNotAttached;
    const attached = self.bc.attached_sessions.get(id) orelse return error.SessionNotAttached;
    if (attached.target != self) {
        return error.SessionNotAttached;
    }
    return &attached.inspector_session;
}

/// Forwards `cmd`'s raw JSON to the inspector session of the session it was sent through.
pub fn callInspector(self: *Target, cmd: *const CDP.Command) !void {
    const inspector_session = try self.inspectorSession(cmd.routing_session_id);
    inspector_session.send(cmd.input.json);
    self.session.browser.env.runMicrotasks();
}

fn onFrameSettled(ctx: *anyopaque, msg: *const Notification.FrameSettled) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsFrame(msg.frame_id)) return;
    return @import("domains/page.zig").frameSettled(self, msg);
}

fn onFrameNetworkIdle(ctx: *anyopaque, msg: *const Notification.FrameNetworkIdle) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsFrame(msg.frame_id)) return;
    return @import("domains/page.zig").frameNetworkIdle(self, msg);
}

fn onFrameNetworkAlmostIdle(ctx: *anyopaque, msg: *const Notification.FrameNetworkAlmostIdle) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsFrame(msg.frame_id)) return;
    return @import("domains/page.zig").frameNetworkAlmostIdle(self, msg);
}

fn onHttpRequestStart(ctx: *anyopaque, msg: *const Notification.RequestStart) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    const transfer = msg.transfer;
    if (!self.ownsTransfer(transfer)) return;
    {
        // capture the request
        const key = keyFromTransfer(transfer);
        const body = transfer.req.body orelse "";
        if (body.len == 0 or body.len > network_domain.max_post_data_size) {
            _ = self.captured_requests.remove(key);
        } else {
            const frame_arena = self.frame_arena.allocator();
            const owned_body = try frame_arena.dupe(u8, body);
            try self.captured_requests.put(frame_arena, key, owned_body);
        }
    }
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    try network_domain.httpRequestStart(arena, self, msg);
}

fn onHttpRequestIntercept(ctx: *anyopaque, msg: *const Notification.RequestIntercept) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    try fetch.requestIntercept(arena, self, msg);
}

fn onHttpResponseIntercept(ctx: *anyopaque, msg: *const Notification.ResponseIntercept) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    try fetch.responseIntercept(arena, self, msg);
}

fn onHttpRequestFail(ctx: *anyopaque, msg: *const Notification.RequestFail) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;
    return network_domain.httpRequestFail(self, msg);
}

fn keyFromTransfer(transfer: *const HttpClient.Transfer) CapturedKey {
    return if (transfer.req.resource_type == .document)
        .{ .kind = .loader, .id = transfer.req.loader_id }
    else
        .{ .kind = .request, .id = transfer.id };
}

fn onHttpResponseHeadersDone(ctx: *anyopaque, msg: *const Notification.ResponseHeaderDone) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();

    // Prepare the captured response value.
    const key = keyFromTransfer(msg.transfer);
    const gop = try self.captured_responses.getOrPut(self.cdp.allocator, key);
    if (!gop.found_existing) {
        gop.value_ptr.* = .{
            .data = blk: {
                const body_len = msg.transfer.bodyLen();
                if (body_len > self.network_limits.resource) {
                    break :blk null;
                }
                break :blk try std.ArrayList(u8).initCapacity(self.cdp.allocator, body_len);
            },
            .body = blk: {
                const ct = msg.transfer.contentType() orelse break :blk .binary;
                const mime = Mime.parse(ct) catch break :blk .binary;
                if (!mime.isText()) {
                    break :blk .binary;
                }
                if (mime.explicitCharset()) |charset| {
                    break :blk .fromCharset(charset);
                }
                if (key.kind == .loader and mime.content_type == .text_html) {
                    break :blk .html_undeclared;
                }
                break :blk .utf8;
            },
        };
    }

    return network_domain.httpResponseHeaderDone(arena, self, msg);
}

fn onHttpRequestDone(ctx: *anyopaque, msg: *const Notification.RequestDone) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;
    return network_domain.httpRequestDone(self, msg);
}

pub fn onHttpResponseData(ctx: *anyopaque, msg: *const Notification.ResponseData) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;

    const key = keyFromTransfer(msg.transfer);
    const resp = self.captured_responses.getPtr(key) orelse lp.assert(false, "onHttpResponseData missing captured response", .{});

    const data = &(resp.data orelse return);
    const chunk = msg.data;
    const limits = &self.network_limits;
    if (data.items.len + chunk.len > limits.resource or chunk.len > limits.total) {
        return self.evictCapturedResponse(resp);
    }
    // Can evict `resp` itself when it's the oldest, hence the re-check.
    self.ensureCapturedSpace(chunk.len);
    if (resp.data == null) {
        return;
    }
    try data.appendSlice(self.cdp.allocator, chunk);
    self.captured_responses_size += chunk.len;
}

fn onHttpRequestAuthRequired(ctx: *anyopaque, data: *const Notification.RequestAuthRequired) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(data.transfer)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    try fetch.requestAuthRequired(arena, self, data);
}

fn onHttpRequestServedFromCache(ctx: *anyopaque, msg: *const Notification.RequestServedFromCache) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsTransfer(msg.transfer)) return;
    return network_domain.httpServedFromCache(self, msg);
}

fn onConsoleMessage(ctx: *anyopaque, msg: *const Notification.ConsoleMessage) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsFrame(msg.frame_id)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    return @import("domains/console.zig").consoleMessage(arena, self, msg);
}

fn onRuntimeConsoleMessage(ctx: *anyopaque, msg: *const Notification.ConsoleMessage) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsFrame(msg.frame_id)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    return @import("domains/runtime.zig").consoleMessage(arena, self, msg);
}

fn onExceptionThrown(ctx: *anyopaque, msg: *const Notification.ExceptionThrown) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (!self.ownsFrame(msg.frame_id)) return;
    const arena = self.bc.acquireNotificationArena();
    defer self.bc.releaseNotificationArena();
    return @import("domains/runtime.zig").exceptionThrown(arena, self, msg);
}

fn onModelContextToolAdded(ctx: *anyopaque, event: *const Notification.ModelContextToolEvent) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (self.frame_id != event.exec.page.frame._frame_id) return;
    return @import("domains/webmcp.zig").onToolAdded(self, event);
}

fn onModelContextToolRemoved(ctx: *anyopaque, event: *const Notification.ModelContextToolEvent) !void {
    const self: *Target = @ptrCast(@alignCast(ctx));
    if (self.frame_id != event.exec.page.frame._frame_id) return;
    return @import("domains/webmcp.zig").onToolRemoved(self, event);
}
