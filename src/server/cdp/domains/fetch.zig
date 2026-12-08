// Copyright (C) 2023-2025    Lightpanda (Selecy SAS)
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

const http = @import("../../../network/http.zig");
const Notification = @import("../../../Notification.zig");
const HttpClient = @import("../../../network/HttpClient.zig");

const id = @import("../id.zig");
const CDP = @import("../CDP.zig");
const SafeString = @import("../SafeString.zig");

const network = @import("network.zig");

const log = lp.log;
const Allocator = std.mem.Allocator;

pub fn processMessage(cmd: *CDP.Command) !void {
    const action = std.meta.stringToEnum(enum {
        disable,
        enable,
        continueRequest,
        continueResponse,
        failRequest,
        fulfillRequest,
        continueWithAuth,
        getResponseBody,
    }, cmd.input.action) orelse return error.UnknownMethod;

    switch (action) {
        .disable => return disable(cmd),
        .enable => return enable(cmd),
        .continueRequest => return continueRequest(cmd),
        .continueResponse => return continueResponse(cmd),
        .getResponseBody => return getResponseBody(cmd),
        .continueWithAuth => return continueWithAuth(cmd),
        .failRequest => return failRequest(cmd),
        .fulfillRequest => return fulfillRequest(cmd),
    }
}

pub const RequestPattern = struct {
    // Wildcards ('*' -> zero or more, '?' -> exactly one) are allowed.
    // Escape character is backslash. Omitting is equivalent to "*".
    urlPattern: []const u8 = "*",
    resourceType: ?ResourceType = null,
    requestStage: RequestStage = .Request,
};
const ResourceType = enum {
    Document,
    Stylesheet,
    Image,
    Media,
    Font,
    Script,
    TextTrack,
    XHR,
    Fetch,
    Prefetch,
    EventSource,
    WebSocket,
    Manifest,
    SignedExchange,
    Ping,
    CSPViolationReport,
    Preflight,
    FedCM,
    Other,
};
const RequestStage = enum {
    Request,
    Response,
};

const EnableParam = struct {
    // null (omitted) means every request; an explicit empty list means none.
    patterns: ?[]RequestPattern = null,
    handleAuthRequests: bool = false,
};

const AttachedSession = CDP.BrowserContext.AttachedSession;

// Fetch state is per session: the one the command was sent through, else the
// target's oldest session.
fn commandSession(cmd: *CDP.Command) !*AttachedSession {
    return cmd.attachedSession() orelse error.UnknownSessionId;
}

fn disable(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);
    attached.target.fetchDisable(attached);
    return cmd.sendResult(null, .{});
}

fn enable(cmd: *CDP.Command) !void {
    const params = (try cmd.params(EnableParam)) orelse EnableParam{};
    if (params.patterns) |patterns| {
        if (patterns.len == 0 and params.handleAuthRequests) {
            return cmd.sendError(-32602, "Can't specify empty patterns with handleAuth set", .{});
        }
    }
    const attached = try commandSession(cmd);
    try attached.target.fetchEnable(attached, params.patterns, params.handleAuthRequests);
    return cmd.sendResult(null, .{});
}

// Where a paused request is: before it's sent, after its response, or on an
// auth challenge.
const Stage = enum { request, response, auth };

fn stageOf(transfer: *const HttpClient.Transfer) Stage {
    return switch (transfer.state.parked) {
        .intercept_request => .request,
        .intercept_response => .response,
        .intercept_auth => .auth,
        // pausedTransfer returns interception pauses only.
        .cors, .robots => unreachable,
    };
}

// Like Chrome, the target's sessions with Fetch on take turns at a request in
// attach order. Before the request is sent, the session attached last sees it
// first. Its response and an auth challenge go to the session attached first
// first. Returns the next session after `holder` (or the first one, with no
// holder) that pauses `transfer` at `stage`.
fn nextSession(target: *CDP.Target, stage: Stage, transfer: *const HttpClient.Transfer, holder: ?*AttachedSession) ?*AttachedSession {
    const sessions = target.bc.attached_sessions.values();
    const at: ?usize = if (holder) |h| std.mem.findScalar(*AttachedSession, sessions, h).? else null;
    switch (stage) {
        .request => {
            var i = at orelse sessions.len;
            while (i > 0) {
                i -= 1;
                if (pausesAt(sessions[i], target, stage, transfer)) return sessions[i];
            }
        },
        .response, .auth => {
            var i = if (at) |a| a + 1 else 0;
            while (i < sessions.len) : (i += 1) {
                if (pausesAt(sessions[i], target, stage, transfer)) return sessions[i];
            }
        },
    }
    return null;
}

fn pausesAt(attached: *const AttachedSession, target: *const CDP.Target, stage: Stage, transfer: *const HttpClient.Transfer) bool {
    if (attached.target != target or attached.state == .detached) {
        return false;
    }
    const state = if (attached.fetch) |*state| state else return false;
    const req = &transfer.req;
    return switch (stage) {
        .request => state.matches(.Request, req.url, req.resource_type),
        // continueRequest's interceptResponse overrides the patterns for this hop.
        .response => transfer._intercept_response orelse state.matches(.Response, req.url, req.resource_type),
        // Auth challenges are only surfaced for requests the patterns select.
        .auth => state.handle_auth and state.matches(.Request, req.url, req.resource_type),
    };
}

// Pauses `transfer` at `attached` under a new intercept id and tells it.
fn pauseAt(arena: Allocator, target: *CDP.Target, attached: *AttachedSession, stage: Stage, transfer: *HttpClient.Transfer) !void {
    const state = &attached.fetch.?;
    const intercept_id = target.next_intercept_id;
    target.next_intercept_id +%= 1;
    try state.paused.put(state.allocator, intercept_id, transfer.id);
    errdefer _ = state.paused.swapRemove(intercept_id);

    const request_id = &id.toInterceptId(intercept_id);
    const frame_id = &id.toFrameId(transfer.req.frame_id);
    const request = network.RequestWriter.init(arena, transfer, target.network_limits.post_data);
    const resource_type = fetchResourceType(transfer.req.resource_type);
    const network_id = &id.toRequestId(transfer); // matches the Network REQ-ID
    switch (stage) {
        .request => try attached.sendEvent("Fetch.requestPaused", .{
            .requestId = request_id,
            .frameId = frame_id,
            .request = request,
            .resourceType = resource_type,
            .networkId = network_id,
        }),
        // The stage is told by the fields present: a network failure carries
        // responseErrorReason, a response (final or redirect) its status and headers.
        .response => switch (transfer._response_pause) {
            .failed => |failure| try attached.sendEvent("Fetch.requestPaused", .{
                .requestId = request_id,
                .frameId = frame_id,
                .request = request,
                .resourceType = resource_type,
                .responseErrorReason = cdpErrorReason(failure.err),
                .networkId = network_id,
            }),
            .final, .cached, .redirect => {
                const head = transfer.res.header orelse return error.MissingResponseHead;
                try attached.sendEvent("Fetch.requestPaused", .{
                    .requestId = request_id,
                    .frameId = frame_id,
                    .request = request,
                    .resourceType = resource_type,
                    .responseStatusCode = head.status,
                    .responseStatusText = SafeString.wrap(transfer.statusText() orelse ""),
                    .responseHeaders = HeaderEntriesWriter{ .headers = transfer.responseHeaders() },
                    .networkId = network_id,
                });
            },
        },
        .auth => {
            const challenge = transfer._auth_challenge orelse return error.NullAuthChallenge;
            try attached.sendEvent("Fetch.authRequired", .{
                .requestId = request_id,
                .frameId = frame_id,
                .request = request,
                .resourceType = resource_type,
                .authChallenge = .{
                    .origin = "", // TODO get origin, could be the proxy address for example.
                    .source = if (challenge.source) |src| (if (src == .server) "Server" else "Proxy") else "",
                    .scheme = if (challenge.scheme) |scheme| (if (scheme == .digest) "digest" else "basic") else "",
                    .realm = challenge.realm orelse "",
                },
                .networkId = network_id,
            });
        },
    }

    log.debug(.cdp, "request intercept", .{
        .state = "paused",
        .stage = stage,
        .id = transfer.id,
        .url = transfer.req.url,
        .session_id = attached.id.slice(),
    });
}

// `holder` let go of `transfer`: it continued it, disabled Fetch or detached.
// The request pauses at the next session, else it goes on. Like Chrome, an
// auth challenge never moves to another session: it gets the Default answer,
// which delivers the 401/407.
fn handOn(arena: Allocator, target: *CDP.Target, holder: *AttachedSession, stage: Stage, transfer: *HttpClient.Transfer) !void {
    if (stage != .auth) {
        if (nextSession(target, stage, transfer, holder)) |next| {
            return pauseAt(arena, target, next, stage, transfer);
        }
    }
    const client = &target.cdp.browser.http_client;
    return switch (stage) {
        .request => client.continueIntercepted(transfer),
        .response => client.continueInterceptedResponse(transfer),
        .auth => client.cancelAuthChallenge(transfer),
    };
}

// `attached` disabled Fetch or is detaching: Fetch goes off for it, and each
// request paused at it moves on as if it had continued it. It still has its
// place in attach order here, so the walk resumes after it.
pub fn release(target: *CDP.Target, attached: *AttachedSession) void {
    var state = attached.fetch orelse return;
    attached.fetch = null;
    defer state.deinit();

    const arena = target.bc.acquireNotificationArena();
    defer target.bc.releaseNotificationArena();
    const client = &target.cdp.browser.http_client;
    for (state.paused.values()) |transfer_id| {
        const transfer = pausedTransfer(client, transfer_id) orelse continue;
        handOn(arena, target, attached, stageOf(transfer), transfer) catch |err| {
            log.err(.cdp, "release intercept", .{ .id = transfer_id, .err = err });
        };
    }
}

// The session is freed with its page (Target.close, disposeBrowserContext):
// the requests paused at it are cancelled with the page.
pub fn cancel(state: *FetchState, client: *HttpClient) void {
    for (state.paused.values()) |transfer_id| {
        const transfer = pausedTransfer(client, transfer_id) orelse continue;
        transfer.abortParked(error.ClientDisconnect);
    }
    state.deinit();
}

pub fn requestIntercept(arena: Allocator, target: *CDP.Target, intercept: *const Notification.RequestIntercept) !void {
    const transfer = intercept.transfer;
    // With no session to pause it, wait_for_interception stays false: the
    // request proceeds untouched.
    const attached = nextSession(target, .request, transfer, null) orelse return;
    // TODO: What to do when receiving replies for a previous frame's requests?
    try pauseAt(arena, target, attached, .request, transfer);
    // Await continueRequest, failRequest or fulfillRequest
    intercept.wait_for_interception.* = true;
}

pub fn responseIntercept(arena: Allocator, target: *CDP.Target, intercept: *const Notification.ResponseIntercept) !void {
    const transfer = intercept.transfer;
    // With no session to pause it, the response is delivered untouched.
    const attached = nextSession(target, .response, transfer, null) orelse return;
    try pauseAt(arena, target, attached, .response, transfer);
    // Await continueResponse, continueRequest, fulfillRequest or failRequest
    intercept.wait_for_interception.* = true;
}

// A Fetch.HeaderEntry array. Names and values are the server's octets, which
// need not be UTF-8: SafeString keeps them strings.
const HeaderEntriesWriter = struct {
    headers: []const http.Header,

    pub fn jsonStringify(self: *const HeaderEntriesWriter, jws: anytype) !void {
        try jws.beginArray();
        for (self.headers) |hdr| {
            try jws.beginObject();
            try jws.objectField("name");
            try jws.write(SafeString.wrap(hdr.name));
            try jws.objectField("value");
            try jws.write(SafeString.wrap(hdr.value));
            try jws.endObject();
        }
        try jws.endArray();
    }
};

// The transfer id of the request paused at `attached` under `intercept_id`.
// Another session's intercept id is as unknown as a made-up one.
fn pausedGet(attached: *const AttachedSession, intercept_id: u32) ?u32 {
    const state = if (attached.fetch) |*state| state else return null;
    return state.paused.get(intercept_id);
}

// The same, and the request is no longer paused at `attached`.
fn pausedTake(attached: *AttachedSession, intercept_id: u32) ?u32 {
    const state = if (attached.fetch) |*state| state else return null;
    const entry = state.paused.fetchSwapRemove(intercept_id) orelse return null;
    return entry.value;
}

// The transfer a response-stage intercept id holds at `attached`, left
// paused. Null when the id is unknown, the transfer is gone, or the pause is
// not at the response stage.
fn pausedResponse(attached: *AttachedSession, intercept_id: u32) ?*HttpClient.Transfer {
    const transfer_id = pausedGet(attached, intercept_id) orelse return null;
    const transfer = attached.target.cdp.browser.http_client.findTransfer(transfer_id) orelse return null;
    if (transfer.state != .parked or transfer.state.parked != .intercept_response) {
        return null;
    }
    return transfer;
}

// The transfer behind an interception pause, or null once it's no longer paused.
fn pausedTransfer(client: *HttpClient, transfer_id: u32) ?*HttpClient.Transfer {
    const transfer = client.findTransfer(transfer_id) orelse return null;
    if (transfer.state != .parked) {
        // the transfer can be aborted and still findable.
        return null;
    }
    return switch (transfer.state.parked) {
        .intercept_request, .intercept_auth, .intercept_response => transfer,
        .cors, .robots => {
            if (comptime lp.IS_DEBUG) {
                // should not be reachable: every resume removes the id first,
                // and these gates come after interception
                unreachable;
            }
            // safer fallback in release
            return null;
        },
    };
}

fn continueResponse(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);
    const params = (try cmd.params(struct {
        requestId: []const u8, // "INT-{d}"
        responseCode: ?u16 = null,
        responsePhrase: ?[]const u8 = null,
        responseHeaders: ?[]const http.Header = null,
        binaryResponseHeaders: ?[]const u8 = null,
    })) orelse return error.InvalidParams;

    if (params.responseCode != null or params.responsePhrase != null or params.responseHeaders != null or params.binaryResponseHeaders != null) {
        log.debug(.not_implemented, "Fetch.continueResponse", .{ .params = "response overrides" });
        return error.NotImplemented;
    }

    const intercept_id = try idFromRequestId(params.requestId);
    const transfer = pausedResponse(attached, intercept_id) orelse {
        return cmd.sendError(-32000, "Invalid InterceptionId.", .{});
    };
    _ = pausedTake(attached, intercept_id);

    log.debug(.cdp, "response intercept", .{
        .state = "continue",
        .id = transfer.id,
        .url = transfer.req.url,
    });

    try handOn(cmd.arena, attached.target, attached, .response, transfer);
    return cmd.sendResult(null, .{});
}

fn getResponseBody(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);
    const params = (try cmd.params(struct {
        requestId: []const u8, // "INT-{d}"
    })) orelse return error.InvalidParams;

    const no_body = "Can only get response body on requests captured after headers received.";
    const transfer = pausedResponse(attached, try idFromRequestId(params.requestId)) orelse {
        return cmd.sendError(-32000, no_body, .{});
    };
    const body = switch (transfer._response_pause) {
        .final, .cached => transfer.res.buffer.items(),
        .redirect, .failed => return cmd.sendError(-32000, no_body, .{}),
    };
    // Like Chrome, always base64, whatever the body is.
    return cmd.sendResult(.{
        .body = network.Base64Body{ .data = body },
        .base64Encoded = true,
    }, .{ .size_hint = std.base64.standard.Encoder.calcSize(body.len) });
}

fn continueRequest(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);
    const target = attached.target;
    const params = (try cmd.params(struct {
        requestId: []const u8, // INT-{d}"
        url: ?[]const u8 = null,
        method: ?[]const u8 = null,
        postData: ?[]const u8 = null,
        headers: ?[]const http.Header = null,
        interceptResponse: ?bool = null,
    })) orelse return error.InvalidParams;

    const intercept_id = try idFromRequestId(params.requestId);
    if (pausedResponse(attached, intercept_id)) |transfer| {
        // The request has already been sent: like Chrome, its overrides are
        // ignored, except that a url on a redirect replaces its Location.
        if (params.url) |url| switch (transfer._response_pause) {
            .redirect => transfer._response_pause = .{ .redirect = try transfer.arena.dupe(u8, url) },
            else => {},
        };
        _ = pausedTake(attached, intercept_id);
        try handOn(cmd.arena, target, attached, .response, transfer);
        return cmd.sendResult(null, .{});
    }

    const client = &target.cdp.browser.http_client;
    const transfer_id = pausedTake(attached, intercept_id) orelse return error.RequestNotFound;
    // Transfer may have been destroyed out-of-band between pause and now
    // (e.g. frame shutdown). Treat as a no-op rather than an error — the CDP
    // client's view of "this request still exists" is just stale.
    const transfer = pausedTransfer(client, transfer_id) orelse {
        log.debug(.cdp, "intercept lookup miss", .{ .id = transfer_id, .op = "continue" });
        return cmd.sendResult(null, .{});
    };

    log.debug(.cdp, "request intercept", .{
        .state = "continue",
        .id = transfer.id,
        .url = transfer.req.url,
        .new_url = params.url,
    });

    const arena = transfer.arena;
    const request = &transfer.req;
    // Update the request with the new parameters
    if (params.url) |url| {
        request.url = try arena.dupeSentinel(u8, url, 0);
    }
    if (params.method) |method| {
        request.method = std.meta.stringToEnum(http.Method, method) orelse return error.InvalidParams;
    }

    if (params.headers) |headers| {
        try transfer.replaceRequestHeaders(headers);
    }

    if (params.postData) |b| {
        const decoder = std.base64.standard.Decoder;
        const body = try arena.alloc(u8, try decoder.calcSizeForSlice(b));
        try decoder.decode(body, b);
        request.body = body;
    }

    if (params.interceptResponse) |intercept_response| {
        transfer._intercept_response = intercept_response;
    }

    // Only a request-stage pause moves on to the next session.
    if (transfer.state.parked == .intercept_request) {
        try handOn(cmd.arena, target, attached, .request, transfer);
    } else {
        try client.continueIntercepted(transfer);
    }
    return cmd.sendResult(null, .{});
}

// https://chromedevtools.github.io/devtools-protocol/tot/Fetch/#type-AuthChallengeResponse
const AuthChallengeResponse = enum {
    Default,
    CancelAuth,
    ProvideCredentials,
};

fn continueWithAuth(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);
    const params = (try cmd.params(struct {
        requestId: []const u8, // "INT-{d}"
        authChallengeResponse: struct {
            response: AuthChallengeResponse,
            username: []const u8 = "",
            password: []const u8 = "",
        },
    })) orelse return error.InvalidParams;

    const client = &attached.target.cdp.browser.http_client;
    const intercept_id = try idFromRequestId(params.requestId);

    const transfer_id = pausedGet(attached, intercept_id) orelse return error.RequestNotFound;
    const transfer = client.findTransfer(transfer_id) orelse {
        _ = pausedTake(attached, intercept_id);
        log.debug(.cdp, "intercept lookup miss", .{ .id = transfer_id, .op = "auth" });
        return cmd.sendResult(null, .{});
    };
    // Only an authRequired pause can be answered with continueWithAuth: a
    // request- or response-stage pause stays paused, as in Chrome.
    if (transfer.state != .parked or transfer.state.parked != .intercept_auth) {
        return cmd.sendError(-32000, "Invalid InterceptionId.", .{});
    }
    _ = pausedTake(attached, intercept_id);

    log.debug(.cdp, "request intercept", .{
        .state = "continue with auth",
        .id = transfer.id,
        .response = params.authChallengeResponse.response,
    });

    if (params.authChallengeResponse.response != .ProvideCredentials) {
        // Like Chrome: give up on the challenge and let the page see the
        // 401/407 that raised it.
        try client.cancelAuthChallenge(transfer);
        return cmd.sendResult(null, .{});
    }

    {
        // The transfer is still parked here; if building the credentials
        // fails, release it. Scoped so the errdefer does NOT cover
        // continueTransfer (which owns its failures).
        errdefer transfer.abortAuthChallenge();
        transfer.updateCredentials(try transfer.arena.allocator().printSentinel(
            "{s}:{s}",
            .{
                params.authChallengeResponse.username,
                params.authChallengeResponse.password,
            },
            0,
        ));
    }

    try client.continueTransfer(transfer);
    return cmd.sendResult(null, .{});
}

fn fulfillRequest(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);

    const params = (try cmd.params(struct {
        requestId: []const u8, // "INT-{d}"
        responseCode: u16,
        responseHeaders: ?[]const http.Header = null,
        binaryResponseHeaders: ?[]const u8 = null,
        body: ?[]const u8 = null,
        responsePhrase: ?[]const u8 = null,
    })) orelse return error.InvalidParams;

    if (params.binaryResponseHeaders != null) {
        log.debug(.not_implemented, "Fetch.fulfillRequest", .{ .param = "binaryResponseHeaders" });
        return error.NotImplemented;
    }

    const client = &attached.target.cdp.browser.http_client;
    const intercept_id = try idFromRequestId(params.requestId);

    const transfer_id = pausedTake(attached, intercept_id) orelse return error.RequestNotFound;
    const transfer = pausedTransfer(client, transfer_id) orelse {
        log.debug(.cdp, "intercept lookup miss", .{ .id = transfer_id, .op = "fulfill" });
        return cmd.sendResult(null, .{});
    };

    log.debug(.cdp, "request intercept", .{
        .state = "fulfilled",
        .id = transfer.id,
        .url = transfer.req.url,
        .status = params.responseCode,
        .body = params.body != null,
    });

    var body: ?[]const u8 = null;
    if (params.body) |b| {
        const decoder = std.base64.standard.Decoder;
        const buf = try transfer.arena.alloc(u8, try decoder.calcSizeForSlice(b));
        try decoder.decode(buf, b);
        body = buf;
    }

    try client.fulfillIntercepted(transfer, params.responseCode, params.responseHeaders orelse &.{}, body);
    return cmd.sendResult(null, .{});
}

fn failRequest(cmd: *CDP.Command) !void {
    const attached = try commandSession(cmd);
    const params = (try cmd.params(struct {
        requestId: []const u8, // "INT-{d}"
        errorReason: network.ErrorReason,
    })) orelse return error.InvalidParams;

    const client = &attached.target.cdp.browser.http_client;
    const intercept_id = try idFromRequestId(params.requestId);

    const transfer_id = pausedTake(attached, intercept_id) orelse return error.RequestNotFound;
    const transfer = pausedTransfer(client, transfer_id) orelse {
        log.debug(.cdp, "intercept lookup miss", .{ .id = transfer_id, .op = "fail" });
        return cmd.sendResult(null, .{});
    };

    defer transfer.abortParked(params.errorReason.toError());

    log.info(.cdp, "request intercept", .{
        .state = "fail",
        .id = transfer.id,
        .url = transfer.req.url,
        .reason = params.errorReason,
    });
    return cmd.sendResult(null, .{});
}

pub fn requestAuthRequired(arena: Allocator, target: *CDP.Target, intercept: *const Notification.RequestAuthRequired) !void {
    const transfer = intercept.transfer;
    const attached = nextSession(target, .auth, transfer, null) orelse return;
    try pauseAt(arena, target, attached, .auth, transfer);
    // Await continueWithAuth
    intercept.wait_for_interception.* = true;
}

// The CDP Network.ErrorReason for a network failure paused at the response
// stage. Failed is CDP's own generic reason, for failures it has no narrower
// value for (TLS, protocol and size errors among them).
fn cdpErrorReason(err: anyerror) network.ErrorReason {
    return switch (err) {
        error.OperationTimedout => .TimedOut,
        error.CouldntResolveHost, error.CouldntResolveProxy => .NameNotResolved,
        error.CouldntConnect => .ConnectionFailed,
        error.GotNothing => .ConnectionClosed,
        error.SendError, error.RecvError => .ConnectionReset,
        else => .Failed,
    };
}

fn fetchResourceType(resource_type: HttpClient.Request.ResourceType) []const u8 {
    return @tagName(FetchState.cdpResourceType(resource_type));
}

// Get u32 from requestId which is formatted as: "INT-{d}"
fn idFromRequestId(request_id: []const u8) !u32 {
    if (!std.mem.startsWith(u8, request_id, "INT-")) {
        return error.InvalidParams;
    }
    return std.fmt.parseInt(u32, request_id[4..], 10) catch return error.InvalidParams;
}

// A session's Fetch.enable: its patterns, whether it handles auth challenges,
// and the requests paused at it. `paused` maps intercept ids to *transfer ids*
// (not *Transfer pointers) of paused transfers waiting for CDP
// continueRequest/continueResponse/fulfillRequest/failRequest/continueWithAuth.
// Anyone resolving an entry must look the transfer up via
// `Client.findTransfer(id)` — if the transfer has been destroyed out-of-band
// (e.g. frame shutdown), the lookup returns null.
pub const FetchState = struct {
    allocator: Allocator,
    patterns: []const Pattern = &.{},
    handle_auth: bool = false,
    paused: std.AutoArrayHashMapUnmanaged(u32, u32) = .empty,

    const Pattern = struct {
        url: []const u8,
        resource_type: ?ResourceType,
        stage: RequestStage,
    };

    pub fn init(allocator: Allocator) FetchState {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *FetchState) void {
        self.clearPatterns();
        self.paused.deinit(self.allocator);
    }

    pub fn setPatterns(self: *FetchState, patterns: ?[]const RequestPattern) !void {
        self.clearPatterns();

        const source: []const RequestPattern = patterns orelse &.{.{}};

        const owned = try self.allocator.alloc(Pattern, source.len);
        var initialized: usize = 0;
        errdefer {
            for (owned[0..initialized]) |pattern| {
                self.allocator.free(pattern.url);
            }
            self.allocator.free(owned);
        }
        for (source) |pattern| {
            owned[initialized] = .{
                .url = try self.allocator.dupe(u8, pattern.urlPattern),
                .resource_type = pattern.resourceType,
                .stage = pattern.requestStage,
            };
            initialized += 1;
        }
        self.patterns = owned;
    }

    pub fn clearPatterns(self: *FetchState) void {
        for (self.patterns) |pattern| {
            self.allocator.free(pattern.url);
        }
        self.allocator.free(self.patterns);
        self.patterns = &.{};
    }

    pub fn matches(self: *const FetchState, stage: RequestStage, url: []const u8, resource_type: HttpClient.Request.ResourceType) bool {
        for (self.patterns) |pattern| {
            if (pattern.stage != stage) {
                continue;
            }
            if (pattern.resource_type) |rt| {
                const wanted: ResourceType = switch (rt) {
                    .Fetch, .EventSource => .XHR,
                    else => rt,
                };
                if (wanted != cdpResourceType(resource_type)) {
                    continue;
                }
            }
            if (wildcardMatch(pattern.url, url)) {
                return true;
            }
        }
        return false;
    }

    // Unlike the Network domain, Chrome's Fetch domain doesn't tell XHR,
    // fetch() and EventSource apart (they are all Blink's kXhr): they pause as
    // XHR, and a pattern for any one of the three matches all of them.
    fn cdpResourceType(resource_type: HttpClient.Request.ResourceType) ResourceType {
        return switch (resource_type) {
            .document => .Document,
            .xhr, .fetch, .eventsource => .XHR,
            .script, .worker => .Script,
            .stylesheet => .Stylesheet,
            .image => .Image,
            .text_track => .TextTrack,
            .beacon => .Ping,
            .download => .Other,
        };
    }

    // RequestPattern.urlPattern semantics: '*' matches zero or more characters,
    // '?' exactly one, '\' escapes the next character.
    // https://research.swtch.com/glob
    fn wildcardMatch(pattern: []const u8, value: []const u8) bool {
        var value_index: usize = 0;
        var pattern_index: usize = 0;
        // Position just past the most recent '*', and the value position it was
        // matched against; on a mismatch we retry from there with the star
        // consuming one more character.
        var star_index: ?usize = null;
        var star_value_index: usize = 0;

        while (value_index < value.len) {
            if (pattern_index < pattern.len) {
                switch (pattern[pattern_index]) {
                    '*' => {
                        pattern_index += 1;
                        star_index = pattern_index;
                        star_value_index = value_index;
                        continue;
                    },
                    '?' => {
                        pattern_index += 1;
                        value_index += 1;
                        continue;
                    },
                    else => |c| {
                        var literal = c;
                        var advance: usize = 1;
                        if (c == '\\' and pattern_index + 1 < pattern.len) {
                            literal = pattern[pattern_index + 1];
                            advance = 2;
                        }
                        if (literal == value[value_index]) {
                            pattern_index += advance;
                            value_index += 1;
                            continue;
                        }
                    },
                }
            }

            const star = star_index orelse return false;
            pattern_index = star;
            star_value_index += 1;
            value_index = star_value_index;
        }

        while (pattern_index < pattern.len and pattern[pattern_index] == '*') {
            pattern_index += 1;
        }
        return pattern_index == pattern.len;
    }
};

const testing = @import("../testing.zig");
const js = @import("../../../browser/js/js.zig");
const repeat = @import("../../../string.zig").repeat;
test "cdp.Fetch: interception events belong to the enabling session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{
        .session_id = "SID-PRIMARY",
        .target_id = "TID-000000000B".*,
    });
    const aux = try bc.attachSession(try testing.firstTarget(bc), ctx.client(), "SID-AUX", null);
    const primary = bc.attached_sessions.get("SID-PRIMARY").?;

    try ctx.processMessage(.{
        .id = 1,
        .method = "Fetch.enable",
        .sessionId = "SID-AUX",
    });
    try testing.expect(aux.fetch != null and primary.fetch == null);
    try ctx.expectSentResult(null, .{ .id = 1, .session_id = "SID-AUX" });

    try ctx.processMessage(.{
        .id = 2,
        .method = "Fetch.disable",
        .sessionId = "SID-PRIMARY",
    });
    try testing.expect(aux.fetch != null and primary.fetch == null);

    try ctx.processMessage(.{
        .id = 3,
        .method = "Fetch.disable",
        .sessionId = "SID-AUX",
    });
    try testing.expect(aux.fetch == null and primary.fetch == null);
}

test "cdp.Fetch: wildcardMatch" {
    // exact, case-sensitive
    try testing.expect(FetchState.wildcardMatch("http://h/a/b", "http://h/a/b"));
    try testing.expectEqual(false, FetchState.wildcardMatch("http://h/a/b", "http://h/a/bc"));
    try testing.expectEqual(false, FetchState.wildcardMatch("http://h/a/b", "http://H/a/b"));

    // '*' = zero or more
    try testing.expect(FetchState.wildcardMatch("*", ""));
    try testing.expect(FetchState.wildcardMatch("*", "http://h/"));
    try testing.expect(FetchState.wildcardMatch("**a", "a"));
    try testing.expect(FetchState.wildcardMatch("a*", "a"));
    try testing.expectEqual(false, FetchState.wildcardMatch("a*", ""));
    try testing.expect(FetchState.wildcardMatch("*://*/api/*", "http://127.0.0.1:18086/api/get?pageSize=1"));
    try testing.expect(FetchState.wildcardMatch("*://*/api/*", "http://127.0.0.1:18086/api/post"));
    try testing.expectEqual(false, FetchState.wildcardMatch("*://*/api/*", "http://127.0.0.1:18086/"));
    try testing.expectEqual(false, FetchState.wildcardMatch("*://*/api/*", "http://127.0.0.1:18086/apiary"));
    try testing.expect(FetchState.wildcardMatch("*api*", "http://h/api/x"));
    try testing.expectEqual(false, FetchState.wildcardMatch("*api*", "http://h/index.html"));
    // backtracking past a greedy star
    try testing.expect(FetchState.wildcardMatch("*a*b?c", "xxaxxbYc"));
    try testing.expectEqual(false, FetchState.wildcardMatch("*a*b?c", "xxaxxbc"));

    // '?' = exactly one
    try testing.expect(FetchState.wildcardMatch("http://h/?.json", "http://h/a.json"));
    try testing.expectEqual(false, FetchState.wildcardMatch("http://h/?.json", "http://h/ab.json"));
    try testing.expectEqual(false, FetchState.wildcardMatch("http://h/?.json", "http://h/.json"));
    try testing.expectEqual(false, FetchState.wildcardMatch("a?", "a"));

    // '\' escapes the next character; a trailing '\' is literal
    try testing.expect(FetchState.wildcardMatch("http://h/a\\?b=1", "http://h/a?b=1"));
    try testing.expectEqual(false, FetchState.wildcardMatch("http://h/a\\?b=1", "http://h/aXb=1"));
    try testing.expect(FetchState.wildcardMatch("http://h/\\*", "http://h/*"));
    try testing.expectEqual(false, FetchState.wildcardMatch("http://h/\\*", "http://h/x"));
    try testing.expect(FetchState.wildcardMatch("*\\\\", "a\\"));
    try testing.expect(FetchState.wildcardMatch("abc\\", "abc\\"));
    try testing.expectEqual(false, FetchState.wildcardMatch("abc\\", "abc"));
}

test "cdp.Fetch: FetchState patterns" {
    var state = FetchState.init(testing.allocator);
    defer state.deinit();

    // disabled: nothing is paused
    try testing.expectEqual(false, state.matches(.Request, "http://h/", .document));

    // omitted patterns = every request
    try state.setPatterns(null);
    try testing.expect(state.matches(.Request, "http://h/", .document));
    try testing.expect(state.matches(.Request, "http://h/x.js", .script));

    // an explicit empty list = no request
    try state.setPatterns(&.{});
    try testing.expectEqual(false, state.matches(.Request, "http://h/", .document));

    try state.setPatterns(&.{
        .{ .urlPattern = "*/api/*", .resourceType = .XHR },
        .{ .urlPattern = "*.css", .requestStage = .Response },
    });
    try testing.expectEqual(2, state.patterns.len);
    try testing.expect(state.matches(.Request, "http://h/api/x", .xhr));
    // Like Chrome, XHR also covers fetch() and EventSource
    try testing.expect(state.matches(.Request, "http://h/api/x", .fetch));
    try testing.expect(state.matches(.Request, "http://h/api/x", .eventsource));
    try testing.expectEqual(false, state.matches(.Request, "http://h/api/x", .script));
    try testing.expectEqual(false, state.matches(.Request, "http://h/other", .xhr));
    // A pattern pauses only at its own stage
    try testing.expect(state.matches(.Response, "http://h/a.css", .stylesheet));
    try testing.expectEqual(false, state.matches(.Request, "http://h/a.css", .stylesheet));
    try testing.expectEqual(false, state.matches(.Response, "http://h/api/x", .xhr));

    state.clearPatterns();
    try testing.expectEqual(false, state.matches(.Request, "http://h/api/x", .xhr));
}

test "cdp.Fetch: enable compiles patterns, disable clears them" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{
        .session_id = "SID-P",
        .target_id = "TID-000000000B".*,
    });

    try ctx.processMessage(.{
        .id = 1,
        .method = "Fetch.enable",
        .params = .{ .patterns = .{
            .{ .urlPattern = "*/json/*", .resourceType = "Fetch" },
            .{ .urlPattern = "http://h/exact" },
        } },
        .sessionId = "SID-P",
    });
    try ctx.expectSentResult(null, .{ .id = 1, .session_id = "SID-P" });
    const session = bc.attached_sessions.get("SID-P").?;
    try testing.expectEqual(2, session.fetch.?.patterns.len);
    try testing.expect(session.fetch.?.matches(.Request, "http://h/json/a", .fetch));
    try testing.expect(session.fetch.?.matches(.Request, "http://h/json/a", .xhr));
    try testing.expectEqual(false, session.fetch.?.matches(.Request, "http://h/json/a", .script));
    try testing.expect(session.fetch.?.matches(.Request, "http://h/exact", .xhr));
    try testing.expectEqual(false, session.fetch.?.matches(.Request, "http://h/", .document));

    // re-enable without patterns = catch-all
    try ctx.processMessage(.{ .id = 2, .method = "Fetch.enable", .sessionId = "SID-P" });
    try ctx.expectSentResult(null, .{ .id = 2, .session_id = "SID-P" });
    try testing.expect(session.fetch.?.matches(.Request, "http://h/", .document));

    // explicit empty list = pause nothing; rejected when auth handling is on
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.enable", .params = .{ .patterns = .{} }, .sessionId = "SID-P" });
    try ctx.expectSentResult(null, .{ .id = 3, .session_id = "SID-P" });
    try testing.expectEqual(false, session.fetch.?.matches(.Request, "http://h/", .document));
    try ctx.processMessage(.{ .id = 4, .method = "Fetch.enable", .params = .{ .patterns = .{}, .handleAuthRequests = true }, .sessionId = "SID-P" });
    try ctx.expectSentError(-32602, "Can't specify empty patterns with handleAuth set", .{ .id = 4 });

    try ctx.processMessage(.{ .id = 5, .method = "Fetch.disable", .sessionId = "SID-P" });
    try testing.expect(session.fetch == null);
}

// Response-stage tests drive real requests against the test server and read
// the outcome through the request's own callbacks.
const ResponseStageProbe = struct {
    streaming: bool = false,
    status: u16 = 0,
    body: std.ArrayList(u8) = .empty,
    done: bool = false,
    err: ?anyerror = null,

    fn deinit(self: *ResponseStageProbe) void {
        self.body.deinit(testing.allocator);
    }

    fn headerCallback(transfer: *HttpClient.Transfer) !HttpClient.Transfer.HeaderResult {
        const self: *ResponseStageProbe = @ptrCast(@alignCast(transfer.req.ctx));
        self.status = transfer.responseStatus() orelse 0;
        return .proceed;
    }

    fn streamCallback(transfer: *HttpClient.Transfer, data: []const u8) !void {
        const self: *ResponseStageProbe = @ptrCast(@alignCast(transfer.req.ctx));
        try self.body.appendSlice(testing.allocator, data);
    }

    fn doneCallback(transfer: *HttpClient.Transfer) !void {
        const self: *ResponseStageProbe = @ptrCast(@alignCast(transfer.req.ctx));
        if (!self.streaming) {
            try self.body.appendSlice(testing.allocator, transfer.responseBody());
        }
        self.done = true;
    }

    fn errorCallback(raw: *anyopaque, err: anyerror) void {
        const self: *ResponseStageProbe = @ptrCast(@alignCast(raw));
        self.err = err;
    }

    // The first request creates the tab's page, later ones reuse it.
    fn start(self: *ResponseStageProbe, bc: *CDP.BrowserContext, url: [:0]const u8) !void {
        const target = try testing.firstTarget(bc);
        const frame_id = target.frame_id orelse (try bc.session.createPage()).frame_id;
        try bc.cdp.browser.http_client.request(.{
            .frame_id = frame_id,
            .loader_id = 7,
            .method = .GET,
            .url = url,
            .origin = target.security_origin,
            .credentials_mode = .omit,
            .request_mode = .no_cors,
            .resource_type = .script,
            .notification = bc.session.notification,
            .ctx = self,
            .header_callback = headerCallback,
            .stream_callback = if (self.streaming) streamCallback else null,
            .done_callback = doneCallback,
            .error_callback = errorCallback,
            .shutdown_callback = HttpClient.noopShutdown,
        }, null);
    }

    // Ticks the client until `count` transfers are parked for interception.
    fn tickUntilPaused(bc: *CDP.BrowserContext, count: usize) !void {
        const client = &bc.cdp.browser.http_client;
        for (0..100) |_| {
            if (client.intercepted >= count) return;
            _ = try client.tick(20);
        }
        return error.NeverPaused;
    }

    // Ticks the client until the request's done or error callback has run.
    fn tickUntilSettled(self: *const ResponseStageProbe, bc: *CDP.BrowserContext) !void {
        const client = &bc.cdp.browser.http_client;
        for (0..100) |_| {
            if (self.done or self.err != null) return;
            _ = try client.tick(20);
        }
        return error.NeverSettled;
    }
};

// The params of the Fetch.requestPaused event carrying `request_id`.
fn sentPausedParams(ctx: anytype, request_id: []const u8) !std.json.ObjectMap {
    for (ctx.received.items) |message| {
        const method = message.object.get("method") orelse continue;
        if (!std.mem.eql(u8, method.string, "Fetch.requestPaused")) continue;
        const params = message.object.get("params").?.object;
        if (std.mem.eql(u8, params.get("requestId").?.string, request_id)) return params;
    }
    return error.PausedEventNotSent;
}

fn enableResponseStage(ctx: anytype) !void {
    try ctx.processMessage(.{
        .id = 1,
        .method = "Fetch.enable",
        .params = .{ .patterns = .{.{ .urlPattern = "*", .requestStage = "Response" }} },
    });
    try ctx.expectSentResult(null, .{ .id = 1 });
}

test "cdp.Fetch: response stage pauses a final response and continueResponse delivers it" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000001",
        .request = .{ .url = "http://127.0.0.1:9582/xhr" },
        .resourceType = "Script",
        .responseStatusCode = 200,
    }, .{ .session_id = "SID-RS" });
    const paused = try sentPausedParams(&ctx, "INT-0000000001");
    try testing.expectEqual(null, paused.get("responseErrorReason"));
    var has_content_type = false;
    for (paused.get("responseHeaders").?.array.items) |header| {
        if (std.mem.eql(u8, header.object.get("name").?.string, "content-type")) {
            has_content_type = std.mem.eql(u8, header.object.get("value").?.string, "text/html; charset=utf-8");
        }
    }
    try testing.expect(has_content_type);

    // Paused means not delivered: the consumer has seen nothing yet.
    try testing.expectEqual(false, probe.done);
    try testing.expectEqual(0, probe.body.items.len);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.getResponseBody", .params = .{ .requestId = "INT-0000000001" } });
    // repeat("1234567890", 10), base64 like Chrome even for text
    try ctx.expectSentResult(.{ .body = "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MA==", .base64Encoded = true }, .{ .id = 2 });

    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 3 });

    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expect(probe.done);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: response stage reports a non-UTF-8 status text and headers as strings" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/latin1_response");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    // Latin-1 is transcoded to UTF-8, not written as an array of numbers.
    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000001",
        .responseStatusCode = 200,
        .responseStatusText = "Caf\xC3\xA9",
    }, .{ .session_id = "SID-RS" });
    var latin1_value: ?[]const u8 = null;
    var latin1_name = false;
    for ((try sentPausedParams(&ctx, "INT-0000000001")).get("responseHeaders").?.array.items) |header| {
        const name = header.object.get("name").?;
        const value = header.object.get("value").?;
        try testing.expect(name == .string and value == .string);
        if (std.mem.eql(u8, name.string, "x-latin1")) latin1_value = value.string;
        if (std.mem.eql(u8, name.string, "x-caf\xC3\xA9")) latin1_name = true;
    }
    try testing.expectEqualSlices(u8, "La\xC2\xA0Paz", latin1_value.?);
    try testing.expect(latin1_name);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqualSlices(u8, "latin1", probe.body.items);
}

test "cdp.Fetch: response stage failRequest fails the request without delivering it" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.failRequest", .params = .{ .requestId = "INT-0000000001", .errorReason = "Aborted" } });
    try ctx.expectSentResult(null, .{ .id = 2 });

    try probe.tickUntilSettled(bc);
    try testing.expectEqual(error.TransferCanceled, probe.err.?);
    try testing.expectEqual(false, probe.done);
    try testing.expectEqual(0, probe.body.items.len);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: response stage fulfillRequest replaces the response" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{
        .id = 2,
        .method = "Fetch.fulfillRequest",
        .params = .{
            .requestId = "INT-0000000001",
            .responseCode = 200,
            .responseHeaders = &[_]http.Header{.{ .name = "content-type", .value = "text/plain" }},
            .body = "ZnVsZmlsbGVk", // "fulfilled"
        },
    });
    try ctx.expectSentResult(null, .{ .id = 2 });

    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqualSlices(u8, "fulfilled", probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: fulfillRequest stores the response's cookies" {
    var ctx = try testing.context();
    defer ctx.deinit();

    const bc = try ctx.loadBrowserContext(.{ .id = "BID-FC", .session_id = "SID-FC", .target_id = "TID-FC-0000000".*, .url = "hi.html" });
    try ctx.processMessage(.{ .id = 1, .method = "Fetch.enable" });
    try ctx.expectSentResult(null, .{ .id = 1 });

    {
        const frame = (try testing.firstTarget(bc)).mainFrame() orelse unreachable;
        var ls: js.Local.Scope = undefined;
        frame.js.localScope(&ls);
        defer ls.deinit();
        _ = try ls.local.exec("location.href = 'hi.html?fulfilled'", null);
    }
    try ctx.expectSentEvent("Fetch.requestPaused", .{ .requestId = "INT-0000000001" }, .{});
    try ctx.processMessage(.{
        .id = 2,
        .method = "Fetch.fulfillRequest",
        .params = .{
            .requestId = "INT-0000000001",
            .responseCode = 200,
            .responseHeaders = &[_]http.Header{
                .{ .name = "Content-Type", .value = "text/html" },
                .{ .name = "Set-Cookie", .value = "a=1; Path=/" },
                .{ .name = "Set-Cookie", .value = "b=2; Path=/; HttpOnly" },
            },
            // <script>window.atParse = document.cookie</script>
            .body = "PHNjcmlwdD53aW5kb3cuYXRQYXJzZSA9IGRvY3VtZW50LmNvb2tpZTwvc2NyaXB0Pg==",
        },
    });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try testing.waitForPage(bc);

    const frame = (try testing.firstTarget(bc)).mainFrame() orelse unreachable;
    var ls: js.Local.Scope = undefined;
    frame.js.localScope(&ls);
    defer ls.deinit();
    const at_parse = try ls.local.exec("window.atParse", null);
    try testing.expectEqual("a=1", try at_parse.toStringSlice());
    try testing.expectEqual(2, bc.session.cookie_jar.len);
}

test "cdp.Fetch: response stage getResponseBody returns a binary body byte-exact" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/images/small.png");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    // The bytes the test server sends for /images/small.png.
    const png = @embedFile("../../../browser/tests/fixtures/images/320x240.png");
    var encoded: [std.base64.standard.Encoder.calcSize(png.len)]u8 = undefined;
    _ = std.base64.standard.Encoder.encode(&encoded, png);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.getResponseBody", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(.{ .body = &encoded, .base64Encoded = true }, .{ .id = 2 });

    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqualSlices(u8, png, probe.body.items);
}

test "cdp.Fetch: response stage pauses a redirect response, then the response it leads to" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr/redirect");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000001",
        .request = .{ .url = "http://127.0.0.1:9582/xhr/redirect" },
        .responseStatusCode = 302,
    }, .{ .session_id = "SID-RS" });
    var location: ?[]const u8 = null;
    for ((try sentPausedParams(&ctx, "INT-0000000001")).get("responseHeaders").?.array.items) |header| {
        if (std.mem.eql(u8, header.object.get("name").?.string, "location")) {
            location = header.object.get("value").?.string;
        }
    }
    try testing.expectEqualSlices(u8, "http://127.0.0.1:9582/xhr", location.?);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.getResponseBody", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentError(-32000, "Can only get response body on requests captured after headers received.", .{ .id = 2 });

    // Releasing the redirect follows it; the redirected request's response pauses in turn.
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000002",
        .request = .{ .url = "http://127.0.0.1:9582/xhr" },
        .responseStatusCode = 200,
    }, .{ .session_id = "SID-RS" });

    try ctx.processMessage(.{ .id = 4, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000002" } });
    try ctx.expectSentResult(null, .{ .id = 4 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: response stage continueRequest ignores request overrides, but a url replaces a redirect's Location" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr/redirect");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{
        .requestId = "INT-0000000001",
        .url = "http://127.0.0.1:9582/images/small.png",
        .method = "POST",
    } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000002",
        .request = .{ .url = "http://127.0.0.1:9582/images/small.png", .method = "GET" },
    }, .{ .session_id = "SID-RS" });

    // Not a redirect: the url is ignored, like the rest.
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueRequest", .params = .{
        .requestId = "INT-0000000002",
        .url = "http://127.0.0.1:9582/xhr",
    } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqual(@embedFile("../../../browser/tests/fixtures/images/320x240.png").len, probe.body.items.len);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: continueRequest interceptResponse pauses the response without a Response pattern" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try ctx.processMessage(.{ .id = 1, .method = "Fetch.enable", .params = .{ .patterns = .{.{ .urlPattern = "*" }} } });
    try ctx.expectSentResult(null, .{ .id = 1 });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001", .interceptResponse = true } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000002",
        .request = .{ .url = "http://127.0.0.1:9582/xhr" },
        .responseStatusCode = 200,
    }, .{ .session_id = "SID-RS" });
    try testing.expectEqual(false, probe.done);

    try ctx.processMessage(.{ .id = 3, .method = "Fetch.getResponseBody", .params = .{ .requestId = "INT-0000000002" } });
    try ctx.expectSentResult(.{ .body = "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MA==", .base64Encoded = true }, .{ .id = 3 });

    try ctx.processMessage(.{ .id = 4, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000002" } });
    try ctx.expectSentResult(null, .{ .id = 4 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: continueRequest interceptResponse covers one hop, its redirect included" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try ctx.processMessage(.{ .id = 1, .method = "Fetch.enable", .params = .{ .patterns = .{.{ .urlPattern = "*" }} } });
    try ctx.expectSentResult(null, .{ .id = 1 });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr/redirect");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001", .interceptResponse = true } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000002",
        .request = .{ .url = "http://127.0.0.1:9582/xhr/redirect" },
        .responseStatusCode = 302,
    }, .{ .session_id = "SID-RS" });

    // Following the redirect starts a new hop: its request pauses, and
    // without a new interceptResponse its response does not.
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000002" } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000003",
        .request = .{ .url = "http://127.0.0.1:9582/xhr" },
    }, .{ .session_id = "SID-RS" });
    try testing.expectEqual(null, (try sentPausedParams(&ctx, "INT-0000000003")).get("responseStatusCode"));

    try ctx.processMessage(.{ .id = 4, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000003" } });
    try ctx.expectSentResult(null, .{ .id = 4 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(error.PausedEventNotSent, sentPausedParams(&ctx, "INT-0000000004"));
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: continueRequest interceptResponse false skips a matching Response pattern" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try ctx.processMessage(.{ .id = 1, .method = "Fetch.enable", .params = .{ .patterns = .{
        .{ .urlPattern = "*" },
        .{ .urlPattern = "*", .requestStage = "Response" },
    } } });
    try ctx.expectSentResult(null, .{ .id = 1 });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001", .interceptResponse = false } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(error.PausedEventNotSent, sentPausedParams(&ctx, "INT-0000000002"));
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: response stage pauses a network failure with responseErrorReason" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    // Nothing listens on port 65534: the connection is refused.
    try probe.start(bc, "http://127.0.0.1:65534/");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.expectSentEvent("Fetch.requestPaused", .{
        .requestId = "INT-0000000001",
        .request = .{ .url = "http://127.0.0.1:65534/" },
        .responseErrorReason = "ConnectionFailed",
    }, .{ .session_id = "SID-RS" });
    const paused = try sentPausedParams(&ctx, "INT-0000000001");
    try testing.expectEqual(null, paused.get("responseStatusCode"));
    try testing.expectEqual(null, paused.get("responseHeaders"));

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.getResponseBody", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentError(-32000, "Can only get response body on requests captured after headers received.", .{ .id = 2 });

    // Releasing it unchanged reports the original failure.
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(error.CouldntConnect, probe.err.?);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: response stage does not pause a stream it already delivered" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{ .streaming = true };
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/sse/simple");
    try probe.tickUntilSettled(bc);

    try testing.expectEqual(null, probe.err);
    try testing.expectEqual(73, probe.body.items.len);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
    try testing.expectEqual(error.PausedEventNotSent, sentPausedParams(&ctx, "INT-0000000001"));
}

test "cdp.Fetch: closing the browser context releases a response-stage pause" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-RS", .session_id = "SID-RS" });
    try enableResponseStage(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    // Never released by CDP: disposing the context must abort it, and the
    // testing allocator fails the test if anything it held leaks.
    ctx.cdp().disposeBrowserContext();
    try testing.expectEqual(false, probe.done);
}

fn enableAuthHandling(ctx: anytype) !void {
    try ctx.processMessage(.{
        .id = 1,
        .method = "Fetch.enable",
        .params = .{ .patterns = .{.{ .urlPattern = "*" }}, .handleAuthRequests = true },
    });
    try ctx.expectSentResult(null, .{ .id = 1 });
}

fn sentEventCount(ctx: anytype, method: []const u8) usize {
    var count: usize = 0;
    for (ctx.received.items) |message| {
        const m = message.object.get("method") orelse continue;
        if (std.mem.eql(u8, m.string, method)) count += 1;
    }
    return count;
}

test "cdp.Fetch: a 401 without WWW-Authenticate is delivered, not an auth challenge" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-AU", .session_id = "SID-AU" });
    try enableAuthHandling(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/status/401");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 2 });

    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expect(probe.done);
    try testing.expectEqual(401, probe.status);
    try testing.expectEqual(0, sentEventCount(&ctx, "Fetch.authRequired"));
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

fn expectAuthDeclinedDeliversResponse(response: []const u8) !void {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-AU", .session_id = "SID-AU" });
    try enableAuthHandling(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr/401");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.expectSentEvent("Fetch.authRequired", .{
        .requestId = "INT-0000000002",
        .request = .{ .url = "http://127.0.0.1:9582/xhr/401" },
        .authChallenge = .{ .source = "Server", .scheme = "basic" },
    }, .{ .session_id = "SID-AU" });
    try testing.expectEqual(false, probe.done);

    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueWithAuth", .params = .{
        .requestId = "INT-0000000002",
        .authChallengeResponse = .{ .response = response },
    } });
    try ctx.expectSentResult(null, .{ .id = 3 });

    // Like Chrome, declining the challenge delivers the original response.
    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expect(probe.done);
    try testing.expectEqual(401, probe.status);
    try testing.expectEqualSlices(u8, "No", probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: continueWithAuth Default delivers the 401" {
    try expectAuthDeclinedDeliversResponse("Default");
}

test "cdp.Fetch: continueWithAuth CancelAuth delivers the 401" {
    try expectAuthDeclinedDeliversResponse("CancelAuth");
}

test "cdp.Fetch: continueWithAuth ProvideCredentials retries, a declined retry delivers the 401" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-AU", .session_id = "SID-AU" });
    try enableAuthHandling(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr/401");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    // The test server rejects any credentials: the retry is challenged again.
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueWithAuth", .params = .{
        .requestId = "INT-0000000002",
        .authChallengeResponse = .{ .response = "ProvideCredentials", .username = "u", .password = "p" },
    } });
    try ctx.expectSentResult(null, .{ .id = 3 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.authRequired", .{ .requestId = "INT-0000000003" }, .{ .session_id = "SID-AU" });

    try ctx.processMessage(.{ .id = 4, .method = "Fetch.continueWithAuth", .params = .{
        .requestId = "INT-0000000003",
        .authChallengeResponse = .{ .response = "CancelAuth" },
    } });
    try ctx.expectSentResult(null, .{ .id = 4 });

    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expect(probe.done);
    try testing.expectEqual(401, probe.status);
    try testing.expectEqualSlices(u8, "No", probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

// Answers the challenge on `url` with u:p and expects the redirect target to
// see `expected` as its Authorization header.
fn expectAuthThenRedirect(url: [:0]const u8, source: []const u8, expected: []const u8) !void {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-AU", .session_id = "SID-AU" });
    // Only the challenged URL: the redirect hop goes straight to the network.
    try ctx.processMessage(.{
        .id = 1,
        .method = "Fetch.enable",
        .params = .{ .patterns = .{.{ .urlPattern = "http://127.0.0.1:9582/auth/*" }}, .handleAuthRequests = true },
    });
    try ctx.expectSentResult(null, .{ .id = 1 });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, url);
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.authRequired", .{
        .requestId = "INT-0000000002",
        .authChallenge = .{ .source = source },
    }, .{ .session_id = "SID-AU" });

    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueWithAuth", .params = .{
        .requestId = "INT-0000000002",
        .authChallengeResponse = .{ .response = "ProvideCredentials", .username = "u", .password = "p" },
    } });
    try ctx.expectSentResult(null, .{ .id = 3 });

    try probe.tickUntilSettled(bc);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqual(200, probe.status);
    try testing.expectEqualSlices(u8, expected, probe.body.items);
}

test "cdp.Fetch: continueWithAuth proxy credentials never reach a server" {
    try expectAuthThenRedirect("http://127.0.0.1:9582/auth/proxy/same", "Proxy", "NONE");
}

test "cdp.Fetch: continueWithAuth server credentials follow a same-origin redirect only" {
    // "dTpw" = base64("u:p"). Credentials are scoped to the origin; Chrome
    // narrows Basic to the challenged directory and wouldn't send them to
    // /echo-authorization up front.
    try expectAuthThenRedirect("http://127.0.0.1:9582/auth/server/same", "Server", "Basic dTpw");
    try expectAuthThenRedirect("http://127.0.0.1:9582/auth/server/cross", "Server", "NONE");
}

test "cdp.Fetch: continueRequest headers don't change the CORS preflight" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-CP", .session_id = "SID-CP" });
    const client = &bc.cdp.browser.http_client;
    const page = try bc.session.createPage();

    try ctx.processMessage(.{ .id = 1, .method = "Fetch.enable" });
    try ctx.expectSentResult(null, .{ .id = 1 });

    // The preflight of /echo_headers only allows x-hop. Each case has its own
    // origin, so a preflight cached by one isn't used by another.
    const Case = struct {
        origin: []const u8,
        author: ?[:0]const u8,
        client: []const http.Header,
        preflight: bool,
        allowed: bool,
    };
    const cases = [_]Case{
        // resent by the client
        .{ .origin = "http://resent.test", .author = "x-other", .client = &.{.{ .name = "x-other", .value = "1" }}, .preflight = true, .allowed = false },
        .{ .origin = "http://resent-allowed.test", .author = "x-hop", .client = &.{.{ .name = "x-hop", .value = "1" }}, .preflight = true, .allowed = true },
        // removed by the client
        .{ .origin = "http://removed.test", .author = "x-other", .client = &.{}, .preflight = true, .allowed = false },
        // added by the client
        .{ .origin = "http://added.test", .author = null, .client = &.{.{ .name = "x-client", .value = "1" }}, .preflight = false, .allowed = true },
        .{ .origin = "http://both.test", .author = "x-hop", .client = &.{ .{ .name = "x-hop", .value = "1" }, .{ .name = "x-client", .value = "1" } }, .preflight = true, .allowed = true },
    };

    var pauses: u32 = 0;
    var buf: [14]u8 = undefined;
    for (cases) |case| {
        var probe: ResponseStageProbe = .{};
        defer probe.deinit();

        const transfer = try client.newRequest(.{
            .frame_id = page.frame_id,
            .loader_id = 7,
            .method = .GET,
            .url = "http://localhost:9582/echo_headers",
            .origin = case.origin,
            .credentials_mode = .omit,
            .request_mode = .cors,
            .resource_type = .fetch,
            .notification = bc.session.notification,
            .ctx = &probe,
            .header_callback = ResponseStageProbe.headerCallback,
            .done_callback = ResponseStageProbe.doneCallback,
            .error_callback = ResponseStageProbe.errorCallback,
            .shutdown_callback = HttpClient.noopShutdown,
        }, null);
        {
            errdefer transfer.deinit();
            if (case.author) |name| {
                try transfer.setHeader(name, "1", .{ .source = .author });
            }
        }
        try transfer.submit();
        try ResponseStageProbe.tickUntilPaused(bc, 1);

        pauses += 1;
        try ctx.processMessage(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{
            .requestId = try std.mem.print(&buf, "INT-{d:0>10}", .{pauses}),
            .headers = case.client,
        } });

        // The preflight is paused too. An unexpected one would stay paused,
        // and the request would never settle.
        if (case.preflight) {
            try ResponseStageProbe.tickUntilPaused(bc, 1);
            pauses += 1;
            try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueRequest", .params = .{
                .requestId = try std.mem.print(&buf, "INT-{d:0>10}", .{pauses}),
            } });
        }
        try probe.tickUntilSettled(bc);

        if (!case.allowed) {
            try testing.expectEqual(error.CorsBlocked, probe.err.?);
            continue;
        }
        // The request still goes out with the client's headers.
        try testing.expectEqual(null, probe.err);
        try testing.expectEqual(200, probe.status);
        for (case.client) |hdr| {
            try testing.expect(std.mem.find(u8, probe.body.items, hdr.name) != null);
        }
    }
}

test "cdp.Fetch: continueWithAuth on a request-stage pause is rejected and keeps the pause" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-AU", .session_id = "SID-AU" });
    try enableAuthHandling(&ctx);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try probe.start(bc, "http://127.0.0.1:9582/xhr/401");
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    for ([_][]const u8{ "CancelAuth", "ProvideCredentials" }, 2..) |response, cmd_id| {
        try ctx.processMessage(.{ .id = cmd_id, .method = "Fetch.continueWithAuth", .params = .{
            .requestId = "INT-0000000001",
            .authChallengeResponse = .{ .response = response },
        } });
        try ctx.expectSentError(-32000, "Invalid InterceptionId.", .{ .id = cmd_id });
    }
    try testing.expectEqual(false, probe.done);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqual(1, bc.cdp.browser.http_client.intercepted);

    // Still paused at the request stage: continueRequest resumes it.
    try ctx.processMessage(.{ .id = 4, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" } });
    try ctx.expectSentResult(null, .{ .id = 4 });
    try ResponseStageProbe.tickUntilPaused(bc, 1);
    try ctx.expectSentEvent("Fetch.authRequired", .{ .requestId = "INT-0000000002" }, .{ .session_id = "SID-AU" });

    try ctx.processMessage(.{ .id = 5, .method = "Fetch.continueWithAuth", .params = .{
        .requestId = "INT-0000000002",
        .authChallengeResponse = .{ .response = "Default" },
    } });
    try ctx.expectSentResult(null, .{ .id = 5 });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqual(401, probe.status);
}

test "cdp.Fetch: cdpErrorReason" {
    try testing.expectEqual(network.ErrorReason.TimedOut, cdpErrorReason(error.OperationTimedout));
    try testing.expectEqual(network.ErrorReason.NameNotResolved, cdpErrorReason(error.CouldntResolveHost));
    try testing.expectEqual(network.ErrorReason.NameNotResolved, cdpErrorReason(error.CouldntResolveProxy));
    try testing.expectEqual(network.ErrorReason.ConnectionFailed, cdpErrorReason(error.CouldntConnect));
    try testing.expectEqual(network.ErrorReason.ConnectionClosed, cdpErrorReason(error.GotNothing));
    try testing.expectEqual(network.ErrorReason.ConnectionReset, cdpErrorReason(error.RecvError));
    try testing.expectEqual(network.ErrorReason.ConnectionReset, cdpErrorReason(error.SendError));
    try testing.expectEqual(network.ErrorReason.Failed, cdpErrorReason(error.SslConnectError));
}

// Page.stopLoading cancels a paused request, and the XHR's onabort runs a sync
// XHR. That nested wait dispatches the Fetch command the client had already
// sent for the request: the transfer is still findable, but it's being
// aborted, not paused. The command must not resume or fail it again.
fn expectCommandOnStoppedPauseIsNoop(command: anytype) !void {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-SP", .session_id = "SID-SP", .target_id = "TID-SP-0000000".*, .url = "hi.html" });

    try ctx.processMessage(.{ .id = 1, .method = "Fetch.enable", .params = .{ .patterns = .{.{ .urlPattern = "*/xhr" }} } });
    try ctx.expectSentResult(null, .{ .id = 1 });

    const frame = (try testing.firstTarget(bc)).mainFrame() orelse unreachable;
    var ls: js.Local.Scope = undefined;
    frame.js.localScope(&ls);
    defer ls.deinit();
    _ = try ls.local.exec(
        \\ window.sync_status = 0;
        \\ const x = new XMLHttpRequest();
        \\ x.open('GET', 'http://127.0.0.1:9582/xhr');
        \\ x.onabort = () => {
        \\   const s = new XMLHttpRequest();
        \\   s.open('GET', 'http://127.0.0.1:9582/xhr/json', false);
        \\   s.send();
        \\   window.sync_status = s.status;
        \\ };
        \\ x.send();
    , null);
    try ResponseStageProbe.tickUntilPaused(bc, 1);

    try ctx.queueMessage(command);
    try ctx.processMessage(.{ .id = 3, .method = "Page.stopLoading" });
    try ctx.expectSentResult(null, .{ .id = 2 });
    try ctx.expectSentResult(null, .{ .id = 3 });

    const v = try ls.local.exec("window.sync_status", null);
    try testing.expectEqual(200, try v.toI32());
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: continueRequest on a pause stopLoading is aborting is a no-op" {
    try expectCommandOnStoppedPauseIsNoop(.{ .id = 2, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" } });
}

test "cdp.Fetch: failRequest on a pause stopLoading is aborting is a no-op" {
    try expectCommandOnStoppedPauseIsNoop(.{ .id = 2, .method = "Fetch.failRequest", .params = .{ .requestId = "INT-0000000001", .errorReason = "Failed" } });
}

test "cdp.Fetch: fulfillRequest on a pause stopLoading is aborting is a no-op" {
    try expectCommandOnStoppedPauseIsNoop(.{ .id = 2, .method = "Fetch.fulfillRequest", .params = .{ .requestId = "INT-0000000001", .responseCode = 200 } });
}

// Several sessions on one tab. In Chrome each session's Fetch.enable is a layer
// in attach order: a request pauses at the session attached last first and
// moves to earlier ones on continueRequest; a response pauses at the session
// attached first first and moves to later ones.

// A tab with two sessions: SID-A, attached first, and SID-B.
fn twoSessions(ctx: *testing.TestContext) !*CDP.BrowserContext {
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-FS", .session_id = "SID-A", .target_id = "TID-FS-0000000".* });
    _ = try bc.attachSession(try testing.firstTarget(bc), ctx.client(), "SID-B", null);
    return bc;
}

const no_params = struct {}{};

// Sends a command through `session_id` and expects it to succeed.
fn sendOn(ctx: *testing.TestContext, cmd_id: i64, session_id: []const u8, method: []const u8, params: anytype) !void {
    try ctx.processMessage(.{ .id = cmd_id, .method = method, .params = params, .sessionId = session_id });
    try std.testing.expectEqualStrings("ok", try replyOutcome(ctx, cmd_id));
}

// "ok" when command `cmd_id` succeeded, else its error's code and message.
fn replyOutcome(ctx: *testing.TestContext, cmd_id: i64) ![]const u8 {
    try ctx.read();
    for (ctx.received.items) |message| {
        const reply_id = message.object.get("id") orelse continue;
        if (reply_id.integer != cmd_id) continue;
        const err = (message.object.get("error") orelse return "ok").object;
        return std.fmt.allocPrint(testing.arena_allocator, "{d} {s}", .{ err.get("code").?.integer, err.get("message").?.string });
    }
    return error.NoReply;
}

// The Fetch events sent so far, one line each: the session, the method, the
// request id, and the status of a response-stage pause.
fn sentFetchEvents(ctx: *testing.TestContext) ![]const u8 {
    try ctx.read();
    var out: std.ArrayList(u8) = .empty;
    for (ctx.received.items) |message| {
        const method = (message.object.get("method") orelse continue).string;
        if (!std.mem.startsWith(u8, method, "Fetch.")) continue;
        const params = message.object.get("params").?.object;
        const session_id = if (message.object.get("sessionId")) |s| s.string else "root";
        try out.print(testing.arena_allocator, "{s} {s} {s}", .{ session_id, method["Fetch.".len..], params.get("requestId").?.string });
        if (params.get("responseStatusCode")) |status| {
            try out.print(testing.arena_allocator, " {d}", .{status.integer});
        }
        try out.append(testing.arena_allocator, '\n');
    }
    return out.items;
}

fn expectFetchEvents(ctx: *testing.TestContext, expected: []const u8) !void {
    try std.testing.expectEqualStrings(expected, try sentFetchEvents(ctx));
}

// Starts the request and ticks until it pauses or settles.
fn startUntilPausedOrSettled(probe: *ResponseStageProbe, bc: *CDP.BrowserContext, url: [:0]const u8) !void {
    const paused = bc.cdp.browser.http_client.intercepted;
    try probe.start(bc, url);
    try tickUntilPausedOrSettled(probe, bc, paused);
}

// Ticks until more than `paused` transfers are paused, or the request settles.
fn tickUntilPausedOrSettled(probe: *const ResponseStageProbe, bc: *CDP.BrowserContext, paused: usize) !void {
    const client = &bc.cdp.browser.http_client;
    for (0..100) |_| {
        if (client.intercepted > paused or probe.done or probe.err != null) return;
        _ = try client.tick(20);
    }
    return error.NeverSettled;
}

test "cdp.Fetch: two sessions each pause the requests their own patterns select" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr/json" }} });

    var a: ResponseStageProbe = .{};
    defer a.deinit();
    try startUntilPausedOrSettled(&a, bc, "http://127.0.0.1:9582/xhr");
    var b: ResponseStageProbe = .{};
    defer b.deinit();
    try startUntilPausedOrSettled(&b, bc, "http://127.0.0.1:9582/xhr/json");

    try expectFetchEvents(&ctx,
        \\SID-A requestPaused INT-0000000001
        \\SID-B requestPaused INT-0000000002
        \\
    );

    try sendOn(&ctx, 3, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000001" });
    try sendOn(&ctx, 4, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try a.tickUntilSettled(bc);
    try b.tickUntilSettled(bc);
    try testing.expect(a.done and b.done);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: overlapping patterns pause a request at each session in turn, the last attached first" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    // Like Chrome, the order is attach order, whatever the enable order.
    try sendOn(&ctx, 1, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\
    );

    try sendOn(&ctx, 3, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000001" });
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    try testing.expectEqual(false, probe.done);

    try sendOn(&ctx, 4, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: a session cannot answer a request paused at another session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\
    );

    // The answer each command gives an unknown id.
    try ctx.processMessage(.{ .id = 3, .method = "Fetch.continueRequest", .params = .{ .requestId = "INT-0000000001" }, .sessionId = "SID-A" });
    try std.testing.expectEqualStrings("-31998 RequestNotFound", try replyOutcome(&ctx, 3));
    try ctx.processMessage(.{ .id = 4, .method = "Fetch.failRequest", .params = .{ .requestId = "INT-0000000001", .errorReason = "Failed" }, .sessionId = "SID-A" });
    try std.testing.expectEqualStrings("-31998 RequestNotFound", try replyOutcome(&ctx, 4));
    try ctx.processMessage(.{ .id = 5, .method = "Fetch.continueResponse", .params = .{ .requestId = "INT-0000000001" }, .sessionId = "SID-A" });
    try std.testing.expectEqualStrings("-32000 Invalid InterceptionId.", try replyOutcome(&ctx, 5));
    try testing.expectEqual(false, probe.done);
    try testing.expectEqual(null, probe.err);
    try testing.expectEqual(1, bc.cdp.browser.http_client.intercepted);

    try sendOn(&ctx, 6, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000001" });
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    try sendOn(&ctx, 7, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
}

test "cdp.Fetch: fulfillRequest ends the request at the session that fulfills it" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");
    try sendOn(&ctx, 3, "SID-B", "Fetch.fulfillRequest", .{
        .requestId = "INT-0000000001",
        .responseCode = 200,
        .body = "ZnVsZmlsbGVk", // "fulfilled"
    });
    try probe.tickUntilSettled(bc);
    try testing.expectEqualSlices(u8, "fulfilled", probe.body.items);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\
    );
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: a session that disables Fetch hands its paused request to the next session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");

    try sendOn(&ctx, 3, "SID-B", "Fetch.disable", no_params);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    try testing.expectEqual(false, probe.done);

    // No session is left after SID-A: the request goes on.
    try sendOn(&ctx, 4, "SID-A", "Fetch.disable", no_params);
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: a session that detaches hands its paused request to the next session" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");

    try ctx.processMessage(.{ .id = 3, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-B" } });
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 3));
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );

    try sendOn(&ctx, 4, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

// The messages sent on `session_id` from the `from`-th one on, one line each:
// the method, or "reply" with the id.
fn sentOnSince(ctx: *testing.TestContext, session_id: []const u8, from: usize) ![]const u8 {
    try ctx.read();
    var out: std.ArrayList(u8) = .empty;
    for (ctx.received.items[from..]) |message| {
        const session = message.object.get("sessionId") orelse continue;
        if (!std.mem.eql(u8, session.string, session_id)) continue;
        if (message.object.get("method")) |method| {
            try out.print(testing.arena_allocator, "{s}\n", .{method.string});
        } else {
            try out.print(testing.arena_allocator, "reply {d}\n", .{message.object.get("id").?.integer});
        }
    }
    return out.items;
}

// Chrome: a session that detaches while a redirect is paused at it gets
// nothing more, while the request goes on for the sessions left.
test "cdp.Fetch: a session that detaches while a redirect is paused at it gets no event of the redirected request" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Network.enable", no_params);
    try sendOn(&ctx, 2, "SID-B", "Network.enable", no_params);
    try sendOn(&ctx, 3, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr/redirect", .requestStage = "Response" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr/redirect");
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001 302
        \\
    );

    try ctx.read();
    const detach_sent = ctx.received.items.len;
    try ctx.processMessage(.{ .id = 4, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-B" } });
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 4));
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);

    try std.testing.expectEqualStrings("", try sentOnSince(&ctx, "SID-B", detach_sent));
    try std.testing.expectEqualStrings(
        \\Network.requestWillBeSent
        \\Network.responseReceived
        \\Network.loadingFinished
        \\
    , try sentOnSince(&ctx, "SID-A", detach_sent));
}

test "cdp.Fetch: enabling Fetch again keeps a session's place, and it never sees a request twice" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var first: ResponseStageProbe = .{};
    defer first.deinit();
    try startUntilPausedOrSettled(&first, bc, "http://127.0.0.1:9582/xhr");
    try sendOn(&ctx, 3, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000001" });
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    // New patterns while the request is at SID-A: SID-B already passed it on.
    try sendOn(&ctx, 4, "SID-B", "Fetch.enable", .{ .patterns = .{ .{ .urlPattern = "*/xhr" }, .{ .urlPattern = "*/json" } } });
    try sendOn(&ctx, 5, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try first.tickUntilSettled(bc);
    try testing.expect(first.done);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );

    // Disabling and enabling again doesn't move it either, as in Chrome.
    try sendOn(&ctx, 6, "SID-B", "Fetch.disable", no_params);
    try sendOn(&ctx, 7, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    var second: ResponseStageProbe = .{};
    defer second.deinit();
    try startUntilPausedOrSettled(&second, bc, "http://127.0.0.1:9582/xhr");
    try sendOn(&ctx, 8, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000003" });
    try sendOn(&ctx, 9, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000004" });
    try second.tickUntilSettled(bc);
    try testing.expect(second.done);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\SID-B requestPaused INT-0000000003
        \\SID-A requestPaused INT-0000000004
        \\
    );
}

test "cdp.Fetch: the response stage pauses at each session in turn, the first attached first" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr", .requestStage = "Response" }} });
    try sendOn(&ctx, 2, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr", .requestStage = "Response" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");
    try sendOn(&ctx, 3, "SID-A", "Fetch.continueResponse", .{ .requestId = "INT-0000000001" });
    try expectFetchEvents(&ctx,
        \\SID-A requestPaused INT-0000000001 200
        \\SID-B requestPaused INT-0000000002 200
        \\
    );
    try testing.expectEqual(false, probe.done);

    try sendOn(&ctx, 4, "SID-B", "Fetch.continueResponse", .{ .requestId = "INT-0000000002" });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: an auth challenge goes only to the first attached session that handles auth" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*" }}, .handleAuthRequests = true });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*" }}, .handleAuthRequests = true });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr/401");
    try sendOn(&ctx, 3, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000001" });
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    try sendOn(&ctx, 4, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try tickUntilPausedOrSettled(&probe, bc, 0);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\SID-A authRequired INT-0000000003
        \\
    );

    try sendOn(&ctx, 5, "SID-A", "Fetch.continueWithAuth", .{
        .requestId = "INT-0000000003",
        .authChallengeResponse = .{ .response = "CancelAuth" },
    });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqual(401, probe.status);
    try testing.expectEqual(1, sentEventCount(&ctx, "Fetch.authRequired"));
}

test "cdp.Fetch: a session that disables Fetch declines the auth challenge it holds" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*" }}, .handleAuthRequests = true });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*" }}, .handleAuthRequests = true });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr/401");
    try sendOn(&ctx, 3, "SID-B", "Fetch.continueRequest", .{ .requestId = "INT-0000000001" });
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    try sendOn(&ctx, 4, "SID-A", "Fetch.continueRequest", .{ .requestId = "INT-0000000002" });
    try tickUntilPausedOrSettled(&probe, bc, 0);

    // Like Chrome, the challenge doesn't move to SID-B: it gets the Default
    // answer, which delivers the 401.
    try sendOn(&ctx, 5, "SID-A", "Fetch.disable", no_params);
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqual(401, probe.status);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\SID-A authRequired INT-0000000003
        \\
    );
}

test "cdp.Fetch: closing the page cancels a paused request instead of handing it on" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");

    try ctx.processMessage(.{ .id = 3, .method = "Target.closeTarget", .params = .{ .targetId = "TID-FS-0000000" } });
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 3));
    for (0..5) |_| {
        _ = try bc.cdp.browser.http_client.tick(20);
    }
    try testing.expectEqual(false, probe.done);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\
    );
}

// A tab whose primary session SID-A has Fetch off. Browser session BSID-1
// attaches SID-1, then SID-2, and with `outside` the root attaches SID-3
// after them. Each intercepts the response of */xhr.
fn browserScopeSessions(ctx: *testing.TestContext, outside: bool) !*CDP.BrowserContext {
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-FS", .session_id = "SID-A", .target_id = "TID-FS-0000000".* });
    try ctx.processMessage(.{ .id = 1, .method = "Target.attachToBrowserTarget" });
    try ctx.processMessage(.{ .id = 2, .method = "Target.attachToTarget", .sessionId = "BSID-1", .params = .{ .targetId = "TID-FS-0000000" } });
    try ctx.expectSentResult(.{ .sessionId = "SID-1" }, .{ .id = 2, .session_id = "BSID-1" });
    try ctx.processMessage(.{ .id = 3, .method = "Target.attachToTarget", .sessionId = "BSID-1", .params = .{ .targetId = "TID-FS-0000000" } });
    try ctx.expectSentResult(.{ .sessionId = "SID-2" }, .{ .id = 3, .session_id = "BSID-1" });
    if (outside) {
        try ctx.processMessage(.{ .id = 4, .method = "Target.attachToTarget", .params = .{ .targetId = "TID-FS-0000000" } });
        try ctx.expectSentResult(.{ .sessionId = "SID-3" }, .{ .id = 4 });
    }
    const sessions: []const []const u8 = if (outside) &.{ "SID-1", "SID-2", "SID-3" } else &.{ "SID-1", "SID-2" };
    for (sessions, 10..) |session_id, cmd_id| {
        try sendOn(ctx, @intCast(cmd_id), session_id, "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr", .requestStage = "Response" }} });
    }
    return bc;
}

// Chrome: a browser session's detach ends every session attached through it.
// A response paused at SID-1 moves on as if SID-1 had continued it, but to no
// other session of that browser session: SID-2 is going too.
test "cdp.Fetch: a browser session's detach hands a paused request to none of its sessions" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try browserScopeSessions(&ctx, false);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");
    try ctx.processMessage(.{ .id = 20, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-1" } });
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 20));
    try expectFetchEvents(&ctx,
        \\SID-1 requestPaused INT-0000000001 200
        \\
    );

    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

// The same, with SID-3 on the root intercepting too: as in Chrome, the
// response moves past SID-2 to SID-3.
test "cdp.Fetch: a browser session's detach hands a paused request to a session outside it" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try browserScopeSessions(&ctx, true);

    var probe: ResponseStageProbe = .{};
    defer probe.deinit();
    try startUntilPausedOrSettled(&probe, bc, "http://127.0.0.1:9582/xhr");
    try ctx.processMessage(.{ .id = 20, .method = "Target.detachFromTarget", .params = .{ .sessionId = "BSID-1" } });
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 20));
    try expectFetchEvents(&ctx,
        \\SID-1 requestPaused INT-0000000001 200
        \\SID-3 requestPaused INT-0000000002 200
        \\
    );
    try testing.expectEqual(false, probe.done);

    try sendOn(&ctx, 21, "SID-3", "Fetch.continueResponse", .{ .requestId = "INT-0000000002" });
    try probe.tickUntilSettled(bc);
    try testing.expect(probe.done);
    try testing.expectEqualSlices(u8, repeat("1234567890", 10), probe.body.items);
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

// A request the page waits for synchronously: a parser-blocking script or a
// sync XHR. While it waits, only the commands a sync wait admits run. The
// session that paused the request lets it go with Fetch.disable or
// Target.detachFromTarget, its socket still open. Like Chrome, the request
// then moves on and the page proceeds.

// Like a client answering Fetch.requestPaused: once a request pauses, queues
// `msgs` on the inbox. The page is inside its sync wait by then.
fn AnswerOnPause(comptime Msgs: type) type {
    return struct {
        ctx: *testing.TestContext,
        msgs: Msgs,
        sent: bool = false,

        fn onIntercept(raw: *anyopaque, intercept: *const Notification.RequestIntercept) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.sent or !intercept.wait_for_interception.*) return;
            self.sent = true;
            inline for (self.msgs) |msg| {
                try self.ctx.queueMessage(msg);
            }
        }
    };
}

// Loads a page whose parser-blocking script pauses at a session, which then
// gets `msgs`. A sync wait that never lets the script go gives up after 1 s.
// Returns whether the script ran.
fn loadPausedScript(ctx: *testing.TestContext, bc: *CDP.BrowserContext, msgs: anytype) !bool {
    var answer: AnswerOnPause(@TypeOf(msgs)) = .{ .ctx = ctx, .msgs = msgs };
    try bc.notification.register(.http_request_intercept, &answer, @TypeOf(answer).onIntercept);
    defer bc.notification.unregister(.http_request_intercept, &answer);

    const page = try bc.session.createPage();
    try page.navigate("http://127.0.0.1:9582/src/browser/tests/cdp/sync_script.html", .{});
    var runner = bc.session.runner(.{});
    _ = try runner.waitForFrameResult(page.frame_id, 1000, .{});
    try testing.expect(answer.sent);

    const frame = page.frame() orelse return error.FrameNotLoaded;
    var ls: js.Local.Scope = undefined;
    frame.js.localScope(&ls);
    defer ls.deinit();
    return (try ls.local.exec("window.syncScriptRan === true", null)).toBool();
}

test "cdp.Fetch: Fetch.disable lets a paused parser-blocking script run" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/sync_script.js" }} });

    try testing.expectEqual(true, try loadPausedScript(&ctx, bc, .{
        .{ .id = 2, .method = "Fetch.disable", .sessionId = "SID-B" },
    }));
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 2));
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\
    );
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: Target.detachFromTarget lets a paused parser-blocking script run" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/sync_script.js" }} });

    try testing.expectEqual(true, try loadPausedScript(&ctx, bc, .{
        .{ .id = 2, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-B" } },
    }));
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = "SID-B" }, .{});
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 2));
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

// Playwright's CDPSession.detach() sends Runtime.runIfWaitingForDebugger on
// the session and waits for its answer before Target.detachFromTarget. Like
// Chrome, the page's wait doesn't hold that answer back.
test "cdp.Fetch: Runtime.runIfWaitingForDebugger is answered while a paused script waits" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/sync_script.js" }} });

    try testing.expectEqual(true, try loadPausedScript(&ctx, bc, .{
        .{ .id = 2, .method = "Runtime.runIfWaitingForDebugger", .sessionId = "SID-B" },
        .{ .id = 3, .method = "Fetch.continueRequest", .sessionId = "SID-B", .params = .{ .requestId = "INT-0000000001" } },
    }));
    try ctx.read();
    var answered: [2]?usize = .{ null, null };
    for (ctx.received.items, 0..) |message, i| {
        const reply_id = message.object.get("id") orelse continue;
        if (reply_id.integer == 2) answered[0] = i;
        if (reply_id.integer == 3) answered[1] = i;
    }
    try testing.expect(answered[0] != null and answered[1] != null and answered[0].? < answered[1].?);
}

// As in Chrome, the script then pauses at the next session that intercepts it.
fn expectScriptMovesOn(let_go: anytype) !void {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try twoSessions(&ctx);
    try sendOn(&ctx, 1, "SID-A", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/sync_script.js" }} });
    try sendOn(&ctx, 2, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/sync_script.js" }} });

    try testing.expectEqual(true, try loadPausedScript(&ctx, bc, .{
        let_go,
        .{ .id = 4, .method = "Fetch.continueRequest", .sessionId = "SID-A", .params = .{ .requestId = "INT-0000000002" } },
    }));
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 3));
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 4));
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\SID-A requestPaused INT-0000000002
        \\
    );
    try testing.expectEqual(0, bc.cdp.browser.http_client.intercepted);
}

test "cdp.Fetch: a parser-blocking script released by Fetch.disable pauses at the next session" {
    try expectScriptMovesOn(.{ .id = 3, .method = "Fetch.disable", .sessionId = "SID-B" });
}

test "cdp.Fetch: a parser-blocking script released by a detach pauses at the next session" {
    try expectScriptMovesOn(.{ .id = 3, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-B" } });
}

// The session detaches inside its own Runtime.evaluate, whose sync XHR it
// paused. As in Chrome, the XHR completes and the evaluate gets no reply: its
// session is gone.
test "cdp.Fetch: a detach inside the session's own Runtime.evaluate lets its sync XHR complete" {
    var ctx = try testing.context();
    defer ctx.deinit();
    const bc = try ctx.loadBrowserContext(.{ .id = "BID-FS", .session_id = "SID-A", .target_id = "TID-FS-0000000".*, .url = "hi.html" });
    _ = try bc.attachSession(try testing.firstTarget(bc), ctx.client(), "SID-B", null);
    try sendOn(&ctx, 1, "SID-B", "Fetch.enable", .{ .patterns = .{.{ .urlPattern = "*/xhr" }} });

    // Nothing drains the inbox before the XHR's sync wait does.
    try ctx.queueMessage(.{ .id = 3, .method = "Target.detachFromTarget", .params = .{ .sessionId = "SID-B" } });
    const client = &bc.cdp.browser.http_client;
    client.setWaitDeadline(lp.datetime.milliTimestamp(.boot) + 1000);
    defer client.setWaitDeadline(null);
    try ctx.processMessage(.{ .id = 2, .method = "Runtime.evaluate", .sessionId = "SID-B", .params = .{
        .expression =
        \\ window.syncStatus = 'pending';
        \\ const x = new XMLHttpRequest();
        \\ x.open('GET', 'http://127.0.0.1:9582/xhr', false);
        \\ try { x.send(); window.syncStatus = x.status; } catch (e) { window.syncStatus = e.name; }
        ,
    } });

    const frame = (try testing.firstTarget(bc)).mainFrame() orelse unreachable;
    var ls: js.Local.Scope = undefined;
    frame.js.localScope(&ls);
    defer ls.deinit();
    try testing.expectEqual("200", try (try ls.local.exec("String(window.syncStatus)", null)).toStringSlice());
    try ctx.expectSentEvent("Target.detachedFromTarget", .{ .sessionId = "SID-B" }, .{});
    try std.testing.expectEqualStrings("ok", try replyOutcome(&ctx, 3));
    try testing.expectError(error.NoReply, replyOutcome(&ctx, 2));
    try expectFetchEvents(&ctx,
        \\SID-B requestPaused INT-0000000001
        \\
    );
}
