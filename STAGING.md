# Build the staging browser

This branch adds six CDP fixes to upstream `main` at [`6a15a2d10`](https://github.com/lightpanda-io/browser/commit/6a15a2d10f4b02e463e40056f914344bda8174c4). The first four were merged onto `a7e2699e5`. The last two brought in `6a15a2d10`, whose only change after `a7e2699e5` is CI caching in `.github/actions/install/action.yml`. It is an experimental browser build.

| Fix | Upstream PR | Merged here |
| --- | --- | --- |
| Site-opened popups are CDP page targets | [#4995](https://github.com/lightpanda-io/browser/pull/4995) | `b88dccf63` |
| Explicitly created blank tabs wait for `Runtime.runIfWaitingForDebugger` before their first navigation | [#4996](https://github.com/lightpanda-io/browser/pull/4996) has the regression tests. The runtime fix is in this branch only, in `bf5e36c83` and `8807f22a2` | `a38047a24`, `bf5e36c83`, `8807f22a2` |
| `Target.getTargetInfo` with no `targetId` describes the session's own page | [#5026](https://github.com/lightpanda-io/browser/pull/5026) | `eca300023` |
| Each `Target.attachToBrowserTarget` opens its own browser session | [#5028](https://github.com/lightpanda-io/browser/pull/5028) | `6a74e39f5` |
| A session that detaches or disables Fetch releases the requests it paused, so the page does not hang | [#5031](https://github.com/lightpanda-io/browser/pull/5031) | `5134574ad` |
| When a page's primary session detaches, the oldest remaining session becomes primary and keeps control of the page | [#5033](https://github.com/lightpanda-io/browser/pull/5033) | `c095c2a6b` |

Clone this fork and record the revision you intend to run.

```sh
git clone --branch staging/interactive-booking-v1 https://github.com/clarkg/lightpanda-browser.git
cd lightpanda-browser
git rev-parse HEAD
```

Install the Zig version in `build.zig.zon` and the [build prerequisites](README.md#prerequisites). Build the release binary from the checkout. The repository's existing Dockerfile clones upstream during its build.

```sh
make download-v8
make build
./zig-out/bin/lightpanda version
make test
```

The version output includes the short commit ID. Start a disposable browser on loopback for a local CDP client.

```sh
./zig-out/bin/lightpanda serve --host 127.0.0.1 --port 9222
```

Use a separate process for each guest. The browser service still needs isolation, network controls and a session lifetime policy before it can accept traffic from other users.

## Tested behavior

For an explicit `about:blank` target, browser-level auto-attach can hold the first navigation until `Runtime.runIfWaitingForDebugger` resumes that target. Debugger evaluation on the initial blank document remains available. The regression tests cover independent targets and navigation cancellation.

Site-opened popup targets can be discovered and driven by a CDP client. The popup still shares its owner's native page lifetime. Replacing the opener document can close it. Popup discovery and startup waiting for an explicitly created tab cover different browser behaviors.

`Target.getTargetInfo` sent on a page session with no `targetId` returns that page, not the browser target. A client can hold several browser sessions on one connection. Each `Target.attachToBrowserTarget` returns a new session ID, and `Target.detachFromTarget` with that ID closes only that session.

A client can drop a connection's sessions and reconnect. A request paused by `Fetch` continues when the session that paused it detaches or sends `Fetch.disable`, as in Chrome. `Target.closeTarget` still cancels it. When the first session attached to a page detaches, the page's other sessions can still navigate it and query its DOM.
