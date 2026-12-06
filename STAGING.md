# Build the staging browser

This branch exposes site-opened popups as CDP page targets and implements startup waiting for explicitly created blank tabs. It is an experimental browser build.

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
