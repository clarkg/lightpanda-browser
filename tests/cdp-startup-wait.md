# Explicit blank target startup wait

Browser-level `Target.setAutoAttach` with `waitForDebuggerOnStart: true`
pauses navigation on newly created explicit `about:blank` targets. The
attached event reports `waitingForDebugger: true`. Debugger setup and
`Runtime.evaluate` continue to work while the target waits.

## Navigation and lifetime

Both `Page.navigate` and page-initiated navigation, such as
`location.assign()`, wait for `Runtime.runIfWaitingForDebugger` on that
target. Before resume, neither path requests or commits the new document.
`Page.navigate` has no response until resume or cancellation. Evaluation
that queues a JavaScript navigation still returns immediately.

The wait belongs to the page. The runner skips its navigation queue and
continues processing other pages. Resume changes that page to running;
repeated resume cannot replay navigation. The queue owns the URL, referrer,
and navigation options until it runs or is canceled. A deferred command
keeps its originating CDP session so an auxiliary session receives its own
response.

A later browser navigation replaces the queued navigation and answers the
older command with `net::ERR_ABORTED`. A queued browser navigation takes
precedence over page-initiated navigation. Without a browser navigation,
repeated `location.assign()` calls retain the last destination. Closing a
target cancels its queued navigation before detaching its sessions. After destruction,
repeated `Target.closeTarget` calls report an unknown target without repeating
cleanup or navigation.

Changing `waitForDebuggerOnStart` affects future targets. It neither resumes
waiting targets nor pauses running targets. Disabling auto-attach releases
existing waits; detaching a session alone does not. A later attachment can
resume the waiting target. These transitions match local Chrome 158 CDP
comparisons.

## Scope

The contract concerns an explicit blank target. In the same Chrome
comparison, an initially nonblank explicit target fetched its document and
ran its first script before resume. Such targets retain their existing
behavior. This implementation does not suspend arbitrary JavaScript or
claim startup waiting for every target-creation path.

## Verification

Use the repository's supported Zig toolchain and cached V8 libraries.

```sh
make download-v8
make test F="cdp.target: startup wait"
make test F="cdp.target"
make test
make fmt
```

At the regression-only base `a38047a`, the original focused tests pass 2 of 6.
The four failures cover the waiting flag and premature navigation through
untouched `Page.navigate`, evaluated `Page.navigate`, and JavaScript. All six
pass with the runtime implementation.

The tests inspect document requests, command replies, navigation events,
and the current document before resume. A runner tick allows queued work
to run without a timing-dependent sleep. After resume, the fixture's first
script checks that debugger-installed setup ran first. Lifecycle tests
cover independent targets, repeated resume and close, replacement, command
session ownership, mode changes, detach, and initially nonblank targets.
All fixtures use local documents and make no external requests.

The completed implementation passes 13 of 13 startup tests, 48 of 48 target
tests, and 2620 of 2620 full-suite tests, with 8 skipped. Formatting passes.
Live CDP comparisons match Chrome for both navigation paths with waiting
on and off. With waiting enabled, both browsers make zero document requests
before resume and exactly one afterward. Resuming a second target twice
leaves the first waiting; closing the first then makes no request for it.
