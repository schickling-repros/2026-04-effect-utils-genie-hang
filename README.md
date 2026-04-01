# @overeng/genie hang — Stream.never prevents process exit

When `fs.watch()` errors and the error handler falls back to `Stream.never`, the fiber stays alive forever, preventing the process from exiting. This reproduces the hang in `@overeng/genie`'s `DistributedSemaphore` lock layer.

## Reproduction

```bash
bun install
bun run repro.ts
```

## Expected

Process exits after "Work done" message.

## Actual

Process hangs indefinitely on `epoll_wait`. The `Stream.catchAll(() => Stream.never)` in the file watcher creates an infinite stream that keeps the event loop alive.

After 3 seconds, the repro forces exit with code 1 to confirm the bug.

## Root Cause

In `@overeng/utils/src/node/file-system-backing.ts`, the `onPermitsReleased` function:

```typescript
return fs.watch(keyDir).pipe(
  Stream.filter(...),
  Stream.map(...),
  Stream.catchAll(() => Stream.never),  // BUG: never completes
)
```

When `fs.watch` errors (directory deleted, permissions, etc.), `Stream.never` keeps the fiber alive. In genie's `withTargetLock`, this fiber is forked as part of the `DistributedSemaphore`, and since it never completes, the process cannot exit.

## Fix

Replace `Stream.catchAll(() => Stream.never)` with `Stream.catchAll(() => Stream.empty)` or add proper cleanup/interruption of the watcher fiber.

## Versions

- effect: 3.21.0
- @effect/platform: 0.96.0
- Runtime: Bun 1.2.5
- OS: Linux x86_64 (NixOS)

## Related Issue

https://github.com/overengineeringstudio/effect-utils/issues/234
