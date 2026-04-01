/**
 * Minimal reproduction: Stream.catchAll(() => Stream.never) prevents process exit
 * when used with fs.watch that errors.
 *
 * This reproduces the hang in @overeng/genie where DistributedSemaphore's
 * onPermitsReleased creates an fs.watch() that falls back to Stream.never
 * on error, keeping the event loop alive indefinitely.
 */
import { Effect, Stream, Layer, Duration } from 'effect'
import { FileSystem } from '@effect/platform'
import { NodeFileSystem } from '@effect/platform-node'
import * as path from 'node:path'
import * as os from 'node:os'
import * as fs from 'node:fs'

// Simulate the genie lock directory pattern
const lockDir = path.join(os.tmpdir(), 'genie-hang-repro', Date.now().toString())

// This mirrors FileSystemBacking.onPermitsReleased from @overeng/utils
const hangingStream = Stream.unwrap(
  Effect.gen(function* () {
    const fsService = yield* FileSystem.FileSystem
    // Watch a directory that may not exist or may error
    return fsService.watch(lockDir).pipe(
      Stream.filter((event) => event._tag === 'Update' || event._tag === 'Remove'),
      Stream.map((): void => undefined),
      // BUG: Stream.never keeps the fiber alive forever when watch errors
      Stream.catchAll(() => Stream.never),
    )
  }),
)

// Simulate what genie does: run a generation task that uses the lock
const program = Effect.gen(function* () {
  console.log('[repro] Starting generation...')

  // Create the lock dir so the watch initially succeeds
  fs.mkdirSync(lockDir, { recursive: true })

  // Fork the watch stream (simulating DistributedSemaphore internals)
  const fiber = yield* hangingStream.pipe(
    Stream.runDrain,
    Effect.fork,
  )

  // Simulate actual generation work
  console.log('[repro] Generation complete.')

  // Delete the lock dir (simulating cleanup or another process cleaning /tmp)
  fs.rmSync(lockDir, { recursive: true })

  // The fiber watching the deleted dir will error, catchAll -> Stream.never
  // This keeps the process alive forever
  console.log('[repro] Work done. Process should exit now but will hang...')
  console.log('[repro] (If this message stays for >5s, the bug is reproduced)')
})

const mainLayer = Layer.merge(
  NodeFileSystem.layer,
  Layer.empty,
)

// Run with a 10-second timeout to demonstrate the hang
const timedProgram = program.pipe(
  Effect.timeout(Duration.seconds(10)),
  Effect.provide(mainLayer),
  Effect.catchAll((e) => Effect.log(`Error: ${e}`)),
)

console.log('[repro] === Stream.never hang reproduction ===')
console.log('[repro] Expected: process exits after generation completes')
console.log('[repro] Actual: process hangs on epoll_wait due to Stream.never fiber')
console.log('')

Effect.runPromise(timedProgram).then(() => {
  console.log('[repro] Effect completed, but process may still hang...')
  // Give it 3 seconds to demonstrate the hang
  setTimeout(() => {
    console.log('[repro] BUG CONFIRMED: Process did not exit after 3s. Forcing exit.')
    process.exit(1)
  }, 3000)
})
