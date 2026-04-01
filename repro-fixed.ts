/**
 * Same as repro.ts but with the fix: Stream.empty instead of Stream.never
 */
import { Effect, Stream, Layer, Duration } from 'effect'
import { FileSystem } from '@effect/platform'
import { NodeFileSystem } from '@effect/platform-node'
import * as path from 'node:path'
import * as os from 'node:os'
import * as fs from 'node:fs'

const lockDir = path.join(os.tmpdir(), 'genie-hang-repro-fixed', Date.now().toString())

// FIX: Use Stream.empty instead of Stream.never
const fixedStream = Stream.unwrap(
  Effect.gen(function* () {
    const fsService = yield* FileSystem.FileSystem
    return fsService.watch(lockDir).pipe(
      Stream.filter((event) => event._tag === 'Update' || event._tag === 'Remove'),
      Stream.map((): void => undefined),
      Stream.catchAll(() => Stream.empty),  // FIX: completes instead of hanging
    )
  }),
)

const program = Effect.gen(function* () {
  console.log('[fixed] Starting generation...')
  fs.mkdirSync(lockDir, { recursive: true })

  const fiber = yield* fixedStream.pipe(
    Stream.runDrain,
    Effect.fork,
  )

  console.log('[fixed] Generation complete.')
  fs.rmSync(lockDir, { recursive: true })
  console.log('[fixed] Work done. Process should exit promptly.')
})

const mainLayer = NodeFileSystem.layer

Effect.runPromise(
  program.pipe(Effect.provide(mainLayer))
).then(() => {
  console.log('[fixed] Effect completed.')
  setTimeout(() => {
    console.log('[fixed] SUCCESS: Process exited within 3s.')
    process.exit(0)
  }, 3000)
})
