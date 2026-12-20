// Races another process for the state migration lock. Run as:
//   bun test/fixtures/lock-contender.ts <home> <root> [barrier]
// It calls acquireMigrationLock(migrationPaths(home, root)) and prints "won"
// or "lost". A winner holds the lock for 300 ms before releasing it, so a
// loser that arrives in that window sees the lock taken and backs off.
//
// With a barrier folder, a takeover of a lock naming a dead pid pauses in
// beforeTakeover until both contenders have written a file there, so both
// read the dead lock before either takes it over.
import { readdirSync, writeFileSync } from "fs"
import { join } from "path"
import { acquireMigrationLock, migrationPaths, releaseMigrationLock } from "../../src/state-dir"

const [home, root, barrier] = process.argv.slice(2)
if (!home || !root) {
  console.error("usage: lock-contender.ts <home> <root> [barrier]")
  process.exit(2)
}

const paths = migrationPaths(home, root)
if (
  acquireMigrationLock(paths, process.pid, {
    beforeTakeover: () => {
      if (!barrier) return
      writeFileSync(join(barrier, String(process.pid)), `${process.pid}\n`)
      const deadline = Date.now() + 5_000
      while (Date.now() < deadline && readdirSync(barrier).length < 2) {
        Bun.sleepSync(10)
      }
    },
  })
) {
  console.log("won")
  await new Promise((resolve) => setTimeout(resolve, 300))
  releaseMigrationLock(paths)
} else {
  console.log("lost")
}