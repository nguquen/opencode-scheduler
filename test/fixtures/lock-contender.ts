// Races another process for the state migration lock. Run as:
//   bun test/fixtures/lock-contender.ts <home> <root>
// It calls acquireMigrationLock(migrationPaths(home, root)) and prints "won"
// or "lost". A winner holds the lock for 2 s before releasing it, so a loser
// that arrives in that window sees the lock taken and backs off.
import { acquireMigrationLock, migrationPaths, releaseMigrationLock } from "../../src/state-dir"

const [home, root] = process.argv.slice(2)
if (!home || !root) {
  console.error("usage: lock-contender.ts <home> <root>")
  process.exit(2)
}

const paths = migrationPaths(home, root)
if (acquireMigrationLock(paths)) {
  console.log("won")
  await new Promise((resolve) => setTimeout(resolve, 2000))
  releaseMigrationLock(paths)
} else {
  console.log("lost")
}