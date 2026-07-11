import type { EventRow as SqliteEventRow, NewEventRow as SqliteNewEventRow } from './sqlite/events.js'
import type { EventRow as PgEventRow, NewEventRow as PgNewEventRow } from './pg/events.js'

/**
 * Compile-time guarantee that the SQLite and PostgreSQL `events` tables stay
 * column-identical. If a column is added, removed or retyped in one dialect but
 * not the other, `pnpm typecheck` fails here — never silently at runtime.
 *
 * This file has no runtime output (types only); it exists purely as a guard.
 */

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false

type Expect<T extends true> = T

// eslint-disable-next-line @typescript-eslint/no-unused-vars
type _SelectRowsMatch = Expect<Equal<SqliteEventRow, PgEventRow>>
// eslint-disable-next-line @typescript-eslint/no-unused-vars
type _InsertRowsMatch = Expect<Equal<SqliteNewEventRow, PgNewEventRow>>
