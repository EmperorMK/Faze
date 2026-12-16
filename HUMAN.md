# faze, explained for humans

The architecture without the vocabulary. ARCHITECTURE.md is the precise
version, written for engineers; this page says the same things the way
you'd explain them to a friend. Nothing here is marketing, and where
the implementation currently falls short of the design, ARCHITECTURE.md
says so in its known-limitations list.

## What faze is

faze is a small database engine: an app hands it facts ("remember
this"), and faze keeps them safe, finds them again instantly, and
never quietly loses or invents one. It's written from scratch in Rust
(it began life in Go; the changelog tells that story), small enough to
read in an afternoon or two, and its whole personality is speed with
honesty.

## How a save works

- **The receipt is written first.** Before faze touches its main
  storage, it writes the change to a log on disk (the "write-ahead
  log") and waits for the disk to confirm. Only then does it say
  "saved". If the machine loses power a millisecond later, the receipt
  still exists, so the change survives.
- **A crowd of savers shares one trip to disk.** When several things
  save at once, faze groups their receipts into a single disk sync
  instead of queuing one trip per saver.
- **New data starts in a pocket notebook.** Fresh changes land in a
  small in-memory notebook that's very fast to write. When it fills,
  faze copies it out as an immutable, sorted file on disk and tidies
  older files together in the background. Newest always wins: if the
  same key was saved twice, the later save is the one you read back.
- **Huge values live in their own drawer.** When an app saves
  something very large, faze writes the bytes once into a separate
  append-only file and keeps only a tiny pointer in its notebook and
  index. Rewriting a big record no longer means pushing megabytes
  through memory and the index; reading it back takes one extra step.

## How a read works

- **It checks the freshest place first.** The pocket notebook, then
  the newest files, then older ones, and the first answer found wins.
- **It skips files that can't possibly hold your answer.** Every file
  carries a "definitely not in here" list (a bloom filter), so a
  lookup doesn't waste time opening files that were never involved.
  That's a big part of why reads are fast.

## When things go wrong

- **A half-written log gets cut off, not guessed at.** On startup,
  faze replays its log up to the last entry that passes its integrity
  check and throws away only the torn-off tail. What you get after a
  crash is always a clean prefix of what was confirmed, never a mix.
- **A damaged file never lies.** If a stored file fails its checksum,
  faze reports an error when you touch it instead of pretending the
  data was never there. A quiet wrong answer is the worst thing a
  database can do.
- **You can give it a checkup anytime.** `faze verify` inspects every
  file, offline: the index, the checksums, the log, even stray files a
  crash left behind.

## Housekeeping

- **Adding one thing doesn't mean rewriting everything.** For apps
  that keep a running record (a chat session, an event feed), faze has
  "streams": each message is its own small entry and the app's current
  state is one little note beside them. Before, an app that saved its
  whole history every turn paid for the whole history every turn.
- **Old data gets swept on a schedule.** Streams keep a recent window
  by default (200 entries per stream, 30 days of age) and retire the
  rest themselves; ordinary saved data can have its own age rules too.
  Nothing quietly piles up forever in the background.
- **Leftovers from a crash get cleaned up.** Files that a killed
  process left half-written are found and removed the next time the
  database opens, and empty files are deleted instead of being carried
  around.
- **The dataset lives on disk, not in RAM.** In the published
  comparison, faze loaded five million keys about three times faster
  than an in-memory engine while using under a quarter of the memory,
  because the data sits in sorted files on disk and only a small cache
  stays in RAM. The README shows the full table, including where faze
  loses.

## Safety and extras

- **Locked drawers.** With encryption turned on, every file on disk is
  sealed (AES-256-GCM) under your master key, which itself never
  touches disk. Open the database without the right key and it refuses
  loudly rather than serving scrambled data. The key is stretched
  with a deliberately slow derivation (600,000 rounds of hashing
  under a random salt), so guessing a passphrase from a stolen file
  is expensive; a proper random key is still best.
- **Several writers can work without colliding.** A transaction is a
  group of changes that all land together or not at all, and if two
  writers try to change the same thing at the same moment, one gets a
  clean "conflict" error instead of a mangled result.
- **Time travel is built in.** A snapshot is a consistent view of the
  data taken mid-traffic: other apps keep writing while you read the
  world as it was.
- **Backups are a directory.** `faze backup` writes a consistent copy
  of the store into a directory, staged beside the destination and
  swapped in only when complete, so a failed backup never damages the
  previous one; `faze restore` opens it as a new database and refuses
  to overwrite a directory that already holds something. Backups
  carry the encryption state of whatever they came from.
- **One landlord per address.** Only one process can hold a data
  directory at a time, so two copies of your app can't fight over the
  same files.
- **It speaks more than one language.** Besides the Rust library, faze
  offers a redis-compatible door over TCP (handy as a debugging
  console with `redis-cli`), an MCP door over stdio for tools and
  agents, a C interface for languages like Go and Python, and a typed
  query layer that turns declared schemas into fast, bounded lookups
  instead of scanning everything.

## If you remember only three things

1. A save is confirmed only after the disk has it, so crashes don't
   eat confirmed work.
2. faze would rather tell you about a problem than paper over it:
   corruption, conflicts and wrong keys are loud errors, not quiet
   wrong answers.
3. The busy cases are cheap by design: per-entry streams, big values
   in their own drawer, automatic cleanup, and a small memory
   footprint because the data lives on disk.
