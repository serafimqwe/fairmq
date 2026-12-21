# Contributing to FairMQ

Thanks for your interest in FairMQ! This guide covers how to set up the
repo, run the tests, and send a pull request. Everyone taking part is
expected to follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Repo setup

You need Node 22+, pnpm (the version pinned in `package.json`, via
`corepack enable`), and Docker for the tests.

```bash
git clone https://github.com/serafimqwe/fairmq.git
cd fairmq
pnpm install
pnpm typecheck
pnpm test    # starts a Valkey via Testcontainers: needs Docker
pnpm lua     # builds and checks src/lua/ and regenerates src/generated/scripts.ts
pnpm build   # fails if the generated file is stale
```

The tests start a throwaway Valkey through Testcontainers, so Docker must be
running. To run the examples, start a Valkey yourself:

```bash
docker run -d --rm -p 6379:6379 valkey/valkey:8-alpine
pnpm example examples/01-fair-groups.ts
```

### Lint and format

```bash
pnpm format   # oxfmt for TS, JSON and Markdown; StyLua for src/lua/
pnpm lint     # oxlint (type-aware) and selene for the Lua scripts
```

oxlint uses [Cloudflare's shared preset](https://github.com/cloudflare/oxlint-config)
plus a few rules of our own in `oxlint.config.ts`. selene has no npm package:
install it with `brew install selene` or `cargo install selene`. It lints
the assembled scripts, so it sees what Valkey runs.

### Security scans

CI also runs two scanners, which you can run locally if they're installed:

```bash
pnpm sast         # Opengrep: rules in .opengrep/ plus the community rules
pnpm audit:deps   # osv-scanner on pnpm-lock.yaml
```

`.opengrep/valkey-scripts.yml` holds the rules for the Lua scripts: no
keyspace-wide or admin commands, keys built from the queue prefix, bounded
ranges. To skip an advisory that doesn't apply, add it to
`osv-scanner.toml` with a reason and an `ignoreUntil` date.

### Comments

Names say what the code does. A comment says **why**, and only when the code
can't: a constraint, a trade-off, a non-obvious invariant. Keep it to one
line, two at most; when a comment explains _what_, rename instead.

- JSDoc on the public API is the API reference: say what the caller needs, briefly.
- Open work goes in an issue, not in a `TODO`.
- Mark a line you must not commit with `@nocommit`; lint fails on it.

`pnpm lint` enforces the length (`tools/check-comments.ts`) and the markers.

## Where things live

| Path             | What                                                                                   |
| ---------------- | -------------------------------------------------------------------------------------- |
| `src/`           | The library: `queue.ts` (client), `worker.ts` (worker loop), `budget.ts`, `batcher.ts` |
| `src/lua/`       | One Lua script per queue operation; shared functions in `src/lua/lib/`                 |
| `src/generated/` | Built from `src/lua/` by `pnpm lua`; never edit by hand                                |
| `tests/`         | Tests against a real Valkey                                                            |
| `examples/`      | Runnable examples, each one demonstrating a single behavior                            |
| `bench/`         | The benchmark, its own workspace package (`pnpm bench`, see `bench/README.md`)         |
| `docs/`          | The guides and the documentation site                                                  |

### Changing a Lua script

Each operation is one atomic Lua script. The scripts are `.lua` files in
`src/lua/`, one per command, with the shared functions in `src/lua/lib/`.
Each one's header declares its arguments by name (`--- @arg id`), and the TS
builds ARGV from that same declaration: swapping the position of two
arguments does not compile.

After editing `src/lua/`, run `pnpm lua`: it parses each script as Lua 5.1
and rejects any global that is not part of the Valkey API, any argument that
is undeclared or never read, and `ARGV` read by position, then regenerates
`src/generated/scripts.ts`. Commit both. `loadGroupedScripts(redis)` does
`SCRIPT LOAD` of all of them at startup, so a script the server rejects
fails there and not on the first item. Details and the key model in
[`src/lua/README.md`](src/lua/README.md).

If a change alters the key layout in Valkey (a new key, a field that means
something else), say so in the pull request. A deploy then needs the queue
drained first, and the release notes must say it.

## Pull request guidelines

- Branch from `next` and open the pull request against `next`, the
  integration branch. `next` is released to `main` with a merge commit.
- **New feature:** open an issue first so we can agree on the API before
  you write it. Add tests.
- **Bug fix:** reference the issue in the title (`fix: ... (fix #123)`),
  describe the bug, and add a test that fails without the fix.
- **Typos and comments:** bundle several into one pull request.
- Stylistic refactors are usually declined. A refactor is welcome when it
  makes the code faster or a fix or feature simpler, sent as its own pull
  request.
- Many small commits are fine: pull requests are squash-merged.
- `pnpm typecheck`, `pnpm lint`, `pnpm format:check`, `pnpm build` and
  `pnpm test` must pass. CI runs the same checks.

### Commit messages and PR titles

We use [Conventional Commits](https://www.conventionalcommits.org), in
English. The PR title becomes the squash commit, and releases and the
changelog are generated from it:

```
feat: add pause(group, until)
fix: keep the subgroup order when a lease expires (fix #42)
docs: document the Memorystore fallback
```

`feat` bumps the minor version, `fix` the patch, and `feat!:` or a
`BREAKING CHANGE:` footer marks a breaking change. Write code comments and
docs in English too.

### Think before adding a dependency or an option

FairMQ's only runtime dependency is `ioredis`, as a peer. A new runtime
dependency needs a strong reason. Before adding an option, check whether the
problem can be solved with a better default or with the options that
already exist.

## AI-assisted contributions

AI tools are welcome, with two rules (adapted from
[Vite](https://github.com/vitejs/vite/blob/main/CONTRIBUTING.md#ai-policy)):

1. **Write in your own words.** Issues, comments and PR descriptions
   should reflect your own understanding.
2. **Understand what you submit.** Only send changes you can explain.

Pull requests that don't follow these may be closed.

## Releases

Maintainers release through release-please: merging its release pull request
tags the version and publishes it to npm. Don't change the version in
`package.json` in your pull request.

## Reporting a security issue

Don't open a public issue. Use **Security → Report a vulnerability** on the
GitHub repo to report it privately.
