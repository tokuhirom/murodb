# MuroDB

<p align="center">
  <img src="docs-site/src/assets/murodb-logo.svg" alt="MuroDB logo" width="760">
</p>

Embedded SQL database written in Rust.

> [!WARNING]
> **This project is no longer maintained and will be archived.**
> The repository will be made read-only. No further updates, bug fixes, or security patches will be provided, and issues and pull requests will not be accepted.
> Please do not use MuroDB for new projects. Feel free to fork this repository if you wish to continue its development.

## Why Try MuroDB

- SQL-first workflow: create tables, insert rows, query immediately from CLI.
- Safe-by-default storage: encrypted pages + WAL crash recovery.
- Single-process simplicity: embed locally, no server setup required.
- Built-in full-text search: bigram index + relevance scoring.

## Status

MuroDB is no longer under active development (see the archive notice above).

Current core capabilities:

- Storage engine with WAL-based durability
- Pluggable at-rest mode: `aes256-gcm-siv` (default) or explicit `off` (plaintext)
- Practical SQL subset for local application use

## Install

```bash
cargo install --path .
```

## Two-Minute Run

```bash
# 1) Create a database and table (password prompt appears in encrypted mode)
murodb mydb.db --create -e "CREATE TABLE notes (id BIGINT PRIMARY KEY, title VARCHAR, body TEXT)"

# 2) Insert rows
murodb mydb.db -e "INSERT INTO notes (id, title, body) VALUES
  (1, 'first', 'hello murodb'),
  (2, 'todo', 'ship docs')"

# 3) Query rows
murodb mydb.db -e "SELECT id, title FROM notes ORDER BY id"

# 4) Open REPL
murodb mydb.db
```

If you need plaintext mode, opt in explicitly:

```bash
murodb mydb_plain.db --create --encryption off -e "CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR)"
```

## Documentation

The detailed manual and internals docs are in `docs-site/`.

- Published docs: https://tokuhirom.github.io/murodb/
- Book source: `docs-site/src/`
- Build locally:

```bash
mdbook build docs-site
```

Recommended reading order:

- `docs-site/src/getting-started/first-session.md`
- `docs-site/src/getting-started/quick-start.md`
- `docs-site/src/user-guide/sql-reference.md`
- `docs-site/src/user-guide/full-text-search.md`
- `docs-site/src/user-guide/recovery.md`

Internals deep dive:

- `docs-site/src/internals/reading-guide.md`
- `docs-site/src/internals/files-and-locking.md`
- `docs-site/src/internals/btree.md`
- `docs-site/src/internals/query-planning.md`
- `docs-site/src/internals/cryptography.md`
- `docs-site/src/internals/wal.md`

## API Notes

- `Database::prepare(sql)` creates a reusable prepared statement with positional `?` parameters.
- `Database::execute_prepared(stmt, params)` executes prepared read/write SQL safely with bound values.
- `Database::query_prepared(stmt, params)` executes prepared read-only SQL (shared lock).
- `Database::execute_params(sql, params)` / `Database::query_params(sql, params)` are one-shot convenience wrappers.
- `Database::execute(sql)` / `Database::query(sql)` remain available for literal SQL; `?` in these paths is rejected to prevent accidental unbound execution.
- `Database::backup(path)` creates a consistent snapshot of the database to a file.
- CLI auto-routes read-only SQL to the read path; inside explicit transactions it always uses execute semantics.

## Limitations

- Rows with values exceeding ~4,073 bytes automatically use overflow pages. Keys must fit inline (max ~4,071 bytes).
- See [Limits Reference](https://tokuhirom.github.io/murodb/user-guide/limits.html) for full details on data type ranges, column counts, and other limits.

## Repository Layout

- `src/` - database implementation
- `tests/` - integration and regression tests
- `docs-site/` - user and internals documentation (mdBook)
- `specs/tla/` - TLA+ specs for crash/recovery protocol

## License

MIT. See `LICENSE`.
