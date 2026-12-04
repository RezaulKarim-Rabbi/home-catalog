# Home Catalog

A minimal, single-user file catalog for the homelab: one Rust daemon that
indexes a folder, finds byte-verified duplicates, and serves a small web UI
for browsing and searching it. No account, no cloud, no sync — the catalog
is a portable SQLite file that stays searchable when the drive is offline.

Inspired by the design of [Spacedrive](https://github.com/spacedriveapp/spacedrive)
(a virtual distributed filesystem in Rust), but deliberately much smaller:
no multi-device sync, no networking layer, no extensions. A minimal
Spacedrive-inspired homelab tool, not a Spacedrive clone.

## Features

- **Indexing** — recursive walk of a source folder into SQLite, with FTS5
  full-text search over file names. Re-indexing prunes entries that are no
  longer on disk.
- **Content identity** — every file gets a BLAKE3 full hash plus a sampled
  hash, so duplicates are found by content, not by name.
- **Duplicates** — duplicate groups are verified byte-for-byte, with the
  wasted space per group. Nothing is ever deleted automatically.
- **Watcher** — optional live watch of a source with reconciliation every
  30 seconds.
- **Safe operations** — rename/move/delete go through
  validate → preview → execute, with re-validation at dispatch.
- **Snapshots** — immutable, generation-numbered snapshots with a manifest
  (file list + BLAKE3 hashes) you can export.
- **Web UI** — dependency-free, dark explorer UI served by the daemon:
  browse by folder, search, duplicates, snapshots, job status. No CDN,
  no JavaScript framework.
- **JSON-RPC API** — the CLI and the web UI call the same endpoints, so
  anything the UI can do is scriptable.

## Quickstart

Requires a stable Rust toolchain (`cargo`).

```sh
cargo run --release -- --db catalog.db add-source /mnt/data/photos
cargo run --release -- --db catalog.db index 1
cargo run --release -- --db catalog.db serve
```

Then open <http://127.0.0.1:8787/>.

Useful commands:

```sh
home-catalogd --db catalog.db status        # entries and jobs
home-catalogd --db catalog.db search <query>
home-catalogd --db catalog.db duplicates
home-catalogd --db catalog.db snapshot 1    # immutable snapshot of source 1
home-catalogd --db catalog.db list-snapshots
home-catalogd --db catalog.db watch 1       # live watch + 30s reconciliation
```

The daemon binds `127.0.0.1:8787` by default. Override with:

```sh
HOME_CATALOG_BIND=0.0.0.0:8787 home-catalogd --db catalog.db serve
```

Bind it to a private interface only (localhost, or your Tailscale IP) — the
UI has no authentication.

## Architecture

One binary, one database:

- **Daemon** — Tokio + Axum. Owns the library model, indexing, jobs and
  snapshots. Serves the web UI and a JSON-RPC endpoint (`POST /rpc`).
- **Storage** — a single SQLite database (`catalog.db` by default) with
  FTS5 search. Portable: copy the file and the catalog moves with it.
- **Identity** — BLAKE3 full hash for exact identity, sampled hash for
  fast candidate matching, full-byte comparison to confirm duplicates.
- **Clients** — the CLI and the web UI are thin callers of the same
  JSON-RPC operation set.

## JSON-RPC methods

All methods are read-only except where noted. `POST /rpc` with
`{"jsonrpc": "2.0", "id": 1, "method": "<name>", "params": {...}}`.

- `status` — entry and job counts
- `search` — legacy name/path search
- `search_entries` — paginated rich search (name, size, hash)
- `entries` — files directly in a folder (`dir`, `source_id`, `limit`, `offset`)
- `dirs` — immediate child folders with file counts
- `entry` — full detail for one file, including its duplicate-group members
- `sources` — registered source folders
- `jobs` — index jobs and their progress
- `snapshots` — snapshot generations
- `duplicates` — duplicate hashes with counts
- `duplicate_groups` — duplicate groups with member paths, sizes and wasted space

## What it is not

- Not a backup tool (it catalogs; it does not copy your files).
- Not a sync tool (no second device, no cloud).
- Not multi-user (single user, no auth — keep it on localhost or a
  private network).
- Not a media manager (no thumbnails, no transcoding, no AI tagging).

## License

MIT — see [LICENSE](LICENSE).
