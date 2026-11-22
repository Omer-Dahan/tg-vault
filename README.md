# tgvault

Archive Telegram media into encrypted, content-addressed chunks stored in
another Telegram channel, so the archive survives even if the uploading
account gets banned.

## Install

```
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Requires Python 3.11+. Tests run with `python -m pytest -q`.

## The three commands that matter

### `tgvault archive`

Pulls `out=True` documents out of a source chat and uploads them, chunked
and encrypted, into the target channel, recording progress in a local index
database so a killed run can resume without re-sending anything:

```
python -m tgvault archive \
  --db tgvault.db \
  --source-chat <chat_id> \
  --min-id <first_message_id> \
  --max-id <last_message_id> \
  --passphrase-env TGVAULT_PASSPHRASE
```

Run `tgvault init` first to create the index database and pick the target
and index channels. `init` refuses a passphrase shorter than 15 characters,
one with fewer than 8 distinct characters, one where a single character makes
up more than a third of it, and one containing a common run such as
`password`, `qwerty` or `123456`. A few unrelated words pass.

Archive jobs publish a sealed manifest (`manifest.bin`) to the index channel
every 50 indexed files and again at the end of the run. Only the Argon2id salt
and parameters are readable. File names, sizes, hashes, chunk message IDs and
the storage channel ID are AES-256-GCM encrypted under a key derived from your
passphrase. You can also export a local copy with
`tgvault manifest --out manifest.json`. That copy is plaintext JSON, so keep
it off Telegram and anywhere else you would not keep the file list.

### `tgvault restore`

On a fresh machine, sign in with any Telegram account that can read both
the index and chunk-storage channels. The restore command finds the latest
manifest and checks your passphrase against its verifier before downloading
any chunks. It does not need the original machine's database.

```bash
tgvault restore --index-channel <index_channel_id> \
  --session <reader_session> --out restored/
```

Use `--manifest manifest.json` in place of `--index-channel` to restore from
a local manifest copy.

`restore` also opens the plaintext manifests that older versions published,
so an older vault keeps restoring before and after it is upgraded.

If an older manifest lacks a verifier, export a fresh one with
`tgvault manifest --out manifest.json` from the original database if it
contains a verifier. For a vault whose database also lacks a verifier,
preserve the original index and archive, use the previous version's restore
command with the original passphrase, and archive the recovered files into a
new vault.

Each file is written to a `.part` path first and only renamed into place
once its reassembled plaintext's sha256 matches the manifest, so a killed
`tgvault restore` run never leaves a half-written file at the final name.

### `tgvault verify`

A cheap health check: re-downloads a random sample of chunks (not the whole
archive) and confirms each still decrypts and hashes correctly.

```python
checked = asyncio.run(restore.verify(manifest, transport, master_key, sample_size=100))
```

Run this periodically so a silently corrupted or deleted chunk is caught
long before you actually need to restore.

### `tgvault upgrade`

Vaults created before sealed manifests keep working as they are: they unlock
with their own stored KDF parameters, archive, and restore. Until you upgrade,
though, their chunk messages are named and captioned with each chunk's
plaintext SHA-256, and their index channel holds plaintext manifests.
`tgvault status` tells you when a vault needs this. Then run:

```
python -m tgvault upgrade --db tgvault.db --session <session> \
  --passphrase-env TGVAULT_PASSPHRASE
```

The upgrade:

1. Moves the passphrase onto the current Argon2id parameters (256 MiB, 4
   passes) with a fresh salt. Existing chunks are keyed off the old master
   key, so that key is wrapped rather than replaced.
2. Downloads each hash-named chunk, checks that it still decrypts, sends it
   again under its keyed tag and deletes the original. This re-uploads the
   whole archive once and counts against your daily quota. If it stops, run it
   again and it picks up where it left off.
3. Publishes a sealed manifest and deletes the plaintext ones from the index
   channel.

If the current passphrase fails the strength check, the upgrade refuses to
start. Pass a new one with `--new-passphrase-env NAME`. The old passphrase
stops working once the upgrade has run.

## What Telegram can still see

Anyone who can read the channels, Telegram included, sees exactly this:

- **Storage channel:** one document per unique chunk. Each document has a
  32-character hex name and caption: a keyed tag that cannot be linked to the
  chunk's contents without the passphrase. Anyone can see each document's size
  (about the chunk size, 64 MiB, except the last chunk of a file), the upload
  time and the account that sent it. From those, the number of chunks and the
  rough total volume can be worked out.
- **Index channel:** documents named `manifest.bin` with the caption
  `tgvault-manifest`, their size (which grows with the number of files), their
  upload time and sender, and inside each one the Argon2id salt and parameters
  (plus the wrapped master key on an upgraded vault).
- **Not visible:** file names, file sizes, file or chunk hashes, which chunks
  make up which file, the storage channel's ID, and the file contents.

Chunks are deduplicated, so the same file archived twice adds no new
documents. Someone watching the channel can see that nothing new was uploaded,
but not which file it was.

## Threat model

- Chunk contents are AES-256-GCM encrypted with a key derived from your
  passphrase via Argon2id; the plaintext is never visible to Telegram or to
  the account that uploaded it.
- The passphrase is the only secret: anyone who has it and read access to
  the chunks' channel can restore everything, so treat it like a master
  password, not like the Telegram account's own credentials.
- File names, sizes and hashes are hidden. Chunk counts, chunk sizes and
  upload times are not (see above).
- It does **not** protect against the target channel being deleted or
  Telegram wiping the account that owns it — keep the manifest and index
  channel backed up somewhere outside Telegram.
- Each passphrase guess costs one Argon2id run at 256 MiB, and obviously
  weak passphrases are refused. A reused passphrase is still only as safe as
  the weakest place it was used, and a lost passphrase cannot be recovered.
- It does **not** protect data in transit or at rest on your own machine
  during archive/restore — the plaintext briefly exists on disk (as a
  `.part` file) and in memory on whichever machine runs the command.

## Restore drill

Losing the account that ran `tgvault archive` should never mean losing the
archive. Periodically prove that by actually restoring with a second
account:

1. Log in with a *different* Telegram account/session that only has read
   access to the target and index channels — not the one that archived.
2. Run `tgvault restore --index-channel` into a scratch directory and compare
   SHA-256 for every restored file against the manifest.
3. To sample-check chunk health, save a local copy of the manifest and run
   `tgvault verify --manifest manifest.json`.
4. If anything fails, treat it as an incident: the whole point of a
   separate uploading account and passphrase-derived keys is that restore
   works even when the original account is gone, so a failure here means
   the archive itself — not just one account — is broken.

`tests/test_e2e.py` runs exactly this drill end to end (archive under one
fake session, restore under a different one, compare sha256 for every
file) so it's checked on every `python -m pytest -q` run, not just when a
real account gets banned.
