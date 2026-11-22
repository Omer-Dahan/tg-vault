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
and index channels. Archive jobs publish a compact JSON snapshot to the
index channel every 50 indexed files and again at the end of the run.
The snapshot contains the file and chunk hashes, chunk message IDs, and
the Argon2id salt and parameters. You can also export a local copy with
`tgvault manifest --out manifest.json`.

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

## Threat model

- Chunk contents are AES-256-GCM encrypted with a key derived from your
  passphrase via Argon2id; the plaintext is never visible to Telegram or to
  the account that uploaded it.
- The passphrase is the only secret: anyone who has it and read access to
  the chunks' channel can restore everything, so treat it like a master
  password, not like the Telegram account's own credentials.
- It does **not** hide metadata: file names, sizes, chunk counts, and the
  target channel itself are visible to anyone with access to that channel.
- It does **not** protect against the target channel being deleted or
  Telegram wiping the account that owns it — keep the manifest and index
  channel backed up somewhere outside Telegram.
- It does **not** protect against a weak or reused passphrase; there is no
  recovery if the passphrase is lost, and brute-forcing Argon2id, while
  slow, is still possible against a weak one.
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
