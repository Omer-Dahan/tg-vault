<div align="center">

<br>

### tgvault
**Encrypted, content-addressed Telegram media archive and restore tool**<br>
Archive outgoing media from a Telegram chat into passphrase-encrypted 64 MiB chunks in another channel, with crash-safe checkpoints, daily traffic quotas, and restore from any reader account.

<br>

<a href="#-quick-start"><img src="https://img.shields.io/badge/🚀_Quick_Start-06B6D4?style=for-the-badge&logoColor=white" alt="Quick Start"></a>
<a href="#-features"><img src="https://img.shields.io/badge/✨_Features-D98324?style=for-the-badge&logoColor=white" alt="Features"></a>
<a href="#-architecture"><img src="https://img.shields.io/badge/🧠_Architecture-0D1117?style=for-the-badge&logoColor=white" alt="Architecture"></a>
<a href="#️-deploying-to-the-server"><img src="https://img.shields.io/badge/⚙️_Deploy-22C55E?style=for-the-badge&logoColor=white" alt="Deploy"></a>

<br><br>

![Python](https://img.shields.io/badge/Python-%3E%3D3.11-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-API_%2B_SSE-009688?style=flat-square&logo=fastapi&logoColor=white)
![Next.js](https://img.shields.io/badge/Next.js-16.4.6-000000?style=flat-square&logo=nextdotjs&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-WAL_Index-003B57?style=flat-square&logo=sqlite&logoColor=white)

</div>

---

## 📑 Table of Contents

<table>
<tr>
<td valign="top" width="33%">

**Getting Started**
- [✨ Features](#-features)
- [🧠 Architecture](#-architecture)
- [🚀 Quick Start](#-quick-start)
- [🎮 Interactive Workflow](#-interactive-workflow)

</td>
<td valign="top" width="33%">

**Operations**
- [⚙️ Deploying to the Server](#️-deploying-to-the-server)
- [🧱 Project Structure](#-project-structure)
- [🔧 Configuration Matrix](#-configuration-matrix)

</td>
<td valign="top" width="33%">

**Reference**
- [💡 Design Decisions / Reliability](#-design-decisions--reliability)
- [⚠️ Known Limitations](#️-known-limitations)
- [📜 Credits & Ownership](#-credits--ownership)

</td>
</tr>
</table>

---

## ✨ Features

<table>
<tr>
<td width="33%" valign="top">

### 🔐 Passphrase-Keyed Crypto
Derives a 32-byte master key via Argon2id (`t=4`, `256 MiB`, `p=4`) and encrypts 256 KiB frames with AES-256-GCM (`crypto.py`).

</td>
<td width="33%" valign="top">

### 🧩 Content-Addressed Chunks
Splits files at pinned 64 MiB boundaries (`chunker.py`), deduplicating identical chunks in `chunk_store` with `pending_uploads` orphan recovery.

</td>
<td width="33%" valign="top">

### 📦 Sealed Manifests
Publishes `manifest.bin` every 50 archived files and at job end (`manifest.py`) with an AES-256-GCM encrypted body and clear KDF header.

</td>
</tr>
<tr>
<td width="33%" valign="top">

### 🔄 Resumable Checkpoints
Splits message IDs into 200-ID `job_ranges` rows with 30-minute lease heartbeats (`archive.py`), skipping already-indexed and duplicate items.

</td>
<td width="33%" valign="top">

### 🛡️ Traffic & Quota Guards
Enforces configurable daily byte/message caps, allowed run windows, message-level pacing, and FloodWait backoff (`limits.py`, `telethon_io.py`).

</td>
<td width="33%" valign="top">

### 🪪 Account-Independent Restore
Restores or sample-verifies (`restore.py`) using any Telegram session with read access to the index and storage channels, without the local DB.

</td>
</tr>
<tr>
<td width="33%" valign="top">

### 🌐 Single-Port Web UI
Serves a Next.js Hebrew RTL control panel (`web/`) and FastAPI SSE backend (`api.py`) on port 8200 with bearer token auth.

</td>
<td width="33%" valign="top">

### 🎬 Ranged On-the-Fly Playback
Streams decrypted byte ranges in 4 MiB windows (`streaming.py`) directly from storage chunks via expiring tickets without writing plaintext to disk.

</td>
<td width="33%" valign="top">

### 🙈 End-to-End Name Stripping
Drops original source filenames in DB, manifests, logs, UI, and restored output (`store.py`, `restore.py`), numbering items `1..N` instead.

</td>
</tr>
</table>

---

## 🧠 Architecture

`tgvault` separates its core archive, crypto, storage, and restore engine (`src/tgvault/`) behind `Transport` and `LoginClient` protocols so `telethon_io.py` is the only module touching live Telegram MTProto connections. The FastAPI app (`api.py`) wraps the same checkpointing engine with pause/resume/stop controls, Server-Sent Events (`/api/events`), and static serving of the exported Next.js Hebrew RTL control UI (`web/out/`).

```
CLI / Web UI -> api.py / cli.py -> archive.py (job_ranges + memfd_create scratch)
                                      |
                                      +-> telethon_io.py (paced RPCs + parallel_download.py)
                                      +-> store.py + crypto.py (64 MiB chunks -> 256 KiB AES-GCM frames)
                                      +-> manifest.py (sealed manifest.bin -> index_channel every 50 files)
```

---

## 🚀 Quick Start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Optional: build the static web UI served by `tgvault serve`
cd web && npm ci && npm run build && cd ..

# Run the offline unit and API test suite
python -m pytest -q

# Set Telegram API credentials (from https://my.telegram.org)
export TGVAULT_API_ID=123456
export TGVAULT_API_HASH=your_api_hash
export TGVAULT_PASSPHRASE="a strong passphrase with 15+ characters"

# Initialize, archive, verify, and restore
python -m tgvault init --db tgvault.db --target-channel -1001111111111 --index-channel -1002222222222 --passphrase-env TGVAULT_PASSPHRASE
python -m tgvault archive --db tgvault.db --source-chat -1003333333333 --min-id 1 --max-id 1000 --session myacct --passphrase-env TGVAULT_PASSPHRASE
python -m tgvault manifest --db tgvault.db --out manifest.json
python -m tgvault verify --manifest manifest.json --session myacct --sample 10 --passphrase-env TGVAULT_PASSPHRASE
python -m tgvault restore --index-channel -1002222222222 --session reader_acct --out restored/ --passphrase-env TGVAULT_PASSPHRASE
```

---

## 🎮 Interactive Workflow

**CLI subcommands (`python -m tgvault`):**

- `init`: Creates `tgvault.db`, enforces passphrase strength, derives the Argon2id master key, and pins `target_channel`, `index_channel`, and `vault_format="2"`.
- `scan`: Scans `[--min-id, --max-id]` in `--source-chat` and prints `out=True` vs `out=False` counts and byte totals.
- `archive`: Claims 200-ID ranges, verifies the first 3 archived files (`VERIFY_FIRST_FILES = 3`) from storage, and publishes a sealed manifest every 50 archived files (`MIRROR_INTERVAL = 50`).
- `manifest`: Exports a plaintext format-1 JSON manifest from the local SQLite database (`--out` or stdout).
- `status`: Prints job states, range status counts, and whether `tgvault upgrade` is needed.
- `upgrade`: Moves legacy vaults to Argon2id (`t=4, m=262144, p=4`), re-uploads hash-named chunks under keyed tags, publishes a sealed manifest, and deletes legacy plaintext manifests.
- `restore`: Reads the latest manifest from `--index-channel` or a local `--manifest` file, downloads and decrypts chunks via `.part` temp files, and renames each file to `1..N` only after SHA-256 verification.
- `verify`: Downloads a random sample of `--sample` chunks (default `10`) and verifies decryption and SHA-256 integrity.
- `serve`: Starts FastAPI + static UI (`web/out/`) on `0.0.0.0:8200` and prints `http://<lan_ip>:8200/?token=<token>`.

**Web Control UI & Restore Drill:**

When `tgvault serve --approve` is running, the browser stores the URL `?token=` in `sessionStorage` and drives initialization (`/api/init`), unlock (`/api/unlock`), 3-step Telegram login (`/api/login/{start,code,password}` saving `StringSession` files to `~/.tgvault/sessions/<name>.session`), range preview (`/api/range/preview`), job lifecycle (`/api/job/{start,pause,resume,stop}`), live SSE telemetry (`/api/events`), settings (`GET/PUT /api/settings`), log tail (`/api/log`), and the numbered media library (`/api/files`, `/api/play/{ticket}`, `/api/download/{ticket}`). Periodically test disaster recovery by signing in with a separate read-only Telegram session and running `tgvault restore --index-channel <id> --session <reader> --out restored/`.

---

## ⚙️ Deploying to the Server

```bash
# 1. Build the static frontend once (if serving UI)
cd web && npm ci && npm run build && cd ..

# 2. Place credentials in telegram.env next to the DB (loaded automatically, gitignored)
# TGVAULT_API_ID=...
# TGVAULT_API_HASH=...
# TGVAULT_SESSION=myacct
# TGVAULT_TOKEN=long-random-bearer-token
# TGVAULT_PASSPHRASE_ENV=TGVAULT_PASSPHRASE

# 3. Start the server (omit --approve for read-only mode)
TGVAULT_PASSPHRASE="..." .venv/bin/python -m tgvault serve \
  --db /path/to/tgvault.db \
  --host 0.0.0.0 \
  --port 8200 \
  --approve
```

Without `--approve`, `/api/job/start`, `/api/job/resume`, and `/api/login/*` return HTTP `403`. No systemd unit or Dockerfile is bundled in the repository; run `tgvault serve` behind an SSH tunnel or TLS reverse proxy when accessing it across untrusted networks.

---

## 🧱 Project Structure

```
src/tgvault/
  cli.py                 # 9 CLI subcommands and telegram.env loader
  crypto.py              # Argon2id KDF, HKDF-SHA256 subkeys, AES-256-GCM chunk framing
  chunker.py             # Fixed 64 MiB file chunking and streamed SHA-256
  store.py               # SQLite WAL schema, content-addressed chunk_store, orphan lookup
  manifest.py            # Format-1 JSON and Format-2 sealed AES-GCM manifest mirror
  archive.py             # Resumable 200-ID range engine, memfd scratch, quarantine, reconnect
  verify.py              # Post-upload verification of the first 3 files per run
  restore.py             # Account-independent .part restore and random chunk verify
  upgrade.py             # Legacy vault migration (KDF raise, opaque chunk tags, sealed manifest)
  limits.py              # Persistent Settings, daily byte/message caps, run window, FloodPolicy
  telethon_io.py         # TelethonTransport, SavedSessionPool, _PacedSender, _QuotaConnection
  parallel_download.py   # Concurrent 4-worker segment downloader for files > 4 MiB
  login.py               # 3-step phone/code/2FA wizard writing ~/.tgvault/sessions/*.session
  dialogs.py             # On-demand chat/channel cache persisted to ~/.tgvault/dialogs.json
  catalog.py             # File listing and AES-GCM encrypted local thumbnail cache
  streaming.py           # Byte-range frame decryption in 4 MiB playback windows
  api.py                 # FastAPI server, JobManager, SSE /api/events, expiring media tickets
  oplog.py               # Rotating file logger (tgvault.log, 1 MB x 3 backups)
web/                     # Next.js 16 + React 19 + Tailwind CSS 4 Hebrew RTL static frontend
tests/                   # Pytest suite using fake transports (no live Telegram network calls)
```

---

## 🔧 Configuration Matrix

**Environment Variables & `telegram.env`** (`src/tgvault/cli.py`, `src/tgvault/telethon_io.py`):

| Variable | Group | What it does | Default |
|---|---|---|---|
| `TGVAULT_API_ID` | Telegram | Telegram API integer ID required for live `telethon_io` calls | `None` (required live) |
| `TGVAULT_API_HASH` | Telegram | Telegram API hash required for live `telethon_io` calls | `None` (required live) |
| `TGVAULT_SESSION` | Session | Saved session name under `~/.tgvault/sessions/<name>.session` | Auto if single session |
| `TGVAULT_TOKEN` | API Auth | Bearer token required by `/api/*` and `/?token=` in `serve` | Random 24-byte URL-safe |
| `TGVAULT_PASSPHRASE_ENV` | Vault | Name of env var holding passphrase for `serve` auto-unlock | `None` (unlock via UI) |

**Persistent Vault Settings** (`src/tgvault/limits.py`, `src/tgvault/api_requests.py`, stored in SQLite `meta` under `settings.*`):

| Variable | Group | What it does | Default |
|---|---|---|---|
| `delay_min_s` | Pacing | Minimum random delay (seconds) between non-transfer RPCs (`0.5..120`) | `3.0` |
| `delay_max_s` | Pacing | Maximum random delay (seconds) between non-transfer RPCs (`0.5..120`) | `8.0` |
| `bytes_per_day` | Quota | Daily download cap and daily upload cap in bytes (`1 GiB..200 GiB`) | `21474836480` (20 GiB) |
| `messages_per_day` | Quota | Daily outgoing message cap (`50..20000`) | `2000` |
| `window_enabled` | Schedule | Restricts Telegram traffic to `[window_start, window_end)` (`limits.py`; `PUT /api/settings` defaults omitted field to `False`) | `True` (`False` if omitted in PUT) |
| `window_start` | Schedule | Local start time (`HH:MM`) for allowed traffic | `"01:00"` |
| `window_end` | Schedule | Local end time (`HH:MM`) for allowed traffic | `"08:00"` |
| `flood_wait_max_s` | Flood | Max FloodWait seconds slept inline before scheduling a wait (`10..3600`) | `300` |
| `media_types` | Selection | Comma-separated / list of kinds: `photo`, `video`, `audio`, `voice`, `document` | `"photo,video"` |

---

## 💡 Design Decisions / Reliability

- **Key Derivation & Storage (`crypto.py`, `store.py`, `manifest.py`)**: A new vault generates a 16-byte random salt and derives the 32-byte master key with Argon2id (`t=4`, `m=262144` KiB, `p=4`). The passphrase is never saved; `store.py` stores the salt, KDF params, `kdf_check` (`HMAC-SHA256(master_key, b"tgvault")`), and optional `kdf_wrapped` (AES-256-GCM wrapped master key on upgraded vaults). Per-chunk keys use `HKDF-SHA256(master_key, salt=b"tgvault-chunk-v1", info=sha256(plaintext))` with 256 KiB AES-256-GCM frames, deterministic 12-byte frame index nonces, and chunk `content_hash` as AAD. Chunk messages are uploaded as `<tag>.bin` using a 32-hex keyed HMAC tag (`chunk_tag`).
- **Threat Model - What IS Protected**: File contents, original filenames, exact file sizes, file/chunk SHA-256 hashes, chunk-to-file mappings, and the storage channel ID (inside sealed `manifest.bin` envelopes). Anyone with read access to Telegram channels alone cannot decrypt chunks or link format-2 chunk tags to known files without the passphrase.
- **Threat Model - What is NOT Protected**:
  - **Channel/Account Deletion**: Telegram or a channel admin can delete the storage or index channels; keep offline manifest exports and a secondary reader account.
  - **Traffic & Shape Metadata**: Telegram and channel observers still see upload timestamps, uploader account, chunk count, ~64 MiB chunk sizes (plus smaller tail chunks), total uploaded volume, and `manifest.bin` size growth and KDF salt/parameters.
  - **Local Host Compromise**: While unlocked, `app.state.master_key` resides in RAM; `~/.tgvault/sessions/*.session` holds live Telegram `StringSession` tokens; `tgvault.db` stores `source_chat`, `source_msg_id`, `sha256`, `media_kind`, `original_date`, dimensions/duration, and `usage_daily`; `~/.tgvault/dialogs.json` (mode `0600`) caches chat titles; and `tgvault manifest --out` writes **unencrypted JSON**.
  - **Plain HTTP Server & Passphrase Loss**: `tgvault serve` binds plain HTTP (`0.0.0.0:8200`) with bearer auth in `/?token=`; traffic on an untrusted LAN is unencrypted without TLS. A lost passphrase cannot be recovered, and legacy format-1 vaults retain plaintext chunk hashes and manifests until `tgvault upgrade` runs.

---

## ⚠️ Known Limitations

- **Linux-only active archiving (`memfd_create`)**: `archive.py` stages active source downloads in `os.memfd_create("tgvault-source")`, which is Linux-specific.
- **Outgoing media only & 100k scan cap**: `archive.py` and `cli.py` only archive messages with `out=True` matching `media_types`, and `message_range.py` caps a single job/preview scan span at `100,000` message IDs (`MAX_SCAN_SPAN`).
- **Single daily quota overshoot**: `limits.py` permits at most one file per day to finish over `bytes_per_day` if it starts while remaining daily budget is positive, then pauses until midnight/window reset.
- **Plaintext CLI manifest export**: `tgvault manifest` writes an unencrypted format-1 JSON file; protect or delete local copies after verification.
- **Hebrew-only web UI**: `web/app/layout.tsx` and `api.py` error messages are written in Hebrew RTL.

---

## 📜 Credits & Ownership

No distribution terms file is currently included in this repository (`pyproject.toml` declares no SPDX identifier yet). All source code, tests, and documentation belong to the repository owner.
