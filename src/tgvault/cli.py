"""
cli.py — `python -m tgvault` entry point.

Six subcommands: init, scan, archive, manifest, status. A passphrase is never
accepted as a plain CLI argument (it would land in shell history and `ps`);
it comes from `--passphrase-env <VAR>` or an interactive prompt.

`build_transport` is the one seam between this module and a real Telegram
connection. Tests monkeypatch it to hand back a fake transport so the CLI's
argument parsing, config persistence and dispatch can be exercised without
any network access.
"""
from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import secrets
import socket
import sys
from contextlib import asynccontextmanager, closing
from pathlib import Path
from typing import Any, Iterator

from . import archive as archive_mod
from . import crypto, limits as limits_mod, manifest as manifest_mod, oplog, restore as restore_mod, store
from . import upgrade as upgrade_mod
from .login import SessionBusy, SessionExpired


class CliError(Exception):
    """Raised for user-facing CLI failures (bad config, missing vault, ...)."""


def _resolve_passphrase(args: argparse.Namespace) -> str:
    if args.passphrase_env:
        value = os.environ.get(args.passphrase_env)
        if not value:
            raise CliError(f"environment variable {args.passphrase_env!r} is not set")
        return value
    return getpass.getpass("Passphrase: ")


ENV_FILE_NAME = "telegram.env"


def _env_file_entries(path: Path) -> Iterator[tuple[str, str]]:
    try:
        lines = path.read_text().splitlines()
    except (FileNotFoundError, IsADirectoryError):
        return
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        if key.strip():
            yield key.strip(), value.strip().strip('"').strip("'")


def _load_env_file(path: Path, *, exclude: str | None = None) -> None:
    """Load defaults without overriding the shell environment."""
    for key, value in _env_file_entries(path):
        if key != exclude:
            os.environ.setdefault(key, value)


def _resolve_session(args: argparse.Namespace | None, *, env_files: tuple[Path, ...] = ()) -> str | None:
    """Pick a saved login session without requiring `--session` every run.

    Falls back to `TGVAULT_SESSION` (settable via `telegram.env`) and, failing
    that, to the one saved session on disk if there is exactly one — this is
    what lets `tgvault serve` restart unattended after the first login.
    """
    from . import login as login_mod

    session = getattr(args, "session", None) or os.environ.get("TGVAULT_SESSION")
    if session:
        return session
    if "TGVAULT_SESSION" not in os.environ:
        entries = (entry for path in env_files for entry in _env_file_entries(path))
        session = next((value for key, value in entries if key == "TGVAULT_SESSION"), None)
        if session:
            return session
    sessions_dir = login_mod.SESSIONS_DIR
    if not sessions_dir.is_dir():
        return None
    candidates = sorted(sessions_dir.glob("*.session"))
    if len(candidates) == 1:
        return candidates[0].stem
    if len(candidates) == 0:
        return None
    names = ", ".join(c.stem for c in candidates)
    raise CliError(
        f"multiple saved sessions found ({names}); pass --session <name> or "
        f"set TGVAULT_SESSION in {ENV_FILE_NAME}"
    )


def build_transport(args: argparse.Namespace) -> Any:
    """Build the real Telethon-backed transport from a saved login session.

    Overridden by tests. Callers that need `send_file` (and, for restore, its
    paired `download_media`) bound to the vault's storage channel stash it on
    `args.channel` first; callers archiving/scanning a source chat also stash
    it on `args.source_chat` so `download_media` binds there instead — a
    message downloaded while archiving lives in the source chat, not the
    storage channel. Commands (`scan`) that only ever call `iter_messages`
    leave `args.channel` unset.
    """
    from . import login as login_mod
    from . import telethon_io

    session_name = getattr(args, "session", None)
    if not session_name:
        raise CliError(
            "no transport available: pass --session <name> to use a saved login "
            "session (create one with the login wizard served by `tgvault serve`)"
        )
    session_path = login_mod.SESSIONS_DIR / f"{session_name}.session"
    if not session_path.exists():
        raise CliError(f"no saved session named {session_name!r} at {session_path}")
    channel = getattr(args, "channel", None)
    chat = getattr(args, "source_chat", None)
    settings = None
    if getattr(args, "db", None) is not None:
        with closing(store.connect(args.db)) as conn:
            settings = limits_mod.Settings.load(conn)
    return telethon_io.TelethonTransport.from_session_file(
        str(session_path), channel=channel, chat=chat, settings=settings,
    )


def _kdf_params(conn) -> tuple[bytes, int, int, int]:
    params = store.kdf_params(conn)
    if params is None:
        raise CliError("vault is not initialized; run `tgvault init` first")
    return params


def _master_key(conn, passphrase: str) -> bytes:
    _kdf_params(conn)
    return store.unlock(conn, passphrase)


def _target_channel(conn) -> int:
    value = store.meta_get(conn, "target_channel")
    if value is None:
        raise CliError("vault is not initialized; run `tgvault init` first")
    return int(value)


def cmd_init(args: argparse.Namespace) -> int:
    conn = store.connect(args.db)
    passphrase = _resolve_passphrase(args)
    store.initialize_vault(
        conn, passphrase=passphrase,
        target_channel=args.target_channel, index_channel=args.index_channel,
    )
    print(f"initialized vault at {args.db}")
    return 0


async def _scan(transport, source_chat: int, *, sender_id: int | None,
                 min_id: int | None, max_id: int | None) -> dict[bool, dict[str, int]]:
    breakdown: dict[bool, dict[str, int]] = {
        True: {"count": 0, "bytes": 0},
        False: {"count": 0, "bytes": 0},
    }
    async for message in transport.iter_messages(source_chat, min_id=min_id, max_id=max_id):
        if sender_id is not None and getattr(message, "sender_id", None) != sender_id:
            continue
        out = bool(getattr(message, "out", False))
        breakdown[out]["count"] += 1
        breakdown[out]["bytes"] += int(getattr(message, "file_size", 0) or 0)
    return breakdown


async def _with_transport(transport, operation):
    try:
        return await operation
    finally:
        await store.disconnect_transport(transport)


def _guard_transport(transport, conn) -> None:
    set_quota_check = getattr(transport, "set_quota_check", None)
    if set_quota_check is not None:
        set_quota_check(lambda: limits_mod.require_traffic(conn))


def cmd_scan(args: argparse.Namespace) -> int:
    with closing(store.connect(args.db)) as conn:
        limits_mod.require_traffic(conn)
        transport = build_transport(args)
        _guard_transport(transport, conn)
        breakdown = asyncio.run(_with_transport(transport, _scan(
            transport, args.source_chat, sender_id=args.sender_id,
            min_id=args.min_id, max_id=args.max_id,
        )))
    print(f"out=True:  {breakdown[True]['count']} messages, {breakdown[True]['bytes']} bytes")
    print(f"out=False: {breakdown[False]['count']} messages, {breakdown[False]['bytes']} bytes")
    if args.expect_count is not None and breakdown[True]["count"] != args.expect_count:
        print(
            f"warning: expected {args.expect_count} out=True messages, "
            f"found {breakdown[True]['count']}"
        )
    return 0


def cmd_archive(args: argparse.Namespace) -> int:
    conn = store.connect(args.db)
    passphrase = _resolve_passphrase(args)
    master_key = _master_key(conn, passphrase)
    target_channel = _target_channel(conn)
    args.channel = target_channel
    transport = build_transport(args)
    _guard_transport(transport, conn)

    job_id = args.job_id or archive_mod.create_job(
        conn, source_chat=args.source_chat, target_channel=target_channel
    )
    result = asyncio.run(_with_transport(transport, archive_mod.run_job(
        conn, transport, job_id=job_id, source_chat=args.source_chat,
        target_channel=target_channel, master_key=master_key,
        min_id=args.min_id, max_id=args.max_id, sender_id=args.sender_id,
        settings=limits_mod.Settings.load(conn), reconnect=archive_mod.Reconnect(),
    )))
    print(f"job {job_id} {result['status']}" + (f": {result['reason']}" if result["reason"] else ""))
    waited = getattr(transport, "flood_wait_seconds", 0)
    if waited:
        print(f"זמן המתנה בעקבות הגבלות טלגרם: {waited:g} שניות")
    return 0


def cmd_manifest(args: argparse.Namespace) -> int:
    conn = store.connect(args.db)
    salt, t, m, p = _kdf_params(conn)
    target_channel = _target_channel(conn)
    manifest = manifest_mod.build_manifest(
        conn, kdf_salt=salt, kdf_t=t, kdf_m=m, kdf_p=p,
        chunk_size=store.pinned_chunk_size(conn), frame_size=crypto.FRAME_SIZE,
        target_channel=target_channel,
    )
    data = manifest_mod.serialize_manifest(manifest)
    if args.out:
        with open(args.out, "wb") as f:
            f.write(data)
        print(f"wrote manifest to {args.out}")
    else:
        print(data.decode("utf-8"))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    conn = store.connect(args.db)
    query = "SELECT id, source_chat, target_channel, status, created_at FROM jobs"
    params: tuple = ()
    if args.job_id:
        query += " WHERE id = ?"
        params = (args.job_id,)
    jobs = conn.execute(query, params).fetchall()
    for job in jobs:
        ranges = conn.execute(
            "SELECT status, COUNT(*) AS c FROM job_ranges WHERE job_id = ? GROUP BY status",
            (job["id"],),
        ).fetchall()
        range_summary = ", ".join(f"{r['status']}={r['c']}" for r in ranges) or "no ranges"
        print(f"job {job['id']}: status={job['status']} ranges=[{range_summary}]")
    if not jobs:
        print("no jobs found")
    if store.upgrade_needed(conn):
        print("this vault was created by an older version: run `tgvault upgrade`")
    return 0


def cmd_upgrade(args: argparse.Namespace) -> int:
    conn = store.connect(args.db)
    passphrase = _resolve_passphrase(args)
    master_key = _master_key(conn, passphrase)
    if args.new_passphrase_env:
        new_passphrase = os.environ.get(args.new_passphrase_env)
        if not new_passphrase:
            raise CliError(f"environment variable {args.new_passphrase_env!r} is not set")
    else:
        new_passphrase = passphrase
    # Refuse a weak passphrase before connecting to anything.
    crypto.check_passphrase_strength(new_passphrase)
    if not store.upgrade_needed(conn) and new_passphrase == passphrase:
        print("vault is already current")
        return 0
    args.channel = _target_channel(conn)
    limits_mod.require_traffic(conn)
    transport = build_transport(args)
    _guard_transport(transport, conn)
    result = asyncio.run(_with_transport(transport, upgrade_mod.upgrade_vault(
        conn, transport, master_key, new_passphrase, log=print,
    )))
    print(f"upgraded: kdf={'raised' if result['kdf'] else 'kept'}, "
          f"chunks renamed={result['chunks']}, "
          f"plaintext manifests deleted={result['legacy_manifests']}")
    return 0


def _open_manifest_file(path: str, passphrase: str) -> tuple[dict, bytes]:
    with open(path, "rb") as f:
        return manifest_mod.open_manifest(f.read(), passphrase)


def cmd_restore(args: argparse.Namespace) -> int:
    _load_env_file(Path.cwd() / ENV_FILE_NAME)
    args.session = _resolve_session(args)
    passphrase = _resolve_passphrase(args)
    paths = asyncio.run(_restore(args, passphrase))
    print(f"restored {len(paths)} file(s) to {args.out}")
    return 0


async def _restore(args: argparse.Namespace, passphrase: str) -> list[Path]:
    if args.manifest is None:
        args.channel = args.index_channel
        transport = build_transport(args)
        try:
            manifest, master_key = manifest_mod.open_manifest(
                await manifest_mod.fetch_latest_manifest(transport, args.index_channel), passphrase,
            )
            if hasattr(transport, "set_storage_channel"):
                transport.set_storage_channel(manifest["target_channel"])
                return await restore_mod.restore(manifest, transport, master_key, args.out)
        finally:
            await store.disconnect_transport(transport)
    else:
        manifest, master_key = _open_manifest_file(args.manifest, passphrase)

    args.channel = manifest["target_channel"]
    transport = build_transport(args)
    return await _with_transport(
        transport, restore_mod.restore(manifest, transport, master_key, args.out),
    )


def cmd_verify(args: argparse.Namespace) -> int:
    passphrase = _resolve_passphrase(args)
    manifest, master_key = _open_manifest_file(args.manifest, passphrase)
    args.channel = manifest["target_channel"]
    transport = build_transport(args)
    checked = asyncio.run(_with_transport(
        transport, restore_mod.verify(manifest, transport, master_key, sample_size=args.sample),
    ))
    print(f"verified {checked} chunk(s)")
    return 0


WEB_OUT_DIR = Path(__file__).resolve().parents[2] / "web" / "out"


def _lan_ip() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def cmd_serve(args: argparse.Namespace) -> int:
    from fastapi import HTTPException

    from . import api as api_mod
    from . import dialogs as dialogs_mod
    from . import login as login_mod
    from . import telethon_io

    env_files = tuple(dict.fromkeys((
        Path(args.db).resolve().parent / ENV_FILE_NAME,
        Path.cwd() / ENV_FILE_NAME,
    )))
    # Keep file-based session selection live and preserve shell overrides.
    for path in env_files:
        _load_env_file(path, exclude="TGVAULT_SESSION")

    log_path = oplog.setup_file_log(Path(args.db).resolve().parent / oplog.LOG_FILE_NAME)
    conn = store.connect(args.db)
    token = args.token or os.environ.get("TGVAULT_TOKEN") or secrets.token_urlsafe(24)
    if not args.passphrase_env:
        args.passphrase_env = os.environ.get("TGVAULT_PASSPHRASE_ENV")
    master_key = None
    if args.passphrase_env:
        master_key = _master_key(conn, _resolve_passphrase(args))

    def current_session() -> Path:
        try:
            name = _resolve_session(args, env_files=env_files)
        except CliError as exc:
            raise HTTPException(409, "נמצאו כמה חיבורי טלגרם. יש לבחור אחד באמצעות TGVAULT_SESSION.") from exc
        if name is not None:
            path = login_mod.SESSIONS_DIR / f"{name}.session"
            if path.is_file():
                return path
        raise HTTPException(409, api_mod.NO_SESSION_MESSAGE)

    sessions = telethon_io.SavedSessionPool(conn)

    def transport_factory(chat=None) -> Any:
        session_path = current_session()
        return telethon_io.TelethonTransport.from_session_file(
            str(session_path), channel=_current_target_channel(), chat=chat,
            settings=limits_mod.Settings.load(conn), session_pool=sessions,
        )

    def _current_target_channel() -> int | None:
        value = store.meta_get(conn, "target_channel")
        return int(value) if value is not None else None

    def login_client_factory(session_path: str) -> Any:
        client = telethon_io.TelethonLoginClient(session_path, settings=limits_mod.Settings.load(conn))
        set_quota_check = getattr(client, "set_quota_check", None)
        if set_quota_check is not None:
            set_quota_check(sessions.check_quota)
        return client

    dialogs_cache = dialogs_mod.DialogsCache(transport_factory)

    @asynccontextmanager
    async def telegram_lifespan():
        try:
            async with dialogs_cache.lifespan():
                yield
        finally:
            await sessions.close()

    app = api_mod.create_app(
        conn=conn,
        token=token,
        static_dir=WEB_OUT_DIR if WEB_OUT_DIR.is_dir() else None,
        approve=args.approve,
        transport_factory=transport_factory,
        dialogs_provider=dialogs_cache.provider,
        dialogs_refresh=dialogs_cache.refresh,
        master_key=master_key,
        login_client_factory=login_client_factory,
        sessions_dir=login_mod.SESSIONS_DIR,
        session_provider=current_session,
        telegram_lifespan=telegram_lifespan,
        log_path=log_path,
        thumbnail_dir=Path(args.db).resolve().parent / "thumbnails",
    )
    print(f"http://{_lan_ip()}:{args.port}/?token={token}")
    api_mod.serve(app, host=args.host, port=args.port)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tgvault")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_passphrase_arg(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--passphrase-env", default=None,
            help="name of an environment variable holding the passphrase "
                 "(if omitted, prompts interactively; the passphrase is never "
                 "accepted as a plain CLI argument)",
        )

    p_init = sub.add_parser("init", help="initialize a new vault's index database")
    p_init.add_argument("--db", default="tgvault.db")
    p_init.add_argument("--target-channel", type=int, required=True)
    p_init.add_argument("--index-channel", type=int, required=True)
    add_passphrase_arg(p_init)
    p_init.set_defaults(func=cmd_init)

    p_scan = sub.add_parser("scan", help="scan a source chat and report an out=True/out=False breakdown")
    p_scan.add_argument("--db", default="tgvault.db")
    p_scan.add_argument("--source-chat", type=int, required=True)
    p_scan.add_argument("--sender-id", type=int, default=None)
    p_scan.add_argument("--expect-count", type=int, default=None)
    p_scan.add_argument("--min-id", type=int, default=None)
    p_scan.add_argument("--max-id", type=int, default=None)
    p_scan.add_argument("--session", default=None, help="name of a saved login session to scan with")
    p_scan.set_defaults(func=cmd_scan)

    p_archive = sub.add_parser("archive", help="archive out=True documents from a source chat")
    p_archive.add_argument("--db", default="tgvault.db")
    p_archive.add_argument("--source-chat", type=int, required=True)
    p_archive.add_argument("--session", default=None, help="name of a saved login session to archive with")
    p_archive.add_argument("--sender-id", type=int, default=None)
    p_archive.add_argument("--min-id", type=int, required=True)
    p_archive.add_argument("--max-id", type=int, required=True)
    p_archive.add_argument("--job-id", default=None)
    add_passphrase_arg(p_archive)
    p_archive.set_defaults(func=cmd_archive)

    p_manifest = sub.add_parser("manifest", help="build the manifest from the index database")
    p_manifest.add_argument("--db", default="tgvault.db")
    p_manifest.add_argument("--out", default=None, help="write to this path instead of stdout")
    p_manifest.set_defaults(func=cmd_manifest)

    p_status = sub.add_parser("status", help="show job and range status")
    p_status.add_argument("--db", default="tgvault.db")
    p_status.add_argument("--job-id", default=None)
    p_status.set_defaults(func=cmd_status)

    p_upgrade = sub.add_parser(
        "upgrade", help="move an older vault to sealed manifests, opaque chunk names and the raised KDF",
    )
    p_upgrade.add_argument("--db", default="tgvault.db")
    p_upgrade.add_argument("--session", default=None, help="name of a saved login session to upgrade with")
    p_upgrade.add_argument(
        "--new-passphrase-env", default=None,
        help="environment variable holding a new passphrase (required if the current one is weak)",
    )
    add_passphrase_arg(p_upgrade)
    p_upgrade.set_defaults(func=cmd_upgrade)

    p_restore = sub.add_parser("restore", help="restore every file in a manifest from the archive")
    manifest_source = p_restore.add_mutually_exclusive_group(required=True)
    manifest_source.add_argument("--manifest", help="path to a manifest file")
    manifest_source.add_argument("--index-channel", type=int, help="read the newest manifest from this channel")
    p_restore.add_argument("--session", default=None, help="name of a saved login session to restore with")
    p_restore.add_argument("--out", required=True, help="directory to restore files into")
    add_passphrase_arg(p_restore)
    p_restore.set_defaults(func=cmd_restore)

    p_verify = sub.add_parser("verify", help="re-download a sample of chunks and check they still decrypt")
    p_verify.add_argument("--manifest", required=True, help="path to a manifest file")
    p_verify.add_argument("--session", default=None, help="name of a saved login session to verify with")
    p_verify.add_argument("--sample", type=int, default=10, help="number of chunks to sample")
    add_passphrase_arg(p_verify)
    p_verify.set_defaults(func=cmd_verify)

    p_serve = sub.add_parser("serve", help="serve the control API and the web UI on one port")
    p_serve.add_argument("--db", default="tgvault.db")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8200)
    p_serve.add_argument("--token", default=None, help="fixed token (random if omitted)")
    p_serve.add_argument("--approve", action="store_true", help="allow starting/resuming jobs")
    p_serve.add_argument("--session", default=None,
                          help="name of a saved login session to run archive jobs with")
    add_passphrase_arg(p_serve)
    p_serve.set_defaults(func=cmd_serve)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (CliError, crypto.PassphraseError, store.VaultAlreadyInitialized,
            manifest_mod.ManifestError, restore_mod.RestoreError, SessionBusy, SessionExpired,
            limits_mod.Blocked, limits_mod.QuotaExceeded, limits_mod.OutsideWindow,
            upgrade_mod.UpgradeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
