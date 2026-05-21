"""Pull bank-statement PDFs from per-user Gmail and upload them to a company
Google Drive folder, organized as:

    <Drive root>/<gmail-localpart>/<YYYY-MM>/<file.pdf>

Top-level folder is the user's Gmail local-part (alphabetizes naturally).
Month sub-folder is YYYY-MM (sorts both chronologically and alphabetically).
Per-user tasks run concurrently; one user's failure never affects others.
No PII (subjects, sender addresses, filenames, statement contents) ever
appears in logs or stdout.

CLI:
  python statement_sync.py auth company           # one-time
  python statement_sync.py auth user <email>      # once per Gmail user
  python statement_sync.py sync
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import io
import json
import logging
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parseaddr
from pathlib import Path
from typing import Any, Iterable, Iterator

import yaml
from dotenv import load_dotenv
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

GMAIL_SCOPES = ("https://www.googleapis.com/auth/gmail.readonly",)
DRIVE_SCOPES = ("https://www.googleapis.com/auth/drive.file",)
FOLDER_MIME = "application/vnd.google-apps.folder"

TOKENS_DIR = Path("tokens")
STATE_DIR = Path("state")
COMPANY_TOKEN_PATH = TOKENS_DIR / "_company.json"

BANKS_FILE = Path("config/banks.yaml")
USERS_FILE = Path("config/users.yaml")


# --------------------------------------------------------------------------- #
# Settings & config loaders
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Settings:
    oauth_client_file: Path
    drive_root_folder_id: str
    max_concurrent_users: int
    lookback_days: int


@dataclass(frozen=True)
class UserSpec:
    email: str


_DRIVE_FOLDER_URL_RE = re.compile(r"/folders/([A-Za-z0-9_-]+)")
_DRIVE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def extract_drive_folder_id(value: str) -> str:
    """Accept either a raw Drive folder ID or a full Drive folder URL."""
    v = (value or "").strip().strip('"').strip("'")
    if not v:
        raise ValueError("Drive folder ID/URL is empty")
    m = _DRIVE_FOLDER_URL_RE.search(v)
    if m:
        return m.group(1)
    if _DRIVE_ID_RE.match(v):
        return v
    raise ValueError(
        "DRIVE_ROOT_FOLDER_ID must be a raw folder ID or a URL containing /folders/<id>"
    )


def load_settings(env_file: Path | None = None) -> Settings:
    if env_file is not None:
        load_dotenv(env_file)
    else:
        load_dotenv()
    raw_root = os.environ.get("DRIVE_ROOT_FOLDER_ID", "").strip()
    if not raw_root:
        raise RuntimeError("DRIVE_ROOT_FOLDER_ID is not set. See .env.example.")
    return Settings(
        oauth_client_file=Path(os.environ.get("GOOGLE_OAUTH_CLIENT_FILE", "secrets/credentials.json")),
        drive_root_folder_id=extract_drive_folder_id(raw_root),
        max_concurrent_users=int(os.environ.get("MAX_CONCURRENT_USERS", "5")),
        lookback_days=int(os.environ.get("LOOKBACK_DAYS", "30")),
    )


def load_users(path: Path = USERS_FILE) -> list[UserSpec]:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    raw = data.get("users") or []
    users: list[UserSpec] = []
    seen: set[str] = set()
    for entry in raw:
        email = (entry.get("email") or "").strip().lower()
        if not email or email in seen:
            continue
        seen.add(email)
        users.append(UserSpec(email=email))
    return users


def load_bank_domains(path: Path = BANKS_FILE) -> frozenset[str]:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    raw = data.get("domains") or []
    return frozenset(d.strip().lower() for d in raw if d and d.strip())


# --------------------------------------------------------------------------- #
# Pure helpers (matching, paths, query)
# --------------------------------------------------------------------------- #

_HOST_RE = re.compile(r"^[a-z0-9.-]+$")
_LOCALPART_SAFE = re.compile(r"[^a-z0-9._-]+")


def extract_sender_host(from_header: str) -> str | None:
    """Return the lowercased host of a From: header, or None if unparseable."""
    if not from_header:
        return None
    _, addr = parseaddr(from_header)
    if not addr or "@" not in addr:
        return None
    host = addr.rsplit("@", 1)[1].strip().lower()
    if not host or not _HOST_RE.match(host):
        return None
    return host


def is_known_bank_sender(from_header: str, bank_domains: frozenset[str]) -> bool:
    """True if the sender's host equals or is a subdomain of any known bank domain."""
    host = extract_sender_host(from_header)
    if host is None:
        return False
    for d in bank_domains:
        if host == d or host.endswith("." + d):
            return True
    return False


def user_folder_from_email(email: str) -> str:
    """Gmail local-part, lowercased, with unsafe chars replaced."""
    if not email or "@" not in email:
        raise ValueError("email must contain '@'")
    local = email.split("@", 1)[0].strip().lower()
    if not local:
        raise ValueError("email local-part is empty")
    return _LOCALPART_SAFE.sub("_", local)


def month_folder_from_epoch_ms(epoch_ms: int) -> str:
    """YYYY-MM in UTC from a Gmail internalDate (epoch milliseconds)."""
    dt = datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc)
    return f"{dt.year:04d}-{dt.month:02d}"


def build_query(bank_domains: frozenset[str], lookback_days: int) -> str:
    """Gmail search query: PDF attachments, within lookback, from known banks."""
    if lookback_days <= 0:
        raise ValueError("lookback_days must be positive")
    base = f"has:attachment filename:pdf newer_than:{lookback_days}d"
    if not bank_domains:
        return base
    from_clause = " OR ".join(f"from:{d}" for d in sorted(bank_domains))
    return f"{base} ({from_clause})"


# --------------------------------------------------------------------------- #
# Idempotency: per-user JSON of processed Gmail message IDs
# --------------------------------------------------------------------------- #


class ProcessedStore:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._seen: set[str] = set()
        self._loaded = False

    def _load(self) -> None:
        if self._loaded:
            return
        if self._path.exists():
            try:
                data = json.loads(self._path.read_text(encoding="utf-8"))
                self._seen = {str(x) for x in (data.get("processed_message_ids") or [])}
            except (OSError, json.JSONDecodeError):
                self._seen = set()
        self._loaded = True

    def has(self, message_id: str) -> bool:
        self._load()
        return message_id in self._seen

    def add(self, message_id: str) -> None:
        self._load()
        self._seen.add(message_id)

    def flush(self) -> None:
        self._load()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        tmp.write_text(
            json.dumps({"processed_message_ids": sorted(self._seen)}, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self._path)


# --------------------------------------------------------------------------- #
# Logging — strips PII keys from `extra=` on every record
# --------------------------------------------------------------------------- #

_PII_KEYS = frozenset({"subject", "snippet", "body", "from", "to", "filename_full"})


class _PIIRedactFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        for key in list(record.__dict__):
            if key in _PII_KEYS:
                record.__dict__[key] = "<redacted>"
        return True


def configure_logging(level: int = logging.INFO) -> None:
    root = logging.getLogger()
    if root.handlers:
        return
    h = logging.StreamHandler(sys.stderr)
    h.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    h.addFilter(_PIIRedactFilter())
    root.addHandler(h)
    root.setLevel(level)


log = logging.getLogger("statement_sync")


# --------------------------------------------------------------------------- #
# OAuth (installed-app flow). Tokens are stored under tokens/, gitignored.
# --------------------------------------------------------------------------- #


class AuthenticatedAsWrongAccount(RuntimeError):
    """OAuth completed but with a different account than expected; not saved."""


def _user_token_path(email: str) -> Path:
    return TOKENS_DIR / f"{email.strip().lower().replace('/', '_')}.json"


def _save_creds(creds: Credentials, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(creds.to_json(), encoding="utf-8")


def _load_creds(path: Path, scopes: Iterable[str]) -> Credentials | None:
    if not path.exists():
        return None
    creds = Credentials.from_authorized_user_file(str(path), list(scopes))
    if creds and creds.expired and creds.refresh_token:
        creds.refresh(Request())
        _save_creds(creds, path)
    return creds


def authorize_user(email: str, client_secrets_file: Path) -> Credentials:
    flow = InstalledAppFlow.from_client_secrets_file(str(client_secrets_file), list(GMAIL_SCOPES))
    creds = flow.run_local_server(port=0, login_hint=email)
    service = build("gmail", "v1", credentials=creds, cache_discovery=False)
    profile = service.users().getProfile(userId="me").execute()
    got = (profile.get("emailAddress") or "").lower()
    if got != email.lower():
        raise AuthenticatedAsWrongAccount(
            "OAuth completed but for a different Google account than requested. "
            "Retry and pick the right account; nothing was saved."
        )
    _save_creds(creds, _user_token_path(email))
    return creds


def authorize_company(client_secrets_file: Path) -> Credentials:
    flow = InstalledAppFlow.from_client_secrets_file(str(client_secrets_file), list(DRIVE_SCOPES))
    creds = flow.run_local_server(port=0)
    _save_creds(creds, COMPANY_TOKEN_PATH)
    return creds


def load_user_credentials(email: str) -> Credentials | None:
    return _load_creds(_user_token_path(email), GMAIL_SCOPES)


def load_company_credentials() -> Credentials | None:
    return _load_creds(COMPANY_TOKEN_PATH, DRIVE_SCOPES)


# --------------------------------------------------------------------------- #
# Gmail client
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class PdfAttachment:
    message_id: str
    attachment_id: str
    filename: str
    internal_date_ms: int
    from_header: str  # used only for bank-domain check, never logged


class GoogleGmailSource:
    def __init__(self, credentials: Credentials, bank_domains: frozenset[str]) -> None:
        self._service = build("gmail", "v1", credentials=credentials, cache_discovery=False)
        self._bank_domains = bank_domains

    def list_candidate_attachments(self, lookback_days: int) -> Iterator[PdfAttachment]:
        query = build_query(self._bank_domains, lookback_days)
        page_token: str | None = None
        while True:
            resp = (
                self._service.users()
                .messages()
                .list(userId="me", q=query, pageToken=page_token, maxResults=100)
                .execute()
            )
            for ref in resp.get("messages", []) or []:
                yield from self._extract_pdf_parts(ref["id"])
            page_token = resp.get("nextPageToken")
            if not page_token:
                return

    def _extract_pdf_parts(self, message_id: str) -> Iterator[PdfAttachment]:
        msg = (
            self._service.users()
            .messages()
            .get(userId="me", id=message_id, format="full")
            .execute()
        )
        internal_date_ms = int(msg.get("internalDate") or 0)
        from_header = _header(msg, "From") or ""
        for part in _walk_parts(msg.get("payload") or {}):
            if not _is_pdf_part(part):
                continue
            att_id = (part.get("body") or {}).get("attachmentId")
            if not att_id:
                continue
            yield PdfAttachment(
                message_id=message_id,
                attachment_id=att_id,
                filename=(part.get("filename") or "statement.pdf"),
                internal_date_ms=internal_date_ms,
                from_header=from_header,
            )

    def download_attachment(self, attachment: PdfAttachment) -> bytes:
        resp = (
            self._service.users()
            .messages()
            .attachments()
            .get(userId="me", messageId=attachment.message_id, id=attachment.attachment_id)
            .execute()
        )
        return base64.urlsafe_b64decode((resp.get("data") or "").encode("ascii"))


def _header(message: dict, name: str) -> str | None:
    name_l = name.lower()
    for h in (message.get("payload") or {}).get("headers") or []:
        if (h.get("name") or "").lower() == name_l:
            return h.get("value")
    return None


def _walk_parts(payload: dict) -> Iterator[dict]:
    yield payload
    for sub in payload.get("parts") or []:
        yield from _walk_parts(sub)


def _is_pdf_part(part: dict) -> bool:
    fname = (part.get("filename") or "").lower()
    if fname.endswith(".pdf"):
        return True
    return (part.get("mimeType") or "").lower() == "application/pdf"


# --------------------------------------------------------------------------- #
# Drive client
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class DrivePath:
    user_folder: str
    month_folder: str


class GoogleDriveSink:
    """drive.file scope: app can create children inside any folder the OAuth
    user has write access to, and can see only files this app has created.
    The configured DRIVE_ROOT_FOLDER_ID must be owned by — or shared with edit
    rights to — the company OAuth account."""

    def __init__(self, credentials: Credentials) -> None:
        self._service = build("drive", "v3", credentials=credentials, cache_discovery=False)
        self._folder_cache: dict[tuple[str, str], str] = {}

    def ensure_path(self, root_folder_id: str, path: DrivePath) -> str:
        user_id = self._ensure_subfolder(root_folder_id, path.user_folder)
        month_id = self._ensure_subfolder(user_id, path.month_folder)
        return month_id

    def upload_pdf(self, parent_folder_id: str, filename: str, content: bytes, idempotency_key: str) -> str:
        existing = self._find_by_message_id(parent_folder_id, idempotency_key)
        if existing:
            return existing
        media = MediaIoBaseUpload(io.BytesIO(content), mimetype="application/pdf", resumable=False)
        body = {
            "name": filename,
            "parents": [parent_folder_id],
            "appProperties": {"gmail_message_id": idempotency_key},
        }
        created = (
            self._service.files()
            .create(body=body, media_body=media, fields="id", supportsAllDrives=True)
            .execute()
        )
        return created["id"]

    def _ensure_subfolder(self, parent_id: str, name: str) -> str:
        key = (parent_id, name)
        if key in self._folder_cache:
            return self._folder_cache[key]
        found = self._find_subfolder(parent_id, name) or self._create_subfolder(parent_id, name)
        self._folder_cache[key] = found
        return found

    def _find_subfolder(self, parent_id: str, name: str) -> str | None:
        safe = name.replace("\\", "\\\\").replace("'", "\\'")
        q = (
            f"'{parent_id}' in parents and name = '{safe}' "
            f"and mimeType = '{FOLDER_MIME}' and trashed = false"
        )
        resp = (
            self._service.files()
            .list(
                q=q, fields="files(id,name)", pageSize=1, spaces="drive",
                supportsAllDrives=True, includeItemsFromAllDrives=True,
            )
            .execute()
        )
        files = resp.get("files") or []
        return files[0]["id"] if files else None

    def _create_subfolder(self, parent_id: str, name: str) -> str:
        body = {"name": name, "mimeType": FOLDER_MIME, "parents": [parent_id]}
        created = (
            self._service.files()
            .create(body=body, fields="id", supportsAllDrives=True)
            .execute()
        )
        return created["id"]

    def _find_by_message_id(self, parent_id: str, message_id: str) -> str | None:
        safe_id = message_id.replace("\\", "\\\\").replace("'", "\\'")
        q = (
            f"'{parent_id}' in parents and trashed = false "
            f"and appProperties has {{ key='gmail_message_id' and value='{safe_id}' }}"
        )
        resp = (
            self._service.files()
            .list(
                q=q, fields="files(id)", pageSize=1, spaces="drive",
                supportsAllDrives=True, includeItemsFromAllDrives=True,
            )
            .execute()
        )
        files = resp.get("files") or []
        return files[0]["id"] if files else None


# --------------------------------------------------------------------------- #
# Async pipeline — per-user isolation
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class UserResult:
    email: str
    uploaded: int
    skipped_already_present: int
    skipped_not_bank: int
    errors: int
    fatal_error: str | None  # error class name only; never the message contents


@dataclass(frozen=True)
class SyncReport:
    per_user: list[UserResult]

    @property
    def total_uploaded(self) -> int:
        return sum(u.uploaded for u in self.per_user)


async def run_for_user(
    user: UserSpec,
    settings: Settings,
    bank_domains: frozenset[str],
    state_dir: Path,
    gmail: Any,
    drive: Any,
) -> UserResult:
    """Process one user's inbox. Any unexpected error is caught here so it
    cannot affect other users running concurrently."""
    store = ProcessedStore(state_dir / f"{user.email}.json")
    uploaded = skipped_present = skipped_not_bank = errors = 0
    user_local = user.email.split("@", 1)[0]
    try:
        attachments = await asyncio.to_thread(
            list, gmail.list_candidate_attachments(settings.lookback_days)
        )
        for att in attachments:
            try:
                if store.has(att.message_id):
                    skipped_present += 1
                    continue
                if not is_known_bank_sender(att.from_header, bank_domains):
                    skipped_not_bank += 1
                    continue
                path = DrivePath(
                    user_folder=user_folder_from_email(user.email),
                    month_folder=month_folder_from_epoch_ms(att.internal_date_ms),
                )
                folder_id = await asyncio.to_thread(
                    drive.ensure_path, settings.drive_root_folder_id, path
                )
                content = await asyncio.to_thread(gmail.download_attachment, att)
                await asyncio.to_thread(
                    drive.upload_pdf, folder_id, att.filename, content, att.message_id
                )
                store.add(att.message_id)
                uploaded += 1
                log.info(
                    "uploaded user=%s month=%s message_id=%s",
                    path.user_folder, path.month_folder, att.message_id,
                )
            except Exception as exc:
                errors += 1
                log.warning(
                    "per_attachment_error user=%s message_id=%s error=%s",
                    user_local, att.message_id, type(exc).__name__,
                )
        store.flush()
        return UserResult(user.email, uploaded, skipped_present, skipped_not_bank, errors, None)
    except Exception as exc:
        log.error("user_fatal_error user=%s error=%s", user_local, type(exc).__name__)
        return UserResult(user.email, uploaded, skipped_present, skipped_not_bank, errors, type(exc).__name__)


async def run_all(
    users: list[UserSpec],
    settings: Settings,
    bank_domains: frozenset[str],
    state_dir: Path,
    gmail_factory: Any,
    drive: Any,
) -> SyncReport:
    """Run all users concurrently, capped at MAX_CONCURRENT_USERS."""
    sem = asyncio.Semaphore(settings.max_concurrent_users)

    async def guarded(u: UserSpec) -> UserResult:
        async with sem:
            return await run_for_user(
                u, settings, bank_domains, state_dir, gmail_factory(u), drive
            )

    results = await asyncio.gather(*(guarded(u) for u in users))
    return SyncReport(per_user=list(results))


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _cmd_auth_user(args: argparse.Namespace) -> int:
    settings = load_settings()
    try:
        authorize_user(args.email, settings.oauth_client_file)
    except AuthenticatedAsWrongAccount as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(f"OK: token saved for {args.email}")
    return 0


def _cmd_auth_company(args: argparse.Namespace) -> int:
    settings = load_settings()
    authorize_company(settings.oauth_client_file)
    print("OK: company Drive token saved")
    return 0


def _cmd_sync(args: argparse.Namespace) -> int:
    settings = load_settings()
    users = load_users()
    bank_domains = load_bank_domains()

    if not users:
        print(
            "No users configured. Copy config/users.yaml.example -> config/users.yaml.",
            file=sys.stderr,
        )
        return 2

    company_creds = load_company_credentials()
    if company_creds is None:
        print(
            "Company Drive token missing. Run: python statement_sync.py auth company",
            file=sys.stderr,
        )
        return 2

    user_creds: dict[str, Credentials] = {}
    missing: list[str] = []
    for u in users:
        c = load_user_credentials(u.email)
        if c is None:
            missing.append(u.email)
        else:
            user_creds[u.email] = c
    if missing:
        print(
            "Missing Gmail tokens for: " + ", ".join(missing)
            + "\nRun: python statement_sync.py auth user <email>  (once per user)",
            file=sys.stderr,
        )
        return 2

    drive = GoogleDriveSink(company_creds)

    def gmail_factory(u: UserSpec) -> GoogleGmailSource:
        return GoogleGmailSource(user_creds[u.email], bank_domains)

    STATE_DIR.mkdir(exist_ok=True)
    report = asyncio.run(
        run_all(users, settings, bank_domains, STATE_DIR, gmail_factory, drive)
    )
    for r in report.per_user:
        local = r.email.split("@", 1)[0]
        print(
            f"[{local}] uploaded={r.uploaded} "
            f"skipped_present={r.skipped_already_present} "
            f"skipped_not_bank={r.skipped_not_bank} "
            f"errors={r.errors} "
            f"fatal={r.fatal_error or 'no'}"
        )
    print(f"total_uploaded={report.total_uploaded}")
    return 0


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    p = argparse.ArgumentParser(prog="statement_sync")
    sub = p.add_subparsers(dest="cmd", required=True)

    auth = sub.add_parser("auth", help="OAuth setup")
    auth_sub = auth.add_subparsers(dest="auth_cmd", required=True)

    auth_user = auth_sub.add_parser("user", help="Authorize one Gmail user")
    auth_user.add_argument("email")
    auth_user.set_defaults(func=_cmd_auth_user)

    auth_co = auth_sub.add_parser("company", help="Authorize the company Drive account")
    auth_co.set_defaults(func=_cmd_auth_company)

    sync = sub.add_parser("sync", help="Run the per-user sync")
    sync.set_defaults(func=_cmd_sync)

    ns = p.parse_args(argv)
    try:
        return int(ns.func(ns) or 0)
    except (RuntimeError, FileNotFoundError) as exc:
        # Expected setup-error paths (missing .env, missing config/users.yaml,
        # missing secrets/credentials.json). Show the message, not a traceback.
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
