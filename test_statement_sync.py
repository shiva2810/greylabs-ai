"""Tests for the pure-logic + pipeline orchestration parts of statement_sync.

The Google API code (GoogleGmailSource, GoogleDriveSink, OAuth flow) is not
exercised here — it's integration-only. The pipeline functions are tested
with fakes that duck-type the same methods as the real clients.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest

from statement_sync import (
    DrivePath,
    PdfAttachment,
    ProcessedStore,
    Settings,
    UserSpec,
    build_query,
    extract_drive_folder_id,
    extract_sender_host,
    is_known_bank_sender,
    month_folder_from_epoch_ms,
    run_all,
    run_for_user,
    user_folder_from_email,
)


BANKS = frozenset({"hdfcbank.com", "icicibank.com", "bajajfinserv.in"})


# --- Drive URL/ID parsing --------------------------------------------------- #


def test_extract_id_from_raw_id():
    assert extract_drive_folder_id("1A7koBZXWTJnMXul9P3o8IbvY7ce25lYX") == "1A7koBZXWTJnMXul9P3o8IbvY7ce25lYX"


def test_extract_id_from_full_url():
    url = "https://drive.google.com/drive/u/0/folders/1A7koBZXWTJnMXul9P3o8IbvY7ce25lYX"
    assert extract_drive_folder_id(url) == "1A7koBZXWTJnMXul9P3o8IbvY7ce25lYX"


def test_extract_id_from_url_with_query_string():
    assert extract_drive_folder_id("https://drive.google.com/drive/folders/abc_DEF-123?usp=sharing") == "abc_DEF-123"


def test_extract_id_strips_quotes():
    assert extract_drive_folder_id('"https://drive.google.com/drive/folders/abc_DEF-123"') == "abc_DEF-123"


def test_extract_id_rejects_empty():
    with pytest.raises(ValueError):
        extract_drive_folder_id("")


def test_extract_id_rejects_garbage():
    with pytest.raises(ValueError):
        extract_drive_folder_id("not a drive url")


# --- Sender host & bank match ----------------------------------------------- #


def test_sender_host_display_name_form():
    assert extract_sender_host("HDFC Bank <alerts@hdfcbank.com>") == "hdfcbank.com"


def test_sender_host_bare_address():
    assert extract_sender_host("alerts@hdfcbank.com") == "hdfcbank.com"


def test_sender_host_none_on_garbage():
    assert extract_sender_host("") is None
    assert extract_sender_host("not an email") is None


def test_bank_match_exact():
    assert is_known_bank_sender("alerts@hdfcbank.com", BANKS) is True


def test_bank_match_subdomain():
    assert is_known_bank_sender("statements@e.icicibank.com", BANKS) is True
    assert is_known_bank_sender("noreply@mailer.bajajfinserv.in", BANKS) is True


def test_bank_match_rejects_unknown():
    assert is_known_bank_sender("scam@phisher.com", BANKS) is False


def test_bank_match_rejects_lookalike_suffix():
    # "fakehdfcbank.com" must NOT match "hdfcbank.com"
    assert is_known_bank_sender("a@fakehdfcbank.com", BANKS) is False


def test_bank_match_case_insensitive():
    assert is_known_bank_sender("Alerts@HDFCBANK.COM", BANKS) is True


# --- Folder path helpers ---------------------------------------------------- #


def test_user_folder_lowercases_local_part():
    assert user_folder_from_email("Alice.Sharma@gmail.com") == "alice.sharma"


def test_user_folder_strips_unsafe_chars():
    assert user_folder_from_email("a+tag/odd@gmail.com") == "a_tag_odd"


def test_user_folder_rejects_missing_at():
    with pytest.raises(ValueError):
        user_folder_from_email("no-at-sign")


def test_month_folder_yyyy_mm():
    # 2024-03-15T10:00:00Z = 1710496800000 ms
    assert month_folder_from_epoch_ms(1710496800000) == "2024-03"


def test_user_folders_sort_alphabetically():
    folders = [user_folder_from_email("zoe@gmail.com"), user_folder_from_email("alice@gmail.com")]
    assert sorted(folders) == ["alice", "zoe"]


def test_month_folders_sort_chronologically():
    months = [month_folder_from_epoch_ms(1733011200000), month_folder_from_epoch_ms(1704067200000)]
    assert sorted(months) == ["2024-01", "2024-12"]


# --- Gmail query builder ---------------------------------------------------- #


def test_query_includes_pdf_attachment_and_lookback():
    q = build_query(frozenset(), 30)
    assert "has:attachment" in q
    assert "filename:pdf" in q
    assert "newer_than:30d" in q


def test_query_appends_from_clause():
    q = build_query(frozenset({"hdfcbank.com", "icicibank.com"}), 14)
    assert "newer_than:14d" in q
    assert "from:hdfcbank.com" in q
    assert "from:icicibank.com" in q
    assert " OR " in q
    assert q.endswith(")")


def test_query_domains_sorted_for_determinism():
    q = build_query(frozenset({"b.com", "a.com", "c.com"}), 7)
    assert q.index("from:a.com") < q.index("from:b.com") < q.index("from:c.com")


def test_query_rejects_nonpositive_lookback():
    with pytest.raises(ValueError):
        build_query(frozenset({"hdfcbank.com"}), 0)
    with pytest.raises(ValueError):
        build_query(frozenset({"hdfcbank.com"}), -1)


# --- ProcessedStore --------------------------------------------------------- #


def test_processed_store_add_and_has(tmp_path):
    s = ProcessedStore(tmp_path / "u.json")
    assert s.has("m1") is False
    s.add("m1")
    assert s.has("m1") is True


def test_processed_store_flush_and_reload(tmp_path):
    p = tmp_path / "u.json"
    s1 = ProcessedStore(p)
    s1.add("m1")
    s1.add("m2")
    s1.flush()
    s2 = ProcessedStore(p)
    assert s2.has("m1") is True
    assert s2.has("m2") is True
    assert s2.has("m3") is False


def test_processed_store_corrupt_file_treated_as_empty(tmp_path):
    p = tmp_path / "u.json"
    p.write_text("{not json", encoding="utf-8")
    assert ProcessedStore(p).has("anything") is False


# --- Pipeline (with fake Gmail/Drive) --------------------------------------- #


def _settings(tmp_path: Path) -> Settings:
    return Settings(
        oauth_client_file=tmp_path / "creds.json",
        drive_root_folder_id="ROOT",
        max_concurrent_users=4,
        lookback_days=30,
    )


class FakeGmail:
    def __init__(self, attachments, payload=b"%PDF-1.4 fake"):
        self._attachments = attachments
        self._payload = payload
        self.downloaded = []

    def list_candidate_attachments(self, lookback_days):
        return iter(self._attachments)

    def download_attachment(self, attachment):
        self.downloaded.append(attachment.message_id)
        return self._payload


class FailingGmail:
    def list_candidate_attachments(self, lookback_days):
        raise RuntimeError("simulated gmail outage")

    def download_attachment(self, attachment):  # pragma: no cover
        raise AssertionError


@dataclass
class _Uploaded:
    folder_id: str
    filename: str
    idempotency_key: str


class FakeDrive:
    def __init__(self):
        self.ensured = []
        self.uploads: list[_Uploaded] = []
        self._counter = 0

    def ensure_path(self, root_folder_id, path):
        self.ensured.append((root_folder_id, path))
        self._counter += 1
        return f"folder-{self._counter}"

    def upload_pdf(self, parent_folder_id, filename, content, idempotency_key):
        self.uploads.append(_Uploaded(parent_folder_id, filename, idempotency_key))
        return f"file-{idempotency_key}"


@pytest.mark.asyncio
async def test_uploads_only_bank_pdfs(tmp_path):
    gmail = FakeGmail(
        [
            PdfAttachment("m1", "a1", "stmt.pdf", 1710496800000, "alerts@hdfcbank.com"),
            PdfAttachment("m2", "a2", "newsletter.pdf", 1710496800000, "promo@example.com"),
        ]
    )
    drive = FakeDrive()
    res = await run_for_user(
        UserSpec("alice@gmail.com"), _settings(tmp_path), BANKS, tmp_path / "state", gmail, drive,
    )
    assert res.uploaded == 1
    assert res.skipped_not_bank == 1
    assert res.errors == 0
    assert drive.uploads[0].idempotency_key == "m1"


@pytest.mark.asyncio
async def test_skips_already_processed(tmp_path):
    att = PdfAttachment("m1", "a1", "stmt.pdf", 1710496800000, "alerts@hdfcbank.com")
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "alice@gmail.com.json").write_text(
        '{"processed_message_ids": ["m1"]}', encoding="utf-8"
    )
    drive = FakeDrive()
    res = await run_for_user(
        UserSpec("alice@gmail.com"), _settings(tmp_path), BANKS, state_dir, FakeGmail([att]), drive,
    )
    assert res.uploaded == 0
    assert res.skipped_already_present == 1
    assert drive.uploads == []


@pytest.mark.asyncio
async def test_one_user_failure_does_not_block_others(tmp_path):
    ok = PdfAttachment("m1", "a1", "stmt.pdf", 1710496800000, "alerts@hdfcbank.com")
    drive = FakeDrive()

    def gmail_factory(user):
        return FailingGmail() if user.email == "broken@gmail.com" else FakeGmail([ok])

    report = await run_all(
        [UserSpec("broken@gmail.com"), UserSpec("alice@gmail.com")],
        _settings(tmp_path), BANKS, tmp_path / "state", gmail_factory, drive,
    )
    by_email = {u.email: u for u in report.per_user}
    assert by_email["broken@gmail.com"].fatal_error == "RuntimeError"
    assert by_email["alice@gmail.com"].uploaded == 1
    assert report.total_uploaded == 1


@pytest.mark.asyncio
async def test_drive_path_uses_localpart_and_yyyy_mm(tmp_path):
    att = PdfAttachment("m1", "a1", "stmt.pdf", 1710496800000, "alerts@hdfcbank.com")
    drive = FakeDrive()
    await run_for_user(
        UserSpec("Alice.Sharma@gmail.com"),
        _settings(tmp_path), BANKS, tmp_path / "state", FakeGmail([att]), drive,
    )
    root, path = drive.ensured[0]
    assert root == "ROOT"
    assert path.user_folder == "alice.sharma"
    assert path.month_folder == "2024-03"
