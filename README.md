# statement-sync

Pulls bank-statement PDFs from per-user Gmail inboxes and uploads them to a
company Google Drive folder, organized as:

```
<Drive root>/
  alice.sharma/          <- top-level: Gmail local-part (sorts alphabetically)
    2024-01/             <- month sub-folder: YYYY-MM (sorts chrono + alpha)
      <pdf>
    2024-02/
      <pdf>
  bob.kumar/
    2024-02/
      <pdf>
```

It's a single-file Python tool: [statement_sync.py](statement_sync.py).

> ## If you received this project
>
> Two things to swap in before running:
>
> 1. **Your own Google Cloud OAuth client.** The OAuth credentials are bound to whichever GCP project created them and cannot be shared. Walkthrough is in [Setup](#setup) below — about 10 minutes in the GCP console, then 3 CLI commands. The same Google account can serve as both the "user" (Gmail source) and the "company" (Drive destination) for a quick demo.
> 2. **Your own bank sender domains** in [config/banks.yaml](config/banks.yaml). The list shipped is curated for common Indian banks/NBFCs (HDFC, ICICI, SBI, Axis, Kotak, Bajaj Finserv, …). If your statements come from a different bank — or a different sending domain than the ones listed — append it. Entries must be **bare hosts**, not email addresses: `hdfcbank.bank.in` not `alerts@hdfcbank.bank.in`. Match is exact host or any subdomain, case-insensitive.

## Design choices

| | |
|---|---|
| Gmail auth | OAuth installed-app flow, one refresh token per user. Scope: `gmail.readonly`. |
| Drive auth | Separate OAuth installed-app flow for one company account. Scope: `drive.file` (least privilege). |
| Statement detection | Gmail query: `has:attachment filename:pdf newer_than:Nd from:(d1 OR d2 OR ...)`. Domains live in [config/banks.yaml](config/banks.yaml). The host of the `From:` header is re-verified in code (defense-in-depth). |
| User folder | Gmail address local-part, lowercased. |
| Month folder | `YYYY-MM` in UTC from the Gmail `internalDate`. |
| Concurrency | Users run concurrently up to `MAX_CONCURRENT_USERS`. Each user is wrapped in a try/except so one user's failure cannot affect others. |
| Idempotency | Two layers: per-user JSON in `state/<email>.json` records processed Gmail message IDs; every Drive upload stamps `appProperties.gmail_message_id` and we check it before re-uploading. The Drive check is the source of truth if the local state is lost. |
| PII | No subjects, sender addresses, account numbers, or filenames in logs or stdout. Only message IDs (opaque), folder paths, counts, and error class names. A `logging.Filter` strips PII-bearing keys from any `extra=` accidentally passed in. |

## What's tested

[test_statement_sync.py](test_statement_sync.py) covers:

- Drive folder URL / raw-ID parsing.
- Sender-host extraction + bank-domain matching, including lookalike suffix
  rejection (`fakehdfcbank.com` must not match `hdfcbank.com`).
- Folder-name computation; alphabetical + chronological sort properties.
- Gmail query builder.
- `ProcessedStore` round-trip + corrupt-file tolerance.
- The async pipeline with fake Gmail/Drive, including the explicit case
  `test_one_user_failure_does_not_block_others`.

The Google API code (`GoogleGmailSource`, `GoogleDriveSink`, OAuth flow) is
integration-only — no unit tests against it.

## Setup

### 1. Install

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest                                  # all 31 tests should pass
```

### 2. Google Cloud OAuth client (one-time, ~10 min)

Open <https://console.cloud.google.com/>.

1. **Pick or create a project.** Top-left project dropdown → New Project → name it (e.g. `statement-sync`).
2. **Enable APIs.** Top search bar → "Gmail API" → Enable. Same for "Google Drive API".
3. **Google Auth Platform → Audience** (left sidebar):
   - User type: **External** (if not already).
   - Publishing status: **Testing**.
   - Under **Test users**, add the Gmail address(es) you'll be using (both the "user" Gmail you'll scan and the "company" Google account that owns the Drive folder — same address is fine).
4. **Google Auth Platform → Data Access** → **Add or Remove Scopes** → in the "Manually add scopes" box, paste both lines:
   ```
   https://www.googleapis.com/auth/gmail.readonly
   https://www.googleapis.com/auth/drive.file
   ```
   → **Add to table** → **Update** → **Save**.
5. **APIs & Services → Credentials** → **Create Credentials** → **OAuth client ID**:
   - Application type: **Desktop app**
   - Name: anything (e.g. `statement-sync-cli`)
   - **Create** → in the dialog, click **Download JSON**
   - Save it as `secrets/credentials.json` (you'll need to create the `secrets/` folder).

### 3. Configure

```powershell
copy .env.example .env
```

Edit `.env`:

```
GOOGLE_OAUTH_CLIENT_FILE=secrets/credentials.json
DRIVE_ROOT_FOLDER_ID=<paste the folder URL or just the ID>
MAX_CONCURRENT_USERS=5
LOOKBACK_DAYS=30
```

`DRIVE_ROOT_FOLDER_ID` accepts either form — a raw ID or the full
`https://drive.google.com/drive/.../folders/<id>` URL.

The folder must be owned by — or shared with edit access to — the company
OAuth account you'll authorize in step 5. (Under `drive.file` scope, the app
can only place files inside folders the OAuth user has write access to.)

Then list the Gmail users to scan:

```powershell
copy config\users.yaml.example config\users.yaml
```

Edit `config/users.yaml`:

```yaml
users:
  - email: alice.sharma@gmail.com
  - email: bob.kumar@gmail.com
```

### 4. Authorize accounts

```powershell
python statement_sync.py auth company                  # opens browser; sign in as company account
python statement_sync.py auth user alice@gmail.com     # opens browser; sign in as alice
python statement_sync.py auth user bob@gmail.com
```

Each user's token lands in `tokens/<email>.json`; the company token in
`tokens/_company.json`. Both directories are gitignored. The user-flow
verifies the resulting credential matches the email passed on the command
line — if you pick the wrong Google account in the browser, nothing is
saved.

> **On the browser screen** you'll see "This app hasn't been verified by Google." That's expected — apps in Testing mode are unverified by design. Click **Continue** / **Advanced → Go to statement-sync (unsafe)** to proceed. One real caveat of Testing mode + `gmail.readonly`: the refresh token expires after **7 days**, so re-run `auth user` weekly if you keep using the tool. For a one-off demo it doesn't matter.

### 5. Run

```powershell
python statement_sync.py sync
```

Output per user:

```
[alice.sharma] uploaded=3 skipped_present=12 skipped_not_bank=8 errors=0 fatal=no
[bob.kumar]    uploaded=1 skipped_present=4  skipped_not_bank=2 errors=0 fatal=no
total_uploaded=4
```

`fatal=<ErrorClass>` indicates that user's run failed entirely; other users
still ran. No PII appears in this output or in `stderr` logs.

## Iteration hooks

- **New banks** → append the **domain only** (not an email address) to [config/banks.yaml](config/banks.yaml). The host of the `From:` header is matched exactly or as a subdomain. Entries like `hdfcbanksmartstatement@hdfcbank.bank.in` won't work — use `hdfcbank.bank.in`.
- **Different lookback** → set `LOOKBACK_DAYS` in `.env`.
- **Switch destination** (e.g., to S3 or local FS) → write a new class exposing the same two methods (`ensure_path`, `upload_pdf`) and swap it into `_cmd_sync`. The async pipeline takes anything that duck-types those.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `error: DRIVE_ROOT_FOLDER_ID is not set` | `.env` missing or empty. Copy from `.env.example` and fill in the Drive folder ID/URL. |
| `Company Drive token missing` | Haven't run `auth company` yet. |
| `Missing Gmail tokens for: ...` | Haven't run `auth user <email>` for each user listed in `config/users.yaml`. |
| `uploaded=0 skipped_not_bank=0` after sync | No PDF attachments from configured bank domains in the last `LOOKBACK_DAYS`. Try widening lookback, and verify your bank's sender domain is in `config/banks.yaml`. |
| `uploaded=0 skipped_not_bank>0` | The Gmail query matched messages but the in-code re-check rejected them. Usually means a `banks.yaml` entry isn't a bare domain (e.g., it's a full email address). |
| `Access blocked: ... has not completed the Google verification process` | The Gmail account isn't in the **Test users** list. Add it under Google Auth Platform → Audience. |
| Refresh stops working after a week | Refresh tokens for restricted scopes in Testing mode expire in 7 days. Re-run `auth user <email>`. |
