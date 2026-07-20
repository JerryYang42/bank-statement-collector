# Bank Statement Collector — Development Specification

**Status:** ready for development · **v1 scope** · Python 3.12

A tool that reads one or more mailboxes, finds bank statement emails within a date
range, downloads the statement PDFs, renames them to a unified format, uploads them
to S3, and writes an auditable, idempotent record of every action. Runnable manually
or via cron with an identical entrypoint.

---

## 1. Goals

- Collect statement PDFs from multiple mailboxes across multiple providers.
- Normalise filenames to a single human-readable convention.
- Be **idempotent**: re-running over the same window never duplicates work or objects.
- Produce an **auditable log** of every processed message, including skips and errors.
- **No retries** — a failure is recorded and the run continues.

## 2. Non-goals (v1)

- No automated login to bank portals and no storage of bank credentials.
  Link-behind-login statements are **logged and skipped** for manual download
  (manual-assist mode).
- No headless-browser scraping.
- No retry/backoff logic.
- No notification/alerting layer (logs are the interface; alerting can wrap it later).

---

## 3. Inputs

Split by volatility: **static config** in a file, **runtime parameters** as CLI
flags (flags override config), **secrets** never in either — resolved from env or a
secrets manager.

### 3.1 CLI

```
collect \
  --config ./config.yaml \
  --from 2025-01-01 --to 2025-03-31 \   # date range (inclusive), email received date
  --mailbox gmail_personal \            # optional: restrict to one/some mailboxes
  --dry-run \                           # discover + match + log, no download/upload/state write
  --force \                             # bypass idempotency skip (re-download & overwrite)
  --log-level info
```

- `--from` / `--to` map to the collection window. Semantics: **email received date**,
  evaluated in a configured timezone.
- `--dry-run` and `--force` are the two idempotency controls (see §9).
- Exit code `0` if the run completed (individual message errors do not fail the run);
  non-zero only for fatal setup errors (bad config, no auth, S3 unreachable).

### 3.2 Static config (`config.yaml`)

```yaml
timezone: Europe/London

s3:
  bucket: my-statements
  prefix: statements/            # PDFs land here
  state_prefix: _state/          # JSONL audit/state shards
  sse: aws:kms                   # server-side encryption

filename_template: "{period}_{bank_slug}_{account_last4}_{type}.pdf"
# available fields: period (YYYY-MM), bank_slug, account_last4, type, received_date

mailboxes:
  - id: gmail_personal
    provider: gmail              # gmail | m365 | imap
    address: me@gmail.com
    auth: app_password           # app_password | oauth
    # imap host/port implied by provider; overridable for `imap`

  - id: work_m365
    provider: m365
    address: me@company.com
    auth: oauth

  - id: fastmail
    provider: imap
    address: me@fastmail.com
    auth: app_password
    imap: { host: imap.fastmail.com, port: 993 }

senders:
  - bank_slug: barclays
    match:
      from: ["statements@barclays.co.uk"]
      subject_contains: ["statement"]
    delivery: attachment          # attachment | link
    account_last4: "1234"         # or an extractor rule (see below)
    type: current
    pdf_password_ref: barclays_pdf_pw   # optional; resolved from secrets

  - bank_slug: monzo
    match:
      from: ["hello@monzo.com"]
      subject_contains: ["statement is ready"]
    delivery: link                # → logged & skipped in v1 (manual-assist)
    account_last4: "5678"
    type: current
```

Field extraction (e.g. `account_last4`, `period`) supports either a literal value or a
named regex against subject/body/attachment-filename, falling back to the email
received month for `period` when unparseable.

### 3.3 Secrets (never in config)

Resolved by reference from env or a secrets manager (AWS Secrets Manager / SSM):

- Mailbox app passwords / OAuth client + refresh tokens.
- Per-sender PDF passwords (`pdf_password_ref`).
- AWS credentials via the standard provider chain (IAM role preferred).

---

## 4. Architecture

A two-stage pipeline (**discover → acquire**) behind a provider-agnostic mail
interface, feeding a transform-and-persist stage that also emits the audit record.

```
                 ┌─────────────────────────────────────────────┐
   config +      │                 Orchestrator                 │
   CLI flags ───▶│  (per mailbox → per matched message)         │
                 └───────┬──────────────────────────────┬───────┘
                         │                              │
                  ┌──────▼──────┐                ┌──────▼───────┐
                  │  MailSource │  discover +    │  StateStore  │  seen-hash set,
                  │  (abstract) │  fetch raw     │  (S3 JSONL)  │  audit records
                  └──────┬──────┘                └──────▲───────┘
          ┌──────────────┼──────────────┐               │
      ┌───▼───┐     ┌────▼────┐    ┌─────▼────┐          │
      │ Gmail │     │  M365   │    │   IMAP   │          │
      │(OAuth/│     │ (OAuth) │    │  (app pw)│          │
      │ apppw)│     └─────────┘    └──────────┘          │
      └───────┘                                          │
                         │ raw message                   │
                  ┌──────▼───────┐   attachment path     │
                  │  Acquirer    │───────────────┐       │
                  │ attachment/  │   link path →  │       │
                  │ link router  │   skip + log   │       │
                  └──────┬───────┘                │       │
                  ┌──────▼───────┐                │       │
                  │ Transformer  │ decrypt PDF,   │       │
                  │              │ compute hash,  │       │
                  │              │ render name    │       │
                  └──────┬───────┘                │       │
                  ┌──────▼───────┐                │       │
                  │  S3 Sink     │ PutObject      │       │
                  │              │ If-None-Match  ├───────┘
                  └──────────────┘   record event
```

### 4.1 `MailSource` interface

```python
class MailSource(Protocol):
    def search(self, window: DateRange, senders: list[SenderRule]) -> Iterable[MessageRef]: ...
    def fetch(self, ref: MessageRef) -> RawMessage: ...   # headers + MIME parts
```

Implementations: `GmailSource`, `M365Source`, `ImapSource`. Default to IMAP; use the
native Gmail/M365 clients where OAuth is required anyway or richer server-side search
helps. Server-side filtering by `from` + received-date where the provider supports it;
otherwise filter client-side after a date-bounded fetch.

---

## 5. Module layout

```
statement_collector/
├── __main__.py            # CLI entrypoint (same path for cron & manual)
├── cli.py                 # arg parsing, flag→config merge
├── config.py              # load/validate config (pydantic), timezone
├── secrets.py             # resolve *_ref from env / secrets manager
├── orchestrator.py        # per-mailbox → per-message loop
├── mail/
│   ├── base.py            # MailSource protocol, MessageRef, RawMessage
│   ├── gmail.py
│   ├── m365.py
│   └── imap.py
├── matching.py            # SenderRule matching + field extraction
├── acquire.py             # attachment extractor + link-detect (skip in v1)
├── transform.py           # PDF decrypt, sha256, filename rendering
├── s3sink.py              # conditional PutObject, KMS
├── state.py               # JSONL shard reader/writer, seen-hash set
├── audit.py               # AuditRecord model + emit
└── models.py              # shared dataclasses / enums
```

---

## 6. Filename convention

Template-driven, configurable; default:

```
{period}_{bank_slug}_{account_last4}_{type}.pdf
→ 2025-03_barclays_1234_current.pdf
```

Rules: lowercase slugs, `period` = `YYYY-MM`, sanitize to `[a-z0-9_-]`. Collisions
within the same run (two statements resolving to one name) are surfaced as an `error`
record rather than silently overwritten.

---

## 7. S3 layout

```
s3://my-statements/
├── statements/2025-03_barclays_1234_current.pdf
├── statements/2025-03_fastmail_....pdf
└── _state/
    ├── run-20250401T0900Z-<uuid>.jsonl
    └── run-20250402T0900Z-<uuid>.jsonl
```

Objects encrypted with SSE-KMS. State shards are append-only, one per run, never
rewritten.

---

## 8. Idempotency & audit state (one artifact)

### 8.1 Model

Primary idempotency key is the **content hash** (`sha256` of the delivered attachment
bytes, computed before any decrypt/normalise so it's stable across runs). A cheap
`message-id + part-id` pre-check runs first to skip re-fetching already-processed
parts without hashing.

State lives as **append-only JSONL shards** under `_state/`, one object per run. On
startup the orchestrator lists + reads the shards to build the in-memory seen-hash set.
The same records serve as the audit log — no separate audit sink.

### 8.2 Record schema (one JSON object per processed message)

```json
{
  "ts": "2025-04-01T09:00:12Z",
  "run_id": "20250401T0900Z-<uuid>",
  "mailbox_id": "gmail_personal",
  "message_id": "<CAF...@mail.gmail.com>",
  "part_id": "2",
  "sender_bank_slug": "barclays",
  "received_date": "2025-03-31",
  "status": "downloaded",
  "content_sha256": "9f2b…",
  "s3_key": "statements/2025-03_barclays_1234_current.pdf",
  "bytes": 84213,
  "error": null
}
```

`status` ∈ `downloaded` | `skipped_exists` | `skipped_no_attachment` | `error`.
`skipped_no_attachment` covers the manual-assist link banks — the record captures that
a statement was matched but requires manual download (with sender, subject, date so
it's actionable).

### 8.3 Flow per matched message

```
match message
  └─ pre-check (message_id + part_id in seen?) ── yes ─▶ status=skipped_exists (no fetch)
        │ no
  ┌─────▼───────────────┐
  │ delivery == link?   │ ── yes ─▶ status=skipped_no_attachment (log, no download)
  └─────┬───────────────┘
        │ attachment
  extract bytes → sha256
  └─ hash in seen-set? ── yes (and not --force) ─▶ status=skipped_exists
        │ no
  decrypt (if pdf_password_ref) → render filename
  PutObject If-None-Match:*        # atomic write-if-absent
        ├─ 412 PreconditionFailed  ─▶ status=skipped_exists
        └─ ok                      ─▶ status=downloaded
  emit record → JSONL shard
```

`--force` bypasses both the hash-seen skip and `If-None-Match`, re-downloading and
overwriting. `--dry-run` stops before download/upload/state-write but still emits
records to stdout so you can preview matches.

---

## 9. Idempotency controls (summary)

| Control | Effect |
|---|---|
| default | Skip anything already recorded (hash) or already present in S3 |
| `--force` | Re-download and overwrite; still records the action |
| `--dry-run` | Discover + match + preview records only; no side effects |

Overlapping runs (cron + manual) are safe: hash pre-check narrows work, and
`PutObject If-None-Match` is the atomic backstop against double-writes; state shards
never collide because each run writes its own file.

---

## 10. Logging & observability

Two layers, distinct purposes:

- **Audit records** (JSONL in S3) — the durable, per-message business record. §8.2.
- **Operational logs** (structured stdout, JSON) — run lifecycle, provider auth,
  counts, timings. Cron captures stdout/stderr; can be shipped to CloudWatch later.

Each run logs a summary: `{run_id, mailboxes, matched, downloaded, skipped, errors}`.

---

## 11. Error handling (no retries)

- Per-message errors (fetch failure, decrypt failure, bad PDF) → `status=error` record
  with the exception summary; loop continues.
- Fatal setup errors (config invalid, auth failure, S3/KMS unreachable) → abort with
  non-zero exit before processing.
- No backoff, no retry queue. Re-running the window re-attempts errored messages
  (idempotency prevents duplicating successful ones).

---

## 12. Security

- No bank-portal credentials anywhere (v1 manual-assist avoids this entirely).
- Email/OAuth/PDF secrets only via secrets manager or env references.
- S3 objects SSE-KMS encrypted; bucket policy least-privilege; IAM role for AWS auth.
- PDF passwords used in-memory only; decrypted bytes never written to disk unencrypted
  (stream straight to S3).
- Verify provider auth policy specifics (Gmail restricted-scope / token lifetime,
  M365 basic-auth status) against current docs before wiring OAuth.

---

## 13. Testing strategy

Testing is not a phase — it ships with every slice. Two tiers with distinct scopes and
speeds.

### 13.1 Unit tests — 100% coverage, enforced

- **Framework:** `pytest` + `pytest-cov`. Coverage measured with `coverage.py` in
  `branch = true` mode.
- **Gate:** `--cov-fail-under=100` in CI. A slice is not "done" until its modules are at
  100% line **and** branch coverage.
- **Scope:** every module in §5 is unit-tested in isolation. All I/O boundaries
  (IMAP/Gmail/M365 clients, S3, secrets manager, filesystem, clock, UUID, network) are
  mocked or faked. No real network, no real AWS, no real mailbox in this tier.
- **Determinism:** inject `now()`, `uuid4()`, and `run_id` via parameters/factories so
  timestamps and shard names are assertable. No `sleep`, no wall-clock dependence.
- **Honest 100%:** coverage is a floor, not the goal. Pair it with behavioural assertions
  and property/edge tables (see below). Use `# pragma: no cover` only for genuinely
  unreachable guards (e.g. `if TYPE_CHECKING`), and each pragma must carry a one-line
  justification comment. Track pragma count in review — a rising count is a smell.
- **Edge/table tests to include explicitly:**
  - filename rendering: slug sanitisation, `period` fallback to received month, illegal
    chars, template field substitution, intra-run collision → `error` record.
  - matching: `from` + `subject_contains` hits/misses, multi-rule precedence, field
    extractor (literal vs named regex vs fallback).
  - idempotency: hash-seen skip, `message_id+part_id` pre-check, `--force` bypass,
    `If-None-Match` 412 → `skipped_exists`.
  - state: JSONL round-trip, malformed/partial shard tolerance on read, seen-set build
    from multiple shards.
  - config: pydantic validation errors, timezone resolution, flag→config merge
    precedence.
  - error handling: per-message exception → `error` record + loop continues; fatal setup
    error → non-zero exit.

### 13.2 Integration tests

Exercise real wiring across module seams using local doubles for external services — no
live third-party accounts required in CI.

- **S3 / state / sink:** run against a local S3 (`moto` or a MinIO container). Assert
  conditional `PutObject If-None-Match`, SSE-KMS params passed, JSONL shard written and
  re-read into a seen-set, KMS/S3-unreachable → fatal exit.
- **IMAP end-to-end:** run against an in-process/containerised IMAP server (e.g.
  `aioimaplib` test server or a Dovecot/GreenMail container) seeded with fixture emails
  (attachment bank, link bank, non-matching noise, password-protected PDF). Assert the
  full discover → fetch → transform → sink → record path.
- **Orchestrator slice:** wire a fake `MailSource` + local S3 and assert a full run
  produces the exact set of audit records and S3 objects for a mixed inbox, then assert a
  **second run is a no-op** (idempotency) and `--force` overwrites.
- **CLI smoke:** invoke the `collect` entrypoint as a subprocess against the local
  doubles; assert exit codes, `--dry-run` writes no objects/state, and the run summary
  line is emitted.
- **PDF decryption:** decrypt a fixture password-protected PDF via a `pdf_password_ref`
  resolved from a fake secrets provider; assert plaintext bytes never touch disk.

Fixtures (sample `.eml` files, encrypted PDFs, config variants) live under `tests/fixtures/`.
Gmail/M365 OAuth flows are unit-tested with mocked token/HTTP layers; a manually-run,
credential-gated `@pytest.mark.live` suite (skipped in CI) validates against real
accounts on demand.

### 13.3 Static gates (run alongside tests)

`ruff` (lint) · `ruff format --check` · `mypy --strict` · `bandit` (security) ·
`pip-audit` (dependency CVEs). All are blocking in CI.

---

## 14. CI/CD pipeline

GitHub Actions (adjust runner syntax if using another CI). Two workflows: **CI** on every
push/PR, **release** on tag.

### 14.1 CI workflow (`.github/workflows/ci.yml`)

Triggers: `pull_request` and push to `main`. Matrix over Python `3.12` (add `3.13` when
adopted).

Jobs (fail-fast, independent where possible):

1. **lint** — `ruff check` + `ruff format --check`.
2. **type** — `mypy --strict`.
3. **security** — `bandit -r statement_collector` + `pip-audit`.
4. **unit** — `pytest -m "not integration and not live" --cov=statement_collector
   --cov-branch --cov-report=xml --cov-fail-under=100`. Upload coverage artifact.
5. **integration** — `pytest -m integration`, with service containers (MinIO + IMAP) or
   `moto`. Runs after unit passes.

All jobs blocking; branch protection requires the full set green before merge. Cache the
resolved virtualenv (e.g. keyed on the lockfile hash) for speed.

### 14.2 Release workflow (`.github/workflows/release.yml`)

Triggers: push of a `v*` tag (semver).

1. Re-run the full CI matrix (no releasing red code).
2. **Build** — `python -m build` (sdist + wheel).
3. **Container** — build the runtime image (the same entrypoint used by cron), tag with
   the release version and `latest`, push to the registry (GHCR/ECR).
4. **Provenance** — attach build attestation / SBOM (`syft`) to the release.
5. **Publish** — GitHub Release with changelog notes; optionally push the wheel to a
   private index.

Deployment target (cron host / ECS scheduled task / Lambda-on-schedule) pulls the tagged
image. Secrets are injected at runtime from the secrets manager — never baked into the
image or the repo.

### 14.3 Repository hygiene

- **Pre-commit** (`.pre-commit-config.yaml`): `ruff`, `ruff-format`, `mypy`, trailing
  whitespace, end-of-file, `check-yaml`. Mirrors the CI gates so failures surface locally.
- **Dependency updates:** Dependabot (or Renovate) for `pip` and GitHub Actions.
- **Lockfile:** pin dependencies (e.g. `uv`/`pip-tools`) so CI, containers, and dev are
  reproducible; CI keys its cache on the lockfile hash.

---

## 15. Phased build order

Thin, independently-shippable slices. **Every slice ends with its unit tests at 100%
coverage and its named integration test green** before the next begins — the "Test gate"
row is the definition of done, not an afterthought.

| # | Slice | Deliverable | Test gate |
|---|---|---|---|
| 0 | **Repo bootstrap** | Project scaffold (§5 tree as empty modules), `pyproject.toml`, lint/type/format config, `pre-commit`, CI skeleton (lint+type+empty pytest passing). | CI green on an empty suite; 100% gate active (trivially met). |
| 1 | **Models + enums** | `models.py` dataclasses/enums, `AuditRecord` schema (§8.2). | Unit: construction, serialisation round-trip, enum invariants. |
| 2 | **Config load/validate** | `config.py` pydantic models, timezone resolution. | Unit: valid/invalid configs, tz resolution, defaults. |
| 3 | **CLI + flag→config merge** | `cli.py`, `__main__.py`; parse flags, merge over config; no side effects yet. | Unit: arg parsing, flag precedence. Integration: CLI smoke (`--help`, exit codes). |
| 4 | **Secrets resolution** | `secrets.py` — resolve `*_ref` from env / secrets manager. | Unit: env + fake-secrets-manager paths, missing-ref error. |
| 5 | **State store** | `state.py` — JSONL shard read/write, seen-hash set build, malformed-shard tolerance. | Unit: round-trip, multi-shard merge, corrupt-line handling. |
| 6 | **Filename transform** | `transform.py` filename rendering only (no PDF yet): template fields, slug sanitising, `period` fallback, collision detection. | Unit: table-driven rendering + sanitisation + collision → `error`. |
| 7 | **Content hashing** | `transform.py` sha256 of raw bytes (pre-decrypt). | Unit: known-vector hashes, stability. |
| 8 | **S3 sink** | `s3sink.py` — conditional `PutObject If-None-Match`, SSE-KMS. | Unit (mocked boto). Integration: `moto`/MinIO — 412 path, KMS params, unreachable→fatal. |
| 9 | **Audit emit** | `audit.py` — build + append `AuditRecord` to shard via state store. | Unit: each `status` value; ts/run_id injected. |
| 10 | **Matching + extraction** | `matching.py` — `SenderRule` match, field extractors (literal/regex/fallback). | Unit: hit/miss matrix, extractor precedence. |
| 11 | **IMAP source** | `mail/imap.py` (+ `mail/base.py` protocol): date-bounded search, fetch, MIME parts. | Unit (mocked imap lib). Integration: containerised IMAP with seeded fixtures. |
| 12 | **Attachment acquirer** | `acquire.py` — attachment extractor; link-detect returns skip signal. | Unit: multipart extraction, link detection. |
| 13 | **Orchestrator (attachment path)** | `orchestrator.py` — per-mailbox→per-message loop wiring 5–12; idempotency + audit provable with IMAP + local S3. | Unit: loop control, skip/error branches. Integration: full run → records+objects; **second run no-op**; `--force` overwrite. |
| 14 | **Link-bank manual-assist** | `acquire.py`/orchestrator — `delivery: link` → `skipped_no_attachment` record. | Unit + integration: link bank produces actionable skip record, no download. |
| 15 | **PDF decryption** | `transform.py` decrypt via `pdf_password_ref`; stream, never spill plaintext to disk. | Unit: decrypt success/failure→`error`. Integration: encrypted fixture PDF, no disk artifact. |
| 16 | **Gmail source** | `mail/gmail.py` — OAuth/app-pw, server-side search quirks. | Unit: mocked token+API. Live (gated): real account. |
| 17 | **M365 source** | `mail/m365.py` — OAuth, Graph/IMAP search quirks. | Unit: mocked token+API. Live (gated): real account. |
| 18 | **`--dry-run` + `--force`** | Wire the two idempotency controls end to end (records to stdout, no side effects on dry-run). | Unit + integration: dry-run writes nothing; force overwrites. |
| 19 | **Run summary + operational logging** | Structured JSON stdout, per-run summary line (§10). | Unit: summary counts; log shape. |
| 20 | **Release packaging** | Runtime container (cron entrypoint), release workflow (§14.2), SBOM/provenance. | Release workflow dry-run on a pre-release tag. |

Idempotency and audit are exercised from slice 8 and fully provable at slice 13 — long
before all providers are in. Slices 1–13 are the critical path; 14–20 layer on without
disturbing the proven core.

---

## 16. Open items / future

- Alerting wrapper on `error` / `skipped_no_attachment` counts.
- Optional shard compaction if state volume grows.
- Statement-period parsing from PDF content (currently keyed off received date).
- Promoting link banks from manual-assist to automated download, if ever in scope.
