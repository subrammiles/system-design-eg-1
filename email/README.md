# Email System (Gmail-style), federated over real SMTP

Runnable implementation of the email system design. It runs **two independent mail
providers**, `alpha.test` and `beta.test`, on a private "internet". They know each other only
through **DNS** (MX, SPF, DKIM and DMARC records served by CoreDNS) and exchange mail over
**real SMTP**, exactly as Gmail and Outlook must:

> Google can't assume Microsoft exposes a Gmail HTTP API. Both speak SMTP, find each other via MX
> records, and rely on store-and-forward with retries.

**Stack:**
- Node.js: an HTTPS API, an MTA (`smtp-server` on 25 and 587), and a worker (delivery, indexing and the outbound MTA with `nodemailer`);
- PostgreSQL: the message store, mailbox index, delivery queue and full-text search;
- S3 (s3mock): content-addressed raw MIME and attachments;
- Redis: streams, pub/sub, the contacts trie and rate limits;
- `mailauth` for SPF, DKIM and DMARC.

## Architecture

```
            alpha.test                                                beta.test
 ┌──────────────────────────────┐        DNS (CoreDNS)        ┌──────────────────────────────┐
 │ web/mobile ─HTTPS─► api      │  MX  beta.test → mx.beta    │      api ◄─HTTPS─ web/mobile │
 │ Thunderbird ─587─► mta       │  TXT SPF  "ip4:<worker> -all"│      mta ◄─587─ Thunderbird  │
 │        │ compose+DKIM-sign   │  TXT DKIM default._domainkey │                              │
 │        ▼                     │  TXT DMARC p=reject|quarantine│                              │
 │ messages(once) + SENT entry  │                              │                              │
 │ deliveries (QUEUED) ──► worker ─MX lookup─► SMTP :25 STARTTLS ─► mta :25                    │
 │   250 → DELIVERED            │                              │  RCPT: relay? user? quota?   │
 │   5xx → BOUNCED + NDR        │                              │  DATA: SPF+DKIM+DMARC        │
 │   4xx/timeout → DEFERRED,    │                              │    p=reject → 550 now        │
 │       backoff, give up       │                              │  raw→S3, 250 queued          │
 │                              │                              │        ▼ Redis Stream        │
 │                              │                              │  worker: parse → message once│
 │                              │                              │   → spam → thread → mailbox  │
 │                              │                              │   → notify (SSE) → index     │
 └──────────────────────────────┘                              └──────────────────────────────┘
```

| Design topic | Code |
|---|---|
| SMTP server (MX :25, submission :587, STARTTLS) | [src/mta/server.js](src/mta/server.js) |
| Outbound MTA: MX lookup, SMTP client, retries, bounces | [src/worker/worker.js](src/worker/worker.js) |
| SPF / DKIM / DMARC | [src/domain/mailAuth.js](src/domain/mailAuth.js) |
| MIME composition (attachments base64, Bcc only in the envelope) | [src/domain/compose.js](src/domain/compose.js) |
| Send / receive pipelines, threads, quota, contacts | [src/shared/mailService.js](src/shared/mailService.js) |
| Spam scoring, search syntax, SMTP result classification | [src/domain/mail.js](src/domain/mail.js) |
| Content-addressed storage | [src/shared/blobStore.js](src/shared/blobStore.js) |
| REST API, labels, search, SSE | [src/api/server.js](src/api/server.js) |
| DNS zones, DKIM keys, TLS cert | [scripts/keygen.js](scripts/keygen.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Key design decisions

### Protocols: HTTPS for clients, SMTP between servers
| Path | Protocol |
|---|---|
| Web or mobile app to own provider | HTTPS (REST + Server-Sent Events) |
| Desktop client to own provider | SMTP submission on **587** (AUTH required, the From must match the login) |
| Provider to provider | SMTP on **25**, after a **DNS MX lookup** for the recipient's domain; opportunistic STARTTLS |
| Reading on multiple devices | Server-side state (IMAP model): read, labels and stars live on the server and changes are pushed to every device |

### Store-and-forward and delivery guarantees
- **The receiving MTA answers 250 only after the raw message is durable** in S3 and queued. After that, the message is its responsibility. So every check that can fail is done *before* 250:
  - relaying is refused for foreign domains, so this is **not an open relay**;
  - an unknown user gets **550 5.1.1**;
  - a full mailbox gets **552 5.2.2**, from the ESMTP `SIZE` parameter at RCPT and re-checked at end of DATA;
  - DMARC `p=reject` gets **550 5.7.1**.
- **The sending MTA** claims due deliveries with `FOR UPDATE SKIP LOCKED`, so several workers never double-send. It makes **one SMTP session per (message, recipient domain)** and classifies each recipient's result:
  - **2xx:** DELIVERED, with the MX host and server response recorded;
  - **5xx, or NXDOMAIN:** BOUNCED immediately, and a non-delivery report ("Undelivered Mail Returned to Sender") goes to the sender;
  - **4xx, connection refused or timeout:** DEFERRED, retried at `base × 4^(n−1)` (1 min, 4, 16, 64 in production; 2 s and 8 s in the demo), then bounced after the maximum attempts.
- **Bounces** use the null sender `<>`, so a bounce is never bounced (no loops).
- **At-least-once everywhere:** a message is deduped by `Message-ID`, and mailbox entries by the `(user, message)` primary key. Re-processing a delivery job never creates a second copy.
- **Idempotent API send** via the `Idempotency-Key` header.

### Authentication: SPF, DKIM, DMARC
- **Outgoing mail is DKIM-signed** (`rsa-sha256`, relaxed/relaxed). The public key is published at `default._domainkey.<domain>`.
- **Incoming mail is verified during the SMTP session:**
  - **SPF:** is the connecting IP allowed for the MAIL FROM domain? Each provider's SPF lists only its worker's IP.
  - **DKIM:** does the signature verify? Any change to the body or signed headers breaks it.
  - **DMARC:** does SPF or DKIM pass *aligned* with the visible From domain? If not, the From domain's policy applies: **alpha.test is `p=reject`** (refused at SMTP time), and **beta.test is `p=quarantine`** (delivered to Spam).
- Results are stored per message and added to the raw message as `Received-SPF` and `Authentication-Results` headers.

### Store once, reference many (the "storage paradox")
- **`messages`** is the immutable store: **one row per message**, however many recipients. The raw MIME lives in S3 under its SHA-256.
- **`mailbox`** is the per-user index: a tiny `(user, message, thread, labels[], read, starred)` row per recipient. A message to 50 people is 1 body plus 50 small rows.
- **Attachments are content-addressed:** the same PDF uploaded twice, or received by many people, is one S3 object (`blobs.ref_count`).
- Objects are **gzip-compressed at rest**.

### Organization
- **Labels, not folders:** a many-to-many `labels[]` array with a GIN index.
  - System labels: INBOX, SENT, SPAM and TRASH. Custom labels are per user.
  - Archive means removing INBOX; trash means adding TRASH.
- **Threads:** per user, joined through `In-Reply-To` / `References` Message-IDs. A reply lands in the same conversation on both providers.
- **Search** is an asynchronous indexing pipeline: delivery publishes to a stream, and the indexer builds a weighted `tsvector` (subject A, people B, body C, attachment names D). It's PostgreSQL full-text search standing in for Elasticsearch.
  - Gmail operators work: `from:` `to:` `subject:` `label:`/`in:` `is:unread` `is:starred` `has:attachment` and `"phrases"`.
  - Spam and Trash are excluded unless asked for.
- **Contact autocomplete** is a Redis sorted set used as a prefix trie (`ZRANGEBYLEX`), filled from people you receive mail from.
- **Real-time:** new mail and every read or label change are pushed over SSE to all of the user's open apps. Mobile push would carry only a "sync" hint, never the mail itself.

### Spam: multiple layers
- **Score** = authentication results (DMARC, SPF, DKIM) + content rules (scam phrases, a shouting subject) + **user feedback**.
  - "Report spam" blocks that sender for that user.
  - "Not spam" allows them, capping the score below the threshold.
- A DMARC `quarantine` verdict always goes to Spam.

### Limits
- 25 MB per message.
- A per-user storage quota, enforced at SMTP time and on send.
- A send rate per user per minute, and an SMTP connection rate per IP.

## Data model (per provider)
| Table | Purpose |
|---|---|
| `users` | address, quota, used bytes |
| `messages` | immutable store: one row per Message-ID; headers, text/html, raw S3 key, auth results, spam score, `search_vector` |
| `mailbox` | per-user index `PRIMARY KEY (user_id, message_pk)`: thread, labels[], read, starred |
| `threads` | per-user conversations |
| `blobs`, `attachments`, `uploads` | content-addressed objects and their references |
| `deliveries` | outbound queue: one row per remote recipient; status, attempts, next attempt, MX host, last SMTP response |
| `user_labels`, `sender_feedback` | custom labels; spam feedback |

## Run it

```bash
docker compose up -d --build     # keygen → CoreDNS → postgres/redis/s3 → 2 × (api, mta, worker)
# Port clash? PG_HOST_PORT=5436 docker compose up -d --build

npm install
npm test                         # 9 tests incl. real DKIM sign/verify, SPF and DMARC with a fake DNS
PG=postgres://mail:mail@localhost:5432 npm run demo
docker compose logs -f alpha-worker beta-mta    # watch SMTP deliveries, retries, auth verdicts
```

| Provider | API | SMTP (MX) | Submission |
|---|---|---|---|
| alpha.test | http://localhost:3101 | localhost:2525 | localhost:5871 |
| beta.test | http://localhost:3102 | localhost:2526 | localhost:5872 |

Any SMTP client works, for example Thunderbird on port 5872 with user `bob…@beta.test` and the API token as the password.

### What the demo verifies (all passing, repeatable)
| Scenario | Result |
|---|---|
| alice@alpha → bob@beta | MX lookup, SMTP with STARTTLS, `spf=pass dkim=pass dmarc=pass`. Alpha records `DELIVERED via mx.beta.test "250 … queued as …"` |
| Bob replies | One conversation with 2 messages on both sides |
| alice → carol (same provider) | Internal delivery, no SMTP hop |
| One mail to 3 recipients + attachment | 1 `messages` row per provider. Same PDF uploaded twice is stored once. Byte-identical download. Bcc invisible |
| Bcc to a nonexistent user | 550 at RCPT, then an NDR in Alice's inbox |
| `@nowhere.test` | NXDOMAIN, bounced on attempt 1 |
| `@flaky.test` (MX down) | DEFERRED, then retries after 2 s and 8 s, then BOUNCED after 3 attempts |
| Mail to a full mailbox | 552 5.2.2, bounced |
| Forged alice@alpha.test from an unauthorized IP | **550 5.7.1** (alpha DMARC p=reject) |
| Forged dave@beta.test to Bob | Accepted, but put in **Spam** (beta DMARC p=quarantine) |
| Using beta to relay to alpha | 550 Relaying denied |
| "You WON the lottery… wire transfer" | Spam (score 6, with reasons). After "Not spam", the next one goes to Inbox |
| Submission on :587 | AUTH, then DKIM-signed and delivered. Sending as someone else gets 553 |
| Idempotency-Key retry | Same message, one delivery |
| Delivery job processed twice | Still exactly 1 copy |
| Labels, star, read, archive | Pushed to the user's other devices via SSE. Archived mail is still under its label |
| `quarterly revenue has:attachment from:alice` | Finds the Q3 report. `is:unread kickoff` returns 0 after reading |
| Autocomplete "ali" | `Alice <alice…@alpha.test>` |

### Bugs found while building, fixed
- **Wrong HELO identity.** `smtp-server` exposes the EHLO name as `session.hostNameAppearsAs`; I had used a non-existent property. The receiver fell back to the client's reverse-DNS name, so SPF's HELO identity and the `Received:` header were wrong.
- **Silently dropped mail.** A remote message to a full mailbox was accepted with 250 and then dropped by the worker, because there was no path back to the sender. Quota is now enforced before 250: the worker declares `SIZE=` so the receiver can refuse at RCPT, and DATA is re-checked.
- **Consumers stalling each other.** The inbound and index consumers shared one Redis connection while doing `XREADGROUP BLOCK 2000`, so each could stall the other (and delivery's own Redis calls) for up to 2 s. Each blocking reader now has its own connection. Found while building the flight-booking project, where the same mistake stalled a waiting room.

## Scaling notes (from the design)
- **Partition by `user_id`:** the mailbox, threads and quota of a user live on one shard. The message store (immutable, key = message id) suits Cassandra or Bigtable at petabyte scale, and the raw MIME and attachments are already in object storage.
- **Search:** replace PostgreSQL full-text search with an Elasticsearch-style cluster fed by the same index stream. Index recent mail first for freshness.
- **Cold storage:** move old raw messages to cheaper storage classes, and keep metadata hot.
- **Stateless tiers:** MTAs and workers are stateless and scale horizontally. Outbound workers share the queue through `SKIP LOCKED`, and inbound workers share it through stream consumer groups.

## Not implemented / simplifications
- **No IMAP or POP3 server.** The REST API plus SSE plays the IMAP role for sync.
- **Partial quota at DATA:** if only *some* recipients are over quota there, they are dropped without an NDR. A full MTA would accept and bounce them, or use per-recipient LMTP replies.
- **TLS is opportunistic** with a self-signed certificate. MTA-STS or DANE would enforce it.
- **Spam is rule-based** plus feedback, with no ML model.
- **Media:** no multipart or chunked attachment upload, and no DMARC aggregate reports, ARC or BIMI.
- **Auth** is an HMAC token, used as both the API key and the SMTP app password.
