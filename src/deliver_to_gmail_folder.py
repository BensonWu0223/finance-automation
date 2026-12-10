#!/usr/bin/env python3
"""Deliver an HTML briefing directly into a Gmail label/folder via IMAP APPEND,
and optionally prune briefings older than N days (moving to Trash safely).

- Delivery places the message directly inside the specified Gmail label (e.g.
  '每日早報') as a real, unread, non-draft email.
- Pruning (`--prune-older-than-days 7`, optionally with `--prune-only` so it can
  run strictly AFTER Google Drive backup succeeds) only touches messages whose
  Subject starts with known briefing prefixes and moves them to Gmail Trash
  (30-day recoverable safety net), checking both the target label and Drafts.

Reads GMAIL_USER and GMAIL_APP_PASSWORD from environment variables or a local
gitignored `.env` file in the project root.
"""

from __future__ import annotations

import argparse
import base64
import imaplib
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from email.header import decode_header
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = PROJECT_ROOT / ".env"

BRIEFING_SUBJECT_PREFIXES = (
    "[早報]",
    "[盤前]",
    "[週報]",
    "[國際金融早報]",
)

IMAP_MONTHS = (
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
)


def load_dotenv(env_path: Path) -> None:
    """Load simple KEY=VALUE pairs from `.env` without overriding existing env vars."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if key and key not in os.environ:
            os.environ[key] = value


def encode_mutf7(text: str) -> str:
    """Encode a Unicode string to IMAP Modified UTF-7 (RFC 3501 Section 5.1.3)."""
    out: list[str] = []
    non_ascii: list[str] = []

    def flush_non_ascii() -> None:
        if not non_ascii:
            return
        chunk = "".join(non_ascii).encode("utf-16-be")
        b64 = base64.b64encode(chunk).decode("ascii").rstrip("=").replace("/", ",")
        out.append(f"&{b64}-")
        non_ascii.clear()

    for ch in text:
        code = ord(ch)
        if 0x20 <= code <= 0x7E:
            flush_non_ascii()
            if ch == "&":
                out.append("&-")
            else:
                out.append(ch)
        else:
            non_ascii.append(ch)

    flush_non_ascii()
    return "".join(out)


def decode_mime_subject(raw_header_bytes: bytes) -> str:
    """Decode an IMAP RFC822 Subject header line into a clean Unicode string."""
    text = raw_header_bytes.decode("utf-8", errors="replace")
    # Extract everything after "Subject:" (supporting folded multi-line headers)
    match = re.search(r"(?im)^Subject:\s*(.*(?:\r?\n[ \t]+.*)*)", text)
    if not match:
        return ""
    unfolded = re.sub(r"\r?\n[ \t]+", " ", match.group(1)).strip()
    parts: list[str] = []
    for chunk, charset in decode_header(unfolded):
        if isinstance(chunk, bytes):
            parts.append(chunk.decode(charset or "utf-8", errors="replace"))
        else:
            parts.append(str(chunk))
    return "".join(parts).strip()


def is_briefing_subject(subject: str) -> bool:
    """Return True only when the decoded Subject matches one of our exact briefing prefixes."""
    stripped = subject.strip()
    return any(stripped.startswith(prefix) for prefix in BRIEFING_SUBJECT_PREFIXES)


def build_email_message(
    sender_and_recipient: str,
    subject: str,
    html_body: str,
    plain_fallback: str | None = None,
) -> EmailMessage:
    msg = EmailMessage()
    msg["From"] = f"國際金融每日早報 <{sender_and_recipient}>"
    msg["To"] = sender_and_recipient
    msg["Subject"] = subject
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid(domain="finance-automation.local")
    msg.set_content(plain_fallback or "請使用支援 HTML 的郵件檢視器閱讀《國際金融每日早報》。")
    msg.add_alternative(html_body, subtype="html")
    return msg


def _find_special_mailbox(imap: imaplib.IMAP4_SSL, special_flag: str) -> str | None:
    """Find a Gmail special-use mailbox (e.g. '\\Trash', '\\Drafts') via LIST."""
    status, lines = imap.list()
    if status != "OK" or not lines:
        return None
    for raw in lines:
        if not isinstance(raw, bytes):
            continue
        decoded = raw.decode("ascii", errors="replace")
        if special_flag.lower() not in decoded.lower():
            continue
        # Format: (<flags>) "<delim>" "<mailbox>"  OR  (<flags>) "<delim>" <mailbox>
        m = re.search(r'\)\s+"[^"]+"\s+(".*?"|\S+)\s*$', decoded)
        if m:
            name = m.group(1).strip()
            if not (name.startswith('"') and name.endswith('"')):
                name = f'"{name}"'
            return name
    return None


def _format_imap_date(dt: datetime) -> str:
    return f"{dt.day:02d}-{IMAP_MONTHS[dt.month - 1]}-{dt.year}"


def _prune_mailbox(
    imap: imaplib.IMAP4_SSL,
    mailbox_quoted: str,
    trash_mailbox: str,
    before_date_str: str,
) -> int:
    """Move briefing emails strictly older than `before_date_str` in `mailbox_quoted` to Trash."""
    status, _ = imap.select(mailbox_quoted, readonly=False)
    if status != "OK":
        return 0

    search_status, search_data = imap.uid("SEARCH", None, "BEFORE", before_date_str)
    if search_status != "OK" or not search_data or not search_data[0]:
        return 0

    uids = search_data[0].decode("ascii", errors="replace").split()
    moved = 0
    for uid in uids:
        fetch_status, msg_data = imap.uid(
            "FETCH", uid, "(BODY.PEEK[HEADER.FIELDS (SUBJECT)])"
        )
        if fetch_status != "OK" or not msg_data:
            continue
        raw_hdr = b""
        for item in msg_data:
            if isinstance(item, tuple) and len(item) >= 2 and isinstance(item[1], bytes):
                raw_hdr += item[1]
        subject = decode_mime_subject(raw_hdr)
        if not is_briefing_subject(subject):
            continue

        copy_status, _ = imap.uid("COPY", uid, trash_mailbox)
        if copy_status == "OK":
            imap.uid("STORE", uid, "+FLAGS.SILENT", r"(\Deleted)")
            moved += 1

    if moved > 0:
        imap.expunge()
    return moved


def append_to_gmail_folder(
    gmail_user: str,
    app_password: str,
    label_name: str,
    subject: str,
    html_body: str,
) -> None:
    mailbox_mutf7 = encode_mutf7(label_name)
    mailbox_quoted = f'"{mailbox_mutf7}"'
    msg = build_email_message(gmail_user, subject, html_body)

    with imaplib.IMAP4_SSL("imap.gmail.com", 993) as imap:
        imap.login(gmail_user, app_password)

        status, _ = imap.select(mailbox_quoted, readonly=True)
        if status != "OK":
            create_status, create_data = imap.create(mailbox_quoted)
            if create_status != "OK":
                raise RuntimeError(
                    f"Failed to create Gmail label '{label_name}': {create_status} {create_data}"
                )

        append_status, append_data = imap.append(
            mailbox_quoted,
            "",
            imaplib.Time2Internaldate(time.time()),
            msg.as_bytes(),
        )
        if append_status != "OK":
            raise RuntimeError(
                f"IMAP APPEND to '{label_name}' failed: {append_status} {append_data}"
            )


def prune_old_briefings(
    gmail_user: str,
    app_password: str,
    label_name: str,
    older_than_days: int = 7,
    include_drafts: bool = True,
) -> tuple[int, int]:
    """Move briefing emails older than `older_than_days` from target label and Drafts to Trash."""
    cutoff_dt = datetime.now(timezone(timedelta(hours=8))) - timedelta(days=older_than_days)
    before_str = _format_imap_date(cutoff_dt)
    mailbox_quoted = f'"{encode_mutf7(label_name)}"'

    with imaplib.IMAP4_SSL("imap.gmail.com", 993) as imap:
        imap.login(gmail_user, app_password)

        trash_mailbox = _find_special_mailbox(imap, r"\Trash") or '"[Gmail]/Trash"'
        pruned_label = _prune_mailbox(imap, mailbox_quoted, trash_mailbox, before_str)

        pruned_drafts = 0
        if include_drafts:
            drafts_mailbox = _find_special_mailbox(imap, r"\Drafts")
            if drafts_mailbox:
                pruned_drafts = _prune_mailbox(imap, drafts_mailbox, trash_mailbox, before_str)

    return pruned_label, pruned_drafts


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Deliver an HTML report to a Gmail folder via IMAP APPEND and/or prune old briefings."
    )
    parser.add_argument("--subject", help="Email subject line (required unless --prune-only)")
    parser.add_argument("--html-file", help="Path to UTF-8 HTML body file (required unless --prune-only)")
    parser.add_argument("--label", default="每日早報", help="Target Gmail label/folder name")
    parser.add_argument(
        "--prune-older-than-days",
        type=int,
        default=None,
        help="Move briefing emails older than N days from --label (and Drafts) to Trash",
    )
    parser.add_argument(
        "--prune-only",
        action="store_true",
        help="Skip delivery and only run pruning (ideal to run strictly after Drive backup succeeds)",
    )
    parser.add_argument(
        "--env-file",
        default=str(DEFAULT_ENV_PATH),
        help="Optional path to .env file containing GMAIL_USER and GMAIL_APP_PASSWORD",
    )
    args = parser.parse_args()

    load_dotenv(Path(args.env_file))

    gmail_user = os.environ.get("GMAIL_USER", "").strip()
    app_password = os.environ.get("GMAIL_APP_PASSWORD", "").replace(" ", "").strip()

    if not gmail_user or not app_password:
        print(
            "ERROR: Missing GMAIL_USER or GMAIL_APP_PASSWORD. "
            f"Please configure them in {args.env_file} (gitignored) or environment variables.",
            file=sys.stderr,
        )
        return 1

    if not args.prune_only:
        if not args.subject or not args.html_file:
            print("ERROR: --subject and --html-file are required unless --prune-only is set.", file=sys.stderr)
            return 1
        html_path = Path(args.html_file)
        if not html_path.is_file():
            print(f"ERROR: HTML file not found: {html_path}", file=sys.stderr)
            return 1
        html_body = html_path.read_text(encoding="utf-8")
        append_to_gmail_folder(
            gmail_user=gmail_user,
            app_password=app_password,
            label_name=args.label,
            subject=args.subject,
            html_body=html_body,
        )
        print(
            f"Delivered briefing to Gmail label '{args.label}' for {gmail_user} | Subject: {args.subject}"
        )

    if args.prune_older_than_days is not None:
        if args.prune_older_than_days < 1:
            print("ERROR: --prune-older-than-days must be >= 1", file=sys.stderr)
            return 1
        pruned_label, pruned_drafts = prune_old_briefings(
            gmail_user=gmail_user,
            app_password=app_password,
            label_name=args.label,
            older_than_days=args.prune_older_than_days,
            include_drafts=True,
        )
        print(
            f"Pruned briefings older than {args.prune_older_than_days}d -> "
            f"label '{args.label}': {pruned_label}, Drafts: {pruned_drafts} (moved to Trash)"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
