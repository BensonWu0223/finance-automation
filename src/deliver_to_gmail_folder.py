#!/usr/bin/env python3
"""Deliver an HTML briefing directly into a Gmail label/folder via IMAP APPEND.

Places the message directly inside the specified Gmail label (e.g. '每日早報')
as a real, unread, non-draft email — never touching Drafts and requiring no
manual Gmail filters.

Reads GMAIL_USER and GMAIL_APP_PASSWORD from environment variables or a local
gitignored `.env` file in the project root.
"""

from __future__ import annotations

import argparse
import base64
import imaplib
import os
import sys
import time
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = PROJECT_ROOT / ".env"


def load_dotenv(env_path: Path) -> None:
    """Load simple KEY=VALUE pairs from `.env` without overriding existing env vars."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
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


def append_to_gmail_folder(
    gmail_user: str,
    app_password: str,
    label_name: str,
    subject: str,
    html_body: str,
) -> None:
    mailbox_mutf7 = encode_mutf7(label_name)
    # Quote mailbox name in case it contains spaces or special IMAP characters
    mailbox_quoted = f'"{mailbox_mutf7}"'
    msg = build_email_message(gmail_user, subject, html_body)

    with imaplib.IMAP4_SSL("imap.gmail.com", 993) as imap:
        imap.login(gmail_user, app_password)

        # Ensure the label exists; create it automatically if missing
        status, _ = imap.select(mailbox_quoted, readonly=True)
        if status != "OK":
            create_status, create_data = imap.create(mailbox_quoted)
            if create_status != "OK":
                raise RuntimeError(
                    f"Failed to create Gmail label '{label_name}': {create_status} {create_data}"
                )

        # Empty flags ("") => UNREAD, NOT DRAFT, directly inside the target Gmail label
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


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Deliver an HTML report directly into a Gmail label/folder via IMAP APPEND."
    )
    parser.add_argument("--subject", required=True, help="Email subject line")
    parser.add_argument("--html-file", required=True, help="Path to UTF-8 HTML body file")
    parser.add_argument("--label", default="每日早報", help="Target Gmail label/folder name")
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
    print(f"Delivered briefing to Gmail label '{args.label}' for {gmail_user} | Subject: {args.subject}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
