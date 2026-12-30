"""Gmail SMTP alerts. App password comes from the environment, never from git."""

from __future__ import annotations

import os
import smtplib
from email.message import EmailMessage


def send_gmail(subject: str, body: str) -> None:
    user = os.environ.get("GMAIL_ADDRESS", "")
    password = os.environ.get("GMAIL_APP_PASSWORD", "")
    to = os.environ.get("ALERT_EMAIL") or user
    if not user or not password or not to:
        raise RuntimeError("GMAIL_ADDRESS, GMAIL_APP_PASSWORD and ALERT_EMAIL (or GMAIL_ADDRESS) must be set.")
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = user
    msg["To"] = to
    msg.set_content(body)
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as smtp:
        smtp.starttls()
        smtp.login(user, password)
        smtp.send_message(msg)
