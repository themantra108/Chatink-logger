"""Gmail SMTP alerts. App password comes from the environment, never from git."""

from __future__ import annotations

import os
import smtplib
from email.message import EmailMessage


def gmail_configured() -> bool:
    user = os.environ.get("GMAIL_ADDRESS", "").strip()
    password = os.environ.get("GMAIL_APP_PASSWORD", "").strip()
    to = (os.environ.get("ALERT_EMAIL") or user).strip()
    return bool(user and password and to)


def send_gmail(subject: str, body: str) -> bool:
    """Send one alert. Missing Gmail secrets skip the send instead of failing the job."""
    user = os.environ.get("GMAIL_ADDRESS", "").strip()
    password = os.environ.get("GMAIL_APP_PASSWORD", "").strip()
    to = (os.environ.get("ALERT_EMAIL") or user).strip()
    if not user or not password or not to:
        print("Gmail secrets missing; email skipped.")
        return False
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = user
    msg["To"] = to
    msg.set_content(body)
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as smtp:
        smtp.starttls()
        smtp.login(user, password)
        smtp.send_message(msg)
    return True
