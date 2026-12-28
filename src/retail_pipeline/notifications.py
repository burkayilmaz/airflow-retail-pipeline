"""Failure notifications for Airflow task callbacks (Slack webhook and/or SMTP email).

The callback is deliberately defensive: a notification failure must never mask the original
task failure or prevent Airflow from recording it.
"""

from __future__ import annotations

import logging
import os
import smtplib
from collections.abc import Mapping
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Any

import requests

logger = logging.getLogger(__name__)

DEFAULT_SMTP_PORT = 587
MAX_ERROR_CHARS = 1500
EMAIL_SUBJECT = "[retail-pipeline] Airflow task failed"


@dataclass(frozen=True)
class AlertSettings:
    """Alert channel configuration loaded from RETAIL_ALERT_* environment variables."""

    webhook_url: str | None = None
    email_to: tuple[str, ...] = ()
    email_from: str | None = None
    smtp_host: str | None = None
    smtp_port: int = DEFAULT_SMTP_PORT
    smtp_user: str | None = None
    smtp_password: str | None = None
    smtp_starttls: bool = True

    @property
    def email_enabled(self) -> bool:
        return bool(self.email_to and self.email_from and self.smtp_host)


def _parse_recipients(value: str | None) -> tuple[str, ...]:
    if not value:
        return ()
    return tuple(address.strip() for address in value.split(",") if address.strip())


def load_alert_settings(environ: Mapping[str, str] | None = None) -> AlertSettings:
    """Build alert settings from the environment (or a supplied mapping for tests)."""
    env = os.environ if environ is None else environ
    port_raw = (env.get("RETAIL_ALERT_SMTP_PORT") or str(DEFAULT_SMTP_PORT)).strip()
    try:
        smtp_port = int(port_raw)
    except ValueError:
        logger.warning(
            "Invalid RETAIL_ALERT_SMTP_PORT=%r; falling back to %s",
            port_raw,
            DEFAULT_SMTP_PORT,
        )
        smtp_port = DEFAULT_SMTP_PORT
    starttls_raw = (env.get("RETAIL_ALERT_SMTP_STARTTLS") or "true").strip().lower()
    return AlertSettings(
        webhook_url=(env.get("RETAIL_ALERT_WEBHOOK_URL") or "").strip() or None,
        email_to=_parse_recipients(env.get("RETAIL_ALERT_EMAIL_TO")),
        email_from=(env.get("RETAIL_ALERT_EMAIL_FROM") or "").strip() or None,
        smtp_host=(env.get("RETAIL_ALERT_SMTP_HOST") or "").strip() or None,
        smtp_port=smtp_port,
        smtp_user=(env.get("RETAIL_ALERT_SMTP_USER") or "").strip() or None,
        smtp_password=env.get("RETAIL_ALERT_SMTP_PASSWORD") or None,
        smtp_starttls=starttls_raw not in {"0", "false", "no", "off"},
    )


def _attr(obj: Any, name: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


def build_failure_message(context: Mapping[str, Any]) -> str:
    """Render a compact failure summary from an Airflow callback context."""
    ti = context.get("task_instance")
    dag_id = _attr(context.get("dag"), "dag_id") or context.get("dag_id") or "unknown"
    task_id = (
        _attr(ti, "task_id")
        or _attr(context.get("task"), "task_id")
        or context.get("task_id")
        or "unknown"
    )
    run_id = context.get("run_id") or _attr(ti, "run_id") or "unknown"
    logical_date = (
        context.get("ds")
        or context.get("logical_date")
        or context.get("execution_date")
        or "unknown"
    )
    try_number = _attr(ti, "try_number") or context.get("try_number")
    max_tries = _attr(ti, "max_tries") or context.get("max_tries")
    if try_number and max_tries:
        attempt = f"{try_number}/{max_tries}"
    elif try_number:
        attempt = str(try_number)
    else:
        attempt = "unknown"

    exception = context.get("exception")
    if exception is not None:
        error = f"{type(exception).__name__}: {exception}"
    else:
        error = str(context.get("error") or "no exception details")
    if len(error) > MAX_ERROR_CHARS:
        error = error[: MAX_ERROR_CHARS - 1] + "…"

    lines = [
        "Airflow task failed",
        f"DAG: {dag_id}",
        f"Task: {task_id}",
        f"Run: {run_id}",
        f"Logical date: {logical_date}",
        f"Attempt: {attempt}",
        f"Error: {error}",
    ]
    log_url = _attr(ti, "log_url") or context.get("log_url")
    if log_url:
        lines.append(f"Logs: {log_url}")
    return "\n".join(lines)


def send_slack_alert(message: str, settings: AlertSettings, timeout: int = 10) -> bool:
    """POST the failure summary to a Slack incoming webhook."""
    if not settings.webhook_url:
        return False
    try:
        response = requests.post(
            settings.webhook_url,
            json={"text": message},
            timeout=timeout,
        )
        response.raise_for_status()
    except requests.RequestException as exc:
        logger.warning("Slack failure alert could not be delivered: %s", exc)
        return False
    logger.info("Sent Slack failure alert")
    return True


def send_email_alert(message: str, settings: AlertSettings, timeout: int = 10) -> bool:
    """Send the failure summary over SMTP (STARTTLS and optional login)."""
    if not settings.email_enabled:
        return False
    email = EmailMessage()
    email["Subject"] = EMAIL_SUBJECT
    email["From"] = settings.email_from
    email["To"] = ", ".join(settings.email_to)
    email.set_content(message)
    try:
        with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=timeout) as smtp:
            if settings.smtp_starttls:
                smtp.starttls()
            if settings.smtp_user and settings.smtp_password:
                smtp.login(settings.smtp_user, settings.smtp_password)
            smtp.send_message(email)
    except (OSError, smtplib.SMTPException) as exc:
        logger.warning("Email failure alert could not be delivered: %s", exc)
        return False
    logger.info("Sent email failure alert to %s", ", ".join(settings.email_to))
    return True


def notify_failure(context: Mapping[str, Any], settings: AlertSettings | None = None) -> None:
    """Airflow ``on_failure_callback``: notify configured channels without raising."""
    try:
        settings = settings or load_alert_settings()
    except Exception:
        logger.exception("Could not load failure alert settings")
        return

    if settings.email_to and not settings.email_enabled:
        logger.warning(
            "Email alert skipped: RETAIL_ALERT_EMAIL_FROM and RETAIL_ALERT_SMTP_HOST required"
        )
    if not settings.webhook_url and not settings.email_enabled:
        logger.info("Failure alert skipped: no RETAIL_ALERT_* channels configured")
        return

    try:
        message = build_failure_message(context)
    except Exception:
        logger.exception("Could not build failure alert message")
        return

    if settings.webhook_url:
        try:
            send_slack_alert(message, settings)
        except Exception:
            logger.exception("Unexpected error while sending Slack failure alert")
    if settings.email_enabled:
        try:
            send_email_alert(message, settings)
        except Exception:
            logger.exception("Unexpected error while sending email failure alert")
