"""Tests for Airflow failure notifications (Slack webhook + SMTP email)."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
import responses

from retail_pipeline import notifications
from retail_pipeline.notifications import (
    MAX_ERROR_CHARS,
    AlertSettings,
    build_failure_message,
    load_alert_settings,
    notify_failure,
    send_email_alert,
    send_slack_alert,
)

WEBHOOK_URL = "https://hooks.slack.test/services/T000/B000/XXXX"


def sample_context(exception: BaseException | None = None) -> dict[str, Any]:
    return {
        "dag": SimpleNamespace(dag_id="retail_analytics_pipeline"),
        "task_instance": SimpleNamespace(
            task_id="dbt_build",
            run_id="scheduled__2026-12-28T00:00:00+00:00",
            try_number=3,
            max_tries=3,
            log_url="http://localhost:8080/taskinstance/?dag_id=retail_analytics_pipeline",
        ),
        "ds": "2026-12-28",
        "exception": exception or RuntimeError("dbt build failed with exit code 2"),
    }


def make_fake_smtp(fail: Exception | None = None):
    instances: list[Any] = []

    class FakeSMTP:
        def __init__(self, host: str, port: int, timeout: int | None = None):
            self.host = host
            self.port = port
            self.timeout = timeout
            self.started_tls = False
            self.login_calls: list[tuple[str, str]] = []
            self.sent: list[Any] = []
            instances.append(self)
            if fail is not None:
                raise fail

        def __enter__(self) -> FakeSMTP:
            return self

        def __exit__(self, *args: object) -> bool:
            return False

        def starttls(self) -> None:
            self.started_tls = True

        def login(self, user: str, password: str) -> None:
            self.login_calls.append((user, password))

        def send_message(self, message: Any) -> None:
            self.sent.append(message)

    return FakeSMTP, instances


# ---------------------------------------------------------------------------
# Settings and message building
# ---------------------------------------------------------------------------
def test_load_alert_settings_reads_env_mapping() -> None:
    settings = load_alert_settings(
        {
            "RETAIL_ALERT_WEBHOOK_URL": WEBHOOK_URL,
            "RETAIL_ALERT_EMAIL_TO": " ops@example.com , data@example.com ",
            "RETAIL_ALERT_EMAIL_FROM": "alerts@example.com",
            "RETAIL_ALERT_SMTP_HOST": "smtp.example.com",
            "RETAIL_ALERT_SMTP_PORT": "2525",
            "RETAIL_ALERT_SMTP_USER": "mailer",
            "RETAIL_ALERT_SMTP_PASSWORD": "secret",
            "RETAIL_ALERT_SMTP_STARTTLS": "false",
        }
    )

    assert settings.webhook_url == WEBHOOK_URL
    assert settings.email_to == ("ops@example.com", "data@example.com")
    assert settings.email_from == "alerts@example.com"
    assert settings.smtp_host == "smtp.example.com"
    assert settings.smtp_port == 2525
    assert settings.smtp_user == "mailer"
    assert settings.smtp_password == "secret"
    assert settings.smtp_starttls is False
    assert settings.email_enabled is True


def test_load_alert_settings_defaults_and_invalid_port_fallback() -> None:
    default = load_alert_settings({})
    assert default.webhook_url is None
    assert default.email_to == ()
    assert default.email_enabled is False
    assert default.smtp_port == 587
    assert default.smtp_starttls is True

    invalid_port = load_alert_settings({"RETAIL_ALERT_SMTP_PORT": "not-a-port"})
    assert invalid_port.smtp_port == 587


def test_build_failure_message_includes_airflow_context() -> None:
    message = build_failure_message(sample_context())

    assert "Airflow task failed" in message
    assert "DAG: retail_analytics_pipeline" in message
    assert "Task: dbt_build" in message
    assert "Run: scheduled__2026-12-28T00:00:00+00:00" in message
    assert "Logical date: 2026-12-28" in message
    assert "Attempt: 3/3" in message
    assert "Error: RuntimeError: dbt build failed with exit code 2" in message
    assert "Logs: http://localhost:8080/taskinstance/" in message


def test_build_failure_message_handles_missing_context_and_truncates_long_errors() -> None:
    empty = build_failure_message({})
    assert "DAG: unknown" in empty
    assert "Task: unknown" in empty
    assert "Attempt: unknown" in empty
    assert "no exception details" in empty
    assert "Logs:" not in empty

    long_error = build_failure_message(sample_context(ValueError("x" * 5000)))
    error_line = next(line for line in long_error.splitlines() if line.startswith("Error: "))
    assert error_line.endswith("…")
    assert len(error_line) == len("Error: ") + MAX_ERROR_CHARS
    assert len(long_error) < 2000


# ---------------------------------------------------------------------------
# Channel senders
# ---------------------------------------------------------------------------
@responses.activate
def test_send_slack_alert_posts_text_payload() -> None:
    responses.add(responses.POST, WEBHOOK_URL, json={"ok": True}, status=200)
    settings = AlertSettings(webhook_url=WEBHOOK_URL)

    assert send_slack_alert("pipeline failed", settings) is True

    assert len(responses.calls) == 1
    request = responses.calls[0].request
    assert request.url == WEBHOOK_URL
    assert json.loads(request.body) == {"text": "pipeline failed"}


@responses.activate
def test_send_slack_alert_returns_false_on_http_error() -> None:
    responses.add(responses.POST, WEBHOOK_URL, json={"ok": False}, status=500)
    settings = AlertSettings(webhook_url=WEBHOOK_URL)

    assert send_slack_alert("pipeline failed", settings) is False


def test_send_email_alert_uses_starttls_login_and_sends(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_smtp, instances = make_fake_smtp()
    monkeypatch.setattr(notifications.smtplib, "SMTP", fake_smtp)
    settings = AlertSettings(
        email_to=("ops@example.com", "data@example.com"),
        email_from="alerts@example.com",
        smtp_host="smtp.example.com",
        smtp_port=2525,
        smtp_user="mailer",
        smtp_password="secret",
    )

    assert send_email_alert("pipeline failed", settings) is True

    assert len(instances) == 1
    smtp = instances[0]
    assert (smtp.host, smtp.port) == ("smtp.example.com", 2525)
    assert smtp.started_tls is True
    assert smtp.login_calls == [("mailer", "secret")]
    assert len(smtp.sent) == 1
    email = smtp.sent[0]
    assert email["Subject"] == "[retail-pipeline] Airflow task failed"
    assert email["From"] == "alerts@example.com"
    assert email["To"] == "ops@example.com, data@example.com"
    assert "pipeline failed" in email.get_content()


def test_send_email_alert_skips_starttls_and_login_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_smtp, instances = make_fake_smtp()
    monkeypatch.setattr(notifications.smtplib, "SMTP", fake_smtp)
    settings = AlertSettings(
        email_to=("ops@example.com",),
        email_from="alerts@example.com",
        smtp_host="smtp.example.com",
        smtp_starttls=False,
    )

    assert send_email_alert("pipeline failed", settings) is True

    smtp = instances[0]
    assert smtp.started_tls is False
    assert smtp.login_calls == []
    assert len(smtp.sent) == 1


def test_send_email_alert_returns_false_when_smtp_unreachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_smtp, _ = make_fake_smtp(fail=OSError("connection refused"))
    monkeypatch.setattr(notifications.smtplib, "SMTP", fake_smtp)
    settings = AlertSettings(
        email_to=("ops@example.com",),
        email_from="alerts@example.com",
        smtp_host="smtp.example.com",
    )

    assert send_email_alert("pipeline failed", settings) is False


# ---------------------------------------------------------------------------
# Callback fan-out
# ---------------------------------------------------------------------------
def test_notify_failure_fans_out_to_configured_channels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, str]] = []
    monkeypatch.setattr(
        notifications,
        "send_slack_alert",
        lambda message, settings: sent.append(("slack", message)) or True,
    )
    monkeypatch.setattr(
        notifications,
        "send_email_alert",
        lambda message, settings: sent.append(("email", message)) or True,
    )
    settings = AlertSettings(
        webhook_url=WEBHOOK_URL,
        email_to=("ops@example.com",),
        email_from="alerts@example.com",
        smtp_host="smtp.example.com",
    )

    notify_failure(sample_context(), settings=settings)

    assert [channel for channel, _ in sent] == ["slack", "email"]
    assert all("Task: dbt_build" in message for _, message in sent)


def test_notify_failure_is_noop_when_no_channels_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_if_called(*args: object, **kwargs: object) -> bool:
        raise AssertionError("senders must not be called without configured channels")

    monkeypatch.setattr(notifications, "send_slack_alert", fail_if_called)
    monkeypatch.setattr(notifications, "send_email_alert", fail_if_called)

    notify_failure(sample_context(), settings=AlertSettings())


def test_notify_failure_isolates_channel_errors_and_never_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken_slack(message: str, settings: AlertSettings) -> bool:
        raise RuntimeError("slack exploded")

    delivered: list[str] = []
    monkeypatch.setattr(notifications, "send_slack_alert", broken_slack)
    monkeypatch.setattr(
        notifications,
        "send_email_alert",
        lambda message, settings: delivered.append(message) or True,
    )
    settings = AlertSettings(
        webhook_url=WEBHOOK_URL,
        email_to=("ops@example.com",),
        email_from="alerts@example.com",
        smtp_host="smtp.example.com",
    )

    notify_failure(sample_context(), settings=settings)

    assert len(delivered) == 1
    assert "Task: dbt_build" in delivered[0]
