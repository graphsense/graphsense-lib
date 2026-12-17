"""A failed webhook post must not put the webhook URL into logs."""

import logging

import pytest

from graphsenselib.utils.slack import (
    SlackWebhookError,
    post_to_webhook,
    redact_webhooks,
    send_message_to_slack,
)

# A refused port: fails at once, no DNS involved (see CLAUDE.md).
HOOK = "http://127.0.0.1:1/services/T0FAKE/B0FAKE/notarealtoken123"


def test_redact_webhooks_removes_the_path():
    text = "Max retries exceeded with url: /services/T0FAKE/B0FAKE/notarealtoken123 (x)"
    assert redact_webhooks(text) == (
        "Max retries exceeded with url: /services/<redacted> (x)"
    )


def test_post_error_carries_no_url_part():
    with pytest.raises(SlackWebhookError) as info:
        post_to_webhook(HOOK, json={"text": "x"})
    err = info.value
    assert "notarealtoken123" not in str(err)
    assert "T0FAKE" not in str(err)
    assert "ConnectionError" in str(err)
    assert err.__cause__ is None and err.__suppress_context__


def test_logged_traceback_carries_no_url_part(caplog):
    logger = logging.getLogger("test-webhook")
    with caplog.at_level(logging.WARNING):
        try:
            send_message_to_slack("hello", HOOK)
        except SlackWebhookError:
            logger.warning("Could not send notification", exc_info=True)
    assert caplog.records
    assert "notarealtoken123" not in caplog.text
    assert "T0FAKE" not in caplog.text
