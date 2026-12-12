import pytest
import requests
import responses

from ednews import http


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(http.time, "sleep", lambda s: None)


@responses.activate
def test_retries_on_forcelist_status_then_succeeds():
    responses.get("https://x.test/a", status=503)
    responses.get("https://x.test/a", json={"ok": True})
    assert http.get_json("https://x.test/a", retries=2) == {"ok": True}
    assert len(responses.calls) == 2


@responses.activate
def test_does_not_retry_404():
    responses.get("https://x.test/missing", status=404)
    with pytest.raises(requests.HTTPError):
        http.get_text("https://x.test/missing", retries=3)
    assert len(responses.calls) == 1


@responses.activate
def test_raises_after_exhausting_retries():
    responses.get("https://x.test/down", status=500)
    with pytest.raises(requests.HTTPError):
        http.get_text("https://x.test/down", retries=2)
    assert len(responses.calls) == 3


@responses.activate
def test_retries_connection_errors():
    responses.get("https://x.test/c", body=requests.ConnectionError("boom"))
    responses.get("https://x.test/c", body="hello")
    assert http.get_text("https://x.test/c", retries=1) == "hello"


@responses.activate
def test_get_json_returns_none_for_non_json_body():
    responses.get("https://x.test/xml", body="<xml/>")
    assert http.get_json("https://x.test/xml") is None
