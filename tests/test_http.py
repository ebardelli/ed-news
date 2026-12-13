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


def test_make_session_mounts_retry_adapter():
    s = http.make_session(retries=4, backoff=0.1)
    retry = s.get_adapter("https://x.test/").max_retries
    assert retry.total == 4
    assert retry.backoff_factor == 0.1
    assert 503 in retry.status_forcelist
    assert retry.raise_on_status is False


@responses.activate
def test_request_with_retries_uses_given_session():
    responses.get("https://x.test/s", status=502)
    responses.get("https://x.test/s", body="ok")
    calls = []

    class Spy(requests.Session):
        def get(self, url, **kw):
            calls.append(url)
            return super().get(url, **kw)

    assert http.get_text("https://x.test/s", retries=1, session=Spy()) == "ok"
    assert calls == ["https://x.test/s", "https://x.test/s"]
