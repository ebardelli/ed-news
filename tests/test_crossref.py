import re

import responses

from ednews import crossref

CROSSREF_JSON = re.compile(r"https://api\.crossref\.org/works/.*")
CROSSREF_XML = re.compile(r"http://dx\.crossref\.org/.*")


def test_query_crossref_no_title(monkeypatch):
    assert crossref.query_crossref_doi_by_title('') is None


@responses.activate
def test_fetch_crossref_metadata_invalid(monkeypatch):
    # Unknown DOI: Crossref answers 404 on both endpoints -> None, no retries.
    responses.get(CROSSREF_JSON, status=404)
    responses.get(CROSSREF_XML, status=404)
    res = crossref.fetch_crossref_metadata('10.0000/invalid-doi')
    assert res is None
    assert len(responses.calls) == 2


def test_normalize_crossref_datetime():
    # Test valid datetime strings
    assert crossref.normalize_crossref_datetime("2025-10-14T12:34:56Z") == "2025-10-14T12:34:56+00:00"
    assert crossref.normalize_crossref_datetime("2025-10-14T12:34:56") == "2025-10-14T12:34:56+00:00"

    # Test invalid datetime strings
    assert crossref.normalize_crossref_datetime("invalid-datetime") is None
    assert crossref.normalize_crossref_datetime("") is None
    assert crossref.normalize_crossref_datetime(None) is None

    # Test datetime without timezone
    assert crossref.normalize_crossref_datetime("2025-10-14T12:34:56") == "2025-10-14T12:34:56+00:00"


@responses.activate
def test_fetch_crossref_metadata_parses_unixref(monkeypatch):
    import pathlib
    fixture_path = pathlib.Path(__file__).parent / 'fixtures' / 'crossref_unixref.xml'
    sample_xml = fixture_path.read_text(encoding='utf-8')

    responses.get(CROSSREF_JSON, body=sample_xml)  # not JSON -> XML fallback
    responses.get(CROSSREF_XML, body=sample_xml)

    res = crossref.fetch_crossref_metadata('10.1234/example.doi')
    assert isinstance(res, dict)
    # raw should be present and contain the abstract text
    assert 'raw' in res and 'This is an example abstract.' in res['raw']
    # published should start with YYYY-MM-DD (normalization may add time/tz)
    assert res.get('published', '').startswith('2024-05-09')
    # authors should include both authors in order
    assert res.get('authors') == 'Jane Doe, John Smith'
