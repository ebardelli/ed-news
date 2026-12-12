import re
from pathlib import Path

import responses

from ednews import crossref


@responses.activate
def test_fetch_crossref_metadata_prefers_json_created():
    fixture = Path(__file__).resolve().parent / 'fixtures' / 'crossref_json_created_fixture.json'
    responses.get(
        re.compile(r"https://api\.crossref\.org/works/.*"),
        body=fixture.read_text(encoding='utf-8'),
        content_type="application/json",
    )

    res = crossref.fetch_crossref_metadata('10.1000/jsoncreated')
    assert isinstance(res, dict)
    # created date-parts = [2025,9,22] should be preferred over published-print 2026-03
    assert res.get('published') == '2025-09-22'
    assert 'authors' in res and 'Alice' in res['authors']
    assert 'abstract' in res and 'JSON abstract' in res['abstract']
