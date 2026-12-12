import json
import pathlib
import re

import responses

from ednews import crossref

CROSSREF_JSON = re.compile(r"https://api\.crossref\.org/works/.*")
CROSSREF_XML = re.compile(r"http://dx\.crossref\.org/.*")


@responses.activate
def test_fetch_crossref_metadata_json_created():
    # JSON message contains 'created' with date-parts and authors/abstract
    message = {
        "created": {"date-parts": [[2023, 7, 2]]},
        "author": [{"given": "Alice", "family": "Author"}],
        "abstract": "<jats:p>JSON abstract text.</jats:p>",
    }
    responses.get(CROSSREF_JSON, json={"message": message})

    res = crossref.fetch_crossref_metadata('10.1111/example.json')
    assert isinstance(res, dict)
    assert res.get('published') in ('2023-07-02', '2023-07-02T00:00:00+00:00')
    assert 'Alice Author' in res.get('authors')
    assert 'JSON abstract text.' in res.get('abstract')


@responses.activate
def test_fetch_crossref_metadata_json_published_print():
    # JSON message missing 'created' but has 'published-print'
    message = {
        "published-print": {"date-parts": [[2022, 12]]},
        "author": [{"given": "Bob", "family": "Writer"}],
    }
    responses.get(CROSSREF_JSON, json={"message": message})

    res = crossref.fetch_crossref_metadata('10.2222/example.json')
    assert isinstance(res, dict)
    # published should be at least year-month
    assert res.get('published') in ('2022-12', '2022-12T00:00:00+00:00')
    assert 'Bob Writer' in res.get('authors')


@responses.activate
def test_fetch_crossref_metadata_unixref():
    fixture_path = pathlib.Path(__file__).parent / 'fixtures' / 'crossref_unixref.xml'
    sample_xml = fixture_path.read_text(encoding='utf-8')
    responses.get(CROSSREF_JSON, body=sample_xml)  # not JSON -> XML fallback
    responses.get(CROSSREF_XML, body=sample_xml)

    res = crossref.fetch_crossref_metadata('10.1234/example.doi')
    assert isinstance(res, dict)
    assert 'raw' in res and 'This is an example abstract.' in res['raw']
    assert res.get('published', '').startswith('2024-05-09')
    assert res.get('authors') == 'Jane Doe, John Smith'


@responses.activate
def test_fetch_crossref_metadata_skips_existing_doi_when_conn_given():
    import sqlite3
    from ednews.db import init_db

    conn = sqlite3.connect(":memory:")
    init_db(conn)
    conn.execute("INSERT INTO articles (doi, title) VALUES (?, ?)", ("10.1/x", "T"))
    assert crossref.fetch_crossref_metadata("10.1/x", conn=conn) is None
    assert len(responses.calls) == 0
