"""
Zenodo Backend Function Tests.

Tests the read-only Zenodo Webserver backend directly.

Coverage includes connection validation, dictionary-based API
queries, local string queries, cache management, relational
operators, resource URL validation, and backend lifecycle.

Network requests are mocked to ensure deterministic and
independent tests without requiring live Zenodo API access.

Run from the repository root with:

    python -m pytest -v dsi/backend/tests/test_zenodo.py
"""

from collections import OrderedDict
from unittest.mock import Mock, MagicMock
import pandas as pd
import pytest
import requests

from dsi.backend.webserver.zenodo import Zenodo


REAL_URL_EXISTS = Zenodo._url_exists
TEST_RECORD_IDS = ["16537543", "16537544"]
TEST_DOI = "10.5281/zenodo.16537543"


# =============================================================================
# Test fixtures and API mocks
# =============================================================================

def sample_zenodo_record(
    record_id="16537543",
    title=None,
    doi=None,
    file_count=2,
):
    """Small Zenodo Records API-like payload."""
    title = title or f"Sample Zenodo Dataset {record_id}"
    doi = doi or f"10.5281/zenodo.{record_id}"

    files = []

    if file_count >= 1:
        files.append(
            {
                "key": f"sample_{record_id}.csv",
                "size": 1234,
                "checksum": f"md5:{record_id}csvchecksum",
                "mimetype": "text/csv",
                "links": {
                    "self": (
                        "https://zenodo.org/api/records/"
                        f"{record_id}/files/sample_{record_id}.csv/content"
                    )
                },
            }
        )

    if file_count >= 2:
        files.append(
            {
                "key": f"metadata_{record_id}.json",
                "size": 567,
                "checksum": f"md5:{record_id}jsonchecksum",
                "mimetype": "application/json",
                "links": {
                    "self": (
                        "https://zenodo.org/api/records/"
                        f"{record_id}/files/metadata_{record_id}.json/content"
                    )
                },
            }
        )

    return {
        "id": int(record_id),
        "conceptrecid": int(record_id) - 1,
        "metadata": {
            "doi": doi,
            "conceptdoi": f"10.5281/zenodo.{int(record_id) - 1}",
            "title": title,
            "description": f"Description for {title}",
            "publication_date": "2024-01-01",
            "resource_type": {
                "type": "dataset",
                "title": "Dataset",
            },
            "access_right": "open",
            "license": {
                "id": "cc-by-4.0",
                "title": "Creative Commons Attribution 4.0 International",
            },
            "creators": [
                {
                    "name": "Example Author",
                    "affiliation": "Example Lab",
                }
            ],
            "keywords": [
                "climate",
                "test",
                "zenodo",
            ],
            "version": "1.0",
            "communities": [
                {
                    "id": "example-community",
                    "title": "Example Community",
                }
            ],
        },
        "links": {
            "self": f"https://zenodo.org/api/records/{record_id}",
            "self_html": f"https://zenodo.org/records/{record_id}",
            "html": f"https://zenodo.org/records/{record_id}",
        },
        "files": files,
    }


def mock_request(self, url, params=None):
    params = params or {}

    records = [
        sample_zenodo_record(
            record_id="16537543",
            title="Climate Dataset for Zenodo Backend Tests",
            file_count=2,
        ),
        sample_zenodo_record(
            record_id="16537544",
            title="Battery Materials Dataset for Zenodo Backend Tests",
            file_count=1,
        ),
    ]

    if "/api/records/" in url:
        record_id = url.rstrip("/").split("/")[-1]

        for record in records:
            if str(record["id"]) == record_id:
                return record

        response = requests.Response()
        response.status_code = 404
        raise requests.HTTPError(response=response)

    q = str(params.get("q", "")).lower()
    size = int(params.get("size", 25))

    if "zzzzznonexistentkeywordzzzzz" in q:
        records = []
    elif "16537543" in q or "climate" in q:
        records = [records[0]]
    elif "16537544" in q or "battery" in q:
        records = [records[1]]

    records = records[:size]

    return {"hits": {"hits": records, "total": len(records)}}


def mock_url_exists(self, url):
    """Pretend all generated resource URLs exist."""
    return True, 200, "application/octet-stream"


@pytest.fixture(autouse=True)
def mocked_zenodo(monkeypatch):
    """
    Mock remote Zenodo requests for deterministic tests.
    """

    monkeypatch.setattr(
        Zenodo,
        "_request",
        mock_request,
    )

    monkeypatch.setattr(
        Zenodo,
        "_url_exists",
        mock_url_exists,
    )


@pytest.fixture
def empty_backend(mocked_zenodo):
    """Connected backend with an empty cache."""

    backend = Zenodo()

    yield backend

    backend.close()


@pytest.fixture
def loaded_backend(empty_backend):
    """Backend containing dataset and resource tables."""

    empty_backend.query_artifacts({
        "resource_type": "dataset",
        "limit": 2,
    })

    empty_backend.query_artifacts({
        "record_id": TEST_RECORD_IDS,
    })

    return empty_backend


@pytest.fixture
def keyword_backend(empty_backend):
    """Backend containing keyword search results."""

    empty_backend.query_artifacts({
        "keywords": "climate",
        "limit": 2,
    })

    return empty_backend


@pytest.fixture
def empty_result_backend(empty_backend):
    """Backend containing empty query results."""

    empty_backend.query_artifacts({
        "keywords": "zzzzznonexistentkeywordzzzzz",
        "limit": 2,
    })

    empty_backend.query_artifacts({
        "record_id": "999999999999",
    })

    return empty_backend

# =============================================================================
# 1) Normalization and utility helpers
# =============================================================================

def test_zenodo_normalize_doi():
    assert Zenodo.normalize_doi("https://doi.org/10.5281/zenodo.16537543") == TEST_DOI
    assert Zenodo.normalize_doi("doi:10.5281/zenodo.16537543") == TEST_DOI
    assert Zenodo.normalize_doi("DOI:10.5281/zenodo.16537543") == TEST_DOI
    assert Zenodo.normalize_doi("no doi here") is None
    assert Zenodo.normalize_doi(None) is None


def test_zenodo_normalize_record_id():
    assert Zenodo.normalize_record_id("16537543") == "16537543"
    assert Zenodo.normalize_record_id(16537543) == "16537543"
    assert Zenodo.normalize_record_id("not-a-record-id") is None
    assert Zenodo.normalize_record_id(None) is None


def test_zenodo_extract_record_id_from_doi():
    assert Zenodo.extract_record_id_from_doi(TEST_DOI) == "16537543"
    assert Zenodo.extract_record_id_from_doi("10.1234/example") is None
    assert Zenodo.extract_record_id_from_doi(None) is None


def test_zenodo_get_file_ext():
    assert Zenodo.get_file_ext("file.csv") == "csv"
    assert Zenodo.get_file_ext("file.csv.gz") == "csv.gz"
    assert Zenodo.get_file_ext("archive.tar.gz") == "tar.gz"
    assert Zenodo.get_file_ext("https://example.org/file.json?download=1") == "json"
    assert Zenodo.get_file_ext("no_extension") is None
    assert Zenodo.get_file_ext(None) is None


def test_zenodo_classify_usability():
    assert Zenodo.classify_usability(["csv"]) == "tabular_or_easy_parse"
    assert Zenodo.classify_usability(["nc"]) == "scientific_structured"
    assert Zenodo.classify_usability(["zip"]) == "archive_only"
    assert Zenodo.classify_usability(["pdf"]) == "document_only"
    assert Zenodo.classify_usability(["abc"]) == "other_format"
    assert Zenodo.classify_usability([]) == "unknown_format"


# =============================================================================
# 2) Basic Backend Initialization
# =============================================================================

def test_zenodo_initialization(monkeypatch):
    validate = Mock(return_value=True)
    retrieve = Mock()

    monkeypatch.setattr(
        Zenodo, "validate_connection", validate
    )
    monkeypatch.setattr(
        Zenodo, "_records_from_params", retrieve
    )

    with Zenodo() as backend:
        validate.assert_called_once_with()
        retrieve.assert_not_called()

        assert not hasattr(backend, "_loaded")
        assert isinstance(backend._cache, OrderedDict)
        assert not backend._cache
        assert backend.list(collection=True) == []
        assert backend.process_artifacts() == OrderedDict()


def test_zenodo_initialization_connection_failure(monkeypatch):
    def failed_validation(self):
        self.validate_error_msg = "Mock connection failure"
        return False

    monkeypatch.setattr(
        Zenodo, "validate_connection", failed_validation
    )

    with pytest.raises(
        ConnectionError, match="Mock connection failure"
    ):
        Zenodo()


def test_zenodo_only_validate(monkeypatch):
    validate = Mock(return_value=True)
    retrieve = Mock()

    monkeypatch.setattr(
        Zenodo, "validate_connection", validate
    )
    monkeypatch.setattr(
        Zenodo, "_records_from_params", retrieve
    )

    with Zenodo(only_validate=True) as backend:
        validate.assert_called_once_with()
        retrieve.assert_not_called()

        assert isinstance(backend._cache, OrderedDict)
        assert not backend._cache


def test_zenodo_uses_hardcoded_url(monkeypatch):
    validate = Mock(return_value=True)

    monkeypatch.setattr(
        Zenodo, "validate_connection", validate
    )

    with Zenodo(url="http://example.com") as backend:
        assert backend.base_url == "https://zenodo.org"
        assert backend.records_api == "https://zenodo.org/api/records"

        validate.assert_called_once_with()


def test_zenodo_validate_connection(empty_backend):
    assert empty_backend.validate_connection() is True
    assert empty_backend.validate_error_msg is None


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"hits": None},
        {"hits": {}},
        {"hits": {"hits": "invalid"}},
    ],
)
def test_zenodo_validate_connection_invalid_response(
    empty_backend, monkeypatch, response
):
    monkeypatch.setattr(
        empty_backend,
        "_request",
        Mock(return_value=response),
    )

    assert empty_backend.validate_connection() is False
    assert empty_backend.validate_error_msg is not None


def test_zenodo_validate_connection_timeout(
    empty_backend, monkeypatch
):
    monkeypatch.setattr(
        empty_backend,
        "_request",
        Mock(side_effect=requests.Timeout("Mock timeout")),
    )

    assert empty_backend.validate_connection() is False
    assert "Mock timeout" in empty_backend.validate_error_msg


# =============================================================================
# 3) Data Loading and Structure
# =============================================================================

def test_zenodo_cached_tables(loaded_backend):
    tables = loaded_backend.process_artifacts()

    assert isinstance(tables, OrderedDict)
    assert list(tables) == ["datasets", "resources"]
    assert all(
        isinstance(table, OrderedDict)
        for table in tables.values()
    )

    datasets = loaded_backend.get_table("datasets")
    resources = loaded_backend.get_table("resources")

    assert datasets.attrs["table_name"] == "datasets"
    assert resources.attrs["table_name"] == "resources"

    assert datasets["dataset_id"].tolist() == TEST_RECORD_IDS
    assert set(resources["dataset_id"]).issubset(
        datasets["dataset_id"]
    )

    dataset_dict = loaded_backend.get_table(
        "datasets",
        dict_return=True,
    )

    assert isinstance(dataset_dict, OrderedDict)
    assert dataset_dict["dataset_id"] == TEST_RECORD_IDS

    frames = {
        table_name: loaded_backend.get_table(table_name)
        for table_name in loaded_backend.list(collection=True)
    }

    pd.testing.assert_frame_equal(
        frames["datasets"],
        datasets,
    )

    pd.testing.assert_frame_equal(
        frames["resources"],
        resources,
    )

# =============================================================================
# 4) Table Accessors
# =============================================================================


@pytest.mark.parametrize(
    "table_name",
    ["datasets", "resources"],
)
def test_zenodo_unqueried_table_not_found(
    empty_backend, table_name
):
    with pytest.raises(ValueError):
        empty_backend.get_table(table_name)


def test_zenodo_get_table_invalid_name_raises(loaded_backend):
    with pytest.raises(ValueError):
        loaded_backend.get_table("missing_table")

def test_zenodo_get_schema(empty_backend):
    schema = empty_backend.get_schema()

    assert isinstance(schema, str)

    assert all(term in schema for term in [
        "Dictionary input",
        "String input",
        "datasets",
        "resources",
        "Tier 1",
        "Tier 2",
        "automatically",
        "record_id",
        "doi",
    ])

    assert "return_type" not in schema
    assert "CREATE TABLE" not in schema


# =============================================================================
# 5) Search API / Param Loading
# =============================================================================


def test_zenodo_build_search_query_combined(empty_backend):
    query = empty_backend._build_search_query(
        {
            "keywords": "climate",
            "communities": "example-community",
            "resource_type": "dataset",
            "access_right": "open",
        }
    )

    assert "climate" in query
    assert "communities:example-community" in query
    assert "resource_type.type:dataset" in query
    assert "access_right:open" in query
    assert " AND " in query

def test_zenodo_build_search_query_raw_q(empty_backend):
    query = empty_backend._build_search_query({
        "q": "climate OR wildfire",
        "access_right": "open",
    })
    assert query == "(climate OR wildfire) AND (access_right:open)"

@pytest.mark.parametrize(
    "query, expected_exception",
    [
        (None, ValueError),
        (123, ValueError),
        ([], ValueError),
        ("", ValueError),
        ("   ", ValueError),
        ({}, ValueError),
        ({"return_type": "unknown"}, ValueError),
        ({"record_id": "invalid"}, ValueError),
        ({"doi": "invalid"}, ValueError),
        ({"record_id": [],}, ValueError),
        ({"record_id": None}, ValueError),
        ({"doi": ""}, ValueError),
        ({"record_id": "16537543", "doi": TEST_DOI}, ValueError),
        ({"record_id": "16537543", "keywords": "climate"}, ValueError),
        ({"record_id": "16537543", "recordId": "16537543"}, ValueError),
        ({"doi": TEST_DOI, "DOI": TEST_DOI}, ValueError),
        ({"keywords": "climate", "return_type": "resources"}, ValueError),
        ({"record_id": "16537543", "return_type": "resources"}, ValueError),
        ({"keywords": "climate", "return_type": "datasets"}, ValueError),
        ({"keywords": "climate", "unsupported_key": "value"}, ValueError),
        ({"keywords": "climate", "q": "battery"}, ValueError),
        ({"keywords": "climate", "limit": "invalid"}, ValueError),
        ({"keywords": "climate", "limit": 0}, ValueError),
        ({"keywords": "climate", "page": 0}, ValueError),
        ({"keywords": "climate", "limit": 5, "size": 10}, ValueError),
        ({"record_id": "16537543", "page": 1}, ValueError),
        ({"doi": TEST_DOI, "limit": 5}, ValueError),
    ],
)
def test_zenodo_invalid_query_inputs(empty_backend, query, expected_exception):
    with pytest.raises(expected_exception):
        empty_backend.query_artifacts(query)

# =============================================================================
# 6) Lookup Operations
# =============================================================================


def test_zenodo_search_by_exact_doi(empty_backend):
    records = empty_backend._search_by_exact_doi(TEST_DOI)

    assert isinstance(records, list)
    assert len(records) == 1
    assert records[0]["id"] == 16537543


# =============================================================================
# 7) Query Artifacts
# =============================================================================

def test_zenodo_query_artifacts_datasets(empty_backend):
    result = empty_backend.query_artifacts({
        "keywords": "climate",
        "limit": 2,
    })

    assert result.attrs["table_name"] == "datasets"
    assert isinstance(result, pd.DataFrame)
    assert len(result) == 1

    assert list(result.columns) == Zenodo.DATASET_COLUMNS
    assert result.iloc[0]["dataset_id"] == "16537543"
    assert result.iloc[0]["resource_count"] == 2

    assert list(empty_backend._cache) == ["datasets"]
    assert result.iloc[0]["source_repository"] == "Zenodo"
    assert result.iloc[0]["query_source"] == "keywords"
    assert result.iloc[0]["raw_metadata"] is not None
    assert isinstance(
        empty_backend._cache["datasets"], OrderedDict
    )

    pd.testing.assert_frame_equal(
        result,
        empty_backend.get_table("datasets"),
    )

def test_zenodo_query_artifacts_resources(empty_backend):
    result = empty_backend.query_artifacts({
        "record_id": "16537543",
    })

    assert result.attrs["table_name"] == "resources"
    assert isinstance(result, pd.DataFrame)
    assert len(result) == 2

    assert list(result.columns) == Zenodo.RESOURCE_COLUMNS

    assert set(result["format"]) == {"csv", "json"}
    assert set(result["dataset_id"]) == {"16537543"}

    assert result["url_valid"].all()
    assert result["size"].tolist() == [1234, 567]
    assert result["resource_id"].tolist() == ["16537543:1", "16537543:2"]
    assert result["download_url"].notna().all()
    assert list(empty_backend._cache) == ["resources"]

    assert isinstance(
        empty_backend._cache["resources"], OrderedDict
    )

    pd.testing.assert_frame_equal(
        result,
        empty_backend.get_table("resources"),
    )

def test_zenodo_cache_updates(empty_backend):
    query = {
        "resource_type": "dataset",
        "limit": 2,
    }

    original_query = query.copy()

    datasets = empty_backend.query_artifacts(query)

    assert query == original_query
    assert datasets.attrs["table_name"] == "datasets"

    resources = empty_backend.query_artifacts({
        "record_id": "16537543",
    })

    assert resources.attrs["table_name"] == "resources"

    pd.testing.assert_frame_equal(
        datasets,
        empty_backend.get_table("datasets"),
    )

    updated = empty_backend.query_artifacts({
        "keywords": "battery",
    })

    assert updated["dataset_id"].tolist() == ["16537544"]
    assert list(empty_backend._cache) == [
        "datasets", "resources"
    ]

    pd.testing.assert_frame_equal(
        updated,
        empty_backend.get_table("datasets"),
    )

    pd.testing.assert_frame_equal(
        resources,
        empty_backend.get_table("resources"),
    )

@pytest.mark.parametrize(
    "query, expected_table, expected_ids",
    [
        (
            {"record_id": "16537543"},
            "resources",
            ["16537543", "16537543"],
        ),
        (
            {"record_id": TEST_RECORD_IDS},
            "resources",
            ["16537543", "16537543", "16537544"],
        ),
        (
            {"doi": TEST_DOI},
            "resources",
            ["16537543", "16537543"],
        ),
        (
            {"DOI": TEST_DOI},
            "resources",
            ["16537543", "16537543"],
        ),
        (
            {"recordId": "16537543"},
            "resources",
            ["16537543", "16537543"],
        ),
        (
            {"recordID": "16537543"},
            "resources",
            ["16537543", "16537543"],
        ),
        (
            {"keywords": "climate", "limit": 2},
            "datasets",
            ["16537543"],
        ),
        (
            {"q": "battery", "limit": 2},
            "datasets",
            ["16537544"],
        ),
        (
            {"doi": [TEST_DOI, "10.5281/zenodo.16537544"]},
            "resources",
            ["16537543", "16537543", "16537544"],
        ),
        (
            {"q": f'doi:"{TEST_DOI}"'},
            "datasets",
            ["16537543"],
        ),
        (
            {"resource_type": "dataset"},
            "datasets",
            TEST_RECORD_IDS,
        ),
        (
            {"communities": "example-community"},
            "datasets",
            TEST_RECORD_IDS,
        ),
        (
            {"access_right": "open"},
            "datasets",
            TEST_RECORD_IDS,
        ),
    ],
)
def test_zenodo_dictionary_query_modes(
    empty_backend, query, expected_table, expected_ids
):
    original_query = query.copy()

    result = empty_backend.query_artifacts(query)

    assert query == original_query
    assert isinstance(result, pd.DataFrame)
    assert result.attrs["table_name"] == expected_table
    assert result["dataset_id"].tolist() == expected_ids
    assert list(empty_backend._cache) == [expected_table]

    if expected_table == "resources":
        assert list(result.columns) == Zenodo.RESOURCE_COLUMNS
        assert not result.empty
        assert result["url_valid"].all()
    else:
        assert list(result.columns) == Zenodo.DATASET_COLUMNS

# =============================================================================
# 8) Find Operations
# =============================================================================

def test_zenodo_find_searches_table_column_and_cell_values(loaded_backend):
    matches = loaded_backend.find("16537543")

    assert isinstance(matches, list)
    assert len(matches) >= 1
    assert any(match.t_name == "datasets" for match in matches)


def test_zenodo_find_cell(keyword_backend):
    matches = keyword_backend.find_cell("16537543")

    assert isinstance(matches, list)
    assert len(matches) == 1

    match = matches[0]

    assert isinstance(match, keyword_backend.ValueObject)
    assert match.type == "row"
    assert match.t_name == "datasets"
    assert match.row_num == 1

    assert isinstance(match.value, list)
    assert len(match.value) == len(match.c_name)
    assert match.c_name == Zenodo.DATASET_COLUMNS

    index = match.c_name.index("dataset_id")
    assert match.value[index] == "16537543"

def test_zenodo_find_cell_matches_numeric_string(empty_backend):
    empty_backend._cache["datasets"] = OrderedDict({
        "dataset_id": ["alpha", "beta"],
        "resource_count": [2, 7],
    })

    matches = empty_backend.find_cell("2")

    assert len(matches) == 1

    match = matches[0]

    assert match.t_name == "datasets"
    assert match.row_num == 1
    assert match.type == "row"
    assert match.value == ["alpha", 2]


def test_zenodo_find_cell_matches_numeric_substring(empty_backend):
    empty_backend._cache["resources"] = OrderedDict({
        "name": ["first.csv", "second.csv"],
        "size": [2500, 7000],
    })

    matches = empty_backend.find_cell("25")

    assert len(matches) == 1
    assert matches[0].row_num == 1
    assert matches[0].value == ["first.csv", 2500]


def test_zenodo_find_cell_matches_boolean_string(empty_backend):
    empty_backend._cache["resources"] = OrderedDict({
        "name": ["first.csv", "second.csv"],
        "url_valid": [True, False],
    })

    matches = empty_backend.find_cell("true")

    assert len(matches) == 1
    assert matches[0].row_num == 1
    assert matches[0].value == ["first.csv", True]


def test_zenodo_find_cell_does_not_duplicate_rows(empty_backend):
    empty_backend._cache["datasets"] = OrderedDict({
        "dataset_id": ["record2", "record7"],
        "resource_count": [2, 7],
    })

    matches = empty_backend.find_cell("2")

    assert len(matches) == 1
    assert matches[0].row_num == 1


def test_zenodo_find_cell_preserves_missing_values(empty_backend):
    empty_backend._cache["datasets"] = OrderedDict({
        "title": [None, "Climate data"],
    })

    assert empty_backend.find_cell("none") == []


def test_zenodo_find_cell_rejects_non_string_input(empty_backend):
    assert empty_backend.find_cell(2) == []
    assert empty_backend.find_cell(None) == []

def test_zenodo_string_query_returns_rows(keyword_backend):
    matches = keyword_backend.query_artifacts("16537543")

    assert len(matches) == 1

    match = matches[0]

    assert match.type == "row"
    assert match.row_num == 1
    assert match.c_name == Zenodo.DATASET_COLUMNS
    assert isinstance(match.value, list)
    assert len(match.value) == len(match.c_name)


@pytest.mark.parametrize(
    "column, relation, expected_rows",
    [
        ("resource_count", "> 1", [1]),
        ("resource_count", "< 2", [2]),
        ("resource_count", ">= 2", [1]),
        ("resource_count", "<= 1", [2]),
        ("resource_count", "= 2", [1]),
        ("resource_count", "== 1", [2]),
        ("resource_count", "!= 1", [1]),
        ("title", "~ climate", [1]),
        ("title", "~~ climate", [1]),
        ("resource_count", "(1, 2)", [1, 2]),
        ("size", "> 1000", [1, 3]),
        ("format", "= csv", [1, 3]),
        ("title", "= nonexistent", []),
        ("dataset_id", "= 16537543", [1]),
        ("dataset_id", "= '16537543'", [1]),
        ("missing_column", "= anything", []),
    ],
)
def test_zenodo_relational_operators(
    loaded_backend, column, relation, expected_rows
):
    matches = loaded_backend.find_relation(column, relation)

    assert isinstance(matches, list)
    assert [match.row_num for match in matches] == expected_rows
    assert all(
        isinstance(match, loaded_backend.ValueObject)
        for match in matches
    )
    assert all(match.type == "relation" for match in matches)
    assert all(isinstance(match.value, list) for match in matches)


@pytest.mark.parametrize(
    "query, expected_rows",
    [
        ("resource_count >= 2", [1]),
        ("format = csv", [1, 3]),
        ("title ~~ climate", [1]),
        ("resource_count (1, 2)", [1, 2]),
        ("title = nonexistent", []),
    ],
)
def test_zenodo_query_relations(
    loaded_backend, query, expected_rows
):
    matches = loaded_backend.query_artifacts(query)

    assert isinstance(matches, list)
    assert [match.row_num for match in matches] == expected_rows


@pytest.mark.parametrize(
    "relation",
    ["bad relation", "> abc", "(5, 1)", ""],
)
def test_zenodo_invalid_relation(loaded_backend, relation):
    with pytest.raises(ValueError):
        loaded_backend.find_relation("resource_count", relation)


@pytest.mark.parametrize(
    "column, relation",
    [
        ("dataset_id", "= 16537543"),
        ("raw_metadata", "~~ 16537543"),
    ],
)
def test_zenodo_shared_columns_prefer_datasets(
    loaded_backend,
    column,
    relation,
):
    matches = loaded_backend.find_relation(
        column,
        relation,
    )

    assert matches

    assert all(
        match.t_name == "datasets"
        for match in matches
    )


@pytest.mark.parametrize(
    "column, relation",
    [
        ("source_repository", "= Zenodo"),
        ("resource_type", "= dataset"),
    ],
)
def test_zenodo_ambiguous_column_returns_empty(
    loaded_backend,
    capsys,
    column,
    relation,
):
    matches = loaded_backend.find_relation(
        column,
        relation,
    )

    captured = capsys.readouterr()

    assert matches == []
    assert "WARNING" in captured.out
    assert column in captured.out
    assert "multiple tables" in captured.out


def test_zenodo_shared_column_with_only_resources(
    empty_backend,
):
    empty_backend._cache["resources"] = OrderedDict({
        "dataset_id": ["16537543", "16537544"],
        "name": ["first.csv", "second.csv"],
    })

    matches = empty_backend.find_relation(
        "dataset_id",
        "= 16537543",
    )

    assert len(matches) == 1
    assert matches[0].t_name == "resources"
    assert matches[0].row_num == 1


def test_zenodo_unique_column_returns_one_table(
    loaded_backend,
):
    matches = loaded_backend.find_relation(
        "format",
        "= csv",
    )

    assert matches

    assert all(
        match.t_name == "resources"
        for match in matches
    )


def test_zenodo_process_artifacts_returns_copy(
    loaded_backend,
):
    original_title = (
        loaded_backend._cache["datasets"]["title"][0]
    )

    copied_tables = loaded_backend.process_artifacts()

    assert copied_tables == loaded_backend._cache
    assert copied_tables is not loaded_backend._cache

    copied_tables["datasets"]["title"][0] = (
        "Modified title"
    )

    assert (
        loaded_backend._cache["datasets"]["title"][0]
        == original_title
    )


def test_zenodo_process_artifacts_copies_nested_values(
    empty_backend,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "raw_metadata": [
            {"keywords": ["climate"]}
        ],
    })

    copied_tables = empty_backend.process_artifacts()

    copied_tables["datasets"]["raw_metadata"][0][
        "keywords"
    ].append("modified")

    assert (
        empty_backend._cache["datasets"]["raw_metadata"][0]
        == {"keywords": ["climate"]}
    )


def test_zenodo_get_table_dict_returns_copy(
    loaded_backend,
):
    original_title = (
        loaded_backend._cache["datasets"]["title"][0]
    )

    table = loaded_backend.get_table(
        "datasets",
        dict_return=True,
    )

    table["title"][0] = "Modified title"

    assert (
        loaded_backend._cache["datasets"]["title"][0]
        == original_title
    )


def test_zenodo_get_table_dataframe_returns_copy(
    loaded_backend,
):
    original_title = (
        loaded_backend._cache["datasets"]["title"][0]
    )

    dataframe = loaded_backend.get_table("datasets")

    dataframe.loc[0, "title"] = "Modified title"

    assert (
        loaded_backend._cache["datasets"]["title"][0]
        == original_title
    )


def test_zenodo_get_table_copies_nested_values(
    empty_backend,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "raw_metadata": [
            {"keywords": ["climate"]}
        ],
    })

    dataframe = empty_backend.get_table("datasets")

    dataframe.at[0, "raw_metadata"][
        "keywords"
    ].append("modified")

    assert (
        empty_backend._cache["datasets"]["raw_metadata"][0]
        == {"keywords": ["climate"]}
    )

# =============================================================================
# 9) URL Validation
# =============================================================================

@pytest.mark.parametrize("status, expected", [(200, True), (404, False)])
def test_zenodo_url_exists(empty_backend, monkeypatch, status, expected):
    response = MagicMock()
    response.__enter__.return_value.status_code = status
    response.__enter__.return_value.headers = {"content-type": "text/csv"}

    monkeypatch.setattr(empty_backend.session, "head", Mock(return_value=response))

    valid, code, _ = REAL_URL_EXISTS(
        empty_backend, "https://zenodo.org/example.csv"
    )

    assert valid is expected
    assert code == status
    response.__exit__.assert_called_once()


def test_zenodo_url_get_fallback(empty_backend, monkeypatch):
    head = MagicMock()
    head.__enter__.return_value.status_code = 405

    get = MagicMock()
    get.__enter__.return_value.status_code = 200

    monkeypatch.setattr(empty_backend.session, "head", Mock(return_value=head))

    get_request = Mock(return_value=get)
    monkeypatch.setattr(empty_backend.session, "get", get_request)

    valid, status, _ = REAL_URL_EXISTS(
        empty_backend, "https://zenodo.org/example.csv"
    )

    assert valid is True
    assert status == 200
    assert get_request.call_args.kwargs["stream"] is True


@pytest.mark.parametrize("invalid", [(False, 404, None), (None, None, None)])
def test_zenodo_tier2_filters_invalid_urls(empty_backend, monkeypatch, invalid):
    def validate(url):
        return invalid if ".json" in url else (True, 200, "text/csv")

    monkeypatch.setattr(empty_backend, "_url_exists", validate)

    result = empty_backend.query_artifacts({
        "record_id": "16537543",
    })

    assert result["format"].tolist() == ["csv"]
    assert result["url_valid"].all()
    pd.testing.assert_frame_equal(result, empty_backend.get_table("resources"))


def test_zenodo_validate_urls(loaded_backend):
    results = loaded_backend.validate_urls()

    assert len(results) == 3
    assert all(result["is_valid"] for result in results)
    assert [result["row_num"] for result in results] == [1, 2, 3]


# =============================================================================
# 10) List, Summary, Display, and Counts
# =============================================================================

def test_zenodo_list_and_count(loaded_backend, capsys):
    assert loaded_backend.list(collection=True) == [
        "datasets",
        "resources",
    ]

    assert loaded_backend.list() is None
    assert loaded_backend.num_tables() == 2

    assert (
        "Database now has 2 tables"
        in capsys.readouterr().out
    )


def test_zenodo_summary(loaded_backend):
    expected_columns = [
        "column",
        "type",
        "unique",
        "min",
        "max",
        "avg",
        "std_dev",
    ]

    summary = loaded_backend.summary()

    assert isinstance(summary, list)
    assert len(summary) == 3
    assert summary[0] == ["datasets", "resources"]

    for table_name, summary_df in zip(
        summary[0],
        summary[1:],
    ):
        assert isinstance(summary_df, pd.DataFrame)

        assert list(summary_df.columns) == expected_columns

        original_df = loaded_backend.get_table(table_name)

        assert summary_df["column"].tolist() == list(
            original_df.columns
        )

        pd.testing.assert_frame_equal(
            summary_df,
            loaded_backend.summary(table_name),
        )

    dataset_summary = loaded_backend.summary("datasets")

    assert len(dataset_summary) == len(Zenodo.DATASET_COLUMNS)

    resource_summary = loaded_backend.summary("resources")

    assert len(resource_summary) == len(Zenodo.RESOURCE_COLUMNS)

    with pytest.raises(ValueError):
        loaded_backend.summary("missing_table")


def test_zenodo_display(loaded_backend):
    result = loaded_backend.display(
        "datasets", num_rows=1, display_cols=["dataset_id", "title"]
    )

    assert isinstance(result, pd.DataFrame)
    assert len(result) == 1
    assert list(result.columns) == ["dataset_id", "title"]

    with pytest.raises(ValueError):
        loaded_backend.display("missing_table")

    with pytest.raises(ValueError):
        loaded_backend.display("datasets", display_cols=["missing_column"])


# =============================================================================
# 11) Mutating Helpers and Lifecycle
# =============================================================================

def test_zenodo_lifecycle(monkeypatch):
    with Zenodo() as backend:
        close = Mock(wraps=backend.session.close)
        monkeypatch.setattr(
            backend.session, "close", close
        )

        backend.query_artifacts({
            "keywords": "climate",
        })

        assert "datasets" in backend._cache
        assert not backend.get_table("datasets").empty

    close.assert_called_once_with()

    assert isinstance(backend._cache, OrderedDict)
    assert not backend._cache
    assert backend.list(collection=True) == []

    with pytest.raises(ValueError):
        backend.get_table("datasets")


# =============================================================================
# 12) Read-only / unsupported operations
# =============================================================================

def test_zenodo_read_only_and_unsupported_operations(empty_backend):
    with pytest.raises(NotImplementedError):
        empty_backend.ingest_artifacts({})

    assert not hasattr(empty_backend, "notebook")

# =============================================================================
# 13) Empty Results
# =============================================================================

def test_zenodo_empty_results(empty_result_backend):
    for name, columns in [
        ("datasets", Zenodo.DATASET_COLUMNS),
        ("resources", Zenodo.RESOURCE_COLUMNS),
    ]:
        result = empty_result_backend.get_table(name)

        assert isinstance(result, pd.DataFrame)
        assert result.empty
        assert list(result.columns) == columns


def test_zenodo_string_query_is_local(
    loaded_backend,
    monkeypatch,
    capsys,
):
    request = Mock(
        side_effect=AssertionError("Unexpected API call")
    )

    monkeypatch.setattr(
        loaded_backend,
        "_request",
        request,
    )

    capsys.readouterr()

    assert loaded_backend.query_artifacts("climate")
    assert loaded_backend.query_artifacts("format = csv")

    assert loaded_backend.query_artifacts(
        "nonexistent-value"
    ) == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: nonexistent-value is not a value in this cache"
    )

    request.assert_not_called()


def test_zenodo_failed_query_preserves_cache(
    loaded_backend, monkeypatch
):
    original = loaded_backend.get_table("datasets")

    monkeypatch.setattr(
        loaded_backend,
        "_request",
        Mock(side_effect=requests.Timeout("Mock timeout"))
    )

    with pytest.raises(requests.Timeout):
        loaded_backend.query_artifacts({
            "keywords": "climate"
        })

    pd.testing.assert_frame_equal(
        original,
        loaded_backend.get_table("datasets")
    )

def test_zenodo_tier2_calls_validate_urls(
    empty_backend, monkeypatch
):
    validate = Mock(wraps=empty_backend.validate_urls)

    monkeypatch.setattr(
        empty_backend, "validate_urls", validate
    )

    result = empty_backend.query_artifacts({
        "record_id": "16537543",
    })

    validate.assert_called_once()

    candidates = validate.call_args.args[0]

    assert isinstance(candidates, pd.DataFrame)
    assert candidates.attrs["table_name"] == "resources"

    assert not result.empty
    assert result["url_valid"].all()

    pd.testing.assert_frame_equal(
        result,
        empty_backend.get_table("resources")
    )

def test_zenodo_tier1_does_not_call_validate_urls(
    empty_backend, monkeypatch
):
    validate = Mock(wraps=empty_backend.validate_urls)

    monkeypatch.setattr(
        empty_backend, "validate_urls", validate
    )

    result = empty_backend.query_artifacts({
        "keywords": "climate",
    })

    validate.assert_not_called()

    assert not result.empty
    assert result.attrs["table_name"] == "datasets"

def test_zenodo_empty_resource_query(
    empty_backend, monkeypatch
):
    monkeypatch.setattr(
        empty_backend,
        "_records_from_params",
        Mock(return_value=[])
    )

    validate = Mock(wraps=empty_backend.validate_urls)

    monkeypatch.setattr(
        empty_backend, "validate_urls", validate
    )

    result = empty_backend.query_artifacts({
        "record_id": "16537543",
    })

    validate.assert_called_once()

    assert result.empty
    assert list(result.columns) == Zenodo.RESOURCE_COLUMNS
    assert result.attrs["table_name"] == "resources"

    assert "resources" in empty_backend._cache
    assert empty_backend.get_table("resources").empty

def test_zenodo_tier1_skips_url_validation(
    empty_backend, monkeypatch
):
    validate = Mock(
        side_effect=AssertionError(
            "Unexpected URL validation"
        )
    )

    monkeypatch.setattr(
        empty_backend, "_url_exists", validate
    )

    result = empty_backend.query_artifacts({
        "keywords": "climate",
    })

    assert result.attrs["table_name"] == "datasets"
    assert result.iloc[0]["resource_count"] == 2

    validate.assert_not_called()

# =============================================================================
# 14) Standardized backend behavior
# =============================================================================

@pytest.mark.parametrize(
    "values,relation,expected_rows",
    [
        (
            ["hello", "world", None, "climate", float("nan")],
            "!= hello",
            [2, 4],
        ),
        (
            [1, 2, None, 3, float("nan")],
            "!= 2",
            [1, 4],
        ),
    ],
)
def test_zenodo_relation_excludes_missing_values(
    empty_backend,
    values,
    relation,
    expected_rows,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "value": values,
    })

    matches = empty_backend.find_relation(
        "value",
        relation,
    )

    assert [
        match.row_num for match in matches
    ] == expected_rows


def test_zenodo_list_empty_cache_returns_empty_list(
    empty_backend,
    capsys,
):
    assert empty_backend.list() == []
    assert empty_backend.list(collection=True) == []

    assert capsys.readouterr().out == ""


def test_zenodo_find_cell_missing_value_warning(
    empty_backend,
    capsys,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "title": ["alpha", "beta"],
    })

    assert empty_backend.find_cell("unknown") == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: unknown is not a value in this cache"
    )


@pytest.mark.parametrize("use_query_artifacts", [False, True])
def test_zenodo_find_relation_missing_column_warning(
    empty_backend,
    capsys,
    use_query_artifacts,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "title": ["alpha", "beta"],
    })

    if use_query_artifacts:
        matches = empty_backend.query_artifacts(
            "missing_column = alpha"
        )
    else:
        matches = empty_backend.find_relation(
            "missing_column",
            "= alpha",
        )

    assert matches == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: 'missing_column' is not a column in this cache. "
        "First run a dict query"
    )


def test_zenodo_find_relation_no_matching_rows_warning(
    empty_backend,
    capsys,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "score": [1, 2, 3],
    })

    assert empty_backend.find_relation(
        "score",
        "> 100",
    ) == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "score > 100 in this cache."
    )


def test_zenodo_find_relation_empty_table_warning(
    empty_backend,
    capsys,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "score": [],
    })

    assert empty_backend.find_relation(
        "score",
        "> 5",
    ) == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "score > 5 in this cache."
    )


def test_zenodo_uses_normalized_query_warning(
    empty_backend,
    capsys,
):
    empty_backend._cache["datasets"] = OrderedDict({
        "score": [1, 2, 3],
    })

    query = "score   >=   100"

    assert empty_backend.query_artifacts(query) == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "score >= '100' in this cache."
    )

# =============================================================================
# 15) Column-level statistical summaries
# =============================================================================

@pytest.mark.parametrize(
    "values,expected_min,expected_max,expected_avg,expected_std",
    [
        ([1, 2, 3], 1, 3, 2.0, (2 / 3) ** 0.5),
        ([5], 5, 5, 5.0, 0.0),
        ([1, None, 3], 1, 3, 2.0, 1.0),
        ([100, 200, 300], 100, 300, 200.0, (20000 / 3) ** 0.5),
    ],
)
def test_zenodo_summary_numeric_statistics(
    empty_backend,
    values,
    expected_min,
    expected_max,
    expected_avg,
    expected_std,
):
    empty_backend._cache["sample"] = OrderedDict({
        "size": values,
    })

    summary = empty_backend.summary("sample")
    row = summary.set_index("column").loc["size"]

    assert row["unique"] == len(
        pd.Series(values).dropna().unique()
    )

    assert row["min"] == pytest.approx(expected_min)
    assert row["max"] == pytest.approx(expected_max)
    assert row["avg"] == pytest.approx(expected_avg)
    assert row["std_dev"] == pytest.approx(expected_std)


def test_zenodo_summary_nested_metadata(empty_backend):
    empty_backend._cache["datasets"] = OrderedDict({
        "creators": [
            [{"name": "Author A"}],
            [{"name": "Author B"}],
            [{"name": "Author A"}],
            None,
        ],
        "resource_type": [
            {"type": "dataset"},
            {"type": "dataset"},
            {"type": "software"},
            None,
        ],
    })

    summary = empty_backend.summary("datasets").set_index(
        "column"
    )

    assert summary.loc["creators", "unique"] == 2
    assert summary.loc["resource_type", "unique"] == 2

    for column in ["creators", "resource_type"]:
        for statistic in ["min", "max", "avg", "std_dev"]:
            assert pd.isna(summary.loc[column, statistic])


def test_zenodo_summary_text_statistics(empty_backend):
    empty_backend._cache["resources"] = OrderedDict({
        "format": ["csv", "json", "csv", None],
    })

    summary = empty_backend.summary("resources")
    row = summary.set_index("column").loc["format"]

    assert row["unique"] == 2
    assert row["min"] == "csv"
    assert row["max"] == "json"
    assert pd.isna(row["avg"])
    assert pd.isna(row["std_dev"])


def test_zenodo_summary_all_missing_values(empty_backend):
    empty_backend._cache["sample"] = OrderedDict({
        "size": [None, float("nan")],
    })

    summary = empty_backend.summary("sample")
    row = summary.set_index("column").loc["size"]

    assert row["unique"] == 0

    for statistic in ["min", "max", "avg", "std_dev"]:
        assert pd.isna(row[statistic])


def test_zenodo_summary_empty_cached_table(empty_backend):
    empty_backend._cache["resources"] = OrderedDict({
        "name": [],
        "size": [],
    })

    summary = empty_backend.summary("resources")

    assert summary["column"].tolist() == ["name", "size"]
    assert summary["unique"].tolist() == [0, 0]

    assert summary[
        ["min", "max", "avg", "std_dev"]
    ].isna().all().all()


def test_zenodo_summary_empty_cache(empty_backend):
    assert empty_backend.summary() == [[]]


def test_zenodo_summary_preserves_cache(empty_backend):
    empty_backend._cache["datasets"] = OrderedDict({
        "resource_count": [1, 2, 3],
        "keywords": [
            ["climate"],
            ["battery"],
            ["climate", "wildfire"],
        ],
    })

    original_cache = empty_backend.process_artifacts()

    empty_backend.summary()
    empty_backend.summary("datasets")

    assert empty_backend.process_artifacts() == original_cache