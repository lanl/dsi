"""Tests for the RCSBPDB query_artifacts webserver user API."""

from collections import OrderedDict
from unittest.mock import Mock

import pandas as pd
import pytest
import requests

from dsi.backend.webserver.rcsbpdb import RCSBPDB, FileResource, RCSBPDBResolution

TEST_DOIS = [
    "10.2210/pdb1cbs/pdb",
    "10.2210/pdb4hhb/pdb",
]

TEST_PDB_IDS = ["1CBS", "4HHB"]


def sample_entry_metadata(pdb_id="1CBS", title=None):
    """Small RCSB Data API-like entry payload."""
    title = title or f"Sample structure {pdb_id}"
    return {
        "struct": {"title": title},
        "exptl": [{"method": "X-RAY DIFFRACTION"}],
        "struct_keywords": {
            "pdbx_keywords": "DNA BINDING PROTEIN",
            "text": "sample keywords",
        },
        "rcsb_accession_info": {
            "initial_release_date": "1994-01-31T00:00:00+0000",
            "revision_date": "2020-07-29T00:00:00+0000",
        },
        "citation": [{"pdbx_database_id_DOI": f"10.2210/pdb{pdb_id.lower()}/pdb"}],
        "rcsb_primary_citation": {
            "pdbx_database_id_DOI": f"10.2210/pdb{pdb_id.lower()}/pdb",
            "rcsb_authors": ["Example Author"],
        },
        "pdbx_struct_assembly": [{"id": "1"}],
    }


def mock_request(self, endpoint, params=None):
    """Mock RCSB Data API GET helper."""
    pdb_id = endpoint.rstrip("/").split("/")[-1].upper()
    entries = {
        "1CBS": sample_entry_metadata(
            "1CBS", "CRYSTAL STRUCTURE OF A DNA-BINDING PROTEIN"
        ),
        "4HHB": sample_entry_metadata(
            "4HHB", "THE CRYSTAL STRUCTURE OF HUMAN DEOXYHAEMOGLOBIN"
        ),
        "2XYZ": sample_entry_metadata("2XYZ", "MOCK SEARCH RESULT STRUCTURE"),
    }
    if pdb_id in entries:
        return entries[pdb_id]

    response = requests.Response()
    response.status_code = 404
    raise requests.HTTPError(response=response)


def mock_post_json(self, endpoint, payload):
    """Mock RCSB Search API POST helper."""

    assert payload["return_type"] == "entry"

    return {
        "result_set": [
            {"identifier": "1CBS"},
            {"identifier": "4HHB"},
        ]
    }


@pytest.fixture(autouse=True)
def mocked_rcsb(monkeypatch):
    """Keep RCSB API and URL requests deterministic and offline."""

    class FakeURLResponse:
        status_code = 200
        headers = {"content-type": "application/octet-stream"}

        def raise_for_status(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(RCSBPDB, "_request", mock_request)
    monkeypatch.setattr(RCSBPDB, "_post_json", mock_post_json)

    monkeypatch.setattr(
        requests.Session,
        "head",
        lambda *args, **kwargs: FakeURLResponse(),
    )
    monkeypatch.setattr(
        requests.Session,
        "get",
        lambda *args, **kwargs: FakeURLResponse(),
    )


@pytest.fixture
def backend():
    """Fresh, connected-but-empty RCSBPDB backend."""
    instance = RCSBPDB()
    yield instance
    instance.close()


# ---------------------------------------------------------------------------
# Initialization and helper behavior
# ---------------------------------------------------------------------------

def test_initialization_creates_empty_ordered_cache(backend):
    assert not hasattr(backend, "_loaded")
    assert isinstance(backend._cache, OrderedDict)
    assert backend._cache == OrderedDict()

    assert backend.list() == []
    assert backend.list(collection=True) == []

    assert backend.process_artifacts() == OrderedDict()


def test_initialization_calls_validation(monkeypatch):
    calls = []
    monkeypatch.setattr(RCSBPDB, "validate_connection", lambda self: calls.append(True) or True)
    instance = RCSBPDB()
    try:
        assert calls == [True]
        assert instance._cache == OrderedDict()
    finally:
        instance.close()


def test_initialization_raises_when_connection_is_invalid(monkeypatch):
    session = Mock()

    monkeypatch.setattr(
        RCSBPDB,
        "_create_session",
        lambda self, retries: session,
    )

    monkeypatch.setattr(
        RCSBPDB,
        "validate_connection",
        lambda self: False,
    )

    with pytest.raises(
        ConnectionError,
        match="Validating RCSBPDB connection failed",
    ):
        RCSBPDB()

    session.close.assert_called_once_with()


def test_only_validate_still_creates_session_and_cache():
    instance = RCSBPDB(only_validate=True)
    try:
        assert hasattr(instance, "session")
        assert isinstance(instance._cache, OrderedDict)
        assert instance._cache == OrderedDict()
    finally:
        instance.close()


def test_normalization_and_identifier_classification():
    assert RCSBPDB.normalize_doi("doi:10.2210/pdb1cbs/pdb") == "10.2210/pdb1cbs/pdb"
    assert RCSBPDB.normalize_pdb_id("4hhb") == "4HHB"
    assert RCSBPDB.classify_identifier("1CBS") == "pdb_id"
    assert RCSBPDB.classify_identifier("10.2210/pdb1cbs/pdb") == "rcsbpdb_doi"
    assert RCSBPDB.classify_identifier("not-a-pdb-id") == "other"


def test_validate_connection(backend):
    class FakeResponse:
        def raise_for_status(self):
            return None

    class FakeSession:
        def get(self, url, timeout=60, verify=True):
            return FakeResponse()

        def close(self):
            return None

    backend.session = FakeSession()
    assert backend.validate_connection() is True


def test_get_schema_describes_webserver_queries(backend):
    schema = backend.get_schema()

    assert isinstance(schema, str)

    required_terms = [
        "Dictionary input",
        "String input",
        "Tier 1",
        "Tier 2",
        "pandas DataFrame",
        "OrderedDict",
        "keywords",
        "authors",
        "experimental_method",
        "pdb_id",
        "doi",
        "identifiers",
        "automatically determined",
        "matching rows",
        "one-indexed",
        "pdb_datasets_",
        "pdb_resources_",
        'result.attrs["table_name"]',
    ]

    assert all(term in schema for term in required_terms)

    assert "return_type" not in schema
    assert "Other operations" not in schema


# ---------------------------------------------------------------------------
# Tiered remote retrieval through query_artifacts
# ---------------------------------------------------------------------------

def test_query_artifacts_discovery_returns_one_dataframe_and_caches_it(backend):
    result = backend.query_artifacts({"keywords": "hemoglobin", "limit": 2})

    assert isinstance(result, pd.DataFrame)
    assert list(result.columns) == RCSBPDB.DATASET_SCHEMA
    assert set(result["dataset_id"]) == {"1CBS", "4HHB"}
    assert result.attrs["table_name"] == "pdb_datasets_hemoglobin"
    assert list(backend._cache) == ["pdb_datasets_hemoglobin"]
    assert isinstance(backend._cache["pdb_datasets_hemoglobin"], OrderedDict)
    assert backend.get_table("pdb_datasets_hemoglobin").equals(result)
    assert result["resource_count"].isna().all()

def test_search_api_automatically_requests_entry_identifiers(
    backend, monkeypatch
):
    search = Mock(
        return_value={
            "result_set": [
                {"identifier": "1CBS"},
                {"identifier": "4HHB"},
            ]
        }
    )

    monkeypatch.setattr(backend, "_post_json", search)

    query = {
        "keywords": "hemoglobin",
        "limit": 2,
    }

    original_query = query.copy()

    result = backend.query_artifacts(query)

    search.assert_called_once()

    endpoint, payload = search.call_args.args

    assert endpoint == backend.ENDPOINTS["search"]
    assert payload["return_type"] == "entry"
    assert payload["request_options"]["paginate"]["rows"] == 2

    assert query == original_query
    assert isinstance(result, pd.DataFrame)
    assert list(result.columns) == RCSBPDB.DATASET_SCHEMA

def test_tier1_does_not_validate_resource_urls(
    backend, monkeypatch
):
    validate = Mock(
        side_effect=AssertionError("Unexpected URL validation")
    )

    monkeypatch.setattr(
        backend,
        "validate_urls",
        validate,
    )

    result = backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    assert isinstance(result, pd.DataFrame)
    assert not result.empty
    assert list(result.columns) == RCSBPDB.DATASET_SCHEMA

    validate.assert_not_called()

def test_tier2_automatically_calls_validate_urls(
    backend, monkeypatch
):
    validate = Mock(wraps=backend.validate_urls)

    monkeypatch.setattr(
        backend,
        "validate_urls",
        validate,
    )

    result = backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    validate.assert_called_once()

    candidates = validate.call_args.args[0]

    assert isinstance(candidates, pd.DataFrame)
    assert candidates.attrs["table_name"] == "pdb_resources_1cbs"

    assert isinstance(result, pd.DataFrame)
    assert not result.empty
    assert list(result.columns) == RCSBPDB.RESOURCE_SCHEMA

    assert backend.get_table(
        result.attrs["table_name"]
    ).equals(result)


def test_query_artifacts_handles_sql_style_apostrophe(backend):
    backend._cache["sample"] = OrderedDict(
        [
            ("title", ["O'Brien", "Other"]),
        ]
    )

    matches = backend.query_artifacts("title = 'O''Brien'")

    assert len(matches) == 1
    assert matches[0].value == ["O'Brien"]

def test_query_artifacts_contains_treats_dot_as_literal(backend):
    backend._cache["sample"] = OrderedDict(
        [
            ("title", ["protein.a", "proteinXa"]),
        ]
    )

    matches = backend.query_artifacts("title ~~ 'protein.a'")

    assert len(matches) == 1
    assert matches[0].value == ["protein.a"]

def test_query_artifacts_selected_entry_returns_resources_and_retains_discovery(backend):
    discovery = backend.query_artifacts({"keywords": "hemoglobin", "limit": 2})
    resources = backend.query_artifacts({"pdb_id": "4HHB"})

    assert isinstance(resources, pd.DataFrame)
    assert list(resources.columns) == RCSBPDB.RESOURCE_SCHEMA
    assert not resources.empty
    assert set(resources["dataset_id"]) == {"4HHB"}
    assert resources.attrs["table_name"] == "pdb_resources_4hhb"
    assert list(backend._cache) == [
        discovery.attrs["table_name"],
        resources.attrs["table_name"],
    ]
    assert backend.get_table(discovery.attrs["table_name"]).equals(discovery)
    assert backend.get_table(resources.attrs["table_name"]).equals(resources)


def test_query_artifacts_accepts_doi_and_identifier_list(backend):
    one_entry = backend.query_artifacts({"doi": "10.2210/pdb1cbs/pdb"})
    many_entries = backend.query_artifacts({"identifiers": TEST_DOIS})

    assert set(one_entry["dataset_id"]) == {"1CBS"}
    assert set(many_entries["dataset_id"]) == {"1CBS", "4HHB"}
    assert one_entry.attrs["table_name"] == "pdb_resources_1cbs"
    assert many_entries.attrs["table_name"] == "pdb_resources_1cbs_4hhb"


def test_query_artifacts_invalid_identifier_returns_one_errors_dataframe(backend):
    result = backend.query_artifacts({"pdb_id": "not-a-pdb-id"})

    assert isinstance(result, pd.DataFrame)
    assert list(result.columns) == RCSBPDB.ERROR_SCHEMA
    assert len(result) == 1
    assert result.iloc[0]["status"] == "skipped"
    assert result.attrs["table_name"].endswith("_errors")
    assert result.attrs["table_name"] in backend._cache


@pytest.mark.parametrize(
    "query",
    [
        {"not_supported": "value"},
        {"keywords": "hemoglobin", "return_type": "entry"},
        {"keywords": "hemoglobin", "return_type": "polymer_entity"},
        {"pdb_id": "1CBS", "return_type": "entry"},
    ],
)
def test_query_artifacts_rejects_invalid_dictionary_input(backend, query):
    with pytest.raises(
        ValueError,
        match="Unsupported rcsbpdb search params",
    ):
        backend.query_artifacts(query)

    assert backend._cache == OrderedDict()


def test_query_artifacts_rejects_empty_or_non_query_input(
    backend,
    monkeypatch,
):
    discovery = Mock(
        side_effect=AssertionError(
            "Empty dictionary triggered an API query"
        )
    )

    monkeypatch.setattr(
        backend,
        "_query_discovery",
        discovery,
    )

    with pytest.raises(
        ValueError,
        match="dictionary of parameters",
    ):
        backend.query_artifacts("")

    with pytest.raises(
        ValueError,
        match="dictionary of parameters",
    ):
        backend.query_artifacts(["1CBS"])

    with pytest.raises(
        ValueError,
        match="dictionary cannot be empty",
    ):
        backend.query_artifacts({})

    discovery.assert_not_called()

    assert backend._cache == OrderedDict()


# ---------------------------------------------------------------------------
# Cached-data query behavior and exploration helpers
# ---------------------------------------------------------------------------

def test_query_artifacts_simple_string_uses_find_cell(
    backend, monkeypatch
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    request = Mock(
        side_effect=AssertionError("Unexpected Data API request")
    )

    search = Mock(
        side_effect=AssertionError("Unexpected Search API request")
    )

    monkeypatch.setattr(backend, "_request", request)
    monkeypatch.setattr(backend, "_post_json", search)

    matches = backend.query_artifacts("1CBS")

    assert isinstance(matches, list)
    assert matches

    assert all(
        isinstance(match, backend.ValueObject)
        for match in matches
    )

    assert all(match.type == "row" for match in matches)
    assert all(match.row_num >= 1 for match in matches)

    assert all(
        isinstance(match.value, list)
        for match in matches
    )

    assert all(
        len(match.value) == len(match.c_name)
        for match in matches
    )

    assert any(
        match.t_name == "pdb_datasets_hemoglobin"
        for match in matches
    )

    request.assert_not_called()
    search.assert_not_called()

def test_find_cell_returns_unique_matching_rows(backend):
    backend._cache["sample"] = OrderedDict(
        [
            ("dataset_id", ["1CBS", "4HHB"]),
            ("title", ["Structure 1CBS", "Second structure"]),
            ("description", ["Protein 1CBS", "Other protein"]),
        ]
    )

    matches = backend.find_cell("1CBS")

    assert isinstance(matches, list)
    assert len(matches) == 1

    match = matches[0]

    assert isinstance(match, backend.ValueObject)
    assert match.t_name == "sample"
    assert match.c_name == [
        "dataset_id",
        "title",
        "description",
    ]

    assert match.value == [
        "1CBS",
        "Structure 1CBS",
        "Protein 1CBS",
    ]

    assert match.row_num == 1
    assert match.type == "row"

def test_find_cell_returns_row_valueobject(backend):
    backend._cache["sample"] = OrderedDict(
        [
            ("dataset_id", ["1CBS", "4HHB"]),
            ("title", ["First structure", "Second structure"]),
        ]
    )

    matches = backend.find_cell("1CBS")

    assert len(matches) == 1

    match = matches[0]

    assert isinstance(match, backend.ValueObject)
    assert match.t_name == "sample"
    assert match.c_name == ["dataset_id", "title"]
    assert match.value == ["1CBS", "First structure"]
    assert match.row_num == 1
    assert match.type == "row"

def test_find_cell_returns_empty_list_for_no_match(
    backend,
    capsys,
):
    backend._cache["sample"] = OrderedDict(
        [
            ("dataset_id", ["1CBS", "4HHB"]),
        ]
    )

    assert backend.find_cell("NOT_PRESENT") == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: NOT_PRESENT is not a value in this cache"
    )

@pytest.mark.parametrize(
    ("query", "expected_ids"),
    [
        ("dataset_id = 1CBS", {"1CBS"}),
        ("dataset_id == 4HHB", {"4HHB"}),
        ("dataset_id != 1CBS", {"4HHB"}),
        ("dataset_id ~ 1CB", {"1CBS"}),
        ("dataset_id ~~ 4HH", {"4HHB"}),
        ("dataset_id = DOES_NOT_EXIST", set()),
    ],
)
def test_query_artifacts_relational_parser_with_cached_data(
    backend,
    query,
    expected_ids,
):
    backend.query_artifacts({"keywords": "hemoglobin", "limit": 2})

    matches = backend.query_artifacts(query)

    actual_ids = {
        match.value[match.c_name.index("dataset_id")]
        for match in matches
    }

    assert actual_ids == expected_ids
    assert all(match.type == "relation" for match in matches)
    assert all(
        match.t_name == "pdb_datasets_hemoglobin"
        for match in matches
    )

@pytest.mark.parametrize(
    ("query", "expected_values"),
    [
        ("score > 5", [10]),
        ("score >= 5", [5, 10]),
        ("score < 5", [1]),
        ("score <= 5", [1, 5]),
        ("score (1,5)", [1, 5]),
    ],
)

def test_query_artifacts_relational_parser_with_numeric_values(
    backend,
    query,
    expected_values,
):
    table_name = "test_numeric_values"

    backend._cache[table_name] = OrderedDict(
        [
            ("score", [1, 5, 10]),
        ]
    )

    matches = backend.query_artifacts(query)

    actual_values = [
        match.value[match.c_name.index("score")]
        for match in matches
    ]

    assert actual_values == expected_values
    assert all(match.type == "relation" for match in matches)


def test_find_relation_only_filters_cache_and_returns_valueobjects(backend, monkeypatch):
    backend.query_artifacts({"keywords": "hemoglobin", "limit": 2})

    def fail_if_called(*args, **kwargs):
        raise AssertionError("find_relation() must not perform remote API retrieval")

    monkeypatch.setattr(backend, "_post_json", fail_if_called)
    monkeypatch.setattr(backend, "_request", fail_if_called)

    matches = backend.find_relation("dataset_id", "= 1CBS")

    assert isinstance(matches, list)
    assert len(matches) == 1
    assert matches[0].type == "relation"
    assert matches[0].value[matches[0].c_name.index("dataset_id")] == "1CBS"


def test_find_relation_returns_empty_list_when_no_cached_rows_match(
    backend,
    capsys,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    capsys.readouterr()

    assert backend.find_relation(
        "dataset_id",
        "= DOES_NOT_EXIST",
    ) == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "dataset_id = DOES_NOT_EXIST in this cache."
    )


def test_find_relation_requires_column_and_relation(backend):
    with pytest.raises(TypeError):
        backend.find_relation("dataset_id = 1CBS")

    with pytest.raises(
        TypeError,
        match="expects a string column name and relation",
    ):
        backend.find_relation({"keywords": "hemoglobin"}, "= 1CBS")


@pytest.mark.parametrize(
    ("column", "relation", "expected_rows"),
    [
        ("name", "= alpha", [1]),
        ("name", "== beta", [2]),
        ("name", "!= alpha", [2, 3]),
        ("name", "~ ALP", [1, 3]),
        ("name", "~~ ALP", [1, 3]),
        ("score", "> 5", [3]),
        ("score", ">= 5", [2, 3]),
        ("score", "< 5", [1]),
        ("score", "<= 5", [1, 2]),
        ("score", "(1, 5)", [1, 2]),
    ],
)
def test_find_relation_operators_and_one_indexed_rows(
    backend, column, relation, expected_rows
):
    backend._cache["sample"] = OrderedDict(
        [("name", ["alpha", "beta", "alphabet"]), ("score", [1, 5, 10])]
    )
    matches = backend.find_relation(column, relation)
    assert [match.row_num for match in matches] == expected_rows
    assert all(match.type == "relation" for match in matches)


@pytest.mark.parametrize(
    "column, relation",
    [
        ("dataset_id", "= 1CBS"),
        ("raw_metadata", "~~ 1CBS"),
    ],
)
def test_find_relation_shared_columns_prefer_dataset_table(
    backend,
    column,
    relation,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    matches = backend.find_relation(
        column,
        relation,
    )

    assert matches

    assert all(
        match.t_name == "pdb_datasets_hemoglobin"
        for match in matches
    )


def test_find_relation_shared_column_with_only_resources(
    backend,
):
    backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    matches = backend.find_relation(
        "dataset_id",
        "= 1CBS",
    )

    assert matches

    assert all(
        match.t_name == "pdb_resources_1cbs"
        for match in matches
    )


def test_find_relation_unique_column_returns_one_table(
    backend,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    matches = backend.find_relation(
        "format",
        "= cif",
    )

    assert matches

    assert all(
        match.t_name == "pdb_resources_1cbs"
        for match in matches
    )


def test_find_relation_ambiguous_column_returns_empty(
    backend,
    capsys,
):
    backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    backend.query_artifacts({
        "pdb_id": "4HHB",
    })

    matches = backend.find_relation(
        "format",
        "= cif",
    )

    captured = capsys.readouterr()

    assert matches == []
    assert "WARNING" in captured.out
    assert "format" in captured.out
    assert "multiple tables" in captured.out


@pytest.mark.parametrize(
    "column, relation",
    [
        ("dataset_id", "= 1CBS"),
        ("raw_metadata", "~~ 1CBS"),
    ],
)
def test_find_relation_multiple_dataset_tables_returns_empty(
    backend,
    capsys,
    column,
    relation,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    backend.query_artifacts({
        "keywords": "genomics",
        "limit": 2,
    })

    matches = backend.find_relation(
        column,
        relation,
    )

    captured = capsys.readouterr()

    assert matches == []
    assert "WARNING" in captured.out
    assert column in captured.out
    assert "multiple tables" in captured.out


def test_find_relation_multiple_resource_tables_returns_empty(
    backend,
    capsys,
):
    backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    backend.query_artifacts({
        "pdb_id": "4HHB",
    })

    matches = backend.find_relation(
        "dataset_id",
        "= 1CBS",
    )

    captured = capsys.readouterr()

    assert matches == []
    assert "WARNING" in captured.out
    assert "dataset_id" in captured.out
    assert "multiple tables" in captured.out


def test_find_relation_prefers_dataset_over_multiple_resources(
    backend,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    backend.query_artifacts({
        "pdb_id": "4HHB",
    })

    matches = backend.find_relation(
        "dataset_id",
        "= 1CBS",
    )

    assert len(matches) == 1
    assert matches[0].t_name == "pdb_datasets_hemoglobin"
    assert matches[0].row_num == 1


def test_find_cell_second_row_is_one_indexed(backend):
    backend._cache["sample"] = OrderedDict(
        [
            ("name", ["alpha", "beta"]),
            ("score", [1, 2]),
        ]
    )

    matches = backend.find_cell("beta")

    assert len(matches) == 1
    assert matches[0].row_num == 2
    assert matches[0].type == "row"
    assert matches[0].c_name == ["name", "score"]
    assert matches[0].value == ["beta", 2]

def test_find_cell_matches_numeric_string(backend):
    backend._cache["sample"] = OrderedDict({
        "name": ["alpha", "beta"],
        "score": [2, 7],
    })

    matches = backend.find_cell("2")

    assert len(matches) == 1
    assert matches[0].t_name == "sample"
    assert matches[0].row_num == 1
    assert matches[0].type == "row"
    assert matches[0].value == ["alpha", 2]


def test_find_cell_matches_numeric_substring(backend):
    backend._cache["sample"] = OrderedDict({
        "name": ["alpha", "beta"],
        "score": [2500, 7000],
    })

    matches = backend.find_cell("25")

    assert len(matches) == 1
    assert matches[0].row_num == 1
    assert matches[0].value == ["alpha", 2500]


def test_find_cell_matches_boolean_string(backend):
    backend._cache["sample"] = OrderedDict({
        "name": ["alpha", "beta"],
        "valid": [True, False],
    })

    matches = backend.find_cell("true")

    assert len(matches) == 1
    assert matches[0].row_num == 1
    assert matches[0].value == ["alpha", True]


def test_find_cell_does_not_duplicate_numeric_matches(backend):
    backend._cache["sample"] = OrderedDict({
        "name": ["record2", "record7"],
        "score": [2, 7],
    })

    matches = backend.find_cell("2")

    assert len(matches) == 1
    assert matches[0].row_num == 1


def test_find_cell_excludes_missing_values(backend):
    backend._cache["sample"] = OrderedDict({
        "name": [None, "Hemoglobin"],
        "score": [float("nan"), 5],
    })

    assert backend.find_cell("none") == []
    assert backend.find_cell("nan") == []


def test_find_cell_rejects_non_string_input(backend):
    backend._cache["sample"] = OrderedDict({
        "score": [2, 7],
    })

    assert backend.find_cell(2) == []
    assert backend.find_cell(None) == []


def test_process_artifacts_returns_independent_copy(backend):
    result = backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    table_name = result.attrs["table_name"]

    original_name = (
        backend._cache[table_name]["name"][0]
    )

    copied_tables = backend.process_artifacts()

    copied_tables[table_name]["name"][0] = (
        "Modified name"
    )

    assert (
        backend._cache[table_name]["name"][0]
        == original_name
    )


def test_process_artifacts_copies_nested_values(backend):
    backend._cache["sample"] = OrderedDict({
        "raw_metadata": [
            {"keywords": ["protein"]}
        ],
    })

    copied_tables = backend.process_artifacts()

    copied_tables["sample"]["raw_metadata"][0][
        "keywords"
    ].append("modified")

    assert (
        backend._cache["sample"]["raw_metadata"][0]
        == {"keywords": ["protein"]}
    )


def test_get_table_dict_returns_copy(backend):
    result = backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    table_name = result.attrs["table_name"]

    original_name = (
        backend._cache[table_name]["name"][0]
    )

    copied_table = backend.get_table(
        table_name,
        dict_return=True,
    )

    copied_table["name"][0] = "Modified name"

    assert (
        backend._cache[table_name]["name"][0]
        == original_name
    )


def test_get_table_dataframe_returns_copy(backend):
    result = backend.query_artifacts({
        "pdb_id": "1CBS",
    })

    table_name = result.attrs["table_name"]

    original_name = (
        backend._cache[table_name]["name"][0]
    )

    dataframe = backend.get_table(table_name)

    assert dataframe.attrs["table_name"] == table_name

    dataframe.loc[0, "name"] = "Modified name"

    assert (
        backend._cache[table_name]["name"][0]
        == original_name
    )


def test_get_table_copies_nested_values(backend):
    backend._cache["sample"] = OrderedDict({
        "raw_metadata": [
            {"keywords": ["protein"]}
        ],
    })

    dataframe = backend.get_table("sample")

    dataframe.at[0, "raw_metadata"][
        "keywords"
    ].append("modified")

    assert (
        backend._cache["sample"]["raw_metadata"][0]
        == {"keywords": ["protein"]}
    )

def test_display_list_and_summary_use_cached_tables(backend):
    datasets = backend.query_artifacts({"keywords": "hemoglobin", "limit": 2})
    resources = backend.query_artifacts({"pdb_id": "1CBS"})

    assert backend.list(collection=True) == [
        datasets.attrs["table_name"],
        resources.attrs["table_name"],
    ]

    displayed = backend.display(
        datasets.attrs["table_name"],
        display_cols=["dataset_id", "title"],
    )

    assert list(displayed.columns) == ["dataset_id", "title"]
    assert displayed.attrs["max_rows"] == len(datasets)

    summary = backend.summary(datasets.attrs["table_name"])

    assert isinstance(summary, pd.DataFrame)
    assert "dataset_id" in set(summary["column"])

def test_process_artifacts_without_arguments_returns_copy(backend):
    result = backend.query_artifacts({"pdb_id": "1CBS"})

    cached_tables = backend.process_artifacts()

    assert cached_tables == backend._cache
    assert cached_tables is not backend._cache

    assert list(cached_tables) == [
        result.attrs["table_name"]
    ]

def test_query_artifacts_warns_and_returns_empty_list_for_no_match(
    backend,
    capsys,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    capsys.readouterr()

    result = backend.query_artifacts(
        "THIS_VALUE_SHOULD_NOT_EXIST"
    )

    assert result == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: THIS_VALUE_SHOULD_NOT_EXIST "
        "is not a value in this cache"
    )

def test_query_artifacts_warns_for_relational_no_match(
    backend,
    capsys,
):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    capsys.readouterr()

    result = backend.query_artifacts(
        "dataset_id = DOES_NOT_EXIST"
    )

    assert result == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "dataset_id = 'DOES_NOT_EXIST' in this cache."
    )

def test_validate_urls_uses_selected_resource_table(backend, monkeypatch):
    resources = backend.query_artifacts({"pdb_id": "1CBS"})

    class FakeResponse:
        status_code = 200
        headers = {"content-type": "application/octet-stream"}

        def close(self):
            return None

    class FakeSession:
        def head(self, *args, **kwargs):
            return FakeResponse()

        def get(self, *args, **kwargs):
            return FakeResponse()

        def close(self):
            return None

    backend.session = FakeSession()
    checks = backend.validate_urls(resources.attrs["table_name"])
    assert len(checks) == len(resources)
    assert all(check["is_valid"] for check in checks)


def test_tier2_returns_and_caches_only_valid_urls(backend, monkeypatch):
    checked_urls = []

    def check_url(url):
        checked_urls.append(url)

        # Accept only the first candidate URL.
        valid = len(checked_urls) == 1

        return {
            "is_valid": valid,
            "status_code": 200 if valid else 404,
            "method_used": "HEAD",
            "error": None,
        }

    monkeypatch.setattr(backend, "_check_resource_url", check_url)

    result = backend.query_artifacts({"pdb_id": "1CBS"})

    assert len(checked_urls) > 1
    assert len(result) == 1
    assert result.iloc[0]["download_url"] == checked_urls[0]

    table_name = result.attrs["table_name"]
    cached = backend.get_table(table_name)

    assert cached["download_url"].tolist() == [checked_urls[0]]

def test_tier2_caches_empty_table_when_all_urls_invalid(
    backend,
    monkeypatch,
):
    def check_url(url):
        return {
            "is_valid": False,
            "status_code": 404,
            "method_used": "HEAD",
            "error": None,
        }

    monkeypatch.setattr(backend, "_check_resource_url", check_url)

    result = backend.query_artifacts({"pdb_id": "1CBS"})

    assert result.empty

    table_name = result.attrs["table_name"]
    assert table_name in backend._cache
    assert backend.get_table(table_name).empty

def test_tier2_does_not_cache_when_url_validation_is_uncertain(
    backend,
    monkeypatch,
):
    def check_url(url):
        return {
            "is_valid": False,
            "status_code": None,
            "method_used": "HEAD",
            "error": "connection timed out",
        }

    monkeypatch.setattr(backend, "_check_resource_url", check_url)

    with pytest.raises(ConnectionError, match="Could not reliably validate"):
        backend.query_artifacts({"pdb_id": "1CBS"})

    assert backend._cache == OrderedDict()

def test_mixed_identifier_query_warns_and_returns_successful_resources(backend):
    with pytest.warns(UserWarning, match="NOT_A_PDB_ID"):
        result = backend.query_artifacts({"identifiers": ["1CBS", "NOT_A_PDB_ID"]})
    assert isinstance(result, pd.DataFrame)
    assert set(result["dataset_id"]) == {"1CBS"}
    assert result.attrs["table_name"] in backend._cache


def test_relation_decodes_sql_style_escaped_apostrophe(backend):
    backend._cache["sample"] = OrderedDict([("title", ["O'Brien", "Other"])])
    matches = backend.find_relation("title", "= 'O''Brien'")
    assert len(matches) == 1
    assert matches[0].value == ["O'Brien"]


def test_sqlite_matching_row_contract(backend, tmp_path):
    from dsi.backend.filesystem.sqlite import Sqlite

    table = OrderedDict(
        [
            ("name", ["alpha", "beta"]),
            ("score", [1, 2]),
        ]
    )

    backend._cache["sample"] = table

    sqlite = Sqlite(str(tmp_path / "contract.db"))

    try:
        sqlite.ingest_artifacts(
            OrderedDict([("sample", table)])
        )

        pdb_matches = backend.find_cell("alpha")
        sqlite_matches = sqlite.find_cell("alpha")

        assert len(pdb_matches) == 1
        assert len(sqlite_matches) == 1

        pdb_match = pdb_matches[0]
        sqlite_match = sqlite_matches[0]

        for attribute in ("t_name", "c_name", "value"):
            assert (
                getattr(pdb_match, attribute)
                == getattr(sqlite_match, attribute)
            )

        assert pdb_match.row_num == 1
        assert sqlite_match.row_num == 1

        assert pdb_match.type == "row"

        # SQLite currently labels full-row matches as "cell",
        # although its documented return type is "row".
        assert sqlite_match.type in ("cell", "row")

        assert isinstance(
            sqlite.get_table("sample"),
            pd.DataFrame,
        )

        assert isinstance(
            backend.get_table("sample"),
            pd.DataFrame,
        )

        assert isinstance(
            sqlite.process_artifacts(),
            OrderedDict,
        )

        assert isinstance(
            backend.process_artifacts(),
            OrderedDict,
        )

        assert sqlite.num_tables() == 1
        assert backend.num_tables() == 1

    finally:
        sqlite.close()


def test_num_tables_prints_and_returns_count(backend, capsys):
    assert backend.num_tables() == 0

    backend.query_artifacts({"pdb_id": "1CBS"})
    assert backend.num_tables() == 1

    assert "1 table" in capsys.readouterr().out

    backend.query_artifacts({"keywords": "hemoglobin", "limit": 2})
    assert backend.num_tables() == 2


def test_numeric_relation_preserves_original_row_values(backend):
    backend._cache["sample"] = OrderedDict([("score", ["10", "2"])])
    matches = backend.find_relation("score", "> 5")
    assert len(matches) == 1
    assert matches[0].value == ["10"]
    assert matches[0].row_num == 1


# ---------------------------------------------------------------------------
# Existing lookup, resource, and lifecycle behavior
# ---------------------------------------------------------------------------

def test_lookup_identifier_can_skip_or_include_resources(backend):
    discovery_result = backend.lookup_identifier("1CBS", include_resources=False)
    selected_result = backend.lookup_identifier("1CBS", include_resources=True)

    assert isinstance(discovery_result, RCSBPDBResolution)
    assert discovery_result.status == "ok"
    assert discovery_result.resources_loaded is False
    assert discovery_result.files == []
    assert selected_result.resources_loaded is True
    assert len(selected_result.files) >= 8


def test_build_file_resources(backend):
    resources = backend._build_file_resources("1CBS", sample_entry_metadata("1CBS"))
    assert resources
    assert all(isinstance(resource, FileResource) for resource in resources)
    assert {resource.label for resource in resources} >= {"1cbs.cif", "1cbs.pdb"}


def test_close_resets_ordered_cache(backend):
    backend.query_artifacts({
        "keywords": "hemoglobin",
        "limit": 2,
    })

    assert backend._cache

    backend.close()

    assert not hasattr(backend, "_loaded")
    assert isinstance(backend._cache, OrderedDict)
    assert backend._cache == OrderedDict()
    assert backend.list(collection=True) == []


def test_context_manager_closes_backend(monkeypatch):
    with RCSBPDB() as instance:
        close = Mock(wraps=instance.session.close)

        monkeypatch.setattr(
            instance.session,
            "close",
            close,
        )

        instance.query_artifacts({
            "keywords": "hemoglobin",
            "limit": 2,
        })

        assert instance.list(collection=True)

    close.assert_called_once_with()

    assert not hasattr(instance, "_loaded")
    assert isinstance(instance._cache, OrderedDict)
    assert instance._cache == OrderedDict()
    assert instance.list(collection=True) == []


def test_read_only_and_unsupported_operations(backend):
    with pytest.raises(NotImplementedError):
        backend.ingest_artifacts({})

    assert not hasattr(backend, "notebook")


# ---------------------------------------------------------------------------
# Standardized backend behavior
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "values,relation,expected_rows",
    [
        (
            ["hello", "world", None, "protein", float("nan")],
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
def test_find_relation_excludes_missing_values(
    backend,
    values,
    relation,
    expected_rows,
):
    backend._cache["sample"] = OrderedDict({
        "value": values,
    })

    matches = backend.find_relation("value", relation)

    assert [
        match.row_num for match in matches
    ] == expected_rows


@pytest.mark.parametrize(
    "values,expected_std",
    [
        ([1, 2, 3], (2 / 3) ** 0.5),
        ([5], 0.0),
    ],
)
def test_summary_population_standard_deviation(
    backend,
    values,
    expected_std,
):
    backend._cache["sample"] = OrderedDict({
        "score": values,
    })

    summary = backend.summary("sample")

    row = summary.loc[
        summary["column"] == "score"
    ].iloc[0]

    assert row["std_dev"] == pytest.approx(expected_std)


def test_list_empty_cache_has_no_output(
    backend,
    capsys,
):
    assert backend.list() == []
    assert backend.list(collection=True) == []

    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("use_query_artifacts", [False, True])
def test_find_relation_missing_column_warning(
    backend,
    capsys,
    use_query_artifacts,
):
    backend._cache["sample"] = OrderedDict({
        "name": ["alpha", "beta"],
    })

    if use_query_artifacts:
        matches = backend.query_artifacts(
            "missing_column = alpha"
        )
    else:
        matches = backend.find_relation(
            "missing_column",
            "= alpha",
        )

    assert matches == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: 'missing_column' is not a column in this cache. "
        "First run a dict query"
    )


def test_find_relation_empty_table_warning(
    backend,
    capsys,
):
    backend._cache["sample"] = OrderedDict({
        "score": [],
    })

    assert backend.find_relation("score", "> 5") == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "score > 5 in this cache."
    )


def test_find_relation_uses_normalized_query_warning(
    backend,
    capsys,
):
    backend._cache["sample"] = OrderedDict({
        "score": [1, 2, 3],
    })

    query = "score   >=   100"

    assert backend.query_artifacts(query) == []

    assert capsys.readouterr().out.strip() == (
        "WARNING: Could not find any rows where "
        "score >= '100' in this cache."
    )


@pytest.mark.parametrize(
    "query",
    [
        {"keywords": "hemoglobin", "pdb_id": "1CBS"},
        {"authors": "Smith", "doi": "10.2210/pdb4hhb/pdb"},
        {"experimental_method": "X-RAY DIFFRACTION",
         "identifiers": ["1CBS"]},
        {"keywords": "hemoglobin", "pdbID": "1CBS"},
        {"keywords": "hemoglobin", "pdbId": "1CBS"},
        {"keywords": "hemoglobin", "PDB_ID": "1CBS"},
        {"keywords": "hemoglobin", "pdbid": "1CBS"},
        {"keywords": "hemoglobin", "PDBID": "1CBS"},
        {"keywords": "hemoglobin", "DOI": "10.2210/pdb4hhb/pdb"},
    ],
)
def test_query_artifacts_rejects_mixed_tiers(
    backend, monkeypatch, query
):
    discovery = Mock()
    selected_entries = Mock()

    monkeypatch.setattr(backend, "_query_discovery", discovery)
    monkeypatch.setattr(
        backend, "_query_selected_entries", selected_entries
    )

    with pytest.raises(
        ValueError,
        match="Identifier lookup and search filters must be separate",
    ):
        backend.query_artifacts(query)

    discovery.assert_not_called()
    selected_entries.assert_not_called()

    assert backend._cache == OrderedDict()


@pytest.mark.parametrize(
    "query",
    [
        {"pdb_id": "1CBS", "limit": 5},
        {"pdb_id": "1CBS", "start": 0},
        {"doi": "10.2210/pdb4hhb/pdb", "limit": 10},
        {"identifiers": ["1CBS", "4HHB"], "start": 5},
    ],
)
def test_query_artifacts_rejects_tier2_pagination(
    backend, query
):
    with pytest.raises(
        ValueError,
        match="Pagination applies only to search queries",
    ):
        backend.query_artifacts(query)

    assert backend._cache == OrderedDict()


def test_query_artifacts_accepts_combined_tier1_filters(
    backend, monkeypatch
):
    search = Mock(wraps=backend._post_json)

    monkeypatch.setattr(backend, "_post_json", search)

    result = backend.query_artifacts({
        "keywords": "hemoglobin",
        "authors": "Example Author",
        "experimental_method": "X-RAY DIFFRACTION",
        "limit": 2,
    })

    assert isinstance(result, pd.DataFrame)
    assert list(result.columns) == RCSBPDB.DATASET_SCHEMA

    search.assert_called_once()

    _, payload = search.call_args.args

    query_node = payload["query"]

    assert query_node["type"] == "group"
    assert query_node["logical_operator"] == "and"
    assert len(query_node["nodes"]) == 3


def test_query_artifacts_accepts_combined_tier2_identifiers(
    backend,
):
    result = backend.query_artifacts({
        "pdb_id": "1CBS",
        "doi": "10.2210/pdb4hhb/pdb",
    })

    assert isinstance(result, pd.DataFrame)
    assert list(result.columns) == RCSBPDB.RESOURCE_SCHEMA

    assert set(result["dataset_id"]) == {"1CBS", "4HHB"}

    assert result.attrs["table_name"] == "pdb_resources_1cbs_4hhb"


