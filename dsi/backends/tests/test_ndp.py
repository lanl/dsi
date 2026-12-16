"""
NDP Backend Function Tests

Essential tests for NDP backend core functionality.

Remote-server calls are minimized by sharing NDP instances through
module-scoped pytest fixtures. Tests that close, query, or otherwise mutate
shared state in a way that could affect sibling tests use dedicated fixtures
or standalone instances instead.

NDP() only opens/validates a connection (no data loaded). query_artifacts()
is the tiered search entry point:
    - Tier 1 (search): keywords/creator/organization/license/tags/group/formats/
      limit/id/queries -> merges into the 'datasets' cache table
    - Tier 2 (drill-down): dataset_id -> creates/updates a dedicated
      '<dataset_name>_resources' cache table
"""

from collections import OrderedDict

import pandas as pd
import pytest

from dsi.backends.ndp import NDP

pytestmark = pytest.mark.filterwarnings("ignore::urllib3.exceptions.InsecureRequestWarning")

# =============================================================================
# Fixtures
# =============================================================================

@pytest.fixture(scope="module")
def backend():
    """
    Shared backend for non-destructive tests.

    Using one broad query avoids repeatedly sending equivalent queries to the
    remote server. Do not call close() on this fixture from an individual test.
    """
    instance = NDP()
    instance.query_artifacts(keywords="climate temperature data", limit=10)

    yield instance

    instance.close()


@pytest.fixture(scope="module")
def filtered_backend():
    """
    Shared backend for filter and multiple-query tests.

    NDP may perform one remote request for each entry, but the resulting
    backend can be reused by every test that exercises filtered loading and
    deduplication.
    """
    instance = NDP()
    instance.query_artifacts(
        queries=[
            {
                "keywords": "climate",
                "organization": "California Landscape Metrics",
                "limit": 5,
            },
            {
                "keywords": "temperature",
                "tags": ["climate", "weather"],
                "limit": 5,
            },
            {
                "keywords": "data",
                "group": ["data_hub_cc_wstc"],
                "limit": 5,
            },
            {
                "keywords": "data",
                "formats": ["CSV", "JSON"],
                "limit": 5,
            },
            {
                "organization": "USGS",
                "limit": 5,
            },
            {
                "tags": ["temperature"],
                "limit": 5,
            },
        ]
    )

    yield instance

    instance.close()


@pytest.fixture(scope="module")
def empty_backend():
    """Shared backend for tests requiring an empty query result."""
    instance = NDP()
    instance.query_artifacts(
        keywords="zzzzznonexistentkeywordzzzzz",
        limit=10,
    )

    yield instance

    instance.close()


# =============================================================================
# 1) Initialization & Connection
# =============================================================================

def test_ndp_init_is_connection_only():
    """Test that NDP() only validates a connection; no data is loaded yet."""
    instance = NDP()

    assert instance._loaded is False
    assert len(instance._cache) == 0

    instance.close()


def test_ndp_loaded_after_query(backend):
    """Test that query_artifacts() populates the cache."""
    assert backend._loaded is True
    assert len(backend._cache) > 0
    assert "datasets" in backend._cache


def test_ndp_validate_connection(backend):
    """Test connection validation to CKAN API."""
    assert backend.validate_connection() is True


# =============================================================================
# 2) Data Loading & Structure
# =============================================================================

def test_ndp_tier2_creates_dedicated_resources_table(backend):
    """Test that drilling into a dataset creates a dedicated per-dataset resources table."""
    datasets = backend._cache["datasets"]

    target_id = None
    for dataset_id, num_resources in zip(datasets["id"], datasets["num_resources"]):
        if num_resources:
            target_id = dataset_id
            break

    if target_id is None:
        pytest.skip("No datasets in this query had resources")

    resources = backend.query_artifacts(dataset_id=target_id)

    assert "dataset_id" in resources
    assert "resource_id" in resources
    assert "url" in resources
    assert all(d_id == target_id for d_id in resources["dataset_id"])

    resource_table_names = [name for name in backend.list(collection=True) if name != "datasets"]
    assert len(resource_table_names) >= 1


# =============================================================================
# 3) Query Operations
# =============================================================================

def test_ndp_query_artifacts_requires_kwargs():
    """Test that query_artifacts() raises ValueError when called with no arguments."""
    instance = NDP()

    with pytest.raises(ValueError):
        instance.query_artifacts()

    instance.close()


def test_ndp_query_artifacts_merges_into_cache():
    """Test that repeated Tier 1 query_artifacts() calls merge into the 'datasets' table."""
    instance = NDP()

    first = instance.query_artifacts(keywords="climate", limit=3)
    first_count = len(instance._cache["datasets"]["id"])
    assert first_count == len(first["id"])

    second = instance.query_artifacts(keywords="temperature", limit=3)
    merged_count = len(instance._cache["datasets"]["id"])

    assert merged_count >= first_count
    assert merged_count >= len(second["id"])

    merged_ids = instance._cache["datasets"]["id"]
    assert len(merged_ids) == len(set(merged_ids))

    instance.close()


def test_ndp_get_table(backend):
    """Test getting table data as DataFrame or OrderedDict."""
    df = backend.get_table("datasets", dict_return=False)

    assert isinstance(df, pd.DataFrame)
    assert not df.empty

    dict_data = backend.get_table("datasets", dict_return=True)
    assert isinstance(dict_data, OrderedDict)

    with pytest.raises(ValueError):
        backend.get_table("nonexistent_table")


def test_ndp_get_schema(backend):
    """Test get_schema returns a descriptive string of the tiered query structure."""
    schema = backend.get_schema()

    assert isinstance(schema, str)
    assert "query_artifacts" in schema
    assert "dataset_id" in schema
    assert "keywords" in schema


def test_ndp_get_schema_available_before_any_query():
    """Test get_schema() works even before any data has been queried."""
    instance = NDP()

    schema = instance.get_schema()

    assert isinstance(schema, str)
    assert "Search" in schema
    assert "Drill-down" in schema

    instance.close()


# =============================================================================
# 4) Find Operations
# =============================================================================

def test_ndp_find_methods(backend):
    """Test all find methods work correctly."""
    results = backend.find("title")
    assert isinstance(results, list)

    tables = backend.find_table("datasets")
    assert isinstance(tables, list)
    assert any("datasets" in table.t_name for table in tables)

    columns = backend.find_column("title")
    assert isinstance(columns, list)
    assert any("title" in column.c_name for column in columns)

    cells = backend.find_cell("climate")
    assert isinstance(cells, list)


@pytest.mark.parametrize(
    ("column", "relation"),
    [
        ("num_resources", "> 2"),
        ("title", "~~ climate"),
        ("num_resources", ">= 3"),
        ("num_resources", "<= 8"),
        ("num_resources", "== 5"),
        ("num_resources", "!= 0"),
    ],
)
def test_ndp_find_relation(backend, column, relation):
    """Test find_relation with various operators."""
    result = backend.find_relation(column, relation)
    assert isinstance(result, list)


# =============================================================================
# 5) URL Validation
# =============================================================================

def test_ndp_validate_urls():
    """Test URL validation for a resource table created via a dataset_id drill-down."""
    instance = NDP()
    datasets = instance.query_artifacts(keywords="climate", limit=5)

    target_id = None
    for dataset_id, num_resources in zip(datasets["id"], datasets["num_resources"]):
        if num_resources:
            target_id = dataset_id
            break

    if target_id is None:
        instance.close()
        pytest.skip("No datasets in this query had resources")

    instance.query_artifacts(dataset_id=target_id)
    instance.validate_urls()

    resource_table_name = next(name for name in instance._cache if name != "datasets")
    resources_table = instance._cache[resource_table_name]

    if "url" not in resources_table or len(resources_table["url"]) == 0:
        instance.close()
        pytest.skip("The resources table contains no URLs")

    assert "url_valid" in resources_table
    assert all(
        isinstance(value, bool)
        for value in resources_table["url_valid"]
    )

    instance.close()


# =============================================================================
# 6) Display & Summary
# =============================================================================

def test_ndp_list(backend):
    """Test list method returns table names."""
    table_names = backend.list(collection=True)

    assert isinstance(table_names, list)
    assert "datasets" in table_names


def test_ndp_summary(backend):
    """Test summary returns proper format with SQL-style types."""
    summary_list = backend.summary()

    assert isinstance(summary_list, list)
    assert len(summary_list) >= 2

    for dataframe in summary_list[1:]:
        assert isinstance(dataframe, pd.DataFrame)
        assert "column" in dataframe.columns
        assert "type" in dataframe.columns

    summary_single = backend.summary("datasets")
    assert isinstance(summary_single, pd.DataFrame)


def test_ndp_display(backend):
    """Test display method for tables."""
    backend.display("datasets", num_rows=5)
    backend.display(
        "datasets",
        num_rows=5,
        display_cols=["title", "organization"],
    )


# =============================================================================
# 7) Filtering and Multiple Queries
# =============================================================================

def test_ndp_filters(filtered_backend):
    """Test loading data from the configured filtered queries."""
    assert filtered_backend._loaded is True
    assert "datasets" in filtered_backend._cache


def test_ndp_multiple_queries_deduplicate_datasets(filtered_backend):
    """Test that results from multiple queries are deduplicated."""
    datasets = filtered_backend._cache.get("datasets", {})

    if "id" not in datasets:
        pytest.skip("The queries returned no dataset IDs")

    dataset_ids = datasets["id"]

    assert len(dataset_ids) == len(set(dataset_ids))


# =============================================================================
# 8) Read-Only Enforcement
# =============================================================================

def test_ndp_read_only(backend):
    """Test that write operations raise NotImplementedError."""
    with pytest.raises(NotImplementedError):
        backend.ingest_artifacts({})


# =============================================================================
# 9) Lifecycle
# =============================================================================

def test_ndp_close():
    """
    Test that close() properly resets backend state.

    This test must use its own instance because close() destructively mutates
    the backend and would invalidate a shared fixture.
    """
    backend = NDP()
    backend.query_artifacts(keywords="climate", limit=1)

    assert backend._loaded is True
    assert len(backend._cache) > 0

    backend.close()

    assert backend._loaded is False
    assert len(backend._cache) == 0
    assert len(backend._dataset_id_map) == 0


# =============================================================================
# 10) Edge Cases
# =============================================================================

def test_ndp_empty_results(empty_backend):
    """Test handling of queries that return no results."""
    datasets = empty_backend._cache.get("datasets", {})

    if datasets and "id" in datasets:
        assert len(datasets["id"]) == 0
