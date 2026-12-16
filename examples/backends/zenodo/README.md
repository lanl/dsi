# Zenodo Backend for DSI

A read-only backend for accessing public Zenodo records through the Zenodo REST API. Metadata is retrieved from Zenodo and exposed as DSI-compatible tables: `datasets` and `resources`.

Zenodo is a general-purpose research repository for sharing and preserving digital research objects such as datasets, publications, software, presentations, posters, and other research outputs. Zenodo is operated by CERN and was launched through the OpenAIRE program. Published Zenodo records receive persistent Digital Object Identifiers (DOIs), making research outputs easier to cite, preserve, and discover.

This backend retrieves public record metadata from Zenodo, normalizes the returned information, and exposes it as two stable DSI tables.

Useful Zenodo resources:

- [Zenodo](https://zenodo.org/): Main Zenodo repository for searching, browsing, and accessing public research records.
- [Zenodo About](https://about.zenodo.org/): Overview of Zenodo, its mission, history, and infrastructure.
- [Zenodo Help Documentation](https://help.zenodo.org/docs/): User documentation for sharing, publishing, versioning, communities, and records.
- [Zenodo Developers](https://developers.zenodo.org/): Official Zenodo API documentation.
- [Zenodo Records API](https://zenodo.org/api/records): Public API endpoint used by this backend for record search.
- [Zenodo API Root](https://zenodo.org/api/): API root endpoint for Zenodo.

> **Note:** This backend is read-only. It retrieves and organizes public Zenodo metadata but does not create, update, delete, upload, or modify Zenodo records.

<details>

<summary><b>API Reference</b></summary>

The backend uses public Zenodo record endpoints:

- Base URL: `https://zenodo.org`
- Records search endpoint: `https://zenodo.org/api/records`
- Single record endpoint: `https://zenodo.org/api/records/{record_id}`

Examples:

```text
GET https://zenodo.org/api/records?q=climate&size=5&page=1
GET https://zenodo.org/api/records/16537543
```

The backend automatically builds request parameters from the dictionary passed to `query_artifacts()`.

</details>

---

## Current Integration Status

The Zenodo examples use the **direct backend** after the rebase onto `core_refactor`:

```python
from dsi.backend.webserver.zenodo import Zenodo
```

Use the direct backend examples in:

```text
examples/backends/zenodo/
```

All five direct backend examples have been executed successfully. Shared `DSI(backend_name="Zenodo")` integration is a separate validation step; the broader DSI tests previously encountered a Python 3.11 compatibility issue in shared code.

---

## Quick Start

### Initialize the Backend

Initialization validates the connection and creates an empty `OrderedDict` cache. No records or resources are retrieved automatically.

```python
from dsi.backend.webserver.zenodo import Zenodo
zenodo = Zenodo()
print(zenodo.list(collection=True))  # []
```

Discover datasets (Tier 1), then retrieve resources (Tier 2) explicitly:

```python
datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 3})
if not datasets.empty:
    resources = zenodo.query_artifacts({"record_id": str(datasets.iloc[0]["dataset_id"])})
```

Each dictionary query returns one DataFrame, with its table name in `result.attrs["table_name"]`. The following table-inspection snippets assume both queries have been executed.

### List Available Tables

```python
zenodo.list()
```

Illustrative output (live counts vary):

```text
datasets: (3 rows, 23 cols)
resources: (1 rows, 14 cols)
```

To return table names as a Python list:

```python
table_names = zenodo.list(collection=True)
print(table_names)
```

Example output:

```text
['datasets', 'resources']
```

### Access Tables

```python
datasets_df = zenodo.get_table("datasets")
resources_df = zenodo.get_table("resources")
print(datasets_df)
print(resources_df)
```

### Close the Backend

```python
zenodo.close()
```

A context manager is also supported:

```python
from dsi.backend.webserver.zenodo import Zenodo
with Zenodo() as zenodo:
    datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 5})
    if not datasets.empty:
        resources = zenodo.query_artifacts({"record_id": str(datasets.iloc[0]["dataset_id"])})
    zenodo.list()
```

---

## Supported Search Parameters

The backend accepts dictionaries through `query_artifacts()` on an initialized instance. Search filters select Tier 1 dataset discovery; record IDs or DOIs select Tier 2 validated resource retrieval. No explicit tier selector is required. The default search limit is 25. Use one identifier key at a time and do not combine identifiers with search filters, pagination or sorting. Use either `q` or `keywords`, and matching values if both `limit` and `size` are supplied.

### Keyword Search

Search Zenodo records using a free-text query (Tier 1).

```python
datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 10})
```

### Query String Search

Use Zenodo-style query text through `q` (Tier 1).

```python
datasets = zenodo.query_artifacts({"q": "climate change", "limit": 10})
```

For dataset-level metadata by DOI, use a search expression:

```python
datasets = zenodo.query_artifacts({"q": 'doi:"10.5281/zenodo.16537543"'})
```

### Record ID Lookup

Retrieve validated resources for a specific Zenodo record (Tier 2).

```python
resources = zenodo.query_artifacts({"record_id": "16537543"})
```

Multiple IDs use the same parameter:

```python
resources = zenodo.query_artifacts({"record_id": ["16537543", "16537545"]})
```

### DOI Lookup

Retrieve validated resources using a DOI (Tier 2).

```python
resources = zenodo.query_artifacts({"doi": "10.5281/zenodo.16537543"})
```

The `doi` parameter also accepts a list of DOIs.

### Limit Results

Control the maximum number of records returned from a search.

```python
datasets = zenodo.query_artifacts({"keywords": "battery materials", "limit": 3})
```

### Pagination

Use `page` to retrieve a specific result page.

```python
datasets = zenodo.query_artifacts({
        "keywords": "climate",
        "limit": 10,
        "page": 2
    })
```

### Sorting

Pass a Zenodo-supported sort value.

```python
datasets = zenodo.query_artifacts({
        "keywords": "climate",
        "limit": 10,
        "sort": "mostrecent"
    })
```

### Community Search

Search records associated with a Zenodo community.

```python
datasets = zenodo.query_artifacts({
        "keywords": "climate",
        "communities": "ecfunded",
        "limit": 10
    })
```

### Resource Type Search

Filter by Zenodo resource type.

```python
datasets = zenodo.query_artifacts({
        "keywords": "climate",
        "resource_type": "dataset",
        "limit": 10
    })
```

### Access Right Search

Filter by access rights.

```python
datasets = zenodo.query_artifacts({
        "keywords": "climate",
        "access_right": "open",
        "limit": 10
    })
```

---

## Supported Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `keywords` | str | Free-text search term used to search Zenodo records |
| `q` | str | Explicit Zenodo query string |
| `record_id` | str or list[str] | Zenodo record ID lookup |
| `recordId` | str or list[str] | Alternate record ID key |
| `recordID` | str or list[str] | Alternate record ID key |
| `doi` | str or list[str] | DOI lookup |
| `DOI` | str or list[str] | Alternate DOI key |
| `limit` | int | Maximum number of search results to retrieve |
| `size` | int | Alternate name for `limit` |
| `page` | int | Result page number |
| `sort` | str | Zenodo sort option passed to the API |
| `communities` | str | Filter by Zenodo community |
| `resource_type` | str | Filter by Zenodo resource type |
| `access_right` | str | Filter by Zenodo access rights |

---

## Tables

The backend supports two stable table names, initially absent from the empty cache:

1. **`datasets`** - Record-level Zenodo metadata, one row per Zenodo record.

2. **`resources`** - File-level Zenodo metadata, one row per successfully validated resource URL.

Each dictionary query creates or replaces only its corresponding cached table and preserves the other table. The backend does **not** create an errors table.

---

## `datasets` Table

The `datasets` table contains one row per Zenodo record.

| Column | Description |
|--------|-------------|
| `dataset_id` | Zenodo record ID |
| `concept_record_id` | Zenodo concept record ID for the version family |
| `doi` | DOI for this specific record version |
| `concept_doi` | Concept DOI for the version family, when available |
| `title` | Record title |
| `description` | Record description or abstract |
| `source_repository` | Source repository name, always `Zenodo` |
| `landing_page` | Human-readable Zenodo landing page URL |
| `metadata_url` | Zenodo API metadata URL |
| `publication_date` | Publication date from Zenodo metadata |
| `resource_type` | Zenodo resource type metadata |
| `access_right` | Access right, such as open, restricted, or closed |
| `license` | License metadata returned by Zenodo |
| `creators` | Creator metadata returned by Zenodo |
| `keywords` | Keywords returned by Zenodo |
| `version` | Record version, when provided |
| `communities` | Zenodo community metadata |
| `resource_count` | Number of advertised file resources associated with the record (not a validated count) |
| `usability_label` | Backend-generated label based on file formats |
| `api_status` | Backend-generated status, such as `ok` or `ok_no_files` |
| `query_source` | Indicates the query source, such as `keywords`, `q`, or other search parameters |
| `raw_metadata` | JSON string containing selected original Zenodo metadata |
| `notes` | Reserved notes column, currently `None` |

Example:

```python
datasets_df = zenodo.get_table("datasets")
print(datasets_df[["dataset_id", "doi", "title", "resource_count"]])
```

---

## `resources` Table

The `resources` table contains one row per successfully validated file resource associated with a selected Zenodo record.

The backend retrieves file metadata but does not automatically download files.

| Column | Description |
|--------|-------------|
| `resource_id` | Backend-generated resource ID using the pattern `{dataset_id}:{index}` |
| `dataset_id` | Parent Zenodo record ID |
| `source_repository` | Source repository name, always `Zenodo` |
| `dataset_title` | Parent record title |
| `name` | File name from Zenodo metadata |
| `download_url` | Zenodo API file URL |
| `format` | File extension inferred from file name or URL |
| `size` | File size in bytes, when available |
| `checksum` | File checksum returned by Zenodo |
| `mimetype` | File MIME type, when available |
| `resource_type` | Parent record resource type |
| `source` | Source field inside the Zenodo record, usually `zenodo.files[]` |
| `url_valid` | `True` for returned Tier 2 resources; may change to `False` after manual revalidation |
| `raw_metadata` | JSON string containing original Zenodo file metadata |

Example:

```python
resources_df = zenodo.get_table("resources")
print(resources_df[["resource_id", "name", "format", "size", "download_url"]])
```

---

## Relationship Between Tables

```text
datasets.dataset_id
    |
    |
    V
resources.dataset_id
```

The `dataset_id` field in the `datasets` table matches the `dataset_id` field in the `resources` table.

This creates a one-to-many relationship:

- One Zenodo record appears once in `datasets`.
- Each successfully validated file resource appears as one row in `resources`.
- A single Zenodo record may have zero, one, or many file resources. Only records present in both independently queried tables can be joined by `dataset_id`.

Example:

```text
datasets
--------
16537543 | Example Zenodo Record
resources
---------
16537543:1 | file1.csv
16537543:2 | file2.json
16537543:3 | documentation.pdf
```

---

## Metadata

### Curated Metadata

Frequently used metadata fields are extracted into stable table columns for easy access:

- Filtering
- Searching
- Summarization
- Reporting
- Export
- Conversion to local databases

These curated fields appear directly in the `datasets` and `resources` tables.

### Full Metadata

Selected original Zenodo metadata is preserved as JSON strings in:

```python
raw_metadata
```

Both `datasets` and `resources` contain a `raw_metadata` column.

Example:

```python
datasets_df = zenodo.get_table("datasets")
full_record_metadata = datasets_df.iloc[0]["raw_metadata"]
resources_df = zenodo.get_table("resources")
full_file_metadata = resources_df.iloc[0]["raw_metadata"]
```

This ensures:

- Important original API metadata is preserved
- Metadata can be exported cleanly to CSV or SQLite
- DSI table values remain serializable
- Future workflows can inspect fields not exposed as first-class columns

---

## File Format Usability Labels

The backend assigns a `usability_label` to each dataset based on the file extensions found in its resources.

Possible labels include:

| Label | Meaning |
|-------|---------|
| `tabular_or_easy_parse` | Dataset has files such as CSV, TSV, Excel, JSON, XML, TXT, or Parquet |
| `scientific_structured` | Dataset has files such as NetCDF, HDF5, FITS, MAT, NPY, NPZ, Zarr, or DAT |
| `archive_only` | Dataset only has archive-style files such as ZIP, TAR, TAR.GZ, GZ, 7Z, or RAR |
| `document_only` | Dataset only has document-style files such as PDF, DOC, DOCX, PPT, or PPTX |
| `unknown_format` | No file extensions were detected |
| `other_format` | File extensions were present but did not match the above categories |

Example:

```python
datasets_df = zenodo.get_table("datasets")
print(datasets_df[["title", "resource_count", "usability_label"]])
```

---

## Common Backend Operations

### List Tables

```python
zenodo.list()
```

Illustrative output (live counts vary):

```text
datasets: (3 rows, 23 cols)
resources: (1 rows, 14 cols)
```

### Return Table Names

```python
table_names = zenodo.list(collection=True)
print(table_names)
```

Example output:

```text
['datasets', 'resources']
```

### Retrieve Tables

```python
datasets_df = zenodo.get_table("datasets")
resources_df = zenodo.get_table("resources")
```

### View Backend Summary

```python
summary = zenodo.summary()
print(summary)
```

Single-table summary:

```python
summary = zenodo.summary("datasets")
print(summary)
```

### Display Table Preview

```python
print(zenodo.display("datasets", num_rows=5))
print(zenodo.display("resources", num_rows=10))
```

Use `display_cols` to focus on specific columns:

```python
print(
    zenodo.display(
        "datasets",
        num_rows=5,
        display_cols=["dataset_id", "doi", "title", "resource_count"]
    )
)
print(
    zenodo.display(
        "resources",
        num_rows=10,
        display_cols=["resource_id", "name", "format", "size", "download_url"]
    )
)
```

### Get Schema

```python
print(zenodo.get_schema())
```

The returned text is a query guide, not SQL DDL. It describes initialization, automatic Tier 1 and Tier 2 selection, supported parameters and relational operators, automatic URL validation, and cache behavior.

```python
print(zenodo.num_tables())
```

`num_tables()` prints and returns the number of cached tables.

---

## Filtering Loaded Tables

Use string input to `query_artifacts()` to filter cached tables without another API request.

```python
zenodo = Zenodo()
datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 5})
resources = zenodo.query_artifacts({"record_id": "16537543"})
for query in ["resource_count >= 0", "size >= 0", "title ~~ climate"]:
    for match in zenodo.query_artifacts(query):
        print(match.t_name, match.row_num, dict(zip(match.c_name, match.value)))
```

> **Note:** String queries return lists of ValueObjects containing complete matching rows. Row numbers are one-indexed and no matches return an empty list.

---

## Find Methods

The Zenodo backend supports RCSBPDB-style find methods. `find()`, `find_table()` and `find_column()` are legacy methods; prefer `query_artifacts()` for user-facing queries. `find_cell()` and `find_relation()` are used internally for string queries.

### `find()`

`find()` combines:

- `find_table()`
- `find_column()`
- `find_cell()`

```python
matches = zenodo.find("doi")
for match in matches:
    print(match.t_name, match.c_name, match.value)
```

### `find_table()`

Search input across table names.

```python
matches = zenodo.find_table("data")
for match in matches:
    print(match.t_name, match.c_name, match.value)
```

### `find_column()`

Search input across column names.

```python
matches = zenodo.find_column("doi")
for match in matches:
    print(match.t_name, match.c_name, match.value)
```

### `find_cell()`

Search input across cell values and return complete matching rows as `ValueObject` instances, once per row. No row-selection argument is needed. Prefer the public string query interface.

```python
matches = zenodo.query_artifacts("Zenodo")
for match in matches:
    print(match.t_name, match.c_name, match.value)
```

### `find_relation()`

Filter cached rows using a column-level relation. Internally, `find_relation(column_name, relation)` returns ValueObjects only. Use the public string query interface:

```python
matches = zenodo.query_artifacts("resource_count >= 1")
matches = zenodo.query_artifacts("title ~ climate")
matches = zenodo.query_artifacts("format = csv")
matches = zenodo.query_artifacts("size (100, 900)")
```

Supported relation operators:

```text
=, ==, !=, >, <, >=, <=, ~, ~~, (min, max)
```

The `~` and `~~` operators perform case-insensitive literal substring matching. Ranges are inclusive. Use single quotes for quoted relational values.

### API-Backed `query_artifacts()`

Dictionary queries perform remote retrieval and return one DataFrame. String queries never reload remote tables.

Record ID lookup:

```python
resources = zenodo.query_artifacts({"record_id": "16537543"})
```

DOI lookup:

```python
resources = zenodo.query_artifacts({"doi": "10.5281/zenodo.16537543"})
```

Keyword search:

```python
datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 3})
```

Query string search:

```python
datasets = zenodo.query_artifacts({"q": "battery", "limit": 3})
```

Multiple record IDs:

```python
resources = zenodo.query_artifacts({"record_id": ["16537543", "16537545"]})
```

> **Note:** Repeated dictionary queries replace the corresponding cached table and preserve other cached tables.

---

## Working with Resources

Resource rows contain file-level metadata and download URLs. The backend does not automatically download files during metadata retrieval.

### Access Resource URLs

```python
resources_df = zenodo.get_table("resources")
for _, row in resources_df.iterrows():
    print(f"Name: {row['name']}")
    print(f"Format: {row['format']}")
    print(f"Size: {row['size']}")
    print(f"URL: {row['download_url']}")
    print()
```

### Filter Resources by Format

```python
resources_df = zenodo.get_table("resources")
csv_resources = resources_df[
    resources_df["format"].fillna("").str.lower() == "csv"
]
print(csv_resources[["name", "size", "download_url"]])
```

### Download a Resource Manually

```python
import requests
resources_df = zenodo.get_table("resources")
first_resource = resources_df.dropna(subset=["download_url"]).iloc[0]
url = first_resource["download_url"]
name = first_resource["name"] or "zenodo_resource"
response = requests.get(url, timeout=60)
response.raise_for_status()
with open(name, "wb") as output_file:
    output_file.write(response.content)
print(f"Downloaded: {name}")
```

> **Note:** Downloading files is intentionally separate from metadata retrieval. The backend is metadata-first and does not automatically download resources.

---

## Validate Resource URLs

Tier 2 queries automatically validate candidate resource URLs before returning and caching results. Missing, unavailable, or unverified URLs are excluded. Tier 1 does not validate individual URLs.

```python
resources = zenodo.query_artifacts({"record_id": "16537543"})
print(resources[["name", "download_url", "url_valid"]])
```

Optional manual revalidation checks the cached resources again, returns a list of dictionaries and updates the cached `url_valid` column:

```python
checks = zenodo.validate_urls("resources")
for check in checks:
    print(check["row_num"], check["is_valid"], check["status_code"], check["error"])
resources_df = zenodo.get_table("resources")
print(resources_df[["name", "download_url", "url_valid"]])
```

The `url_valid` column is:

| Value | Meaning |
|-------|---------|
| `True` | URL passed validation |
| `False` | URL failed or could not be validated on manual revalidation |

> **Note:** Manual revalidation makes extra HTTP HEAD/GET requests and does not remove cached rows. Filter `url_valid` before exporting if revalidation was performed. URL validation does not guarantee file integrity or successful future downloads.

---

## Export Data

### Export Tables to CSV with Pandas

```python
datasets_df = zenodo.get_table("datasets")
resources_df = zenodo.get_table("resources")
datasets_df.to_csv("zenodo_datasets.csv", index=False)
resources_df.loc[resources_df["url_valid"].eq(True)].to_csv("zenodo_resources.csv", index=False)
```

### Export Example Output Paths

The export example writes files to:

```text
examples/backends/zenodo/zenodo_datasets_export.csv
examples/backends/zenodo/zenodo_resources_export.csv
```

---

## Example Scripts

The following example scripts demonstrate common workflows with the Zenodo backend.

All scripts are in:

```text
examples/backends/zenodo/
```

### 1. `1.load_basic.py`

Initialize an empty backend, discover datasets with a Tier 1 keyword query, select a record for Tier 2, and inspect both cached tables.

Demonstrates:

- Basic search with `keywords`
- `list()`
- `list(collection=True)`
- `get_table("datasets")`
- `get_table("resources")`

Run:

```bash
PYTHONPATH=. python examples/backends/zenodo/1.load_basic.py
```

---

### 2. `2.record_doi_lookup.py`

Retrieve validated resources by record ID and DOI, compare returned URLs, and query multiple record IDs.

Demonstrates:

- `record_id` lookup
- `doi` lookup
- Inspecting associated file resources

Run:

```bash
PYTHONPATH=. python examples/backends/zenodo/2.record_doi_lookup.py
```

---

### 3. `3.tables_summary.py`

Explicitly populate both cached tables and explore table structure, counts, summaries and schema.

Demonstrates:

- `list(collection=True)`
- `list()`
- `num_tables()`
- `summary()`
- `display()`
- `get_schema()`
- Selecting specific display columns

Run:

```bash
PYTHONPATH=. python examples/backends/zenodo/3.tables_summary.py
```

---

### 4. `4.filter_find.py`

Filter already-loaded Zenodo tables and search metadata.

Demonstrates:

- Dictionary queries for remote retrieval
- Plain string queries for local row matching
- Relational string queries using all supported operators
- Full-row ValueObjects with one-indexed row numbers
- Empty results for unmatched queries

Run:

```bash
PYTHONPATH=. python examples/backends/zenodo/4.filter_find.py
```

---

### 5. `5.validate_urls_export.py`

Retrieve datasets and automatically validated resources, optionally revalidate the cached URLs, and export both metadata tables.

Demonstrates:

- Automatic Tier 2 validation and optional `validate_urls()` revalidation
- Inspecting the `url_valid` column
- Exporting `datasets` to CSV
- Exporting `resources` to CSV

Run:

```bash
PYTHONPATH=. python examples/backends/zenodo/5.validate_urls_export.py
```

---

## Run All Examples

From the repository root:

```bash
for f in examples/backends/zenodo/*.py; do
    echo "Running $f"
    PYTHONPATH=. python "$f" || break
done
```

---

## Notes

- The backend is **read-only**
- `query_artifacts()` accepts dictionaries for remote retrieval and strings for local queries
- The backend is **metadata-first**
- The cache starts empty; dictionary queries create or replace `datasets` or `resources` independently
- The backend does not create an errors table
- The backend does not download files automatically
- File metadata is stored in the `resources` table
- Record metadata is stored in the `datasets` table
- Original metadata is preserved in `raw_metadata` as a JSON string
- `dataset_id` links `datasets` and `resources`
- A single Zenodo record can have multiple files
- A Zenodo record can also have no files
- Invalid record ID format raises `ValueError`
- Invalid DOI format raises `ValueError`
- Valid but unmatched record IDs or DOIs return empty tables
- `find_cell()` returns matching rows as `ValueObject` instances
- `find_relation()` returns local matching ValueObjects; use dictionary queries for remote retrieval
- Tier 2 automatically validates URLs and excludes unsuccessful checks
- `num_tables()` prints and returns the cached table count
- `get_table_names()` is not used by the examples; use `list(collection=True)` instead

---

## Troubleshooting

### Zenodo backend import error

Make sure `zenodo.py` is located here:

```text
dsi/backend/webserver/zenodo.py
```

Run examples from the repository root:

```bash
PYTHONPATH=. python examples/backends/zenodo/1.load_basic.py
```

or install the repository in editable mode:

```bash
pip install -e .
```

### Shared DSI Wrapper Integration

The examples use the direct backend to verify Zenodo independently of the shared DSI wrapper. If importing `dsi.dsi` fails under Python 3.11 because of the shared f-string syntax, verify the supported Python version with the core maintainers. This is separate from direct backend functionality.

```python
from dsi.backend.webserver.zenodo import Zenodo
zenodo = Zenodo()
datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 3})
```

### SSL Certificate Errors

Some local environments may fail SSL verification with errors such as:

```text
SSLCertVerificationError: certificate verify failed
```

SSL verification is enabled by default. Configure the appropriate trusted CA certificate bundle for your environment rather than disabling verification. Then initialize `Zenodo()` and retry the dictionary query.

### Empty Results

A dictionary query can return an empty DataFrame for the selected tier. For example, a Tier 1 query with no matches caches an empty `datasets` table; it does not create `resources`.

```python
result = zenodo.query_artifacts({"keywords": "climate", "limit": 3})
print(result.empty)
zenodo.list()
```

Try:

- Broadening search terms
- Removing filters
- Checking DOI or record ID spelling
- Testing the query directly in the Zenodo search interface
- Checking whether selected records advertise accessible files for Tier 2

### Query Input and Local Filtering

`query_artifacts()` is implemented for this read-only backend. Pass a dictionary for remote retrieval or a nonempty string for cached row matching. A string query needs previously cached data to return matches.

```python
zenodo.query_artifacts({"keywords": "climate", "limit": 3})
matches = zenodo.query_artifacts("resource_count >= 0")
```

### Dictionary Queries Replaced My Cached Table

Dictionary queries replace the corresponding cached table; local string queries do not make API requests or replace tables. Retain returned DataFrames in separate variables if you need to compare multiple searches.

```python
first = zenodo.query_artifacts({"keywords": "climate", "limit": 3})
second = zenodo.query_artifacts({"keywords": "battery", "limit": 3})
```

---

## Performance Tips

- Use `limit` to control result size
- Start with broad keyword queries, then refine
- Use direct record ID or DOI lookup when you know the exact record
- Use `display_cols` in `display()` to focus on useful columns
- Use pandas DataFrame filtering after retrieval for complex local analysis
- Use a small set of identifiers for Tier 2 because validation requires extra network requests; avoid unnecessary manual revalidation
- Reuse a single backend instance for multiple local inspections instead of creating many new connections
- Close backend instances when done

---

## Minimal Complete Example

```python
from dsi.backend.webserver.zenodo import Zenodo
zenodo = Zenodo()
try:
    datasets = zenodo.query_artifacts({"keywords": "climate", "limit": 3})
    print(datasets[["dataset_id", "doi", "title", "resource_count"]])
    if not datasets.empty:
        resources = zenodo.query_artifacts({"record_id": str(datasets.iloc[0]["dataset_id"])})
        print(resources[["resource_id", "name", "format", "size", "download_url"]])
    zenodo.list()
finally:
    zenodo.close()
```
