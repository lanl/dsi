# NDP Backend for DSI

A read-only backend for accessing NDP catalogs via the CKAN API. Initialization only opens and validates a connection. Metadata is retrieved via a tiered `dsi.query()` call: an initial search returns the `datasets` table, and a drill-down query call (`dataset_id=...`) into one dataset returns a dedicated per-dataset resources table.

The National Data Platform (NDP) is a comprehensive data catalog providing open access to datasets from government agencies, research institutions, and other organizations. NDP uses CKAN (Comprehensive Knowledge Archive Network) software to organize and publish diverse datasets with rich metadata. This backend retrieves metadata through the CKAN API, normalizes the returned information, and exposes it as DSI-compatible tables.

Useful NDP resources:

- [National Data Platform](https://nationaldataplatform.org/): Main catalog for searching, browsing, and accessing datasets from various organizations.
- [NDP Catalog Search](https://nationaldataplatform.org/catalog): Browse and search the complete dataset catalog.
- [CKAN API Documentation](https://docs.ckan.org/en/2.9/api/index.html): Official API reference for querying and retrieving dataset metadata.

> **Note:** This backend is read-only. It retrieves and organizes metadata but does not modify remote NDP data.

<details>
<summary><b>API Reference (for developers)</b></summary>

The backend uses the CKAN API with the following endpoints:

- Base URL: `https://nationaldataplatform.org/catalog`
- API version: 3
- Main endpoint: `/api/3/action/package_search`
- Dataset lookup: `/api/3/action/package_show`

Query parameters are automatically formatted and validated by the backend.

</details>

---

## Quick Start

### Initialize the Backend

```python
from dsi.dsi import DSI

# Only opens/validates a connection - no data loaded yet
dsi = DSI(backend_name="NDP")

# Initial search - populates/merges into the 'datasets' table
dsi.query(keywords="climate", limit=10)
```

### List Available Tables

```python
dsi.list()
```

### Access a Table

```python
datasets_df = dsi.get_table("datasets", collection=True)
print(datasets_df)
```

### Close the Backend

```python
dsi.close()
```

---

## Supported Search Parameters

The backend supports flexible querying through `dsi.query(**kwargs)`. See `dsi.schema()` for the full reference.

### Keyword Search

Search across dataset titles, descriptions, and tags:

```python
dsi.query(keywords="water quality", limit=20)
```

### Organization Search

Filter datasets by publishing organization:

```python
dsi.query(organization="BurnPro3D", limit=15)
```

> **Note:** Organization names with spaces are automatically handled. Use the exact organization name as it appears in NDP.

### Creator Search

Filter datasets by creator/author name:

```python
dsi.query(creator="Ritambhara Dubey", limit=5)
```

### Tag Search

Filter datasets by one or more tags (uses AND logic - datasets must have ALL specified tags):

```python
dsi.query(tags=["USFS", "lidar"], limit=10)
```

### Groups Search

Filter datasets by collection/group names:

```python
dsi.query(group="data_hub_cc_wstc", limit=10)
```


### Format Search

Filter datasets by resource file formats:

```python
dsi.query(formats=["CSV", "GeoJSON"], limit=10)
```

Common formats include: `CSV`, `JSON`, `GeoJSON`, `XML`, `PDF`, `ZIP`, `SHP` (shapefile)

### License Search

Filter datasets by license type:

```python
dsi.query(license="CC0-1.0", limit=10)
```

### Combined Parameters

Combine multiple search criteria in one call (uses AND logic - datasets must match ALL specified criteria):

```python
dsi.query(
    keywords="climate",
    organization="California Landscape Metrics",
    tags=["climate refugia"],
    formats=["GeoTiff"],
    limit=25
)
```

### Multiple Independent Queries

Run multiple queries in one call and combine results (uses OR logic - returns datasets matching ANY query, deduplicates by dataset ID). Use the `queries` keyword:

```python
dsi.query(
    queries=[
        # Query 1: Basic keyword search with format filters
        {
            "keywords": "wildfire california",
            "formats": ["WMS", "WFS", "HTML"],
            "limit": 8
        },

        # Query 2: Multiple filters (organization + tags)
        {
            "keywords": "meadows",
            "organization": "California Landscape Metrics",
            "tags": ["sierra nevada"],
            "limit": 2
        },

        # Query 3: Author and organization filters
        {
            "keywords": "Salton Sea",
            "creator": "Binayak Parida",
            "organization": "UCR Earth and Planetary Sciences",
            "limit": 2
        }
    ]
)
```

### Drilling Into One Dataset's Resources

Once you've found a dataset of interest from a `datasets` row, pass its `id` as `dataset_id` to retrieve its resources into a dedicated table:

```python
dsi.query(dataset_id="eef10919-9caf-4a78-9e08-10403ca50d82")
```

Each call to `dsi.query()` merges into the existing tables, so you can keep calling it with more specific parameters while exploring with `list()`/`summary()`/`display()` in between.

---

## Supported Parameters

| Parameter | Type | Tier | Description |
|-----------|------|------|-------------|
| `keywords` | str | 1 | Full-text search across titles, descriptions, tags |
| `organization` | str | 1 | Filter by publishing organization name |
| `creator` | str | 1 | Filter by dataset creator/author name |
| `tags` | list[str] | 1 | Filter by one or more tags (AND logic) |
| `group` | str | 1 | Filter by collection/group names |
| `formats` | list[str] | 1 | Filter by resource file formats (OR logic) |
| `license` | str | 1 | Filter by license name |
| `limit` | int | 1 | Maximum number of datasets to retrieve per query (default: 100) |
| `id` | str | 1 | Direct dataset ID/name lookup (skips search) |
| `queries` | list[dict] | 1 | Multiple independent queries, OR-combined, deduplicated by dataset id |
| `dataset_id` | str | 2 | Drill into one dataset's resources (returns a dedicated resources table) |

---

## Tables

The backend builds up to two kinds of DSI table, populated incrementally by `query`:

1. **datasets** - Dataset metadata (one row per dataset). Populated/merged by every search call.
2. **`<dataset_name>_resources`** - Resource files for exactly one dataset. Created by a `dataset_id=...` drill-down call; one such table exists per dataset you've drilled into.

---

### datasets Table:

The `datasets` table contains one row per NDP dataset.

Table fields include:

| Column | Description |
|--------|-------------|
| id | Unique dataset identifier (CKAN package ID) |
| name | Machine-readable dataset name |
| title | Human-readable dataset title |
| notes | Dataset description/abstract |
| organization | Publishing organization name |
| creator | Dataset creator/author name |
| creator_email | Creator email address |
| groups | Comma-separated list of groups/collections |
| license | License title |
| created | Dataset creation date |
| modified | Last modification date |
| tags | Comma-separated list of tags |
| num_resources | Number of associated resource files |
| raw_dataset | Full CKAN API response for the dataset |

**Example:**

```python
datasets_df = dsi.get_table("datasets", collection=True)
print(datasets_df[["title", "organization", "num_resources"]])
```

---

### `<dataset_name>_resources` Table:

Created by `dsi.query(dataset_id=...)`. Contains downloadable file-based or file-specific metadata for that one dataset. Each row corresponds to a single downloadable resource. The backend does not download files automatically during metadata retrieval, it follows a search-then-drill-down workflow.

Table fields are a subset of the following properties:

| Column | Description |
|--------|-------------|
| resource_id | Unique resource identifier |
| resource_name | Resource file name |
| issue_date | Resource publication date |
| format | File format (CSV, JSON, etc.) |
| size | File size in bytes |
| url | Direct download URL |
| dataset_id | Parent dataset ID |
| dataset_title | Parent dataset title |
| raw_resource | Full CKAN API response for the resource |

**Example:**

```python
dsi.query(dataset_id="eef10919-9caf-4a78-9e08-10403ca50d82")
resources_df = dsi.get_table("eef10919-9caf-4a78-9e08-10403ca50d82_resources", collection=True)
print(resources_df[["resource_name", "format", "url", "dataset_title"]])
```

#### Relationship Between Tables

```text
datasets.id
    |
    |
    V
<dataset_name>_resources.dataset_id
```

The `id` field in the `datasets` table matches the `dataset_id` field in each `<dataset_name>_resources` table.

This creates a one-to-many relationship: each dataset can have multiple resources (different formats, APIs, files, etc.), but each resource belongs to exactly one dataset, and each dataset's resources live in their own dedicated table, created on demand by a drill-down query.

**Example:**

```text
datasets
---------
Biomass Power Plants
California Electric Power Plants

biomass-power-plants_resources
---------
[WMS] Biomass Power Plants
[WFS] Biomass Power Plants
[DATA] Biomass Power Plants
California Landscape Metrics Website

california-electric-power-plants_resources
---------
ArcGIS Hub Dataset
Esri Rest API
GeoJSON
CSV
KML
Shapefile
```

---

## Metadata

### Curated Metadata

Frequently used metadata fields are extracted into table columns for easy access:

- Filtering
- Searching  
- Summarization
- Reporting

These appear directly in `datasets` and `resources` table columns.

### Full Metadata

The complete CKAN API response is preserved in:

```python
raw_dataset   # Full dataset API response
raw_resource  # Full resource API response
```

**Example:**

```python
datasets_df = dsi.get_table("datasets", collection=True)
full_metadata = datasets_df.iloc[0]["raw_dataset"]
```

This ensures:
- No metadata loss
- Future compatibility
- Access to all original API fields
- Support for advanced workflows

---

## Common DSI Operations

### List Tables

```python
dsi.list()
```

**Output:**
```
Table: datasets
  - num of columns: 14
  - num of rows: 10

Table: biomass-power-plants_resources
  - num of columns: 9
  - num of rows: 4
```

### View Backend Summary

```python
dsi.summary()  # Shows SQL-style types: INTEGER, TEXT, OBJECT
```

**Output Displays:**
- Column names and data types (INTEGER, TEXT, OBJECT)
- Unique value counts
- Min/max values for numeric columns
- Statistical summaries

### View the Query Schema

Unlike SQL backends, `dsi.schema()` describes the `query` parameters and return shapes - it's available immediately, even before any query has been run:

```python
print(dsi.schema())
```

**Output:**
```text
NDP backend (CKAN-based) - query() reference
--------------------------------------------------------
Search (any kwargs other than 'dataset_id'):
    keywords     : str            - full-text search
    ...
Drill-down into one dataset's resources:
    dataset_id   : str  - CKAN dataset id or name (e.g. one found in a 'datasets' row)
    ...
```

### Retrieve a Table

```python
datasets_df = dsi.get_table("datasets", collection=True)

# after dsi.query(dataset_id="eef10919-9caf-4a78-9e08-10403ca50d82")
resources_df = dsi.get_table("eef10919-9caf-4a78-9e08-10403ca50d82_resources", collection=True)
```

### Search Loaded Metadata

```python
# dsi = DSI(backend_name="NDP")
# dsi.query(keywords="wildfire", limit=25)

# Prints ALL cells from rows containing "CSV"
dsi.search("CSV")
```

**Note:** `search()` displays complete matching rows (all columns), not just matched cells. Searches across:
- Table names
- Column names  
- Cell values

### Filter Data

```python
# dsi = DSI(backend_name="NDP")
# dsi.query(keywords="environmental", limit=25)

# Find datasets with more than 3 resources
results = dsi.find("num_resources > 3")
```

Supports operators: `>`, `<`, `>=`, `<=`, `==`, `!=`, `~~` (contains)

### Display Table Preview

```python
dsi.display("datasets", num_rows=5)

# after dsi.query(dataset_id="eef10919-9caf-4a78-9e08-10403ca50d82")
dsi.display("eef10919-9caf-4a78-9e08-10403ca50d82_resources", num_rows=10)
```

**Note:** `display()` shows ALL columns by default. Use `display_cols` parameter to limit columns:

```python
# Show only specific columns
dsi.display("datasets", num_rows=5, display_cols=["title", "organization", "creator"])
```

### Process to Writable Backend

Convert read-only NDP data to a local database:

```python
# Query from NDP
dsi = DSI(backend_name="NDP")
dsi.query(keywords="climate", limit=10)

# Process NDP data to local SQLite database
dsi.process(
    backend_name="Sqlite",
    filename="climate_data.db"
)
dsi.close()

# Load the newly created database
local_dsi = DSI(
    backend_name="Sqlite",
    filename="climate_data.db"
)

# Query the local database
datasets = local_dsi.get_table("datasets", collection=True)
print(f"Loaded {len(datasets)} datasets from local database")
local_dsi.close()
```

### Export Data

Write tables to external formats:

```python
# Export datasets to CSV
dsi.write(
    filename="datasets.csv",
    writer_name="Csv",
    table_name="datasets"
)
```

---

## Example Scripts

The following example scripts demonstrate common workflows with the NDP backend. All scripts are in `examples/ndp/`.

### 1. load_basic.py

Initialize the NDP backend with a simple keyword search and view available tables.

- Basic query with `keywords` parameter
- Use `list()` to see available tables
- Use `summary()` to view table statistics
- Introduction to NDP backend structure

---

### 2. inspect_by_id.py

An initial direct dataset lookup by ID, then a drill-down into that dataset's resources, inspecting both with `list()`, `summary()`, and `display()`.

- Direct dataset lookup using the `id` parameter
- Drill into that dataset's resources using `dataset_id`
- Use `summary()` with specific table names
- Use `display()` with custom column selection
- View dataset details and its dedicated resources table

---

### 3. display_tables.py

Preview table data with different column configurations using `display()`.

- Default behavior shows ALL columns (including raw_* fields)
- Use `display_cols` parameter to select specific columns
- Create minimal, standard, and extended views
- Control output formatting for specific needs
- View both the `datasets` table and a drilled-into `<dataset_name>_resources` table

---

### 4. find_basic.py

Use `find()` to filter rows based on conditions with practical string-based queries.

- Exact match with `==` operator
- Partial string match with `~~` (contains) operator
- Return results as DataFrame with `collection=True`
- Filter text columns (organization, tags)
- Practical queries users commonly need

**Supported operators:** `>`, `<`, `>=`, `<=`, `==`, `!=`, `~~` (contains)

---

### 5. search_tables.py

Search for specific values across all tables using `search()`.

- Use `dsi.search()` to find values anywhere in loaded data
- Search operates on table names, column names, and cell values
- **Important:** `search()` returns complete matching rows (ALL columns), not just matched cells
- Get results as collection for analysis
- View results organized by table type

---

### 6. explore_metadata.py

Discover available organizations, tags, and formats before making targeted queries.

- Load sample datasets with broad query
- Use pandas operations on DSI tables (`value_counts()`, etc.)
- Discover available organizations, tags, and formats
- "Exploration first" workflow pattern
- Use discovered values in subsequent targeted queries

---

### 7. write_and_process.py

Export NDP data to CSV and convert to local database for offline analysis.

- Query data from NDP (read-only)
- Export datasets to CSV format
- Convert read-only NDP data to writable Sqlite backend
- Load newly created local database
- Query local database with SQL (not supported in NDP backend)
- Offline analysis workflow

---

## Working with Resources

Resource tables contain downloadable file metadata and are only created once you drill into a
specific dataset with `dsi.query(dataset_id=...)`. The backend does not automatically download
files during metadata retrieval.

### Access Resource URLs

```python
# dsi = DSI(backend_name="NDP")
# datasets = dsi.query(keywords="soil", limit=2, collection=True)
# dsi.query(dataset_id=datasets.iloc[0]["id"])

# Get the resources table created by the drill-down above
resource_table = next(name for name in dsi.list(collection=True) if name != "datasets")
resources_df = dsi.get_table(resource_table, collection=True)

# Get CSV resources
csv_resources = resources_df[resources_df['format'] == 'CSV']

for idx, row in csv_resources.iterrows():
    print(f"Name: {row['resource_name']}")
    print(f"URL: {row['url']}")
    print(f"Size: {row['size']} bytes")
    print(f"Dataset: {row['dataset_title']}\n")
```

### Download Resources

```python
import requests

# dsi = DSI(backend_name="NDP")
# datasets = dsi.query(keywords="vegetation", formats=["CSV"], limit=2, collection=True)
# dsi.query(dataset_id=datasets.iloc[0]["id"])

resource_table = next(name for name in dsi.list(collection=True) if name != "datasets")
resources_df = dsi.get_table(resource_table, collection=True)

for idx, row in resources_df.iterrows():
    if row['format'] == 'CSV':
        response = requests.get(row['url'])
        with open(f"{row['resource_name']}", 'wb') as f:
            f.write(response.content)
        print(f"Downloaded: {row['resource_name']}")
```

### Filter Resources by Format

```python
# dsi = DSI(backend_name="NDP")
# datasets = dsi.query(keywords="plant", limit=50, collection=True)
# dsi.query(dataset_id=datasets.iloc[0]["id"])

resource_table = next(name for name in dsi.list(collection=True) if name != "datasets")
resources_df = dsi.get_table(resource_table, collection=True)

# Get all TXT resources
txt_resources = resources_df[resources_df['format'].str.upper() == 'TXT']
print(f"Found {len(txt_resources)} PDF resources")
```

---

## Notes

- The backend is **metadata-first** and **read-only**
- Initialization only opens/validates a connection; `dsi.query()` is the tiered search entry point - see `dsi.schema()` for its parameters
- Tables: `datasets` metadata and one `<dataset_name>_resources` table per drill-down
- Multiple resource rows may exist for a single dataset's resources table
- Resource rows contain metadata and download URLs (files are not downloaded automatically)
- Full API responses are preserved in `raw_dataset` and `raw_resource` fields
- Organization and group names are automatically slugified (lowercase + hyphens) for CKAN queries
- Each `query` call merges into existing tables rather than replacing them; use `queries=[...]` for OR-combined multi-query search within one call
- Empty result sets return empty tables (no errors)

---

## Troubleshooting

### Empty Results

If your query returns no datasets:

```python
dsi.list()  # Check if tables exist
# Output: datasets: (0 rows, 14 cols)
```

Try:
- Broadening search terms
- Removing filters
- Checking organization name spelling
- Verifying tag names exist in NDP

---

## Advanced Features

### Validate Resource URLs

Check if resource URLs are accessible. This validates every `<dataset_name>_resources` table
currently in the cache (i.e. every dataset you've drilled into so far):

```python
dsi.validate_urls()

# Access url_valid column on a drilled-into resources table
resource_table = next(name for name in dsi.list(collection=True) if name != "datasets")
resources_df = dsi.get_table(resource_table, collection=True)
valid_resources = resources_df[resources_df['url_valid'] == True]
```

### Count Datasets

Count the number of datasets loaded:

```python
num_datasets = dsi.num_tables(table_name="datasets")
print(f"Loaded {num_datasets} datasets")
```

---

## Performance Tips

- Use `limit` parameter to control result size
- Start with broad queries, then refine
- Cache results locally using `process()` for repeated analysis
- Filter DataFrames after retrieval for complex conditions
- Use `display_cols` parameter in `display()` to focus on relevant columns
