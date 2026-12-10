# Oceans11 Backend for DSI

The Oceans11 backend is a read-only DSI backend for accessing datasets available through the LANL Oceans11 data catalog, queried via `dsi.query()`:

* An initial search returns catalog-level dataset metadata in the `records` table and associated file metadata in the `filesystem` table.
* A drill-down call (`dataset_id=...`) into one matched record downloads that record's own dataset-specific SQLite database. Its tables are loaded on demand and exposed through DSI using prefixed table names.

Initialization only opens and validates a connection (downloading the catalog locally) - no search happens until you call `dsi.query()`.

> **Note:** The Oceans11 backend is read-only. Data retrieved from Oceans11 can be processed into another writable DSI backend, such as SQLite.

---

## Quick Start

### Initialize the Backend

```python
from dsi.dsi import DSI

# Only opens/validates a connection (downloads the catalog) - no data loaded yet
dsi = DSI(backend_name="Oceans11", workspace="./oceans11_data/")

# Search - populates/merges into 'records' and 'filesystem'
dsi.query(q="heat", rows=5)
```

The `workspace` directory is used for downloaded Oceans11 catalog and drill-down database files - it's a constructor kwarg, not a `dsi.query()` parameter.

### List Available Tables

```python
dsi.list()
```

### Access the Records

```python
records = dsi.get_table("records", collection=True)
print(records)
```

### View a Summary

```python
dsi.summary()
```

### Close the Backend

```python
dsi.close()
```

---

## Supported Search Parameters

Oceans11 searches are supplied through `dsi.query(**kwargs)`. See `dsi.schema()` for the full reference, including the drill-down parameter.

| Parameter       | Stage      | Description                                                      |
| --------------- | ---------- | ------------------------------------------------------------------ |
| `q`             | Search     | General keyword search across common metadata fields             |
| `keyword`       | Search     | Alias for `q`                                                    |
| `osti_id`       | Search     | Exact OSTI identifier                                            |
| `title`         | Search     | Partial title match                                              |
| `author`        | Search     | Partial author match                                             |
| `authors`       | Search     | Partial author match                                             |
| `subject`       | Search     | Partial subject match                                            |
| `subjects`      | Search     | Partial subject match                                            |
| `doi`           | Search     | Exact DOI                                                        |
| `report_number` | Search     | Exact report number                                              |
| `rows`          | Search     | Maximum number of records returned                               |
| `download_all`  | Search     | Fetch every record in the catalog, bypassing other filters        |
| `queries`       | Search     | List of dicts - multiple independent queries, OR-combined, deduplicated |
| `dataset_id`    | Drill-down | osti_id or title of a record already found via search - downloads that record's own database |

### Keyword Search

```python
dsi.query(q="heat", rows=5)
```

### Title Search

```python
dsi.query(title="monopoly", rows=10)
```

### Report Number Search

```python
dsi.query(report_number="LA-UR-21-30892", rows=5)
```

### Multiple Queries

Pass a list of parameter dictionaries via the `queries` keyword to combine multiple independent searches in one call. Results are merged into `records` and duplicate records are removed.

```python
dsi.query(
    queries=[
        {"q": "heat", "rows": 5},
        {"title": "monopoly", "rows": 5},
    ]
)
```

### Download All Records

```python
dsi.query(download_all=True)
```

This loads every record in the catalog (into `records`/`filesystem`). It does **not** download any per-record databases by itself - drill into a specific record's own database with `dataset_id` (see below), looping over matched records if you want them all.

### Drilling Into One Record's Database

Once you've found a record of interest from a `records` row, pass its `osti_id` (or `title`) as `dataset_id` to download and load that record's own database:

```python
dsi.query(dataset_id="2571471")
```

A record's own database can contain multiple tables, so this returns/prints each one separately rather than a single table. Each call to `dsi.query()` merges into the existing cached tables, so you can keep exploring with `list()`/`summary()`/`display()` between calls.

---

## Tables

The tables available from the backend depend on the records selected by the initial search.

### Catalog-Level Tables

Two catalog-level tables are loaded by a search:

#### `records`

Contains dataset metadata such as:

* `osti_id`
* `title`
* `doi`
* `publication_date`
* `authors`
* `subjects`
* `report_number`
* `citation_url`
* `fulltext_url`
* `t2db_url`
* `t2db_path`
* `t2db_name`

The `t2db_path` field identifies the locally downloaded database associated with a record, populated once that record has been drilled into.

#### `filesystem`

Contains filesystem metadata associated with each selected record's own database file, such as:

* file origin
* file size
* timestamps
* file UUID
* remote file location

### Drill-Down Tables

Each selected record may reference a separate SQLite database of its own.

Tables loaded from a record's own database are added to the Oceans11 backend with the dataset/database name as a prefix.

For example:

```text
heatequations_path_components
heatequations_files
heatequations_constants
heat_files
```

The exact table names depend on the dataset being drilled into.

This naming scheme prevents tables from different records' databases from overwriting one another.

---

## Common DSI Operations

### List Loaded Tables

```python
dsi.list()
```

To retrieve the table names as a collection:

```python
tables = dsi.list(collection=True)
print(tables)
```

### Retrieve a Table

```python
records = dsi.get_table("records", collection=True)
```

Tables loaded from a record's own database can be retrieved in the same way:

```python
constants = dsi.get_table(
    "heatequations_constants",
    collection=True,
)
```

### Display Data

```python
dsi.display("records", num_rows=5)
```

Specific columns can also be selected:

```python
dsi.display(
    "records",
    num_rows=5,
    display_cols=["osti_id", "title", "publication_date"],
)
```

### Search Loaded Data

Search across the currently loaded Oceans11 tables:

```python
dsi.search("97 MATHEMATICS AND COMPUTING")
```

`search()` searches table names, column names, and cell values. Matching cells are returned as complete rows when performing a DSI search.

### Find Relationships

Relations can be used to filter columns in loaded tables:

```python
dsi.find("osti_id == 2571471")
```


### View Summary Information

```python
dsi.summary()
```

A summary can also be generated for a specific table:

```python
dsi.summary("records")
```

### View the Query Schema

Unlike SQL backends, `dsi.schema()` describes the search and drill-down parameters and return shapes - it's available immediately, even before any query has been run:

```python
print(dsi.schema())
```

---

## Process Oceans11 Data to SQLite

Because Oceans11 is read-only, loaded data can be processed into a writable SQLite database for local analysis.

```python
dsi = DSI(backend_name="Oceans11", workspace="./heat/")
matches = dsi.query(q="heat", rows=5, collection=True)

# Drill into each matched record so its own data is included below too
for osti_id in matches["osti_id"]:
    dsi.query(dataset_id=osti_id)

dsi.process(
    "sqlite",
    "./heat/heat_search.db",
)

dsi.close()
```

All tables currently loaded by the Oceans11 backend are passed to the destination backend, including catalog-level tables and any drilled-into record tables.

The resulting SQLite database can then be opened normally with DSI:

```python
local_dsi = DSI("./heat/heat_search.db")

local_dsi.list()

df = local_dsi.query(
    "SELECT * FROM records",
    collection=True,
)

local_dsi.close()
```

---

## Example Scripts

The scripts in `examples/oceans11/` demonstrate common Oceans11 workflows.

### 1. `1.keyword.py`

Performs a keyword search for Oceans11 records, then explicitly drills into each matched record's own database.

The example:

* Creates a workspace
* Searches using the `q` parameter
* Limits the number of returned records
* Drills into each matched record's own database (`dataset_id=...`)
* Processes the loaded data into SQLite
* Lists the loaded tables
* Retrieves selected metadata from `records`

Run with:

```bash
python examples/oceans11/1.keyword.py
```

---

### 2. `2.search_title.py`

Searches Oceans11 records using the `title` field, then drills into each match's own data.

The example:

* Creates a workspace
* Searches for records with a matching title
* Limits the result count with `rows`
* Drills into each matched record's own database
* Processes the results into SQLite
* Displays summary information

Run with:

```bash
python examples/oceans11/2.search_title.py
```

---

### 3. `3.download_all.py`

Downloads the complete Oceans11 catalog, then explicitly drills into every record's own database.

The example:

* Creates a clean workspace
* Searches with `download_all=True` to load every record in the catalog
* Loops over every matched record, drilling into its own database (`dataset_id=...`)
* Processes all loaded tables into a local SQLite database
* Displays summary information for the resulting data

Run with:

```bash
python examples/oceans11/3.download_all.py
```

> **Note:** This example can download substantially more data than the targeted search examples. Use an appropriate workspace with sufficient available storage.

---

### 4. `4.lookup_and_download.py`

Demonstrates the complete Oceans11 search-to-file workflow.

The example:

1. Searches catalog metadata using a report number.
2. Drills into the matched record's own database (`dataset_id=...`) - this is what populates `t2db_path` on the `records` row.
3. Processes the selected Oceans11 metadata into SQLite.
4. Retrieves the local database path from the `records` table.
5. Opens that database with DSI.
6. Queries its `files` table for selected files.
7. Downloads the referenced files into a local directory.

This demonstrates the relationship between:

```text
Oceans11 search
      |
      v
records.t2db_path
      |
      v
Drilled-into SQLite database
      |
      v
files.url
      |
      v
downloaded data files
```

Run with:

```bash
python examples/oceans11/4.lookup_and_download.py
```

---

## Oceans11 Data Workflow

A typical Oceans11 workflow is:

```text
Oceans11(workspace=...)
      |
      v
Connection validated, catalog downloaded locally
      |
      v
Search: dsi.query(...)  -->  search the catalog
      |
      v
records + filesystem
      |
      v
Inspect with list() / summary() / display() - pick a record of interest
      |
      v
Drill-down: dsi.query(dataset_id=<osti_id or title>)
      |
      v
Download that record's own database
      |
      v
Load its tables into DSI (prefixed by database name)
      |
      +----------------------+
      |                      |
      v                      v
Search / inspect        Process to SQLite
that database's metadata
      |
      v
Locate file URLs
      |
      v
Download selected files
```

This lets users search high-level dataset metadata first, then explicitly choose which record(s) to drill into for dataset-specific information - per-record downloads never happen implicitly.

---

## Notes

* Oceans11 is a **read-only** DSI backend.
* Initialization only opens/validates a connection (downloads the catalog to `workspace`); no search happens until `dsi.query()` is called - see `dsi.schema()` for its parameters, available even before any query has run.
* Catalog-level metadata is exposed through `records` and `filesystem`, populated/merged by `dsi.query()` calls that don't pass `dataset_id`.
* A record's own database is only downloaded via an explicit `dataset_id=...` drill-down call - not automatically from a search, even with `download_all=True` (that only loads every record in the catalog; loop over them and drill in explicitly if you want every record's database too).
* Table names loaded from a record's own database are prefixed with a human-readable dataset/database name.
* The number and names of tables loaded from a record's own database vary between datasets - a single `dataset_id=...` call can return/load several tables at once.
* Each `dsi.query()` call merges into existing tables rather than replacing them.
* `process()` can be used to save all currently loaded Oceans11 tables to a writable backend such as SQLite.
* Actual dataset files referenced by a record's database metadata are not automatically downloaded by ordinary metadata searches. The `4.lookup_and_download.py` example demonstrates selective file retrieval.
* Use `dsi.close()` when finished with the backend.
