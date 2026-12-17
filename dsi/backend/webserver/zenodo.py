"""
Zenodo Webserver Backend for DSI.

Read-only backend that retrieves research record metadata and file
information from Zenodo.

The backend supports two query tiers:

    datasets:
        Tier 1 - Discover Zenodo records and retrieve dataset metadata.

    resources:
        Tier 2 - Retrieve and validate file URLs associated with
        selected Zenodo records.

Initialization validates the connection and creates an empty
OrderedDict cache.

Dictionary queries through query_artifacts() retrieve data from
the Zenodo API, return a pandas DataFrame, and update the cache.

String queries through query_artifacts() search existing cached
tables without making additional API requests.

Examples
--------
backend = Zenodo()

# Tier 1: Dataset discovery
backend.query_artifacts({
    "keywords": "climate",
    "limit": 5
})

# Tier 2: Resource discovery
backend.query_artifacts({
    "record_id": "16537543"
})

# Local query against cached tables
backend.query_artifacts("format = csv")

Search parameters automatically select Tier 1.
Record IDs and DOIs automatically select Tier 2.

Official Zenodo API
-------------------
GET https://zenodo.org/api/records
GET https://zenodo.org/api/records/{record_id}
"""

from __future__ import annotations

import json
import os
import re
from collections import OrderedDict
from textwrap import dedent
from urllib.parse import urlparse

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from copy import deepcopy
from dsi.backend.webserver import Webserver


class Zenodo(Webserver):
    """
    Zenodo read-only Webserver backend for DSI.

    This backend exposes two stable DSI tables:
        - datasets
        - resources
    """

    read_only = True

    DEFAULT_URL = "https://zenodo.org"

    DOI_REGEX = re.compile(r"(10\.\d{4,9}/[-._;()/:A-Z0-9]+)", re.IGNORECASE)
    ZENODO_DOI_REGEX = re.compile(r"^10\.5281/zenodo\.(\d+)$", re.IGNORECASE)
    RECORD_ID_REGEX = re.compile(r"^\d+$")

    SUPPORTED_PARAMS = {
        "keywords",
        "q",
        "doi",
        "DOI",
        "record_id",
        "recordId",
        "recordID",
        "limit",
        "size",
        "page",
        "sort",
        "communities",
        "resource_type",
        "access_right",
    }

    RECORD_ID_KEYS = ("record_id", "recordId", "recordID")
    DOI_KEYS = ("doi", "DOI")
    SEARCH_KEYS = (
        "keywords", "q", "communities",
        "resource_type", "access_right",
    )

    DATASET_COLUMNS = [
        "dataset_id",
        "concept_record_id",
        "doi",
        "concept_doi",
        "title",
        "description",
        "source_repository",
        "landing_page",
        "metadata_url",
        "publication_date",
        "resource_type",
        "access_right",
        "license",
        "creators",
        "keywords",
        "version",
        "communities",
        "resource_count",
        "usability_label",
        "api_status",
        "query_source",
        "raw_metadata",
        "notes",
    ]

    RESOURCE_COLUMNS = [
        "resource_id",
        "dataset_id",
        "source_repository",
        "dataset_title",
        "name",
        "download_url",
        "format",
        "size",
        "checksum",
        "mimetype",
        "resource_type",
        "source",
        "url_valid",
        "raw_metadata",
    ]


    def __init__(self, **kwargs) -> None:
        """Open and validate a Zenodo connection with an empty cache."""
        self.base_url = self.DEFAULT_URL
        self.records_api = f"{self.base_url}/api/records"
        self.timeout = 60
        self.verify_ssl = True
        self.validate_error_msg = None

        self.headers = {
            "User-Agent": "dsi-zenodo-backend/1.0",
            "Accept": "application/json",
        }

        token = kwargs.get("token") or os.getenv("ZENODO_TOKEN")
        if token:
            self.headers["Authorization"] = f"Bearer {token}"

        self.session = self._create_session(retries=3)
        self._cache = OrderedDict()

        if not self.validate_connection():
            self.session.close()
            raise ConnectionError(
                self.validate_error_msg
                or "Validating Zenodo connection failed."
            )

    # ------------------------------------------------------------------
    # Setup helpers
    # ------------------------------------------------------------------

    def _create_session(self, retries):
        """Create an HTTP session with retry handling."""
        session = requests.Session()
        session.headers.update(self.headers)

        retry_strategy = Retry(
            total=retries,
            connect=retries,
            read=retries,
            status=retries,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET", "HEAD"),
        )

        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)

        return session

    # ------------------------------------------------------------------
    # Required Webserver methods
    # ------------------------------------------------------------------

    def validate_connection(self):
        """
        Validate that the Zenodo Records API is reachable.

        Returns
        -------
        bool
            True when the API returns a valid search response,
            otherwise False.
        """

        self.validate_error_msg = None

        try:
            data = self._request(
                self.records_api,
                params={"size": 1},
            )

            hits = data.get("hits")

            if (
                not isinstance(hits, dict)
                or not isinstance(hits.get("hits"), list)
            ):
                self.validate_error_msg = (
                    "Zenodo Records API returned an unexpected response."
                )
                return False

            return True

        except (requests.RequestException, ValueError, AttributeError) as exc:
            self.validate_error_msg = (
                f"Unable to connect to Zenodo API: {exc}"
            )
            return False


    def ingest_artifacts(self, artifacts, **kwargs) -> None:
        """
        Zenodo is read-only.
        """
        raise NotImplementedError("Zenodo backend is read-only.")


    def query_artifacts(self, query, **kwargs):
        """Retrieve one remote table or search existing cached tables.

        Dictionary queries automatically determine the query tier:

        Tier 1: Search parameters retrieve dataset metadata.
        Tier 2: Record IDs or DOIs retrieve validated resources.

        Dictionary queries return one pandas DataFrame and update
        the corresponding OrderedDict cache.

        String queries search cached data and return ValueObjects.
        """
        if not (
            isinstance(query, dict)
            or (isinstance(query, str) and query.strip())
        ):
            raise ValueError(
                "Input query must be a dictionary of parameters "
                "or a nonempty string."
            )

        if isinstance(query, str):
            query = query.strip()

            if not any(
                operator in query for operator in self.operators
            ) and not re.search(r"\([^)]*\)", query):
                matches = self.find_cell(query)
            else:
                column_name, relation = self.check_relational_query(query)
                matches = self.find_relation(column_name, relation)

            if not matches:
                print(
                    f"WARNING: No cached values matched the query: {query}"
                )

            return matches

        params = dict(query)
        self._validate_params(params)

        has_identifier = any(
            key in params
            for key in self.RECORD_ID_KEYS + self.DOI_KEYS
        )

        table_name = "resources" if has_identifier else "datasets"

        records = self._records_from_params(params)
        rows = self._extract_tables(records, params, table_name)

        columns = (
            self.DATASET_COLUMNS
            if table_name == "datasets"
            else self.RESOURCE_COLUMNS
        )

        table = self._rows_to_table_with_columns(rows, columns)
        dataframe = pd.DataFrame(table)
        dataframe.attrs["table_name"] = table_name

        if table_name == "resources":
            url_checks = self.validate_urls(dataframe)
            valid_rows = [check["is_valid"] for check in url_checks]

            dataframe = dataframe.loc[valid_rows].copy()
            dataframe["url_valid"] = True
            dataframe.reset_index(drop=True, inplace=True)
            dataframe.attrs["table_name"] = table_name

            table = OrderedDict(
                (column, dataframe[column].tolist())
                for column in columns
            )

        self._cache[table_name] = table
        return dataframe


    def get_table(self, table_name, dict_return=False, **kwargs):
        """Return an independent copy of a cached table.

        Returns a pandas DataFrame by default or an OrderedDict
        when dict_return=True.
        """
        table_name = self._resolve_table_name(table_name)
        table = deepcopy(self._cache[table_name])

        if dict_return:
            return table

        return pd.DataFrame(table)


    def process_artifacts(self, **kwargs):
        """Return an independent copy of all cached tables."""
        return deepcopy(self._cache)


    def get_schema(self):
        """Describe supported Zenodo queries and cached results."""
        return dedent("""
            Zenodo Webserver Query Guide
            ===========================

            Initialization
            --------------
            Zenodo() validates the API connection and initializes
            an empty OrderedDict cache.

            No datasets or resources are retrieved during initialization.

            Dictionary input: remote API queries
            ------------------------------------
            The query tier is automatically determined by the input
            parameters.

            Search parameters select Tier 1.
            Record IDs or DOIs select Tier 2.

            Both tiers return one pandas DataFrame and update the
            corresponding in-memory cache.

            Tier 1 - Dataset discovery and metadata retrieval
            ------------------------------------------------
            Use search parameters to discover research datasets.

            Supported search parameters:

                keywords, q, communities, resource_type, access_right

            Pagination and sorting parameters:

                limit, size, page, sort

            The default search limit is 25 records.

            Examples:

                {"keywords": "climate", "limit": 5}

                {"q": "climate AND wildfire"}

                {"resource_type": "dataset"}

                {"communities": "example-community"}

            To search for dataset-level metadata using a known DOI,
            use a search expression instead of a direct DOI lookup:

                {"q": 'doi:"10.5281/zenodo.16537543"'}

            A direct DOI or record ID lookup selects Tier 2.

            Returns:
                Dataset-level metadata, including record IDs, DOIs,
                titles, descriptions, publication dates, access
                rights, resource counts, and landing-page URLs.

            Cached table:
                datasets

            Tier 1 does not validate individual file URLs.
            resource_count represents the number of advertised files.

            Tier 2 - Resource discovery and URL validation
            ----------------------------------------------
            Use known record IDs or DOIs to retrieve resources
            associated with specific Zenodo records.

            Examples:

                {"record_id": "16537543"}

                {"doi": "10.5281/zenodo.16537543"}

                {"record_id": ["16537543", "16537544"]}

            Record IDs and DOIs may be provided individually or
            as lists.

            Use either record_id or doi, not both.

            Identifier lookups cannot be combined with search
            filters, pagination, or sorting.

            Returns:
                File-level metadata, including resource IDs,
                dataset IDs, file names, formats, sizes,
                checksums, and validated download URLs.

            Cached table:
                resources

            Tier 2 automatically calls validate_urls() before
            returning and caching the resource table.

            Only successfully validated URLs are included.
            Missing, unavailable, and unverified URLs are excluded.

            The backend returns file metadata and download pointers
            without downloading complete files.

            String input: local cache queries
            --------------------------------
            String queries search existing cached tables without
            making additional Zenodo API requests.

            Examples:

                "climate"
                "2"
                "resource_count >= 2"
                "dataset_id = 16537543"
                "format = csv"
                "title ~~ climate"
                "size (100, 900)"

            Plain string queries perform case-insensitive substring
            matching against string representations of all
            non-missing cached cell values, including numeric
            and Boolean values.

            Each matching row is returned once per table.
            Returned values retain their original data types.

            Relational queries return matching rows from only
            one cached table.

            If dataset_id or raw_metadata is present in both
            datasets and resources, the datasets table is preferred.

            If the specified column exists in only one cached
            table, that table is searched.

            For other columns present in multiple cached tables,
            a warning is printed and an empty list is returned.

            Supported relational operators:

                >, <, >=, <=    Numeric comparisons
                =, ==           Equality
                !=              Inequality
                ~, ~~           Case-insensitive literal contains
                (min, max)      Inclusive numeric range

            Use single quotes for quoted relational values.

            String queries return lists of DSI ValueObjects
            containing complete matching rows.

            Row numbers are one-indexed.
            Queries with no matches return an empty list.

            Cache behavior
            --------------
            The returned DataFrame contains its cached table name in:

                result.attrs["table_name"]

            Repeated dictionary queries replace the corresponding
            cached table while preserving other cached tables.

            get_table() and process_artifacts() return independent
            copies of cached data.

            Modifying these returned objects does not modify
            the backend's internal cache.

            Other operations
            ----------------
            list()              List cached tables.
            num_tables()        Print and return the table count.
            get_table()         Retrieve a copy of a cached table.
            process_artifacts() Return a copy of all cached tables.
            display()           Preview a cached table.
            summary()           Summarize cached tables.
            validate_urls()     Revalidate cached resource URLs.
            close()             Close the HTTP session and clear cache.
        """).strip()

    # ------------------------------------------------------------------
    # Find/search methods
    # ------------------------------------------------------------------

    ## DEPRECATING SOON
    def find(self, query_object, **kwargs):
        """Search table names, column names, and matching rows."""
        return (
            self.find_table(query_object, **kwargs)
            + self.find_column(query_object, **kwargs)
            + self.find_cell(query_object, **kwargs)
        )


    ## DEPRECATING SOON
    def find_table(self, query_object, **kwargs):
        """
        Search input across table names.

        Returns
        -------
        list[ValueObject]
        """
        if query_object is None:
            return []

        query = str(query_object).lower()
        matches = []

        for table_name, table_data in self._cache.items():
            if query in table_name.lower():
                val = self.ValueObject()
                val.t_name = table_name
                val.c_name = list(table_data.keys())
                val.row_num = None
                val.value = table_data
                val.type = "table"
                matches.append(val)

        return matches


    ## DEPRECATING SOON
    def find_column(self, query_object, range=False, **kwargs):
        """
        Search input across column names.

        Returns
        -------
        list[ValueObject]
        """
        if query_object is None:
            return []

        query = str(query_object).lower()
        matches = []

        for table_name, table_data in self._cache.items():
            for col_name, col_data in table_data.items():
                if query in col_name.lower():
                    val = self.ValueObject()
                    val.t_name = table_name
                    val.c_name = [col_name]
                    val.row_num = None
                    val.value = col_data
                    val.type = "column"

                    if range:
                        numeric_col = pd.to_numeric(
                            pd.Series(col_data),
                            errors="coerce",
                        ).dropna()

                        if not numeric_col.empty:
                            val.value = {
                                "min": numeric_col.min(),
                                "max": numeric_col.max(),
                            }

                    matches.append(val)

        return matches


    def find_cell(self, query_object, **kwargs):
        """Search all cached columns using string comparisons.

        Returns complete matching rows as DSI ValueObjects with
        one-indexed row numbers. Each matching row is returned once.

        Comparisons are case-insensitive and include string
        representations of non-string cell values.
        """
        if not isinstance(query_object, str):
            return []

        if not query_object.strip():
            return []

        matches = []
        query_lower = query_object.lower()

        for table_name, table_data in self._cache.items():
            df = pd.DataFrame(table_data)

            if df.empty:
                continue

            string_df = df.astype(str)

            matching_rows = (
                string_df.apply(
                    lambda column: column.str.lower().str.contains(
                        query_lower,
                        regex=False,
                        na=False,
                    )
                )
                & df.notna()
            ).any(axis=1)

            for row_idx, row_data in df.loc[matching_rows].iterrows():
                val = self.ValueObject()
                val.t_name = table_name
                val.c_name = list(df.columns)
                val.row_num = int(row_idx) + 1
                val.value = row_data.tolist()
                val.type = "row"

                matches.append(val)

        return matches


    def find_relation(self, column_name, relation, **kwargs):
        """Filter one cached table and return one-indexed ValueObjects.

        If a column occurs in multiple cached tables, dataset_id
        and raw_metadata prefer the datasets table.

        Other ambiguous columns produce a warning and return
        an empty list.
        """
        if not isinstance(column_name, str) or not isinstance(
            relation, str
        ):
            raise TypeError(
                "Column name and relation must be strings."
            )

        column_name = column_name.strip()

        if not column_name:
            raise ValueError("Column name cannot be empty.")

        operator, target = self._parse_relation(relation)

        matching_tables = [
            table_name
            for table_name, table_data in self._cache.items()
            if column_name in table_data
        ]

        if not matching_tables:
            return []

        if len(matching_tables) > 1:
            preferred_tables = {
                "dataset_id": "datasets",
                "raw_metadata": "datasets",
            }

            preferred_table = preferred_tables.get(column_name)

            if preferred_table in matching_tables:
                table_name = preferred_table

            else:
                print(
                    f"WARNING: Column '{column_name}' exists in "
                    f"multiple tables: {', '.join(matching_tables)}. "
                    "Relational queries require a single matching table."
                )
                return []

        else:
            table_name = matching_tables[0]

        df = pd.DataFrame(self._cache[table_name])

        if df.empty:
            return []

        series = df[column_name]
        valid = series.notna()

        if operator in {">", "<", ">=", "<=", "range"}:
            numeric = pd.to_numeric(series, errors="coerce")

        if operator == ">":
            mask = numeric > target

        elif operator == "<":
            mask = numeric < target

        elif operator == ">=":
            mask = numeric >= target

        elif operator == "<=":
            mask = numeric <= target

        elif operator in {"==", "!="}:
            if (
                pd.api.types.is_numeric_dtype(series)
                and not pd.api.types.is_bool_dtype(series)
            ):
                try:
                    equal = series == self._parse_value(
                        target,
                        numeric=True,
                    )
                except ValueError:
                    equal = pd.Series(
                        False,
                        index=series.index,
                    )

            else:
                equal = (
                    series.astype(str).str.casefold()
                    == target.casefold()
                )

            mask = equal if operator == "==" else ~equal

        elif operator == "contains":
            mask = series.astype(str).str.contains(
                target,
                case=False,
                regex=False,
                na=False,
            )

        elif operator == "range":
            lower, upper = target

            mask = (
                (numeric >= lower)
                & (numeric <= upper)
            )

        else:
            raise ValueError(
                f"Unsupported relational operator: {operator}"
            )

        matches = []

        for index, row in df.loc[
            (valid & mask).fillna(False)
        ].iterrows():
            match = self.ValueObject()
            match.t_name = table_name
            match.c_name = list(df.columns)
            match.row_num = int(index) + 1
            match.value = row.tolist()
            match.type = "relation"

            matches.append(match)

        return matches


    def list(self, collection=False, **kwargs):
        if collection:
            return list(self._cache.keys())

        for name, table in self._cache.items():
            df = pd.DataFrame(table)
            print(f"{name}: ({len(df)} rows, {len(df.columns)} cols)")


    def num_tables(self, **kwargs):
        """Print and return the number of cached tables."""
        table_count = len(self._cache)

        print(f"{table_count} tables loaded")

        return table_count


    def display(self, table_name, num_rows=25, display_cols=None, **kwargs):
        """Return a preview of a cached table."""
        df = self.get_table(table_name)
        max_rows = len(df)

        if display_cols:
            missing = set(display_cols) - set(df.columns)

            if missing:
                raise ValueError(f"Columns not found: {sorted(missing)}")

            df = df[display_cols]

        if num_rows:
            df = df.head(num_rows)

        df = self._map_dataframe(
            df, lambda value: self._truncate_cell(value, max_chars=80)
        )

        df.attrs["max_rows"] = max_rows
        return df


    def summary(self, table_name=None, **kwargs):
        """Return summaries of cached tables."""
        names = (
            [self._resolve_table_name(table_name)]
            if table_name
            else self.list(collection=True)
        )

        summaries = []

        for name in names:
            df = self.get_table(name)

            summaries.append(pd.DataFrame([{
                "table_name": name,
                "num_rows": len(df),
                "num_columns": len(df.columns),
                "columns": list(df.columns),
            }]))

        return summaries[0] if table_name else [names] + summaries


    def close(self):
        """Close the HTTP session and clear cached data."""
        self.session.close()
        self._cache.clear()

    # ------------------------------------------------------------------
    # Zenodo request helpers
    # ------------------------------------------------------------------

    def _request(self, url, params=None):
        """Retrieve and decode a Zenodo API response."""

        with self.session.get(
            url,
            params=params,
            timeout=self.timeout,
            verify=self.verify_ssl,
        ) as response:

            response.raise_for_status()

            try:
                return response.json()

            except ValueError as exc:
                raise ValueError(
                    f"Zenodo response was not valid JSON: {url}"
                ) from exc


    def _records_from_params(self, params):
        """Retrieve records using identifiers or search parameters."""

        records = []

        record_ids = self._get_param_values(params, self.RECORD_ID_KEYS)

        if record_ids:

            for record_id in record_ids:

                normalized = self.normalize_record_id(record_id)

                if not normalized:
                    raise ValueError(
                        f"Invalid Zenodo record_id: {record_id}. "
                        "Zenodo record IDs must be numeric."
                    )

                record = self._lookup_record(normalized)

                if record is not None:
                    records.append(record)

            return records

        dois = self._get_param_values(params, self.DOI_KEYS)

        if dois:

            for doi_value in dois:

                doi = self.normalize_doi(doi_value)

                if not doi:
                    raise ValueError(
                        f"Invalid DOI: {doi_value}."
                    )

                record_id = self.extract_record_id_from_doi(doi)

                if record_id:

                    record = self._lookup_record(record_id)

                    if record:

                        metadata = record.get("metadata", {}) or {}

                        returned_doi = self.normalize_doi(metadata.get("doi"))

                        if self.dois_equal(doi, returned_doi):

                            records.append(record)

                            continue

                records.extend(
                    self._search_by_exact_doi(doi)
                )

            return records

        return self._search_records(params)


    @staticmethod
    def _get_param_values(params, names):
        for name in names:
            value = params.get(name)

            if value is not None:
                return value if isinstance(value, list) else [value]

        return []


    def _lookup_record(self, record_id):
        """Retrieve a Zenodo record by ID."""
        try:
            return self._request(f"{self.records_api}/{record_id}")

        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                return None

            raise


    def _search_by_exact_doi(self, doi):
        """Search Zenodo for an exact record DOI."""
        data = self._request(
            self.records_api,
            params={"q": f'doi:"{doi}"', "size": 5, "page": 1},
        )

        hits = data.get("hits", {}).get("hits", [])

        return [
            record for record in hits
            if self.dois_equal(
                doi, (record.get("metadata") or {}).get("doi")
            )
        ]


    def _search_records(self, params):
        """Retrieve Zenodo records matching search parameters."""

        try:

            limit = int(
                params.get(
                    "limit",
                    params.get("size", 25),
                )
            )

            page = int(
                params.get("page", 1)
            )

        except (TypeError, ValueError) as exc:

            raise ValueError(
                "Zenodo limit, size, and page must be integers."
            ) from exc

        if limit < 1:
            raise ValueError(
                "Zenodo limit must be greater than zero."
            )

        if page < 1:
            raise ValueError(
                "Zenodo page must be greater than zero."
            )

        q = self._build_search_query(params)

        if not q:
            return []

        request_params = {
            "q": q,
            "size": limit,
            "page": page,
        }

        if params.get("sort"):

            request_params["sort"] = params["sort"]

        data = self._request(
            self.records_api,
            params=request_params,
        )

        return data.get("hits", {}).get("hits", [])


    def _validate_params(self, params):
        """Validate Zenodo dictionary-query parameters."""
        unsupported = set(params) - self.SUPPORTED_PARAMS

        if unsupported:
            raise ValueError(
                f"Unsupported Zenodo search params: {sorted(unsupported)}"
            )

        for aliases in (self.RECORD_ID_KEYS, self.DOI_KEYS):
            supplied = [key for key in aliases if key in params]

            if len(supplied) > 1:
                raise ValueError(
                    f"Use only one identifier alias: {supplied}"
                )

            for key in supplied:
                if params[key] in (None, "", []):
                    raise ValueError(f"{key} cannot be empty.")

        record_ids = self._get_param_values(params, self.RECORD_ID_KEYS)
        dois = self._get_param_values(params, self.DOI_KEYS)

        has_identifier = bool(record_ids or dois)
        has_search = any(params.get(key) for key in self.SEARCH_KEYS)

        if record_ids and dois:
            raise ValueError("Provide either record_id or doi, not both.")

        if has_identifier and has_search:
            raise ValueError(
                "Identifier lookup and search filters must be separate."
            )

        if not has_identifier and not has_search:
            raise ValueError("Provide a record_id, doi, or search query.")

        if params.get("q") and params.get("keywords"):
            raise ValueError("Use either q or keywords, not both.")

        if "limit" in params and "size" in params:
            if params["limit"] != params["size"]:
                raise ValueError("limit and size must agree.")

        if has_identifier and any(
            key in params for key in ("limit", "size", "page", "sort")
        ):
            raise ValueError(
                "Pagination and sorting apply only to search queries."
            )


    def _build_search_query(self, params):
        """Construct a Zenodo API search expression."""
        clauses = []

        if params.get("q") and params.get("keywords"):
            raise ValueError("Use either q or keywords, not both.")

        search = params.get("q") or params.get("keywords")
        if search:
            clauses.append(str(search))

        fields = {
            "communities": "communities",
            "resource_type": "resource_type.type",
            "access_right": "access_right",
        }

        for parameter, field in fields.items():
            if params.get(parameter):
                clauses.append(f"{field}:{params[parameter]}")

        if not clauses:
            return None

        if len(clauses) == 1:
            return clauses[0]

        return " AND ".join(f"({clause})" for clause in clauses)

    # ------------------------------------------------------------------
    # Table extraction
    # ------------------------------------------------------------------

    def _extract_tables(
        self,
        records,
        params,
        table_name,
    ):
        """Extract dataset metadata or candidate resource rows.

        Dataset rows contain advertised file metadata without
        validating individual download URLs.

        Resource rows contain candidate file URLs that are
        subsequently validated by query_artifacts().
        """

        rows = []

        query_source = self._query_source_label(params)

        for rec in records:

            md = rec.get("metadata", {}) or {}
            links = rec.get("links", {}) or {}

            record_id = (
                str(rec.get("id"))
                if rec.get("id") is not None
                else None
            )

            concept_record_id = (
                str(rec.get("conceptrecid"))
                if rec.get("conceptrecid") is not None
                else None
            )

            title = md.get("title") or f"zenodo_{record_id}"

            if table_name == "resources":
                rows.extend(
                    self._extract_resource_rows(
                        rec=rec,
                        record_id=record_id,
                        title=title,
                        md=md,
                    )
                )
                continue

            doi = self.normalize_doi(md.get("doi"))

            concept_doi = self.normalize_doi(
                md.get("conceptdoi")
            )

            landing_page = (
                links.get("self_html")
                or links.get("html")
                or (
                    f"{self.base_url}/records/{record_id}"
                    if record_id else None
                )
            )

            metadata_url = (
                links.get("self")
                or (
                    f"{self.records_api}/{record_id}"
                    if record_id else None
                )
            )

            files = rec.get("files", []) or []

            file_exts = []

            for file_obj in files:

                extension = self.get_file_ext(
                    file_obj.get("key")
                )

                if extension:
                    file_exts.append(extension)

            rows.append(
                {
                    "dataset_id": record_id,
                    "concept_record_id": concept_record_id,
                    "doi": doi,
                    "concept_doi": concept_doi,
                    "title": title,
                    "description": md.get("description"),
                    "source_repository": "Zenodo",
                    "landing_page": landing_page,
                    "metadata_url": metadata_url,
                    "publication_date": md.get(
                        "publication_date"
                    ),
                    "resource_type": md.get(
                        "resource_type"
                    ),
                    "access_right": md.get(
                        "access_right"
                    ),
                    "license": md.get("license"),
                    "creators": md.get("creators"),
                    "keywords": md.get("keywords"),
                    "version": md.get("version"),
                    "communities": md.get("communities"),
                    "resource_count": len(files),
                    "usability_label": self.classify_usability(
                        file_exts
                    ),
                    "api_status": (
                        "ok"
                        if files
                        else "ok_no_files"
                    ),
                    "query_source": query_source,
                    "raw_metadata": self._json_or_none(
                        {
                            "id": rec.get("id"),
                            "conceptrecid": rec.get("conceptrecid"),
                            "doi": md.get("doi"),
                            "conceptdoi": md.get("conceptdoi"),
                            "title": md.get("title"),
                            "description": md.get("description"),
                            "publication_date": md.get(
                                "publication_date"
                            ),
                            "resource_type": md.get("resource_type"),
                            "access_right": md.get("access_right"),
                            "creators": md.get("creators"),
                            "keywords": md.get("keywords"),
                            "license": md.get("license"),
                            "version": md.get("version"),
                            "communities": md.get("communities"),
                            "links": links,
                        }
                    ),
                    "notes": None,
                }
            )

        return rows


    def _extract_resource_rows(self, rec, record_id, title, md):
        """Extract candidate file metadata and download URLs."""
        rows = []

        for idx, file_obj in enumerate(rec.get("files") or [], start=1):
            file_links = file_obj.get("links") or {}

            file_url = (
                file_links.get("content")
                or file_links.get("download")
                or file_links.get("self")
            )

            if not isinstance(file_url, str) or not file_url.strip():
                continue

            label = file_obj.get("key")

            rows.append({
                "resource_id": f"{record_id}:{idx}",
                "dataset_id": record_id,
                "source_repository": "Zenodo",
                "dataset_title": title,
                "name": label,
                "download_url": file_url,
                "format": self.get_file_ext(label or file_url),
                "size": file_obj.get("size"),
                "checksum": file_obj.get("checksum"),
                "mimetype": file_obj.get("mimetype"),
                "resource_type": md.get("resource_type"),
                "source": "zenodo.files[]",
                "url_valid": None,
                "raw_metadata": self._json_or_none(file_obj),
            })

        return rows


    def _url_exists(self, url):
        """
        Validate a Zenodo file URL without downloading the
        complete file.

        Returns
        -------
        tuple
            URL validity, HTTP status code, content type.
        """

        if not isinstance(url, str) or not url.strip():
            return False, None, None

        parsed = urlparse(url)
        repository = urlparse(self.base_url)

        if (
            parsed.scheme != "https"
            or parsed.netloc != repository.netloc
            or parsed.username is not None
            or parsed.password is not None
        ):
            return False, None, None

        try:

            with self.session.head(
                url,
                allow_redirects=False,
                timeout=self.timeout,
                verify=self.verify_ssl,
            ) as response:

                status_code = response.status_code

                content_type = response.headers.get(
                    "content-type"
                )

            if status_code in {405, 501}:

                with self.session.get(
                    url,
                    stream=True,
                    allow_redirects=False,
                    timeout=self.timeout,
                    verify=self.verify_ssl,
                ) as response:

                    status_code = response.status_code

                    content_type = response.headers.get(
                        "content-type"
                    )

            return (
                200 <= status_code < 300,
                status_code,
                content_type,
            )

        except requests.RequestException:

            return None, None, None

    # ------------------------------------------------------------------
    # Find helper methods
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_value(value, numeric=False):
        """Decode a relational operand, preserving text identifiers."""
        value = value.strip()

        if len(value) >= 2 and value[0] in ("'", '"'):
            if value[-1] != value[0]:
                raise ValueError("Unmatched quote in relational value.")

            quote = value[0]
            value = value[1:-1].replace(quote * 2, quote)

        if not numeric:
            return value

        try:
            return int(value)
        except ValueError:
            try:
                return float(value)
            except ValueError as exc:
                raise ValueError("Expected a numeric value.") from exc


    def _parse_relation(self, relation):
        """Convert a DSI relation into an operator and operand."""
        if not isinstance(relation, str):
            raise TypeError("Relation must be a string.")

        relation = relation.strip()

        if relation.startswith("(") and relation.endswith(")"):
            parts = relation[1:-1].split(",")

            if len(parts) != 2:
                raise ValueError("Range requires two numeric bounds.")

            lower, upper = (
                self._parse_value(part, numeric=True)
                for part in parts
            )

            if lower > upper:
                raise ValueError("Range lower bound cannot exceed upper bound.")

            return "range", (lower, upper)

        for operator in sorted(self.operators, key=len, reverse=True):
            if relation.startswith(operator):
                operand = relation[len(operator):].strip()

                if not operand:
                    raise ValueError(f"Missing value for operator {operator}")

                value = self._parse_value(
                    operand,
                    numeric=operator in {">", "<", ">=", "<="},
                )

                if operator == "=":
                    operator = "=="
                elif operator in {"~", "~~"}:
                    operator = "contains"

                return operator, value

        raise ValueError(f"Unknown relation format: {relation}")

    # ------------------------------------------------------------------
    # Normalization / utility helpers
    # ------------------------------------------------------------------

    @classmethod
    def normalize_doi(cls, value):
        if value is None:
            return None

        s = str(value).strip()
        if not s:
            return None

        for prefix in ("https://doi.org/", "http://doi.org/", "doi:", "DOI:"):
            s = s.replace(prefix, "")

        match = cls.DOI_REGEX.search(s)
        return match.group(1).lower().rstrip(" .;,)") if match else None


    @classmethod
    def normalize_record_id(cls, value):
        if value is None:
            return None

        s = str(value).strip()
        if cls.RECORD_ID_REGEX.match(s):
            return s

        return None


    @classmethod
    def extract_record_id_from_doi(cls, doi):
        if not doi:
            return None

        match = cls.ZENODO_DOI_REGEX.match(doi)
        return match.group(1) if match else None


    @staticmethod
    def get_file_ext(name_or_url):
        if not isinstance(name_or_url, str) or "." not in name_or_url:
            return None

        tail = name_or_url.split("?")[0].split("/")[-1].lower()

        compound_exts = [
            ".tar.gz",
            ".csv.gz",
            ".json.gz",
            ".txt.gz",
            ".xml.gz",
            ".pdf.gz",
        ]

        for ext in compound_exts:
            if tail.endswith(ext):
                return ext.lstrip(".")

        parts = tail.split(".")
        return parts[-1] if len(parts) > 1 else None


    @staticmethod
    def _truncate_cell(value, max_chars=80):
        if isinstance(value, str) and len(value) > max_chars:
            return value[:max_chars] + "..."
        return value


    @staticmethod
    def _json_or_none(value):
        if value is None:
            return None

        try:
            return json.dumps(value, sort_keys=True)
        except TypeError:
            return str(value)


    @staticmethod
    def _map_dataframe(df, func):
        if hasattr(df, "map"):
            return df.map(func)

        return df.applymap(func)


    @staticmethod
    def classify_usability(exts):
        ext_set = {e.lower() for e in exts if e}

        if not ext_set:
            return "unknown_format"

        tabular = {
            "csv",
            "tsv",
            "xlsx",
            "xls",
            "json",
            "xml",
            "txt",
            "parquet",
            "csv.gz",
            "json.gz",
            "txt.gz",
            "xml.gz",
        }

        scientific = {
            "nc",
            "h5",
            "hdf",
            "hdf5",
            "cdf",
            "fits",
            "mat",
            "npy",
            "npz",
            "zarr",
            "dat",
        }

        archive_only = {
            "zip",
            "tar",
            "tar.gz",
            "gz",
            "7z",
            "rar",
        }

        documents = {
            "pdf",
            "pdf.gz",
            "doc",
            "docx",
            "ppt",
            "pptx",
        }

        if ext_set & tabular:
            return "tabular_or_easy_parse"

        if ext_set & scientific:
            return "scientific_structured"

        if ext_set <= archive_only:
            return "archive_only"

        if ext_set <= documents:
            return "document_only"

        return "other_format"


    def dois_equal(self, a, b):
        return self.normalize_doi(a) == self.normalize_doi(b)


    def _query_source_label(self, params):
        """Identify the source of the current query."""
        if not params:
            return None

        if any(key in params for key in self.RECORD_ID_KEYS):
            return "record_id"

        if any(key in params for key in self.DOI_KEYS):
            return "doi"

        if "q" in params:
            return "q"

        if "keywords" in params:
            return "keywords"

        return "params"


    def _resolve_table_name(self, table_name):
        if table_name in self._cache:
            return table_name

        available = ", ".join(self._cache.keys())
        raise ValueError(
            f"Table '{table_name}' not found. Available tables: {available}"
        )


    @staticmethod
    def _rows_to_table_with_columns(rows, columns):
        """Convert rows into a column-oriented OrderedDict."""
        return OrderedDict(
            (column, [row.get(column) for row in rows])
            for column in columns
        )

    
    def get_tables(self):
        return self.process_artifacts()


    def get_tables_as_dataframes(self):
        return {
            table_name: self.get_table(table_name)
            for table_name in self._cache
        }
    

    def validate_urls(
        self,
        table_name="resources",
        url_column="download_url",
        **kwargs,
    ):
        """Validate URLs in a cached table or candidate DataFrame."""
        is_candidate = isinstance(table_name, pd.DataFrame)

        if is_candidate:
            df = table_name
            result_table_name = df.attrs.get("table_name")
        else:
            df = self.get_table(table_name)
            result_table_name = table_name

        if url_column not in df.columns:
            raise ValueError(
                f"Column '{url_column}' not found "
                f"in table '{result_table_name}'."
            )

        results = []
        valid_list = []

        for row_num, url in enumerate(df[url_column], start=1):
            is_valid, status_code, content_type = self._url_exists(url)

            valid_list.append(is_valid is True)

            if not isinstance(url, str) or not url.strip():
                error = "missing_url"
            elif is_valid is None:
                error = "validation_unavailable"
            elif is_valid is False:
                error = "url_not_validated"
            else:
                error = None

            results.append({
                "row_num": row_num,
                "table_name": result_table_name,
                "url": url,
                "is_valid": is_valid is True,
                "status_code": status_code,
                "content_type": content_type,
                "error": error,
            })

        if (
            not is_candidate
            and table_name == "resources"
            and url_column == "download_url"
            and "url_valid" in self._cache[table_name]
        ):
            self._cache[table_name]["url_valid"] = valid_list

        return results


    def __enter__(self):
        return self


    def __exit__(self, exc_type, exc_value, traceback):
        self.close()