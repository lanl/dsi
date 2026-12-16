"""
NDP-CKAN Webserver Backend for DSI

Read-only backend that pulls metadata from CKAN-based NDP instances
and exposes it as in-memory DSI tables: datasets and resources.
"""

from collections import OrderedDict
from urllib.parse import urlparse

import numpy as np
import pandas as pd
import requests
import urllib3

from dsi.backends.webserver import Webserver

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)



# ----------------------------------------------------------------------
# NDP Backend (Webserver - Read only)
# ----------------------------------------------------------------------
class NDP(Webserver):
    """
    CKAN-based web backend for querying NDP metadata in-memory
    """
    read_only = True

    # ----------------------------------------------------------------------
    # Initialization
    # ----------------------------------------------------------------------
    def __init__(self, url=None, **kwargs):
        """
        Initialize backend and validate the connection to the CKAN API.

        No data is loaded here. Use `query_artifacts()` afterwards to search/retrieve data -
        see `get_schema()` for the supported query parameters and tiered query structure.

        Parameters
        ----------
        `url` : str, optional
            Base CKAN URL. If None, a default CKAN endpoint is used.
        `**kwargs` : dict
            Additional keyword arguments:
                - api_key : str, optional
                    API key for authentication
                - verify_ssl : bool, optional
                    Toggle SSL verification (default False)
                - only_validate : bool, optional
                    If True, skips automatic connection validation in __init__
                    (caller is expected to call validate_connection() explicitly)
        """

        DEFAULT_URL = "https://nationaldataplatform.org/catalog"

        base_url = url or DEFAULT_URL

        # ----------------------------------------------------------------------
        # Auth / Connection Config
        # ----------------------------------------------------------------------
        self.api_key = kwargs.get("api_key")
        self.verify_ssl = kwargs.get("verify_ssl", False)

        parsed = urlparse(base_url)
        if not parsed.scheme or not parsed.netloc:
            raise ValueError("Invalid base_url")

        self.base_url = base_url.rstrip("/")

        self.headers = {}
        if self.api_key:
            self.headers["Authorization"] = self.api_key

        # Data storage (tiered structure, populated via query_artifacts())
        # Tier 1: datasets, Tier 2: per-dataset resource tables
        self._cache = OrderedDict()
        self._dataset_id_map = {}
        self._dataset_title_map = {}
        self._loaded = False
        self.validate_error_msg = None

        # skip auto-validation if only probing/constructing; caller validates manually
        if kwargs.get("only_validate", False):
            return

        if not self.validate_connection():
            raise ConnectionError(self.validate_error_msg or "Failed to connect to NDP")


    # ----------------------------------------------------------------------
    # Connection Validation
    # ----------------------------------------------------------------------
    def validate_connection(self):
        """
        Validates that the base CKAN URL is accessible and functional.
        
        This method tests the connection by making a simple API call to verify:
            - The URL is reachable
            - The CKAN API is responding

        Returns
        -------
        bool
            True if connection is valid.
            False if connection is not valid.
        """
        try:
            test_url = f"{self.base_url}/api/3/action/status_show"
            
            response = requests.get(
                test_url,
                headers=self.headers,
                verify=self.verify_ssl,
                timeout=2
            )
            
            response.raise_for_status()
            data = response.json()
            
            if not data.get("success"):
                self.validate_error_msg = f"CKAN API at {self.base_url} returned failure response"
                return False
            
            return True

        # Need to silent exit to continue external workflows
        except requests.exceptions.Timeout:
            self.validate_error_msg = f"Connection timeout: Cannot reach {self.base_url} within 10 seconds"
            return False
        except requests.exceptions.ConnectionError:
            self.validate_error_msg = f"Connection failed: Cannot connect to {self.base_url}. Check your network connection."
            return False
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 404:
                self.validate_error_msg = f"CKAN API not found at {self.base_url}. Verify this is a valid CKAN endpoint."
                return False
            else:
                self.validate_error_msg = f"HTTP {e.response.status_code} Error: {str(e)}"
                return False
        except requests.exceptions.RequestException as e:
            self.validate_error_msg = f"Failed to validate connection to {self.base_url}: {str(e)}"
            return False
        except ValueError as e:
            self.validate_error_msg = f"Invalid JSON response from {self.base_url}: {str(e)}"
            return False
        except Exception:
            return False


    # ----------------------------------------------------------------------
    # Tiered Query Helpers (used by query_artifacts())
    # ----------------------------------------------------------------------
    def _query_tier1(self, search_kwargs):
        """
        Tier 1: search/filter query. Merges newly matched dataset rows into the
        'datasets' cache table (deduplicated by dataset id) and returns only the
        rows matched by this call.

        Parameters
        ----------
        search_kwargs : dict
            See get_schema() for supported keys. May contain:
                - id : str - direct dataset ID/name lookup (skips search)
                - queries : list of dict - multiple independent queries, OR-combined
                - otherwise: a single search query (keywords, creator, organization,
                  license, tags, group, formats, limit)

        Returns
        -------
        OrderedDict
            Columns -> list of values, for only the datasets matched by this call.
        """
        search_kwargs = dict(search_kwargs)
        direct_id = search_kwargs.pop("id", None)
        queries = search_kwargs.pop("queries", None)

        all_datasets = []
        if direct_id is not None:
            dataset = self._get_dataset_by_id(direct_id)
            if dataset:
                all_datasets.append(dataset)
        elif queries is not None:
            if not (isinstance(queries, list) and all(isinstance(q, dict) for q in queries)):
                raise TypeError("'queries' must be a list of dicts")
            for query_params in queries:
                result = self._run_single_query(query_params)
                all_datasets.extend(result.get("results", []))
        else:
            result = self._run_single_query(search_kwargs)
            all_datasets.extend(result.get("results", []))

        unique_new = self._deduplicate_datasets(all_datasets)
        new_rows = [self._extract_dataset_row(ds) for ds in unique_new]

        existing_rows = self._table_to_rows(self._cache.get("datasets", OrderedDict()))
        merged_rows = self._deduplicate_datasets(existing_rows + new_rows)
        self._cache["datasets"] = self._rows_to_table(merged_rows)

        self._update_dataset_maps(new_rows)
        self._loaded = True

        return self._rows_to_table(new_rows)


    def _query_tier2(self, dataset_id):
        """
        Tier 2: drill-down into one dataset's resources. Fetches the dataset,
        stores its resources in a dedicated '<slug>_resources' cache table, and
        upserts its row into 'datasets' if not already present.

        Parameters
        ----------
        dataset_id : str
            CKAN dataset id or name.

        Returns
        -------
        OrderedDict
            Columns -> list of values, for that dataset's resources only.
        """
        dataset = self._get_dataset_by_id(dataset_id)
        if dataset is None:
            raise ValueError(f"No dataset found for dataset_id='{dataset_id}'")

        dataset_row = self._extract_dataset_row(dataset)
        resource_rows = self._extract_resource_rows(dataset)

        existing_rows = self._table_to_rows(self._cache.get("datasets", OrderedDict()))
        merged_rows = self._deduplicate_datasets(existing_rows + [dataset_row])
        self._cache["datasets"] = self._rows_to_table(merged_rows)
        self._update_dataset_maps([dataset_row])

        table_key = f"{self._slugify(dataset_row.get('name') or dataset_id)}_resources"
        self._cache[table_key] = self._rows_to_table(resource_rows)
        self._loaded = True

        return self._cache[table_key]


    def _update_dataset_maps(self, dataset_rows):
        """Updates `_dataset_id_map`/`_dataset_title_map` with newly seen dataset rows."""
        for row in dataset_rows:
            if row.get("id") and row.get("title"):
                self._dataset_id_map[row["id"]] = row["title"]
        self._dataset_title_map = {v: k for k, v in self._dataset_id_map.items()}


    def _slugify(self, value):
        """
        Convert a value to CKAN-compatible slug format.
        
        CKAN stores organization and group names as lowercase slugs
        with spaces replaced by hyphens.
        
        Parameters
        ----------
        value : str
            Value to slugify
            
        Returns
        -------
        str
            Slugified value
        """
        if not isinstance(value, str):
            return str(value).lower()
        
        return value.lower().replace(" ", "-")


    def _quote_if_needed(self, value):
        """
        Quote a value if it contains spaces or special Solr characters.
        
        Parameters
        ----------
        value : str
            Value to potentially quote
            
        Returns
        -------
        str
            Quoted or unquoted value
        """
        if not isinstance(value, str):
            return str(value)
        
        # Quote if contains spaces
        if ' ' in value:
            # Escape any existing quotes within the value
            value = value.replace('"', '\\"')
            return f'"{value}"'
        
        return value


    def _get_dataset_by_id(self, dataset_id):
        """
        Retrieve a single dataset by ID or name using package_show.
        
        Parameters
        ----------
        dataset_id : str
            Dataset ID or name
            
        Returns
        -------
        dict or None
            Dataset dict if found, None otherwise
        """
        try:
            result = self._request("package_show", {"id": dataset_id})
            return result
        except (requests.exceptions.RequestException, RuntimeError, ValueError) as e:
            print(f"Warning: Could not retrieve dataset '{dataset_id}': {e}")
            return None


    def _run_single_query(self, params):
        """
        Execute a single CKAN query with proper value normalization.
        
        Handles:
            - Slugification for organization and groups (lowercase + hyphens)
            - Quoting for values with spaces (tags, creator, license)
            - Multiple filter combinations
        
        Parameters
        ----------
        params : dict
            Query parameters. Supported keys:
                - keywords : str
                    Full-text search (no normalization)
                - creator : str
                    Creator name filter (quoted if spaces)
                - organization : str
                    Organization name filter (slugified: lowercase, spaces → hyphens)
                - license : str
                    License filter (quoted if spaces)
                - tags : list of str
                    Tag filters (each quoted if spaces)
                - group : list of str
                    Group/collection filters (each slugified)
                - formats : list of str
                    Resource format filters (each quoted if spaces)
                - limit : int, default 100
                    Maximum number of results
        
        Returns
        -------
        dict
            CKAN API response containing:
                - success : bool
                - result : dict with 'results' list
        """
        query_params = {"rows": params.get("limit", 100)}
        
        q_parts, fq_parts = [], []
        
        # Keywords search
        if params.get("keywords"):
            q_parts.append(params["keywords"])
        
        # Creator filter (searches extras.creatorName)
        if params.get("creator"):
            creator_value = self._quote_if_needed(params["creator"])
            fq_parts.append(f"creatorName:{creator_value}")
        
        # Organization filter (slugify)
        if params.get("organization"):
            org_value = self._slugify(params["organization"])
            fq_parts.append(f"organization:{org_value}")
        
        # License filter (quote if has spaces)
        if params.get("license"):
            license_value = self._quote_if_needed(params["license"])
            fq_parts.append(f"license_id:{license_value}")
        
        # Tags filter (quote each if has spaces)
        if params.get("tags"):
            for tag in params["tags"]:
                tag_value = self._quote_if_needed(tag)
                fq_parts.append(f"tags:{tag_value}")
        
        # Groups filter (slugify each)
        if params.get("group"):
            groups = params["group"]
            # Convert string to list
            if isinstance(groups, str):
                groups = [groups]
            for group in groups:
                group_value = self._slugify(group)
                fq_parts.append(f"groups:{group_value}")
        
        # Format filter (quote each if has spaces)
        if params.get("formats"):
            format_parts = []
            for fmt in params["formats"]:
                fmt_value = self._quote_if_needed(fmt)
                format_parts.append(f"res_format:{fmt_value}")
            fq_parts.append("(" + " OR ".join(format_parts) + ")")
        
        # Build final query params
        if q_parts:
            query_params["q"] = " ".join(q_parts)
        
        if fq_parts:
            query_params["fq"] = " AND ".join(fq_parts)
        
        return self._request("package_search", query_params)


    def _deduplicate_datasets(self, datasets):
        """
        Remove duplicate datasets based on ID.
        
        Parameters
        ----------
        datasets : list
            List of dataset dicts from CKAN API
            
        Returns
        -------
        list
            Deduplicated list of datasets
        """
        seen_ids = set()
        unique_datasets = []
        
        for ds in datasets:
            dataset_id = ds.get("id")
            
            if dataset_id is None:
                # Keep datasets without IDs
                unique_datasets.append(ds)
                continue
            
            if dataset_id not in seen_ids:
                seen_ids.add(dataset_id)
                unique_datasets.append(ds)
        
        return unique_datasets

    
    # ----------------------------------------------------------------------
    # API Helpers
    # ----------------------------------------------------------------------
    def _request(self, endpoint, params=None):
        """
        Execute GET request against CKAN API.

        Parameters
        ----------
        `endpoint` : str
            CKAN API endpoint name
        `params` : dict, optional
            Query parameters for the request

        Returns
        -------
        dict
            Result data from CKAN API response
        """

        url = f"{self.base_url}/api/3/action/{endpoint}"

        r = requests.get(
            url,
            params=params,
            headers=self.headers,
            verify=self.verify_ssl
        )

        r.raise_for_status()
        data = r.json()

        if not data.get("success"):
            raise RuntimeError(f"CKAN API failure at {endpoint}: {data}")

        return data["result"]


    def _extract_from_extras(self, dataset, key):
        """
        Extract a value from CKAN dataset extras by key.
        
        Parameters
        ----------
        dataset : dict
            CKAN dataset dictionary
        key : str
            The extras key to extract (e.g., 'creatorName')
        
        Returns
        -------
        str or None
            The value if found, None otherwise
        """
        extras = dataset.get("extras", [])
        for extra in extras:
            if extra.get("key") == key:
                return extra.get("value")
        return None
    
    
    def _extract_dataset_row(self, ds):
        """
        Flatten a single CKAN dataset JSON dict into a 'datasets' table row.

        Parameters
        ----------
        `ds` : dict
            Dataset dictionary from CKAN API

        Returns
        -------
        dict
            Flattened dataset metadata row
        """
        dataset_id = ds.get("id")
        dataset_name = ds.get("name") or dataset_id
        dataset_title = ds.get("title") or dataset_name

        creator_name = self._extract_from_extras(ds, "creatorName")
        creator_email = self._extract_from_extras(ds, "creatorEmail")

        return {
            "id": dataset_id,
            "name": dataset_name,
            "title": dataset_title,
            "notes": ds.get("notes"),
            "organization": (ds.get("organization") or {}).get("title"),
            "creator": creator_name,
            "creator_email": creator_email,
            "group": ",".join(g["name"] for g in ds.get("groups", [])),
            "license": ds.get("license_title"),
            "created": ds.get("metadata_created"),
            "modified": ds.get("metadata_modified"),
            "tags": ",".join(t["name"] for t in ds.get("tags", [])),
            "num_resources": ds.get("num_resources", 0),
            "raw_dataset": ds
        }


    def _extract_resource_rows(self, ds):
        """
        Flatten a single CKAN dataset JSON dict's resources into resource table rows.

        Parameters
        ----------
        `ds` : dict
            Dataset dictionary from CKAN API

        Returns
        -------
        list of dict
            One row per resource belonging to this dataset
        """
        dataset_id = ds.get("id")
        dataset_title = ds.get("title") or ds.get("name") or dataset_id

        resource_rows = []
        for r in ds.get("resources", []):
            resource_rows.append({
                "resource_id": r.get("id"),
                "resource_name": r.get("name"),
                "issue_date": r.get("issueDate"),
                "format": r.get("format"),
                "size": r.get("size"),
                "url": r.get("url"),
                "dataset_id": dataset_id,
                "dataset_title": dataset_title,
                "raw_resource": r
            })

        return resource_rows


    def _rows_to_table(self, rows):
        """
        Convert list-of-dicts to column-oriented OrderedDict.

        Parameters
        ----------
        `rows` : list of dict
            Row data as list of dictionaries

        Returns
        -------
        OrderedDict
            Column-oriented table structure
        """

        if not rows:
            return OrderedDict()

        cols = list(rows[0].keys())
        table = OrderedDict({c: [] for c in cols})

        for r in rows:
            for c in cols:
                table[c].append(r.get(c))

        return table


    def _table_to_rows(self, table):
        """
        Inverse of `_rows_to_table`: convert a column-oriented OrderedDict back to a
        list of row dicts. Used to merge newly fetched rows into an existing cache table.

        Parameters
        ----------
        `table` : OrderedDict
            Column-oriented table structure

        Returns
        -------
        list of dict
            Row data as list of dictionaries
        """
        if not table:
            return []

        cols = list(table.keys())
        num_rows = len(next(iter(table.values()), []))
        return [{c: table[c][i] for c in cols} for i in range(num_rows)]


    # ----------------------------------------------------------------------
    # Terminal Methods
    # ----------------------------------------------------------------------
    def num_tables(self, **kwargs):
        """
        Prints the number of tables currently loaded OR returns number of datasets (rows in the datasets table).
        
        NDP backend has a 'datasets' table plus one '<dataset_name>_resources' table per
        dataset drilled into via query_artifacts(dataset_id=...).

        Returns
        -------
        - If kwargs is empty: None
        - If kwargs has key 'table_name' with value 'datasets: returns num datasets retrieved by NDP as an int
        """
        table_name = kwargs.get("table_name")
        if isinstance(table_name, str) and table_name.strip().lower() == "datasets":
            if not self._loaded:
                return 0

            datasets_table = self._cache.get("datasets", {})

            if not datasets_table:
                return 0

            # Get length of first column to determine row count
            first_col = next(iter(datasets_table.values()), [])
            return len(first_col)

        if not self._loaded:
            print("NDP Backend has 0 tables")
            return

        table_count = sum(1 for table_data in self._cache.values() if table_data)
        print(f"Database now has {table_count} tables")


    def get_table(self, table_name, dict_return=False):
        """
        Returns all data from a specified table.
        
        Parameters
        ----------
        table_name : str
            'datasets', or a '<dataset_name>_resources' table created via a
            query_artifacts(dataset_id=...) drill-down. See list(collection=True) for
            currently available table names.
        dict_return : bool, default False
            If True, returns OrderedDict (raw collection).
            If False (default), returns pandas DataFrame.
        
        Returns
        -------
        OrderedDict or pandas.DataFrame
            Depends on dict_return parameter
        """
        if not self._loaded:
            raise RuntimeError("No data loaded")
        
        if table_name not in self._cache:
            raise ValueError(
                f"Table '{table_name}' not found. "
                f"Available tables: {list(self._cache.keys())}"
            )
        
        table = self._cache.get(table_name)
        
        if not table:
            raise ValueError(f"Table '{table_name}' is empty")
        
        if dict_return:
            return table
        else:
            return pd.DataFrame(table)


    def get_schema(self):
        """
        Returns a description of query_artifacts()'s tiered query structure: the
        parameters supported at each tier, and the shape of what each tier returns.

        Unlike SQL backends, this does not depend on self._cache - it is available
        immediately after __init__, before any query has been run, so a user can
        learn how to query before querying.

        Returns
        -------
        str
        """
        return (
            "NDP backend (CKAN-based) - query_artifacts() reference\n"
            "--------------------------------------------------------\n"
            "Search (any kwargs other than 'dataset_id'):\n"
            "    keywords     : str            - full-text search\n"
            "    creator      : str            - creator name filter (extras.creatorName)\n"
            "    organization : str            - organization name filter (auto-slugified)\n"
            "    license      : str            - license filter\n"
            "    tags         : list[str]      - tag filters (AND logic)\n"
            "    group        : str|list[str]  - group/collection filters (auto-slugified)\n"
            "    formats      : list[str]      - resource format filters (OR logic), e.g. ['CSV', 'JSON']\n"
            "    limit        : int            - max number of datasets to retrieve (default 100)\n"
            "    id           : str            - direct dataset ID/name lookup (skips search)\n"
            "    queries      : list[dict]     - multiple independent queries combined with OR logic,\n"
            "                                    deduplicated by dataset id. Each dict uses the keys above.\n"
            "    Example : query_artifacts(keywords='climate', limit=10)\n"
            "    Returns : OrderedDict (column name -> list of values) of only the newly matched dataset rows.\n"
            "    Cache   : merges into the 'datasets' table (self._cache['datasets']).\n"
            "\n"
            "Drill-down into one dataset's resources:\n"
            "    dataset_id   : str  - CKAN dataset id or name (e.g. one found in a 'datasets' row)\n"
            "    Example : query_artifacts(dataset_id='eef10919-9caf-4a78-9e08-10403ca50d82')\n"
            "    Returns : OrderedDict (column name -> list of values) of that dataset's resources only.\n"
            "    Cache   : creates/updates '<slugified-dataset-name>_resources' in self._cache,\n"
            "              and upserts the dataset's row into 'datasets' if not already present.\n"
            "\n"
            "After any query_artifacts() call, use list(), summary(), display(), or get_table()\n"
            "to explore cached tables before deciding on the next (more specific) query.\n"
        )


    # ----------------------------------------------------------------------
    # Query Interface (in-memory)
    # ----------------------------------------------------------------------
    def query_artifacts(self, **kwargs):
        """
        Tiered query interface for retrieving NDP (CKAN) metadata. Each call merges its
        results into self._cache so prior tiers remain available via list(), summary(),
        display(), and get_table(). See get_schema() for the full parameter reference.

        Search - any kwargs other than 'dataset_id':
            keywords, creator, organization, license, tags, group, formats, limit, id, queries
                -> merges matching dataset rows into the 'datasets' cache table
                -> returns only the dataset rows newly matched by this call

        Drill-down - kwarg 'dataset_id':
                -> fetches that one dataset's resources into a dedicated
                   '<dataset_name>_resources' cache table (upserts its row into 'datasets')
                -> returns only that dataset's resources table

        Parameters
        ----------
        `**kwargs` : dict
            Search or drill-down parameters - see get_schema().

        Returns
        -------
        OrderedDict
            Column name -> list of values, for only the data fetched by this call.

        Raises
        ------
        ValueError
            If called with no keyword arguments.
        """
        if not kwargs:
            raise ValueError(
                "query_artifacts() requires at least one keyword argument.\n"
                "See get_schema() for the supported parameters and tiered query structure."
            )

        if "dataset_id" in kwargs:
            return self._query_tier2(kwargs["dataset_id"])

        return self._query_tier1(kwargs)


    def find_relation(self, column_name, relation, **kwargs):
        """
        Find rows where column matches relation (e.g., 'num_resources > 5').
        """
        if not self._loaded:
            raise RuntimeError("find_relation() ERROR: Cannot search an empty backend. Ensure data is loaded first.")
        
        operator, value = self._parse_relation(relation)
        matches = []
        
        for table_name in self.list(collection=True):
            df = self.get_table(table_name, dict_return=False)
            
            if column_name not in df.columns:
                continue
            
            # Convert to numeric for numeric comparisons
            if operator in {'>', '<', '>=', '<=', 'range'}:
                df[column_name] = pd.to_numeric(df[column_name], errors='coerce')
                df = df.dropna(subset=[column_name])
            
            # Apply filter
            filtered = self._apply_pandas_filter(df, column_name, operator, value)
            
            # Convert to ValueObjects
            for idx, row in filtered.iterrows():
                vo = self.ValueObject()
                vo.t_name = table_name
                vo.c_name = list(df.columns)
                vo.row_num = int(idx) + 1
                vo.value = row.tolist()
                vo.type = "relation"
                matches.append(vo)
        
        return matches


    def _apply_pandas_filter(self, df, column, operator, value):
        """Apply comparison filter using pandas."""
        if operator == '>':
            return df[df[column] > value]
        elif operator == '<':
            return df[df[column] < value]
        elif operator == '>=':
            return df[df[column] >= value]
        elif operator == '<=':
            return df[df[column] <= value]
        elif operator == '==':
            return df[df[column] == value]
        elif operator == '!=':
            return df[df[column] != value]
        elif operator == 'contains':
            return df[df[column].astype(str).str.contains(str(value), case=False, na=False)]
        elif operator == 'range':
            min_val, max_val = value
            return df[(df[column] >= min_val) & (df[column] <= max_val)]
        return pd.DataFrame()
    
    
    def _parse_relation(self, relation):
        """
        Parse relation string into operator and value.
        
        Examples:
            '> 5' -> ('>', 5)
            '<= 10' -> ('<=', 10)
            '== 3' -> ('==', 3)
            "(2, 5)" -> ('range', (2, 5))
            "~~ 'climate'" -> ('contains', 'climate')
        """
        relation = relation.strip()
        
        # Two-character operators (must check first!)
        if relation.startswith('>='):
            return '>=', self._parse_value(relation[2:])
        elif relation.startswith('<='):
            return '<=', self._parse_value(relation[2:])
        elif relation.startswith('=='):
            return '==', self._parse_value(relation[2:])
        elif relation.startswith('!='):
            return '!=', self._parse_value(relation[2:])
        elif relation.startswith('~~'):  # Partial match (contains)
            return 'contains', self._parse_value(relation[2:])
        
        # Single-character operators
        elif relation.startswith('>'):
            return '>', self._parse_value(relation[1:])
        elif relation.startswith('<'):
            return '<', self._parse_value(relation[1:])
        
        # Range: (2, 5)
        elif relation.startswith('(') and relation.endswith(')'):
            parts = relation[1:-1].split(',')
            if len(parts) == 2:
                return 'range', (self._parse_value(parts[0]), self._parse_value(parts[1]))
        
        raise ValueError(f"Unknown relation format: {relation}")


    def _parse_value(self, value_str):
        """Convert string to appropriate Python type"""
        value_str = str(value_str).strip()
        
        # Remove quotes if present
        if (value_str.startswith("'") and value_str.endswith("'")) or \
        (value_str.startswith('"') and value_str.endswith('"')):
            value_str = value_str[1:-1]  # Remove quotes
        
        # Try to convert to number
        try:
            if '.' not in value_str:
                return int(value_str)
            return float(value_str)
        except ValueError:
            # Return as string if conversion fails
            return value_str
        

    # ----------------------------------------------------------------------
    # Artifact Processing (tiered table construction)
    # ----------------------------------------------------------------------
    def process_artifacts(self):
        """
        Returns all cached tables in tiered format. 
        
        Structure is:

        .. code-block:: text

            {
                "datasets": <dataset table>,
                "<dataset_name>": <resource table>,
                ...
            }

        Useful for exporting or writing to external systems.

        Returns
        -------
        OrderedDict
            All cached tables in tiered structure
        """

        if not self._loaded:
            return {}

        return self._cache


    def validate_urls(self):
        """
        Validates resource URLs in every cached '<dataset_name>_resources' table
        (every cache table except 'datasets'). Adds a 'url_valid' column to each.
        """
        resource_table_names = [name for name in self._cache if name != "datasets"]
        if not resource_table_names:
            raise RuntimeError(
                "validate_urls() ERROR: No resource tables found. "
                "Run a query_artifacts(dataset_id=...) drill-down query first."
            )

        headers = {"User-Agent": "NDP-Validator"}
        validated_any = False

        for table_name in resource_table_names:
            table = self._cache.get(table_name, {})
            urls = table.get("url", [])
            if not urls:
                continue

            valid_list = []
            for url in urls:
                try:
                    r = requests.head(
                        url,
                        allow_redirects=True,
                        headers=headers,
                        timeout=10,
                        verify=self.verify_ssl
                    )

                    if r.status_code == 405:
                        r = requests.get(
                            url,
                            stream=True,
                            headers=headers,
                            timeout=10,
                            verify=self.verify_ssl
                        )

                    valid_list.append(200 <= r.status_code < 400)

                except (requests.exceptions.RequestException, requests.exceptions.Timeout):
                    valid_list.append(False)

            table["url_valid"] = valid_list
            validated_any = True

        if not validated_any:
            raise RuntimeError("validate_urls() ERROR: No URLs found in any resource table.")


    # ----------------------------------------------------------------------
    # Search/Find Methods
    # ----------------------------------------------------------------------

    ## DEPRECATING SOON
    def find(self, query_object, **kwargs):
        """
        Searches for all instances of query_object across all tables.

        Searches at the table, column, and cell levels.

        Parameters
        ----------
        `query_object` : int, float, or str
            The value to search for across all tables in the backend
        `**kwargs` : dict
            Additional keyword arguments

        Returns
        -------
        list of ValueObject
            A list of ValueObjects representing matches across:
                - table names
                - column names
                - cell values

        Notes
        -----
        ValueObject Structure:
            - t_name : str
                Table name
            - c_name : list
                Column name(s)
            - row_num : int or None
                Row index
            - value : any
                Matched value or data
            - type : str
                {'table', 'column', 'cell'}
        """
        
        query_str = str(query_object).lower()

        return (
            self.find_table(query_str) +
            self.find_column(query_str) +
            self.find_cell(query_object)
        )


    ## DEPRECATING SOON
    def find_table(self, query_object, **kwargs):
        """
        Finds all tables whose names contain the given query_object.

        Search is case-insensitive.

        Parameters
        ----------
        `query_object` : str
            The string to match against table names
        `**kwargs` : dict
            Additional keyword arguments

        Returns
        -------
        list of ValueObject
            One ValueObject per matching table

        Notes
        -----
        ValueObject Structure:
            - t_name : str
                Table name
            - c_name : list
                List of all columns in the table
            - value : dict
                Full table data (dict of columns)
            - row_num : None
            - type : 'table'
        """

        if not isinstance(query_object, str):
            raise TypeError(
                "find_table() ERROR: query_object must be a string"
            )

        matches = []

        for table_name, table_data in self._cache.items():
            if query_object in table_name.lower():
                val = self.ValueObject()
                val.t_name = table_name
                val.c_name = list(table_data.keys())
                val.value = table_data
                val.type = "table"

                matches.append(val)

        return matches


    ## DEPRECATING SOON
    def find_column(self, query_object, **kwargs):
        """
        Finds all columns whose names contain the given query_object.

        Search is case-insensitive.

        Parameters
        ----------
        `query_object` : str
            The string to match against column names
        `**kwargs` : dict
            Additional keyword arguments

        Returns
        -------
        list of ValueObject
            One ValueObject per matching column

        Notes
        -----
        ValueObject Structure:
            - t_name : str
                Table name
            - c_name : list
                List containing the matched column name
            - value : list
                Full column data
            - row_num : None
            - type : 'column'
        """

        if not isinstance(query_object, str):
            raise TypeError(
                "find_column() ERROR: query_object must be a string"
            )

        matches = []

        for table_name, table_data in self._cache.items():
            for col_name, col_data in table_data.items():

                if query_object in col_name.lower():
                    val = self.ValueObject()
                    val.t_name = table_name
                    val.c_name = [col_name]
                    val.value = col_data
                    val.type = "column"

                    matches.append(val)

        return matches


    def find_cell(self, query_object, row=False, **kwargs):
        """
        Finds all cells that match the given query_object.
        
        Matching behavior:
            - Exact match for all data types
            - Case-insensitive partial match for strings
            - String representation match for complex objects (dict, list)

        Parameters
        ----------
        `query_object` : int, float, or str
            The value to search for within table cells
        `**kwargs` : dict
            Additional keyword arguments

        Returns
        -------
        list of ValueObject
            One ValueObject per matching cell, containing full row data
        """
        matches = []

        is_str_query = isinstance(query_object, str)
        query_lower = query_object.lower() if is_str_query else None

        for table_name, table_data in self._cache.items():

            if not table_data:
                continue

            cols = list(table_data.keys())
            df = pd.DataFrame(table_data)  # Convert to DataFrame for easier access

            for row_idx, row_val in df.iterrows():
                for col in cols:
                    cell = row_val[col]

                    match = False

                    # Handle None/NaN
                    if pd.isna(cell) and pd.isna(query_object) or query_object == cell or (
                        is_str_query and
                        isinstance(cell, str) and
                        query_lower in cell.lower()
                    ):
                        match = True
                    
                    # Handle complex objects (dict, list) by string representation
                    elif is_str_query and isinstance(cell, (dict, list, tuple)):
                        cell_str = str(cell).lower()
                        if query_lower in cell_str:
                            match = True

                    if match:
                        if row:
                            val = self.ValueObject()
                            val.t_name = table_name
                            val.c_name = cols
                            val.row_num = row_idx
                            val.value = row_val.tolist()
                            val.type = "row"
                        else:
                            val = self.ValueObject()
                            val.t_name = table_name
                            val.c_name = [col]
                            val.row_num = row_idx
                            val.value = cell
                            val.type = "cell"

                        matches.append(val)

        return matches


    # ----------------------------------------------------------------------
    # Utility / Display
    # ----------------------------------------------------------------------
    def list(self, collection=False):
        """
        Lists tables or prints metadata in SQLite-compatible format.
        
        Parameters
        ----------
        `collection` : bool, default False
            If True, return list of table names.
            If False, print table names with dimensions.
        
        Returns
        -------
        list or None
            Table names if collection=True, otherwise None
        """
        if collection:
            return list(self._cache.keys())
        
        # Print in SQLite-compatible format
        for name, table in self._cache.items():
            df = pd.DataFrame(table)
            print(f"Table: {name}")
            print(f"  - num of columns: {len(df.columns)}")
            print(f"  - num of rows: {len(df)}")
            print()
    
    
    def summary(self, table_name=None):
        """
        Returns detailed column-level statistics for tables.
        
        Parameters
        ----------
        table_name : str, optional
            If provided, returns summary for that table.
            Must be 'datasets', 'resources', or 'tags'.
        
        Returns
        -------
        pandas.DataFrame or list
            - If table_name specified: single DataFrame
            - If table_name=None: [table_names, df1, df2, ...]
        
        Notes
        -----
        - For OBJECT columns: min/max are lexicographic (alphabetical) for short text
        - Skips min/max for: long text (>80 chars), URLs, metadata, complex values
        - Numeric columns get full statistics: min, max, avg, std_dev
        """
        def is_complex_value(value):
            """Check if value is a complex type (dict, list, etc.)"""
            return isinstance(value, (dict, list, tuple, set))
        
        def is_url_or_metadata_column(column):
            """Check if column contains URLs or metadata that shouldn't have min/max"""
            return column.lower() in {
                "raw_metadata", "landing_page", "metadata_url", 
                "download_url", "url", "href", "link", "raw_dataset"
            }
        
        def is_long_text_series(series):
            """Check if series contains long text (> 80 chars)"""
            non_null = series.dropna()
            if non_null.empty:
                return False
            string_series = non_null.astype(str)
            return string_series.str.len().max() > 80
        
        def safe_to_python(value):
            """Convert pandas/numpy types to Python native types, NaN to None"""
            if pd.isna(value):
                return None
            if isinstance(value, (np.integer, np.floating)):
                return value.item()
            return value
        
        def summarize_dataframe(df):
            """Generate column-level statistics for a DataFrame"""
            rows = []
            
            for column in df.columns:
                original_series = df[column]
                non_null = original_series.dropna()
                
                # Check if column has complex values
                has_complex_values = (
                    non_null.apply(is_complex_value).any()
                    if not non_null.empty
                    else False
                )
                
                # Convert complex values to strings for counting
                safe_series = non_null.astype(str) if has_complex_values else non_null
                
                pandas_dtype = str(original_series.dtype).lower()
                
                if 'int' in pandas_dtype:
                    dtype = 'INTEGER'
                elif 'float' in pandas_dtype:
                    dtype = 'REAL'
                elif pandas_dtype == 'bool':
                    dtype = 'BOOLEAN'
                elif pandas_dtype == 'datetime64[ns]':
                    dtype = 'DATETIME'
                elif pandas_dtype == 'object':
                    non_null = original_series.dropna()
                    if non_null.empty or all(isinstance(x, str) for x in non_null):
                        dtype = 'TEXT'
                    else:
                        dtype = 'OBJECT'
                else:
                    dtype = 'OBJECT'
                
                unique = int(safe_series.nunique()) if not safe_series.empty else 0
        
                row = {
                    "column": column,
                    "type": dtype,
                    "unique": unique,
                    "min": None,
                    "max": None,
                    "avg": None,
                    "std_dev": None,
                }
                
                # Try numeric stats first
                numeric_series = pd.to_numeric(non_null, errors="coerce").dropna()
                
                if not non_null.empty and len(numeric_series) == len(non_null):
                    # Fully numeric column
                    row["min"] = safe_to_python(numeric_series.min())
                    row["max"] = safe_to_python(numeric_series.max())
                    row["avg"] = safe_to_python(numeric_series.mean())
                    row["std_dev"] = safe_to_python(numeric_series.std())
                
                elif (
                    not non_null.empty
                    and not has_complex_values
                    and not is_url_or_metadata_column(column)
                    and not is_long_text_series(non_null)
                ):
                    # Short text column - show min/max (lexicographic)
                    try:
                        row["min"] = safe_to_python(non_null.min())
                        row["max"] = safe_to_python(non_null.max())
                    except TypeError:
                        row["min"] = None
                        row["max"] = None
                
                rows.append(row)
            
            summary_df = pd.DataFrame(
                rows,
                columns=[
                    "column",
                    "type",
                    "unique",
                    "min",
                    "max",
                    "avg",
                    "std_dev",
                ],
            )
            
            # Replace NaN with None for cleaner output
            summary_df = summary_df.replace({np.nan: None})
            
            return summary_df
        
        # Check if backend is loaded
        if not self._loaded:
            if table_name:
                # For single table, return empty DataFrame
                return pd.DataFrame()
            else:
                # For all tables, return list format
                return [[], pd.DataFrame()]
        
        # Single table summary
        if table_name:
            if table_name not in self._cache:
                raise ValueError(
                    f"Table '{table_name}' not found. "
                    f"Available tables: {list(self._cache.keys())}"
                )
            
            table = self._cache.get(table_name)
            
            if not table:
                raise ValueError(f"Table '{table_name}' is empty")
            
            df = pd.DataFrame(table)
            df = df.infer_objects()
            summary_df = summarize_dataframe(df)
            
            return summary_df
        
        # Multiple tables summary
        table_names = []
        summary_dfs = []
        
        for name, table in self._cache.items():
            if not table:
                continue
                
            df = pd.DataFrame(table)
            df = df.infer_objects()
            summary_df = summarize_dataframe(df)
            
            table_names.append(name)
            summary_dfs.append(summary_df)
        
        return [table_names] + summary_dfs
    

    def display(self, table_name, num_rows=25, display_cols=None):
        """
        Displays rows from a specified table.

        By default, shows ALL columns (including raw_* columns) with FULL content.
        You can optionally specify a subset of columns to display.

        Parameters
        ----------
        `table_name` : str
            Name of the table to display
        `num_rows` : int, default 25
            Number of rows to display. Set to None to show all rows.
        `display_cols` : list of str, optional
            Specific columns to display. If None, shows all columns.

        Returns
        -------
        None
            Prints formatted table to console
        """
        if not self._loaded:
            raise RuntimeError("No data loaded. Cannot display empty backend.")
        
        # Validate table_name type
        if not isinstance(table_name, str):
            raise TypeError("display() ERROR: Input 'table_name' must be a string")
        
        # Validate display_cols type - allow None or list
        if display_cols is not None and not isinstance(display_cols, list):
            raise TypeError("display() ERROR: Input 'display_cols' must be a list of column names or None")
        
        # If display_cols is a list, validate it contains strings
        if isinstance(display_cols, list) and not all(isinstance(col, str) for col in display_cols):
            raise TypeError("display() ERROR: All elements in 'display_cols' must be strings")
        
        # Validate num_rows type
        if num_rows is not None and not isinstance(num_rows, int):
            raise TypeError("display() ERROR: Input 'num_rows' must be an integer or None")
        
        if num_rows is not None and num_rows <= 0:
            raise ValueError("display() ERROR: Input 'num_rows' must be positive")
        
        # Direct lookup 
        if table_name not in self._cache:
            raise ValueError(
                f"Table '{table_name}' not found. "
                f"Available tables: {list(self._cache.keys())}"
            )

        table = self._cache.get(table_name)

        if not table:
            raise ValueError(f"Table '{table_name}' is empty")

        df = pd.DataFrame(table)

        # Determine which columns to display
        if display_cols:
            # User specified exact columns
            missing_cols = set(display_cols) - set(df.columns)
            if missing_cols:
                raise ValueError(
                    f"Columns not found in '{table_name}': {missing_cols}\n"
                    f"Available columns: {list(df.columns)}"
                )
            cols_to_show = display_cols
        else:
            # Show ALL columns by default (including raw_* columns)
            cols_to_show = df.columns.tolist()

        df = df[cols_to_show]

        # Limit rows
        total_rows = len(df)
        display_df = df.head(num_rows) if num_rows else df

        # Print header
        print(f"\nTable: {table_name}")
        
        # Display with no limits
        with pd.option_context('display.max_rows', None,
                            'display.max_columns', None,
                            'display.width', None,
                            'display.max_colwidth', None):
            print(display_df.to_string(index=False))
        
        # Print row count info
        if num_rows and total_rows > num_rows:
            print(f"\n... showing {num_rows} of {total_rows} rows")
        
        print()


    def notebook(self, **kwargs):
        """
        Notebook generation not supported for NDP backend.
        """
        raise NotImplementedError("Notebook generation not supported for NDP backend")


    # ----------------------------------------------------------------------
    # Lifecycle
    # ----------------------------------------------------------------------
    def close(self):
        """
        Resets backend state and clears all cached data.
        """

        self._cache = OrderedDict()
        self._dataset_id_map = {}
        self._dataset_title_map = {}
        self._loaded = False


    # ----------------------------------------------------------------------
    # Abstract Methods
    # ----------------------------------------------------------------------
    def ingest_artifacts(self, artifacts, **kwargs) -> None:
        """
        Ingest not supported for NDP backend (read-only).

        Parameters
        ----------
        `artifacts` : any
            Artifacts to ingest (unused)
        `**kwargs` : dict
            Additional keyword arguments (unused)

        Returns
        -------
        None

        Raises
        ------
        NotImplementedError
            Always raised as NDP backend is read-only
        """
        raise NotImplementedError("NDP backend is read-only")
    
