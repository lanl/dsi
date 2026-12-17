from dsi.core import Terminal #, Sync
from collections import OrderedDict
import numpy as np
import pandas as pd
import os
import logging
import importlib.util
from contextlib import redirect_stdout
import io
import ast
import inspect
import re
from concurrent.futures import ThreadPoolExecutor

import warnings

warnings.filterwarnings("ignore", category=FutureWarning)
from urllib3.exceptions import InsecureRequestWarning
warnings.filterwarnings("ignore", category=InsecureRequestWarning)

logger = logging.getLogger(__name__)

TEMP_DB = ".temp_dsi.db"
BACKEND_EXTENSIONS = {"sqlite": (".db", ".sqlite", ".sqlite3"), "duckdb": (".db", ".duckdb")}
WEBSERVER_BACKENDS = {
    "NDP":      "Read-only data catalog backend for discovering and querying NDP (CKAN-based) open data resources.",
    "OSTI":     "Read-only data catalog backend for discovering and querying OSTI (REST-based) open data resources.",
    "RCSBPDB":  "Read-only metadata backend for discovering and querying RCSBPDB/RCSB structure metadata.",
    "Denodo":   "Read-only metadata backend for discovering and querying Denodo Data Catalog views.",
    "Oceans11": "Read-only data catalog backend for discovering and querying Oceans11 (DSI-based) open data resources.",
    "Zenodo":   "Read-only metadata backend for discovering and querying public Zenodo records.",
}
DATA_SOURCE_KWARGS = {"filename", "filenames", "folder_path", "git_repo_path", "collection"}
READER_ALIASES = {
    "dublincoredatacard": "DublinCore_Datacard",
    "schemaorgdatacard":  "Schema_Org_Datacard",
    "googledatacard":     "Google_Datacard",
    "genesisdatacard":    "Genesis_Datacard",
}
EMPTY_INPUT_READERS = {"hostname", "systemkernel"}
NOT_FILE_READERS = {"schema", "dictionary", "dataframe"}

class DSI:
    '''
    A user-facing interface for DSI's Core middleware.

    The DSI Class abstracts Core.Terminal for managing metadata and Core.Sync for data management and movement.
    '''

    def __init__(self, filename = TEMP_DB, backend_name = "Sqlite", **kwargs):
        """
        Initializes DSI by activating a backend for data operations; default is a Sqlite backend for temporary data analysis.
        If users specify `filename`, data is saved to a permanent backend file.

        `filename` : str, optional, default is ".temp_dsi.db"
            If not specified, a temporary, hidden backend file is created for users to analyze their data.
            If specified and backend file already exists, it is activated for a user to explore its data.
            If specified and backend file does not exist, a file with this name is created.
            
            Accepted file extensions for DSI-compatible backends:
                - If backend_name = "Sqlite" → .db, .sqlite, .sqlite3
                - If backend_name = "DuckDB" → .duckdb, .db
                - If backend_name = "NDP" → No filename input (read-only backend)
                - If backend_name = "OSTI" → No filename input (read-only backend)
                - If backend_name = "RCSBPDB" → No filename input (read-only backend)
                - If backend_name = "Oceans11" → No filename input (read-only backend)
                - If backend_name = "Zenodo" → No filename input (read-only backend)
                - If backend_name = "Denodo" → No filename input (read-only backend)

        `backend_name` : str, optional, default is "Sqlite".
            Name of the backend to activate.

            If using a DSI-supported backend, must be either "Sqlite", "DuckDB", "NDP", "OSTI", "Oceans11", "Zenodo", "Denodo" or "RCSBPDB".

            If using an external backend, provide the relative path to the Python module with the backend.
        """
        self.t = Terminal(debug = 0, runTable=False)
        self.t.user_wrapper = True
        self.schema_read = False
        self.schema_tables = set()
        self.loaded_tables = set()
        self.vcs = None

        self.silence_messages = kwargs.pop('silence_messages', False)

        if backend_name.endswith(".py"):
            if not os.path.exists(backend_name):
                raise RuntimeError("DSI() ERROR: `backend_name` must be a valid filepath to the custom backend. Please check again.")

            try:
                with open(backend_name, "r", encoding="utf-8") as f:
                    parsed_data = ast.parse(f.read(), filename=backend_name)
            except Exception as e:
                raise RuntimeError("DSI() ERROR: Could not read the Python file with the external backend.") from e

            # the backend is the class that declares `read_only`
            class_name = next((node.name for node in parsed_data.body if isinstance(node, ast.ClassDef) and
                               any(isinstance(item, ast.Assign) and 
                                   any(isinstance(t, ast.Name) and t.id == "read_only" for t in item.targets)
                                for item in node.body)), None)
            if class_name is None:
                raise RuntimeError("DSI() ERROR: The external backend must be a class that defines `read_only = True/False`")

            try:
                self.t.add_external_python_module('backend', class_name, backend_name)
                backend_class = self.t._get_class('backend', class_name)
            except Exception as e:
                self.t._prefix_error(e, 'DSI() ERROR')
                raise
            if not isinstance(backend_class.read_only, bool):
                raise RuntimeError("DSI() ERROR: `read_only` in the external backend must be True or False.")
            self.read_only_flag = backend_class.read_only
            self.database_name = None if self.read_only_flag or filename == TEMP_DB else filename

            params = inspect.signature(backend_class).parameters
            load_kwargs = {p: filename for p in params if any(h in p.lower() for h in ("file", "folder", "path"))}
            clash = set(load_kwargs) & set(kwargs)
            if clash:
                raise ValueError(f"DSI() ERROR: Use the 'filename' argument instead of passing {', '.join(sorted(clash))}")
            backend_name = class_name
        else:
            if backend_name.lower() not in self.t.module_collection['backend']:
                raise RuntimeError("Please check the 'backend_name' argument as it is not supported by DSI.\n"
                                    f"Supported backends are: {', '.join(self.t.module_collection['backend'])}") from None
            if backend_name.lower() in {"gufi", "hpss", "sqlalchemy"}:
                raise RuntimeError("This backend cannot be loaded through DSI() as it is non-standard")
            try:
                backend_class = self.t._get_class('backend', backend_name)
            except ImportError:
                raise RuntimeError(f"The {backend_name} backend needs an optional package. "
                                   "Please install requirements.heavy.txt") from None

            backend_name = backend_class.__name__
            self.read_only_flag = backend_class.read_only
            
            # Handle read-only backends (currently only Webserver backends)
            if self.read_only_flag:
                self.database_name = None
                load_kwargs = {'params': kwargs.pop('params', {})}

            # Handle file-based backends (Sqlite, DuckDB)
            else:
                directory = os.path.dirname(filename) or "."
                if not os.path.isdir(directory):
                    raise RuntimeError(f"DSI() ERROR: The directory '{directory}' does not exist. Please create it or choose another path.")
                if not self.t.can_create_file_here(directory):
                    raise RuntimeError("DSI() ERROR: Cannot initialize DSI due to write permissions in this directory. Please try elsewhere.")

                if filename != TEMP_DB and backend_name.lower() in BACKEND_EXTENSIONS:
                    if os.path.splitext(filename)[1].lower() not in BACKEND_EXTENSIONS[backend_name.lower()]:
                        filename += ".db"

                if filename == TEMP_DB and os.path.exists(filename):
                    os.remove(filename)

                elif os.path.exists(filename) and os.path.getsize(filename) > 0:
                    backend_name = self.t.identify_backend(filename)
                    if backend_name is None:
                        raise RuntimeError(f"DSI() ERROR: Cannot initialize DSI with the file: {filename}. It is not a valid DSI backend.")
                self.database_name = filename
                load_kwargs = {'filename': filename}

        try:
            self.t.load_backend(backend_name, **load_kwargs, **kwargs)
        except Exception as e:
            self.t._prefix_error(e, 'DSI() ERROR')
            raise
        self.main_backend_obj = self.t.loaded_backend

        if self.read_only_flag:
            msg = f"Created an instance of DSI with the {backend_name} read-only backend"
        elif filename != TEMP_DB:
            msg = f"Created an instance of DSI with the {backend_name} backend: {filename if self.database_name else ''}"
        else:
            msg = "Created an instance of DSI"
        logger.log(logging.INFO, msg) if self.silence_messages else print(msg)



    def list_backends(self):
        """
        Prints a list of valid backends that can be used in the `backend_name` argument in `DSI()`
        """
        print("\nValid Backends for `backend_name` in DSI():\n" + "-" * 40)
        print("Sqlite : Lightweight, file-based SQL backend. Default backend used by DSI API.")
        if importlib.util.find_spec("duckdb") is not None:
            print("DuckDB : In-process SQL backend optimized for fast analytics on large datasets.")

        def probe(name):
            try:
                backend_class = self.t._get_class('backend', name)   # module imported here, not at DSI()
                return self.t.valid_backend(backend_class(only_validate=True))
            except Exception:   # missing optional package, bad config, network error
                return False

        with ThreadPoolExecutor(max_workers=len(WEBSERVER_BACKENDS)) as pool:
            reachable = dict(zip(WEBSERVER_BACKENDS, pool.map(probe, WEBSERVER_BACKENDS)))
        
        for name, description in WEBSERVER_BACKENDS.items():
            if reachable[name]:
                print(f"{name} : {description}")
        print()



    def schema(self, filename = None):
        """
        Either loads a relational database schema into DSI with a specified `filename` OR returns this database's structural schema.

        `filename` : str, optional
            Path to a JSON file describing the relationships of the tables in a database.
            The schema should follow the format described in :ref:`user_schema_example_label`
        
        `return` : If filename = None, returns the structural schema of this backend - table/col names and their units.
        **If loading a relational schema, this function must be called before reading in any associated data files**
        """
        if filename:
            if self.read_only_flag:
                backend_name = self.main_backend_obj.__class__.__name__
                raise RuntimeError(f"schema() ERROR: {backend_name} is a read-only backend. A relational schema cannot be added.")
            
            if not os.path.exists(filename):
                raise RuntimeError("schema() ERROR: Input schema file must have a valid filepath. Please check again.")
            if self.schema_read:
                raise RuntimeError("schema() ERROR: There is already a complex schema in memory. First load all its associated files.")

            try:
                self.t.load_reader('Schema', filename=filename)
            except Exception as e:
                self.t._prefix_error(e, 'schema() ERROR')
                raise

            relations = self.t.active_metadata["dsi_relations"]
            pk_tables = {t[0] for t in relations["primary_key"]}
            fk_tables = {t[0] for t in relations["foreign_key"] if t[0] is not None}
            all_schema_tables = pk_tables.union(fk_tables)
            if not all_schema_tables:
                self._discard_pending()
                raise ValueError(f"schema() ERROR: {filename} does not define any primary or foreign key relations.")

            existing = set(self.list(True)) if self.t.valid_backend(self.main_backend_obj) else set()
            if {name.replace(' ', '_').replace('-', '_') for name in all_schema_tables} <= existing:
                try:
                    self.t.ingest()
                except Exception as e:
                    self._discard_pending()
                    self.t._prefix_error(e, 'schema() ERROR')
                    raise
                self._discard_pending()
            else:
                self.schema_read = True
                self.schema_tables = {t for t in all_schema_tables if t.replace(' ', '_').replace('-', '_') not in existing}

            msg = f"Successfully loaded the schema file: {filename}"
            logger.log(logging.INFO, msg) if self.silence_messages else print(msg)
        else:
            return self.t.get_schema()



    def list_readers(self):
        """
        Prints a list of valid readers that can be used in the `reader_name` argument in `read()`
        """
        print("\nValid Readers for `reader_name` in read():\n" + "-"*50)
        print("Collection           : Loads data from a dictionary or pandas DataFrame. For multiple tables, each table must be a nested dictionary.")
        print("CSV                  : Loads data from CSV files (one table per call)")
        print("Parquet              : Loads data from Parquet - a columnar storage format for Apache Hadoop (one table per call)")
        print("YAML                 : Loads data from standard YAML files that contain one table per file")
        print("YAML1                : Loads data from YAML files of a certain structure")
        print("TOML                 : Loads data from standard TOML files that can have one or multiple tables per file")
        print("TOML1                : Loads data from TOML files of a certain structure")
        print("JSON                 : Loads single-table data from JSON files")
        print("VTK                  : Loads metadata from VTK/VTI/VTM files")
        print("Ensemble             : Loads a CSV file where each row is a simulation run; creates a simulation table")
        print("Cloverleaf           : Loads data from a directory with subfolders for each simulation run's input and output data")
        print("Bueno                : Loads performance data from Bueno (github.com/lanl/bueno) (.data text file format)")
        print("DublinCoreDatacard   : Loads dataset metadata adhering to the Dublin Core format (XML)")
        print("SchemaOrgDatacard    : Loads dataset metadata adhering to schema.org (JSON)")
        print("GoogleDatacard       : Loads dataset metadata adhering to the Google Data Cards Playbook (YAML)")
        print("GenesisDatacard      : Loads dataset metadata for Genesis data standard (Markdown with YAML frontmatter)")
        print()



    def _discard_pending(self):
        """Drop everything read but not yet ingested, including a pending complex schema."""
        self.t.active_metadata = OrderedDict()
        self.schema_read = False
        self.schema_tables = set()
        self.loaded_tables = set()



    def _register_custom_plugin(self, mod_type, path, method, source, table_name, kwargs):
        """
        Register the custom Reader/Writer class in the Python file `path` and return (class_name, init_kwargs).

        `mod_type` : 'reader' or 'writer'
        `path` : path to the Python file with the custom class
        `method` : the method the class must define besides __init__ ('add_rows' for readers, 'get_rows' for writers)
        `source` : value passed to any __init__ parameter whose name contains file/folder/path
        `table_name` : value passed to any __init__ parameter whose name contains table
        `kwargs` : the user's extra kwargs, checked for clashes with the filled-in parameters
        """
        label = "read()" if mod_type == "reader" else "write()"
        kind = mod_type.capitalize()

        if not os.path.exists(path):
            raise RuntimeError(f"{label} ERROR: `{mod_type}_name` must be a valid filepath to the custom {kind}. Please check again.")
        try:
            with open(path, "r", encoding="utf-8") as f:
                parsed_data = ast.parse(f.read(), filename=path)
        except Exception as e:
            raise RuntimeError(f"{label} ERROR: Could not read the Python file with the custom {kind}.") from e

        class_name = None
        init_params = []
        for node in parsed_data.body:
            if isinstance(node, ast.ClassDef):
                functions = {item.name: item.args for item in node.body if isinstance(item, ast.FunctionDef)}
                if "__init__" in functions and method in functions:
                    class_name = node.name
                    init_args = functions["__init__"]
                    init_params = [a.arg for a in init_args.args if a.arg != "self"] + [a.arg for a in init_args.kwonlyargs]
                    break
        if class_name is None:
            raise RuntimeError(f"{label} ERROR: The custom {kind} must be a class with __init__() and {method}() methods.")

        init_kwargs = {}
        for param in init_params:
            if any(h in param.lower() for h in ("file", "folder", "path")):
                init_kwargs[param] = source
            elif "table" in param.lower():
                init_kwargs[param] = table_name

        clash = set(init_kwargs) & set(kwargs)
        if clash:
            raise ValueError(f"{label} ERROR: Use the default arguments instead of passing {', '.join(sorted(clash))} for this custom {kind}")

        try:
            self.t.add_external_python_module(mod_type, class_name, path)
        except Exception as e:
            self.t._prefix_error(e, f'{label} ERROR')
            raise
        return class_name, init_kwargs



    # in future release, make data_sources and reader_name mandatory again
    def read(self, data_sources: str | list[str] | dict | pd.DataFrame | None = None, reader_name: str | None = None, table_name = None, **kwargs):
        """
        Loads data into DSI using the specified parameter `reader_name`

        `data_sources` : str, list of str, or data object (dict or pandas DataFrame)
            File path(s) to the data, or an in-memory data object.

            The expected input type depends on the selected `reader_name` (if a DSI-supported Reader):
                - "Collection"           → python dictionary, OrderedDict, or pandas DataFrame
                - "CSV"                  → .csv
                - "Parquet"              → .pq
                - "YAML"                 → .yaml or .yml
                - "YAML1"                → .yaml or .yml
                - "TOML"                 → .toml
                - "TOML1"                → .toml
                - "JSON"                 → .json
                - "VTK"                  → .vtk or .vti or .vtm
                - "Ensemble"             → .csv
                - "Cloverleaf"           → /path/to/data/directory/
                - "Bueno"                → .data
                - "DublinCoreDatacard"   → .xml
                - "SchemaOrgDatacard"    → .json
                - "GoogleDatacard"       → .yaml or .yml
                - "GenesisDatacard"      → .md

        `reader_name` : str
            Name of the DSI Reader to use for loading the data. 

            If using a DSI-supported Reader, this should be one of the reader_names from `list_readers()`.

            If using a custom Reader, provide the relative file path to the Python script with the Reader.  
            For guidance on creating a DSI-compatible Reader, view :ref:`custom_reader`.

        `table_name` : str, optional
            Name to assign to the loaded table.

            Required when using the `Collection` reader to load a dictionary or pandas DataFrame representing only one table.
            
            Recommended when the input file contains a single table for the `CSV`, `Parquet`, `JSON`, `VTK`, or `Ensemble` reader.
        """
        if self.read_only_flag:
            backend_name = self.main_backend_obj.__class__.__name__
            raise RuntimeError(f"read() ERROR: {backend_name} is a read-only backend. Data cannot be ingested.")
        if not reader_name:
            raise RuntimeError("read() ERROR: 'reader_name' is required. View eligible readers with `list_readers()`")

        bad_kwargs = DATA_SOURCE_KWARGS.intersection(kwargs)
        if bad_kwargs:
            raise ValueError("read() ERROR: Use the 'data_sources' argument to pass in an input file/folder/data object")

        if reader_name.endswith(".py"):
            class_name, init_kwargs = self._register_custom_plugin('reader', reader_name, "add_rows", data_sources, table_name, kwargs)
            try:
                self.t.load_reader(class_name, **init_kwargs, **kwargs)
            except Exception as e:
                self.t._prefix_error(e, 'read() ERROR')
                raise

        else:
            paths = [data_sources] if isinstance(data_sources, str) else data_sources if isinstance(data_sources, list) else []
            if not all(os.path.exists(p) for p in paths):
                raise RuntimeError("read() ERROR: All input files must have a valid filepath. Please check again.")

            key = reader_name.lower()
            if key != "collection" and READER_ALIASES.get(key, key).lower() not in self.t.module_collection['reader']:
                raise RuntimeError("read() ERROR: Please check your 'reader_name' argument as it does not exist in DSI\n"
                                    "     View eligible readers in the output of `list_readers()`")
            try:
                if key == "collection":
                    if isinstance(data_sources, dict):
                        self.t.load_reader('Dictionary', collection=data_sources, table_name=table_name, **kwargs)
                        data_sources = "the Ordered Dict" if isinstance(data_sources, OrderedDict) else "the dictionary"
                    elif isinstance(data_sources, pd.DataFrame):
                        self.t.load_reader('Dataframe', collection=data_sources, table_name=table_name, **kwargs)
                        data_sources = "the pandas DataFrame"
                    else:
                        raise TypeError("Input object for the 'Collection' reader must be a dictionary or pandas DataFrame")
                elif key in EMPTY_INPUT_READERS:
                    self.t.load_reader(key, **kwargs)
                elif key == "cloverleaf":
                    self.t.load_reader('Cloverleaf', folder_path=data_sources, **kwargs)
                elif key == "gitinfo":
                    extra = {'git_repo_path': data_sources} if data_sources is not None else {}
                    self.t.load_reader('GitInfo', **extra, **kwargs)
                elif key in NOT_FILE_READERS:
                    raise RuntimeError(f"'{reader_name}' cannot be used in read(). View eligible readers with `list_readers()`")
                else:
                    self.t.load_reader(READER_ALIASES.get(key, reader_name),
                                       filenames=data_sources, table_name=table_name, **kwargs)
            except Exception as e:              
                self.t._prefix_error(e, 'read() ERROR')
                raise

        table_keys = [k for k in self.t.new_tables if k not in ("dsi_relations", "dsi_units")]
        if self.schema_read:
            overlap_tables = self.schema_tables & set(table_keys)
            if not overlap_tables: # at least one table from schema in the first read()
                for t in table_keys: # drop only this read's tables, keep the schema
                    self.t.active_metadata.pop(t, None)
                raise RuntimeError("read() ERROR: Users must load all associated data for a schema after loading a complex schema.")
            self.loaded_tables.update(overlap_tables)

        if not self.schema_read or self.loaded_tables == self.schema_tables:
            try:
                self.t.ingest()
            except Exception as e:
                self._discard_pending()
                self.t._prefix_error(e, 'read() ERROR')
                raise
            self._discard_pending()

        # source = data_sources if isinstance(data_sources, (str, list)) else reader_name
        # msg = f"Loaded {source} into the tables: {', '.join(table_keys) or 'dsi_units'}"
        # if len(table_keys) == 1:
        #     msg = msg.replace("the tables:", "the table:")
        # if self.schema_read:
        #     remaining = self.schema_tables - self.loaded_tables
        #     msg += f". Waiting on schema tables before ingesting: {', '.join(sorted(remaining))}"
        # logger.log(logging.INFO, msg) if self.silence_messages else print(msg)



    def query(self, statement, collection = False, update = False, **kwargs):
        """
        Executes a SQL query on the active backend.

        `statement` : str
            A SQL query to execute. Only `SELECT` and `PRAGMA` statements are allowed.

        `collection` : bool, optional, default False.
            If True, returns the result as a pandas DataFrame or python dictionary.
            
            If False (default), prints the result.

        `update` : bool, optional, default False.
            If True, includes a 'dsi_table_name' column required for ``dsi.update()``. 

            If False (default), return object does not include this column.

        `return`: If the `statement` is incorrectly formatted, then nothing is returned or printed
        """
        if self.schema_read:
            raise RuntimeError("query() ERROR: Cannot query() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("query() ERROR: Cannot query() on an empty backend. Please ensure there is data in it.")
        if self.read_only_flag and update:
            backend_name = self.main_backend_obj.__class__.__name__
            raise RuntimeError(f"query() ERROR: {backend_name} is a read-only backend. Data cannot be updated.")

        try:
            f = io.StringIO()
            with redirect_stdout(f):
                query_data = self.t.query(query=statement, **kwargs)
            output = f.getvalue()
        except Exception as e:
            self.t._prefix_error(e, 'query() ERROR')
            raise

        # this is warning output check
        warned = bool(output) and "WARNING" in output
        if warned:
            msg = "\n" + output[output.find("WARNING"):].replace("database", "backend")
            logger.log(logging.INFO, msg) if self.silence_messages else print(msg)

        # None = UPDATE/ALTER ran, or the backend found nothing; empty = no rows matched
        if query_data is None or len(query_data) == 0:
            if not warned:
                msg = "Query executed." if query_data is None else f"WARNING: The query '{statement}' returned no data."
                logger.info(msg) if self.silence_messages else print(msg)
            return query_data if isinstance(query_data, pd.DataFrame) else None

        # query_artifacts --> whether sql or dictionary input, both return a df
        if isinstance(query_data, pd.DataFrame):
            if not collection:
                print(f"Printing the result of the query: {statement}")
                clean_rows = query_data.astype(object).where(query_data.notna(), None).values.tolist()
                self.t.table_print_helper(query_data.columns.tolist(), clean_rows, len(clean_rows))
                print()
            else:
                if update:
                    table_name = query_data.attrs.get("table_name")
                    if table_name is None:
                        raise RuntimeError("query() ERROR: This backend does not support update=True")
                    query_data.insert(0, "dsi_table_name", table_name)
                    msg2 = "Note: Includes 'dsi_table_name' column for dsi.update(); DO NOT modify. Drop if not updating data."
                    logger.log(logging.INFO, msg2) if self.silence_messages else print(msg2)
                return query_data

        # find_cell and find_relation both return a list of ValueObjects
        elif isinstance(query_data, list):
            if query_data[0].type == "relation":
                table_name = None
                output_df = None
                row_list = [f.row_num for f in query_data]
                for val in query_data:
                    if table_name is None:
                        table_name = val.t_name
                        output_df = pd.DataFrame([val.value], columns=val.c_name)
                    else:
                        output_df.loc[len(output_df)] = val.value

                if not collection:
                    print(f'\nTable: {table_name}')
                    if output_df is not None:
                        self.t.table_print_helper(output_df.columns.tolist(), output_df.values.tolist(), output_df.shape[0])
                    print()
                else:
                    if update and output_df is not None:
                        output_df.insert(0, "dsi_row_index", row_list)
                        output_df.insert(0, "dsi_table_name", table_name)
                        first_msg = "Note: Output includes 2 'dsi_' columns required for dsi.update(). DO NOT modify if updating;"
                        msg = first_msg + " keep any extra rows blank. Drop if not updating.\n"
                        logger.log(logging.INFO, msg) if self.silence_messages else print(msg)
                    return output_df

            elif query_data[0].type in ["row", "cell"]:
                if not collection:
                    print()
                    for val in query_data or []:
                        print(f"Table: {val.t_name}")
                        print(f"  - Columns: {val.c_name}")
                        print(f"  - Row Number: {val.row_num}")
                        print(f"  - Data: {val.value}\n")
                else:
                    output_dict = {}
                    for val in query_data or []:
                        if val.t_name not in output_dict:
                            output_dict[val.t_name] = pd.DataFrame([val.value], columns=val.c_name)
                        else:
                            output_dict[val.t_name].loc[len(output_dict[val.t_name])] = val.value
                    
                    return list(output_dict.values())

            # should realistically never run
            else:
                raise ValueError("query() ERROR: Query returns incorrect DSI type")
        else:
            raise TypeError(f"query() ERROR: Backend returned an unsupported type: {type(query_data)}")



    def get_table(self, table_name, collection = False, update = False):
        """
        Retrieves all data from a specified table without requiring knowledge of the active backend's query language.
        
        This method offers a simplified alternative to `query()` for retrieving a full table data without using SQL.

        `table_name` : str
            Name of the table from which all data will be retrieved.

        `collection` : bool, optional, default False.
            If True, returns the result as a pandas DataFrame.
            
            If False (default), prints the result.
        
        `update` : bool, optional, default False.
            If True, includes a 'dsi_table_name' column required for ``dsi.update()``. 

            If False (default), return object does not include this column.
        
        `return`: If `table_name` does not exist in the backend, then nothing is returned or printed
        """
        if self.schema_read:
            raise RuntimeError("get_table() ERROR: Cannot get a table of data until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("get_table() ERROR: Cannot get a table of data from an empty backend. Please ensure there is data in it.")
        if self.read_only_flag and update:
            backend_name = self.main_backend_obj.__class__.__name__
            raise RuntimeError(f"get_table() ERROR: {backend_name} is a read-only backend. Data cannot be updated.")
        
        try:
            f = io.StringIO()
            with redirect_stdout(f):
                df = self.t.get_table(table_name)
            output = f.getvalue()
        except Exception as e:
            self.t._prefix_error(e, 'get_table() ERROR')
            raise

        if df.empty:
            logger.log(logging.INFO, output) if self.silence_messages else print(output.rstrip("\n"))
            return df
        if not collection:
            print(f"Printing all data from the table: {table_name}")
            clean_rows = df.astype(object).where(df.notna(), None).values.tolist()
            self.t.table_print_helper(df.columns.tolist(), clean_rows, len(clean_rows))
            print()
        else:
            if update:
                df.insert(0, "dsi_table_name", table_name)
                msg2 = "Note: Includes 'dsi_table_name' column for dsi.update(); DO NOT modify. Drop if not updating data."
                logger.log(logging.INFO, msg2) if self.silence_messages else print(msg2)
            return df



    # DEPRECATED SOON
    def find(self, query, collection = False, update = False):
        """
        Finds all rows in the table where a column-level condition (e.g., "age > 4") is satisfied.

        `query` : str
            A column-level condition that must be in the format of a [column name] [operator] [value]. 
            The value can be a string or number. Valid operators as example queries:
            
            - age > 4 
            - age < 4 
            - age >= 4 
            - age <= 4 
            - age = 4 
            - age == 4
            - age ~ 4    --> column age contains the number 4
            - age ~~ 4   --> column age contains the number 4
            - age != 4 
            - age (4, 8) --> all values in 'age' between 4 and 8 (inclusive)

        `collection` : bool, optional, default False.
            If True, returns a pandas DataFrame representing a subset of table rows that satisfy the `query`.
            
            If False (default), prints the result.

        `update` : bool, optional, default False.
            If True, includes 'dsi_table_name' and 'dsi_row_index' columns required for ``dsi.update()``.

            If False (default), return object does not include these columns.

        `return` : If there are no matches found, then nothing is returned or printed
        """
        if self.schema_read:
            raise RuntimeError("ERROR: Cannot find() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("ERROR: Cannot find() on an empty backend. Please ensure there is data in it.")
        if self.read_only_flag and collection and update:
            print("find() WARNING: The returned collection object will include extra DSI metadata columns")
        
        query = query.replace("\\'", "'") if isinstance(query, str) and "\\'" in query else query
        query = query.replace('\\"', '"') if isinstance(query, str) and '\\"' in query else query

        return self.query(query, collection, update)

        if not isinstance(query, str):
            raise TypeError("find() ERROR: Input must be a string.")
        operators = ['==', '!=', '>=', '<=', '=', '<', '>', '(', "~", "~~"]
        if not any(op in query for op in operators):
            raise RuntimeError("find() ERROR: Input must contain an operator. Format: [column] [operator] [value]")
        
        msg = f"Finding all rows where '{query}' in the active backend"
        logger.log(logging.INFO, msg) if self.silence_messages else print(msg)

        output = None
        try:
            f = io.StringIO()
            with redirect_stdout(f):
                find_data = self.t.find_relation(query)
            output = f.getvalue()
        except Exception as e:
            if e.args:
                e.args = (f'find() ERROR: {str(e.args[0]).replace("query_object", "query")}',) + e.args[1:]
            raise 
        
        if output and "WARNING" in output:
            warn_msg = output[output.find("WARNING"):]
            if "artifact_handler" in warn_msg:
                lines = warn_msg.splitlines()
                start = lines[1].find('`')
                between = lines[1][start + 1 : lines[1].find('`', start + 1)]
                lines[1] = lines[1].replace(between, "dsi.query()")
                lines[2] = lines[2].replace(lines[2][lines[2].find('artifact'):-1], "query()")
                warn_msg = '\n'.join(lines)
            elif "Could not find" in warn_msg:
                ending_ind = warn_msg.find("in this database")
                warn_msg = warn_msg[:40] + query + warn_msg[ending_ind-2:]
            print("\n"+warn_msg.replace("database", "backend"))
            return None

        table_name = None
        output_df = None
        row_list = [f.row_num for f in find_data]
        for val in find_data:
            if table_name is None:
                table_name = val.t_name
                output_df = pd.DataFrame([val.value], columns=val.c_name)
            else:
                output_df.loc[len(output_df)] = val.value

        if not collection:
            print(f'\nTable: {table_name}')
            if output_df is not None:
                self.t.table_print_helper(output_df.columns.tolist(), output_df.values.tolist(), output_df.shape[0])
            print()
        else:
            if update and output_df is not None:
                output_df.insert(0, "dsi_row_index", row_list)
                output_df.insert(0, "dsi_table_name", table_name)
                first_msg = "Note: Output includes 2 'dsi_' columns required for dsi.update(). DO NOT modify if updating;"
                msg = first_msg + " keep any extra rows blank. Drop if not updating.\n"
                logger.log(logging.INFO, msg) if self.silence_messages else print(msg)
            return output_df


    # DEPRECATED SOON
    def search(self, query, collection = False):
        """
        Finds all rows across all tables in the active backend where `query` can be found.

        `query` : dict OR int, float, or str
            If using default params search, `query` must be a dict. Specifies filtering to retrieve entry-level metadata/data
            Else, `query` is the value to search for in all rows across all tables.

        `collection` : bool, optional, default False. 
            If True and using default params search, returns a pandas DataFrame (or list) representing metadata/data for a specified collection.

            If True and using old value search, returns a list of pandas DataFrames representing a subset of tables where `query` is found.

            If False (default), prints the matches to the console.
        """
        if self.schema_read:
            raise RuntimeError("ERROR: Cannot search() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("ERROR: Cannot search() on an empty backend. Please ensure there is data in it.")
        query = query.replace("\\'", "'") if isinstance(query, str) and "\\'" in query else query
        query = query.replace('\\"', '"') if isinstance(query, str) and '\\"' in query else query

        val = f"'{query}'" if isinstance(query, str) else query
        msg = f"Searching for all instances of {val} in the active backend"
        logger.log(logging.INFO, msg) if self.silence_messages else print(msg)

        return self.query(query, collection)

        fnull = open(os.devnull, 'w')
        try:
            with redirect_stdout(fnull):
                find_cell = self.t.find_cell(query, row=True)
        except Exception as e:
            if e.args:
                e.args = (f'search() ERROR: {str(e.args[0])}',) + e.args[1:]
            raise
        
        if find_cell is None:
            print(f"WARNING: {val} was not found in this backend\n")
            return
        if not collection:
            print()
            for val in find_cell or []:
                print(f"Table: {val.t_name}")
                print(f"  - Columns: {val.c_name}")
                print(f"  - Row Number: {val.row_num}")
                print(f"  - Data: {val.value}\n")
        else:
            # ADD CHECKER IF VALUE OBJECT IS A TABLE THEN JUST MAKE MINI DATAFRAME FOR TABLES AND SIMILARLY FOR COL MATCH
            output_dict = {}
            for val in find_cell or []:
                if val.t_name not in output_dict:
                    output_dict[val.t_name] = pd.DataFrame([val.value], columns=val.c_name)
                else:
                    output_dict[val.t_name].loc[len(output_dict[val.t_name])] = val.value
            
            return list(output_dict.values())



    def update(self, collection, backup = False):
        """
        Updates data in one or more tables in the active backend using the provided input. 
        Intended to be used after modifying the output of `find()`, `search()`, `query()`, or `get_table()`

        `collection` : pandas.DataFrame
            The data used to update a table. 
            DataFrame must include unchanged **`dsi_`** columns from `find()`, `search()`, `query()` or `get_table()` to successfully update.

            - If a `query()` DataFrame is the input, the corresponding table in the backend will be completely overwritten.

        `backup` : bool, optional, default False. 
            If True, creates a backup file for the DSI backend before updating its data.

            If False (default), only updates the data.

        - NOTE: Columns from the original table cannot be deleted during update. Only row edits or column additions are allowed.
        - NOTE: If update() affects a user-defined primary key column, row order may change upon reinsertion.
        """
        if self.read_only_flag:
            backend_name = self.main_backend_obj.__class__.__name__
            raise RuntimeError(f"update() ERROR: {backend_name} is a read-only backend. Data cannot be updated.")
        
        if self.schema_read:
            raise RuntimeError("update() ERROR: Cannot update() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("update() ERROR: Cannot update() an empty backend. Please ensure there is data in it.")

        if not isinstance(collection, pd.DataFrame):
            raise TypeError("update() ERROR: Input must be a single DataFrame from query() or get_table()")
        if 'dsi_table_name' not in collection.columns:
            raise RuntimeError("update() ERROR: The 'dsi_table_name' column was not found. Ensure you set 'update'=True in the function that returned this collection")
        if len(collection) == 0:
            raise RuntimeError("update() ERROR: Cannot overwrite a table without any data.")
        t_col = collection['dsi_table_name']
        if not t_col.map(lambda x: isinstance(x, str)).all():
            raise RuntimeError("update() ERROR: The 'dsi_table_name' column must be all strings. Extra rows must be empty.")
        names = t_col[t_col != ''].unique()
        if len(names) != 1:
            raise RuntimeError("update() ERROR: 'dsi_table_name' column must contain unchanged table name. Extra rows must be empty strings.")

        table_name = names[0]
        if table_name not in self.t.list(True):
            raise RuntimeError(f"update() ERROR: Cannot update the table '{table_name}' as it does not exist in the active backend.")

        if 'dsi_row_index' in collection.columns:
            table_df = collection.copy()

            if any(not (isinstance(row_ind, int) or row_ind == '') for row_ind in table_df['dsi_row_index']):
                raise RuntimeError("update() ERROR: 'dsi_row_index' column must be unchanged row indexes. Extra rows must be empty strings.")
            match = table_df['dsi_row_index'].apply(lambda x: isinstance(x, int)) & (table_df['dsi_table_name'] != table_name)
            empty_match = (table_df['dsi_row_index'] == '') & (table_df['dsi_table_name'] != '')
            if match.any() or empty_match.any():
                raise RuntimeError(f"update() ERROR: Rows in 'dsi_table_name' and 'dsi_row_index' must be '{table_name}' and row index or both be empty.")
            numeric_rows = [int(val) for val in table_df['dsi_row_index'] if val != '']
            if numeric_rows != sorted(numeric_rows) or len(numeric_rows) != len(set(numeric_rows)):
                raise RuntimeError("update() ERROR: 'dsi_row_index' must be unchanged and in increasing order.")

            table_df = table_df.drop(columns=['dsi_table_name', 'dsi_row_index'])

            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                actual_df = self.t.get_table(table_name)
            if actual_df.empty: # dont update if this table doesn't have data
                raise RuntimeError(f"update() ERROR: Cannot update rows of '{table_name}' as it has no data.")

            if any(ind < 1 or ind > len(actual_df) for ind in numeric_rows):
                raise RuntimeError("update() ERROR: 'dsi_row_index' was modified. When adding new rows, values for 'dsi_row_index' must be empty.")

            # currently prevents users from dropping columns from the original table
            if not set(actual_df.columns).issubset(set(table_df.columns)):
                raise RuntimeError(f"update() ERROR: {table_name}'s edited data must contain all columns from the original table")
            new_cols = list(set(table_df.columns) - set(actual_df.columns))
            if new_cols:
                for col in new_cols:
                    actual_df[col] = None
                actual_df = actual_df[table_df.columns]

            for col in actual_df.columns:
                common_dtype = np.result_type(actual_df[col].to_numpy().dtype, table_df[col].to_numpy().dtype)
                actual_df[col] = actual_df[col].astype(common_dtype)
                table_df[col] = table_df[col].astype(common_dtype)

            has_index = (collection['dsi_row_index'] != '').to_numpy()
            id_list = [x - 1 for x in numeric_rows] # row numbers are 1-indexed
            actual_df.loc[id_list] = table_df[has_index].values
            extra_rows = table_df[~has_index]
            if not extra_rows.empty:
                actual_df = pd.concat([actual_df, extra_rows], ignore_index=True)
        else:
            collection = collection.drop(columns='dsi_table_name')
            actual_df = collection.copy()

        try:
            backup_file = self.t.overwrite_table(table_name, actual_df, backup)
        except Exception as e:
            self.t._prefix_error(e, 'update() ERROR')
            raise
        if backup_file:
            msg = f"Created backup '{backup_file}' before updating the data."
            logger.log(logging.INFO, msg) if self.silence_messages else print(msg)



    def process(self, backend_name, filename, **kwargs):
        """
        Process converts the current backend into another format: Sqlite or DuckDB for now

        DSI instance will now use that new backend as the base for all functions. 
        """
        if self.schema_read:
            raise RuntimeError("process() ERROR: Cannot process() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("process() ERROR: Cannot process() data from an empty backend. Please ensure there is data in it.")
        if backend_name.lower() not in BACKEND_EXTENSIONS:
            raise RuntimeError("Please check the 'backend_name' argument as it is not supported by DSI\n"
                               "Eligible backend_names are: Sqlite, DuckDB")
        if os.path.splitext(filename)[1].lower() not in BACKEND_EXTENSIONS[backend_name.lower()]:
            filename += ".db"
        if self.database_name is not None and os.path.exists(filename) and os.path.samefile(filename, self.database_name):
            raise RuntimeError(f"process() ERROR: Cannot overwrite '{filename}' as it is the active backend's file.")
        if os.path.exists(filename):
            os.remove(filename)

        try:
            self.t.process()
        except Exception as e:
            self.t._prefix_error(e, 'process() ERROR')
            raise

        converter = Terminal(debug=0, runTable=False)
        converter.user_wrapper = True
        converter.active_metadata = self.t.active_metadata

        try:
            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                converter.load_backend(backend_name, filename=filename, **kwargs)
                backend_name = converter.loaded_backend.__class__.__name__
            try:
                converter.ingest()
            finally:
                converter.close()
            self.t.load_backend(backend_name, filename=filename)
        except Exception as e:
            self.t._prefix_error(e, 'process() ERROR')
            raise
        finally:
            self._discard_pending()

        self.main_backend_obj = self.t.loaded_backend
        self.read_only_flag = False
        self.database_name = filename



    def list_writers(self):
        """
        Prints a list of valid writers that can be used in the `writer_name` argument in `write()`
        """
        print("\nValid Writers for `writer_name` in write():")
        print("ER_Diagram  : Creates a visual ER diagram image based on all tables in DSI.")
        print("Table_Plot  : Generates a plot of numerical data from a specified table.")
        print("Csv         : Exports the data of a specified table to a CSV file.")
        print("Parquet     : Exports the data of a specified table to a Parquet file.")
        print()



    def write(self, filename: str, writer_name: str, table_name = None, **kwargs):
        """
        Exports data from the active backend using the specified `writer_name`.

        `filename` : str
            Name of the output file to write.

            Expected file extensions based on `writer_name` (if a DSI-supported Writer):
                - "ER_Diagram"   → .png, .pdf, .jpg, .jpeg
                - "Table_Plot"   → .png, .jpg, .jpeg
                - "Csv"          → .csv
                - "Parquet"      → .pq

        `writer_name` : str        
            Name of the DSI Writer to export data. 
            
            If using a DSI-supported Writer, this should be one of the writer_names from `list_writers()`.

            If using a custom Writer, provide the relative file path to the Python script with the Writer.  
            For guidance on creating a DSI-compatible Writer, view :ref:`custom_writer`.

        `table_name`: str, optional
            Required when using "Table_Plot", "Csv" or "Parquet" to specify which table to export.
        """
        if self.schema_read:
            raise RuntimeError("write() ERROR: Cannot write() until all associated data is loaded after a complex schema")

        collection = kwargs.pop("collection", None)
        if collection is not None and table_name is None:
            table_name = "object_writer"

        if writer_name.endswith(".py"):
            writer_key, writer_kwargs = self._register_custom_plugin('writer', writer_name, "get_rows", filename, table_name, kwargs)
        else:
            writer_key = writer_name.lower().replace(" ", "_").removesuffix("_writer")
            if writer_key not in self.t.module_collection['writer']:
                raise RuntimeError("write() ERROR: Please check the 'writer_name' argument as it does not exist in DSI.\n"
                                   "View eligible writers in the output of `list_writers()`")
            writer_kwargs = {'filename': filename, 'table_name': table_name}

        if collection is None and not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("write() ERROR: Cannot write() data from an empty backend. Please ensure there is data in it.")

        try:
            if collection is not None:
                if isinstance(collection, dict):
                    if any(isinstance(val, dict) for val in collection.values()):
                        raise ValueError("'collection' cannot have nested dictionaries as values.")
                    if all(isinstance(val, list) for val in collection.values()):
                        table = OrderedDict(collection)
                    else:   # single dict with one value per key
                        table = OrderedDict((k, [v]) for k, v in collection.items())
                elif isinstance(collection, pd.DataFrame):
                    table = OrderedDict((col, collection[col].tolist()) for col in collection.columns)
                else:
                    raise ValueError("Input 'collection' arg has to be a dictionary or pandas DataFrame")
                self.t.active_metadata = OrderedDict([(table_name, table)])
            else:
                self.t.process()

            self.t.load_writer(writer_key, **writer_kwargs, **kwargs)
        except Exception as e:
            self.t._prefix_error(e, 'write() ERROR')
            raise
        finally:
            self._discard_pending()



    def list(self, collection: bool = False) -> list | None:
        """
        Gets the names and dimensions (rows x columns) of all tables in the active backend.

        `collection` : bool, optional, default False.
            If True, returns a list of all table names.

            If False (default), prints each table's name and dimensions.

        `return` : list of table names if `collection` is True, else None.
        """
        if self.schema_read:
            raise RuntimeError("ERROR: Cannot call list() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("ERROR: Cannot list() tables of an empty backend. Please ensure there is data in it.")

        try:
            table_list = self.t.list(collection)
        except Exception as e:
            self.t._prefix_error(e, 'list() ERROR')
            raise
        
        return table_list if collection else None



    def summary(self, table_name = None, collection = False):
        """
        Prints or returns numerical metadata for tables in the active backend.

        `table_name` : str, optional
            If specified, only that table is summarized.

            If None (default), all tables in the backend are summarized.

        `collection` : bool, optional, default False.
            If True, returns the summary instead of printing it.

            If False (default), prints each table's name and its summary.

        `return` : If `collection` is True, a pandas DataFrame when `table_name` is specified,
            or a list of pandas DataFrames (one per table) when it is not. Otherwise None.
        """
        if self.schema_read:
            raise RuntimeError("ERROR: Cannot call summary() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("ERROR: Cannot call summary() on an empty backend. Please ensure there is data in it.")
        
        try:
            summary_df = self.t.summary(table_name, collection)
        except Exception as e:
            if e.args and isinstance(e.args[0], str):
                e.args = (re.sub(r"this \w+ database", "this backend", e.args[0]), *e.args[1:])
            self.t._prefix_error(e, 'summary() ERROR')
            raise
        return summary_df if collection else None



    def num_tables(self, **kwargs):
        """
        Prints and returns the number of tables in the active backend.

        `return` : int, the number of tables
        """
        if self.schema_read:
            raise RuntimeError("num_tables() ERROR: Cannot call num_tables() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("num_tables() ERROR: Cannot call num_tables() on an empty backend. Please ensure there is data in it.")
        try:
            return self.t.num_tables(**kwargs)
        except Exception as e:
            self.t._prefix_error(e, 'num_tables() ERROR')
            raise



    def display(self, table_name, num_rows = 25, display_cols = None):
        """
        Prints data from a specified table in the active backend.
        
        `table_name` : str
            Name of the table to display.
         
        `num_rows` : int, optional, default=25
            Maximum number of rows to print. If the table contains fewer rows, only those are shown.

        `display_cols` : list of str, optional
            List of specific column names to display from the table. 

            If None (default), all columns are displayed.
        """
        if self.schema_read:
            raise RuntimeError("display() ERROR: Cannot display() until all associated data is loaded after a complex schema")
        if not self.t.valid_backend(self.main_backend_obj):
            raise RuntimeError("display() ERROR: Cannot call display() data from an empty backend. Please ensure there is data in it.")
        if isinstance(num_rows, list):
            display_cols, num_rows = num_rows, 25
        if isinstance(display_cols, str):
            display_cols = [display_cols]
        if isinstance(num_rows, bool) or not isinstance(num_rows, int) or num_rows < 1:
            raise ValueError("display() ERROR: 'num_rows' must be a positive integer")
        if display_cols is not None and not (isinstance(display_cols, list) and all(isinstance(c, str) for c in display_cols)):
            raise ValueError("display() ERROR: 'display_cols' must be a list of column names")

        try:
            self.t.display(table_name, num_rows, display_cols)
        except Exception as e:
            self.t._prefix_error(e, 'display() ERROR')
            raise



    def close(self):
        """
        Closes the connection to the active backend and clears all loaded DSI modules.
        """
        fnull = open(os.devnull, 'w')
        with redirect_stdout(fnull):
            self.t.close()
        
        if not self.silence_messages:
            print("Closing this instance of DSI()")



    #help, edge-finding (find this/that)
    def get(self, dbname=None):
        #if not dbname:
        #    s = Sync(dbname)
        #else:
        #    s = Sync("workspace.db")
        pass



    def move(self, filepath):
        pass



    def fetch(self, fname):
        pass



    def version(self, command: str, args: str = None):
        """
        Internal DSI Versioning.

        `command` : str
          -  init                            # initialize a versioning repository in a root folder
          -  add                             # add file(s) to the staging area for the next commit
          -  remove                          # remove file(s) from the staging area without touching the actual files
          -  delete                          # delete file(s) from the staging area for the next commit
          -  commit                          # commit a new version with the staged file(s) and an optional message describing the version
          -  branch                          # create a new branch with an optional starting point (commit hash)
          -  merge                           # merge a branch into the current branch with an optional target commit hash
          -  list-branch                     # list all branches in the versioning repository
          -  switch                          # switch to a different branch in the versioning repository
          -  log                             # list versions
          -  diff                            # diff between two versions. If no version is provided, diff the current version with the previous version
          -  restore                         # restore a version with commit hash
          -  clone                           # clone a remote versioning repository
          -  status                          # Show current branch, commit, and staged files
        `args` : str        
          -  init: A required argument with the name of the root folder for the versioning repository.
          -  add: A required argument with the file(s) to add to the staging area for the next commit, specified as a space-separated string or list of file paths.
          -  remove: A required argument with the file(s) to remove from the staging area without touching the actual files, specified as a space-separated string or list of file paths.
          -  delete: A required argument with the file(s) to delete from the staging area for the next commit, specified as a space-separated string or list of file paths.
          -  commit: An optional message describing the version being committed, specified as a string.
          -  branch: An optional argument to specify the name of the new branch, specified as a string.
          -  merge: A required argument with the target branch name and an optional argument with the target commit hash, specified as two space separated strings.
          -  list-branch: No additional arguments are required for this command.
          -  switch: A required argument to specify the branch to switch to, specified as a string.
          -  log: Two optional arguments, one to specify the branch name and the other to indicate the number of recent versions to display. If no argument is provided, recent 10 versions are displayed for the latest branch.
          -  diff: An optional argument to specify the versions to compare, specified as a space-separated string or list of commit hashes.
          -  restore: A required argument to specify the version to restore, specified by its commit hash.
          -  clone: A required argument to specify the path of the remote repository to clone and an optional argument (default is current working directory) to specify the path where the repository will be cloned.
          -  list-branch: No additional arguments are required for this command.
        """
        try:
            from dsi.utils.version_control.dsi_vcs import Version
        except Exception:
            raise RuntimeError("You are trying to use DSI Versioning. Please run requirements.extras.txt")
            
        if command == "init":
            if args is None:
                raise RuntimeError("version() ERROR: 'init' command requires a 'root_folder' argument specifying the name of the root folder for the versioning repository.")
            self.vcs = Version(args)
        elif command == "add" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'add' command requires a 'files' argument specifying the file(s) to add to the staging area for the next commit.")
            self.vcs.cmd_add(args.split())
        elif command == "remove" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'remove' command requires a 'files' argument specifying the file(s) to remove from the staging area for the next commit.")
            self.vcs.cmd_remove(args.split())
        elif command == "delete" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'delete' command requires a 'files' argument specifying the file(s) to delete from the repository.")
            self.vcs.cmd_delete(args.split())
        elif command == "commit" and self.vcs is not None:
            self.vcs.cmd_commit(args)
        elif command == "branch" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'branch' command requires a 'branch_name' argument.")
            arg_list = args.split(maxsplit=1)
            branch_name = arg_list[0]
            start_point = arg_list[1] if len(arg_list) > 1 else None
            self.vcs.cmd_branch(branch_name, start_point)
        elif command == "merge" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'merge' command requires a 'branch_name' argument.")
            arg_list = args.split(maxsplit=1)
            branch_name = arg_list[0]
            target_commit = arg_list[1] if len(arg_list) > 1 else None
            self.vcs.cmd_merge(branch_name, target_commit)
        elif command == "list-branch" and self.vcs is not None:
            self.vcs.cmd_list_branch()
        elif command == "status" and self.vcs is not None:
            self.vcs.cmd_status()
        elif command == "switch" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'switch' command requires a 'branch_name' argument.")
            self.vcs.cmd_switch(args)
        elif command == "diff" and self.vcs is not None:
            c1 = None
            c2 = None
            if args is not None:
                arg_list = args.split()
                if len(arg_list) == 1:
                    c1 = arg_list[0]
                elif len(arg_list) == 2:
                    c1, c2 = arg_list
                elif len(arg_list) > 2:
                    raise RuntimeError("version() ERROR: 'diff' command requires zero, one, or two commit hashes as arguments.")
            self.vcs.cmd_diff(c1, c2)
        elif command == "log" and self.vcs is not None:
            c1 = None
            c2 = None
            if args is not None:
                arg_list = args.split()
                if len(arg_list) == 1:
                    c1 = arg_list[0]
                elif len(arg_list) == 2:
                    c1, c2 = arg_list
                elif len(arg_list) > 2:
                    raise RuntimeError("version() ERROR: 'log' command requires branch name and log history limit.")
            self.vcs.cmd_log(c1, 10 if c2 is None else int(c2))
        elif command == "restore" and self.vcs is not None:
            if args is None:
                raise RuntimeError("version() ERROR: 'restore' command requires a 'commit_hash' argument specifying the version to restore.")
            self.vcs.cmd_restore(args)
        elif command == "clone" and self.vcs is not None:
            c1 = None
            c2 = None
            if args is not None:
                arg_list = args.split()
                if len(arg_list) == 1:
                    c1 = arg_list[0]
                elif len(arg_list) == 2:
                    c1, c2 = arg_list
                elif len(arg_list) > 2:
                    raise RuntimeError("version() ERROR: 'clone' command requires source path and destination path.")
            else:
                raise RuntimeError("version() ERROR: 'clone' command requires 'source_path' argument specifying the path of the remote repository to clone and 'destination_path' argument specifying the path where the repository will be cloned.")
            self.vcs.cmd_clone(c1, c2)
        else:
            raise RuntimeError("version() ERROR: Invalid command or versioning repository not initialized. Please check the command and ensure 'init' has been called with a root folder argument.")