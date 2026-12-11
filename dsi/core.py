from __future__ import annotations
import logging
import os
import re
import shutil
import sys
import tempfile
from collections import OrderedDict
from datetime import datetime, UTC
from importlib import import_module
import importlib.util
from pathlib import Path
import pandas as pd
import pkgutil
import traceback
import inspect
from contextlib import contextmanager

from dsi.backend import Backend
from dsi.backend.filesystem import Filesystem
from dsi.backend.webserver import Webserver


class Terminal:
    """
    An instantiated Terminal is the DSI human/machine interface.

    Terminals are a home for Plugins and an interface for Backends. Backends may be
    back-reads or back-writes. Plugins may be writers or readers. See documentation
    for more information.
    """
    MODULE_PACKAGES = {
        'backend': ['dsi.backend.filesystem', 'dsi.backend.webserver'],
        'reader':  ['dsi.plugin.reader'],
        'writer':  ['dsi.plugin.writer'],
    }

    def __init__(self, debug = 0, backup_db = False, runTable = False):
        """
        Initialization function to configure optional DSI core parameters.

        Optional flags
        --------------
        `debug` : int, default=0
            {0: off, 1: user debug log, 2: user + developer debug log}

            When set to 1 or 2, debug info will write to a local debug.log text file with various benchmarks.

        `backup_db` : bool, default=False
            - If True, creates a backup of the current backend database before committing any new changes.

        `runTable` : bool, default=False
            - If True, a 'runTable' is created, and timestamped each time new data/metadata is ingested.
              Recommended for in-situ use-cases.
        """
        # sys.tracebacklimit = 0

        self.debug_level = debug
        self.runTable = runTable
        self.backup_db = backup_db

        self.module_collection = {}
        for mod_type, packages in self.MODULE_PACKAGES.items():
            collection = self.module_collection[mod_type] = {}
            for pkg_name in packages:
                pkg = import_module(pkg_name) # runs only that folder's __init__.py
                for info in pkgutil.iter_modules(pkg.__path__):
                    if not info.ispkg: # skips tests/ and any other subfolder
                        if info.name in collection:
                            raise RuntimeError(f"Duplicate {mod_type} '{info.name}' in '{collection[info.name]}'")
                        collection[info.name] = f"{pkg_name}.{info.name}"

        self.active_metadata = OrderedDict()
        self.loaded_backend: Backend | None = None

        self.user_wrapper = False
        self.new_tables = None
        self.dsi_tables = ["runtable", "filesystem", "dublin_core_datacard",
                           "schema_org_datacard", "google_datacard", "genesis_datacard"]
        
        self.logger = logging.getLogger("dsi.core")
        if debug in (1, 2) and not self.logger.handlers:
            handler = logging.FileHandler('debug.log', mode='w')
            handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
            self.logger.addHandler(handler)
            self.logger.setLevel(logging.INFO)
            self.logger.propagate = False



    def _log(self, level, msg):
        if self.debug_level != 0:
            getattr(self.logger, level)(msg)

    @staticmethod
    def _find_class(module, name):
        """Return the class named `name` (case-insensitive) that is defined in `module`, or None."""
        key = name.lower()
        for attr_name, obj in vars(module).items():
            if attr_name.lower() == key and isinstance(obj, type) and obj.__module__ == module.__name__:
                return obj
        return None



    def _prefix_error(self, e, msg):
        e.args = (f'{msg}: {e.args[0]!s}', *e.args[1:]) if e.args else (msg,)



    def _get_class(self, mod_type, mod_name):
        """Return the DSI class `mod_name`, importing its module the first time it's needed."""
        key = mod_name.lower()
        entry = self.module_collection[mod_type].get(key)
        if entry is None:
            raise ValueError(f"'{mod_name}' is not a valid DSI {mod_type}")
        if isinstance(entry, str): # not imported yet
            try:
                entry = import_module(entry)
            except ImportError as e:
                raise ImportError(f"'{mod_name}' {mod_type} needs an optional dependency "
                                 f"that isn't installed. Please install requirements.heavy.txt") from e
            self.module_collection[mod_type][key] = entry # cache the module object

        class_ = self._find_class(entry, mod_name)
        if class_ is None:
            raise ValueError(f"'{entry.__name__}' does not define a {mod_type} class named '{mod_name}'")
        return class_



    def _error_location(self, e, obj):
        """File/line where `e` was raised, preferring the deepest frame inside obj's own source file."""
        frames = traceback.extract_tb(e.__traceback__)
        try:
            plugin_file = inspect.getfile(type(obj))
        except (TypeError, OSError):
            plugin_file = None
        for frame in reversed(frames):
            if frame.filename == plugin_file:
                return frame.filename, frame.lineno
        # fall back to the method core called directly (frames[0] is this core.py frame)
        frame = frames[1] if len(frames) > 1 else frames[-1]
        return frame.filename, frame.lineno



    def _call_plugin(self, obj, method_name, label, *args):
        """Call obj.<method_name>(*args); on error, prefix the message with the file/line it came from."""
        try:
            getattr(obj, method_name)(*args)
        except Exception as e:
            self._log('error', f'   {obj.__class__.__name__} {label} error: {e!s}')
            if not self.user_wrapper:
                file, line = self._error_location(e, obj)
                self._prefix_error(e, f'Error in {file} @ line {line}')
            raise e from None



    def _check_runTable(self, backend):
        """If a Filesystem backend's file already has data, sync self.runTable with whether it has a runTable."""
        if not isinstance(backend, Filesystem) or not hasattr(backend, 'runTable'):
            return
        if backend.validate_connection():
            with open(backend.filename, 'rb') as fb:
                has_runTable = b'runTable' in fb.read()
            if has_runTable:
                self.runTable = True
            elif self.runTable:
                raise ValueError("runTable flag is only valid for in-situ workflows, not for populated backends without a runTable.")
        backend.runTable = self.runTable



    def _backup_db(self, backend):
        """Copy a Filesystem backend's database file to <name>.backup_<timestamp>.<ext>."""
        filename = getattr(backend, 'filename', None)
        if filename is None or not os.path.isfile(filename):
            return
        self._log('info', f'   Creating backup file for the {backend.__class__.__name__} backend')
        start = datetime.now(UTC)
        root, ext = os.path.splitext(filename)
        timestamp = datetime.now(UTC).strftime("%Y_%m_%d_%H_%M_%S")
        backup_file = f"{root}.backup_{timestamp}{ext}"
        shutil.copyfile(filename, backup_file)
        self._log('info', f'   Backup file creation runtime: {datetime.now(UTC) - start}')
        return backup_file



    @contextmanager
    def _timed(self, description):
        self._log('info', '-------------------------------------')
        self._log('info', description)
        start = datetime.now(UTC)
        yield
        self._log('info', f'Runtime: {datetime.now(UTC) - start}')



    def _require_backend(self, action, needs_data=True):
        """Return the loaded backend, or raise if there isn't one (or it has no data)."""
        if self.loaded_backend is None:
            self._log('error', f'Need to load a backend to {action}')
            raise RuntimeError(f'Need to load a backend to {action}')
        if needs_data and not self.valid_backend(self.loaded_backend):
            self._log('error', f'Loaded backend needs data to {action}')
            raise RuntimeError(f'Loaded backend needs data to {action}')
        return self.loaded_backend



    def _print_df(self, table_name, df, num_rows, max_rows=None):
        print(f"\nTable: {table_name}")
        rows = df.values.tolist()
        self.table_print_helper(df.columns.tolist(), rows, len(rows) if max_rows is None else max_rows, num_rows)



    def load_reader(self, name, **kwargs):
        """
        Load a DSI reader, run it, and merge its tables into active_metadata.
        On any error, active_metadata is reverted to its past version.
        """
        with self._timed(f'Loading {name} reader'):
            class_ = self._get_class('reader', name)
            first_arg = kwargs.pop('filenames', None) or kwargs.pop('filename', None)

            try:
                obj = class_(first_arg, **kwargs) if first_arg is not None else class_(**kwargs)
            except TypeError as e:
                self._log('error', f'The kwargs for {class_.__name__} reader were incorrect: {e!s}')
                raise ValueError(f'The kwargs for {class_.__name__} reader were incorrect. Check the inputs again') from e

            self._call_plugin(obj, 'add_rows', 'reader')
            collected = obj.output_collector

            for table_name, table_metadata in collected.items():
                if table_name.lower() == "runtable":
                    self._log('error', f"   Cannot read in '{table_name}' — runTable is a reserved DSI table name.")
                    raise RuntimeError(f"Cannot read in '{table_name}' — runTable is a reserved DSI table name.")
                if table_name == "dsi_units":
                    has_cols = {"table_name", "column_name", "unit"}.issubset(table_metadata)
                    if len(table_metadata) != 3 or not has_cols:
                        self._log('error', "  columns for 'dsi_units' MUST be: 'table_name', 'column_name', 'unit'")
                        raise TypeError("columns for 'dsi_units' MUST be: 'table_name', 'column_name', 'unit'")

                    visited = {}
                    # need to compare units from current metadata and new table metadata
                    for units in (self.active_metadata.get("dsi_units", {}), table_metadata):
                        for t_name, c_name, unit in zip(units.get('table_name', []), units.get('column_name', []), units.get('unit', [])):
                            if visited.setdefault((t_name, c_name), unit) != unit:
                                self._log('error', f"   Cannot have different units for column {c_name} in {t_name}")
                                raise TypeError(f"Cannot have different units for column {c_name} in {t_name}")

            self.new_tables = collected.keys()
            for table_name, table_metadata in collected.items():
                if table_name not in self.active_metadata:
                    self.active_metadata[table_name] = table_metadata
                    continue
                for col_name, col_data in table_metadata.items():
                    if col_name in self.active_metadata[table_name]:
                        self.active_metadata[table_name][col_name] += col_data
                    else:
                        self.active_metadata[table_name][col_name] = col_data

            self._log('info', f'{class_.__name__} reader loaded successfully.')



    def load_writer(self, name, **kwargs):
        """Load a DSI writer and immediately write out active_metadata with it."""
        with self._timed(f'Loading {name} writer'):
            class_ = self._get_class('writer', name)
            try:
                obj = class_(**kwargs)
            except TypeError as e:
                self._log('error', f'The kwargs for {class_.__name__} writer were incorrect: {e!s}')
                raise ValueError(f'The kwargs for {class_.__name__} writer were incorrect. Check the class again') from e

            self._call_plugin(obj, 'get_rows', 'writer', self.active_metadata)
            self._log('info', f'{class_.__name__} writer loaded successfully.')



    def load_backend(self, name, **kwargs):
        """Load a DSI backend and make it the Terminal's active backend."""
        with self._timed(f'Loading {name} backend'):
            class_ = self._get_class('backend', name)
            try:
                backend = class_(**kwargs)
            except Exception as e:
                self._log('error', str(e))
                raise

            try:
                self._check_runTable(backend)
            except Exception:
                backend.close()
                raise

            if self.loaded_backend is not None:
                self.loaded_backend.close()
            self.loaded_backend = backend
            
            self._log('info', f'{class_.__name__} backend loaded successfully.')



    def unload_backend(self):
        if self.loaded_backend is None:
            raise RuntimeError("No loaded backend to unload")
        self.loaded_backend.close()
        self.loaded_backend = None



    def add_external_python_module(self, mod_type, mod_name, mod_path):
        """
        Adds an external, meaning not from the DSI repo, Python module to the module_collection.
        Afterwards, use load_reader()/load_writer()/load_backend()

        `mod_type` must be 'reader', 'writer' or 'backend'.
        `mod_name` is the class name inside the file and must not match an existing module of the same type.

        View :ref:`external_readers_writers_label` to see how to use this function.
        """
        if mod_type not in self.module_collection:
            raise ValueError(f"mod_type must be one of {list(self.module_collection)}, not '{mod_type}'")

        key = mod_name.lower()
        existing = self.module_collection[mod_type].get(key)
        if existing is not None:
            existing_file = getattr(existing, '__file__', None)
            if existing_file and os.path.exists(mod_path) and os.path.samefile(existing_file, mod_path):
                return # same file already registered
            raise ValueError(f"A {mod_type} named '{mod_name}' already exists. Rename the external class.")

        qualified_name = f"dsi_external.{mod_type}.{key}"   # e.g. dsi_external.writer.textfile
        spec = importlib.util.spec_from_file_location(qualified_name, mod_path)
        if spec is None:
            raise FileNotFoundError(f"Could not load a Python module from '{mod_path}'")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[qualified_name] = mod
        try:
            spec.loader.exec_module(mod)
            if self._find_class(mod, mod_name) is None:
                raise AttributeError(f"'{mod_path}' does not define a class named '{mod_name}'")
        except Exception:
            sys.modules.pop(qualified_name, None)
            raise
        self.module_collection[mod_type][key] = mod



    def ingest(self):
        with self._timed('Ingesting data into the backend'):
            backend = self._require_backend('ingest data into it', needs_data=False)

            if self.backup_db and isinstance(backend, Filesystem) and self.valid_backend(backend):
                self._backup_db(backend)

            try:
                backend.ingest_artifacts(collection = self.active_metadata)
            except Exception as e:
                file, line = self._error_location(e, backend)
                self._log('error', f"Error ingesting data in {file} @ line {line}: {e!s}")
                if self.user_wrapper:
                    if not (bool(e.args) and isinstance(e.args[0], str) and e.args[0].startswith("A complex schema")):
                        self._prefix_error(e, "Error ingesting data")
                else:
                    self._prefix_error(e, f"Error ingesting data in {file} @ line {line}")
                raise e from None



    def query(self, query=None, **kwargs):
        with self._timed('Querying data from the loaded backend'):
            backend = self._require_backend('query data from it')

            if 'query' in inspect.signature(backend.query_artifacts).parameters:
                self._log('info', f"Query to get data: {query}")
                kwargs['query'] = query
    
            try:
                query_data = backend.query_artifacts(**kwargs)
            except Exception as e:
                file, line = self._error_location(e, backend)
                self._log('error', str(e))
                if not self.user_wrapper:
                    self._prefix_error(e, f"Caught error in {file} @ line {line}")
                raise e from None

        is_other_query_return = isinstance(query_data, list) and all(isinstance(x, Backend.ValueObject) for x in query_data)
        if query_data is None or isinstance(query_data, (pd.DataFrame, OrderedDict)) or is_other_query_return:
            return query_data

        msg = "Query returned an unexpected data type. Please check the backend's query() implementation."
        self._log('error', msg)
        raise TypeError(msg)



    def process(self):
        with self._timed('Processing data from the loaded backend'):
            backend = self._require_backend('process its data')
            self.active_metadata = backend.process_artifacts()



    def get_table(self, table_name, dict_return = False):
        """
        Returns all data from a specified table in the loaded backend.

        `table_name` : str
            Name of the table to retrieve data from.

        `dict_return`: bool, optional, default=False.
            If True, returns the data as an OrderedDict.
            If False (default), returns the data as a pandas DataFrame.
        """
        with self._timed(f'Getting data from the table: {table_name} in the loaded backend'):
            backend = self._require_backend('get data from a table')
        
            try:
                output = backend.get_table(table_name, dict_return)
            except Exception as e:
                self._log('error', f"get_table() error: {e!s}")
                raise

        if not isinstance(output, (pd.DataFrame, OrderedDict)):
            raise TypeError(f"get_table() returned {type(output).__name__}; expected a DataFrame or OrderedDict")
        return output



    def get_schema(self):
        """
        Returns the loaded backend's structural schema or description of how to query() it.

        `return`: str
            A large string describing the structure of the backend, or how to query it.
        """
        with self._timed('Getting the structural schema of the loaded backend'):
            backend = self._require_backend('get its structural schema')
            return backend.get_schema()



    def overwrite_table(self, table_name: str | list[str], collection, backup = False):
        """
        Overwrites specified table(s) in the loaded backend with the provided Pandas DataFrame(s).

        If a relational schema has been previously loaded into the backend, it will be reapplied to the table.
        **Note:** This function permanently deletes the existing table and its data, before inserting the new data.

        `table_name` : str or list
            - If str, name of the table to overwrite in the backend.
            - If list, list of all tables to overwrite in the backend

        `collection` : pandas.DataFrame or list of Pandas.DataFrames
            - If one item, a DataFrame containing the updated data will be written to the table.
            - If a list, all DataFrames with updated data will be written to their own table

        `backup` : bool, optional, default False.
            - If True, creates a backup file for the DSI backend before updating its data.
            - If False, (default), only updates the data.
        """
        with self._timed(f'Overwriting data in the table(s): {table_name} in the loaded backend'):
            backend = self._require_backend('overwrite a table', needs_data=False)
            if isinstance(backend, Webserver):
                raise NotImplementedError("Cannot overwrite data in a Webserver backend")
            if not self.valid_backend(backend):
                self._log('error', "Loaded backend needs data to overwrite a table")
                raise RuntimeError("Loaded backend needs data to overwrite a table")

            names = [table_name] if isinstance(table_name, str) else table_name
            if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
                self._log('error', "Input 'table_name' must be either a single table name or a list of table names")
                raise RuntimeError("Input 'table_name' must be either a single table name or a list of table names")
            if {n.lower() for n in names} & set(self.dsi_tables):
                self._log('error', "Input 'table_name' cannot be or include a DSI-reserved table name. Try again.")
                raise RuntimeError("Input 'table_name' cannot be or include a DSI-reserved table name. Try again.")

            is_list_dfs = isinstance(collection, list) and all(isinstance(df, pd.DataFrame) for df in collection)
            if not (isinstance(collection, pd.DataFrame) or is_list_dfs):
                self._log('error', "Input 'collection' must be either a single DataFrame or a list of DataFrames")
                raise RuntimeError("Input 'collection' must be either a single DataFrame or a list of DataFrames")

            backup_file = self._backup_db(backend) if backup else None
            try:
                backend.overwrite_table(table_name, collection)
            except Exception as e:
                self._log('error', f"overwrite_table() error: {e!s}")
                if backup_file:
                    e.add_note(f"A backup of the backend was created before the failed update: {backup_file}")
                raise
        return backup_file



    def list(self, collection = False):
        """
        Prints/Returns a list of all tables and their dimensions from the loaded backend

        `collection` : bool, optional, default False.
            - If True, returns metadata for tables in backend. Can be a list of table names or DataFrame of table metadata
            - If False (default), prints metadata of all the tables: table names and dimensions.
        """
        with self._timed('List all table names and dimensions from the loaded backend'):
            backend = self._require_backend('list its tables')
            table_list = backend.list(collection)

        if collection:
            return table_list



    def summary(self, table_name:str | None = None, collection = False):
        """
        Returns/Prints numerical metadata from tables in the loaded backend.

        `table_name` : str, optional
            If specified, only the numerical metadata for that table will be returned/printed.

            If None (default), metadata for all available tables is returned/printed.

        `collection` : bool, optional, default False.
            - If True, returns either a list of DataFrames (table_name = None), or a single DataFrame of metadata
            - If False (default), prints metadata from all tables (table_name = None), or just a single table
        """
        what = 'all tables' if table_name is None else f'the table: {table_name}'
        with self._timed(f'Summarizing numerical data of {what} in the loaded backend'):
            backend = self._require_backend('summarize its data')
            try:
                output = backend.summary(table_name)
            except Exception as e:
                self._log('error', f"summary() error: {e!s}")
                raise

        if table_name is not None:
            if not isinstance(output, pd.DataFrame):
                raise ValueError(f"summary('{table_name}') must return one DataFrame")
        else:
            valid = (
                isinstance(output, list)
                and len(output) >= 1
                and isinstance(output[0], list)
                and all(isinstance(name, str) for name in output[0])
                and len(output) - 1 == len(output[0])
                and all(isinstance(df, pd.DataFrame) for df in output[1:])
            )
            if not valid:
                raise ValueError("summary() must return [table_name_list, df1, df2, ...] "
                                 "with one DataFrame per table name")

        if collection:
            return output if table_name is not None else output[1:]
        if table_name is not None:
            self._print_df(table_name, output, 100)
        else:
            for t_name, data in zip(output[0], output[1:]):
                self._print_df(t_name, data, 100)



    def num_tables(self, **kwargs):
        """
        Prints number of tables in the loaded backend
        """
        with self._timed('Printing number of tables in the loaded backend'):
            backend = self._require_backend('get its number of tables')
            return backend.num_tables(**kwargs)



    def display(self, table_name:str, num_rows:int = 25, display_cols: list[str] | None = None):
        """
        Prints data from a specified table in the loaded backend.

        `table_name` : str
            Name of the table to display.

        `num_rows` : int, optional, default=25
            Number of rows to print. If the table contains fewer rows, only those are shown.

        `display_cols` : list of str, optional
            List of specific column names to display from the table.

            If None (default), all columns are displayed.
        """
        with self._timed(f'Displaying data from the table {table_name} in the loaded backend'):
            backend = self._require_backend('display its data')

            try:
                output = backend.display(table_name, num_rows, display_cols)
            except Exception as e:
                self._log('error', f"display() error: {e!s}")
                raise

        if isinstance(output, pd.DataFrame):
            self._print_df(table_name, output, num_rows, max_rows=output.attrs.get("max_rows", len(output)))
            print()



    def close(self):
        """
        Immediately closes all active modules: backends, plugin writers, plugin readers

        Clears out the current DSI abstraction

        NOTE - This step cannot be undone.
        """
        with self._timed('Closing all objects in this Terminal instance'):
            self.active_metadata = OrderedDict()
            if self.loaded_backend is not None:
                self.unload_backend()



    # Internal function to identify if an input file is a DSI-compatible backend
    @staticmethod
    def identify_backend(filename):
        if not os.path.exists(filename) or not os.path.isfile(filename):
            return None

        try:
            with open(filename, 'rb') as f:
                #Sqlite check
                if f.read(16) == b'SQLite format 3\x00':
                    return "Sqlite"
                #DuckDB check
                f.seek(8)
                if f.read(4) == b'DUCK':
                    return "DuckDB"
        except Exception as err:
            print(f"Error opening '{filename}' : {err}")
            raise
        return None


    @staticmethod
    def table_print_helper(headers, rows, max_rows, num_rows=25, max_col_width=50):
        """
        Print table with:
        - Truncated long values
        - Cleaned escape characters
        - Limited column widths
        """
        
        def clean_and_truncate(value, max_width=50):
            """Clean escape chars and truncate long text"""
            if value is None:
                return 'None'
            
            val_str = str(value)
            
            # Clean escape sequences
            val_str = val_str.replace('\\r\\n', ' ')  # Line breaks
            val_str = val_str.replace('\\n', ' ')     # Newlines
            val_str = val_str.replace('\\r', ' ')     # Carriage returns
            val_str = val_str.replace("\\'", "'")     # Escaped quotes
            val_str = val_str.replace('\\"', '"')     # Escaped double quotes
            
            # Remove unicode escape sequences like \x89
            val_str = re.sub(r'\\x[0-9a-fA-F]{2}', '', val_str)
            
            # Collapse multiple spaces
            val_str = ' '.join(val_str.split())
            
            # Truncate if too long
            if len(val_str) > max_width:
                val_str = val_str[:max_width-3] + '...'
            
            return val_str
        
        # Process all rows first (clean and truncate)
        cleaned_rows = []
        for row in rows:
            cleaned_row = [clean_and_truncate(val, max_col_width) for val in row]
            cleaned_rows.append(cleaned_row)
        
        # Determine max width for each column (capped at max_col_width)
        col_widths = []
        for i, h in enumerate(headers):
            header_len = len(str(h))
            max_data_len = max(
                (len(str(r[i])) for r in cleaned_rows if i < len(r)), 
                default=0
            )
            # Cap at max_col_width
            col_widths.append(min(max(header_len, max_data_len), max_col_width))
        
        # Print header
        header_row = " | ".join(f"{headers[i]:<{col_widths[i]}}" for i in range(len(headers)))
        print("\n" + header_row)
        print("-" * len(header_row))
        
        # Print each row
        for row in cleaned_rows[:num_rows]:
            print(" | ".join(
                f"{row[i]!s:<{col_widths[i]}}" for i in range(len(headers)) if i < len(row)
            ))

        if max_rows > num_rows:
            print(f"  ... showing {num_rows} of {max_rows} rows")


    # Internal function used to check if a backend has data
    def valid_backend(self, backend):
        if isinstance(backend, Webserver) and backend.__class__.__name__ == "Oceans11":
            return bool(backend.validate_connection(only_validate=True) and backend.catalog_path is not None)
        return bool(backend.validate_connection())



    # Internal function that returns if a user can create a file/db in a specified location
    @staticmethod
    def can_create_file_here(dir = "."):
        dir_path = Path(dir)
        if not (dir_path.exists() and dir_path.is_dir()):
            dir = "."
        try:
            with tempfile.NamedTemporaryFile(dir=dir, delete=True):
                pass
            return True
        except (PermissionError, OSError):
            return False


    ## Deprecating soon -- backend function still exists, but is within query_artifacts now
    def find_table(self, query_object):
        """
        Find all tables whose name matches `query_object` in the first loaded backend.

        `query_object` : str
            The object to search for in the backend. HAS TO BE A str.

        `return` : list
            A list of backend-specific result objects, each representing a match for `query_object`.
            The structure of each object depends on the backend implementation.

            - Refer to the first loaded backend's documentation to understand the structure of the objects in this list
        """
        if self.debug_level != 0:
            self.logger.info("-------------------------------------")
            self.logger.error(f'Finding all tables whose name matches `{query_object}` in the first loaded backend')
        if len(self.loaded_backends) == 0:
            if self.debug_level != 0:
                self.logger.error('Need to load a valid backend before performing a find on it')
            raise NotImplementedError('Need to load a valid backend before performing a find on it')
        backend = self.loaded_backends[0]
        if not self.valid_backend(backend):
            if self.debug_level != 0:
                self.logger.error("Error in find table function: First loaded backend needs to have data to be able to find data from it")
            raise RuntimeError("Error in find table function: First loaded backend needs to have data to be able to find data from it")
        start = datetime.now(UTC)
        return_object = backend.find_table(query_object)
        return self.find_helper(query_object, return_object, start, "table ")



    ## DEPRECATING SOON - USE QUERY INSTEAD
    def find_column(self, query_object, range = False):
        """
        Find all columns whose name matches `query_object` in the first loaded backend.

        `query_object` : str
            The object to search for in the backend. HAS TO BE A str.

        `range`: bool, optional, default False.
            If True, then data-range of all numerical columns which match `query_object` is included in return

            If False, then data for each column that matches `query_object` is included in return

        `return` : list
            A list of backend-specific result objects, each representing a match for `query_object`.
            The structure of each object depends on the backend implementation.

            - Refer to the first loaded backend's documentation to understand the structure of the objects in this list
        """
        if self.debug_level != 0:
            self.logger.info("-------------------------------------")
            self.logger.error(f'Finding all columns whose name matches `{query_object}` in the first loaded backend')
        if len(self.loaded_backends) == 0:
            if self.debug_level != 0:
                self.logger.error('Need to load a valid backend before performing a find on it')
            raise NotImplementedError('Need to load a valid backend before performing a find on it')
        backend = self.loaded_backends[0]
        if not self.valid_backend(backend):
            if self.debug_level != 0:
                self.logger.error("Error in find column function: First loaded backend needs to have data to be able to find data from it")
            raise RuntimeError("Error in find column function: First loaded backend needs to have data to be able to find data from it")
        start = datetime.now(UTC)
        return_object = backend.find_column(query_object, range=range)
        return self.find_helper(query_object, return_object, start, "column ")



    ## Deprecating soon -- backend function still exists, but is within query_artifacts now
    def find_cell(self, query_object, row = False):
        """
        Find all cells that match the `query_object` in the first loaded backend.

        `query_object` : any
            The object to search for in the backend. Can be of any type, including str, float, or int.

        `row` : bool, default=False
            If True, includes the entire row of data for each matching cell in return.

            If False, includes only the value of the matching cell

        `return` : list
            A list of backend-specific result objects, each representing a match for `query_object`.
            The structure of each object depends on the backend implementation.

            - Refer to the first loaded backend's documentation to understand the structure of the objects in this list
        """
        if self.debug_level != 0:
            self.logger.info("-------------------------------------")
            self.logger.error(f'Finding all cells which match `{query_object}` in the first loaded backend')
        if len(self.loaded_backends) == 0:
            if self.debug_level != 0:
                self.logger.error('Need to load a valid backend before performing a find on it')
            raise NotImplementedError('Need to load a valid backend before performing a find on it')
        backend = self.loaded_backends[0]
        if not self.valid_backend(backend):
            if self.debug_level != 0:
                self.logger.error("First loaded backend needs to have data to be able to find data from it")
            raise RuntimeError("First loaded backend needs to have data to be able to find data from it")
        start = datetime.now(UTC)
        return_object = backend.find_cell(query_object, row=row)
        return self.find_helper(query_object, return_object, start, "cell ")



    ## DEPRECATING SOON -- ALL FIND FUNCTIONS DEPRECATED OR WITHIN QUERY NOW
    # Internal function to return found objects or print errors.
    def find_helper(self, query_object, return_object, start, find_type):
        """
        **Users should not call this. Used internally.**

        Helper function to print/log information for all core find functions: find(), find_table(), find_column(), find_cell()
        """
        val = f"'{query_object}'" if isinstance(query_object, str) else query_object
        print(f"Finding all {find_type}matches of {val} in first backend loaded")
        if isinstance(return_object, str):
            if self.debug_level != 0:
                self.logger.warning(return_object)
            print("WARNING:", return_object)
            return_object = None
        end = datetime.now(UTC)
        if self.debug_level != 0:
            self.logger.info(f"Runtime: {end-start}")
        return return_object



    ## Deprecating soon -- backend function still exists, but is within query_artifacts now
    def find_relation(self, query_object):
        """
        Finds all rows in the first table of the first loaded backend that satisfy a column-level condition.
        `query_object` must include a column, operator, and value to define a valid relational condition.

        `query_object` : str
            A relational expression combining column, operator, and value.
            Ex: "age > 4", "age < 4", "age >= 4", "age <= 4", "age = 4", "age == 4", "age != 4", "age (4, 8)", "age ~ 4", "age ~~ 4".

        `return` : list
            A list of backend-specific result objects, each representing a row that satisfies the relation.
            The structure of each object depends on the backend implementation.

            - Refer to the first loaded backend's documentation to understand the structure of the objects in this list
        """
        if self.debug_level != 0:
            self.logger.info("-------------------------------------")
            self.logger.error(f'Finding all rows in the first table of the first loaded backend where {query_object}')
        if len(self.loaded_backends) == 0:
            if self.debug_level != 0:
                self.logger.error('Need to load a valid backend before performing a find on it')
            raise NotImplementedError('Need to load a valid backend before performing a find on it')
        backend = self.loaded_backends[0]
        if not self.valid_backend(backend):
            if self.debug_level != 0:
                self.logger.error("First loaded backend needs to have data to be able to find data from it")
            raise RuntimeError("First loaded backend needs to have data to be able to find data from it")
        start = datetime.now(UTC)

        if not isinstance(query_object, str):
            raise TypeError("`query_object` must be a string")
        print(f"Finding all rows in the first loaded backend where {query_object}")
        query_object = query_object.replace("\\'", "'") if "\\'" in query_object else query_object
        query_object = query_object.replace('\\"', '"') if '\\"' in query_object else query_object

        def is_literal(s):
            return s.startswith("'") and s.endswith("'")
        def wrap_in_quotes(value):
            value = value[1:-1] if is_literal(value) else value
            return "'" + re.sub(r"(?<!')'(?!')", "''", value) + "'"

        operators = ['==', '!=', '>=', '<=', '=', '<', '>', '(', '~', '~~']
        if not any(op in query_object for op in operators):
            raise ValueError("`query_object` is missing an operator to compare the column to a value.")
        result = self.manual_string_parsing(query_object)
        if len(result) == 1:
            raise ValueError("Could not identify the operator in `query_object`. The operator cannot be nested in double quotes")
        elif len(result) == 2:
            raise ValueError("Input must include a column, operator, and value. Operator cannot be enclosed in quotes.")
        elif len(result) == 3 and not is_literal(result[2]) and any(op in result[2] for op in operators):
            extra = "or partial match [~,~~]. If matching value has an operator in it, make sure to wrap all in single quotes."
            raise ValueError(f"Only one operation allowed. Inequality [<,>,<=,>=,!=], equality [=,==], range [()], {extra}")
        elif len(result) == 3 and result[2].startswith('"') and result[2].endswith('"'):
            raise ValueError("The value in the relational find() cannot be enclosed in double quotes")

        column_name = result[0]
        relation = result[1] + result[2]
        if "'" in column_name:
            raise ValueError("Cannot have a single quote as part of a column name")
        if "'" in result[2] and result[2].count("'") % 2 != 0:
            raise TypeError("Found an unmatched single quote. For apostrophes use 2 single quotes. Ex: he's -> he''s NOT he\"s")
        elif len(result) == 3 and result[1] == '(':
            start_msg = f"When applying a range-based find on '{column_name}' using (),"
            if ',' not in result[2]:
                raise ValueError(f"{start_msg} values must be separated by a comma.")
            elif ')' != result[2][-1]:
                raise ValueError(f"{start_msg} it must end with closing parenthesis.")
            elif (result[2][result[2].rfind("'"):] if "'" in result[2] else result[2]).count(')') > 1:
                raise ValueError("Only one operation per find. Inequality [<,>,<=,>=,!=], equality [=,==], range [()], or partial match [~,~~].")

            values = result[2][:-1].strip()
            if values[0] == '"' or values[-1] == '"':
                raise ValueError("Neither value in the range-based find can be enclosed in double quotes. Only single quotes")
            if "'" not in values or ("'" in values and not is_literal(values)):
                if values.count(',') > 1 or ' ' in values.replace(', ', ','):
                    raise ValueError("Range-based finds require multi-word values to be enclosed in single quotes")
            values = re.sub(r"\s*,\s*(?=(?:[^']*'[^']*')*[^']*$)", ",", values)
            values = re.split(r",(?=(?:[^']*'[^']*')*[^']*$)", values)
            if '' in values or len(values) != 2:
                raise ValueError("There needs to be two values for the range find. Ex: (1,2)")
            relation = f"({wrap_in_quotes(values[0])},{wrap_in_quotes(values[1])})"
            if values[0] > values[1]:
               raise ValueError(f"Invalid input range: '{relation}'. The lower value must come first.")
        else:
            relation = f"{result[1]} {wrap_in_quotes(result[2])}"
        
        try:
            return_object = backend.find_relation(column_name, relation)
        except Exception as e:
            if self.debug_level != 0:
                self.logger.error(f"Error finding data with this condition due to {e!s}")
            raise
        if isinstance(return_object, str):
            if self.debug_level != 0:
                self.logger.warning(return_object)
            print("WARNING:", return_object)
            return_object = None
        elif isinstance(return_object, list) and return_object and isinstance(return_object[0], str):
            err_msg = f"'{column_name}' appeared in more than one table. Can only find if '{column_name}' is in one table"
            if self.debug_level != 0:
                self.logger.warning(err_msg)
            print(f"WARNING: {err_msg}")
            print("Try using `artifact_handler('query', query = )` to retrieve the matching rows for a specific table")
            print("These are recommended inputs for artifact_handler():")
            for cond_query in return_object:
                print(f" - {cond_query}")
            return_object = None
        end = datetime.now(UTC)
        if self.debug_level != 0:
            self.logger.info(f"Runtime: {end-start}")
        return return_object