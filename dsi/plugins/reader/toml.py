from collections import OrderedDict
import re
try: import tomllib
except ModuleNotFoundError: import pip._vendor.tomli as tomllib

from dsi.plugins.reader import FileReader


class TOML(FileReader):
    """
    DSI Reader that reads in an individual or a set of TOML files

    Table names are the keys for the main ordered dictionary and column names are the keys for each table's nested ordered dictionary
    """
    def __init__(self, filenames, table_name = None, **kwargs):
        """
        `filenames` : str or list of str
            One TOML file or a list of TOML files to be loaded into DSI.

        `table_name`: str
            If only one table in input file(s), this name is assigned to the loaded TOML data in a DSI database. 
            If not provided, DSI defaults to using "TOML" as the table name.
        """
        super().__init__(filenames, **kwargs)
        if isinstance(filenames, str):
            self.toml_files = [filenames]
        else:
            self.toml_files = filenames
        self.toml_data = OrderedDict()
        self.table_name = table_name
    
    def has_table_headers(self, toml_text) -> bool:
        _TABLE_HEADER_RE = re.compile(r"^\s*\[(\[[^\]]+\]|[^\]]+)\]\s*(#.*)?$")
        for line in toml_text.splitlines():
            s = line.strip()
            if s and not s.startswith("#") and _TABLE_HEADER_RE.match(line):
                return True
        return False

    def recursive_toml(self, d, parent_key=""):
        items = {}
        for k, v in d.items():
            # change amount of _ to separate parent and child key
            new_key = f"{parent_key}_{k}" if parent_key else k

            if isinstance(v, dict):
                items.update(self.recursive_toml(v, new_key))
            else:
                items[new_key] = v
        return items

    def columnize(self, rows) -> dict:
        all_keys = set()
        for row in rows:
            all_keys.update(row.keys())
        return { key: [row.get(key, None) for row in rows] for key in sorted(all_keys) }

    def normalize_toml(self, path) -> tuple[dict, bool]:
        try:
            with open(path, "r", encoding="utf-8") as f:
                text = f.read()
            data = tomllib.loads(text)
        except Exception:
            raise ValueError(f"Error opening TOML file: {path}")

        if self.has_table_headers(text):
            bad_keys = [ k for k, v in data.items()
                if not (isinstance(v, dict) or (isinstance(v, list) and all(isinstance(item, dict) for item in v)))
            ]
            if bad_keys:
                raise ValueError("TOML file cannot have loose top-level fields if there are defined tables.")

            out = {}
            for table_name, value in data.items():
                if isinstance(value, dict):
                    rows = [self.recursive_toml(value)]
                else:
                    rows = [self.recursive_toml(row) for row in value]
                out[table_name] = self.columnize(rows)

            return out, True

        flat = self.recursive_toml(data)
        return {key: [value] for key, value in flat.items()}, False

    def add_rows(self) -> None:
        """
        Parses TOML data and constructs a nested OrderedDict to load into DSI.

        The resulting structure has:

            - Top-level keys as table names.
            - Each value is an OrderedDict where:

                - Keys are column names.
                - Values are lists representing column data.
        """
        file_counter = 0
        self.toml_data = OrderedDict()
        for filename in self.toml_files:
            toml_dict, has_tables = self.normalize_toml(filename)

            if has_tables:
                for k,v in toml_dict.items():
                    if k not in self.toml_data.keys():
                        self.toml_data[k] = OrderedDict()
                    for v_key, v_val in v.items(): # v guaranteed to be nested dict
                        if v_key not in self.toml_data[k].keys():
                            self.toml_data[k][v_key] = [None] * (file_counter) #top padding for column
                        #v_val guaranteed to be a list
                        self.toml_data[k][v_key].extend(v_val)
                    
                    # after table is stored, pad bottom of col list in case inconsistent length
                    max_len = max(len(x) for x in self.toml_data[k].values())
                    for k1, v1 in self.toml_data[k].items():
                        self.toml_data[k][k1] = v1 + [None] * (max_len - len(v1))
                
                self.set_schema(self.toml_data)
            else:
                if self.table_name is None:
                    raise ValueError(f"TOML file, {filename}, has one table which requires an input table name")
                
                for k,v in toml_dict.items():
                    if k not in self.toml_data.keys():
                        self.toml_data[k] = [None] * (file_counter)
                    self.toml_data[k].append(v)
                
                self.set_schema(OrderedDict([(self.table_name, self.toml_data)]))

            file_counter += 1