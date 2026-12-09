from collections import OrderedDict
from typing import Any, Iterator
import yaml
try: import ruamel.yaml
except ModuleNotFoundError: ruamel = None

from dsi.plugins.reader import FileReader


class YAML(FileReader):
    """
    DSI Reader that reads in an individual or a set of standardized YAML files
    """
    def __init__(self, filenames, table_name = None, yaml_version: str = "1.1", **kwargs):
        """
        Initializes the YAML reader with the specified YAML file(s)

        `filenames` : str or list of str
            One standardized YAML file or a list of standardized YAML files to be loaded into DSI.
        
        `table_name`: str
            Name to assign to the loaded YAML data. If not provided, DSI defaults to using "YAML" as the table name.

        `yaml_version`: str, default = "1.1" 
            Major and minor version of YAML specification.   
        """
        super().__init__(filenames, **kwargs)
        if isinstance(filenames, str):
            self.yaml_files = [filenames]
        else:
            self.yaml_files = filenames

        if ruamel is None and yaml_version == "1.2":
            raise RuntimeError("To use YAML version 1.2, first execute requirements.extras.txt")
        
        self.yaml_data = OrderedDict()
        self.table_name = table_name
        self.yaml_version = yaml_version
        self.ruamel_yaml_safe_loader = None

    def _get_ruamel_yaml_safe_loader(self)-> Any:
        if self.ruamel_yaml_safe_loader is None:
            self.ruamel_yaml_safe_loader = ruamel.yaml.YAML(typ = "safe")
        return self.ruamel_yaml_safe_loader

    def _safe_load(self,data: Any)-> Any:
        match self.yaml_version:
            case "1"|"1.0"|"1.1":
                return_value = yaml.safe_load(data)
            case "1.2":
                return_value = self._get_ruamel_yaml_safe_loader().load(data)
            case _:
                raise ValueError(f"Invalid YAML version {self.yaml_version}. Did you only provide major/minor versions (e.g., '1.1')?")
        return return_value
    
    def _safe_load_all(self,data: Any)-> Iterator[Any]:
        match self.yaml_version:
            case "1"|"1.0"|"1.1":
                return_value = yaml.safe_load_all(data)
            case "1.2":
                return_value = self._get_ruamel_yaml_safe_loader().load_all(data)
            case _:
                raise ValueError(f"Invalid YAML version {self.yaml_version}. Did you only provide major/minor versions (e.g., '1.1')?")
        return return_value
    
    def recursive_yaml(self, d, parent_key=""):
        items = {}
        for k, v in d.items():
            # change amount of _ to separate parent and child key
            new_key = f"{parent_key}_{k}" if parent_key else k

            if isinstance(v, dict):
                items.update(self.recursive_yaml(v, new_key))
            else:
                items[new_key] = v
        return items
    
    def add_rows(self) -> None:
        """
        Parses YAML data for one table and constructs a nested OrderedDict to load into DSI. 

        The resulting structure has:

            - One top-level key -- user input table name
            - Its value is an OrderedDict where:

                - Keys are column names.
                - Values are lists representing column data.
        """
        if self.table_name is None:
            raise ValueError("The base YAML reader requires an input table name")
        
        file_counter = 0
        self.yaml_data = OrderedDict()
        for file in self.yaml_files:
            try:
                with open(file, 'r') as yaml_file:
                    yaml_load_data = list(self._safe_load_all(yaml_file))
            except Exception:
                raise ValueError(f"Error opening YAML file: {file}")
            
            # cannot read in multiple tables per YAML file without multiple input table names
            if len(yaml_load_data) != 1:
                raise ValueError("The base YAML reader can only read one table per file")
            
            file_dict = self.recursive_yaml(yaml_load_data[0])
            for k, v in file_dict.items():
                if k not in self.yaml_data.keys():
                    self.yaml_data[k] = [None] * (file_counter)
                self.yaml_data[k].append(v)
            
            file_counter += 1
        self.set_schema(OrderedDict([(self.table_name, self.yaml_data)]))