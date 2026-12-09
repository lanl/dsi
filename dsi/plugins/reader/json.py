from collections import OrderedDict
import json

from dsi.plugins.reader import FileReader

class JSON(FileReader):
    """
    A DSI Reader for ingesting generic JSON data with flat key-value pairs.
    
    This reader assumes that all values are primitive data types (e.g., str, int, float),
    and that there are no nested dictionaries, arrays, or complex structures.

    The keys in the JSON object are treated as column names, and their corresponding values are interpreted as rows.
    """
    def __init__(self, filenames, table_name = None, **kwargs) -> None:
        """
        Initializes the generic JSON reader with user-specified filenames
        
        `filenames` : str or list of str
            Required input. One or more JSON file paths to be loaded into DSI.
            If multiple files are provided, all data must all correspond to the same table

        `table_name` : str, optional
            Name to assign to the loaded table. If not provided, DSI defaults to using "JSON" as the table name.
        """
        super().__init__(filenames, **kwargs)
        if isinstance(filenames, str):
            self.filenames = [filenames]
        else:
            self.filenames = filenames
        self.base_dict = OrderedDict()
        self.table_name = table_name

    def add_rows(self) -> None:
        """Parses JSON data and stores data into a table as an Ordered Dictionary."""
        SCALAR_TYPES = (str, int, float, bool, type(None))

        temp_dict = OrderedDict()
        for filename in self.filenames:
            with open(filename, 'r') as fh:
                file_content = json.load(fh)
                for key, val in file_content.items():
                    valid = (isinstance(val, SCALAR_TYPES) or 
                             (isinstance(val, list) and all(isinstance(item, SCALAR_TYPES) for item in val)))
                    
                    if not valid:
                        raise TypeError("Generic JSON reader cannot handle nested data, only flat JSON values.")
                    if key not in temp_dict:
                        temp_dict[key] = []
                    temp_dict[key].append(val)

        if self.table_name is None:
            self.base_dict["JSON"] = temp_dict
        else:
            self.base_dict[self.table_name] = temp_dict
        self.set_schema(self.base_dict)