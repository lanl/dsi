from collections import OrderedDict
from pandas import DataFrame

from dsi.plugins.reader import FileReader


class DublinCoreDatacard(FileReader):
    """
    DSI Reader that stores a dataset's data card as a row in the `dublin_core_datacard` table.
    Input datacard should follow template in `examples/test/template_dc_dublin_core.xml`
    """
    def __init__(self, filenames, **kwargs):
        """
        `filenames` : str, list of str, or data object (dict or pandas DataFrame)
            File name(s) of XML data card files to ingest. Each file must adhere to the
            Dublin Core metadata standard.
        """
        super().__init__(filenames, **kwargs)
        if isinstance(filenames, str):
            self.datacard_files = [filenames]
        else:
            self.datacard_files = filenames
        self.datacard_data = OrderedDict()

    def add_rows(self) -> None:
        """
        Flattens data in the input data card as a row in the `dublin_core_datacard` table
        """
        expected_columns = ['title', 'creator', 'subject', 'description', 'publisher', 'contributor', 'date', 'type', 'format', 
                            'identifier', 'source', 'language', 'relation', 'coverage', 'rights']
        if isinstance(self.datacard_files, dict):
            self.set_schema(OrderedDict([("dublin_core_datacard", self.store_dict("Dublin Core", self.datacard_files, expected_columns))]))
        elif isinstance(self.datacard_files, DataFrame):
            self.set_schema(OrderedDict([("dublin_core_datacard", self.store_dataframe("Dublin Core", self.datacard_files, expected_columns))]))
        elif isinstance(self.datacard_files, list):
            import xmltodict
            temp_data = OrderedDict((k, []) for k in expected_columns)
            for filename in self.datacard_files:
                with open(filename, 'r', encoding="utf-8") as xml_file:
                    xml_data = xml_file.read()
                    data = xmltodict.parse(xml_data)
                    if list(data.keys()) == ['metadata']:
                        data = data['metadata']

                # actual dublin core standard
                if any(isinstance(k, str) and (k.startswith("dc:") or "xmlns" in k or "xsi" in k) for k in data):
                    data = {k: v for k, v in data.items() if k.startswith("dc:")} # only keep dc: elements
                    for element, val in data.items():
                        if element[3:].lower() not in expected_columns:
                            raise ValueError(f"Error reading {filename} data card. All fields must be a subset of the Dublin Core template")
                        if isinstance(val, list): # if multiple values for same property, convert to a comma-separated string
                            val = ", ".join(str(x) for x in val if x is not None)
                        temp_data[element[3:].lower()].append(val)
                        
                # old standard to deprecate eventually
                else:
                    for element, val in data.items():
                        if element.lower() not in expected_columns:
                            raise ValueError(f"Error reading {filename} data card. All fields must be a subset of the Dublin Core template")
                        if isinstance(val, list): # if multiple values for same property, convert to a comma-separated string
                            val = ", ".join(str(x) for x in val if x is not None)
                        temp_data[element.lower()].append(val)

                max_len = max(len(v) for v in temp_data.values())
                for v in temp_data.values():
                    if len(v) < max_len:
                        v.extend([None] * (max_len - len(v)))
                
                if all(v[-1] is None or v[-1] == "" for v in temp_data.values()):
                    raise ValueError(f"Error reading {filename} data card. All fields are empty.")

            self.datacard_data["dublin_core_datacard"] = temp_data
            self.set_schema(self.datacard_data)
        else:
            raise TypeError("Input for the DublinCoreDatacard reader must be an XML file, dictionary or pandas DataFrame")