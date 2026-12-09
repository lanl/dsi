from collections import OrderedDict
import json
from pandas import DataFrame

from dsi.plugin.reader import FileReader

class Schema_Org_Datacard(FileReader):
    """
    DSI Reader that stores a dataset's data card as a row in the `schema_org_datacard` table.
    Input datacard should follow template in `examples/test/template_dc_schema_org.json`
    """
    def __init__(self, filenames, **kwargs):
        """
        `filenames` : str, list of str, or data object (dict or pandas DataFrame)
            File name(s) of JSON data card files to ingest. Each file must adhere to the
            Schema.org metadata standard.
        """
        super().__init__(filenames, **kwargs)
        if isinstance(filenames, str):
            self.datacard_files = [filenames]
        else:
            self.datacard_files = filenames
        self.datacard_data = OrderedDict()

    def add_rows(self) -> None:
        """
        Flattens data in the input data card as a row in the `schema_org_datacard` table
        """
        expected_columns = ["@type", "name", "description", "keywords", "creator", "audience",  "expires",  "isBasedOn", "isPartOf", 
                            "accountablePerson", "publisher", "editor", "funder", "funding", "dateCreated", "dateModified", 
                            "datePublished", "countryOfOrigin", "locationCreated", "sourceOrganization", "url", "version", 
                            "creditText", "license", "citation", "copyrightHolder", "copyrightNotice", "copyrightYear"]
        if isinstance(self.datacard_files, dict):
            self.set_schema(OrderedDict([("schema_org_datacard", self.store_dict("Schema.org", self.datacard_files, expected_columns))]))
        elif isinstance(self.datacard_files, DataFrame):
            self.set_schema(OrderedDict([("schema_org_datacard", self.store_dataframe("Schema.org", self.datacard_files, expected_columns))]))
        elif isinstance(self.datacard_files, list):

            temp_data = OrderedDict()
            for filename in self.datacard_files:
                with open(filename, 'r') as schema_file:
                    data = json.load(schema_file)
                    
                field_names = []
                for element, val in data.items():
                    if element == "@type" and val.lower() == "dataset":
                        field_names.append(element)
                        continue
                    elif element == "@type" and val.lower() != "dataset":
                        raise KeyError(f"{filename} must have key '@type' with value of 'Dataset' to match Schema.org requirements")
                    if element not in temp_data.keys():
                        temp_data[element] = [val]
                    else:
                        temp_data[element].append(val)
                    field_names.append(element)
                if sorted(field_names) != sorted(expected_columns):
                    raise ValueError(f"Error in reading {filename} data card. Please ensure all fields match the Schema.org template")

            self.datacard_data["schema_org_datacard"] = temp_data
            self.set_schema(self.datacard_data)
        else:
            raise TypeError("Input for the SchemaOrgDatacard reader must be an JSON file, dictionary or pandas DataFrame")