from collections import OrderedDict
import json

from dsi.plugins.reader import FileReader

class Schema(FileReader):
    """
    DSI Reader for parsing and ingesting a relational schema alongside its associated data.

    Schema file input should be a JSON file that defines primary and foreign key relationships between tables in a data source.
    Parsed relationships are stored in the global `dsi_relations` table, which is used for creating backends and used by writers.

    This reader is essential when working with complex, multi-table data structures. 
    See :ref:`schema_section` to learn how a schema file should be structured
    """
    def __init__(self, filename, target_table_prefix = None, **kwargs):
        """
        Initializes the Schema reader with the specified schema file.

        `filename`: str
            Path to the JSON file containing the schema to be ingested. This file should define
            primary and foreign key relationships between tables.

        `target_table_prefix` : str, optional
            A prefix to prepend to every table name in the primary and foreign key lists.
            Useful for avoiding naming conflicts in shared environments.
        """
        super().__init__(filename, **kwargs)
        self.schema_file = filename
        self.target_table_prefix = target_table_prefix
        self.schema_data = OrderedDict()

    def add_rows(self) -> None:
        """
        Generates a `dsi_relations` OrderedDict to be added to the internal DSI abstraction. 

        The Ordered Dict has 2 keys, primary key and foreign key, with their values a list of PK and FK tuples associating tables and columns 
        """
        self.schema_data["dsi_relations"] = OrderedDict([('primary_key', []), ('foreign_key', [])])
        with open(self.schema_file, 'r') as fh:
            schema_content = json.load(fh)

            pkList = []
            for tableName, tableData in schema_content.items():
                if self.target_table_prefix is not None:
                    tableName = self.target_table_prefix + "__" + tableName
                
                if "foreign_key" in tableData.keys():
                    for colName, colData in tableData["foreign_key"].items():
                        if self.target_table_prefix is not None:
                            colData[0] = self.target_table_prefix + "__" + colData[0]
                        self.schema_data["dsi_relations"]["primary_key"].append((colData[0], colData[1]))
                        self.schema_data["dsi_relations"]["foreign_key"].append((tableName, colName))

                if "primary_key" in tableData.keys():
                    pkList.append((tableName, tableData["primary_key"]))
            
            for pk in pkList:
                if pk not in self.schema_data["dsi_relations"]["primary_key"]:
                    self.schema_data["dsi_relations"]["primary_key"].append(pk)
                    self.schema_data["dsi_relations"]["foreign_key"].append((None, None))
            
            self.set_schema(self.schema_data)