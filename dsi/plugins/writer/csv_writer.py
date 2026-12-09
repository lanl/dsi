import pandas as pd

from dsi.plugins.writer import FileWriter

class Csv_Writer(FileWriter):
    """
    DSI Writer to output queries as CSV data
    """
    def __init__(self, table_name, filename, export_cols = None, **kwargs):
        """
        Initializes the CSV Writer with the specified inputs

        `table_name` : str
            Name of the table to export from DSI.

        `filename` : str
            Name of the CSV file to be generated.

        `export_cols` : list of str, optional, default is None.
            A list of column names to include in the exported CSV file.
            
            If None , all columns from the table will be included.

            - Ex: if a table has columns [a, b, c, d, e], and export_cols = [a, c, e], only those are writted to the CSV
        """
        super().__init__(filename, **kwargs)
        self.csv_file_name = filename
        self.table_name = table_name
        self.export_cols = export_cols

    def get_rows(self, collection) -> None:
        """
        Exports data from the given DSI data collection to a CSV file.

        `collection` : OrderedDict
            The internal DSI abstraction. This is a nested OrderedDict where:
                - Top-level keys are table names.
                - Each value is another OrderedDict representing the table's data (with column names as keys and lists of values).
        """
        if self.table_name not in collection.keys():
            raise KeyError(f"{self.table_name} does not exist in memory")
        if self.export_cols is not None and not set(self.export_cols).issubset(set(collection[self.table_name].keys())):
            raise ValueError(f"Input list of column names to plot for {self.table_name} is invalid")
        
        df = pd.DataFrame(collection[self.table_name])
        
        if self.export_cols is not None:
            try:
                df = df[self.export_cols]
            except Exception:
                raise ValueError(f"Could not export to CSV as the specified columns {self.export_cols} are incorrect")
        df.to_csv(self.csv_file_name, index=False)