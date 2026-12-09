from collections import OrderedDict
from math import isnan
from pandas import DataFrame, read_csv, concat

from dsi.plugins.reader import FileReader


class Csv_Reader(FileReader):
    """
    A DSI Reader that reads in CSV data
    """
    def __init__(self, filenames, table_name = None, **kwargs):
        """
        Initializes the CSV Reader with user specified filenames and optional table_name.

        `filenames` : str or list of str
            Required. One or more CSV file paths to be loaded into DSI.
            If multiple files are provided, all data must correspond to the same table.

        `table_name` : str, optional
            Optional name to assign to the loaded table.
            If not provided, DSI will default to using "Csv" as the table name.
        """
        super().__init__(filenames, **kwargs)
        self.csv_data = OrderedDict()
        if isinstance(filenames, str):
            self.filenames = [filenames]
        else:
            self.filenames = filenames
        self.table_name = table_name

    def add_rows(self) -> None:
        """ Adds a list containing one or more rows of the CSV along with file_info to output. """

        total_df = DataFrame()
        for filename in self.filenames:
            temp_df = read_csv(filename)
            try:
                total_df = concat([total_df, temp_df], axis=0, ignore_index=True)
            except Exception:
                raise TypeError(f"Error in adding {filename} to the existing csv data. Please recheck column names and data structure")

        table_data = OrderedDict(total_df.to_dict(orient='list'))
        for col, coldata in table_data.items():  # replace NaNs with None
            table_data[col] = [None if isinstance(item, float) and isnan(item) else item for item in coldata]
        
        if self.table_name is not None:
            self.csv_data[self.table_name] = table_data
        else:
            self.csv_data = table_data
        
        self.set_schema(self.csv_data)