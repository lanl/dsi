from collections import OrderedDict
from pandas import DataFrame

from dsi.plugins.reader import CollectionReader


class Dataframe(CollectionReader):
    """A Plugin to capture data from a Pandas DataFrame that must represent a single table."""
    def __init__(self, collection, table_name, **kwargs) -> None:
        super().__init__(collection, **kwargs)
        if not isinstance(self.input_dict, DataFrame):
            raise TypeError("Input must be a pandas DataFrame")
        self.table_name = table_name

    def add_rows(self) -> None:
        """Reads the input Pandas DataFrame and stores it as one table."""
        try:
            ordered_df = OrderedDict((col, self.input_dict[col].tolist()) for col in self.input_dict.columns)
            self.set_schema(OrderedDict([(self.table_name, ordered_df)]))
        except Exception:
            raise ValueError("Error reading in the pandas DataFrame into DSI.")
