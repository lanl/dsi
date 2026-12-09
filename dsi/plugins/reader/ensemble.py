from collections import OrderedDict
from math import isnan
from pandas import DataFrame, read_csv, concat

from dsi.plugins.reader import FileReader


class Ensemble(FileReader):
    """
    DSI Reader that loads ensemble simulation data stored in a CSV file.

    Designed to handle simulation outputs where each row represents an individual simulation run. 
    Specifically for single-run use cases when data is post-processed.

    Automatically generates a simulation metadata table to accompany the data.
    """
    def __init__(self, filenames, table_name = None, sim_table = True, **kwargs):
        """
        Initializes Ensemble Reader with user specified parameters.

        `filenames` : str or list of str
            Required input. One or more Ensemble data files in CSV format.
            All files must correspond to the same table.

        `table_name` : str, optional
            Optional name to assign to the table when loading the Ensemble data.
            If not provided, the default table name, 'Ensemble', will be used.

        `sim_table` : bool, default=True
            If True, creates a simulation metadata table (`sim_table`) where each row 
            in the input data table represents a separate simulation run.

            - Adds a new column to the input data to associate each row with its corresponding entry in the simulation table.

            If False, skips creation of the simulation table.
        """
        super().__init__(filenames, **kwargs)
        self.csv_data = OrderedDict()
        if isinstance(filenames, str):
            self.filenames = [filenames]
        else:
            self.filenames = filenames
        self.table_name = table_name
        self.sim_table = sim_table

    def add_rows(self) -> None:
        """ 
        Creates an OrderedDict representation of the Ensemble data to load into DSI.

        When sim_table = True, a sim_table Ordered Dict is created alongside the Ensemble data table OrderedDict.
        Both tables are nested within a larger OrderedDict.
        """
        if self.table_name is None:
            self.table_name = "Ensemble"

        total_df = DataFrame()
        for filename in self.filenames:
            temp_df = read_csv(filename)
            try:
                total_df = concat([total_df, temp_df], axis=0, ignore_index=True)
            except Exception:
                raise ValueError(f"Error in adding {filename} to existing Ensemble data. Please column names and data structure again.")
        
        if self.sim_table:
            total_df['sim_id'] = range(1, len(total_df) + 1)
            total_df = total_df[['sim_id'] + [col for col in total_df.columns if col != 'sim_id']]

        total_data = OrderedDict(total_df.to_dict(orient='list'))
        for col, coldata in total_data.items():  # replace NaNs with None
            total_data[col] = [None if isinstance(item, float) and isnan(item) else item for item in coldata]
        
        self.csv_data[self.table_name] = total_data
        
        if self.sim_table:
            sim_list = list(range(1, len(total_df) + 1))
            sim_dict = OrderedDict([('sim_id', sim_list)])
            self.csv_data["simulation"] = sim_dict

            relation_dict = OrderedDict([('primary_key', []), ('foreign_key', [])])
            relation_dict["primary_key"].append(("simulation", "sim_id"))
            relation_dict["foreign_key"].append((self.table_name, "sim_id"))
            self.csv_data["dsi_relations"] = relation_dict
       
        self.set_schema(self.csv_data)