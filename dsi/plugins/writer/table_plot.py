import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from dsi.plugins.writer import FileWriter

class Table_Plot(FileWriter):
    """
    DSI Writer that plots all numeric column data for a specified table
    """
    def __init__(self, table_name, filename, display_cols = None, **kwargs):
        """
        Initializes the Table Plot writer with specified inputs

        `table_name` : str
            Name of the table to plot

        `filename` : str
            Name of the output file where the generated plot will be saved.
        
        `display_cols`: list of str, optional, default is None.
            A list of column names to include in the plot. All included columns must contain
            numerical data. 
            
            If None (default), all numerical columns in the specified table will be plotted.
        """
        super().__init__(filename, **kwargs)
        self.output_name = filename
        self.table_name = table_name
        self.display_cols = display_cols

    def get_rows(self, collection) -> None:
        """
        Generates a plot of a specified table from the given DSI data collection.

        `collection` : OrderedDict
            The internal DSI abstraction. This is a nested OrderedDict where:
                - Top-level keys are table names.
                - Each value is another OrderedDict representing the table's data (with column names as keys and lists of values).
        """
        if self.table_name not in collection.keys():
            raise KeyError(f"{self.table_name} does not exist in memory")
        if self.table_name in ["dsi_units", "dsi_relations", "sqlite_sequence"]:
            raise RuntimeError("Cannot plot the units or relations table")
        if self.display_cols is not None and not set(self.display_cols).issubset(set(collection[self.table_name].keys())):
            raise ValueError(f"Input list of columns to plot for {self.table_name} is invalid")
        
        numeric_cols = []
        not_plot_cols = []
        run_table_timesteps = []
        col_len = None
        for colName, colData in collection[self.table_name].items():
            if self.display_cols is not None and colName not in self.display_cols:
                continue
            if colName == "run_id":
                if len(colData) == len(set(colData)):
                    run_dict = collection["runTable"]
                    for id in colData:
                        if id in run_dict['run_id']:
                            id_index = run_dict['run_id'].index(id)
                            run_table_timesteps.append(run_dict['run_timestamp'][id_index])
                        else:
                            run_table_timesteps = []
                            continue
                continue

            if col_len is None:
                col_len = len(colData)
            if not any(isinstance(item, str) for item in colData):
                all_num_col = [0 if item is None else item for item in colData]
                unit = ""
                if colName in collection.get("dsi_units", {}).get(self.table_name, {}):
                        unit = collection["dsi_units"][self.table_name][colName]
                        unit = f" ({unit})"
                numeric_cols.append((colName + unit, all_num_col))
            elif self.display_cols is not None and colName in self.display_cols:
                not_plot_cols.append(colName)

        if len(run_table_timesteps) > 0:
            sim_list = run_table_timesteps
        else:
            sim_list = list(range(1, col_len + 1))

        plt.clf()
        for colName, colData in numeric_cols:
            plt.plot(sim_list, colData, label = colName)
        plt.xticks(sim_list)
        if len(run_table_timesteps) > 0:
            plt.xlabel("Timestamp")
        else:
            plt.xlabel("Row Number")
        plt.ylabel("Units")
        plt.title(f"{self.table_name} Values")
        plt.legend()
        plt.savefig(self.output_name, bbox_inches='tight')
        plt.close('all')

        if len(not_plot_cols) > 1:
            print(f"WARNING: Cannot plot {not_plot_cols} as they are non-numeric")
        elif len(not_plot_cols) == 1:
            print(f"WARNING: Cannot plot {not_plot_cols} as it is non-numeric")