import re

from dsi.plugins.writer import FileWriter

class ER_Diagram(FileWriter):
    """
    DSI Writer that generates an ER Diagram from the current data in the DSI abstraction
    """
    def __init__(self, filename, target_table_prefix = None, max_cols = None, **kwargs):
        """
        Initializes the ER Diagram writer

        `filename` : str
            File name for the generated ER diagram. Supported formats are .png, .pdf, .jpg, or .jpeg.

        `target_table_prefix` : str, optional
            If provided, filters the ER Diagram to only include tables whose names begin with this prefix.

            - Ex: If prefix = "student", only "student__address", "student__math", "student__physics" tables are included

        `max_cols` : int, optional, default None
            If provided, limits the number of columns displayed for each table in the ER Diagram.
            If relational data is included, this must be >= number of primary and foreign keys for a table.
        """
        super().__init__(filename, **kwargs)
        self.output_filename = filename
        self.target_table_prefix = target_table_prefix
        self.max_cols = max_cols

    def graphviz_name(self, name) -> str:
        """ Converts non-alphanumeric characters in a table/col name to underscores"""
        return re.sub(r'[^a-zA-Z0-9_]', '_', name)

    def get_rows(self, collection) -> None:
        """
        Generates the ER Diagram from the given DSI data collection.

        `collection` : OrderedDict
            The internal DSI abstraction. This is a nested OrderedDict where:
                - Top-level keys are table names.
                - Each value is another OrderedDict representing the table's data (with column names as keys and lists of values).
        """
        file_type = ".png"
        if len(self.output_filename) > 4 and self.output_filename[-4:] in [".png", ".pdf", ".jpg"]:
            file_type = self.output_filename[-4:]
            self.output_filename = self.output_filename[:-4]
        elif len(self.output_filename) > 5 and self.output_filename[-5:] == ".jpeg":
            file_type = self.output_filename[-5:]
            self.output_filename = self.output_filename[:-5]
        elif len(self.output_filename) > 4 and self.output_filename[-4:] == ".svg":
            raise RuntimeError("ER Diagram writer cannot generate a .SVG file due to issue with graphviz")

        if self.target_table_prefix is not None and not any(self.target_table_prefix in element for element in collection.keys()):
            raise ValueError(f"The target_table_prefix '{self.target_table_prefix}' does not exist. Please enter a valid prefix for table names.")
        
        manual_dot = False
        try: from graphviz import Digraph
        except ModuleNotFoundError: 
            manual_dot = True
            import subprocess
            import os

        if manual_dot:
            dot_file = open(self.output_filename + ".dot", "w")
            dot_file.write("digraph workflow_schema { ")
            if self.target_table_prefix is not None:
                dot_file.write(f'label="ER Diagram for {self.target_table_prefix} tables"; labelloc="t"; ')
            dot_file.write("node [shape=plaintext]; dpi=300 rankdir=LR splines=true overlap=false ")
        else:
            dot = Digraph('workflow_schema', format = file_type[1:])
            if self.target_table_prefix is not None:
                dot.attr(label = f'ER Diagram for {self.target_table_prefix} tables', labelloc='t')
            dot.attr('node', shape='plaintext')
            dot.attr(dpi='300', rankdir='LR', splines='true', overlap='false')

        num_tbl_cols = 1
        for tableName, tableData in collection.items():
            if tableName == "dsi_relations" or tableName == "sqlite_sequence":
                continue
            elif self.target_table_prefix is not None and self.target_table_prefix not in tableName:
                continue
            
            html_table = ""
            if manual_dot:
                html_table = f"{tableName} [label="
            html_table += f"<<TABLE CELLSPACING=\"0\"><TR><TD COLSPAN=\"{num_tbl_cols}\"><B>{tableName}</B></TD></TR>"
            
            col_list = list(tableData.keys())
            if tableName == "dsi_units":
                col_list = ["table_name", "column_name", "unit"]
            if self.max_cols is not None:
                if "dsi_relations" in collection.keys():
                    fk_cols = [t[1] for t in collection["dsi_relations"]["foreign_key"] if t[0] == tableName]
                    pk_cols = [t[1] for t in collection["dsi_relations"]["primary_key"] if t[0] == tableName]
                    rel_cols = set(pk_cols + fk_cols)

                    if rel_cols:
                        if len(rel_cols) > self.max_cols:
                            raise ValueError("max_cols input must be >= to the number of primary/foreign key columns.")
                        other_cols = [col for col in col_list if col not in rel_cols]
                        combined = list(rel_cols) + other_cols[:self.max_cols - len(rel_cols)]
                        col_list = [k for k in col_list if k in combined]
                col_list = col_list[:self.max_cols]
                if len(tableData.keys()) > self.max_cols:
                    col_list.append("...")

            curr_row = 0
            inner_brace = 0
            for col_name in col_list:
                if curr_row % num_tbl_cols == 0:
                    inner_brace = 1
                    html_table += "<TR>"
                html_table += f"<TD PORT=\"{self.graphviz_name(col_name)}\">{col_name}</TD>"
                curr_row += 1
                if curr_row % num_tbl_cols == 0:
                    inner_brace = 0
                    html_table += "</TR>"
            
            if inner_brace:
                html_table += "</TR>"
            html_table += "</TABLE>>"

            if manual_dot: dot_file.write(html_table+"]; ")
            else: dot.node(tableName, label = html_table)

        if "dsi_relations" in collection.keys():
            for f_table, f_col in collection["dsi_relations"]["foreign_key"]:
                if self.target_table_prefix is not None and f_table is not None and self.target_table_prefix not in f_table:
                    continue
                if f_table is not None:
                    foreignIndex = collection["dsi_relations"]["foreign_key"].index((f_table, f_col))
                    fk_string = f"{f_table}:{self.graphviz_name(f_col)}"
                    pk_tuple = collection['dsi_relations']['primary_key'][foreignIndex]
                    pk_string = f"{pk_tuple[0]}:{self.graphviz_name(pk_tuple[1])}"
                    
                    if manual_dot: dot_file.write(f"{pk_string} -> {fk_string}; ")
                    else: dot.edge(pk_string, fk_string)

        if manual_dot:
            dot_file.write("}")
            dot_file.close()
            try:
                subprocess.run(["dot", "-T", file_type[1:], "-o", self.output_filename + file_type, self.output_filename + ".dot"])
                os.remove(self.output_filename + ".dot")
            except Exception as e:
                if "No such file or directory: 'dot'" in str(e):
                    raise OSError("Graphviz executable must be downloaded to global environment using sudo or homebrew.") from None
                raise RuntimeError(str(e)) from None
        else:
            try:
                dot.render(self.output_filename, cleanup=True)
            except Exception as e:
                if "failed to execute PosixPath('dot'), make sure the Graphviz executables" in str(e):
                    raise OSError("Graphviz executable must be downloaded to global environment using sudo or homebrew.") from None
                raise RuntimeError(str(e)) from None
