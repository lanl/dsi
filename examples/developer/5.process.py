# examples/developer/5.process.py
from dsi.core import Terminal

terminal_process = Terminal()

# Run 3.schema.py so schema_data.db is not empty
terminal_process.load_backend("Sqlite", filename="schema_data.db")

# loads all data from the backend into the Terminal so writers can use it
terminal_process.process()

# writers run as soon as they are loaded
terminal_process.load_writer("Table_Plot", table_name="output", filename="output_plot.png")

terminal_process.load_writer("Csv", table_name="input", filename="input.csv")

# ER_Diagram writer requires GraphViz to be installed
# pip install graphviz
terminal_process.load_writer("ER_Diagram", filename="er_diagram.png")

terminal_process.close()
