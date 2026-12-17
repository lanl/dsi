# examples/developer/1.baseline.py
from dsi.core import Terminal

#optional parameters
#   debug = 0, 1, 2 (creates log file to analyze runtime)
#   backup_db = True/False (creates backup database prior to ingesting data)
#   runTable = True/False (creates a runTable to organize rows in all tables by ingest number)
base_terminal = Terminal(debug = 0, backup_db = False, runTable = False)

# all readers, writers and backends that can be loaded
for mod_type, modules in base_terminal.module_collection.items():
    print(mod_type, sorted(modules))
# backend ['denodo', 'duckdb', 'gufi', 'hpss', 'ndp', ...]
# reader ['bueno', 'cloverleaf', 'csv', 'dataframe', ...]
# writer ['csv', 'er_diagram', 'parquet', 'table_plot']

# the currently loaded backend (None until load_backend() is called)
print(base_terminal.loaded_backend)
