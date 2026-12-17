# examples/developer/3.schema.py
from dsi.core import Terminal

terminal = Terminal()

terminal.load_reader("Schema", filename="../clover3d/schema.json")

terminal.load_reader("Cloverleaf", folder_path="../clover3d/")

terminal.load_backend("Sqlite", filename="schema_data.db")

terminal.ingest()

# writers run as soon as they are loaded
terminal.load_writer("ER_Diagram", filename="er_diagram.png")

terminal.close()
