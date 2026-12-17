# examples/developer/2.ingest.py
from dsi.core import Terminal

terminal_ingest = Terminal()

# load_reader() reads the data right away and stores it in the Terminal
terminal_ingest.load_reader("Cloverleaf", folder_path="../clover3d/")

terminal_ingest.load_backend("Sqlite", filename="data.db")

# writes all data read so far into the loaded backend
terminal_ingest.ingest()

terminal_ingest.close()
