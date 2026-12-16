import os
import shutil
from dsi.dsi import DSI

path = "./title/"

# If the directory exists, delete it and all its contents
if os.path.exists(path):
    shutil.rmtree(path)

# Create the directory (fresh)
os.makedirs(path)

# Initialization only opens/validates a connection - no data is loaded yet
dsi = DSI(backend_name="Oceans11", workspace=path)

# Search by title field
matches = dsi.query(title="monopoly", rows=10, collection=True)

# Drill into each matched record so the SQLite file saved below still
# includes that data, same end result as before
for osti_id in matches["osti_id"]:
    dsi.query(dataset_id=osti_id)

# save the results as a db
dsi.process("sqlite", path + "monopoly_search.db")

dsi.summary()

dsi.close()
