import os
import shutil
from dsi.dsi import DSI

path = "./download_all/"

if os.path.exists(path):
    shutil.rmtree(path)

os.makedirs(path)

# Initialization only opens/validates a connection - no data is loaded yet
dsi = DSI(backend_name="Oceans11", workspace=path)

# Fetch every record in the catalog, bypassing other search filters
matches = dsi.query(download_all=True, collection=True)

# Drill into every matched record's own database. This downloads substantially
# more data than the targeted search examples - use a workspace with
# sufficient available storage.
for osti_id in matches["osti_id"]:
    dsi.query(dataset_id=osti_id)

# Save the records table as a db.
# Drilled-into database files should also be downloaded into workspace and linked by t2db_path.
dsi.process("sqlite", path + "oceans11_all.db")

dsi.summary()

dsi.close()
