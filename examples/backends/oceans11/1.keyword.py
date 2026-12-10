import os
import shutil
from dsi.dsi import DSI

path = "./keyword/"

# If the directory exists, delete it and all its contents
if os.path.exists(path):
    shutil.rmtree(path)

# Create the directory (fresh)
os.makedirs(path)

# Initialization only opens/validates a connection - no data is loaded yet
dsi = DSI(backend_name="Oceans11", workspace=path)

# Search by keyword - populates/merges into 'records' and 'filesystem'
matches = dsi.query(q="heat", rows=5, collection=True)

# Drill into each matched record's own database so the SQLite file saved
# below still includes that data, same end result as before
for osti_id in matches["osti_id"]:
    dsi.query(dataset_id=osti_id)

# save the results as a db
dsi.process("sqlite", path + "heat_search.db")
# list the number of resulting entries
dsi.list()

# list the corresponding records
df = dsi.get_table("records", collection=True)

# print the metadata fields: osti_id, title and publication_date
print(df[["osti_id", "title", "publication_date"]].head())

dsi.close()
