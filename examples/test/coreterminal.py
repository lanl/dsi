from dsi.core import Terminal

'''This is an example workflow using core.py'''
a = Terminal(debug=0, backup_db=False, runTable=False)

''' Example uses of DSI readers. load_reader() runs the reader immediately and stores its data in active_metadata '''
# a.load_reader("Bueno", filenames=["bueno1.data", "bueno2.data"])
# a.load_reader("Hostname")

# a.load_reader("Schema", filename="example_schema.json")
a.load_reader("Schema", filename="yaml1_schema.json")
# a.load_reader("Schema", filename="yaml1_circular_schema.json")

a.load_reader("YAML1", filenames=["student_test1.yml", "student_test2.yml"])
# a.load_reader("TOML1", filenames=["results.toml", "results1.toml"], target_table_prefix="results")
# a.load_reader("Csv", filenames="yosemite5.csv")
# a.load_reader("Ensemble", filenames="wildfiredata.csv")
# a.load_reader("Cloverleaf", folder_path="../clover3d/")

# a.load_reader("DublinCore_Datacard", filenames="../wildfire/wildfire_dublin_core.xml")
# a.load_reader("Schema_Org_Datacard", filenames="../wildfire/wildfire_schema_org.json")
# a.load_reader("Google_Datacard", filenames="../wildfire/wildfire_google.yml")


''' Example of loading a DSI backend, and its data interactions: ingest, query, process '''
a.load_backend("Sqlite", filename="data.db")
# a.load_backend("DuckDB", filename="data.duckdb")
a.ingest()      # writes active_metadata into the loaded backend

# data = a.query("SELECT * FROM physics;")   # SQL query -> pandas DataFrame
# print(data)
# a.process()   # loads all backend data into active_metadata (needed before using writers on backend data)


''' Example uses of DSI writers. load_writer() writes out active_metadata immediately '''
# a.load_writer("Table_Plot", table_name="physics", filename="physics_plot.png", display_cols=["n", "p"])
# a.load_writer("ER_Diagram", filename="er_diagram.png")#, target_table_prefix="physics")
# a.load_writer("Csv", table_name="physics", filename="physics.csv")


''' Example of editing a table of data from a backend and overwriting the table '''
# a.display("physics")    # printing table data before updating

# data = a.get_table("physics") # data stored as a DataFrame
# data["new_col"] = 50    # new column to table
# data["a"] = 20          # updating existing column in table

# a.overwrite_table("physics", data)
# a.display("physics")    # has changed data now


''' Example uses of searching the backend with query(). Non-SQL inputs return a list of ValueObjects '''
## CELL match                       - return each cell which matches the search term
# data = a.query("5.5")
# for val in data:
#     print(val.t_name, val.c_name, val.value, val.row_num, val.type)

## RELATION match                   - return the rows that satisfy a condition on a column
# data = a.query("p > 100")
# for val in data:
#     print(val.t_name, val.c_name, val.value, val.row_num, val.type)


''' Example of printing table information '''
# a.list()
# a.num_tables()
# a.summary(table_name="physics")
# a.display(table_name="physics", num_rows=3)


''' Example use case: reading data from a backend and generating an ER Diagram and table plot from its metadata '''
# a.load_backend("Sqlite", filename="data.db")
# a.process()
# a.load_writer("Table_Plot", table_name="physics", filename="physics.png")
# a.load_writer("ER_Diagram", filename="er_diagram.pdf")#, target_table_prefix="physics")

a.close()
