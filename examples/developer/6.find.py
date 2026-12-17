# examples/developer/6.find.py
from dsi.core import Terminal

terminal_find = Terminal()

# Run 3.schema.py so schema_data.db is not empty
terminal_find.load_backend("Sqlite", filename="schema_data.db")

# Passing a non-SQL input to query() searches the backend and returns a list of ValueObjects

## CELL match                       - return each row with a cell that matches the search term
data = terminal_find.query("rectangle")
for val in data:
    print(val.t_name, val.c_name, val.value, val.row_num, val.type)

## RELATION match                   - return each row that satisfies a condition on a column
data = terminal_find.query("state2_density > 5")
for val in data:
    print(val.t_name, val.c_name, val.value, val.row_num, val.type)

terminal_find.close()
