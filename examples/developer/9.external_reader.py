# examples/developer/9.external_reader.py
from dsi.core import Terminal

term = Terminal()

# First input is the module type: 'reader', 'writer' or 'backend'
# Second input is name of the Python class containing the reader/writer
# Third input is full filepath to the python file 
term.add_external_python_module('reader', 'TextFile', '../test/text_file_reader.py')

print(sorted(term.module_collection['reader'])) # now includes 'textfile'

# Name must match the class name in the external file (not case-sensitive)
term.load_reader("TextFile", filenames="../test/test.txt")

term.load_backend("Sqlite", filename="text_data.db")

term.ingest()

term.display("people") #name of the table created in the TextFile external reader

term.close()
