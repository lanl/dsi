from collections import OrderedDict
from dsi.plugins.plugin import Plugin
import inspect

class StructuredMetadata(Plugin):
    """ plugin superclass that provides handy methods for structured data """

    def __init__(self, **kwargs):
        """
        Initializes StructuredMetadata class with an output collector (Ordered Dictionary)
        """
        self.output_collector = OrderedDict()
        self.table_cnt = None # schema not set until pack_header

    def set_schema(self, collection) -> None:
        """
        **Use this if data in a Reader's ``add_rows()`` is structured as an OrderedDict()**

        `collection` : OrderedDict
            The plugin's data structure (with data) passed from a plugin.

            - If collection only contains one table, the data will be wrapped in another OrderedDict,
                where the plugin's class name is the table name key.
        """
        # Finds file_reader class that called set_schema and assigns that as table_name for this data
        if not isinstance(collection[next(iter(collection))], OrderedDict):
            caller_frame = inspect.stack()[1]
            tableName = caller_frame.frame.f_locals.get('self', None).__class__.__name__
            self.output_collector[tableName] = collection
        else:
            self.output_collector = collection
        self.table_cnt = len(collection.keys())

    def set_schema_2(self, collection) -> None:
        """
        **Use this if data in a Reader's ``add_rows()`` is structured as an OrderedDict()**

        `collection` : OrderedDict
            The plugin's data structure (with data) passed from a plugin.

            - If collection only contains one table, the data will be wrapped in another OrderedDict,
              where the plugin's class name is the table name key.
        """
        self.set_schema(collection)