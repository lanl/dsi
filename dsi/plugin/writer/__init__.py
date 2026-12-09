from dsi.plugin import Plugin

class FileWriter(Plugin):
    """
    FileWriters keep information about the file that they are ingesting, namely absolute path and hash.
    """
    def __init__(self, **kwargs):
        super().__init__(**kwargs)