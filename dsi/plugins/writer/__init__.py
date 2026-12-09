from dsi.plugins.metadata import StructuredMetadata

class FileWriter(StructuredMetadata):
    """
    FileWriters keep information about the file that they are ingesting, namely absolute path and hash.
    """
    def __init__(self, filenames, **kwargs):
        super().__init__(**kwargs)
        if isinstance(filenames, str):
            self.filenames = [filenames]
        elif isinstance(filenames, list):
            self.filenames = filenames
        else:
            raise TypeError