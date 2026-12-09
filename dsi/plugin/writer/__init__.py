from abc import ABC, abstractmethod
from dsi.plugin import Plugin

class FileWriter(Plugin, ABC):
    """
    FileWriters keep information about the file that they are ingesting, namely absolute path and hash.
    """
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    @abstractmethod
    def get_rows(self, collection) -> None:
        pass