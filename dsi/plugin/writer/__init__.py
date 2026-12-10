from abc import ABC, abstractmethod
from dsi.plugin import Plugin

class FileWriter(Plugin, ABC):
    """
    Base class for DSI writers, which export data from DSI to an output file.
    """
    @abstractmethod
    def __init__(self, filename, **kwargs):
        pass

    @abstractmethod
    def get_rows(self, collection) -> None:
        pass