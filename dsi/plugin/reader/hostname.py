import socket

from dsi.plugin.reader import Environment


class Hostname(Environment):
    """
    An example Environment implementation.

    This plugin collects the hostname of the machine, and couples this with the POSIX
    information gathered by the Environment base class.
    """

    def __init__(self, **kwargs) -> None:
        super().__init__()

    def add_rows(self) -> None:
        self.posix_info["hostname"] = [socket.gethostname()]
        self.set_schema(self.posix_info)
