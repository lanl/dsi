from abc import ABC, abstractmethod
from pandas import DataFrame
from collections import OrderedDict
from os.path import abspath
from hashlib import sha1
from getpass import getuser
import os

from dsi.plugin import StructuredMetadata


class FileReader(StructuredMetadata, ABC):
    """
    FileReaders keep information about the file that they are ingesting, namely absolute path and hash.
    """

    def __init__(self, filenames, **kwargs):
        super().__init__(**kwargs)
        if isinstance(filenames, str):
            self.filenames = [filenames]
        elif isinstance(filenames, list):
            self.filenames = filenames
        elif isinstance(filenames, (dict, DataFrame)):
            self.filenames = filenames
        else:
            raise TypeError
        self.file_info = {}
        for filename in self.filenames:
            sha = sha1(open(filename, 'rb').read())
            self.file_info[abspath(filename)] = sha.hexdigest()

    @abstractmethod
    def add_rows(self) -> None:
        pass

    def store_dict(self, reader_name: str, data_dict: dict, expected_columns: list[str]) -> OrderedDict:
        data_dict = {k.lower(): v for k, v in data_dict.items()} # convert keys to lowercase
        if all(isinstance(val, list) for val in data_dict.values()):
            extra = set(data_dict.keys()) - set(expected_columns)
            if extra:
                raise ValueError(f"Input dictionary for {reader_name} data card reader has extra columns: {', '.join(extra)}")
            
            reordered_dict = OrderedDict((k, data_dict[k]) for k in expected_columns if k in data_dict)
            max_len = max(len(values) for values in reordered_dict.values())
            for value in reordered_dict.values():
                value.extend([None] * (max_len - len(value)))

            return reordered_dict
        elif not any(isinstance(val, (dict,list)) for val in data_dict.values()): # checking if single dict with scalar values (no nested dicts or lists)
            extra = set(data_dict.keys()) - set(expected_columns)
            if extra:
                raise ValueError(f"Input dictionary for {reader_name} data card reader has extra columns: {', '.join(extra)}")
            
            reordered_dict = OrderedDict((k, [data_dict[k]]) for k in expected_columns if k in data_dict) # make each value a list not scalar value
            return reordered_dict
        else:
            raise ValueError("Input dictionary must represent one table of data.")

    def store_dataframe(self, reader_name: str, data_df: DataFrame, expected_columns: list[str]) -> OrderedDict:
        df_cols = set(data_df.columns.str.lower())
        extra = df_cols - set(expected_columns)
        if extra:
            raise ValueError(f"Input DataFrame for {reader_name} data card reader has extra columns: {', '.join(extra)}")
        
        result = OrderedDict(
            (col, data_df[col].tolist() if col in df_cols else [])
            for col in expected_columns
        )

        max_len = max(len(values) for values in result.values())
        for value in result.values():
            value.extend([None] * (max_len - len(value)))
        
        return result

    def check_type(self, text):
        """
        **Internal helper function** 
        
        Function tests input text and returns a predicted compatible SQL Type

        `text`: text string

        `return`: string returned as int, float or still a string
        """
        try:
            _ = int(text)
            return int(text)
        except ValueError:
            try:
                _ = float(text)
                return float(text)
            except ValueError:
                return text


class CollectionReader(StructuredMetadata, ABC):
    """
    CollectionReader parent class. Keeps information about the data that
    is being ingested, namely its type and structure.
    """
    def __init__(self, collections, **kwargs):
        super().__init__(**kwargs)
        self.input_dict = collections

    @abstractmethod
    def add_rows(self) -> None:
        pass


class Environment(StructuredMetadata, ABC):
    """
    Environment Plugins inspect the calling process' context.

    Environments assume a POSIX-compliant filesystem and always collect UID/GID
    information.
    """

    def __init__(self):
        super().__init__()
        # Get POSIX info
        self.posix_info = OrderedDict()
        self.posix_info['uid'] = [os.getuid()]
        self.posix_info['effective_gid'] = [os.getgid()]
        self.posix_info['moniker'] = [getuser()]
        self.posix_info['gid_list'] = [os.getgrouplist(getuser(), os.getgid())]

    @abstractmethod
    def add_rows(self) -> None:
        pass
