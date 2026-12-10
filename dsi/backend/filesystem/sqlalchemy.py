# from typing import List
# from typing import Optional
# from sqlalchemy import ForeignKey
# from sqlalchemy import String
# from sqlalchemy.orm import DeclarativeBase
# from sqlalchemy.orm import Mapped
# from sqlalchemy.orm import mapped_column
# from sqlalchemy.orm import relationship
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from dsi.backend.filesystem import Filesystem

class SqlAlchemy(Filesystem):
    filename = "sqlite:///fs.db"
    engine = None
    read_only = False

    def __init__(self, filename, base=None, **kwargs):
        self.filename = filename
        self.engine = create_engine(filename, echo=True)
        # base.metadata.create_all(self.engine)

    def validate_connection(self):
        pass

    def ingest_artifacts(self, artifact_list):
        with Session(self.engine) as session:
            session.add_all(artifact_list)
            session.commit()

    def query_artifacts(self, stmt):
        results = []
        with Session(self.engine) as session:
            for obj in session.scalars(stmt):
                results.append(obj)

        return results

    def process_artifacts(self, **kwargs):
        pass
    
    def get_table(self, table_name, **kwargs):
        pass

    def get_schema(self):
        pass
    
    ## DEPRECATING SOON
    def find(self, query_object, **kwargs):
        pass
    
    ## DEPRECATING SOON
    def find_table(self, query_object, **kwargs):
        pass

    ## DEPRECATING SOON
    def find_column(self, query_object, **kwargs):
        pass
    
    def find_cell(self, query_object, **kwargs):
        pass

    def find_relation(self, column_name, relation, **kwargs):
        pass

    def list(self, **kwargs):
        pass

    def num_tables(self, **kwargs):
        pass

    def display(self, table_name, **kwargs):
        pass

    def summary(self, table_name, **kwargs):
        pass

    def overwrite_table(self, table_name, collection, **kwargs):
        pass

    def close(self):
        if self.engine:
            self.engine.dispose()
