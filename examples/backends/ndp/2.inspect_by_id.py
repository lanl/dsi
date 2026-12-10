# examples/ndp/2.inspect_by_id.py
"""
Tiered query example: direct dataset lookup, then drilling into
that dataset's resources.
"""

from dsi.dsi import DSI

def main():
    dataset_id = "eef10919-9caf-4a78-9e08-10403ca50d82"

    dsi = DSI(backend_name="NDP")

    # Direct dataset ID lookup -> adds one row to the 'datasets' table
    dsi.query(id=dataset_id)

    print(f"\nDataset ID: '{dataset_id}'")

    print("\nAvailable tables after the lookup:")
    dsi.list()

    print("\nDatasets Table Summary:")
    dsi.summary(table_name='datasets')

    print("\nDataset Details (Selected Columns):")
    dsi.display('datasets', display_cols=['id', 'title', 'organization', 'creator', 'num_resources'])

    # Drill into this dataset's resources -> creates a dedicated
    # '<dataset_name>_resources' table
    dsi.query(dataset_id=dataset_id)

    print("\nAvailable tables after the drill-down:")
    dsi.list()

    resource_table = next(name for name in dsi.list(collection=True) if name != 'datasets')

    print(f"\n{resource_table} Table Summary:")
    dsi.summary(table_name=resource_table)

    print(f"\n{resource_table} (Selected Columns):")
    dsi.display(resource_table, num_rows=5, display_cols=['resource_name', 'format', 'size', 'url'])

    dsi.close()

if __name__ == "__main__":
    main()
