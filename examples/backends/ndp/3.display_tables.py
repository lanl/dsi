# examples/ndp/3.display_tables.py
"""
Using display() to view table data with various column selections.
"""

from dsi.dsi import DSI

def main():
    # Search for forest datasets tagged with lidar
    dsi = DSI(backend_name="NDP")
    dsi.query(keywords="forest", tags=["lidar"], limit=20)

    # Display datasets with all columns (default)
    print("\nDatasets Table (All Columns - Default):")
    dsi.display('datasets', num_rows=3)

    # Display datasets with minimal selection
    print("\nDatasets (Minimal Selection):")
    dsi.display('datasets', num_rows=3,
                display_cols=['id', 'name', 'title', 'organization'])

    # Display datasets with extended metadata
    print("\nDatasets (Extended Metadata):")
    dsi.display('datasets', num_rows=3,
                display_cols=['id', 'title', 'organization', 'creator',
                             'created', 'modified', 'num_resources'])

    # Drill into the first dataset with resources to get a resources table
    datasets_df = dsi.get_table('datasets', collection=True)
    with_resources = datasets_df[datasets_df['num_resources'] > 0]
    if with_resources.empty:
        print("\nNo datasets in this query had resources to drill into.")
        dsi.close()
        return

    target_id = with_resources.iloc[0]['id']
    dsi.query(dataset_id=target_id)
    resource_table = next(name for name in dsi.list(collection=True) if name != 'datasets')

    # Display resources with all columns (default)
    print(f"\n{resource_table} Table (All Columns - Default):")
    dsi.display(resource_table, num_rows=5)

    # Display resources with minimal selection
    print(f"\n{resource_table} (Minimal Selection):")
    dsi.display(resource_table, num_rows=5,
                display_cols=['resource_id', 'resource_name', 'format', 'url'])

    # Display resources with extended metadata
    print(f"\n{resource_table} (Extended Metadata):")
    dsi.display(resource_table, num_rows=5,
                display_cols=['resource_id', 'resource_name', 'format',
                             'size', 'issue_date', 'dataset_title'])

    dsi.close()

if __name__ == "__main__":
    main()
