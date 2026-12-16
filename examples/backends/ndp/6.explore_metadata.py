# examples/ndp/6.explore_metadata.py
"""
Explore available organizations, tags, and formats from search results.
Useful for discovering valid filter values before making targeted queries.
"""

import pandas as pd

from dsi.dsi import DSI

def main():
    # Query broadly to get a sample of datasets
    print("Loading sample datasets...")
    dsi = DSI(backend_name="NDP")
    dsi.query(keywords="climate", limit=50)

    # Get the datasets table
    datasets_df = dsi.get_table("datasets", collection=True)

    # Explore available organizations
    print("\n=== Available Organizations ===")
    print("Top 10 organizations by dataset count:")
    orgs = datasets_df['organization'].value_counts().head(10)
    print(orgs)

    # Explore available tags
    print("\n=== Available Tags ===")
    all_tags = []
    for tag_str in datasets_df['tags']:
        if tag_str:
            all_tags.extend(tag_str.split(','))

    unique_tags = sorted(set(tag.strip() for tag in all_tags))
    print(f"Found {len(unique_tags)} unique tags")
    print("First 20 tags:", unique_tags[:20])

    # Explore available resource formats by drilling into a sample of
    # datasets with resources (each dataset_id drill-down is its own remote call)
    print("\n=== Available Resource Formats (sample of up to 10 datasets) ===")
    sample_ids = datasets_df[datasets_df['num_resources'] > 0]['id'].head(10)

    all_formats = []
    for dataset_id in sample_ids:
        resources = dsi.query(dataset_id=dataset_id, collection=True)
        if resources is not None and not resources.empty and 'format' in resources.columns:
            all_formats.extend(resources['format'].tolist())

    if all_formats:
        print("Formats by resource count (sample):")
        print(pd.Series(all_formats).value_counts())
    else:
        print("No resources found in sampled datasets.")

    dsi.close()

if __name__ == "__main__":
    main()
