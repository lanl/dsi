"""
Example 1: Basic RCSBPDB dataset discovery.

This example demonstrates:

- Initialize the RCSBPDB backend with an empty cache.
- Discover PDB entries using a Tier 1 keyword query.
- Inspect the returned DataFrame and cached table.
- List and summarize cached tables.
"""

from dsi.backend.webserver.rcsbpdb import RCSBPDB


def main():
    pdb = RCSBPDB()

    try:
        print("\nRCSBPDB backend initialized successfully.")

        print("\nInitial cached tables:")
        print(pdb.list(collection=True))

        print("\nInitial table count:")
        pdb.num_tables()

        print("\nTier 1: Discover PDB entries")

        datasets = pdb.query_artifacts({
            "keywords": "genomics",
            "limit": 5,
        })

        table_name = datasets.attrs["table_name"]

        print("\nCached table:", table_name)
        print("Returned DataFrame shape:", datasets.shape)

        if "status" in datasets.columns:
            print("\nQuery returned an error table:")
            print(datasets)
            return

        if datasets.empty:
            print("\nNo PDB datasets found.")
            return

        print("\nDataset discovery results:")

        print(
            datasets[
                [
                    "dataset_id",
                    "doi",
                    "title",
                    "experimental_method",
                    "resource_count",
                ]
            ].to_string(index=False)
        )

        print("\nAvailable cached tables:")
        pdb.list()

        print("\nNumber of cached tables:")
        pdb.num_tables()

        print("\nDataset table summary:")
        print(pdb.summary(table_name))

    finally:
        pdb.close()


if __name__ == "__main__":
    main()