"""
Example 1: Basic Zenodo discovery and resource retrieval.

This example demonstrates:

- Initialize the Zenodo backend with an empty cache.
- Discover datasets using a Tier 1 keyword query.
- Select a record and retrieve its resources using a Tier 2 query.
- Inspect the cached tables.
"""

from dsi.backend.webserver.zenodo import Zenodo


def main():
    zenodo = Zenodo()

    try:
        print("\nZenodo backend initialized successfully.")

        print("\nInitial cached tables:")
        print(zenodo.list(collection=True))

        print("\nTier 1: Discover datasets")

        datasets = zenodo.query_artifacts({
            "keywords": "climate",
            "limit": 3,
        })

        print(
            datasets[
                ["dataset_id", "title", "resource_count"]
            ].head()
        )

        if datasets.empty:
            print("No datasets found.")
            return

        record_id = str(datasets.iloc[0]["dataset_id"])

        print(f"\nTier 2: Retrieve resources for {record_id}")

        resources = zenodo.query_artifacts({
            "record_id": record_id,
        })

        print(
            resources[
                ["dataset_id", "name", "format", "url_valid"]
            ].head()
        )

        print("\nCached table names:")
        print(zenodo.list(collection=True))

        print("\nTable list:")
        zenodo.list()

        print("\nCached datasets table:")
        print(zenodo.get_table("datasets").head())

        print("\nCached resources table:")
        print(zenodo.get_table("resources").head())

        print("\nTable shapes:")
        print("datasets:", datasets.shape)
        print("resources:", resources.shape)

        print("\nNumber of cached tables:")
        zenodo.num_tables()

    finally:
        zenodo.close()


if __name__ == "__main__":
    main()