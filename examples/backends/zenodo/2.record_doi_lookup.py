"""
Example 2: Retrieve Zenodo resources by record ID and DOI.

This example demonstrates:

- Tier 2 resource retrieval using a record ID.
- Tier 2 resource retrieval using a DOI.
- Retrieval using multiple record IDs.
- Automatic resource URL validation.

Each dictionary query returns one pandas DataFrame
and updates the corresponding cached table.
"""

from dsi.backend.webserver.zenodo import Zenodo


def show_resources(title, resources):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)

    if resources.empty:
        print("No valid resources found.")
        return

    display_cols = [
        "resource_id",
        "dataset_id",
        "name",
        "format",
        "size",
        "download_url",
        "url_valid",
    ]

    print(resources[display_cols].to_string(index=False))

    print("\nNumber of resources:", len(resources))
    print("Table name:", resources.attrs.get("table_name"))


def main():
    zenodo = Zenodo()

    try:
        record_id = "16537543"
        doi = "10.5281/zenodo.16537543"

        record_resources = zenodo.query_artifacts({
            "record_id": record_id,
        })

        show_resources(
            "Resources retrieved using record ID",
            record_resources,
        )

        doi_resources = zenodo.query_artifacts({
            "doi": doi,
        })

        show_resources(
            "Resources retrieved using DOI",
            doi_resources,
        )

        print("\nCompare record ID and DOI results:")

        if not record_resources.empty and not doi_resources.empty:
            record_urls = set(record_resources["download_url"])
            doi_urls = set(doi_resources["download_url"])

            print("Record ID resource URLs:", len(record_urls))
            print("DOI resource URLs:", len(doi_urls))
            print("Matching URLs:", record_urls == doi_urls)
        else:
            print("Comparison unavailable because a result is empty.")

        multiple_resources = zenodo.query_artifacts({
            "record_id": ["16537543", "16537545"],
        })

        show_resources(
            "Resources retrieved using multiple record IDs",
            multiple_resources,
        )

        print("\nCached tables:")
        zenodo.list()

        print("\nNumber of cached tables:")
        zenodo.num_tables()

    finally:
        zenodo.close()


if __name__ == "__main__":
    main()