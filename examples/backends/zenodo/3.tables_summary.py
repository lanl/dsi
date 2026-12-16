"""
Example 3: Explore Zenodo cached tables and schema.

This example demonstrates:

- Tier 1 and Tier 2 dictionary queries.
- list(collection=True)
- list()
- num_tables()
- get_table()
- summary()
- display()
- get_schema()
"""

from dsi.backend.webserver.zenodo import Zenodo


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def main():
    zenodo = Zenodo()

    try:
        section("Initial number of cached tables")
        print("Returned count:", zenodo.num_tables())

        section("Tier 1: Discover datasets")

        datasets = zenodo.query_artifacts({
            "keywords": "battery materials",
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

        section("Tier 2: Retrieve resources")

        resources = zenodo.query_artifacts({
            "record_id": record_id,
        })

        print("Resources retrieved:", len(resources))

        section("Cached table names")
        print(zenodo.list(collection=True))

        section("List cached tables")
        zenodo.list()

        section("Number of cached tables")
        count = zenodo.num_tables()
        print("Returned count:", count)

        section("Summary of all cached tables")

        summary = zenodo.summary()

        if summary:
            print("Table names:", summary[0])

            for table_summary in summary[1:]:
                print(table_summary.to_string(index=False))

        section("Summary of datasets table")
        print(zenodo.summary("datasets"))

        section("Summary of resources table")
        print(zenodo.summary("resources"))

        section("Display selected dataset columns")

        print(
            zenodo.display(
                "datasets",
                num_rows=3,
                display_cols=[
                    "dataset_id",
                    "doi",
                    "title",
                    "resource_count",
                    "usability_label",
                ],
            )
        )

        section("Display selected resource columns")

        print(
            zenodo.display(
                "resources",
                num_rows=5,
                display_cols=[
                    "resource_id",
                    "dataset_id",
                    "name",
                    "format",
                    "size",
                    "url_valid",
                ],
            )
        )

        section("Cached table shapes")

        print(
            "datasets:",
            zenodo.get_table("datasets").shape,
        )

        print(
            "resources:",
            zenodo.get_table("resources").shape,
        )

        section("Zenodo query schema")
        print(zenodo.get_schema())

    finally:
        zenodo.close()


if __name__ == "__main__":
    main()