"""
Example 2: Explore RCSBPDB datasets and resource tables.

This example demonstrates:

- Tier 1 dataset discovery.
- Tier 2 resource retrieval.
- Dynamic cached table names.
- list(), num_tables(), get_table().
- display(), summary(), get_schema().
- Automatic resource URL validation.
"""

from dsi.backend.webserver.rcsbpdb import RCSBPDB


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def main():
    pdb = RCSBPDB()

    try:
        section("Tier 1: Discover PDB entries")

        datasets = pdb.query_artifacts({
            "keywords": "hemoglobin",
            "limit": 5,
        })

        datasets_table = datasets.attrs["table_name"]

        print("Cached dataset table:", datasets_table)

        if "status" in datasets.columns:
            print("Query returned an error table:")
            print(datasets)
            return

        if datasets.empty:
            print("No datasets found.")
            return

        dataset_columns = [
            "dataset_id",
            "doi",
            "title",
            "experimental_method",
            "release_date",
            "resource_count",
        ]

        print(
            datasets[dataset_columns].to_string(index=False)
        )

        selected_pdb_id = str(
            datasets.iloc[0]["dataset_id"]
        )

        section("Tier 2: Retrieve resources")

        resources = pdb.query_artifacts({
            "pdb_id": selected_pdb_id,
        })

        resources_table = resources.attrs["table_name"]

        print("Selected PDB entry:", selected_pdb_id)
        print("Cached resource table:", resources_table)

        if "status" in resources.columns:
            print("Resource retrieval returned an error table:")
            print(resources)
            return

        resource_columns = [
            "resource_id",
            "dataset_id",
            "name",
            "format",
            "resource_type",
            "download_url",
        ]

        if resources.empty:
            print("No validated resources found.")

        else:
            print(
                resources[resource_columns].head().to_string(
                    index=False
                )
            )

        section("Available cached table names")
        print(pdb.list(collection=True))

        section("List cached tables")
        pdb.list()

        section("Number of cached tables")
        count = pdb.num_tables()
        print("Returned count:", count)

        section("Display selected dataset columns")

        print(
            pdb.display(
                datasets_table,
                num_rows=5,
                display_cols=dataset_columns,
            )
        )

        section("Display selected resource columns")

        if not resources.empty:
            print(
                pdb.display(
                    resources_table,
                    num_rows=5,
                    display_cols=resource_columns,
                )
            )
        else:
            print("Resource table is empty.")

        section("Summary of dataset table")
        print(pdb.summary(datasets_table))

        section("Summary of resource table")
        print(pdb.summary(resources_table))

        section("Summary of all cached tables")

        summaries = pdb.summary()

        for table_name, summary in zip(
            summaries[0], summaries[1:]
        ):
            print("\nTable:", table_name)
            print(summary.to_string(index=False))

        section("Cached table shapes")

        print(
            "datasets:",
            pdb.get_table(datasets_table).shape,
        )

        print(
            "resources:",
            pdb.get_table(resources_table).shape,
        )

        section("RCSBPDB query schema")
        print(pdb.get_schema())

    finally:
        pdb.close()


if __name__ == "__main__":
    main()