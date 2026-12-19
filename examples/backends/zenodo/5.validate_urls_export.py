"""
Example 5: Validate Zenodo resource URLs and export metadata.

This example demonstrates:

- Tier 1 dataset discovery.
- Tier 2 resource retrieval with automatic URL validation.
- Optional manual revalidation of cached resource URLs.
- Exporting datasets and validated resources to CSV.

This example retrieves metadata and URL pointers.
It does not download the actual research data files.

Output files:

- zenodo_datasets_export.csv
- zenodo_resources_export.csv
"""

from pathlib import Path

from dsi.backend.webserver.zenodo import Zenodo


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def main():
    output_dir = Path(__file__).resolve().parent

    datasets_out = (
        output_dir / "zenodo_datasets_export.csv"
    )

    resources_out = (
        output_dir / "zenodo_resources_export.csv"
    )

    zenodo = Zenodo()

    try:
        section("Tier 1: Discover datasets")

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

        section("Tier 2: Retrieve and validate resources")

        resources = zenodo.query_artifacts({
            "record_id": record_id,
        })

        print("Selected record ID:", record_id)
        print("Validated resources returned:", len(resources))

        if resources.empty:
            print("No valid resource URLs found.")

        else:
            print(
                resources[
                    [
                        "resource_id",
                        "name",
                        "download_url",
                        "url_valid",
                    ]
                ].head()
            )

        section("Optional manual URL revalidation")

        checks = zenodo.validate_urls("resources")

        valid_count = sum(
            check["is_valid"] for check in checks
        )

        invalid_count = len(checks) - valid_count

        print("Number of URLs checked:", len(checks))
        print("Valid URLs:", valid_count)
        print("Invalid or unavailable URLs:", invalid_count)

        for check in checks[:5]:
            print("\nRow number:", check["row_num"])
            print("URL:", check["url"])
            print("Valid:", check["is_valid"])
            print("HTTP status:", check["status_code"])
            print("Content type:", check["content_type"])
            print("Error:", check["error"])

        section("Get updated cached tables")

        datasets = zenodo.get_table("datasets")
        resources = zenodo.get_table("resources")

        valid_resources = resources.loc[
            resources["url_valid"].eq(True)
        ].copy()

        section("Export datasets and validated resources")

        datasets.to_csv(
            datasets_out,
            index=False,
        )

        valid_resources.to_csv(
            resources_out,
            index=False,
        )

        print("Dataset rows exported:", len(datasets))
        print("Resource rows exported:", len(valid_resources))

        print("\nWrote:", datasets_out)
        print("Wrote:", resources_out)

        section("Cached tables")
        zenodo.list()

    finally:
        zenodo.close()


if __name__ == "__main__":
    main()