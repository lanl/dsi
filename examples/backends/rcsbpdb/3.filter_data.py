"""
Example 3: Filter cached RCSBPDB data and download resources.

This example demonstrates:

- Tier 1 dataset discovery.
- Tier 2 resource retrieval.
- Plain string queries.
- Relational string queries.
- ValueObjects containing complete matching rows.
- One-indexed row numbers.
- Downloading selected validated resources.

String queries search the existing cache without
making additional RCSB API requests.
"""

from pathlib import Path
from urllib.parse import urlparse

import requests

from dsi.backend.webserver.rcsbpdb import RCSBPDB


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def show_matches(matches, limit=5):
    if not matches:
        print("No matches.")
        return

    print("Matching rows:", len(matches))

    for match in matches[:limit]:
        print("\nTable:", match.t_name)
        print("Row number:", match.row_num)
        print("Match type:", match.type)

        row = dict(zip(match.c_name, match.value))

        for column, value in row.items():
            if column != "raw_metadata":
                print(f"  {column}: {value}")

    if len(matches) > limit:
        print(
            f"\nShowing {limit} of {len(matches)} matches."
        )


def safe_filename_from_url(url):
    name = Path(urlparse(url).path).name

    return name or "downloaded_resource"


def download_file(url, output_path):
    temporary_path = output_path.with_name(
        output_path.name + ".part"
    )

    try:
        with requests.get(
            url,
            timeout=60,
            stream=True,
        ) as response:

            response.raise_for_status()

            with temporary_path.open("wb") as output:
                for chunk in response.iter_content(
                    chunk_size=8192
                ):
                    if chunk:
                        output.write(chunk)

        temporary_path.replace(output_path)

    finally:
        if temporary_path.exists():
            temporary_path.unlink()


def main():
    pdb = RCSBPDB()

    try:
        section("Tier 1: Discover datasets")

        datasets = pdb.query_artifacts({
            "keywords": "hemoglobin",
            "limit": 5,
        })

        if "status" in datasets.columns:
            print(datasets)
            return

        if datasets.empty:
            print("No PDB datasets found.")
            return

        print(
            datasets[
                ["dataset_id", "title", "resource_count"]
            ].to_string(index=False)
        )

        section("Tier 2: Retrieve resources")

        resources = pdb.query_artifacts({
            "pdb_id": "1CBS",
        })

        resources_table = resources.attrs["table_name"]

        print("Cached table:", resources_table)

        if "status" in resources.columns:
            print(resources)
            return

        if resources.empty:
            print("No validated resources found.")
            return

        print(
            resources[
                ["dataset_id", "name", "format"]
            ].to_string(index=False)
        )

        section("Plain string query: hemoglobin")
        show_matches(
            pdb.query_artifacts("hemoglobin")
        )

        section("Plain string query: 1CBS")
        show_matches(
            pdb.query_artifacts("1CBS")
        )

        section("Equality: format = cif")
        show_matches(
            pdb.query_artifacts("format = cif")
        )

        section("Equality: format == pdb")
        show_matches(
            pdb.query_artifacts("format == pdb")
        )

        section("Inequality: format != pdb")
        show_matches(
            pdb.query_artifacts("format != pdb")
        )

        section("Contains: format ~ cif")
        show_matches(
            pdb.query_artifacts("format ~ cif")
        )

        section("Contains: format ~~ pdb")
        show_matches(
            pdb.query_artifacts("format ~~ pdb")
        )

        section("Numeric comparison: resource_count >= 0")
        show_matches(
            pdb.query_artifacts("resource_count >= 0")
        )

        section("Numeric comparison: resource_count > 0")
        show_matches(
            pdb.query_artifacts("resource_count > 0")
        )

        section("Numeric comparison: resource_count <= 20")
        show_matches(
            pdb.query_artifacts("resource_count <= 20")
        )

        section("Numeric comparison: resource_count < 20")
        show_matches(
            pdb.query_artifacts("resource_count < 20")
        )

        section("Inclusive range: resource_count (0, 20)")
        show_matches(
            pdb.query_artifacts(
                "resource_count (0, 20)"
            )
        )

        section("Select compressed PDB resources")

        target_format = "pdb.gz"

        matches = pdb.query_artifacts(
            f"format = {target_format}"
        )

        selected_resources = [
            dict(zip(match.c_name, match.value))
            for match in matches
            if match.t_name == resources_table
        ]

        if not selected_resources:
            print("No matching resource files found.")
            return

        print(
            "Number of selected resources:",
            len(selected_resources),
        )

        download_dir = (
            Path(__file__).resolve().parent
            / "downloaded_rcsbpdb_files"
        )

        download_dir.mkdir(exist_ok=True)

        section("Download selected resources")

        print("Output directory:", download_dir)

        for resource in selected_resources:
            url = resource.get("download_url")

            if not isinstance(url, str) or not url.strip():
                continue

            filename = Path(
                resource.get("name")
                or safe_filename_from_url(url)
            ).name

            output_path = download_dir / filename

            if output_path.exists():
                print("Already downloaded:", output_path)
                continue

            try:
                download_file(url, output_path)
                print("Downloaded:", output_path)

            except requests.RequestException as exc:
                print(f"Download failed for {url}: {exc}")

        section("Final cached tables")
        pdb.list()

    finally:
        pdb.close()


if __name__ == "__main__":
    main()