"""
Example 4: Retrieve and export RCSBPDB resource metadata.

This example demonstrates:

- Reading PDB IDs and DOIs from CSV.
- Tier 2 queries using multiple identifiers.
- Local string and relational queries.
- Displaying selected resource columns.
- Counting resources by PDB entry.
- Exporting resource metadata to CSV.
- Exporting cached tables to SQLite.

The CSV and SQLite exports are performed directly
using pandas and Python's sqlite3 module.
"""

import json
import sqlite3
from pathlib import Path

import pandas as pd

from dsi.backend.webserver.rcsbpdb import RCSBPDB


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def create_sample_csv(input_file):
    sample_inputs = pd.DataFrame({
        "identifier": [
            "1CBS",
            "10.2210/pdb4hhb/pdb",
        ]
    })

    sample_inputs.to_csv(
        input_file,
        index=False,
    )


def show_matches(matches, limit=5):
    print("Matching rows:", len(matches))

    for match in matches[:limit]:
        row = dict(zip(match.c_name, match.value))

        print({
            "table": match.t_name,
            "row_num": match.row_num,
            "dataset_id": row.get("dataset_id"),
            "name": row.get("name"),
            "format": row.get("format"),
            "download_url": row.get("download_url"),
        })


def sqlite_value(value):
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, default=str)

    return value


def main():
    base_dir = Path(__file__).resolve().parent

    input_file = base_dir / "pdb_inputs.csv"
    output_csv = base_dir / "resources.csv"
    output_db = base_dir / "data.db"

    if not input_file.exists():
        create_sample_csv(input_file)
        print("Created sample CSV:", input_file)

    inputs = pd.read_csv(
        input_file,
        dtype={"identifier": str},
    )

    if "identifier" not in inputs.columns:
        raise ValueError(
            "Input CSV must contain an 'identifier' column."
        )

    identifiers = (
        inputs["identifier"]
        .dropna()
        .str.strip()
        .tolist()
    )

    identifiers = [
        identifier
        for identifier in identifiers
        if identifier
    ]

    if not identifiers:
        print("No identifiers found in input CSV.")
        return

    section("Loaded identifiers")

    for identifier in identifiers:
        print("-", identifier)

    pdb = RCSBPDB()

    try:
        section("Tier 2: Retrieve resources")

        resources = pdb.query_artifacts({
            "identifiers": identifiers,
        })

        resources_table = resources.attrs["table_name"]

        print("Cached resource table:", resources_table)

        if "status" in resources.columns:
            print("Query returned an error table:")
            print(resources)
            return

        if resources.empty:
            print("No validated resources found.")
            return

        section("Find cached rows containing 4HHB")

        show_matches(
            pdb.query_artifacts("4HHB")
        )

        section("Find resources matching PDB format")

        show_matches(
            pdb.query_artifacts("format ~~ pdb")
        )

        section("Find resources associated with 1CBS")

        show_matches(
            pdb.query_artifacts("dataset_id = 1CBS")
        )

        section("Display selected resource columns")

        resource_columns = [
            "resource_id",
            "dataset_id",
            "name",
            "format",
            "resource_type",
            "download_url",
        ]

        print(
            pdb.display(
                resources_table,
                num_rows=10,
                display_cols=resource_columns,
            ).to_string(index=False)
        )

        section("Resource counts by dataset")

        print(
            resources.groupby("dataset_id").size()
        )

        section("Export resource metadata to CSV")

        resources.to_csv(
            output_csv,
            index=False,
        )

        print("Stored resource metadata in:", output_csv)

        section("Read exported CSV")

        exported = pd.read_csv(output_csv)

        print(
            exported[resource_columns]
            .head()
            .to_string(index=False)
        )

        print("Exported rows:", len(exported))
        print("Exported columns:", len(exported.columns))

        section("Retrieve cached tables for processing")

        cached_tables = pdb.process_artifacts()

        print("Cached tables:", list(cached_tables.keys()))

        section("Export cached tables to SQLite")

        connection = sqlite3.connect(output_db)

        try:
            for table_name, table_data in cached_tables.items():
                dataframe = pd.DataFrame(table_data)

                for column in dataframe.columns:
                    dataframe[column] = (
                        dataframe[column].map(sqlite_value)
                    )

                dataframe.to_sql(
                    table_name,
                    connection,
                    if_exists="replace",
                    index=False,
                )

                print("Stored table:", table_name)

            section("Verify SQLite tables")

            sqlite_tables = pd.read_sql_query(
                "SELECT name FROM sqlite_master "
                "WHERE type = 'table'",
                connection,
            )

            print(sqlite_tables)

            safe_table_name = resources_table.replace(
                '"', '""'
            )

            sqlite_count = pd.read_sql_query(
                f'SELECT COUNT(*) AS row_count '
                f'FROM "{safe_table_name}"',
                connection,
            )

            print(
                "SQLite resource rows:",
                sqlite_count.iloc[0]["row_count"],
            )

        finally:
            connection.close()

        print("\nSQLite database:", output_db)

        section("Final cached tables")

        pdb.list()

        print("Returned table count:", pdb.num_tables())

    finally:
        pdb.close()


if __name__ == "__main__":
    main()