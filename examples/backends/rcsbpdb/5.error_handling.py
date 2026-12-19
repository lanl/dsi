"""
Example 5: RCSBPDB error handling.

This example demonstrates:

- Invalid PDB identifiers.
- Error DataFrames and cached error tables.
- Local queries against cached error data.
- Mixed valid and invalid identifiers.
- Invalid query parameters.
- Read-only backend behavior.
"""

from dsi.backend.webserver.rcsbpdb import RCSBPDB


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def show_matches(matches):
    if not matches:
        print("No matches.")
        return

    print("Matching rows:", len(matches))

    for match in matches:
        print("\nTable:", match.t_name)
        print("Row number:", match.row_num)

        row = dict(zip(match.c_name, match.value))

        print(row)


def main():
    pdb = RCSBPDB()

    try:
        section("Query an invalid PDB identifier")

        errors = pdb.query_artifacts({
            "identifiers": ["NOT_A_PDB_ID"],
        })

        errors_table = errors.attrs["table_name"]

        print("Cached table:", errors_table)

        if "status" in errors.columns:
            print("\nReturned error table:")
            print(errors.to_string(index=False))

        else:
            print("Query returned a non-error table:")
            print(errors)

        section("Search cached rows for skipped identifiers")

        matches = pdb.query_artifacts(
            "status = skipped"
        )

        show_matches(matches)

        section("Search for the original invalid identifier")

        matches = pdb.query_artifacts(
            "NOT_A_PDB_ID"
        )

        show_matches(matches)

        section("Query mixed valid and invalid identifiers")

        mixed_results = pdb.query_artifacts({
            "identifiers": [
                "1CBS",
                "NOT_A_PDB_ID",
            ],
        })

        print(
            "Cached result table:",
            mixed_results.attrs["table_name"],
        )

        if "status" in mixed_results.columns:
            print("Query returned an error table:")
            print(mixed_results)

        elif mixed_results.empty:
            print("No validated resources found.")

        else:
            print(
                mixed_results[
                    [
                        "dataset_id",
                        "name",
                        "format",
                        "download_url",
                    ]
                ].head().to_string(index=False)
            )

            print(
                "Successfully retrieved resources:",
                len(mixed_results),
            )

        section("Test an unsupported query parameter")

        try:
            pdb.query_artifacts({
                "unsupported_parameter": "example",
            })

        except ValueError as exc:
            print("Expected ValueError:", exc)

        section("Test invalid query input")

        try:
            pdb.query_artifacts(None)

        except ValueError as exc:
            print("Expected ValueError:", exc)

        section("Test invalid combination of query parameters")

        try:
            pdb.query_artifacts({
                "keywords": "hemoglobin",
                "pdb_id": "1CBS",
            })

        except ValueError as exc:
            print("Expected ValueError:", exc)

        section("Test read-only backend behavior")

        try:
            pdb.ingest_artifacts({})

        except NotImplementedError as exc:
            print("Expected NotImplementedError:", exc)

        section("Search for a nonexistent cached value")

        matches = pdb.query_artifacts(
            "THIS_VALUE_SHOULD_NOT_EXIST"
        )

        show_matches(matches)

        section("Final cached tables")

        pdb.list()

        print("Returned table count:", pdb.num_tables())

    finally:
        pdb.close()


if __name__ == "__main__":
    main()