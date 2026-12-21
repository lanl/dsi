"""
Example 4: Remote queries and local filtering with Zenodo.

This example demonstrates:

- Dictionary queries for remote API retrieval.
- Plain string queries for local row matching.
- Relational string queries for cached data filtering.
- Equality, inequality, numeric comparisons,
  contains matching, and inclusive ranges.
- ValueObject results with one-indexed row numbers.

String queries search the existing cache and do not
make additional Zenodo API requests.
"""

from dsi.backend.webserver.zenodo import Zenodo


def section(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def show_value_objects(matches, limit=5):
    if not matches:
        print("No matches.")
        return

    print("Number of matching rows:", len(matches))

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


def main():
    zenodo = Zenodo()

    try:
        section("Tier 1: Discover datasets")

        datasets = zenodo.query_artifacts({
            "keywords": "climate",
            "limit": 5,
        })

        print(
            datasets[
                ["dataset_id", "title", "resource_count"]
            ].head()
        )

        section("Tier 2: Retrieve resources")

        resources = zenodo.query_artifacts({
            "record_id": "16537543",
        })

        print(
            resources[
                ["dataset_id", "name", "format", "size"]
            ].head()
        )

        section("Available cached tables")
        zenodo.list()

        section("Plain string: Find rows containing climate")

        matches = zenodo.query_artifacts("climate")
        show_value_objects(matches)

        section("Plain string: Find rows containing 16537543")

        matches = zenodo.query_artifacts("16537543")
        show_value_objects(matches)

        section("Equality: Resource format = pdf")

        matches = zenodo.query_artifacts("format = pdf")
        show_value_objects(matches)

        section("Equality: Resource format == pdf")

        matches = zenodo.query_artifacts("format == pdf")
        show_value_objects(matches)

        section("Inequality: Resource format != csv")

        matches = zenodo.query_artifacts("format != csv")
        show_value_objects(matches)

        section("Numeric comparison: Resource count > 0")

        matches = zenodo.query_artifacts("resource_count > 0")
        show_value_objects(matches)

        section("Numeric comparison: Resource count >= 1")

        matches = zenodo.query_artifacts("resource_count >= 1")
        show_value_objects(matches)

        section("Numeric comparison: Resource count < 10")

        matches = zenodo.query_artifacts("resource_count < 10")
        show_value_objects(matches)

        section("Numeric comparison: Resource count <= 5")

        matches = zenodo.query_artifacts("resource_count <= 5")
        show_value_objects(matches)

        section("Contains: Dataset title ~ climate")

        matches = zenodo.query_artifacts("title ~ climate")
        show_value_objects(matches)

        section("Contains: Dataset title ~~ climate")

        matches = zenodo.query_artifacts("title ~~ climate")
        show_value_objects(matches)

        section("Inclusive range: Resource count between 1 and 5")

        matches = zenodo.query_artifacts("resource_count (1, 5)")
        show_value_objects(matches)

        section("Numeric filtering: Resource size >= 1000")

        matches = zenodo.query_artifacts("size >= 1000")
        show_value_objects(matches)

        section("Search for a nonexistent value")

        matches = zenodo.query_artifacts(
            "THIS_VALUE_SHOULD_NOT_EXIST"
        )

        show_value_objects(matches)

        section("Final cached tables")
        zenodo.list()

    finally:
        zenodo.close()


if __name__ == "__main__":
    main()