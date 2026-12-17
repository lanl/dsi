# examples/backends/denodo/1.load_basic.py
"""
Basic Denodo Data Catalog search: one POST call, one table.

Requires the settings described in README.md ("Configuration"): the base URL
plus the OAuth client settings, from environment variables or
~/.denodo/config.json. The first request opens a browser to log in.
"""

from dsi.dsi import DSI

def main():
    # Connecting only validates; the query fetches the data.
    # Search every view's custom properties for the term "CUI".
    dsi = DSI(backend_name="Denodo")
    df = dsi.query(
        {"keywords": "CUI", "search_in": ["properties"], "match": "substring"},
        collection=True,
    )
    print(f"\nFetched {len(df)} rows into {df.attrs['table_name']}")

    print("\nTable List:")
    dsi.list()

    print("\nTable Summary:")
    dsi.summary()

    print("\nQuery guide:")
    print(dsi.schema())          # every supported query and the table it fills

    dsi.close()

if __name__ == "__main__":
    main()
