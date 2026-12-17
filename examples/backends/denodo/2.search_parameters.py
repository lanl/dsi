# examples/backends/denodo/2.search_parameters.py
"""
The two search parameters that shape a query:
  search_in - where to look   (name, description, properties,
                               column_names, column_descriptions)
  match     - how to match    (substring, all_words, any_words)

Logs in once; every query reuses the same connection.
"""

from dsi.dsi import DSI

def row_count(dsi, params):
    return len(dsi.query(params, collection=True))

def main():
    dsi = DSI(backend_name="Denodo")

    for scope in ["name", "description", "properties", "column_names", "column_descriptions"]:
        count = row_count(dsi, {"keywords": "area", "search_in": [scope]})
        print(f"search_in=['{scope}']  'area' -> {count} views")

    # The three matching modes, on a two-word phrase
    print()
    for match in ["substring", "all_words", "any_words"]:
        count = row_count(dsi, {"keywords": "area type", "search_in": ["name"], "match": match})
        print(f"match='{match}'   'area type' -> {count} views")

    # An empty keyword returns the whole catalog
    print(f"\nkeywords=''  (whole catalog) -> {row_count(dsi, {'keywords': ''})} views")
    dsi.close()

if __name__ == "__main__":
    main()
