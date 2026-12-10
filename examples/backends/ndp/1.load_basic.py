# examples/ndp/1.load_basic.py
"""
Basic NDP search using keywords.
"""

from dsi.dsi import DSI

def main():
    # Initialize NDP backend - this only opens/validates a connection, no data yet
    dsi = DSI(backend_name="NDP")

    # Search NDP using keywords; query_artifacts() populates DSI's 'datasets' table
    dsi.query(keywords="climate", limit=10)

    print("\nTable List:")
    dsi.list()

    print("\nTable Summary:")
    dsi.summary()

    dsi.close()

if __name__ == "__main__":
    main()
