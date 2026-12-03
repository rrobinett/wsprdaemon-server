"""Build the public fleet board as one HTML file.

    python3 fleetboard/www/build_page.py [OUT [OUT_V3]]

Replaces the marker <!-- LOGIC --> in page.html with logic.js inside a <script> element, and
the same in page_v3.html with logic_v3.js.  With no argument it writes dist/fleetboard.html and
dist/fleetboard-v3.html.  With OUT alone it writes only the first page there (OUT_V3 adds the second).
Prints each output's size in bytes.
"""
import argparse
import os

HERE = os.path.dirname(os.path.abspath(__file__))
MARKER = "<!-- LOGIC -->"


def build(out_path, page_name="page.html", logic_name="logic.js"):
    page = open(os.path.join(HERE, page_name), encoding="utf-8").read()
    logic = open(os.path.join(HERE, logic_name), encoding="utf-8").read()
    if page.count(MARKER) != 1:
        raise SystemExit(f"{page_name} must hold the marker {MARKER} exactly once")
    if "</script" in logic:
        raise SystemExit(f"{logic_name} holds '</script', which would end the inlined element early")
    html = page.replace(MARKER, "<script>\n" + logic + "</script>")
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    data = html.encode("utf-8")
    with open(out_path, "wb") as f:
        f.write(data)
    return len(data)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("out", nargs="?", default=None)
    ap.add_argument("out_v3", nargs="?", default=None)
    args = ap.parse_args()
    dist = os.path.join(HERE, "dist")
    out = args.out or os.path.join(dist, "fleetboard.html")
    print(f"{out}: {build(out)} bytes")
    out_v3 = args.out_v3 or (None if args.out else os.path.join(dist, "fleetboard-v3.html"))
    if out_v3:
        print(f"{out_v3}: {build(out_v3, 'page_v3.html', 'logic_v3.js')} bytes")


if __name__ == "__main__":
    main()
