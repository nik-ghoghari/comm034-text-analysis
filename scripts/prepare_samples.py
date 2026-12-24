"""Strip the Project Gutenberg licence header/footer so sample statistics describe the book itself."""
import glob, re, sys
for p in glob.glob(sys.argv[1] + "/*.txt"):
    t = open(p, encoding="utf-8", errors="replace").read()
    m1 = re.search(r"\*\*\* ?START OF (?:THE|THIS) PROJECT GUTENBERG EBOOK.*?\*\*\*", t, re.S)
    m2 = re.search(r"\*\*\* ?END OF (?:THE|THIS) PROJECT GUTENBERG EBOOK", t)
    if m1 and m2:
        t = t[m1.end():m2.start()].strip() + "\n"
        open(p, "w", encoding="utf-8").write(t)
        print("trimmed", p, len(t))
