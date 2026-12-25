"""The two cursor queries of a store's source, as SQL."""
import re
def queries(text):
    out = []
    for m in re.finditer(r'sqlx::query\(\s*"(WITH committed AS.*?)",\s*\)', text, re.S):
        out.append(re.sub(r"\\\n\s*", "", m.group(1)))
    out = [q for q in out if "file_size" in q and " AS rn " in q]
    assert len(out) == 2 and "PARTITION BY path, inode ORDER" in out[1], len(out)
    return out
