#!/usr/bin/env python3
# //begin Anybase changes
"""Keep the fork API inside the generated header's extern C block."""
from pathlib import Path

root = Path(__file__).resolve().parent.parent
header = root / "src/include/duckdb.h"
text = header.read_text()
block = (root / "api_spec/v1/anybase.h.in").read_text().strip()
if "//begin Anybase changes" in text:
    raise RuntimeError("Generate a fresh upstream C API header before appending Anybase declarations")
closing = text.rfind("#ifdef __cplusplus")
if closing < 0 or "}" not in text[closing:]:
    raise RuntimeError("Cannot locate the generated header's closing extern C block")
header.write_text(text[:closing] + block + "\n\n" + text[closing:])
# //end Anybase changes
