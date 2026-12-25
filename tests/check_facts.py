"""Definitions of checks written out by hand, with the identities they give.

The bytes, their lengths and the hashes were worked out outside gregoreo (`printf … |
wc -c`, `| sha256sum | cut -c1-16`), so a test that compares with them compares with
no output of the code under test. Imports nothing from gregoreo but the types it builds.
"""

# 145 bytes. The smallest shape: every guard null.
UP = (
    b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
    b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
)
UP_IDENTITY = "up@e1b2d5cd41b197ca"

# 156 bytes each.
CPU_90 = (
    b'{"debounce":{"ms":10000},"matcher":{"job":"api"},"max_gap":null,"name":"cpu_high",'
    b'"resolve_debounce":null,"semantics":1,"threshold":90.0,"type":"threshold"}'
)
CPU_90_IDENTITY = "cpu_high@f28eb6c4bca665e9"
CPU_80 = (
    b'{"debounce":{"ms":10000},"matcher":{"job":"api"},"max_gap":null,"name":"cpu_high",'
    b'"resolve_debounce":null,"semantics":1,"threshold":80.0,"type":"threshold"}'
)
CPU_80_IDENTITY = "cpu_high@090f20e6dd22216f"

# 221 bytes. Every key there is, each guard with a value of its own, so that two of them
# taken for each other show.
EVERY_KEY = (
    b'{"debounce":{"ms":30000},"independent_by":["az","cluster"],'
    b'"matcher":{"__name__":"cpu","job":"api"},"max_gap":60000,"name":"cpu_high",'
    b'"resolve_debounce":{"samples":3},"semantics":1,"threshold":-2.5e-07,"type":"threshold"}'
)
EVERY_KEY_IDENTITY = "cpu_high@5978639f72408ef1"

# 172 bytes. The name is e-acute and a grinning face, the matcher's value a quote, a
# backslash, a newline, a NUL and a DEL: the bytes stay ASCII, and each has one escape.
ESCAPED = (
    rb'{"debounce":null,"matcher":{"job":"\"\\\n\u0000\u007f"},"max_gap":null,'
    rb'"name":"\u00e9\ud83d\ude00",'
    rb'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
)
ESCAPED_IDENTITY = "\u00e9\U0001f600@eb28c61f35e2f563"
