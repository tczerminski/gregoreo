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

# 157 bytes. A definition of semantics 2, whose keys but for the name nobody here knows: a
# stored one is read all the same, by its name and its bytes.
OTHER_SEMANTICS = (
    b'{"group":["az","cluster"],"name":"up",'
    b'"operators":[{"op":"rate","window":{"ms":60000}},{"above":0.9,"op":"n_of_m"}],'
    b'"semantics":2,"type":"tree","until":null}'
)
OTHER_SEMANTICS_IDENTITY = "up@f9d3c1cecf6ccd32"

AT = 1_765_000_000_000

# 156 bytes: the record of `UP` defined at `AT`. SIGNATURE u8 (0, reported), AT i64
# (0x0000_019A_F232_B200, lowest byte first), then DEFINITION: its length as a u16
# (145 is 0x0091) and its bytes.
UP_DEFINED = bytes.fromhex("00 00b232f29a010000 9100") + UP

# 39 bytes: the record of `UP`'s removal at `AT`, 300 bytes after its definition. SIGNATURE
# u8 (0, reported), DEFINED u64 (300 is 0x012C), AT i64, then CHECK and VERSION, each its
# length as a u16 and its bytes: 1 + 8 + 8 + 4 + 18.
UP_REMOVED = bytes.fromhex("00 2c01000000000000 00b232f29a010000 0200 7570 1000") + (
    b"e1b2d5cd41b197ca"
)

# 30 bytes: the same removal in the audit, AT, CHECK and VERSION: 8 + 4 + 18.
UP_REMOVED_ENTRY = bytes.fromhex("00b232f29a010000 0200 7570 1000") + b"e1b2d5cd41b197ca"
