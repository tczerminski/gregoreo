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
UP_07 = (  # 145 bytes too
    b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
    b'"resolve_debounce":null,"semantics":1,"threshold":0.7,"type":"threshold"}'
)
UP_07_IDENTITY = "up@9ade02251a2fff72"

# 149 bytes each: one check in three versions.
HOT_60 = (
    b'{"debounce":null,"matcher":{"__name__":"temp"},"max_gap":null,"name":"hot",'
    b'"resolve_debounce":null,"semantics":1,"threshold":60.0,"type":"threshold"}'
)
HOT_60_IDENTITY = "hot@d5917603778777ea"
HOT_65 = (
    b'{"debounce":null,"matcher":{"__name__":"temp"},"max_gap":null,"name":"hot",'
    b'"resolve_debounce":null,"semantics":1,"threshold":65.0,"type":"threshold"}'
)
HOT_65_IDENTITY = "hot@374e3ad5ebd88144"
HOT_70 = (
    b'{"debounce":null,"matcher":{"__name__":"temp"},"max_gap":null,"name":"hot",'
    b'"resolve_debounce":null,"semantics":1,"threshold":70.0,"type":"threshold"}'
)
HOT_70_IDENTITY = "hot@8b45e6bb84fe1ea6"
# `HOT_60` of a release with other semantics: a check that this one cannot run.
HOT_60_SEMANTICS_2 = (
    b'{"debounce":null,"matcher":{"__name__":"temp"},"max_gap":null,"name":"hot",'
    b'"resolve_debounce":null,"semantics":2,"threshold":60.0,"type":"threshold"}'
)
HOT_60_SEMANTICS_2_IDENTITY = "hot@dde0e67c987c0e27"

# 158 bytes each: `HOT_60` with a debounce, of 3 samples and of 10 minutes.
HOT_60_3S = (
    b'{"debounce":{"samples":3},"matcher":{"__name__":"temp"},"max_gap":null,"name":"hot",'
    b'"resolve_debounce":null,"semantics":1,"threshold":60.0,"type":"threshold"}'
)
HOT_60_3S_IDENTITY = "hot@853231efa533231e"
HOT_60_10M = (
    b'{"debounce":{"ms":600000},"matcher":{"__name__":"temp"},"max_gap":null,"name":"hot",'
    b'"resolve_debounce":null,"semantics":1,"threshold":60.0,"type":"threshold"}'
)
HOT_60_10M_IDENTITY = "hot@6dd83277cba5ed5e"

# 148 bytes.
NEW = (
    b'{"debounce":null,"matcher":{"__name__":"temp"},"max_gap":null,"name":"new",'
    b'"resolve_debounce":null,"semantics":1,"threshold":1.0,"type":"threshold"}'
)
NEW_IDENTITY = "new@48bcbc1c83bafadc"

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

# 156 bytes: `UP` defined at `AT`, as the audit and a snapshot store it. SIGNATURE u8 (0,
# reported), AT i64 (0x0000_019A_F232_B200, lowest byte first), then DEFINITION: its length
# as a u16 (145 is 0x0091) and its bytes.
UP_DEFINED = bytes.fromhex("00 00b232f29a010000 9100") + UP
# 164 bytes: `UP_07` in the place of the definition at LSN 500.
UP_07_REPLACING = bytes.fromhex("01 00b232f29a010000 f401000000000000 9100") + UP_07

# 30 bytes: the removal of `UP` at `AT` in the audit: AT, CHECK and VERSION, each of the
# strings its length as a u16 and its bytes: 8 + 4 + 18.
UP_REMOVED_ENTRY = bytes.fromhex("00b232f29a010000 0200 7570 1000") + b"e1b2d5cd41b197ca"

# 161 bytes: the payload of the BUNDLE record of `UP` defined at `AT`. AT i64, COUNT u32,
# then the fact, 149 bytes: KIND u8 (1, a definition), SIGNATURE u8 (0, reported), the
# definition's length and its bytes.
UP_BUNDLE = bytes.fromhex("00b232f29a010000 01000000") + bytes.fromhex("01 00 9100") + UP

# 355 bytes: the payload of a BUNDLE record at LSN 1000, whose first fact is at 1000 + 17 of
# the record's header + 12 = 1029.
#   1029: `UP` defined, 149 bytes;
#   1178: `HOT_65` defined, SIGNATURE 1, replacing the definition at 500, 678 (0x02A6) bytes
#         back: 1 + 1 + 8 + 2 + 149 = 161 bytes;
#   1339: `new@48bcbc1c83bafadc` removed (KIND 2), defined at 700, 639 (0x027F) bytes back:
#         1 + 1 + 8 + 2 + 3 + 2 + 16 = 33 bytes.
THREE_FACTS = (
    bytes.fromhex("00b232f29a010000 03000000")
    + bytes.fromhex("01 00 9100")
    + UP
    + bytes.fromhex("01 01 a602000000000000 9500")
    + HOT_65
    + bytes.fromhex("02 00 7f02000000000000 0300 6e6577 1000")
    + b"48bcbc1c83bafadc"
)
