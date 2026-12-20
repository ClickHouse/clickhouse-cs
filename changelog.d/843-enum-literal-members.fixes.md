* Fixed parsing `Enum8`/`Enum16` type names supplied by the application so they match the server:
  a hexadecimal or binary string literal label (`x'61'`, `X'61'`, `b'01100001'`) now declares the label
  its bytes spell (`a`), and a hexadecimal, binary, or underscore-separated ordinal (`0x5`, `0X5`, `-0x5`,
  `0b101`, `1_0`) now parses instead of throwing `FormatException`. An odd number of hexadecimal digits is padded on the left (`x'a'` is `0x0A`), as the server does. Plain quoted labels, `+5`, and `010`
  are unchanged. (#843)
