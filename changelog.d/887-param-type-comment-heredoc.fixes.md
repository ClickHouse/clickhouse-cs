* Fixed a `{name:Type}` parameter whose type contains a comment or a heredoc. Both clients now read
  a comment as whitespace and a heredoc as one string literal, as the server does, instead of
  throwing while extracting or parsing the type ([#887](https://github.com/ClickHouse/clickhouse-cs/issues/887)).
* Fixed three cases of that parsing: `Tuple(/* c */)` no longer gains an empty argument, a `--` or
  `//` inside a double-quoted element name is no longer read as a comment, and an `Enum` label
  written as a heredoc (`Enum8($$a)$$ = 1)`) keeps its literal text without the delimiters
  ([#887](https://github.com/ClickHouse/clickhouse-cs/issues/887)).
