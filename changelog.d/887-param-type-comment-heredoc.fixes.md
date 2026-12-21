* Fixed a `{name:Type}` parameter whose type contains a comment or a heredoc. Both clients now read
  a comment as whitespace and a heredoc as one string literal, as the server does, instead of
  throwing while extracting or parsing the type ([#887](https://github.com/ClickHouse/clickhouse-cs/issues/887)).
