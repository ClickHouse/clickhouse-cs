* Rejected malformed `Enum8`/`Enum16` members such as `b = 3`, `'b' x = 3`,
  `garbage'b' = 3`, and `x = 'b' = 3` when the application supplies the type name.
  Both clients now throw `FormatException` as the server does, instead of reading
  a made-up label. Valid `'label' = integer` members, `Enum16`, bare `Enum`, and
  enum members inside `Nullable(...)` or `Array(...)` are unchanged. (#842)
