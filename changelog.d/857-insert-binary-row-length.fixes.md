* Fixed `InsertBinaryAsync` silently accepting a row whose value count does not match the inserted
  column count. A short row used to shift its values into the following rows, and a long row failed
  with an index error. Both now throw a serialization exception naming the row and the counts.
  (#857)
