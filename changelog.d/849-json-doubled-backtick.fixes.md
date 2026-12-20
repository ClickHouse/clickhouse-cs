* Fixed the HTTP client not decoding a doubled backtick inside a quoted identifier of a JSON
  typed path. A `JsonWriteMode.Binary` POCO insert now finds the hint under the path the server
  reports, the same as with the server's backslash escape (#849).
