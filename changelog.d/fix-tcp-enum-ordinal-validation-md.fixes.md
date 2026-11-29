* Fixed TCP inserts accepting undeclared Enum8 and Enum16 ordinals, which could result in rows that the server could not read back. Invalid ordinals are now rejected before serialization.
