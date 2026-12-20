* Fixed HTTP type parsing to reject `Enum8` and `Enum16` ordinals outside the `Int8` or `Int16` range, including inside `Nullable`. The server and the TCP client already reject these types. (#852)
