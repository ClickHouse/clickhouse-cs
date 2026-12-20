* Fixed HTTP and TCP type parsing to decode `\xHH` escapes in quoted Enum labels as UTF-8 bytes, as the server does. `Enum8('\xC3\xA9' = 1)` now declares the label `é` instead of `Ã©`. (#845)
