* Fixed HTTP query parameters of type `SimpleAggregateFunction(func, T)`: a non-null value is now
  formatted as a value of `T` instead of throwing `ArgumentException` before the request is sent.
  The behavior matches the TCP client and the binary write path. Null values were already accepted.
