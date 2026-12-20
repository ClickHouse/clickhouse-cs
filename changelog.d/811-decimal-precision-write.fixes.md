* Fixed writing decimal values that exceed the declared precision: `InsertBinaryAsync` now throws `OverflowException` instead of storing a silently truncated value, matching the TCP client. (#811)
