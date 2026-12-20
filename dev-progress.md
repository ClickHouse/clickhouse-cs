# Decimal Precision Write Fix - #811

**Progress tracking for ClickHouse #811 issue: HTTP binary write Decimal(P,S) silently stores out-of-precision values while TCP throws OverflowException.**

- **Root cause**: `DecimalType.WriteScaled` only checked storage width via `WriteBigInteger`, not the scaled mantissa vs 10^Precision comparison.
- **TCP reference**: `DecimalColumnCodec.WriteColumn` already has this check (lines ~98-101) with message: "Value at index {i} exceeds the declared precision {precision} of decimal type '{TypeName}'."
- **Fix applied**: Added precision range check in `WriteScaled` - scaled mantissa must satisfy `abs(mantissa) < 10^Precision`, else throw `OverflowException` with message: "Value {mantissa} exceeds the declared precision {Precision} of decimal type '{Name}'."
- **Covered paths**: Nullable, Array, Tuple elements all go through `WriteScaled` - single point of fix.
- **Boundaries verified**: S=0, P=76 (Decimal256) use `BigInteger.Pow(10, Precision)` - no `decimal` overflow.
- **Changelog**: Added `changelog.d/811-decimal-precision-write.fixes.md`
