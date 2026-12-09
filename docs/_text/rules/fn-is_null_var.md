`is_null_var(<v>)` reports whether the value `v` is null.

The call takes one argument. A null payload field reads as null, so
the call returns `true` for it. A present value returns `false`. The
result matches `is_null(<v>)`. A wrong argument count reads as null.
