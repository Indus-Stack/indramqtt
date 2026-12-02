`std_substr(<text>, <start>[, <length>])` returns a zero-based slice of a text value.

This is the internal name of `substr`. The broker rewrites SQL text that
names `substr` to `std_substr` before it parses the query. A negative
start counts from the end, and a negative length or non-text input
returns null.
