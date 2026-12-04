`std_split(<text>, <separator>[, <mode>])` splits a text value into a list of parts.

This is the internal name of `split`. The broker rewrites SQL text that
names `split` to `std_split` before it parses the query. With two
arguments, empty segments are dropped; the optional mode supports
`notrim`, `leading`, `leading_notrim`, `trailing`, and `trailing_notrim`.
