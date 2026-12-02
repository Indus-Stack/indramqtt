`split(<text>, <separator>[, <mode>])` splits a text value into a list of parts.

The call takes two or three arguments. The first two arguments must be
text values and the separator cannot be empty. With two arguments, empty
segments are dropped. The optional third argument selects a mode:
`notrim`, `leading_notrim`, `leading`, `trailing_notrim`, or `trailing`.
Wrong types, an empty separator, an unknown mode, or more than 10000
parts return null. The engine rewrites `split` to `std_split` before it
parses the SQL text.
