`substr(<text>, <start>[, <length>])` returns a slice of a text value.

The call takes two or three arguments. The first argument must be a text
value. The second argument is a zero-based integer start offset; a
negative offset counts from the end of the text. The optional third
argument is a non-negative integer character count; when omitted, the
slice runs to the end of the text. Wrong types or a negative count
return null. The engine rewrites `substr` to `std_substr` before it
parses the SQL text.
