`tokens(<text>, <separators>[, <mode>])` splits a text value on any character in a separator set.

The call takes two or three arguments. The first two arguments must be
text values, and empty segments are dropped. With two arguments, the
separator set cannot be empty. The optional third argument must be
`nocrlf`, which adds carriage return and line feed to the separator set.
Wrong types, an empty separator set without `nocrlf`, or an unknown
mode return null.
