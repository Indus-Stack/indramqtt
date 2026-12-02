`find(<text>, <pattern>[, <direction>])` returns the slice of text starting at a matched substring.

The call takes two or three arguments. The pattern cannot be empty. The
optional third argument is `leading` (default, first match) or
`trailing` (last match). When the pattern is not found, it returns an
empty string. An empty pattern, null input, or an unknown direction
returns null.
