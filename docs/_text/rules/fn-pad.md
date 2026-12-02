`pad(<text>, <width>[, <side>[, <char>]])` pads a text value to a target character width.

The call takes two to four arguments. The width is a non-negative
integer up to 1048576; inputs already at or above the width are returned
unchanged. The optional side is `trailing` (default), `leading`, or
`both`. The optional pad character defaults to a space and must be one
character long. Wrong types, negative width, or an invalid side or pad
character return null.
