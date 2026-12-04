`regex_match(<text>, <pattern>)` tests whether a text value matches a regular expression.

The call takes two text arguments. It returns `true` when the pattern
matches anywhere in the text, or `false` when it does not match. Wrong
types or an invalid regular expression return null.
