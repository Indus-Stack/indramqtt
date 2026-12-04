`regex_extract(<text>, <pattern>)` returns the captured groups from the first regular expression match.

The call takes two arguments. It returns a list of captured group texts
in order, or an empty list when there is no match or no capture groups.
Null inputs or an invalid regular expression return null.
