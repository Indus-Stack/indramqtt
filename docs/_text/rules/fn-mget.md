`mget(<key>, <map>[, <default>])` returns the value for the flat key `key` in `map`.

The call takes two or three arguments. Unlike `map_get`, it matches
`key` as a single top-level key and does not split dots; non-text keys
are converted to text. `map` may be an object or JSON text that holds an
object. A missing key returns `default` when given, or null. A
non-object map without a default or a wrong argument count reads as
null.
