`mput(<key>, <value>, <map>)` returns a copy of `map` with the flat key `key` set to `value`.

The call takes three arguments. Unlike `map_put`, it writes `key` as a
single top-level key and does not split dots; non-text keys are
converted to text. `map` may be an object or JSON text that holds an
object. A non-object map, inserting a new key when `map` is at the
10,000-entry limit, or a wrong argument count reads as null.
