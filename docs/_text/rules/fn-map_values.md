`map_values(<map>)` returns a list of values in `map`.

The call takes one argument. `map` may be an object or JSON text that
holds an object. An empty object returns an empty list. A non-object,
a map with more than 10,000 entries, or a wrong argument count reads as
null.
