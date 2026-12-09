`kv_store_get(<key>)` returns the per-tenant value for `key`.

The call takes one key, with an optional default value. It reads the per-tenant namespace map shared by rules in the same tenant namespace (default namespace `"default"`). A missing key without a default reads as null. A missing key with a default returns the default. A wrong argument count reads as null.
