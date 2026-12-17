# Rule Engine End-to-End Inventory

Generated from `crates/broker-rules` by `tools/rule_inventory.py`. Do not edit by hand.

- Clauses: 17
- Operators: 27
- Functions: 194
- Actions: 5
- Events: 11

## Clauses

| Name | Syntax | Notes |
|---|---|---|
| `select` | `SELECT <fields>` | Project fields or expressions |
| `select_wildcard` | `SELECT *` | Project all payload fields |
| `alias` | `<expr> AS <alias>` | Rename output field |
| `from` | `FROM <source>[, ...]` | Topic filter, event source, or stream |
| `where` | `WHERE <cond>` | Filter rows before projection |
| `foreach` | `FOREACH <array>` | Expand array into one row per element |
| `do` | `DO <fields>` | Project fields per FOREACH element |
| `incase` | `INCASE <cond>` | Filter per FOREACH element |
| `case_when` | `CASE [expr] WHEN <cond> THEN <res> [ELSE <res>] END` | Conditional expression |
| `group_by` | `GROUP BY <expr>[, ...]` | Group rows or attach window |
| `having` | `HAVING <cond>` | Filter grouped rows |
| `tumblingwindow` | `GROUP BY TUMBLINGWINDOW(...)` | Streaming window clause |
| `hoppingwindow` | `GROUP BY HOPPINGWINDOW(...)` | Streaming window clause |
| `slidingwindow` | `GROUP BY SLIDINGWINDOW(...)` | Streaming window clause |
| `countwindow` | `GROUP BY COUNTWINDOW(...)` | Streaming window clause |
| `sessionwindow` | `GROUP BY SESSIONWINDOW(...)` | Streaming window clause |
| `statewindow` | `GROUP BY STATEWINDOW(...)` | Streaming window clause |

## Operators

| Name | Symbol | Category |
|---|---|---|
| `add` | `+` | arithmetic |
| `sub` | `-` | arithmetic |
| `mul` | `*` | arithmetic |
| `div` | `/` | arithmetic |
| `mod` | `%` | arithmetic |
| `unary_neg` | `-x` | arithmetic |
| `unary_pos` | `+x` | arithmetic |
| `eq` | `=` | comparison |
| `neq` | `!= / <>` | comparison |
| `lt` | `<` | comparison |
| `lte` | `<=` | comparison |
| `gt` | `>` | comparison |
| `gte` | `>=` | comparison |
| `topic_match` | `=~` | comparison |
| `like` | `LIKE` | comparison |
| `not_like` | `NOT LIKE` | comparison |
| `between` | `BETWEEN ... AND ...` | comparison |
| `not_between` | `NOT BETWEEN ... AND ...` | comparison |
| `in` | `IN (...)` | comparison |
| `not_in` | `NOT IN (...)` | comparison |
| `is_null` | `IS NULL` | comparison |
| `is_not_null` | `IS NOT NULL` | comparison |
| `and` | `AND` | logical |
| `or` | `OR` | logical |
| `not` | `NOT` | logical |
| `field_access` | `.` | accessor |
| `array_index` | `[N]` | accessor |

## Actions

| Name | Variant | API Surface | Notes |
|---|---|---|---|
| `republish_v1` | `Republish` | `/api/v1/rules` | Native republish action |
| `log` | `Log` | `/api/v1/rules` | Structured log line action |
| `forward_connector` | `ForwardConnector` | `/api/v1/rules,/api/v5/rules` | Forward to stored action or connector |
| `republish` | `RepublishFn` | `/api/v5/rules` | Built-in republish function action |
| `console` | `Console` | `/api/v5/rules` | Built-in console function action |

## Events

| Event Topic | Description |
|---|---|
| `$events/client_connected` | A client connected; fired at bind when the broker accepts the connection |
| `$events/client_disconnected` | A client disconnected; fired at unbind on clean close and at disconnect on TCP close |
| `$events/client_connack` | The broker answered a connect; fired at bind with the return code |
| `$events/client_check_authz_complete` | An authorization check finished; fired at subscribe and publish with the verdict |
| `$events/session_subscribed` | A session subscribed; fired at subscribe with the filter and options |
| `$events/session_unsubscribed` | A session unsubscribed; fired at unsubscribe with the filter |
| `$events/message_delivered` | A message reached a subscriber mailbox; fired at fan-out per delivery |
| `$events/message_acked` | A client acknowledged a message; fired at PUBACK with the packet id |
| `$events/message_dropped` | A message was dropped; fired at quota shed and at detached clean sessions |
| `$events/delivery_dropped` | A delivery missed its mailbox; fired at route failure for dead connections |
| `$events/schema_validation_failed` | A message failed schema validation; fired at ingress before message routing |

## Built-in Functions

| Signature | Arg Types | Served | Category |
|---|---|---|---|
| `msgid()` | `none` | new | 1. Context / message accessors |
| `qos()` | `none` | new | 1. Context / message accessors |
| `flags()` | `none` | new | 1. Context / message accessors |
| `flag(name)` | `string` | new | 1. Context / message accessors |
| `topic()` | `none` | new | 1. Context / message accessors |
| `topic(n)` | `number` | new | 1. Context / message accessors |
| `clientid()` | `none` | new | 1. Context / message accessors |
| `clientip()` | `none` | new | 1. Context / message accessors |
| `peerhost()` | `none` | new | 1. Context / message accessors |
| `username()` | `none` | new | 1. Context / message accessors |
| `payload()` | `none` | new | 1. Context / message accessors |
| `payload(path)` | `string` | new | 1. Context / message accessors |
| `contains_topic(filters, topic)` | `array, string` | new | 1. Context / message accessors |
| `contains_topic(filters, topic, qos)` | `array, string, integer` | new | 1. Context / message accessors |
| `contains_topic_match(filters, topic)` | `array, string` | new | 1. Context / message accessors |
| `contains_topic_match(filters, topic, qos)` | `array, string, integer` | new | 1. Context / message accessors |
| `null()` | `none` | new | 1. Context / message accessors |
| `coalesce(...)` | `any...` | existing | 1. Context / message accessors |
| `coalesce_ne(...)` | `any...` | new | 1. Context / message accessors |
| `abs(n)` | `number` | existing | 2. Math |
| `acos(n)` | `number` | existing | 2. Math |
| `acosh(n)` | `number` | new | 2. Math |
| `asin(n)` | `number` | existing | 2. Math |
| `asinh(n)` | `number` | new | 2. Math |
| `atan(n)` | `number` | existing | 2. Math |
| `atanh(n)` | `number` | new | 2. Math |
| `ceil(n)` | `number` | existing | 2. Math |
| `cos(n)` | `number` | existing | 2. Math |
| `cosh(n)` | `number` | existing | 2. Math |
| `exp(n)` | `number` | existing | 2. Math |
| `floor(n)` | `number` | existing | 2. Math |
| `fmod(x, y)` | `number, number` | new | 2. Math |
| `log(n)` | `number` | existing | 2. Math |
| `log10(n)` | `number` | existing | 2. Math |
| `log2(n)` | `number` | existing | 2. Math |
| `power(x, y)` | `number, number` | existing | 2. Math |
| `round(n)` | `number` | existing | 2. Math |
| `sin(n)` | `number` | existing | 2. Math |
| `sinh(n)` | `number` | existing | 2. Math |
| `sqrt(n)` | `number` | existing | 2. Math |
| `tan(n)` | `number` | existing | 2. Math |
| `tanh(n)` | `number` | existing | 2. Math |
| `bitnot(i)` | `number` | existing | 3. Bitwise |
| `bitand(x, y)` | `number, number` | existing | 3. Bitwise |
| `bitor(x, y)` | `number, number` | existing | 3. Bitwise |
| `bitxor(x, y)` | `number, number` | existing | 3. Bitwise |
| `bitsl(x, n)` | `number, number` | new | 3. Bitwise |
| `bitsr(x, n)` | `number, number` | new | 3. Bitwise |
| `bitsize(b)` | `bytes|string` | new | 4. Bit and byte |
| `bytesize(b)` | `bytes|string` | new | 4. Bit and byte |
| `subbits(b, len)` | `bytes|string, number` | new | 4. Bit and byte |
| `subbits(b, start, len)` | `bytes|string, number, number` | new | 4. Bit and byte |
| `subbits(b, start, len, type)` | `bytes|string, number, number, any` | new | 4. Bit and byte |
| `subbits(b, start, len, type, signedness)` | `bytes|string, number, number, any, any` | new | 4. Bit and byte |
| `subbits(b, start, len, type, signedness, endianness)` | `bytes|string, number, number, any, any, any` | new | 4. Bit and byte |
| `str(v)` | `any` | new | 5. Type conversion |
| `str_utf8(v)` | `any` | new | 5. Type conversion |
| `str_utf16_le(v)` | `any` | new | 5. Type conversion |
| `bool(v)` | `any` | new | 5. Type conversion |
| `int(v)` | `any` | new | 5. Type conversion |
| `float(v)` | `any` | new | 5. Type conversion |
| `float(v, decimals)` | `any, any` | new | 5. Type conversion |
| `float2str(f, precision)` | `any, number` | new | 5. Type conversion |
| `map(v)` | `any` | new | 5. Type conversion |
| `bin2hexstr(b)` | `bytes|string` | new | 5. Type conversion |
| `bin2hexstr(b, prefix)` | `bytes|string, string` | new | 5. Type conversion |
| `hexstr2bin(s)` | `string` | new | 5. Type conversion |
| `hexstr2bin(s, prefix)` | `string, string` | new | 5. Type conversion |
| `sqlserver_bin2hexstr(b)` | `bytes|string` | new | 5. Type conversion |
| `is_null(v)` | `any` | new | 6. Type checks |
| `is_null_var(v)` | `any` | new | 6. Type checks |
| `is_not_null(v)` | `any` | new | 6. Type checks |
| `is_not_null_var(v)` | `any` | new | 6. Type checks |
| `is_str(v)` | `any` | new | 6. Type checks |
| `is_bool(v)` | `any` | new | 6. Type checks |
| `is_int(v)` | `any` | new | 6. Type checks |
| `is_float(v)` | `any` | new | 6. Type checks |
| `is_num(v)` | `any` | new | 6. Type checks |
| `is_map(v)` | `any` | new | 6. Type checks |
| `is_array(v)` | `any` | new | 6. Type checks |
| `is_empty(v)` | `any` | new | 6. Type checks |
| `lower(s)` | `string` | existing | 7. Strings |
| `ltrim(s)` | `string` | existing | 7. Strings |
| `reverse(s)` | `string` | existing | 7. Strings |
| `rtrim(s)` | `string` | existing | 7. Strings |
| `rtrim(s, chars)` | `string, any` | new | 7. Strings |
| `rm_prefix(s, prefix)` | `string, string` | new | 7. Strings |
| `strlen(s)` | `string` | adapter | 7. Strings |
| `substr(s, start)` | `string, number` | adapter | 7. Strings |
| `substr(s, start, len)` | `string, number, number` | adapter | 7. Strings |
| `trim(s)` | `string` | existing | 7. Strings |
| `upper(s)` | `string` | existing | 7. Strings |
| `split(s, sep)` | `string, string` | adapter | 7. Strings |
| `split(s, sep, opt)` | `string, string, any` | new | 7. Strings |
| `concat(a, b)` | `any, bytes|string` | adapter | 7. Strings |
| `concat(list)` | `array` | adapter | 7. Strings |
| `tokens(s, seps)` | `string, any` | new | 7. Strings |
| `tokens(s, seps, nocrlf)` | `string, any, any` | new | 7. Strings |
| `sprintf_s(fmt, args)` | `string, any` | new | 7. Strings |
| `pad(s, len)` | `string, number` | new | 7. Strings |
| `pad(s, len, side)` | `string, number, any` | new | 7. Strings |
| `pad(s, len, side, char)` | `string, number, any, any` | new | 7. Strings |
| `replace(s, pat, rep)` | `string, string, any` | existing | 7. Strings |
| `replace(s, pat, rep, where)` | `string, string, any, any` | new | 7. Strings |
| `regex_match(s, re)` | `string, any` | adapter | 7. Strings |
| `regex_replace(s, re, rep)` | `string, any, any` | adapter | 7. Strings |
| `regex_extract(s, re)` | `string, any` | adapter | 7. Strings |
| `ascii(c)` | `any` | new | 7. Strings |
| `find(s, pat)` | `string, string` | new | 7. Strings |
| `find(s, pat, dir)` | `string, string, any` | new | 7. Strings |
| `join_to_string(list)` | `array` | new | 7. Strings |
| `join_to_string(sep, list)` | `string, array` | new | 7. Strings |
| `map_to_redis_hset_args(m)` | `map` | new | 7. Strings |
| `join_to_sql_values_string(list)` | `array` | new | 7. Strings |
| `jq(prog, json)` | `any, any` | new | 7. Strings |
| `jq(prog, json, timeout_ms)` | `any, any, any` | new | 7. Strings |
| `unescape(s)` | `string` | new | 7. Strings |
| `map_new()` | `none` | new | 8. Maps |
| `map_get(k, m)` | `string, map` | new | 8. Maps |
| `map_get(k, m, dflt)` | `string, map, any` | new | 8. Maps |
| `map_put(k, v, m)` | `string, any, map` | new | 8. Maps |
| `map_keys(m)` | `map` | adapter | 8. Maps |
| `map_values(m)` | `map` | adapter | 8. Maps |
| `map_to_entries(m)` | `map` | new | 8. Maps |
| `map_size(m)` | `map` | new | 8. Maps |
| `mget(k, m)` | `string, map` | new | 8. Maps |
| `mget(k, m, dflt)` | `string, map, any` | new | 8. Maps |
| `mput(k, v, m)` | `string, any, map` | new | 8. Maps |
| `nth(n, list)` | `number, array` | new | 9. Arrays |
| `length(list)` | `array` | adapter | 9. Arrays |
| `sublist(len, list)` | `number, array` | new | 9. Arrays |
| `sublist(start, len, list)` | `number, number, array` | new | 9. Arrays |
| `first(list)` | `array` | new | 9. Arrays |
| `last(list)` | `array` | new | 9. Arrays |
| `contains(elm, list)` | `any, array` | adapter | 9. Arrays |
| `md5(s)` | `string` | existing | 10. Hash, compression, encoding, dates, UUID/system, state |
| `sha(s)` | `string` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `sha256(s)` | `string` | existing | 10. Hash, compression, encoding, dates, UUID/system, state |
| `hash(type, data)` | `any, any` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `hash_to_range(v, min, max)` | `any, number, number` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `map_to_range(v, min, max)` | `any, number, number` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `zip(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `unzip(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `gzip(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `gunzip(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `zip_compress(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `zip_uncompress(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `lz4_compress(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `lz4_uncompress(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `base64_encode(b)` | `bytes|string` | existing | 10. Hash, compression, encoding, dates, UUID/system, state |
| `base64_encode(b, o1)` | `bytes|string, string` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `base64_encode(b, o1, o2)` | `bytes|string, string, string` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `base64_decode(s)` | `string` | existing | 10. Hash, compression, encoding, dates, UUID/system, state |
| `base64_decode(s, o1)` | `string, string` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `base64_decode(s, o1, o2)` | `string, string, string` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `json_encode(v)` | `any` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `json_decode(s)` | `string` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `term_encode(t)` | `any` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `term_decode(b)` | `bytes|string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `now_rfc3339()` | `none` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `now_rfc3339(unit)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `unix_ts_to_rfc3339(epoch)` | `number` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `unix_ts_to_rfc3339(epoch, unit)` | `number, string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `rfc3339_to_unix_ts(s)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `rfc3339_to_unix_ts(s, unit)` | `string, string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `now_timestamp()` | `none` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `now_timestamp(unit)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `format_date(unit, offset, fmt)` | `string, string, string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `format_date(unit, offset, fmt, epoch)` | `string, string, string, number` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `date_to_unix_ts(unit, fmt, s)` | `string, string, string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `date_to_unix_ts(unit, offset, fmt, s)` | `string, string, string, string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `timezone_to_second(tz)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `timezone_to_offset_seconds(tz)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `mongo_date()` | `none` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `mongo_date(ts)` | `number` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `mongo_date(ts, unit)` | `number, string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `getenv(name)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `random()` | `none` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `uuid_v4()` | `none` | adapter | 10. Hash, compression, encoding, dates, UUID/system, state |
| `uuid_v4_no_hyphen()` | `none` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `proc_dict_get(k)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `proc_dict_put(k, v)` | `string, any` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `proc_dict_del(k)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `kv_store_get(k)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `kv_store_get(k, dflt)` | `string, any` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `kv_store_put(k, v)` | `string, any` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `kv_store_del(k)` | `string` | new | 10. Hash, compression, encoding, dates, UUID/system, state |
| `schema_encode(...)` | `any...` | deferred | 10. Hash, compression, encoding, dates, UUID/system, state |
| `schema_decode(...)` | `any...` | deferred | 10. Hash, compression, encoding, dates, UUID/system, state |
| `div(...)` | `any...` | new | stdlib |
| `spb_decode(...)` | `any...` | new | stdlib |
| `spb_encode(...)` | `any...` | new | stdlib |
| `sprintf(...)` | `any...` | new | stdlib |
| `topic_match(...)` | `any...` | new | stdlib |
