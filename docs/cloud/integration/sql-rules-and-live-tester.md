---
title: "SQL rules and live tester"
description: "Write SQL routing rules and test them against live payloads."
---

# SQL rules and live tester

Use this guide to create, edit, and test **SQL** rules against live **MQTT** messages and broker events.

An **SQL** rule filters incoming **MQTT** payloads with a query and sends matching data to one or more **Actions**.

![End-to-end MQTT data integration flow](../assets/svg/data-integration-flow.svg)

_Overview: Data moves from an MQTT topic through an SQL rule filter and into an output action._

## Steps

1. In the left navigation sidebar, click **Integration**, then click **Rules**.
2. Click **New rule** to clear the editor for a new rule.
3. Enter a unique identifier in **Rule ID**.
4. Enter a readable title in **Rule name**.
5. Enter a short summary in **Description**.
6. Keep **Enable rule** checked to run the rule immediately after saving.
7. Edit the query in **Rule SQL**.
8. Click any chip under **SQL function templates** to append a function comment to **Rule SQL**.
9. Click any chip under **Event templates** to replace **Rule SQL** with that event query.
10. Click **+ console** under **Actions** to log matched messages to the broker console.
11. Click **+ republish** under **Actions** to republish matched messages to another **MQTT** topic.
12. Enter a stored action name in **Custom action ID** if needed.
13. Click **Add action** to attach the custom action.
14. Click **Create rule** to save the rule on the broker.
15. Click **Advanced parameters** to expand the rule engine settings fields.
16. Click **Save engine settings** to apply the **Advanced parameters** changes on the broker.
17. Enter a test topic in **Sample topic** inside **Live SQL tester**.
18. Enter an optional event name in **Event type (optional)**.
19. Enter a JSON message in **Sample payload (JSON)**.
20. Click **Run SQL test** to test the rule against your sample message.

![SQL rules builder page showing the Rules list and Rule editor](../assets/screenshots/s07b/sql-rules-and-live-tester-step-01.png)

_Step 1: Open Rules from the Integration section in the left navigation sidebar._

![Rule editor filled with Rule ID, Rule name, Description, and Rule SQL](../assets/screenshots/s07b/sql-rules-and-live-tester-step-02.png)

_Step 2: Fill in Rule ID, Rule name, Description, and Rule SQL._

![Expanded Advanced parameters showing Rule engine settings fields](../assets/screenshots/s07b/sql-rules-and-live-tester-step-03.png)

_Step 3: Expand Advanced parameters to review Ignore $SYS messages, jq default timeout, and SSRF protection._

## Check the result

After you click **Create rule**, the new rule appears in the **Rules** table with its **Enabled** state button.

Selecting a rule opens the **Metrics** panel showing live match and execution counters plus **Reset metrics**.

After you click **Run SQL test**, **Live SQL tester** displays one of these outcomes:

- **Matched** (HTTP `200`): Shows a green **Matched** badge and JSON with `matched`, `projected`, and `output`.
- **No match** (HTTP `412`): Shows a neutral **No match (412 NOT_MATCH)** badge when the topic or `WHERE` filter does not match.
- **Validation error** (HTTP `400`): Shows an alert banner when **Rule SQL** or **Sample payload (JSON)** is invalid.
- **Tenant restriction** (HTTP `403`): Shows a notice stating `Tenant scope restricts rule testing in Mode A (HTTP 403).`.

After you click **Save engine settings**, a status notice confirms `Rule engine settings saved.` or reports Mode A HTTP `403`.

![Live SQL tester showing a green Matched badge and JSON output](../assets/screenshots/s07b/sql-rules-and-live-tester-step-04.png)

_Step 4: Confirm the Live SQL tester shows the Matched badge and projected JSON output._

## Broker SQL functions and rule events

The broker exposes 219 built-in SQL functions and 11 lifecycle rule events.

### Broker SQL functions

| Function                 | Category   | Arity | Aggregate | Description                                                                | Example                                                 |
| ------------------------ | ---------- | ----- | --------- | -------------------------------------------------------------------------- | ------------------------------------------------------- |
| `abs`                    | math       | 1     | No        | Absolute value of a number.                                                | `abs(-3)`                                               |
| `ceil`                   | math       | 1     | No        | Smallest integer not less than the value.                                  | `ceil(1.2)`                                             |
| `ceiling`                | math       | 1     | No        | Alias of ceil.                                                             | `ceiling(1.2)`                                          |
| `floor`                  | math       | 1     | No        | Largest integer not greater than the value.                                | `floor(1.8)`                                            |
| `round`                  | math       | 1-2   | No        | Round to the given decimals (default 0).                                   | `round(1.235, 2)`                                       |
| `sqrt`                   | math       | 1     | No        | Square root; Null for negatives.                                           | `sqrt(9)`                                               |
| `power`                  | math       | 2     | No        | Raise x to the power y.                                                    | `power(2, 10)`                                          |
| `pow`                    | math       | 2     | No        | Alias of power.                                                            | `pow(2, 10)`                                            |
| `sin`                    | math       | 1     | No        | Sine of radians.                                                           | `sin(0)`                                                |
| `cos`                    | math       | 1     | No        | Cosine of radians.                                                         | `cos(0)`                                                |
| `tan`                    | math       | 1     | No        | Tangent of radians.                                                        | `tan(0)`                                                |
| `asin`                   | math       | 1     | No        | Arc sine; Null outside [-1, 1].                                            | `asin(1)`                                               |
| `acos`                   | math       | 1     | No        | Arc cosine; Null outside [-1, 1].                                          | `acos(1)`                                               |
| `atan`                   | math       | 1     | No        | Arc tangent.                                                               | `atan(1)`                                               |
| `atan2`                  | math       | 2     | No        | Arc tangent of y/x with quadrant correction.                               | `atan2(1, 1)`                                           |
| `exp`                    | math       | 1     | No        | e raised to the value.                                                     | `exp(1)`                                                |
| `ln`                     | math       | 1-2   | No        | Natural or base-b logarithm.                                               | `ln(10)`                                                |
| `log`                    | math       | 1-2   | No        | Natural or base-b logarithm.                                               | `log(8, 2)`                                             |
| `log2`                   | math       | 1     | No        | Base-2 logarithm.                                                          | `log2(8)`                                               |
| `log10`                  | math       | 1     | No        | Base-10 logarithm.                                                         | `log10(100)`                                            |
| `sign`                   | math       | 1     | No        | Sign of the value: -1, 0 or 1.                                             | `sign(-5)`                                              |
| `mod`                    | math       | 2     | No        | Remainder of x divided by y.                                               | `mod(7, 3)`                                             |
| `cosh`                   | math       | 1     | No        | Hyperbolic cosine.                                                         | `cosh(0)`                                               |
| `sinh`                   | math       | 1     | No        | Hyperbolic sine.                                                           | `sinh(0)`                                               |
| `tanh`                   | math       | 1     | No        | Hyperbolic tangent.                                                        | `tanh(0)`                                               |
| `cot`                    | math       | 1     | No        | Cotangent of radians.                                                      | `cot(1)`                                                |
| `radians`                | math       | 1     | No        | Convert degrees to radians.                                                | `radians(180)`                                          |
| `degrees`                | math       | 1     | No        | Convert radians to degrees.                                                | `degrees(3.14159)`                                      |
| `bitand`                 | math       | 2     | No        | Bitwise AND of two integers.                                               | `bitand(6, 3)`                                          |
| `bitor`                  | math       | 2     | No        | Bitwise OR of two integers.                                                | `bitor(6, 3)`                                           |
| `bitxor`                 | math       | 2     | No        | Bitwise XOR of two integers.                                               | `bitxor(6, 3)`                                          |
| `bitnot`                 | math       | 1     | No        | Bitwise NOT of an integer.                                                 | `bitnot(6)`                                             |
| `pi`                     | math       | 0     | No        | The constant pi.                                                           | `pi()`                                                  |
| `rand`                   | math       | 0     | No        | Random float in [0, 1).                                                    | `rand()`                                                |
| `conv`                   | math       | 3     | No        | Convert a number string between radix 2-36 bases.                          | `conv('ff', 16, 10)`                                    |
| `concat`                 | string     | 1+    | No        | Concatenate all arguments into one string.                                 | `concat('a', 'b')`                                      |
| `lower`                  | string     | 1     | No        | Lowercase the string.                                                      | `lower('AB')`                                           |
| `upper`                  | string     | 1     | No        | Uppercase the string.                                                      | `upper('ab')`                                           |
| `length`                 | string     | 1     | No        | Character length of the string.                                            | `length('abc')`                                         |
| `trim`                   | string     | 1     | No        | Strip leading and trailing whitespace.                                     | `trim(' a ')`                                           |
| `ltrim`                  | string     | 1     | No        | Strip leading whitespace.                                                  | `ltrim(' a ')`                                          |
| `rtrim`                  | string     | 1     | No        | Strip trailing whitespace.                                                 | `rtrim(' a ')`                                          |
| `lpad`                   | string     | 2-3   | No        | Left-pad to length with an optional pad string.                            | `lpad('ab', 5, '0')`                                    |
| `rpad`                   | string     | 2-3   | No        | Right-pad to length with an optional pad string.                           | `rpad('ab', 5, '0')`                                    |
| `replace`                | string     | 3     | No        | Replace all occurrences of a substring.                                    | `replace('aaa', 'a', 'b')`                              |
| `split`                  | string     | 2     | No        | Split a string on a separator into an array.                               | `split('a,b', ',')`                                     |
| `reverse`                | string     | 1     | No        | Reverse the characters of a string.                                        | `reverse('abc')`                                        |
| `substr`                 | string     | 2-3   | No        | Substring with 0-based start and optional length.                          | `substr('abcdef', 1, 3)`                                |
| `substring`              | string     | 2-3   | No        | Substring with 1-based start and optional length.                          | `substring('abcdef', 1, 3)`                             |
| `startswith`             | string     | 2     | No        | Whether the string starts with the prefix.                                 | `startswith('abc', 'a')`                                |
| `endswith`               | string     | 2     | No        | Whether the string ends with the suffix.                                   | `endswith('abc', 'c')`                                  |
| `format_time`            | string     | 2     | No        | Format a datetime or epoch millis with a pattern.                          | `format_time(now(), 'yyyy-MM-dd HH:mm:ss')`             |
| `indexof`                | string     | 2     | No        | 0-based index of first substring occurrence; -1 if not found.              | `indexof('hello', 'll')`                                |
| `format`                 | string     | 2-3   | No        | Format number with decimal places and thousands grouping.                  | `format(1234.567, 2)`                                   |
| `array_contains`         | array      | 2     | No        | Whether the array contains the value.                                      | `array_contains([1, 2], 2)`                             |
| `array_join`             | array      | 1-2   | No        | Join array elements with an optional separator.                            | `array_join([1, 2], ',')`                               |
| `keys`                   | array      | 1     | No        | Keys of an object as an array.                                             | `keys(obj)`                                             |
| `values`                 | array      | 1     | No        | Values of an object as an array.                                           | `values(obj)`                                           |
| `object`                 | array      | 2     | No        | Construct an object from an array of keys and an array of values.          | `object(['a', 'b'], [1, 2])`                            |
| `zip`                    | array      | 1     | No        | Construct an object from an array of key-value pairs.                      | `zip([['a', 1], ['b', 2]])`                             |
| `items`                  | array      | 1     | No        | Return an array of key-value pair arrays from an object.                   | `items(obj)`                                            |
| `object_construct`       | array      | 0+    | No        | Build an object from key/value pairs.                                      | `object_construct('a', 1)`                              |
| `object_concat`          | array      | 2+    | No        | Merge objects left to right.                                               | `object_concat(o1, o2)`                                 |
| `erase`                  | array      | 2+    | No        | Remove keys from an object.                                                | `erase(obj, 'a')`                                       |
| `object_erase`           | array      | 2+    | No        | Alias of erase.                                                            | `object_erase(obj, 'a')`                                |
| `object_pick`            | array      | 2+    | No        | Keep only the listed keys of an object.                                    | `object_pick(obj, 'a')`                                 |
| `obj_to_kvpair_array`    | array      | 1     | No        | Object to an array of {key, value} pairs.                                  | `obj_to_kvpair_array(obj)`                              |
| `object_to_kvpair_array` | array      | 1     | No        | Alias of obj_to_kvpair_array.                                              | `object_to_kvpair_array(obj)`                           |
| `to_json`                | array      | 1     | No        | Serialize a value to a JSON string.                                        | `to_json(obj)`                                          |
| `tojson`                 | array      | 1     | No        | Alias of to_json.                                                          | `tojson(obj)`                                           |
| `parse_json`             | array      | 1     | No        | Parse a JSON string into a value.                                          | `parse_json('{"a":1}')`                                 |
| `parsejson`              | array      | 1     | No        | Alias of parse_json.                                                       | `parsejson('{"a":1}')`                                  |
| `json_parse`             | array      | 1     | No        | Alias of parse_json.                                                       | `json_parse('{"a":1}')`                                 |
| `array_create`           | array      | 0+    | No        | Create an array from the arguments.                                        | `array_create(1, 2)`                                    |
| `array_position`         | array      | 2     | No        | 0-based position of a value, or -1 when absent.                            | `array_position([1, 2], 2)`                             |
| `array_positions`        | array      | 2     | No        | All 0-based index positions of a value in an array.                        | `array_positions([1, 2, 2, 3, 2], 2)`                   |
| `array_length`           | array      | 1     | No        | Number of elements in the array.                                           | `array_length([1, 2])`                                  |
| `array_slice`            | array      | 3     | No        | Slice with 1-based inclusive bounds.                                       | `array_slice([1, 2, 3], 1, 2)`                          |
| `array_concat`           | array      | 2     | No        | Concatenate two arrays.                                                    | `array_concat([1], [2])`                                |
| `deduplicate`            | array      | 1     | No        | Remove duplicate array elements.                                           | `deduplicate([1, 1, 2])`                                |
| `cardinality`            | array      | 1     | No        | Number of elements in an array.                                            | `cardinality([1, 2])`                                   |
| `array_cardinality`      | array      | 1     | No        | Alias of cardinality.                                                      | `array_cardinality([1, 2])`                             |
| `element_at`             | array      | 2     | No        | Element at 1-based index (negatives from end).                             | `element_at([1, 2], -1)`                                |
| `array_contains_any`     | array      | 2     | No        | Whether the array holds any listed value.                                  | `array_contains_any([1, 2], [2, 3])`                    |
| `array_remove`           | array      | 2     | No        | Remove all occurrences of a value.                                         | `array_remove([1, 2, 1], 1)`                            |
| `array_distinct`         | array      | 1     | No        | Distinct array elements.                                                   | `array_distinct([1, 1, 2])`                             |
| `array_intersect`        | array      | 2     | No        | Elements present in both arrays.                                           | `array_intersect([1, 2], [2, 3])`                       |
| `array_union`            | array      | 2     | No        | Distinct union of two arrays.                                              | `array_union([1, 2], [2, 3])`                           |
| `array_except`           | array      | 2     | No        | Elements of the first array missing from the second.                       | `array_except([1, 2], [2])`                             |
| `array_max`              | array      | 1     | No        | Maximum array element.                                                     | `array_max([1, 2])`                                     |
| `array_min`              | array      | 1     | No        | Minimum array element.                                                     | `array_min([1, 2])`                                     |
| `array_avg`              | array      | 1     | No        | Average of numeric array elements.                                         | `array_avg([1, 2])`                                     |
| `array_flatten`          | array      | 1     | No        | Flatten one level of nesting.                                              | `array_flatten([[1], [2]])`                             |
| `array_sort`             | array      | 1     | No        | Sort array elements ascending.                                             | `array_sort([2, 1])`                                    |
| `repeat`                 | array      | 2     | No        | Repeat a value n times into an array.                                      | `repeat('a', 3)`                                        |
| `sequence`               | array      | 2-3   | No        | Integer sequence from start to stop with optional step.                    | `sequence(1, 5)`                                        |
| `kvpair_array_to_obj`    | array      | 1     | No        | Array of {key, value} pairs back to an object.                             | `kvpair_array_to_obj(pairs)`                            |
| `array_last_position`    | array      | 2     | No        | 0-based index of last occurrence of value; -1 if absent.                   | `array_last_position([1, 2, 1], 1)`                     |
| `array_shuffle`          | array      | 1     | No        | Randomly permute the elements of an array.                                 | `array_shuffle([1, 2, 3])`                              |
| `array_map`              | array      | 2     | No        | Apply a scalar function to each array element.                             | `array_map('abs', [-1, 2])`                             |
| `now`                    | datetime   | 0-1   | No        | Current UTC timestamp with optional format or precision.                   | `now()`                                                 |
| `current_timestamp`      | datetime   | 0-1   | No        | Current timestamp with optional format or precision.                       | `current_timestamp()`                                   |
| `local_timestamp`        | datetime   | 0-1   | No        | Current local timestamp with optional format or precision.                 | `local_timestamp()`                                     |
| `current_date`           | datetime   | 0     | No        | Current date.                                                              | `current_date()`                                        |
| `cur_date`               | datetime   | 0     | No        | Alias of current_date.                                                     | `cur_date()`                                            |
| `current_time`           | datetime   | 0     | No        | Current time.                                                              | `current_time()`                                        |
| `cur_time`               | datetime   | 0     | No        | Alias of current_time.                                                     | `cur_time()`                                            |
| `local_time`             | datetime   | 0     | No        | Current local time.                                                        | `local_time()`                                          |
| `format_date`            | datetime   | 2     | No        | Format epoch millis or RFC3339 with a pattern.                             | `format_date(ts, 'yyyy-MM-dd')`                         |
| `from_unix_time`         | datetime   | 1-2   | No        | Epoch seconds to timestamp with optional format.                           | `from_unix_time(1700000000)`                            |
| `date_parse`             | datetime   | 2     | No        | Parse a date string with a strftime format pattern.                        | `date_parse('2024-01-02', '%Y-%m-%d')`                  |
| `date_add`               | datetime   | 3     | No        | Add n units to a timestamp.                                                | `date_add('day', 1, ts)`                                |
| `date_diff`              | datetime   | 2-3   | No        | Difference of two timestamps in units.                                     | `date_diff('day', t1, t2)`                              |
| `date_calc`              | datetime   | 2     | No        | Calculates date based on date and duration string.                         | `date_calc('2019-01-01', '1h30m')`                      |
| `convert_tz`             | datetime   | 2-3   | No        | Converts a timestamp to target timezone.                                   | `convert_tz(ts, 'Asia/Shanghai')`                       |
| `year`                   | datetime   | 1     | No        | Year of a timestamp.                                                       | `year(ts)`                                              |
| `month`                  | datetime   | 1     | No        | Month of a timestamp (1-12).                                               | `month(ts)`                                             |
| `day`                    | datetime   | 1     | No        | Day of month of a timestamp.                                               | `day(ts)`                                               |
| `day_of_week`            | datetime   | 1     | No        | Weekday 1=Sunday through 7=Saturday.                                       | `day_of_week(ts)`                                       |
| `day_of_month`           | datetime   | 1     | No        | Day of month of a timestamp.                                               | `day_of_month(ts)`                                      |
| `day_of_year`            | datetime   | 1     | No        | Day of year of a timestamp.                                                | `day_of_year(ts)`                                       |
| `day_name`               | datetime   | 1     | No        | Weekday name of a timestamp.                                               | `day_name(ts)`                                          |
| `month_name`             | datetime   | 1     | No        | Month name of a timestamp.                                                 | `month_name(ts)`                                        |
| `microsecond`            | datetime   | 1     | No        | Microsecond part of a timestamp.                                           | `microsecond(ts)`                                       |
| `last_day`               | datetime   | 1     | No        | Last day of the timestamp month.                                           | `last_day(ts)`                                          |
| `to_seconds`             | datetime   | 1     | No        | Days since year 0 as seconds.                                              | `to_seconds(ts)`                                        |
| `from_days`              | datetime   | 1     | No        | Days since year 0 back to a date.                                          | `from_days(739000)`                                     |
| `hour`                   | datetime   | 1     | No        | Hour of a timestamp.                                                       | `hour(ts)`                                              |
| `minute`                 | datetime   | 1     | No        | Minute of a timestamp.                                                     | `minute(ts)`                                            |
| `second`                 | datetime   | 1     | No        | Second of a timestamp.                                                     | `second(ts)`                                            |
| `json_path_query`        | json       | 2     | No        | All values matching a JSON path.                                           | `json_path_query(doc, '$.a')`                           |
| `json_path_query_first`  | json       | 2     | No        | First value matching a JSON path.                                          | `json_path_query_first(doc, '$.a')`                     |
| `json_path_exists`       | json       | 2     | No        | Whether a JSON path matches anything.                                      | `json_path_exists(doc, '$.a')`                          |
| `json_map`               | json       | 0+    | No        | Build an object from key/value pairs.                                      | `json_map('a', 1)`                                      |
| `md5`                    | crypto     | 1     | No        | MD5 hex digest of a string.                                                | `md5('abc')`                                            |
| `sha256`                 | crypto     | 1     | No        | SHA-256 hex digest of a string.                                            | `sha256('abc')`                                         |
| `sha512`                 | crypto     | 1     | No        | SHA-512 hex digest of a string.                                            | `sha512('abc')`                                         |
| `sha1`                   | crypto     | 1     | No        | SHA-1 hex digest of a string.                                              | `sha1('abc')`                                           |
| `sha384`                 | crypto     | 1     | No        | SHA-384 hex digest of a string.                                            | `sha384('abc')`                                         |
| `crc32`                  | crypto     | 1     | No        | IEEE CRC-32 checksum of a string.                                          | `crc32('abc')`                                          |
| `regexp_matches`         | crypto     | 2     | No        | Whether the text matches the regex.                                        | `regexp_matches('abc', '^a')`                           |
| `regexp_replace`         | crypto     | 3     | No        | Replace regex matches in text.                                             | `regexp_replace('abc', 'b', 'x')`                       |
| `regexp_substring`       | crypto     | 2     | No        | First regex match (group 1 preferred).                                     | `regexp_substring('abc123', '[0-9]+')`                  |
| `regexp_substr`          | crypto     | 2     | No        | First regex match (group 1 preferred).                                     | `regexp_substr('abc123', '[0-9]+')`                     |
| `split_value`            | crypto     | 3     | No        | 0-based split segment at an index.                                         | `split_value('a,b', ',', 0)`                            |
| `numbytes`               | crypto     | 1     | No        | UTF-8 byte length of a string.                                             | `numbytes('abc')`                                       |
| `chr`                    | crypto     | 1     | No        | Unicode character for a code point.                                        | `chr(65)`                                               |
| `trunc`                  | crypto     | 1-2   | No        | Truncate toward zero with optional decimals.                               | `trunc(1.99)`                                           |
| `hex2dec`                | crypto     | 1     | No        | Hexadecimal string to decimal.                                             | `hex2dec('ff')`                                         |
| `dec2hex`                | crypto     | 1     | No        | Decimal to 0x-prefixed lowercase hex.                                      | `dec2hex(255)`                                          |
| `encode`                 | crypto     | 2     | No        | Encode a value with the named method.                                      | `encode('abc', 'base64')`                               |
| `base64_encode`          | crypto     | 1     | No        | Base64-encode a value.                                                     | `base64_encode('abc')`                                  |
| `decode`                 | crypto     | 2     | No        | Decode text with the named method.                                         | `decode('YWJj', 'base64')`                              |
| `base64_decode`          | crypto     | 1     | No        | Base64-decode text.                                                        | `base64_decode('YWJj')`                                 |
| `compress`               | crypto     | 2     | No        | Compress input with zlib, gzip, flate, or zstd.                            | `compress('abc', 'zlib')`                               |
| `decompress`             | crypto     | 2     | No        | Decompress input with zlib, gzip, flate, or zstd.                          | `decompress('eJxLTEoGAAJNASc=', 'zlib')`                |
| `cast`                   | conversion | 1-2   | No        | Convert a value to the target type.                                        | `cast(x, 'bigint')`                                     |
| `delay`                  | conversion | 2     | No        | Delay rule execution for the specified milliseconds and return value.      | `delay(10, 'ok')`                                       |
| `unnest`                 | conversion | 1     | No        | Expands an array into multiple rows.                                       | `unnest(arr)`                                           |
| `extract`                | conversion | 1     | No        | Expands a map object onto the current row.                                 | `extract(obj)`                                          |
| `coalesce`               | conversion | 1+    | No        | First non-null argument.                                                   | `coalesce(a, b, 0)`                                     |
| `isnan`                  | conversion | 1     | No        | Whether the value is NaN.                                                  | `isnan(x)`                                              |
| `isnumeric`              | conversion | 1     | No        | Whether the value is numeric.                                              | `isnumeric(x)`                                          |
| `nvl`                    | conversion | 2     | No        | The value, or a default when null.                                         | `nvl(a, 0)`                                             |
| `isnull`                 | conversion | 1     | No        | Whether the value is null.                                                 | `isnull(a)`                                             |
| `tstamp`                 | conversion | 0     | No        | Current epoch milliseconds.                                                | `tstamp()`                                              |
| `uuid`                   | conversion | 0     | No        | New random UUID string.                                                    | `uuid()`                                                |
| `newuuid`                | conversion | 0     | No        | Alias of uuid.                                                             | `newuuid()`                                             |
| `avg`                    | aggregate  | 1     | Yes       | Average of column values.                                                  | `avg(temp)`                                             |
| `collect`                | aggregate  | 1     | Yes       | Collect column values into an array.                                       | `collect(*)`                                            |
| `count`                  | aggregate  | 1     | Yes       | Row or non-null value count.                                               | `count(*)`                                              |
| `last_value`             | aggregate  | 1-2   | Yes       | Last non-null value with optional null skipping.                           | `last_value(temp)`                                      |
| `latest`                 | aggregate  | 1-2   | Yes       | Most recent column value with optional default.                            | `latest(temp)`                                          |
| `lead`                   | aggregate  | 1-4   | Yes       | Value n rows ahead with optional default and ignoreNull.                   | `lead(temp, 1)`                                         |
| `max`                    | aggregate  | 1     | Yes       | Maximum column value.                                                      | `max(temp)`                                             |
| `median`                 | aggregate  | 1     | Yes       | Median of column values.                                                   | `median(temp)`                                          |
| `merge_agg`              | aggregate  | 1     | Yes       | Merge object values left to right.                                         | `merge_agg(obj)`                                        |
| `min`                    | aggregate  | 1     | Yes       | Minimum column value.                                                      | `min(temp)`                                             |
| `percentile`             | aggregate  | 2     | Yes       | Continuous percentile by interpolation.                                    | `percentile(temp, 0.9)`                                 |
| `percentile_cont`        | aggregate  | 2     | Yes       | Continuous percentile by interpolation.                                    | `percentile_cont(temp, 0.9)`                            |
| `percentile_disc`        | aggregate  | 2     | Yes       | Discrete percentile value.                                                 | `percentile_disc(temp, 0.9)`                            |
| `row_number`             | aggregate  | 0     | Yes       | 1-based row number in the batch.                                           | `row_number()`                                          |
| `stddev`                 | aggregate  | 1     | Yes       | Population standard deviation.                                             | `stddev(temp)`                                          |
| `stddevs`                | aggregate  | 1     | Yes       | Sample standard deviation.                                                 | `stddevs(temp)`                                         |
| `sum`                    | aggregate  | 1     | Yes       | Sum of column values.                                                      | `sum(temp)`                                             |
| `var`                    | aggregate  | 1     | Yes       | Population variance.                                                       | `var(temp)`                                             |
| `vars`                   | aggregate  | 1     | Yes       | Sample variance.                                                           | `vars(temp)`                                            |
| `last_agg_hit_count`     | aggregate  | 0     | Yes       | Accumulated trigger count of aggregate rule.                               | `last_agg_hit_count()`                                  |
| `last_agg_hit_time`      | aggregate  | 0     | Yes       | Timestamp of last aggregate rule hit.                                      | `last_agg_hit_time()`                                   |
| `acc_avg`                | analytic   | 1     | No        | Running average over the stream.                                           | `acc_avg(temp)`                                         |
| `acc_count`              | analytic   | 1     | No        | Running count of non-null values.                                          | `acc_count(temp)`                                       |
| `acc_map_agg`            | analytic   | 2     | No        | Running map keyed by the first argument.                                   | `acc_map_agg(k, v)`                                     |
| `acc_max`                | analytic   | 1     | No        | Running maximum over the stream.                                           | `acc_max(temp)`                                         |
| `acc_max_by`             | analytic   | 2     | No        | Running value with the maximum key.                                        | `acc_max_by(ts, temp)`                                  |
| `acc_min`                | analytic   | 1     | No        | Running minimum over the stream.                                           | `acc_min(temp)`                                         |
| `acc_min_by`             | analytic   | 2     | No        | Running value with the minimum key.                                        | `acc_min_by(ts, temp)`                                  |
| `acc_sum`                | analytic   | 1     | No        | Running sum over the stream.                                               | `acc_sum(temp)`                                         |
| `changed_col`            | analytic   | 1     | No        | Current value when it changed, else Null.                                  | `changed_col(temp)`                                     |
| `had_changed`            | analytic   | 1     | No        | Whether the column value changed.                                          | `had_changed(temp)`                                     |
| `lag`                    | analytic   | 1-4   | No        | Value n rows behind with optional default and ignoreNull.                  | `lag(temp, 1)`                                          |
| `changed_cols`           | analytic   | 2+    | No        | Columns that changed compared to previous emit.                            | `changed_cols('', true, col1)`                          |
| `acc_collect`            | analytic   | 1     | No        | Collects non-nil expression results into an array.                         | `acc_collect(val)`                                      |
| `acc_distinct_collect`   | analytic   | 1     | No        | Collects unique non-nil expression results into an array preserving order. | `acc_distinct_collect(val)`                             |
| `distinct_acc`           | analytic   | 1     | No        | Alias of acc_distinct_collect.                                             | `distinct_acc(val)`                                     |
| `event_time`             | system     | 0     | No        | Event timestamp of the current record.                                     | `event_time()`                                          |
| `meta`                   | system     | 1     | No        | Message metadata from `__meta__`/`meta` when present, else null (use `topic()` / `msgid()` for MQTT fields). | `meta('id')`                                            |
| `mqtt`                   | system     | 1     | No        | MQTT metadata from `__mqtt__`/`mqtt` when present, else null (use `topic()` / `msgid()` for MQTT fields).    | `mqtt('topic')`                                         |
| `rule_id`                | system     | 0     | No        | Id of the executing rule.                                                  | `rule_id()`                                             |
| `window_end`             | system     | 0     | No        | End bound of the current window.                                           | `window_end()`                                          |
| `window_start`           | system     | 0     | No        | Start bound of the current window.                                         | `window_start()`                                        |
| `rule_start`             | system     | 0     | No        | Rule start timestamp in int64 format.                                      | `rule_start()`                                          |
| `last_hit_count`         | system     | 0     | No        | Accumulated trigger count of continuous rule.                              | `last_hit_count()`                                      |
| `last_hit_time`          | system     | 0     | No        | Timestamp of last continuous rule hit.                                     | `last_hit_time()`                                       |
| `get_keyed_state`        | system     | 3     | No        | Keyed state value from database with type casting and default.             | `get_keyed_state('k', 'string', '')`                    |
| `cosine_similarity`      | vector     | 2     | No        | Cosine similarity between two numerical vectors [-1.0, 1.0].               | `cosine_similarity([1.0, 0.0], [0.0, 1.0])`             |
| `vector_l2`              | vector     | 2     | No        | Euclidean L2 distance between two numerical vectors.                       | `vector_l2([1.0, 2.0], [4.0, 6.0])`                     |
| `vector_dot`             | vector     | 2     | No        | Dot product between two numerical vectors.                                 | `vector_dot([1.0, 2.0], [3.0, 4.0])`                    |
| `vector_match`           | vector     | 2-3   | No        | Find top K nearest candidate vectors or objects by cosine similarity.      | `vector_match([1.0, 0.0], [[1.0, 0.0], [0.0, 1.0]], 1)` |
| `wasm_run`               | plugin     | 2+    | No        | Execute an exported scalar function from a loaded WebAssembly module.      | `wasm_run('math', 'add', 10, 20)`                       |

Stateful functions keep their state in memory for each rule. Limits are 9,999 state keys per rule, 1 MiB per rule, 8 MiB per tenant, and 64 MiB for the broker. A per-rule limit (`1 MiB` or `9,999` keys) clears the rule state and stops the rule until you update or delete it. Tenant (`8 MiB`) and broker (`64 MiB`) limits clear only rules with more than `64 KiB` of state. Those rules start again with an empty state when memory is free. A change of the rule SQL or topic filter also resets the state. Deleting the rule or tenant, or restarting the broker, clears the state.

### Broker rule events

| Event topic                           | Description                                                                          |
| ------------------------------------- | ------------------------------------------------------------------------------------ |
| `$events/client_connected`            | A client connected; fired at bind when the broker accepts the connection             |
| `$events/client_disconnected`         | A client disconnected; fired at unbind on clean close and at disconnect on TCP close |
| `$events/client_connack`              | The broker answered a connect; fired at bind with the return code                    |
| `$events/client_check_authz_complete` | An authorization check finished; fired at subscribe and publish with the verdict     |
| `$events/session_subscribed`          | A session subscribed; fired at subscribe with the filter and options                 |
| `$events/session_unsubscribed`        | A session unsubscribed; fired at unsubscribe with the filter                         |
| `$events/message_delivered`           | A message reached a subscriber mailbox; fired at fan-out per delivery                |
| `$events/message_acked`               | A client acknowledged a message; fired at PUBACK with the packet id                  |
| `$events/message_dropped`             | A message was dropped; fired at quota shed and at detached clean sessions            |
| `$events/delivery_dropped`            | A delivery missed its mailbox; fired at route failure for dead connections           |
| `$events/schema_validation_failed`    | A message failed schema validation; fired at ingress before message routing          |

## Every option on this screen

### Main settings

- **Option label and key:** **Tenant filter** (`tenant`).
- **What it does:** Filters the rules list and rule actions to a single tenant namespace.
- **Default and allowed values:** Empty string by default; accepts any valid tenant ID string.
- **Example and error behavior:** Example: `acme-iot`. Invalid or unauthorized tenants return HTTP `403` or an empty list.

- **Option label and key:** **Refresh** (`refresh`).
- **What it does:** Reloads the **Rules** table from the broker using the current **Page**, **Limit**, and **Tenant filter**.
- **Default and allowed values:** Always enabled button.
- **Example and error behavior:** Example: click **Refresh** after external updates. Network or auth errors appear in the top alert banner.

- **Option label and key:** **New rule** (`new_rule`).
- **What it does:** Clears the current selection and resets the **Rule editor** to the default template.
- **Default and allowed values:** Always enabled button.
- **Example and error behavior:** Example: click **New rule** before entering `s07b-temp-alert`. Unsaved edits in the form are discarded.

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects which 1-based page of rules to display in the **Rules** table.
- **Default and allowed values:** Integer starting at `1` (default `1`).
- **Example and error behavior:** Example: `1`. Values below `1` clamp automatically to `1`.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of rules returned per page.
- **Default and allowed values:** Integer from `1` to `1000` (default `25`).
- **Example and error behavior:** Example: `25`. Values outside `1..1000` clamp to the nearest bound.

- **Option label and key:** **State toggle** (`toggle_enable`).
- **What it does:** Switches an existing rule between **Enabled** and **Disabled** directly from the **Rules** table.
- **Default and allowed values:** Button displaying **Enabled** or **Disabled**.
- **Example and error behavior:** Example: click **Enabled** to pause a rule. Broker update errors appear in the alert banner.

- **Option label and key:** **Delete** (`delete_rule`).
- **What it does:** Permanently removes the rule from the broker and clears the editor if that rule was selected.
- **Default and allowed values:** Danger button labeled **Delete &lt;id&gt;**.
- **Example and error behavior:** Example: click **Delete s07b-temp-alert**. Missing or unauthorized rules display an alert banner.

- **Option label and key:** **Reset metrics** (`reset_metrics`).
- **What it does:** Resets the match, pass, and action execution counters for the selected rule to zero.
- **Default and allowed values:** Visible only when a rule is selected.
- **Example and error behavior:** Example: click **Reset metrics** before a test run. Mode A tenant scope shows HTTP `403` notice.

- **Option label and key:** **Rule ID** (`id`).
- **What it does:** Sets the unique identifier for the rule on the broker.
- **Default and allowed values:** Empty string by default; server assigns an ID if left blank on create.
- **Example and error behavior:** Example: `s07b-temp-alert`. Duplicate IDs return HTTP `409` conflict error.

- **Option label and key:** **Rule name** (`name`).
- **What it does:** Sets a human-friendly display name shown in the **Rules** table.
- **Default and allowed values:** Empty string by default; optional text string.
- **Example and error behavior:** Example: `High temperature alert`. Omitting the name falls back to displaying **Rule ID**.

- **Option label and key:** **Description** (`description`).
- **What it does:** Stores optional notes explaining what the rule filters and triggers.
- **Default and allowed values:** Empty string by default; optional text string.
- **Example and error behavior:** Example: `Alert when sensor temperature exceeds 30 C`. No client-side length restriction applies.

- **Option label and key:** **Enable rule** (`enable`).
- **What it does:** Controls whether the rule actively evaluates incoming messages after saving.
- **Default and allowed values:** Checkbox; checked (`true`) by default.
- **Example and error behavior:** Example: checked (`true`). Uncheck to save a draft rule without running it.

- **Option label and key:** **Rule SQL** (`sql`).
- **What it does:** Defines the SQL query with `SELECT`, `FROM`, and optional `WHERE` clauses to filter messages.
- **Default and allowed values:** Multi-line SQL text; defaults to `SELECT payload.temp AS temp FROM "sensors/#" WHERE payload.temp > 30`.
- **Example and error behavior:** Example: `SELECT payload.temp AS temp FROM "sensors/#" WHERE payload.temp > 30`. Invalid syntax returns HTTP `400`.

- **Option label and key:** **SQL function templates** (`function_templates`).
- **What it does:** Appends a template comment for a broker SQL function into **Rule SQL** when clicked.
- **Default and allowed values:** Chip list populated from `/api/v1/rules/functions` or built-in defaults.
- **Example and error behavior:** Example: click `json_decode`. Falls back to built-in defaults with a notice if HTTP `403` occurs.

- **Option label and key:** **Event templates** (`event_templates`).
- **What it does:** Replaces **Rule SQL** with `SELECT * FROM` for the selected broker lifecycle event.
- **Default and allowed values:** Chip list populated from `/api/v1/rule_events` or built-in defaults.
- **Example and error behavior:** Example: click `$events/client_connected`. Falls back to built-in defaults with a notice if HTTP `403` occurs.

- **Option label and key:** **Actions** (`actions`).
- **What it does:** Lists built-in and stored actions attached to the rule; click chips to add or remove `×`.
- **Default and allowed values:** Defaults to `["console"]`; offers `+ console`, `+ republish`, and stored action IDs.
- **Example and error behavior:** Example: `console`. Selecting `republish` without a target `topic` argument returns HTTP `400`.

- **Option label and key:** **Custom action ID** (`custom_action_id`).
- **What it does:** Lets you type any stored action ID and attach it with **Add action**.
- **Default and allowed values:** Empty string by default; ignores blank or duplicate IDs.
- **Example and error behavior:** Example: `webhook-alerts`. Unknown action IDs fail broker validation on save with HTTP `400`.

- **Option label and key:** **Create rule** or **Update rule** (`save_rule`).
- **What it does:** Saves a new rule via `POST` or updates the selected rule via `PUT`.
- **Default and allowed values:** Button disabled while a save request is running.
- **Example and error behavior:** Example: click **Create rule**. Broker validation errors display in the top alert banner.

- **Option label and key:** **Save engine settings** (`save_engine_settings`).
- **What it does:** Persists the **Advanced parameters** settings to the broker.
- **Default and allowed values:** Always enabled button.
- **Example and error behavior:** Example: click **Save engine settings**. Mode A tenant scope displays HTTP `403` status notice.

- **Option label and key:** **Test stored rule** (`use_stored_rule`).
- **What it does:** Switches **Live SQL tester** between testing the selected stored rule and testing inline **Rule SQL**.
- **Default and allowed values:** Checkbox visible when a rule is selected; checked (`true`) by default.
- **Example and error behavior:** Example: checked when testing `s07b-temp-alert`. Uncheck to edit and test unsaved SQL inline.

- **Option label and key:** **Sample topic** (`topic`).
- **What it does:** Sets the simulated **MQTT** topic string passed to **Live SQL tester**.
- **Default and allowed values:** Text string; defaults to `sensors/floor1/temp`.
- **Example and error behavior:** Example: `sensors/floor1/temp`. Topics outside the rule `FROM` pattern return `412 NOT_MATCH`.

- **Option label and key:** **Event type (optional)** (`event_type`).
- **What it does:** Sets an optional lifecycle event type such as `message.publish` for the test run.
- **Default and allowed values:** Empty string by default; optional event name string.
- **Example and error behavior:** Example: `message.publish`. Leave blank for standard **MQTT** publish message tests.

- **Option label and key:** **Sample payload (JSON)** (`payload`).
- **What it does:** Provides the simulated JSON message body evaluated by the rule `SELECT` and `WHERE` clauses.
- **Default and allowed values:** Multi-line JSON text; defaults to `{ "temp": 24.5 }`.
- **Example and error behavior:** Example: `{ "temp": 35.2 }`. Invalid JSON shows `Sample payload must be valid JSON.`.

- **Option label and key:** **Run SQL test** (`run_sql_test`).
- **What it does:** Sends the rule, topic, and sample payload to the broker test endpoint and renders the outcome.
- **Default and allowed values:** Button disabled while a test request is running.
- **Example and error behavior:** Example: click **Run SQL test**. Non-matching inputs show `No match (412 NOT_MATCH)`.

### Advanced parameters

- **Option label and key:** **Ignore $SYS messages** (`ignore_sys_message`).
- **What it does:** Skips internal `$SYS/#` broker system messages during rule evaluation when enabled.
- **Default and allowed values:** Boolean toggle; defaults to `true`.
- **Example and error behavior:** Example: `true`. Disable only if your rules intentionally process `$SYS/#` topics.

- **Option label and key:** **jq default timeout** (`jq_function_default_timeout`).
- **What it does:** Sets the maximum execution duration for `jq` transformations inside SQL rules.
- **Default and allowed values:** Duration string; defaults to `10s`.
- **Example and error behavior:** Example: `10s`. Invalid duration strings fail broker validation on **Save engine settings**.

- **Option label and key:** **Enable SSRF guard** (`ssrf.enable`).
- **What it does:** Blocks rule actions and HTTP calls from reaching private or metadata IP addresses.
- **Default and allowed values:** Boolean toggle; defaults to `true`.
- **Example and error behavior:** Example: `true`. Keep enabled in production to prevent server-side request forgery.

- **Option label and key:** **Allowed CIDRs** (`ssrf.allow_cidrs`).
- **What it does:** Lists CIDR IP ranges explicitly permitted even when **Enable SSRF guard** is active.
- **Default and allowed values:** Array of CIDR strings; defaults to `[]` (empty).
- **Example and error behavior:** Example: `198.51.100.0/24`. Malformed CIDR notation fails broker validation on save.

- **Option label and key:** **Denied CIDRs** (`ssrf.deny_cidrs`).
- **What it does:** Lists CIDR IP ranges blocked by the SSRF protection guard.
- **Default and allowed values:** Array of CIDR strings; broker defaults include loopback, link-local, and RFC 1918 ranges.
- **Example and error behavior:** Example: `127.0.0.0/8`. Malformed CIDR notation fails broker validation on save.

- **Option label and key:** **Denied hosts** (`ssrf.deny_hosts`).
- **What it does:** Lists hostnames blocked by the SSRF protection guard, such as cloud metadata endpoints.
- **Default and allowed values:** Array of hostname strings; broker defaults include cloud metadata hostnames.
- **Example and error behavior:** Example: `metadata.example.com`. Invalid entries fail broker validation on save.
