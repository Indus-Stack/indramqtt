`LIMIT` requests at most N result rows.

The broker parses the clause and accepts the rule. A single-message
test returns its row unchanged, including with `LIMIT 0`. No row trimming
occurs through the test entry.
