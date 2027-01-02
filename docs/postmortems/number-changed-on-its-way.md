# Bug: a number or value changed on its way into a JSON store

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: calls succeeded and stored another value.
  - `append json 9223372036854775807 into $d` stored `-1`; so did every integer beyond 64 bits.
  - `append json $s[0] into $d` with a stored number, a date or a URI stored nothing. `replace json value of $d[0]
    with $s[0]` deleted the old value and stored nothing.
  - `append json [3.5e50] into $d` stored `350000`, and `jn:import('d','r',[1e10])` stored `10`.
  - A query printed a stored `1e10` as `1.0E1`.
  - `PUT` over HTTP stored `1e400` as infinity and `12345678901234567.25` as a rounded double.
  - The MCP tool `sirix_update` stored `yes` as `false` and took `NaN` and `1f` as numbers.
  - The node API stored NaN and the infinities, which JSON has no text for. A number of another class, such as `Short`,
    failed inside the write and left the transaction unusable.
- Trigger: the calls named above.
- Root cause: each route had its own conversion, and each was right for the values its author had in mind. The query
  updates listed the classes they knew: `Int`, which is an integer of any size, went through `intValue()`, and an empty
  `default` took the rest. Copies went through the text of the number, and Brackit's text of a double drops the zeros
  at the end of an exponent. The body of a request went through Vert.x' `JsonParser`, which knows no number but
  `long` and `double`.
- Why tests missed it: the tests of updates used small integers and strings. No test compared the number stored with
  the number given for each class, and none copied a stored value.
- Regression test: `ExactValueQueryTest`, `UnstorableNumberTest`, `JsonBodyParserTest`, `ExactTextRouteTest`,
  `ExactValueToolTest`.
- Lesson: see [the lesson](../LESSONS.md). One conversion for all routes, without a silent `default`, and no detour over
  a text that is made for people.
