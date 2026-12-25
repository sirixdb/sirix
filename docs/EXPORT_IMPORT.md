# Export and import of a history

An export writes every revision of a database, or of one resource, to one text file. An import
creates the same resources from it, in this or in another installation. Commit times, authors,
messages, valid times, node keys, settings and index definitions come along, so every query of every
revision has the same answer in the copy.

Use it to move data between installations, to go to a later version whose disk format is another
one, or to keep a history in a form that can be read without SirixDB. For a copy of a store in the
same version, [a backup](BACKUP.md) is faster.

The form, and what an import promises, is specified in
[FMT-601 to FMT-605](../spec/FMT-disk-format.md#fmt-601--exported-form-of-a-history).

## On the command line

```bash
sirix-cli -l /path/to/database export history.jsonl
sirix-cli -l /path/to/copy import history.jsonl
```

- `export … -r <resource>` writes one resource only.
- `import` creates the database when there is none at the location, and otherwise adds the resources
  to it. A resource that exists is never touched: the import refuses its name. `import … -r <name>`
  gives the only resource of the file another name.
- A resource that is stored encrypted is exported only with `--allow-plaintext`, because the file is
  not encrypted. Its copy is encrypted again, with a new key.

Compress and move the file as you like: `gzip history.jsonl`.

## In Java

```java
try (var database = Databases.openJsonDatabase(source);
    var out = Files.newOutputStream(file, StandardOpenOption.CREATE_NEW)) {
  new HistoryExport(database).write(out);
}

try (var in = Files.newInputStream(file)) {
  new HistoryImport(in).into(target);
}
```

Both work on streams, so an export can go through a pipe or a socket into an import. Writers may go
on beside an export; it holds what was committed when it began.

`HistoryExport` and `HistoryImport` (package `io.sirix.transfer`) are not part of the stable API
([manifest](../spec/JAPI-stable-api-manifest.md)) yet. The form of the file is versioned on its own.

## Damage

Checks with a SHA-256 of everything before them stand behind every revision and at the end. An import
refuses a file that was cut off or changed, names the lines and bytes it lies in, and leaves nothing
behind. Any tool can compare a check: the line `{"check":17,"sha256":"…"}` holds what
`head -n 17 history.jsonl | sha256sum` prints. The checks find damage. They do not show who wrote a
file.

If the process is killed during an import, the resource it was writing keeps the revisions that were
complete. Remove it, or the new database, and import again.

## Reading it without SirixDB

Every line is one JSON object. The first member says what the line is. A revision begins with a line
`revision` and lists the nodes that it added or changed, with all their links, and the keys of those
it removed. To get revision *n*, keep a map of nodes by key and apply the lines up to its check. For
example, the time, author and message of all commits:

```bash
grep '^{"revision"' history.jsonl | jq '{revision, committed, author: .author.name, message}'
```

[PlainReader.java](../bundles/sirix-core/src/test/java/io/sirix/transfer/PlainReader.java) is a
complete reader in about 250 lines that uses nothing of SirixDB.

## What is not covered

- XML databases, and resources with a vector index. The export refuses them.
- Resources from which revisions were pruned. A history that is not complete is not exported.
- Other settings for the copy, such as another versioning type.
- The nodes that one revision changes are held in memory while it is imported. The first load of a
  resource is not, whatever its size.
