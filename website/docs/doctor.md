title: Keep tables healthy
summary: The doctor scores each Iceberg table from 0 to 100, explains the problems, and can fix them.

## Why tables get slow

A table is a set of files. If it is split too finely, or updated often, it can end up as hundreds of tiny ones. A reader has to open each file separately. On cloud storage, where every file is its own request, that takes time.

The doctor spots this and similar problems. It only reads the table's metadata, so a check is quick even for a large table.

## Check a table

```bash
pg2lake doctor orders
```

Or open the **Doctor** page:

![The Doctor page for the orders table: 60 out of 100, 36 data files, two checks that need attention, and advice.](../assets/screens/doctor.webp)

## What the score means

Every table starts at 100 and loses points for problems:

| Check | Most points lost | The question it answers |
|---|---|---|
| Small files | 30 | Are there more files than the data needs? |
| Deleted rows | 20 | Do readers have to filter out deleted rows? |
| Sorting | 20 | Can a search skip most files, or must it open them all? |
| Partitioning | 15 | Is the table split into pieces that are too small? |
| Snapshots | 10 | Are there old versions nobody needs? |
| Manifests | 5 | Is the list of files itself in too many pieces? |

## Fix it

First see what would happen. This changes nothing:

```bash
pg2lake doctor orders --dry-run
```

Then do it:

```bash
pg2lake doctor orders --apply
```

The repair writes the table again as fewer, sorted files. It then removes old versions and files that nothing uses. It only ever touches the table's own folder.

**Your data is protected.** pg2lake takes a fingerprint of the data before and after. If they differ, it goes back to the old version.

> **Removing old versions can't be undone.** Versions older than 5 days are removed, except [snapshots you took yourself](keep-up-to-date.html#go-back-to-an-earlier-moment). To keep them for longer, add `--retention 30d`.

## Does it make reports faster?

It depends on where the files are. In our test, a table went from 84 files to 7, and its score from 60 to 100. On a laptop's own disk, **reports did not get faster**, because opening small local files costs almost nothing. The repaired files were also 17% larger.

Fewer files should help when each one is a separate request, as in cloud storage. We haven't measured that yet.

## Good to know

- The doctor works on **Iceberg** tables. It can't check or repair Delta tables.
- If you copy and register the table again, you get the original layout back. To avoid that, choose better settings when copying: see [Arrange the files for your reports](copy-tables.html#arrange-the-files-for-your-reports).
- A repair loads the whole table into memory, so it needs enough of it.
