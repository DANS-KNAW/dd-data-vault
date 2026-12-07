Exporting objects for validation
================================

<script>
window.addEventListener('load', function() {
    setColumnWidths("Phase", "20%", "80%");
    setColumnWidths("Layer state", "20%", "80%");
    setColumnWidths("Directory", "25%", "75%");
});
</script>

The content of a Data Vault is spread over layers, most of which are archived, for example on tape. To check that this content is valid OCFL, with
correct fixity, the vault can *export* a selection of its objects, or all of them, to an ordinary OCFL storage root on local disk. An independent
tool, such as [rocfl](https://github.com/pwinckles/rocfl){:target=_blank}, can then validate that storage root. An export is started and followed
by an operator with the [dd-data-vault-cli]({{ data_vault_cli_url }}){:target=_blank}.

An export trusts the database of the vault to say which file is in which layer. Whether the database matches the archives is a different question,
which the consistency check answers.

What an export contains
-----------------------

An export is an OCFL storage root with:

* the files directly in the storage root of the vault, such as the namaste file and `ocfl_layout.json`;
* the `extensions` directory;
* the object roots of the requested objects, or of all objects.

It shows these as they were *up to and including one layer*: files in newer layers are ignored. By default this is the newest layer below the top
layer, so that only archived content is exported; another layer can be chosen with `--up-to-layer`. Because a layer is created when the previous one
is full, the export shows the state at the moment the next layer was created. The job reports that moment (`stateAt`), and which of the requested
objects have changes in newer layers, so that their current state differs from the exported one.

!!! warning "All exported files come from the archives, not from the database"

    Every exported file is extracted from the archive of its layer, also the files of which the vault keeps a copy in its database (the
    inventories and their sidecars). The database copies are only used afterwards, to compare them with the exported inventories (see
    [The export job](#the-export-job)). This way, the export shows what is actually in the archives.

    As a consequence, exporting a single object usually means retrieving more than one layer: the files directly in the storage root and in the
    `extensions` directory were written when the vault was created, so they are in one of its oldest layers, and the versions of the object may be
    spread over several other layers. Each of these layers is recalled from tape if needed and downloaded as a whole, so even a small export can
    take long and needs disk space for the archives of several layers.

Before you start
----------------

* **Enable exporting**: set `dataVault.export.enabled` to `true` and `dataVault.export.root` to a directory, and restart the service. The directory
  is checked when an export is requested, not at startup, so that the service starts when it is on a disk that is absent.
* **Disk space**: the export directory needs room for the exported files, which for `--all` is the size of the whole vault, and for the archives being
  downloaded: one for each of at most `maxParallelDownloads` layers at the same time. A separate, temporary disk is the intended place.
* **Include the latest changes**: the default boundary is the newest layer below the top layer. To include what is now in the top layer, first create
  a new top layer with `layer new`, and wait until the previous top layer is `ARCHIVED` (`layer status <ID>`).

Requesting an export
--------------------

```bash
data-vault -r <storageRoot> ocfl export <object-id> <object-id> ...
data-vault -r <storageRoot> ocfl export --from-file <file-with-object-ids>
data-vault -r <storageRoot> ocfl export --all --up-to-layer <layer-id>
```

The command creates an export job and prints it, with the path of the storage root on the server. An export is refused (409 Conflict) while:

* another export job is unfinished: only one export can run at a time;
* a reopen job is pending or running;
* a layer up to and including the boundary is not `ARCHIVED`.

While an export job is unfinished, layers cannot be reopened. Objects that do not exist, or that have no files up to the boundary because they were
created later, are refused (400 Bad Request); the response lists them.

The export job
--------------

Follow the job with `ocfl export status <job-id>`. It goes through three phases:

| Phase     | What happens                                                                                                                                       |
|-----------|----------------------------------------------------------------------------------------------------------------------------------------------------|
| SELECTING | The job finds, for every file to export, the layer that holds the version that counts, and writes a list of files per layer.                       |
| FETCHING  | The job requests the recall of every archive that is on tape, and then downloads the archives and extracts the listed files, at most `maxParallelDownloads` layers at a time. |
| CHECKING  | The job checks that every listed file is there, and compares the inventories of the exported objects with the copies in the database.              |

The status shows the progress per layer:

| Layer state | Meaning                                                                                                                                       |
|-------------|-----------------------------------------------------------------------------------------------------------------------------------------------|
| PENDING     | Not started yet, or postponed because of a moratorium on network actions towards the archive (the message says so); it is retried later.     |
| RECALLING   | Waiting until the archive has been recalled from tape. This can take hours or days; the job fails if it takes longer than `maxRecallWait`.     |
| DOWNLOADING | The archive is being downloaded.                                                                                                              |
| EXTRACTING  | The listed files are being extracted from the archive.                                                                                       |
| DONE        | The files of this layer are in the export.                                                                                                    |
| FAILED      | The files of this layer could not be exported; the message says why. The job then fails as well.                                            |

When the service is restarted, an unfinished job is resumed: layers that are `DONE` are not fetched again, and recalls that were requested are not
requested again. If a layer fails, for example because a volume of its archive is damaged, the whole job becomes `FAILED`. A failed job cannot be
resumed: delete it and request the export again.

An exported inventory that differs from the copy in the database does not make the job fail: it is reported as a warning in the status. Look into each
warning: either the database copy or the archived inventory is not what it should be.

The directory of a job (`<export root>/<job-id>`) contains:

| Directory  | Contents                                                                                       |
|------------|------------------------------------------------------------------------------------------------|
| `root`     | The exported OCFL storage root.                                                                |
| `work`     | The lists of files per layer, used by the job; they can be ignored.                            |
| `transfer` | The archives being downloaded; each is deleted once its files have been extracted.            |

Validating the export
---------------------

When the job is `DONE`, validate the storage root on the server with [rocfl](https://github.com/pwinckles/rocfl){:target=_blank}:

```bash
rocfl -r <export root>/<job-id>/root validate
```

rocfl validates the storage hierarchy and every object in it. Among other things, it checks the fixity of every file in the export against the
digests in the inventories, so that damaged content in an archive is found. It warns about the extension `object-version-properties` in the objects
(W013), which DANS defines itself; these warnings can be ignored.

The validator must support the storage layout of the vault,
[0007-n-tuple-omit-prefix-storage-layout](https://ocfl.github.io/extensions/0007-n-tuple-omit-prefix-storage-layout.html){:target=_blank},
because it locates the objects with it. Not every validator does: `ocfl-validate.py` from
[ocfl-py](https://github.com/zimeon/ocfl-py){:target=_blank} (version 2.1.0) only supports the layouts 0002 and 0003, and rejects the storage root
(error E071, which its command line does not show: it only exits with status 1). It can still validate the object directories one by one.

Cancelling and deleting
-----------------------

`ocfl export cancel <job-id>` stops an unfinished job: it stops waiting for recalls (recalls that were already requested are not withdrawn), stops
running downloads and extractions, deletes the directory of the job and becomes `CANCELLED`. Until then, no new export can be requested and no layer
can be reopened.

When you are done with an export, remove it with `ocfl export delete <job-id>`. This deletes the directory of the job and the job itself. It also
works when the directory no longer exists, for example because the temporary disk has been removed. Jobs are kept until they are deleted; `ocfl export
list` shows all of them, and whether their directories still exist.