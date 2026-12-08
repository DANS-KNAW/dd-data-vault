dd-data-vault
=============

Manages a DANS Data Vault Storage Root

Purpose
-------
A DANS Data Vault Storage Root is an OCFL storage root used to store a collection of long-term preservation objects.

Interfaces
----------
This service has the following interfaces:

![](img/overview.png){width="70%"}

### Provided interfaces

#### Inbox

* _Protocol type_: Shared filesystem
* _Internal or external_: **internal**
* _Purpose_: to receive [Object Import Directories](#object-import-directories)

#### Command API

* _Protocol type_: HTTP
* _Internal or external_: **internal**
* _Purpose_: to manage the service including starting imports

#### Admin console

* _Protocol type_: HTTP
* _Internal or external_: **internal**
* _Purpose_: application monitoring and management

### Consumed interfaces

#### DMFTAR (optional)

* _Protocol type_: Local command invocation
* _Internal or external_: **external**
* _Purpose_: to create DMFTAR archives in the [SURF Data Archive]{:target=_blank}. The `localTransferRoot` setting of the archive provider specifies the
  local directory in which dmftar directories are created before being transferred (with `rsync`, configurable) to the archive, and into which they are fetched
  before being unpacked. When a layer is archived, its dmftar directory is first created locally, then rsynced to a `<name>.partial` directory in the
  remote archive root, verified there, and only then moved into place; afterwards the local copy is removed. The tape storage requires a minimal file size: a layer whose content is smaller than `minimalArchiveSize` (default 1 GB) gets a file `__PADDING__` in the root of its archive, with a short explanation followed by NUL bytes, so that the archive reaches that size. The padding file is not part of the OCFL storage root and has no record in the database; it is only added while the dmftar is created, and removed again when the layer is unarchived. Someone who extracts the layer archives without the service can delete it. Interrupted transfers are retried and resumed. When a layer is reopened, the dmftar directory is rsynced into `localTransferRoot` (resuming any partial download), optionally verified locally (`verifyDownloadedCopy`), extracted into the staging area and then removed locally; at most `maxParallelUnarchive` layers are unarchived at the same time. Because DMF may have migrated the dmftar to tape, it can first be recalled to disk on the DMF host: the `recall.requestCommand` (by default `daget` on all files of the dmftar) requests the recall, and `recall.statusCommand` (by default `dafind`, listing all files with their state) is used to check whether all files are back on disk, i.e., in state REG, DUL or MIG, so that waiting for a recall that may take hours does not tie up a connection or an unarchive slot. The `rsync`, `ssh` (verify), recall, retry and moratorium settings are documented in the configuration file. While a moratorium is in effect, API requests that need the remote archive (for example, the status of an ARCHIVED layer) are answered with `503 Service Unavailable` and a `Retry-After` header giving the number of seconds until the moratorium ends; clients should not retry earlier. This interface is optional because
  it is only used if the DMFTAR archive provider has been configured. (The other archive providers use Java code to create the archives and do not require an
  external interface.)

[SURF Data Archive]: {{ surf_data_archive }}

### Object Import Directories

Objects versions to be imported must be placed under the inbox in a batch directory. The layout of the batch directory is as follows:

```plaintext
batch-dir
 ├── urn:nbn:nl:ui:13-26febff0-4fd4-4ee7-8a96-b0703b96f812
 │   ├── v1
 │   │   └── <content files>
 │   ├── v1.json
 │   ├── v2
 │   │   └── <content files>
 │   ├── v2.json
 │   ├── v3
 │   │   └── <content files>
 │   └── v3.json
 ├── urn:nbn:nl:ui:13-2ced2354-3a9d-44b1-a594-107b3af99789
 │   ├── v3
 │   │   └── <content files>
 │   └── v3.json
 └── urn:nbn:nl:ui:13-b7c0742f-a9b2-4c11-bffe-615dbe24c8a0
      ├── v1
      │   └── <content files>
      └── v1.json
```

* `batch-dir` - The batch directory is the directory where the batch of objects to be imported is placed.
* `urn:nbn:nl:ui:13-26febff0-4fd4-4ee7-8a96-b0703b96f812` - The directory name is the identifier of the object in the OCFL Storage Root. The pattern that an
  identifier must match can be [configured]{:target=_blank}.
* `v1`, `v2`, `v3` - The version directories contain the content of the object versions. The version directories must be named `v1`, `v2`, `v3`, etc.
  The first version directory must be named after the next version to be created in the OCFL object.
* A version directory must be accompanied by a version info JSON file named `vN.json`, where `N` is the version number (e.g., `v2.json` for
  version 2). This version info JSON file is required for every version. It must have a structure as in the example below.

[configured]: {{ config_file_url }}

##### Example version info JSON file

```json      
{
  "version-info": {
    "user": {
      "name": "John Doe",
      "email": "john.doe@mail.com"
    },
    "message": "Commit message"
  },
  "object-version-properties": {
    "dataset-version": "1.2",
    "packaging-format": "DANS RDA BagPack/1.0.0"
  }
}
```

Requirements and notes:

- The `version-info` object is mandatory and must include `user.name`, `user.email`, and `message`.
- `version-info.user.email` may be specified with or without the `mailto:` prefix; the service will normalize it to `mailto:`.
- The `object-version-properties` object is optional and may contain any custom properties to be stored for the object version. These are written to the
  [Object Version Properties]{:target=_blank} extension.
- The object version properties can be changed after the import, for instance to deaccession a version, with the `/object-version-properties`
  endpoints of the [API](./to-api.md) or with the [data-vault object-property]{:target=_blank} command. Each change is validated against the property
  registry of the storage root before it is stored.

[Object Version Properties]: {{ object_version_properties_ext }}
[data-vault object-property]: {{ data_vault_cli_object_properties_url }}

Processing
----------

### Order of batches

To ensure that updates for one object are processed in the correct order, the service will process all batches in the inbox in the order they were received.
Otherwise, it would be possible that a later batch would overtake an earlier batch. If these two batches contain updates for the same object, this would lead to
an error because the version directory would not coincide with the next expected version in the OCFL object.

### Parallelization of object import directory processing

Per batch the object import directory processing can be parallelized because there can be only one object import directory per object in a batch. The task that
processes the object import directory ensures that the version directories are processed in the correct order.

### Automatic layer creation

After processing a batch, the service will check if the maximum size of the layer has been reached. If this is the case, the service will create a new layer
and start the archiving process of the old layer. Since object import directories are processed in parallel, it is not possible to do a more fine-grained
check for the maximum size of the layer.

A new top layer can also be created on request, with `POST /layers` of the [API](./to-api.md) or with `data-vault layer new`. The CLI command asks for
confirmation (`--yes` skips this), because the archive of a layer whose content is smaller than `minimalArchiveSize` is [padded](#dmftar-optional) to that
size, so that creating new layers often can take up much more space on tape than the content itself. Creating a new top layer is the only way to close and
archive the top layer: closing, archiving or rearchiving the top layer itself is refused with `400`, because a storage root without an open top layer cannot be
written to, and at the next start of the service another staged layer, for example a reopened older layer, would become the top layer. To archive everything,
for example when the storage root is handed over to another organization, see [Closing off a storage root](closing-off.md).

### Layer archive jobs

Every request to archive a layer (automatic or via the API) is recorded as a job in the `layer_archive_job` table, with status `PENDING`, `RUNNING`, `SUCCESS` or
`FAILED`. The service polls for pending jobs (`layerStore.layerArchiver.pollingInterval`) and runs at most `layerStore.layerArchiver.maxParallelArchiveJobs` of them
in parallel. A job first runs the consistency check of the layer and then archives it. A job created by the rearchive endpoint overwrites an existing archive of the
layer; other jobs do not, unless they are retried after an interruption, because the earlier attempt may have left a partial archive behind. If the service is
restarted, unfinished jobs are picked up again. While a
[moratorium](#dmftar-optional) on network actions towards the remote archive is in effect, no jobs are started, and a job that runs into the moratorium goes back to
`PENDING`. A job that fails stays `FAILED`; the layer remains in the staging area and can be archived again via the API.

### Layer reopen jobs

Reopening a layer is also done by a job, recorded in the same `layer_archive_job` table with type `REOPEN` (archive jobs have type `ARCHIVE`). A layer has at most one
unfinished job at a time, whatever its type: a request to reopen a layer that is still waiting to be archived is refused, and vice versa. Reopen jobs have their own
polling interval and parallelism limit (`layerStore.layerReopener`). A CLOSED layer is reopened at once. For an ARCHIVED layer whose archive must first be recalled from
tape (see `recall` in the [DMFTAR](#dmftar-optional) settings), the job requests the recall, enters the phase `RECALLING` and goes back to `PENDING` until the next check
(`recallCheckInterval`), so that waiting for the recall, which may take hours, does not occupy a worker. Once the archive is on disk, the job enters the phase
`UNARCHIVING`, downloads and unpacks the layer, and ends in `SUCCESS`. The recall is requested once per job; if it has not completed within `maxRecallWait`, the job
fails, and a new reopen request requests the recall again. If the archive was recalled, but has been migrated back to tape before it could be unarchived (e.g., because
the service was stopped for a long time), the job does not request a second recall, but fails once `maxRecallWait` has passed since the first request; request the
reopen again to recover. While the layer is being unarchived it remains ARCHIVED. As for any ARCHIVED layer, only files whose content is stored in the database can
then be read; the service does not read files from archives.
A reopened layer must be closed and archived again (with overwrite) explicitly.

A reopen is requested with `POST /layers/{layerId}/reopen` of the [API](./to-api.md) or with `data-vault layer reopen <ID>`. The request returns the job at once
(`202`); it is refused with `400` for the top layer or a layer that is already OPEN, and with `409` if the layer has an unfinished archive job. Requesting a reopen
again while a reopen job is unfinished returns that job. The status of a layer (`GET /layers/{layerId}` or `data-vault layer status <ID>`) includes its latest job
(`latestJob`) with the type, status, phase, the time of the recall request and, while the job waits for a recall, the time of the next check (`notBefore`).

The `state` of the layer status is the state of the layer itself: `OPEN`, `CLOSED` or `ARCHIVED`. The `status` in `latestJob` is the status of
the job: `PENDING` (waiting for its next turn), `RUNNING` (being worked on by the service), `SUCCESS` or `FAILED`. The `phase` tells how far a reopen job of an ARCHIVED
layer has come; it is absent for other jobs, and as long as the job has not reached the first phase. It is not changed when the job ends, so a finished job shows the last
phase it reached. The combinations for a reopen job of an ARCHIVED layer are:

<script>
window.addEventListener('load', function() {
    setColumnWidths("Job status", "15%", "20%", "65%");
});
</script>

| Job `status` | `phase`       | Meaning                                                                                                                      |
|--------------|---------------|------------------------------------------------------------------------------------------------------------------------------|
| `PENDING`    | absent        | Waiting to be started, for the first time or after a moratorium or a restart of the service                                  |
| `RUNNING`    | absent        | Checking whether the archive is on disk, or requesting the recall (takes longer if the remote commands fail and are retried) |
| `PENDING`    | `RECALLING`   | Waiting for the recall; the next check is at `notBefore`, so this does not change at the moment the recall completes         |
| `RUNNING`    | `RECALLING`   | Checking whether the recall has completed                                                                                    |
| `RUNNING`    | `UNARCHIVING` | Downloading and unpacking the archive, or waiting for another download (`maxParallelUnarchive`)                              |
| `PENDING`    | `UNARCHIVING` | Unarchiving was interrupted (by a moratorium or a restart of the service) and will be started again                          |
| `SUCCESS`    | last reached  | The layer has been reopened                                                                                                  |
| `FAILED`     | last reached  | The reopen failed; see `message`                                                                                             |

### Deleting empty layers

A layer that contains no items anymore, i.e., only the root directory, for example because a [purge](purge.md) removed the only object in it, is deleted
with `DELETE /layers/{layerId}` of the [API](./to-api.md) or with `data-vault layer delete-empty <ID>`. The service deletes the archive of the layer, then its
staging directory and finally its records in the database. This cannot be undone. Only an OPEN or CLOSED layer that is not the top layer can be deleted:
an ARCHIVED layer must be reopened first, so that the service can check that it is empty. The request is refused with `400` for the top layer, an
ARCHIVED layer or a layer that contains items, and with `409` if the layer has an unfinished archive or reopen job. The jobs of a deleted layer are kept
in `layer_archive_job` as history; the layer itself is no longer listed, and its status is `404`.

If the deletion is interrupted, for example because the archive host cannot be reached, request it again to complete it. If the service stops after
the layer has been removed from storage, but before its records were deleted, it deletes those records at the next startup, before the check of the
layer IDs (`initChecks.layerIds`).

An empty layer is not archived, because its archive would contain no content, only the [padding](#dmftar-optional) needed for the tape storage: a
request to archive or rearchive it is refused with `409` and a message that points to the delete request. For the same reason, a new top layer
(`POST /layers`) is refused with `409` while the current top layer is empty, as creating it would archive the current one. An archive job that finds
its layer empty, for example because it was registered before this rule existed, fails with the same message.
