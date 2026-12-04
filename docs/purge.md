Purging objects
===============

Normally, nothing is ever removed from a Data Vault: a new version of an object is added on top of the old ones, and layers are archived (for example, on
tape) once they are full. Sometimes an object must nevertheless be removed completely, for example because it contains personal data that must be
deleted by law. This is called *purging* the object. A purge cannot be undone.

An object may be spread over several layers, most of which are archived. A purge therefore takes three stages, each started explicitly by an
operator with the [dd-data-vault-cli]({{ data_vault_cli_purge_url }}) and each safe to repeat:

1. **Restage**: block the object and reopen every layer that contains it.
2. **Purge**: delete the object from those layers, in a purge job.
3. **Re-archive**: close and rearchive the changed layers.

Who may request a purge and who approves it is part of the organizational procedure, not of the software. Get the approval before stage 2; the
reason that you give in stage 2 can refer to it, for example with a ticket number.

Before you start
----------------

Every layer that is reopened needs disk space on the server until it has been rearchived: room for the downloaded archive (`localTransferRoot` of the
DMFTAR archive provider) and for the unpacked layer (`stagingRoot`). See how many archived layers contain the object:

```bash
data-vault -r <storageRoot> layer list-ids --for-object <object-id> --archived
```

and check that there is enough free space for them.

Stage 1: restage
----------------

```bash
data-vault -r <storageRoot> layer reopen --for-object <object-id>
```

This blocks the object, so that no new versions of it are imported, and requests a reopen job for every layer that contains anything of the object and
is not `OPEN`. Reopening an archived layer can take hours or days, because its archive may first have to be recalled from tape (see
[Layer reopen jobs](index.md#layer-reopen-jobs)). Repeat the command to follow the progress; it does not request anything twice. Stage 1 is done when
the command reports that all layers of the object are `OPEN`.

The object stays blocked until it is purged. To abandon the purge, clear the block with `ocfl clear-object-block <object-id>` and close and rearchive
the reopened layers as in stage 3.

Stage 2: purge
--------------

Purging is disabled by default. Enable it in the configuration (`dataVault.purge.enabled: true`) and restart the service. (Disable it again when the
purge is done.) The setting only controls whether the service accepts new purge requests: purge jobs that were already requested are run, and
finished, also when purging is disabled, for instance a job that was interrupted by a restart of the service. Then start the purge:

```bash
data-vault -r <storageRoot> ocfl purge-object <object-id> \ 
  --reason "<reason, e.g. a ticket number>" --wait
```

The command asks you to confirm by typing the object ID (unless `--yes` is given). The service refuses the request, without changing anything, if
purging is disabled, if the object does not exist or is not blocked, if there already is an unfinished purge job for it, or if not every layer that
contains it is `OPEN`.

Otherwise, the service creates a purge job, which runs in the background. Purge jobs run one at a time. While a purge job runs or waits to run, no new
imports are started; the purge job first waits for running imports to finish, and `layer new` waits until the purge job has finished. The purge job:

1. checks again that the object is blocked and that all its layers are `OPEN`; if not, it fails without changing anything;
2. deletes the object from every layer;
3. adds a line to `changelog.txt` in the root of the storage root, with the date and time, the object ID, the reason and the id of the purge job;
4. deletes the record of the object from the database, which also removes the block.

If the purge job fails halfway, for example because of an I/O error, the changes in the database are rolled back, but files already deleted from the
layers stay deleted. Repeat the purge to complete it. A purge job that was interrupted by a restart of the service is resumed automatically.

Until the purge has been completed, the top layer on disk does not match the database. At startup the service checks the top layer against the
database (`initChecks.topLayerListingRecords`), but leaves out the items of objects whose latest purge job is unfinished or has failed: files and
directories that are missing on disk under the object's root path, and a `changelog.txt` that is missing in the database. It logs a warning about
them and starts, so that the purge can be resumed or repeated. Any other mismatch still stops the service.

Do not close layers while a purge job runs: the job then fails, and the layer must be reopened before the purge is repeated.

With `--wait` the command waits until the purge job has finished. Otherwise, follow it with:

```bash
data-vault -r <storageRoot> ocfl purge-status <object-id>
```

A finished purge job lists the layers from which the object was removed, other than the top layer:

* `layersToRearchive`: layers that still contain other objects;
* `emptyLayers`: layers that contained only the purged object and are now empty.

After the purge, an object with the same ID can be imported again. It starts at version 1.

Stage 3: re-archive
-------------------

Until they are rearchived, the archives of the changed layers still contain the purged object. Close and rearchive each layer in `layersToRearchive`:

```bash
data-vault -r <storageRoot> layer close <layer-id>
data-vault -r <storageRoot> layer rearchive <layer-id>
```

The archive job checks the layer before it overwrites the old archive, and keeps the old archive aside until the new one is in place. Follow it with
`layer status <layer-id>`.

Deleting empty layers is not supported yet. Until it is, close and rearchive the layers in `emptyLayers` as well, so that their archives no longer
contain the object.

If the list of changed layers is not available, close and rearchive every `OPEN` layer other than the top layer
(`layer list-ids --open`, `layer top`). Do not close the top layer.

The changelog
-------------

`changelog.txt` in the root of the storage root records the changes that the OCFL objects themselves do not record, such as purges. It has a header
line and then one line per change, oldest first, for example (without the backslash and newline):

```
2026-12-03T14:05:12Z PURGE urn:nbn:nl:ui:13-xxxx reason: \
   "Personal data that must be removed (ticket DD-1234)" job: 0b6c...
```

Like any other file, it is stored in the layers; its latest copy is in the layer that was the top layer at the time of the last purge.
