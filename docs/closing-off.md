Closing off a storage root
==========================

A storage root is *closed off* when everything in it has been archived, so that its layer archives together hold the complete OCFL repository and
nothing is written to it anymore. This is needed when a storage root is retired, for example because the organization that manages it stops, and its
holdings are handed over to another organization. The archives can then be read without dd-data-vault: extract them in the order of their layer IDs (see
the [Data Vault Storage Root]({{ data_vault_storage_root_url }}){:target=_blank} specification).

The top layer cannot be closed or archived on request (`layer close`, `layer archive` and `layer rearchive` refuse it with `400`). It is closed and
archived only when a new top layer is created. Closing off a storage root therefore means: make sure that every other layer is `ARCHIVED`, and then
create a new top layer, which stays empty. An empty top layer contains only the root directory, nothing of the OCFL repository, so it does not have to
be archived.

The steps below use the [dd-data-vault-cli]({{ data_vault_cli_url }}){:target=_blank}. Each of them can be repeated.

Step 1: stop writing to the storage root
----------------------------------------

Stop delivering batches to the inbox of the storage root, for example by stopping the transfer service that delivers them, and wait until all imports
have finished:

```bash
data-vault -r <storageRoot> import list --pending --running --short
```

The list must be empty. Look at the failed imports (`import list --failed`): an object whose import failed is not in the storage root, or not in its
latest version. Restage and import it again (`import restage-failed`), or record that it was not imported.

From now on, do not run commands that change the storage root, such as `object-property set` or the `itemstore` commands.

Step 2: finish or abandon purges
--------------------------------

An object that is in the middle of a [purge](purge.md) is blocked. List the blocked objects:

```bash
data-vault -r <storageRoot> ocfl list-objects --blocked
```

For each of them, check with `ocfl purge-status <object-id>` whether a purge is in progress. Finish it, including stage 3, or abandon it as described
under [stage 1](purge.md#stage-1-restage). An object can also be blocked for other reasons; such an object stays as it is.

Step 3: archive all other layers
--------------------------------

Every layer other than the top layer must be `ARCHIVED`. List the layers that are not:

```bash
data-vault -r <storageRoot> layer top
data-vault -r <storageRoot> layer list-ids --open --closed
```

The second command lists the top layer too; ignore it. For each other layer, look at `layer status <layer-id>`:

* An `OPEN` layer has been reopened, for example for a purge. Close and rearchive it:

    ```bash
    data-vault -r <storageRoot> layer close <layer-id>
    data-vault -r <storageRoot> layer rearchive <layer-id>
    ```

    If the rearchive is refused because the layer is empty, delete it with `layer delete-empty <layer-id>` instead.

* A `CLOSED` layer is waiting to be archived or its archive job has failed (`latestJob`). If the job has failed, find out why, then request the
  archiving again with `layer archive <layer-id>`, or with `layer rearchive <layer-id>` if the layer had been reopened (it already has an archive).

Wait until the second command lists only the top layer.

Step 4: archive the top layer
-----------------------------

```bash
data-vault -r <storageRoot> layer new
```

Confirm with `y` when asked (or add `--yes`). This creates a new, empty top layer and starts the archive job of the old one. Follow that job until the old top
layer is `ARCHIVED` and its `latestJob` has status `SUCCESS`:

```bash
data-vault -r <storageRoot> layer status <old-top-layer-id>
```

If `layer new` is refused because the top layer contains no items, there is nothing to archive: the top layer was already replaced by an empty one
(or a purge has emptied it). Continue with step 5.

Step 5: check
-------------

1. `layer list-ids --open --closed` lists only the new top layer.
2. Check that the layer IDs in the database are the same as the layers on storage:

    ```bash
    data-vault -r <storageRoot> consistency-check new --check-layer-ids
    data-vault -r <storageRoot> consistency-check get <check-id>
    ```

3. Optionally, check the listing records of the layer that was archived last (`consistency-check new --layer <old-top-layer-id>`). For an archived
   layer this compares the archive with the database, so the archive must first be recalled from tape, which can take a long time.

Step 6: stop the service
------------------------

Stop the service and make sure that it is not started again, so that nothing is written to the storage root anymore:

```bash
sudo systemctl stop dd-data-vault@<instance>
sudo systemctl disable dd-data-vault@<instance>
```

What to hand over
-----------------

* The layer archives: the directory `archiveRoot` of the archive provider (see [DMFTAR](index.md#dmftar-optional)) on the archive host, with one archive
  per layer, named after the layer ID. The archive of a layer whose content is smaller than the minimal archive size contains a file `__PADDING__`, which is not part of the
  OCFL repository: delete it after extracting the layers.
* The list of layer IDs (`layer list-ids --archived`), so that the receiver can check that the set is complete.
* The [Data Vault Storage Root]({{ data_vault_storage_root_url }}){:target=_blank} specification. `changelog.txt` in the root of the storage root records the
  purged objects; it is in the archives like any other file.

The large objects that the objects refer to are not in the storage root, but in its LOB store, which must be handed over separately.

The empty top layer, the database and the files in the staging area are not part of the holdings. Keep them until the receiver has confirmed that the
archives are complete. As long as they exist, the storage root can be used again: start the service, and imports go to the empty top layer.
