# Input root changes

bb_worker can let an action write the files of its input root, and
report what the action changed: every path at which it wrote, created,
linked, renamed or removed a file, a symbolic link or a directory. A
client can use this to run a tool that writes into the tree it is given
(a code generator writing next to its sources, a formatter fixing files
in place) and apply what the tool did to a checkout.

## Configuration

Configure a file pool and positive file and byte quotas for each runner.
Enable change reporting on a case-sensitive virtual build directory
(FUSE or NFSv4). All its runners must also record accesses.

```jsonnet
buildDirectories: [{
  virtual: {
    mount: { ... },
    inputRootAccessRecording: { platformPropertyName: 'observe' },
    inputRootChanges: {
      platformPropertyName: 'changes',
    },
    ...
  },
  runners: [{
    recordInputRootAccesses: true,
    maximumFilePoolFileCount: 100000,
    maximumFilePoolSizeBytes: 4294967296,
    platform: { properties: [{ name: 'OSFamily', value: 'linux' }] },
    ...
  }],
}],
```

Every runner of such a build directory adds the configured property to
its platform, with the version of what computes the changes as its value
(`changes=v1` above), kept sorted as REv2 requires. As bb_scheduler only
sends an action to workers whose platform equals the action's, a client
places that property in the platform of the actions whose input root
may be written, and leaves it out of all others: those keep their
platform, and so their keys, and run where the files of an input root
are immutable, as in a build directory without `inputRootChanges`,
where nothing described here happens. Each runner must also record input accesses. The example advertises
both `changes=v1` and `observe=v2`.

Only successful commands publish changes. The worker caches writable
actions by exact input root. Moving a directory can include files the
command never read, so these results carry no weak key.

## Writable input roots

Files of an input root are backed by objects in the Content Addressable
Storage. In a build directory with `inputRootChanges`, such a file turns
into a file of the action's file pool when it is first opened for
writing, truncated or written. Nothing is copied: what the action does
not write is read from the CAS, and the object in the CAS is never
modified. Such files show as writable from the start. Each file of the
input root is a file of its own, even where two have the same contents.
They count against the file pool's quota once written.

The input root access recorder records a file the action wrote as the
input root provided it, whether its name is resolved before or after
the write, and never with what the action made of it.

## The changes

Once the runner reports that the command has finished, bb_worker
computes the changes, uploads every file they say was written to the
CAS, and stores a `buildbarn.inputrootaccess.Changes` message
(`pkg/proto/inputrootaccess/inputrootaccess.proto`) in the CAS. A
`buildbarn.inputrootaccess.ChangesReference` holding its digest is
attached to the auxiliary metadata of the action's
`ExecutedActionMetadata`, and so is part of the ActionResult the worker
stores in the Action Cache.

Each change names one path, relative to the input root, with its
components separated by slashes, and says one of:

- `written`: a regular file is at the path now, with this digest and
  executable bit, and it is not the input root's file there untouched;
- `symlink`: a symbolic link is at the path now, with this target in the
  form `readlink()` returns it, and it is not the input root's own link
  there;
- `removed`: what the input root held at the path is gone, and no file
  or symbolic link is there. Where it was a directory, everything
  beneath it is gone, except what other changes name beneath it.

A `written` or `symlink` change replaces whatever the input root held
at its path, a directory and everything beneath it included. No change
names a path beneath that of a `written` or `symlink` change.

The changes are the action's effects, not a comparison of the input root
before and after:

- A file of the input root that the action opened for writing,
  truncated, wrote or set the permissions of is `written` with its
  current contents and mode, even if those are what it held before. A
  tool that writes a file blindly has written it, whatever the file
  held.
- A file the action did none of this to, at its original path, is no
  change, whatever the action read of it.
- A file or symbolic link the action created is `written` or `symlink`.
  A file renamed or linked to a new path is `written` there; the old
  path, where it no longer holds its original file, is `removed`. A
  file renamed away and back, untouched, is no change. A file of the
  input root that is linked to another path and then written is
  `written` at both.
- A directory is no change of its own: a new directory is reported by
  the files and symbolic links within it, every one of them, including
  files of the input root moved into it. An empty new directory is not
  reported. A directory of the input root that was removed, or replaced
  by another directory, is `removed` at its path, after which what is
  now there is reported as new. A directory of the input root moved
  elsewhere is `removed` at its old path, and all of its files and
  symbolic links are reported at the new one.
- Files other than regular files and symbolic links (a FIFO, a socket)
  left in the input root cannot be described: the action fails, naming
  the path.

The input root is what the worker gave the action: its contents from
the CAS, and anything the worker created in it before the action
started (parent directories of outputs, `dev`). The latter are no
changes. Outputs the command declares are not set apart: a file the
action writes at an output path is a change like any other.

Changes are sorted by path, compared as byte strings, and name each path
at most once, so that equal effects yield equal messages.

Computing the changes costs what the action touched, not the size of
the input root: a directory whose contents the action never loaded, and
that is still at its place, is not visited. A directory of the input
root that was moved elsewhere is loaded, as all of its files are
changes.

As with input root access recording, the runner must end everything the
action started before it reports back; anything still running may
change the input root after the changes were computed.
