# Input root access recording

A recording runner uses a case-sensitive virtual build directory. Set
`virtual.inputRootAccessRecording.platformPropertyName` to `observe`
and `recordInputRootAccesses` to true on the runner. The worker adds
`observe=v2` to the advertised platform. Clients request this property
on the action. Set
`virtual.mount.fuse.disableReaddirplus` to true to avoid speculative lookups.

The worker records lookups, including absent names, links and directory
listings inside the input root. Stop all child processes before reporting
command completion. The recorder cannot see host files or network access.
Keep action environments isolated and identify tools and platform inputs
in the action.

A successful action carries a `buildbarn.inputrootaccess.RecordReference`
in its execution metadata. The reference identifies a record stored in CAS.
Salted actions and actions marked `do_not_cache` carry no weak key.

On FUSE, immutable non-executable input files have individual handles.
A file that was only looked up carries `metadata_only` and its original
digest. Verify its type, size and executable bit. An open, read, hard
link or file move requires the full digest. This applies even when the
kernel serves the data from cache. Other backends and writable inputs
retain full content checks. A move of an initial directory sets
`exact_only` and omits the weak key because unread descendants can
become outputs.

## Finding a result after the input root changes

After storing the exact result, the recording worker updates an index of
up to twelve action digests and their corresponding record digests, most
recent first. The index is a `WeakIndex` in the auxiliary metadata of an
otherwise empty action result. Its update has a one-second deadline.
Concurrent writers can lose an entry. A missing entry costs an execution.

Restrict Action Cache writes to trusted workers. A client must check the
candidate result's own reference, weak key, observed inputs and output
availability before reuse. The index alone cannot establish a hit.

## The weak key

Use the action digest function on a zero byte followed by length-prefixed
strings. Each prefix is the unsigned varint encoding of the byte length.
The fields, in order, are the domain `buildbarn.inputrootaccess.WeakKey`,
recorder version, instance name, lowercase digest function name, command
digest hash, decimal command digest size, decimal action platform property
count, then each property name and value in action order.

### Example

For an action under instance `frontseat/b`, using SHA-256, whose
`command_digest` is `a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90`
of 142 bytes, and whose platform is `OSFamily=linux`, `observe=v2`, the
preimage is, in hexadecimal and split at each field:

```
00
21 6275696c646261726e2e696e707574726f6f746163636573732e5765616b4b6579
02 7632
0b 66726f6e74736561742f62
06 736861323536
40 61316232633364346535663630373138323933613462356336643765386639
   30613162326333643465356636303731383239336134623563366437653866
   3930
03 313432
01 32
08 4f5346616d696c79
05 6c696e7578
07 6f627365727665
02 7632
```

It is 154 bytes long, and the weak key is
`72a7273908d4a1e21ec8d88bf1b48652d6c777e714765b8f833f5c9f70beef8a-154`.
`TestGetInputRootAccessWeakKey` in `pkg/builder` holds the code to this
example.

## Stable execution paths

Set `fixedActionDirectory: { name: 'action' }` on a build directory
with exactly one runner and `concurrency: 1` to run each command under
`action/root`. Each slot needs its own build directory. The worker
rejects a fixed name together with `forceUnstableBuildDirectoryNames`.
An existing action directory prevents execution until cleanup succeeds.

For generators that edit their inputs, see [Input root changes](input_root_changes.md).

## Optional Linux FUSE input cache

To share verified immutable input files across read-only recording slots,
add this field at the top level of the worker configuration.

```json
{
  "fuseInputCache": {
    "directory": "/backing",
    "maximumSizeBytes": 4294967296,
    "maximumFileCount": 150000
  }
}
```

Use an absolute, clean path to an existing local directory owned by the
worker. Keep it outside all action roots, accessible only to the worker,
and on a filesystem supported by Linux FUSE passthrough. The worker
exclusively owns the private child directory `bb-fuse-inputs`. On startup
it locks the directory and removes old cache files. Never put other
data there. The byte limit counts logical file contents. Budget additional
space for filesystem overhead and any separate chunk cache.

The first open reads and verifies the entire blob. Other slots may reuse
that file for the same instance and digest. Open files and in-progress
downloads count toward both limits. Only idle files are evicted. A file
that cannot fit uses ordinary FUSE reads. File lookup and recording still
go through the virtual filesystem.

Leave the setting absent to retain writeback caching. Enabling it disables
writeback caching on the selected mounts because Linux cannot combine the
two modes. If the kernel lacks passthrough or refuses backing registration,
the mount uses ordinary reads with writeback still disabled. Writable input
mounts and native workers do not use this cache.

## Checking changes outside declared outputs

A runner with the platform property `outputConfinement=v1` checks the
contents of the private action directory at command exit. Set the property
on both the runner and requests for this queue. The runner must use
case-sensitive FUSE, immutable inputs and access recording, with no hidden
file filter. It must stop the command's descendants before returning.
Other queues skip the additional directory tracking.

The worker sets `Record.build_directory_outputs_confined` in the access
record attached to a successful action result. It compares the remaining
directory entries with those present after worker setup, skipping stdout,
stderr and the declared output subtrees. Output paths resolve relative to
the command's working directory. A new empty directory, a hidden file, a
symlink, a removal or a leftover temporary file elsewhere under the
private action directory prevents a positive result. A temporary file
created and removed during the command leaves no entry. The check does
not upload changed files or alter the writable generator queue.

Treat a missing record or a false field as absence of evidence. Read the
record referenced by the actual result, including on a cache hit. A weak
index entry alone cannot establish this property. The check requires at
least one declared output and excludes declarations covering the entire
input root.

This field describes final entries only. It cannot establish that no
write occurred, that every declared output was uploaded, or that the
action was hermetic. It says nothing about paths outside the private
action directory, other processes, network access, filesystem metadata
such as timestamps, or nondeterminism. A client still needs isolation of
external state, input validation and output verification before it can
safely reuse intermediate compilation products.
