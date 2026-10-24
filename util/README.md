# Vendored magma utilities

Everything under `util/` and `include/libmagma/` is copied from magma at the
same relative path, so that `wal/shared/` compiles against either tree and
merging it into magma means deleting these copies, not editing includes.

The rule for every vendored file: it is a strict subset of magma's file at
the same path, with identical signatures for what remains. Members the log
does not use are removed. Nothing is renamed, reordered, or reformatted, so a
`diff` against a magma checkout shows deletions, plus the few lines where a
call into a library that is not here (folly, fmt, platform, cb::io) is
replaced by its std equivalent. Each file's header comment lists what was
removed.

Two exceptions, both forced by dependencies that do not exist here:

- `include/libmagma/magma_visibility.h` is a one-line stub.
- `util/file/directory.cc` keeps magma's interface but its body opens the
  directory with a plain `BasicFile` instead of the fd-LRU `ManagedFile`.
