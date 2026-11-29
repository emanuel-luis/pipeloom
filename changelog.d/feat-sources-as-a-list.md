### Added

- `sources` in `pipeloom.yml` and `targets.<t>.sources` take a list of groups with `name`, whose `tables` is a list of tables with `name`, the shape properties entries already use ([ADR-0070](docs/adr/0070-sources-as-a-list.md)). A target list merges over the groups by group name, then by table name. Source ids, manifests, plan hashes and checksums are the same in both forms.
- PLS109: a group name repeated in one sources list, or a table name repeated in one group.
- `enabled` on source groups and tables, in both forms: `false` leaves them out for every target, or in `targets.<t>.sources` for that target only.
- The diagnostic layer Deprecations and its prefix PLV.

### Deprecated

- `sources` as a mapping of group name to group (and `tables` as a mapping). It keeps working until 2.0 and each block of it warns with PLV001. The JSON Schema marks the mapping branch `deprecated`. See [Sources as a list](docs/guide/migrate-1.x.md#sources-as-a-list).

### Documentation

- `init` templates, the examples, the guides and the reference fixture use the list form. The 1.x migration guide shows the edit.
