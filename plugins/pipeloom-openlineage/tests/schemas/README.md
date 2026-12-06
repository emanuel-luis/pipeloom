# Vendored facet schemas

JSON Schemas of the facets the plugin emits, used offline by
`test_every_emitted_facet_validates_against_the_pinned_schemas`. Each file is the schema at the
version its `$id` names, as pinned by openlineage-python 1.55.0 (the facet modules'
`_schemaURL` values), fetched from `https://openlineage.io/spec/facets/<version>/<Name>.json`.
The base spec `https://openlineage.io/spec/2-0-2/OpenLineage.json` is stubbed in the test.
