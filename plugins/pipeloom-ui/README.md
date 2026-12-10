# pipeloom-ui

A read-only local viewer for [pipeloom](https://github.com/emanuel-luis/pipeloom) runs.

```console
$ pip install "pipeloom[ui]"
$ pipeloom ui --artifacts target
$ pipeloom ui --artifacts target export site/
```

- GET only, bound to 127.0.0.1, with a Host and Origin allowlist, a random token in the URL and no CORS.
- Run picker, DAG colored by the status of the run, node detail (result row, upstream and downstream), event tail and a manifest diff between two runs.
- Reads artifact files only; it never imports your models.

Documentation: https://emanuel-luis.github.io/pipeloom/latest/plugins/ui/

License: Apache-2.0.
