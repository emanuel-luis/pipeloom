# Local viewer

`pipeloom-ui` is a read-only viewer for runs ([ADR-0076](../adr/0076-pipeloom-ui.md)). It reads artifact files and never imports your models.

```console
$ pip install "pipeloom[ui]"
$ pipeloom ui --artifacts target
http://127.0.0.1:52713/Qk1x...token.../
```

Open the printed URL. It carries a random token for this session; a request without it gets 404.

- Run picker: every folder under `runs/` with a manifest, newest first.
- DAG colored by the status of the selected run. Click a node for its result row (partition keys, schema changes, expectations, warnings), upstream and downstream nodes.
- Compare with: marks nodes added or changed between two runs, from the manifest checksums.
- Event tail: the events of the run, polled every two seconds.

Options: `--artifacts DIR` (the folder that holds `runs/`, default `target`), `--port N` (default a free port), `--open` (open the browser).

```console
$ pipeloom ui --artifacts target export site/
```

`export` writes `index.html`, `app.js` and `data.js`, which you can open from disk or publish. It holds the first 500 events of each run and no diff view. By default it keeps counts and schema only: watermark values, error text and event data are dropped. `--include-values` keeps them, so share such an export only with people who may see that data.

## Safety

The server answers GET only (other methods get 405), listens on 127.0.0.1, rejects a foreign Host or Origin with 403 and sends no CORS headers. Run ids are checked against a strict shape and against the folder listing, so traversal attempts, drive letters, UNC paths and reserved Windows names get 404.
