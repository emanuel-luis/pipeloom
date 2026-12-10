# Diagrams

Sources are D2 files (`<name>.d2`); the committed SVGs (`<name>.light.svg`, `<name>.dark.svg`) are generated. Pages embed both, so the site follows its palette toggle.

## Render

D2 is pinned in the Makefile (Linux x86_64; on Windows use WSL).

```bash
make d2-install      # once: pinned D2, checksum verified
make diagrams        # render every .d2 to light and dark SVGs
make diagrams-check  # fail if a committed SVG is stale (CI runs this)
make diagrams-watch NAME=context   # live preview of one diagram
```

Commit the `.d2` and both SVGs together. Never edit an SVG by hand.

## Style rules

- One idea per diagram, at most 8 nodes, `direction: right`, under about 1,300 px wide.
- Labels of 4 words or fewer; edge labels are verbs ("renders", "polls").
- No title, legend or error codes in the image. The page has the caption and the tables.
- Colour comes from the node class in `_style.d2`, never from a hard-coded fill:

| Class | Shape | Meaning |
| - | - | - |
| source | page | input: project files, manifests |
| process | rectangle | a step that compiles or runs |
| store | cylinder | output: tables, state, artifacts |
| serving | hexagon | events, sinks, UIs |
| actor | person | a person |
| external | dashed cloud | a system outside pipeloom |
| check | dashed box | contracts, tests, filters |

- Solid edges move data; dashed (`meta`) edges are control, metadata or reads.
- No sketch mode. Colours live in `_theme.d2` and `_theme-dark.d2`.
- Alt text on the page states the takeaway, not "diagram of X".

## Embedding

```markdown
![The run flow: validate, plan, run.](diagrams/how-it-works.light.svg#only-light)
![The run flow: validate, plan, run.](diagrams/how-it-works.dark.svg#only-dark)
```

Use Mermaid in the page instead only for a small sequence or state diagram where text reads better than an image.

## Terminal demo

`docs/assets/demo.svg` is a real `pipeloom validate` and `pipeloom run` session, drawn by `docs/assets/make_demo.py` with rich's SVG export (dark panel, readable on both themes). Regenerate with `make demo-svg` after output formats change.
