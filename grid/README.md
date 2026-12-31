# SpeedyDB Grid (`grid/`)

Zero-dependency TypeScript Canvas2D virtual grid designed to replace DOM-heavy grids (AG Grid, DevExpress) for 10M–100M+ row dashboards:
- Ratio-mapped virtual scrolling beyond the browser's ~16M px element height cap.
- Only fetches visible rows via `fetchViewport(offset, limit)`.
- Hidden accessible `<table role="grid">` mirroring only visible rows for screen readers and keyboard navigation.
- Column resizing, cell selection, and Ctrl+C clipboard copy.

To connect to the SpeedyDB engine, point `fetchViewport` at your backend's `/viewport` endpoint (or in-browser typed arrays as shown in `webgpu_proto.html`).
