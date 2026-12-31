/**
 * SpeedyDB Phase 5 — Zero-DOM Canvas2D Virtual Grid with Hidden Accessible ARIA Layer
 *
 * Features:
 * - Virtual scroll beyond browser max element height (ratio-mapped 100M+ rows)
 * - Engine-backed viewport fetch callback (never loads full dataset into DOM)
 * - Column resize metadata, cell selection & clipboard copy
 * - Hidden accessible HTML <table> with role="grid" ARIA semantics for screen readers
 */

export interface GridColumn {
  key: string;
  title: string;
  width: number;
  align?: "left" | "right";
}

export interface ViewportPage {
  offset: number;
  rows: (string | number)[][];
}

export interface SpeedyGridOptions {
  container: HTMLElement;
  columns: GridColumn[];
  totalRows: number;
  rowHeight?: number;
  headerHeight?: number;
  fetchViewport: (offset: number, limit: number) => ViewportPage | Promise<ViewportPage>;
  /** Engine-backed search hook for inline Ctrl+F (returns matching row indices). */
  onFind?: (query: string) => number[] | Promise<number[]>;
}

export class SpeedyGrid {
  private container: HTMLElement;
  private columns: GridColumn[];
  private totalRows: number;
  private rowHeight: number;
  private headerHeight: number;
  private fetchViewport: SpeedyGridOptions["fetchViewport"];
  private onFind?: SpeedyGridOptions["onFind"];
  private viewport: HTMLDivElement;
  private spacer: HTMLDivElement;
  private canvas: HTMLCanvasElement;
  private ctx: CanvasRenderingContext2D;
  private ariaTable: HTMLTableElement;
  private findBar: HTMLDivElement;
  private findInput: HTMLInputElement;
  private findStatus: HTMLSpanElement;
  private findMatches: number[] = [];
  private findIndex = -1;
  private selected: { row: number; col: number } | null = null;
  private rafPending = false;
  private lastPage: ViewportPage = { offset: 0, rows: [] };

  constructor(opts: SpeedyGridOptions) {
    this.container = opts.container;
    this.columns = opts.columns;
    this.totalRows = opts.totalRows;
    this.rowHeight = opts.rowHeight ?? 24;
    this.headerHeight = opts.headerHeight ?? 30;
    this.fetchViewport = opts.fetchViewport;
    this.onFind = opts.onFind;

    this.viewport = document.createElement("div");
    this.viewport.style.cssText = "position:relative;overflow:auto;height:100%;width:100%;background:#070a10;";

    // Inline Ctrl+F Find Bar (Google Sheets / VS Code style — searches the engine, not DOM)
    this.findBar = document.createElement("div");
    this.findBar.style.cssText =
      "display:none;position:sticky;top:8px;float:right;margin-right:8px;z-index:10;background:#111827;border:1px solid #334155;border-radius:8px;padding:4px 8px;gap:6px;align-items:center;font:12px system-ui;color:#e2e8f0;";
    this.findInput = document.createElement("input");
    this.findInput.type = "text";
    this.findInput.placeholder = "Find in dataset…";
    this.findInput.style.cssText = "background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:3px 6px;width:160px;";
    this.findStatus = document.createElement("span");
    this.findStatus.style.cssText = "color:#94a3b8;min-width:48px;text-align:right;";
    this.findBar.append(this.findInput, this.findStatus);
    this.findInput.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        this.findBar.style.display = "none";
        this.viewport.focus();
      } else if (e.key === "Enter") {
        void this.runFindStep(e.shiftKey ? -1 : 1);
      }
    });
    this.findInput.addEventListener("input", () => {
      this.findMatches = [];
      this.findIndex = -1;
      this.findStatus.textContent = "";
    });

    this.spacer = document.createElement("div");
    this.spacer.style.width = "100%";
    this.spacer.style.height = `${Math.min(this.totalRows * this.rowHeight, 16_000_000)}px`;

    this.canvas = document.createElement("canvas");
    this.canvas.style.cssText = "position:sticky;top:0;left:0;display:block;width:100%;height:100%;pointer-events:auto;";
    this.ctx = this.canvas.getContext("2d")!;

    // Hidden accessible DOM mirror of ONLY the visible rows for screen readers & keyboard nav
    this.ariaTable = document.createElement("table");
    this.ariaTable.setAttribute("role", "grid");
    this.ariaTable.setAttribute("aria-rowcount", String(this.totalRows));
    this.ariaTable.style.cssText =
      "position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap;";

    this.viewport.append(this.findBar, this.canvas, this.spacer, this.ariaTable);
    this.container.appendChild(this.viewport);

    this.viewport.addEventListener("scroll", () => this.scheduleRender());
    this.canvas.addEventListener("click", (e) => this.handleClick(e));
    this.viewport.addEventListener("keydown", (e) => this.handleKeydown(e));
    this.viewport.tabIndex = 0;

    this.resize();
    this.scheduleRender();
  }

  public setTotalRows(totalRows: number): void {
    this.totalRows = totalRows;
    this.ariaTable.setAttribute("aria-rowcount", String(totalRows));
    this.spacer.style.height = `${Math.min(totalRows * this.rowHeight, 16_000_000)}px`;
    this.scheduleRender();
  }

  public resizeColumn(index: number, width: number): void {
    if (this.columns[index]) {
      this.columns[index].width = Math.max(40, width);
      this.scheduleRender();
    }
  }

  public resize(): void {
    const dpr = window.devicePixelRatio || 1;
    const w = this.viewport.clientWidth || 640;
    const h = this.viewport.clientHeight || 360;
    this.canvas.width = Math.floor(w * dpr);
    this.canvas.height = Math.floor(h * dpr);
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  }

  private scheduleRender(): void {
    if (this.rafPending) return;
    this.rafPending = true;
    requestAnimationFrame(async () => {
      this.rafPending = false;
      await this.render();
    });
  }

  private visibleRowCount(): number {
    return Math.max(1, Math.floor(((this.viewport.clientHeight || 360) - this.headerHeight) / this.rowHeight));
  }

  private currentOffset(): number {
    const maxScroll = Math.max(1, this.viewport.scrollHeight - this.viewport.clientHeight);
    const ratio = this.viewport.scrollTop / maxScroll;
    const vis = this.visibleRowCount();
    return Math.min(Math.max(0, this.totalRows - vis), Math.floor(ratio * Math.max(0, this.totalRows - vis)));
  }

  private async render(): Promise<void> {
    const offset = this.currentOffset();
    const limit = this.visibleRowCount();
    const page = await this.fetchViewport(offset, limit);
    this.lastPage = page;

    const ctx = this.ctx;
    const W = this.viewport.clientWidth || 640;
    const H = this.viewport.clientHeight || 360;
    ctx.fillStyle = "#070a10";
    ctx.fillRect(0, 0, W, H);

    // Header
    ctx.fillStyle = "#162033";
    ctx.fillRect(0, 0, W, this.headerHeight);
    ctx.fillStyle = "#38bdf8";
    ctx.font = "bold 12px ui-monospace, SFMono-Regular, Menlo, monospace";
    let x = 8;
    for (const col of this.columns) {
      ctx.fillText(col.title, x, 19);
      x += col.width;
    }

    // Rows
    ctx.font = "12px ui-monospace, SFMono-Regular, Menlo, monospace";
    const tbody = document.createElement("tbody");
    for (let r = 0; r < page.rows.length; r++) {
      const y = this.headerHeight + r * this.rowHeight;
      if (r % 2 === 1) {
        ctx.fillStyle = "#0f1624";
        ctx.fillRect(0, y, W, this.rowHeight);
      }
      const tr = document.createElement("tr");
      tr.setAttribute("aria-rowindex", String(page.offset + r + 1));

      x = 8;
      const row = page.rows[r];
      for (let c = 0; c < this.columns.length; c++) {
        const col = this.columns[c];
        const cellText = String(row[c] ?? "");
        if (this.selected && this.selected.row === page.offset + r && this.selected.col === c) {
          ctx.fillStyle = "rgba(56, 189, 248, 0.25)";
          ctx.fillRect(x - 4, y, col.width, this.rowHeight);
        }
        ctx.fillStyle = c === 0 ? "#64748b" : "#e2e8f0";
        ctx.fillText(cellText, x, y + 16);

        const td = document.createElement("td");
        td.setAttribute("role", "gridcell");
        td.textContent = cellText;
        tr.appendChild(td);
        x += col.width;
      }
      tbody.appendChild(tr);
    }

    this.ariaTable.replaceChildren(tbody);
  }

  private handleClick(e: MouseEvent): void {
    const rect = this.canvas.getBoundingClientRect();
    const my = e.clientY - rect.top;
    const mx = e.clientX - rect.left;
    if (my < this.headerHeight) return;
    const r = Math.floor((my - this.headerHeight) / this.rowHeight);
    let x = 8;
    for (let c = 0; c < this.columns.length; c++) {
      if (mx >= x && mx < x + this.columns[c].width) {
        this.selected = { row: this.lastPage.offset + r, col: c };
        this.scheduleRender();
        return;
      }
      x += this.columns[c].width;
    }
  }

  private async runFindStep(dir: 1 | -1): Promise<void> {
    if (!this.onFind) {
      this.findStatus.textContent = "no hook";
      return;
    }
    if (this.findMatches.length === 0) {
      const q = this.findInput.value.trim();
      if (!q) return;
      this.findMatches = await this.onFind(q);
      this.findIndex = -1;
    }
    if (this.findMatches.length === 0) {
      this.findStatus.textContent = "0/0";
      return;
    }
    this.findIndex = (this.findIndex + dir + this.findMatches.length) % this.findMatches.length;
    const targetRow = this.findMatches[this.findIndex];
    this.selected = { row: targetRow, col: 0 };
    this.findStatus.textContent = `${this.findIndex + 1}/${this.findMatches.length}`;
    const maxScroll = Math.max(1, this.viewport.scrollHeight - this.viewport.clientHeight);
    this.viewport.scrollTop = (targetRow / Math.max(1, this.totalRows - 1)) * maxScroll;
    this.scheduleRender();
  }

  private handleKeydown(e: KeyboardEvent): void {
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "f") {
      e.preventDefault();
      this.findBar.style.display = "flex";
      this.findInput.focus();
      this.findInput.select();
      return;
    }
    if (!this.selected) return;
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "c") {
      const localR = this.selected.row - this.lastPage.offset;
      const val = this.lastPage.rows[localR]?.[this.selected.col];
      if (val !== undefined && navigator.clipboard) {
        void navigator.clipboard.writeText(String(val));
      }
    } else if (e.key === "ArrowDown") {
      this.selected.row = Math.min(this.totalRows - 1, this.selected.row + 1);
      this.scheduleRender();
    } else if (e.key === "ArrowUp") {
      this.selected.row = Math.max(0, this.selected.row - 1);
      this.scheduleRender();
    }
  }
}

/**
 * Connect SpeedyGrid directly to `speedydb serve` HTTP endpoints (`/viewport` & `/find`).
 * `token` is one of the tokens from the server's token file (use a reader token in
 * browsers). The page's origin must be passed to the server with `--allow-origin`.
 */
export function createServerDataSource(baseUrl: string, token: string): {
  fetchViewport: (offset: number, limit: number) => Promise<ViewportPage>;
  onFind: (query: string) => Promise<number[]>;
  sendBrush: (tsLo: number, tsHi: number, valMin: number, bins?: number) => Promise<unknown>;
  connectBrushSocket: (onDelta: (payload: unknown) => void) => WebSocket;
} {
  const clean = baseUrl.replace(/\/$/, "");
  // Browsers cannot set headers on WebSockets, so /ws takes the token as a query parameter.
  const wsUrl = clean.replace(/^http/, "ws") + "/ws?token=" + encodeURIComponent(token);
  const auth = { Authorization: `Bearer ${token}` };
  return {
    async fetchViewport(offset: number, limit: number): Promise<ViewportPage> {
      const res = await fetch(`${clean}/viewport?offset=${offset}&limit=${limit}`, { headers: auth });
      if (!res.ok) throw new Error(`viewport HTTP ${res.status}`);
      return (await res.json()) as ViewportPage;
    },
    async onFind(query: string): Promise<number[]> {
      const res = await fetch(`${clean}/find?q=${encodeURIComponent(query)}&limit=1000`, { headers: auth });
      if (!res.ok) throw new Error(`find HTTP ${res.status}`);
      const data = (await res.json()) as { matches: number[] };
      return data.matches ?? [];
    },
    async sendBrush(tsLo: number, tsHi: number, valMin: number, bins = 64): Promise<unknown> {
      const res = await fetch(`${clean}/brush`, {
        method: "POST",
        headers: auth,
        body: `${tsLo},${tsHi},${valMin},${bins}`,
      });
      if (!res.ok) throw new Error(`brush HTTP ${res.status}`);
      return res.json();
    },
    connectBrushSocket(onDelta: (payload: unknown) => void): WebSocket {
      const ws = new WebSocket(wsUrl);
      ws.onmessage = (ev) => {
        try {
          onDelta(JSON.parse(String(ev.data)));
        } catch {
          onDelta(ev.data);
        }
      };
      return ws;
    },
  };
}
