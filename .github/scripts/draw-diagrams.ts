/**
 * Draws the diagrams in diagrams/, next to this script: the site shows them in place of the box-drawing blocks that
 * diagrams/diagrams.yml names. Each picture below is drawn from its block: when a block changes, change its picture here,
 * run this script, and put the block's new hash into diagrams.yml.
 *
 * Usage: bun draw-diagrams.ts [output directory]
 */

import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

const OUT = process.argv[2] ?? join(import.meta.dir, 'diagrams');

type Point = [number, number];

function esc(text: string): string {
  return text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

/**
 * A number as short as it gets: 85, not 85.0; 12.5 stays 12.5.
 */
function num(value: number): string {
  return String(Number(value.toFixed(3)));
}

class Drawing {
  private readonly items: string[] = [];

  constructor(private readonly w: number, private readonly h: number, private readonly label: string) {}

  box(x: number, y: number, w: number, h: number, cls = '') {
    this.items.push(`<rect class="dw-box ${cls}" x="${num(x)}" y="${num(y)}" width="${num(w)}" height="${num(h)}" rx="10"/>`);
  }

  text(x: number, y: number, text: string, cls = 'dw-text', anchor = 'middle') {
    const body = esc(text)
      .replaceAll('✓', '<tspan class="dw-ok">✓</tspan>')
      .replaceAll('✗', '<tspan class="dw-bad">✗</tspan>');
    this.items.push(`<text class="${cls}" x="${num(x)}" y="${num(y)}" text-anchor="${anchor}">${body}</text>`);
  }

  /**
   * A line through the points, with rounded corners, and a head at its end unless head is false.
   */
  arrow(points: Point[], cls = '', head = true, r = 10) {
    const toward = ([ax, ay]: Point, [bx, by]: Point, k: number): Point => {
      const dx = bx - ax;
      const dy = by - ay;
      const n = Math.max(Math.abs(dx), Math.abs(dy));
      return [ax + (dx / n) * k, ay + (dy / n) * k];
    };
    let d = `M${num(points[0]![0])},${num(points[0]![1])}`;
    for (let i = 1; i < points.length - 1; i++) {
      const corner = points[i]!;
      const a = toward(corner, points[i - 1]!, r);
      const b = toward(corner, points[i + 1]!, r);
      d += ` L${num(a[0])},${num(a[1])} Q${num(corner[0])},${num(corner[1])} ${num(b[0])},${num(b[1])}`;
    }
    const [xa, ya] = points[points.length - 2]!;
    const [xb, yb] = points[points.length - 1]!;
    if (!head) {
      d += ` L${num(xb)},${num(yb)}`;
      this.items.push(`<path class="dw-arrow ${cls}" d="${d}"/>`);
      return;
    }
    // The line stops at the head's base
    const ux = Math.sign(xb - xa);
    const uy = Math.sign(yb - ya);
    d += ` L${num(xb - ux * 8)},${num(yb - uy * 8)}`;
    const px = -uy;
    const py = ux;
    this.items.push(`<path class="dw-arrow ${cls}" d="${d}"/>`);
    const corners: Point[] = [
      [xb, yb],
      [xb - ux * 10 + px * 5, yb - uy * 10 + py * 5],
      [xb - ux * 10 - px * 5, yb - uy * 10 - py * 5],
    ];
    this.items.push(`<polygon class="dw-head ${cls}" points="${corners.map(([x, y]) => `${num(x)},${num(y)}`).join(' ')}"/>`);
  }

  raw(svg: string) {
    this.items.push(svg);
  }

  save(name: string) {
    const svg =
      `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${this.w} ${this.h}" role="img" aria-label="${esc(this.label)}">\n` +
      this.items.join('\n') +
      '\n</svg>\n';
    writeFileSync(join(OUT, name), svg);
  }
}

// ---- Message lifecycle

function messageLifecycle() {
  const d = new Drawing(860, 290, 'Message lifecycle: send() puts a message in SCHEDULED; it becomes READY when its delay expires; receive() moves it to IN_FLIGHT; delete() completes it. On a timeout it goes to RETRY, and receive() takes it to IN_FLIGHT again; with no attempts left it goes to DEAD.');
  const Y = 95;
  const H = 50;
  const cy = Y + H / 2;
  d.raw(`<circle class="dw-head" cx="12" cy="${cy}" r="6"/>`);
  d.arrow([[20, cy], [78, cy]]);
  d.text(48, cy - 12, 'send()', 'dw-label');
  d.box(80, Y, 130, H);
  d.text(145, cy + 6, 'SCHEDULED', 'dw-name sched');
  d.arrow([[210, cy], [278, cy]]);
  d.text(244, cy - 12, 'delay', 'dw-label');
  d.text(244, cy + 24, 'expired', 'dw-label');
  d.box(280, Y, 130, H);
  d.text(345, cy + 6, 'READY', 'dw-name');
  d.arrow([[410, cy], [498, cy]]);
  d.text(454, cy - 12, 'receive()', 'dw-label');
  d.box(500, Y, 130, H, 'flight');
  d.text(565, cy + 6, 'IN_FLIGHT', 'dw-name flight');
  d.arrow([[630, cy], [718, cy]], 'ok');
  d.text(674, cy - 12, 'delete()', 'dw-label ok');
  d.box(720, Y, 130, H, 'done');
  d.text(785, cy + 6, 'COMPLETED', 'dw-name done');
  d.box(720, 5, 130, H, 'dead');
  d.text(785, 36, 'DEAD', 'dw-name dead');
  d.arrow([[600, Y], [600, 30], [718, 30]], 'bad');
  d.text(612, 70, 'no attempts left', 'dw-label bad', 'start');
  d.box(500, 225, 130, H, 'dead');
  d.text(565, 256, 'RETRY', 'dw-name dead');
  d.arrow([[600, Y + H], [600, 223]], 'bad');
  d.text(612, 192, 'timeout,', 'dw-label bad', 'start');
  d.text(612, 210, 'attempts left', 'dw-label bad', 'start');
  d.arrow([[530, 225], [530, Y + H + 2]]);
  d.text(518, 192, 'receive()', 'dw-label', 'end');
  d.save('message-lifecycle.svg');
}

// ---- Single node and cluster

function singleNodeAndCluster() {
  const d = new Drawing(860, 292, 'A single node holds every row of q_orders. A cluster of three nodes A, B and C each holds q_orders with a third of the 1024 shards: 0..340, 341..681 and 682..1023; together they are one logical orders queue.');
  d.text(0, 18, 'Single node', 'dw-title', 'start');
  d.text(220, 18, 'Cluster (3 nodes)', 'dw-title', 'start');
  const node = (x: number, w: number, name: string, table: string, range: string, a: number, b: number) => {
    d.box(x, 40, w, 150);
    d.text(x + w / 2, 75, name, 'dw-name');
    d.text(x + w / 2, 108, table);
    d.text(x + w / 2, 148, range, 'dw-label');
    const bw = w - 36;
    d.raw(`<rect class="dw-bar" x="${x + 18}" y="162" width="${bw}" height="8" rx="4"/>`);
    d.raw(`<rect class="dw-fill" x="${(x + 18 + bw * a).toFixed(1)}" y="162" width="${(bw * (b - a)).toFixed(1)}" height="8" rx="4"/>`);
  };
  node(0, 180, 'PostgreSQL', 'q_orders', 'all rows', 0, 1);
  const nodes: [string, string][] = [['node A', 'shards 0..340'], ['node B', 'shards 341..681'], ['node C', 'shards 682..1023']];
  nodes.forEach(([name, range], i) => node(220 + i * 216, 200, name, 'q_orders', range, i / 3, (i + 1) / 3));
  for (let i = 0; i < 3; i++) {
    const x = 320 + i * 216;
    d.arrow([[x, 192], [x, 225]], '', false);
  }
  d.arrow([[320, 225], [752, 225]], '', false);
  d.arrow([[536, 225], [536, 250]], '', false);
  d.text(536, 278, 'one logical "orders" queue', 'dw-title');
  d.save('single-node-and-cluster.svg');
}

// ---- Shard migration, three pictures

function client(d: Drawing, x: number) {
  d.box(x, 40, 180, 90);
  d.text(x + 90, 70, 'client', 'dw-name');
  d.text(x + 90, 94, 'producer');
  d.text(x + 90, 116, 'consumer');
}

function nodeBox(d: Drawing, x: number, lines: string[], cls = '') {
  d.box(x, 210, 200, 120, cls);
  d.text(x + 100, 242, lines[0]!, 'dw-name');
  lines.slice(1).forEach((t, i) => {
    d.text(x + 100, 270 + i * 22, t, t.startsWith('(') || t.startsWith('not') ? 'dw-label' : 'dw-text');
  });
}

function captions(d: Drawing, lines: string[]) {
  lines.forEach((t, i) => d.text(0, 372 + i * 22, t, 'dw-label', 'start'));
}

function stable(owner: 'A' | 'B', name: string, title: string, label: string, caption: string[]) {
  const d = new Drawing(860, 405, label);
  d.text(0, 18, title, 'dw-title', 'start');
  const ax = 120;
  const bx = 500;
  const ox = owner === 'A' ? ax : bx;
  client(d, ox + 10);
  d.arrow([[ox + 70, 130], [ox + 70, 208]]);
  d.text(ox + 60, 175, 'produce', 'dw-label', 'end');
  d.arrow([[ox + 130, 210], [ox + 130, 132]]);
  d.text(ox + 140, 175, 'consume', 'dw-label', 'start');
  for (const [nx, n] of [[ax, 'A'], [bx, 'B']] as const) {
    if (n === owner) nodeBox(d, nx, [`node ${n}`, 'produce ✓', 'consume ✓']);
    else nodeBox(d, nx, [`node ${n}`, 'not serving #42'], 'idle');
  }
  captions(d, caption);
  d.save(name);
}

function shardMigrating() {
  const d = new Drawing(860, 405, 'Migrating shard 42 from node A to node B, after prepare and before finalize: the client already produces to node B; nobody consumes the shard; move drains the old rows of shard 42 from node A to node B.');
  d.text(0, 18, 'MIGRATING — shard #42 moving A → B  (after prepare, before finalize)', 'dw-title', 'start');
  client(d, 330);
  d.arrow([[470, 130], [470, 165], [600, 165], [600, 208]]);
  d.text(482, 155, 'produce', 'dw-label', 'start');
  d.arrow([[220, 208], [220, 165], [390, 165], [390, 132]], 'bad dash', false);
  d.raw('<g class="dw-cross"><circle cx="305" cy="165" r="11"/><path d="M299,159 L311,171 M311,159 L299,171"/></g>');
  d.text(208, 190, 'consume', 'dw-label bad', 'end');
  d.text(305, 195, 'no consumer', 'dw-label bad');
  nodeBox(d, 120, ['node A', 'produce ✗', 'consume ✗', '(old rows of #42)'], 'idle');
  nodeBox(d, 500, ['node B', 'produce ✓', 'consume ✗']);
  d.arrow([[322, 265], [498, 265]], 'brand');
  d.text(410, 253, 'move', 'dw-label brand');
  d.text(410, 290, 'drains rows', 'dw-label');
  captions(d, [
    'Produce already writes to node B; consume is dead (no consumer) until finalize.',
    "move drains #42's old rows from A to B; A stops handling #42 once finalized.",
  ]);
  d.save('shard-migrating.svg');
}

messageLifecycle();
singleNodeAndCluster();
stable('A', 'shard-stable-a.svg', 'STABLE — shard #42 owned by node A',
  'Stable: shard 42 is owned by node A. The client produces to node A and consumes from node A; node B is in the cluster but does not handle shard 42.',
  ['Produce writes to node A (client → A); consume reads from node A (A → client).',
    "Node B is part of the cluster but doesn't handle shard #42."]);
shardMigrating();
stable('B', 'shard-stable-b.svg', 'STABLE (after migration) — shard #42 now owned by node B',
  'Stable after the migration: shard 42 is owned by node B. The client produces to node B and consumes from node B; node A is in the cluster but no longer handles shard 42.',
  ['Produce writes to node B (client → B); consume reads from node B (B → client).',
    'Node A is part of the cluster but no longer handles shard #42.']);
