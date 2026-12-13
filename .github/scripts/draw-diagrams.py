#!/usr/bin/env python3
"""
Draws the diagrams in diagrams/, next to this script: the site shows them in place of the box-drawing blocks that
diagrams/diagrams.yml names. Each picture below is drawn from its block: when a block changes, change its picture here,
run this script, and put the block's new hash into diagrams.yml.

Usage: draw-diagrams.py [output directory]
"""

import os
import sys

OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), 'diagrams')

def esc(t): return t.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')

class D:
    def __init__(s, w, h, label):
        s.w, s.h, s.label, s.items = w, h, label, []
    def box(s, x, y, w, h, cls=''):
        s.items.append(f'<rect class="dw-box {cls}" x="{x}" y="{y}" width="{w}" height="{h}" rx="10"/>')
    def text(s, x, y, t, cls='dw-text', anchor='middle'):
        t = esc(t).replace('✓', '<tspan class="dw-ok">✓</tspan>').replace('✗', '<tspan class="dw-bad">✗</tspan>')
        s.items.append(f'<text class="{cls}" x="{x}" y="{y}" text-anchor="{anchor}">{t}</text>')
    def arrow(s, pts, cls='', head=True, r=10):
        d = f'M{pts[0][0]},{pts[0][1]}'
        for i in range(1, len(pts) - 1):
            (x0, y0), (x1, y1), (x2, y2) = pts[i - 1], pts[i], pts[i + 1]
            def toward(ax, ay, bx, by, k):
                dx, dy = bx - ax, by - ay
                n = max(abs(dx), abs(dy))
                return ax + dx / n * k, ay + dy / n * k
            a = toward(x1, y1, x0, y0, r); b = toward(x1, y1, x2, y2, r)
            d += f' L{a[0]:g},{a[1]:g} Q{x1},{y1} {b[0]:g},{b[1]:g}'
        (xa, ya), (xb, yb) = pts[-2], pts[-1]
        if head:
            # stop the line at the head's base
            ux, uy = (xb > xa) - (xb < xa), (yb > ya) - (yb < ya)
            d += f' L{xb - ux * 8:g},{yb - uy * 8:g}'
            px, py = -uy, ux
            s.items.append(f'<path class="dw-arrow {cls}" d="{d}"/>')
            s.items.append(f'<polygon class="dw-head {cls}" points="{xb},{yb} {xb - ux*10 + px*5},{yb - uy*10 + py*5} {xb - ux*10 - px*5},{yb - uy*10 - py*5}"/>')
        else:
            d += f' L{xb},{yb}'
            s.items.append(f'<path class="dw-arrow {cls}" d="{d}"/>')
    def raw(s, t): s.items.append(t)
    def save(s, name):
        svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {s.w} {s.h}" role="img" aria-label="{esc(s.label)}">\n'
               + '\n'.join(s.items) + '\n</svg>\n')
        open(os.path.join(OUT, name), 'w').write(svg)

# ---- Message lifecycle
d = D(860, 290, 'Message lifecycle: send() puts a message in SCHEDULED; it becomes READY when its delay expires; receive() moves it to IN_FLIGHT; delete() completes it. On a timeout it goes to RETRY, and receive() takes it to IN_FLIGHT again; with no attempts left it goes to DEAD.')
Y = 95; H = 50; cy = Y + H / 2
d.raw(f'<circle class="dw-head" cx="12" cy="{cy}" r="6"/>')
d.arrow([(20, cy), (78, cy)]); d.text(48, cy - 12, 'send()', 'dw-label')
d.box(80, Y, 130, H); d.text(145, cy + 6, 'SCHEDULED', 'dw-name sched')
d.arrow([(210, cy), (278, cy)]); d.text(244, cy - 12, 'delay', 'dw-label'); d.text(244, cy + 24, 'expired', 'dw-label')
d.box(280, Y, 130, H); d.text(345, cy + 6, 'READY', 'dw-name')
d.arrow([(410, cy), (498, cy)]); d.text(454, cy - 12, 'receive()', 'dw-label')
d.box(500, Y, 130, H, 'flight'); d.text(565, cy + 6, 'IN_FLIGHT', 'dw-name flight')
d.arrow([(630, cy), (718, cy)], 'ok'); d.text(674, cy - 12, 'delete()', 'dw-label ok')
d.box(720, Y, 130, H, 'done'); d.text(785, cy + 6, 'COMPLETED', 'dw-name done')
d.box(720, 5, 130, H, 'dead'); d.text(785, 36, 'DEAD', 'dw-name dead')
d.arrow([(600, Y), (600, 30), (718, 30)], 'bad'); d.text(612, 70, 'no attempts left', 'dw-label bad', 'start')
d.box(500, 225, 130, H, 'dead'); d.text(565, 256, 'RETRY', 'dw-name dead')
d.arrow([(600, Y + H), (600, 223)], 'bad'); d.text(612, 192, 'timeout,', 'dw-label bad', 'start'); d.text(612, 210, 'attempts left', 'dw-label bad', 'start')
d.arrow([(530, 225), (530, Y + H + 2)]); d.text(518, 192, 'receive()', 'dw-label', 'end')
d.save('message-lifecycle.svg')

# ---- Single node and cluster
d = D(860, 292, 'A single node holds every row of q_orders. A cluster of three nodes A, B and C each holds q_orders with a third of the 1024 shards: 0..340, 341..681 and 682..1023; together they are one logical orders queue.')
d.text(0, 18, 'Single node', 'dw-title', 'start'); d.text(220, 18, 'Cluster (3 nodes)', 'dw-title', 'start')
def node(x, w, name, table, rng, a, b):
    d.box(x, 40, w, 150)
    d.text(x + w / 2, 75, name, 'dw-name')
    d.text(x + w / 2, 108, table)
    d.text(x + w / 2, 148, rng, 'dw-label')
    bw = w - 36
    d.raw(f'<rect class="dw-bar" x="{x + 18}" y="162" width="{bw}" height="8" rx="4"/>')
    d.raw(f'<rect class="dw-fill" x="{x + 18 + bw * a:.1f}" y="162" width="{bw * (b - a):.1f}" height="8" rx="4"/>')
node(0, 180, 'PostgreSQL', 'q_orders', 'all rows', 0, 1)
for i, (n, r) in enumerate([('node A', 'shards 0..340'), ('node B', 'shards 341..681'), ('node C', 'shards 682..1023')]):
    node(220 + i * 216, 200, n, 'q_orders', r, i / 3, (i + 1) / 3)
for i in range(3):
    x = 320 + i * 216
    d.arrow([(x, 192), (x, 225)], head=False)
d.arrow([(320, 225), (752, 225)], head=False)
d.arrow([(536, 225), (536, 250)], head=False)
d.text(536, 278, 'one logical "orders" queue', 'dw-title')
d.save('single-node-and-cluster.svg')

# ---- Shard migration, three pictures
def client(d, x):
    d.box(x, 40, 180, 90)
    d.text(x + 90, 70, 'client', 'dw-name'); d.text(x + 90, 94, 'producer'); d.text(x + 90, 116, 'consumer')
def nodebox(d, x, lines, cls=''):
    d.box(x, 210, 200, 120, cls)
    d.text(x + 100, 242, lines[0], 'dw-name')
    for i, t in enumerate(lines[1:]):
        d.text(x + 100, 270 + i * 22, t, 'dw-label' if t.startswith('(') or t.startswith('not') else 'dw-text')
def captions(d, lines):
    for i, t in enumerate(lines):
        d.text(0, 372 + i * 22, t, 'dw-label', 'start')

def stable(owner, name, title, label, cap):
    d = D(860, 405, label)
    d.text(0, 18, title, 'dw-title', 'start')
    ax, bx = 120, 500
    ox = ax if owner == 'A' else bx
    client(d, ox + 10)
    d.arrow([(ox + 70, 130), (ox + 70, 208)]); d.text(ox + 60, 175, 'produce', 'dw-label', 'end')
    d.arrow([(ox + 130, 210), (ox + 130, 132)]); d.text(ox + 140, 175, 'consume', 'dw-label', 'start')
    for nx, n in ((ax, 'A'), (bx, 'B')):
        if n == owner:
            nodebox(d, nx, [f'node {n}', 'produce ✓', 'consume ✓'])
        else:
            nodebox(d, nx, [f'node {n}', 'not serving #42'], 'idle')
    captions(d, cap)
    d.save(name)

stable('A', 'shard-stable-a.svg', 'STABLE — shard #42 owned by node A',
       'Stable: shard 42 is owned by node A. The client produces to node A and consumes from node A; node B is in the cluster but does not handle shard 42.',
       ['Produce writes to node A (client → A); consume reads from node A (A → client).',
        "Node B is part of the cluster but doesn't handle shard #42."])

d = D(860, 405, 'Migrating shard 42 from node A to node B, after prepare and before finalize: the client already produces to node B; nobody consumes the shard; move drains the old rows of shard 42 from node A to node B.')
d.text(0, 18, 'MIGRATING — shard #42 moving A → B  (after prepare, before finalize)', 'dw-title', 'start')
client(d, 330)
d.arrow([(470, 130), (470, 165), (600, 165), (600, 208)]); d.text(482, 155, 'produce', 'dw-label', 'start')
d.arrow([(220, 208), (220, 165), (390, 165), (390, 132)], 'bad dash', head=False)
d.raw('<g class="dw-cross"><circle cx="305" cy="165" r="11"/><path d="M299,159 L311,171 M311,159 L299,171"/></g>')
d.text(208, 190, 'consume', 'dw-label bad', 'end'); d.text(305, 195, 'no consumer', 'dw-label bad')
nodebox(d, 120, ['node A', 'produce ✗', 'consume ✗', '(old rows of #42)'], 'idle'); 
nodebox(d, 500, ['node B', 'produce ✓', 'consume ✗'])
d.arrow([(322, 265), (498, 265)], 'brand'); d.text(410, 253, 'move', 'dw-label brand'); d.text(410, 290, 'drains rows', 'dw-label')
captions(d, ['Produce already writes to node B; consume is dead (no consumer) until finalize.',
             "move drains #42's old rows from A to B; A stops handling #42 once finalized."])
d.save('shard-migrating.svg')

stable('B', 'shard-stable-b.svg', 'STABLE (after migration) — shard #42 now owned by node B',
       'Stable after the migration: shard 42 is owned by node B. The client produces to node B and consumes from node B; node A is in the cluster but no longer handles shard 42.',
       ['Produce writes to node B (client → B); consume reads from node B (B → client).',
        'Node A is part of the cluster but no longer handles shard #42.'])
