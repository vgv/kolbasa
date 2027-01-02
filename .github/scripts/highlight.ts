/**
 * Code as HTML with the token classes of the site, the same as on the landing page: tk-k keywords, tk-s strings,
 * tk-c comments, tk-a annotations, tk-n numbers, tk-t types, tk-f called functions, tk-p properties and named
 * arguments. The colors come from the page's CSS, light and dark alike, so no theme is involved.
 *
 * Shiki tokenizes with the TextMate grammars of VS Code. A grammar leaves many names unscoped, so a name gets its class
 * from where it stands: a capitalized one is a type, one before "(" a call, one after "." a property. Shell and PromQL,
 * for which a grammar would add little, have small tokenizers of their own.
 */

import { createHighlighter, type BundledLanguage, type ThemedToken } from 'shiki';

/**
 * The languages of the code blocks, with the name shown in a block's header and the grammar for it.
 */
export const LANGUAGES: Record<string, { name: string; grammar: string }> = {
  kotlin: { name: 'Kotlin', grammar: 'kotlin' },
  kt: { name: 'Kotlin', grammar: 'kotlin' },
  java: { name: 'Java', grammar: 'java' },
  sql: { name: 'SQL', grammar: 'sql' },
  yaml: { name: 'YAML', grammar: 'yaml' },
  yml: { name: 'YAML', grammar: 'yaml' },
  sh: { name: 'Shell', grammar: 'shell' },
  shell: { name: 'Shell', grammar: 'shell' },
  bash: { name: 'Shell', grammar: 'shell' },
  console: { name: 'Shell', grammar: 'shell' },
  xml: { name: 'XML', grammar: 'xml' },
  groovy: { name: 'Groovy', grammar: 'groovy' },
  properties: { name: 'Properties', grammar: 'properties' },
  promql: { name: 'PromQL', grammar: 'promql' },
  json: { name: 'JSON', grammar: 'json' },
};

// Shell and PromQL are tokenized here, not by Shiki
const OWN = new Set(['shell', 'promql']);
const GRAMMARS = [...new Set(Object.values(LANGUAGES).map(l => l.grammar))].filter(g => !OWN.has(g)) as BundledLanguage[];
// Shiki needs a theme to tokenize; the colors it gives are not used
const THEME = 'github-light';

const highlighter = await createHighlighter({ themes: [THEME], langs: GRAMMARS });

export function esc(text: string): string {
  return text
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#x27;');
}

function span(cls: string | null, text: string): string {
  return cls ? `<span class="tk-${cls}">${esc(text)}</span>` : esc(text);
}

/**
 * Code as HTML in the token classes of the site. A grammar this build doesn't have leaves the code plain.
 */
export function highlight(code: string, grammar: string): string {
  if (grammar === 'shell') return shell(code);
  if (grammar === 'promql') return promql(code);
  if (!(GRAMMARS as string[]).includes(grammar)) return esc(code);
  return pieces(code, grammar as BundledLanguage)
    .map(p => span(p.cls ?? null, p.text))
    .join('');
}

// ---------------------------------------------------------------------------------------------------------------------
// Languages with a grammar

interface Piece {
  text: string;
  // The class a scope gave it; undefined for a name that gets one from where it stands
  cls: string | null | undefined;
}

const NAME = /^[A-Za-z_$][\w$]*$/;

/**
 * The class of a piece of code from its scopes, the innermost first; undefined when no scope says.
 */
function scopeClass(scopes: string[], text: string, grammar: string): string | null | undefined {
  for (const scope of scopes) {
    if (scope.startsWith('comment') || scope.startsWith('punctuation.definition.comment')) return 'c';
    if (scope.startsWith('string') || scope.startsWith('punctuation.definition.string')) return 's';
    if (scope.includes('annotation')) return 'a';
    if (scope.startsWith('constant.numeric')) return 'n';
    if (scope.startsWith('constant.language')) return 'k';
    if (scope.startsWith('entity.name.function') || scope.startsWith('support.function')) {
      return /^[A-Z]/.test(text) ? 't' : 'f';
    }
    if (scope.startsWith('entity.name.type') || scope.startsWith('support.class') || scope.startsWith('support.type')
      || scope.startsWith('entity.other.inherited-class') || scope.startsWith('storage.type.primitive')
      || scope.startsWith('storage.type.generic') || scope === 'storage.type.java' || scope === 'storage.type.sql') {
      return 't';
    }
    if (scope.startsWith('entity.name.tag')) return grammar === 'yaml' ? 'p' : 'k';
    if (scope.startsWith('entity.other.attribute-name') || scope.startsWith('keyword.other.definition.ini')) return 'p';
    if (scope.startsWith('variable.other.property') || scope.startsWith('variable.other.object.property')) {
      return /^[A-Z]/.test(text) ? 't' : 'p';
    }
    if (scope.startsWith('keyword.operator')) return /^[a-z]+$/i.test(text) ? 'k' : null;
    if (scope.startsWith('keyword') || scope.startsWith('storage')) return NAME.test(text) || /^\w/.test(text) ? 'k' : null;
    if (scope.startsWith('entity.name.package') || scope.startsWith('constant.other')) return null;
    if (scope.startsWith('punctuation')) return null;
  }
  return undefined;
}

/**
 * The code cut into pieces, each with its class; a name that no scope classes is split off on its own.
 */
function pieces(code: string, grammar: BundledLanguage): Piece[] {
  const lines = highlighter.codeToTokens(code, { lang: grammar, theme: THEME, includeExplanation: true }).tokens;
  const out: Piece[] = [];
  lines.forEach((line: ThemedToken[], n: number) => {
    if (n > 0) out.push({ text: '\n', cls: null });
    for (const token of line) {
      for (const part of token.explanation ?? [{ content: token.content, scopes: [] }]) {
        const scopes = part.scopes.map(s => s.scopeName).slice(1).reverse();
        const cls = scopeClass(scopes, part.content.trim(), grammar);
        if (cls !== undefined) {
          out.push({ text: part.content, cls });
          continue;
        }
        // Unscoped text: names to be classed by where they stand, everything else as it is
        for (const m of part.content.matchAll(/[A-Za-z_$][\w$]*|\s+|[^\sA-Za-z_$]+/g)) {
          out.push({ text: m[0], cls: NAME.test(m[0]) ? undefined : null });
        }
      }
    }
  });

  // The text of the nearest piece before or after i that isn't whitespace
  const neighbor = (i: number, step: number): string => {
    for (let k = i + step; k >= 0 && k < out.length; k += step) {
      if (out[k]!.text.trim()) return out[k]!.text.trim();
    }
    return '';
  };
  out.forEach((p, i) => {
    if (p.cls !== undefined) return;
    const after = neighbor(i, 1);
    const before = neighbor(i, -1);
    if (/^[A-Z]/.test(p.text)) p.cls = 't';
    else if (after.startsWith('(')) p.cls = 'f';
    else if (before.endsWith('.') || (after.startsWith('=') && !after.startsWith('==') && /[(,]$/.test(before))) p.cls = 'p';
    else p.cls = null;
  });

  // Neighboring pieces of one class become one span
  const merged: Piece[] = [];
  for (const p of out) {
    const last = merged[merged.length - 1];
    if (last && last.cls === p.cls) last.text += p.text;
    else merged.push({ ...p });
  }
  return merged;
}

// ---------------------------------------------------------------------------------------------------------------------
// Shell and PromQL

/**
 * A shell session as HTML: the command of each line, its flags and the addresses in it, as on the landing page.
 */
function shell(code: string): string {
  let continued = false;
  return code
    .split('\n')
    .map(line => {
      let text = esc(line);
      if (line.trim() && !line.trimStart().startsWith('#')) {
        // The line after one ending in a backslash goes on with the same command
        if (!continued) text = text.replace(/^(\s*)(\S+)/, '$1<span class="tk-f">$2</span>');
        text = text.replace(/(\s)(-{1,2}[\w-]+)/g, '$1<span class="tk-k">$2</span>');
        text = text.replace(/(https?:\/\/\S+)/g, '<span class="tk-s">$1</span>');
      } else if (line.trim()) {
        text = `<span class="tk-c">${text}</span>`;
      }
      continued = line.trimEnd().endsWith('\\');
      return text;
    })
    .join('\n');
}

const PROMQL_KEYWORDS = new Set(['by', 'without', 'on', 'ignoring', 'group_left', 'group_right', 'and', 'or', 'unless', 'bool', 'offset']);

/**
 * A PromQL query as HTML: functions and aggregations, their keywords, label names, strings and numbers.
 */
function promql(code: string): string {
  const out: string[] = [];
  let braces = 0;
  const rx = /#.*|"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|\[[^\]]*\]|\d+(?:\.\d+)?[smhdwy]?\b|[A-Za-z_:][\w:]*|[{}]|\s+|./g;
  for (const m of code.matchAll(rx)) {
    const t = m[0];
    const rest = code.slice(m.index! + t.length);
    if (t === '{') braces++;
    if (t === '}') braces--;
    if (t.startsWith('#')) out.push(span('c', t));
    else if (t.startsWith('"') || t.startsWith("'")) out.push(span('s', t));
    else if (t.startsWith('[')) out.push(`[${span('n', t.slice(1, -1))}]`);
    else if (/^\d/.test(t)) out.push(span('n', t));
    else if (/^[A-Za-z_:]/.test(t)) {
      if (PROMQL_KEYWORDS.has(t)) out.push(span('k', t));
      else if (braces > 0) out.push(span('p', t));
      // A function, or an aggregation: sum(…), sum by (…) (…)
      else if (/^\s*(\(|by\b|without\b)/.test(rest)) out.push(span('f', t));
      else out.push(esc(t));
    } else out.push(esc(t));
  }
  return out.join('');
}
