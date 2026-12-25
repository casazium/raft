// The Markdown that this repository's guides are written in, as HTML: headings, paragraphs, lists (nested, with
// fences and paragraphs inside), tables, fences, code, bold, emphasis, links. No more: what it does not know stays text.
// scripts/build-site.ts uses it; there is no dependency to install.

export interface Heading { level: number; text: string; id: string }
export interface Rendered { html: string; headings: Heading[] }
export interface Options {
  /** Where a link goes instead. */
  link?: (href: string) => string;
  /** The address that a code span is a link to, given what follows it in the text; undefined: none. */
  code?: (code: string, after: string) => string | undefined;
}

export const escapeHtml = (s: string): string =>
  s.replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c] as string);

/** A heading's id, as GitHub makes it, so the anchors of the two are the same. */
export const slug = (text: string): string =>
  text.toLowerCase().replace(/[^\p{L}\p{N} _-]/gu, '').replace(/ /g, '-');

const FENCE = /^( *)(`{3,})\s*(\w*)\s*$/;
const ITEM = /^( *)([-*]|\d+\.)( +)(.*)$/;
const RULE = /^\s*\|?(\s*:?-+:?\s*\|)+(\s*:?-+:?\s*)?$/;
const HEADING = /^(#{1,6})\s+(.*?)\s*#*$/;
const indent = (s: string): number => s.length - s.trimStart().length;

export function render(source: string, options: Options = {}): Rendered {
  const headings: Heading[] = [];
  const taken = new Map<string, number>();

  function inline(text: string): string {
    let out = '';
    for (let i = 0; i < text.length;) {
      const rest = text.slice(i);
      let m: RegExpMatchArray | null;
      if ((m = rest.match(/^(`+)(?!`)([\s\S]*?[^`])\1(?!`)/))) {
        const body = m[2] as string;
        const code = /^ .*\S.* $/s.test(body) ? body.slice(1, -1) : body;
        i += m[0].length;
        const to = options.code?.(code, text.slice(i));
        const html = `<code>${escapeHtml(code)}</code>`;
        out += to === undefined ? html : `<a href="${escapeHtml(to)}">${html}</a>`;
      } else if ((m = rest.match(/^\\([\\`*_{}[\]()#+\-.!|<>])/))) {
        out += escapeHtml(m[1] as string);
        i += m[0].length;
      } else if ((m = rest.match(/^!\[([^\]]*)\]\(([^()\s]+)\)/))) {
        out += `<img src="${escapeHtml(m[2] as string)}" alt="${escapeHtml(m[1] as string)}">`;
        i += m[0].length;
      } else if ((m = rest.match(/^\[((?:!\[[^\]]*\]\([^)]*\)|[^[\]])+)\]\(([^()\s]+)\)/))) {
        const to = m[2] as string;
        const href = options.link?.(to) ?? to;
        // Only what a reader may follow: a page of ours, an anchor, or the web. A browser skips control characters before a scheme.
        out += /[\x00-\x20\x7f]/.test(href) || /^[a-z][a-z0-9+.-]*:/i.test(href) && !/^(https?|mailto):/i.test(href)
          ? escapeHtml(m[0]) : `<a href="${escapeHtml(href)}">${inline(m[1] as string)}</a>`;
        i += m[0].length;
      } else if ((m = rest.match(/^\*\*(?=\S)((?:`[^`]*`|[^`])+?)(?<=\S)\*\*/))) {
        out += `<strong>${inline(m[1] as string)}</strong>`;
        i += m[0].length;
      } else if ((m = rest.match(/^\*(?=[^\s*])((?:`[^`]*`|[^`*])+?)(?<=\S)\*(?!\*)/))) {
        out += `<em>${inline(m[1] as string)}</em>`;
        i += m[0].length;
      } else {
        m = rest.match(/^(`+|[^`\\![*]+|[\s\S])/) as RegExpMatchArray;
        out += escapeHtml(m[0]);
        i += m[0].length;
      }
    }
    return out;
  }

  /** A row's cells. A pipe inside a code span or behind a backslash is text. */
  function cells(row: string): string[] {
    const found: string[] = [];
    let cell = '';
    let code = false;
    for (const part of row.trim().replace(/^\|/, '').match(/\\\||`+|\||[^\\`|]+|\\/g) ?? []) {
      if (part.startsWith('`')) code = !code;
      if (part === '|' && !code) { found.push(cell.trim()); cell = ''; } else cell += part === '\\|' ? '|' : part;
    }
    if (cell.trim() !== '') found.push(cell.trim());
    return found;
  }

  function table(lines: string[]): string {
    const head = cells(lines[0] as string);
    const width = Math.max(head.length, cells(lines[1] as string).length);
    const row = (line: string, tag: string): string => {
      const c = cells(line);
      return `<tr>${Array.from({ length: width }, (_, i) => `<${tag}>${inline(c[i] ?? '')}</${tag}>`).join('')}</tr>`;
    };
    const top = head.some((c) => c !== '') ? `<thead>${row(lines[0] as string, 'th')}</thead>` : '';
    return `<div class="scroll" tabindex="0"><table>${top}<tbody>${lines.slice(2).map((l) => row(l, 'td')).join('')}</tbody></table></div>`;
  }

  function list(lines: string[]): string {
    const first = lines[0]?.match(ITEM) as RegExpMatchArray;
    const at = (first[1] as string).length;
    const ordered = /\d/.test(first[2] as string);
    const items: string[][] = [];
    let width = 0;
    for (const line of lines) {
      const m = line.match(ITEM);
      if (m && (m[1] as string).length === at) {
        width = at + (m[2] as string).length + (m[3] as string).length;
        items.push([m[4] as string]);
      } else {
        (items.at(-1) as string[]).push(line.slice(Math.min(indent(line), width)));
      }
    }
    // An empty line between the parts, but for one inside a fence, sets them apart.
    let fence = '';
    const loose = lines.some((l, i) => {
      const f = l.match(FENCE);
      if (f) fence = fence === '' ? f[2] as string : l.trim() === fence ? '' : fence;
      return fence === '' && l.trim() === '' && i < lines.length - 1;
    });
    const html = items.map((i) => {
      const inner = blocks(i);
      return `<li>${loose ? inner : inner.replace(/^<p>([\s\S]*?)<\/p>/, '$1')}</li>`;
    }).join('');
    const start = Number.parseInt(first[2] as string, 10);
    return ordered ? `<ol${start === 1 ? '' : ` start="${start}"`}>${html}</ol>` : `<ul>${html}</ul>`;
  }

  function blocks(lines: string[]): string {
    const out: string[] = [];
    let i = 0;
    const line = (k: number): string => lines[k] ?? '';
    const starts = (k: number): boolean => FENCE.test(line(k)) || HEADING.test(line(k)) || ITEM.test(line(k)) && !/^ *\d+\./.test(line(k))
      || /^ *1\. /.test(line(k)) || line(k).trimStart().startsWith('|') && RULE.test(line(k + 1));
    while (i < lines.length) {
      let m: RegExpMatchArray | null;
      if (line(i).trim() === '') {
        i++;
      } else if ((m = line(i).match(FENCE))) {
        const [, pad = '', ticks = '', lang = ''] = m;
        const body: string[] = [];
        for (i++; i < lines.length && line(i).trim() !== ticks; i++) body.push(line(i).slice(Math.min(indent(line(i)), pad.length)));
        if (i === lines.length) throw new Error(`a fence that never ends: ${body[0] ?? ''}`);
        i++;
        out.push(`<pre${lang ? ` data-lang="${lang}"` : ''}><code>${escapeHtml(body.join('\n'))}\n</code></pre>`);
      } else if ((m = line(i).match(HEADING))) {
        const level = (m[1] as string).length;
        const text = (m[2] as string).replace(/[`*]/g, '');
        const base = slug(text);
        const n = taken.get(base) ?? 0;
        taken.set(base, n + 1);
        const id = n === 0 ? base : `${base}-${n}`;
        headings.push({ level, text, id });
        out.push(`<h${level} id="${escapeHtml(id)}">${inline(m[2] as string)}</h${level}>`);
        i++;
      } else if (line(i).trimStart().startsWith('|') && RULE.test(line(i + 1))) {
        const from = i;
        while (line(i).trimStart().startsWith('|')) i++;
        out.push(table(lines.slice(from, i)));
      } else if ((m = line(i).match(ITEM))) {
        const from = i;
        const at = (m[1] as string).length;
        const kind = /\d/.test(m[2] as string);
        let fence = '';
        for (i++; i < lines.length; i++) {
          const f = line(i).match(FENCE);
          if (fence) { if (line(i).trim() === fence) fence = ''; continue; }
          if (line(i).trim() === '') {
            // Goes on after an empty line only with another item, or with what is indented.
            let k = i;
            while (k < lines.length && line(k).trim() === '') k++;
            const next = line(k).match(ITEM);
            if (k === lines.length || !(indent(line(k)) > at || (next && indent(line(k)) === at && /\d/.test(next[2] as string) === kind))) break;
            continue;
          }
          if (indent(line(i)) <= at && (f || HEADING.test(line(i)) || line(i - 1).trim() === '' && !ITEM.test(line(i)))) break;
          if (f) fence = f[2] as string;
        }
        out.push(list(lines.slice(from, i)));
      } else {
        const from = i;
        for (i++; i < lines.length && line(i).trim() !== '' && !starts(i); i++);
        out.push(`<p>${inline(lines.slice(from, i).map((l) => l.trim()).join('\n'))}</p>`);
      }
    }
    return out.join('\n');
  }

  return { html: blocks(source.replace(/\r\n/g, '\n').split('\n')), headings };
}
