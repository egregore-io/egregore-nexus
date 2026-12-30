import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

export function generateObjects(registry) {
  if (!Array.isArray(registry) || !registry.length) throw new TypeError('Missing object registry');
  const classes = new Map(), wires = new Set();
  for (const entry of registry) {
    const { object, id, method, wire, capability, fields, result } = entry;
    const fail = why => { throw new TypeError(object + '.' + method + ': ' + why); };
    const check = name => {
      if (typeof name !== 'string' || !/^[A-Za-z][A-Za-z0-9]*$/.test(name) ||
          ['constructor', 'prototype', 'then', 'isCurrent'].includes(name)) fail('Invalid identifier');
    };
    if (result !== 'void' || !fields) fail('Unsupported result or fields');
    for (const name of [object, id, method]) check(name);
    const group = classes.get(object) ?? { id, snapshot: new Set(), methods: new Map() };
    if (id !== group.id || group.methods.has(method) || wires.has(wire) ||
        ![wire, capability].every(v => typeof v === 'string' && v.trim()) ||
        !Object.values(fields).includes('self.id')) fail('Conflicting or unguarded method');
    classes.set(object, group);
    wires.add(wire);
    const args = new Set();
    for (const [key, source] of Object.entries(fields)) {
      check(key);
      if (typeof source !== 'string' || !/^(self|arg)\.[A-Za-z0-9]+$/.test(source)) fail('Unsupported field ' + key);
      const [origin, name] = source.split('.');
      check(name);
      if (origin === 'arg') args.add(name);
      else if (name !== 'id') group.snapshot.add(name);
    }
    group.methods.set(method, { args: [...args], wire, fields, capability });
  }

  const banner = ' Generated from Nexus object declarations. Do not edit.';
  const js = ['//' + banner, "import { NexusObject, invoke } from './object.mjs';",
    'const methods = new Map(' + JSON.stringify(registry.map(d => [d.wire, d])) + ');'];
  const types = ['//' + banner, "export type { Answer, Completion, ObjectBinding } from './object.mjs';",
    "import { NexusObject, type ObjectBinding, type Answer } from './object.mjs';"];
  const py = ['#' + banner, 'from dataclasses import dataclass', 'from ._object import NexusObject'];
  for (const [object, { id, snapshot, methods }] of classes) {
    const header = 'export class ' + object + ' extends NexusObject {';
    js.push('', header, '  constructor(binding, snapshot) {', '    super(binding, snapshot.' + id + ');');
    types.push('', header, '  constructor(binding: ObjectBinding, snapshot: { ' +
      [id, ...snapshot].map(k => 'readonly ' + k + ': string').join('; ') + ' });');
    py.push('', '@dataclass(frozen=True)', 'class ' + object + '(NexusObject):');
    for (const key of snapshot) {
      js.push('    this.' + key + ' = snapshot.' + key + ';');
      types.push('  readonly ' + key + ': string;');
      py.push('    ' + key + ': str');
    }
    js.push('    Object.freeze(this);', '  }');
    for (const [method, { args, wire, fields, capability }] of methods) {
      if (method === 'id' || snapshot.has(method)) throw new TypeError(object + '.' + method + ' shadows snapshot');
      const params = args.join(', '), key = JSON.stringify(wire);
      const packed = Object.entries(fields).map(([key, src]) =>
        JSON.stringify(key) + ': ' + (src.startsWith('arg.') ? src.slice(4) : src));
      const values = '{ ' + packed.join(', ') + ' }';
      js.push('  static ' + method + 'Capability = methods.get(' + key + ').capability;',
        '  ' + method + '(' + params + ') { return invoke(this, methods.get(' + key + '), ' + values.replaceAll(': self.', ': this.') + '); }');
      types.push('  static readonly ' + method + 'Capability: string;',
        '  ' + method + '(' + args.map(k => k + ': string').join(', ') + '): Promise<Answer<void>>;');
      py.push('', '    async def ' + method + '(self' + args.map(k => ', ' + k + ': str').join('') + '):',
        '        return await self._call(' + JSON.stringify(capability) + ', ' + key + ', ' + values + ')');
    }
    js.push('}');
    types.push('}');
  }
  js.push('',
    'export function permits(call, scope) {',
    '  const target = call?.params, values = target?.params;',
    '  const entry = methods.get(target?.method);',
    "  const record = (v, n) => v && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === n;",
    "  const text = v => typeof v === 'string' && v.trim() && v.length <= 1024;",
    "  if (!entry || !record(call, 3) || call.mode !== 'query' || call.method !== 'live.command' ||",
    "      !record(target, 3) || !text(target.callId) || !scope.capabilities.includes(entry.capability)) return false;",
    '  const fields = Object.entries(entry.fields);',
    '  if (!record(values, fields.length) || !fields.every(([key]) => text(values[key]))) return false;',
    "  const id = values[fields.find(([, src]) => src === 'self.id')[0]];",
    '  const snapshot = scope.lookup(entry.object, id);',
    '  return snapshot?.[entry.id] === id && fields.every(([key, src]) =>',
    "    src.startsWith('arg.') || values[key] === (src === 'self.id' ? id : snapshot[src.slice(5)]));",
    '}');
  types.push('export function permits(call: unknown, scope: { capabilities: readonly string[];',
    '  lookup(object: string, id: string): Record<string, unknown> | undefined }): boolean;');
  return { python: py.join('\n') + '\n', javascript: js.join('\n') + '\n', declarations: types.join('\n') + '\n' };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const registry = new URL('../../../core/crates/nexus-contracts/commands.json', import.meta.url);
  const { python, javascript, declarations } = generateObjects(JSON.parse(readFileSync(registry, 'utf8')));
  for (const [file, text] of [['objects.mjs', javascript], ['objects.d.mts', declarations],
      ['../../python/src/egregore/nexus/objects.py', python]]) {
    const target = new URL('../src/' + file, import.meta.url);
    if (!process.argv.includes('--check')) writeFileSync(target, text);
    else if (readFileSync(target, 'utf8') !== text) throw new Error('Regenerate ' + file);
  }
}
