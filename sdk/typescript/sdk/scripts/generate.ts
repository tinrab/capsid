// Writes both src/generated/api.ts files from schema/api.json, which `cargo xtask
// api-schema` writes from the Rust model: one exported type for each
// definition. The script package, which depends on nothing, gets its own file
// with the few it shares.

import { existsSync, readFileSync, writeFileSync } from 'node:fs';

type Schema = boolean | { [key: string]: unknown };

const root = new URL('..', import.meta.url);
const input = JSON.parse(readFileSync(new URL('schema/api.json', root), 'utf8')) as {
  $defs: Record<string, Schema>;
};

function name(reference: string): string {
  return reference.replace('#/$defs/', '');
}

function key(property: string): string {
  return /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(property) ? property : JSON.stringify(property);
}

function primitive(kind: string): string {
  switch (kind) {
    case 'string':
      return 'string';
    case 'integer':
    case 'number':
      return 'number';
    case 'boolean':
      return 'boolean';
    case 'null':
      return 'null';
    case 'array':
      return 'unknown[]';
    case 'object':
      return 'Record<string, unknown>';
    default:
      return 'unknown';
  }
}

function union(members: string[]): string {
  const unique = [...new Set(members)];
  return unique.length === 1 ? unique[0] : unique.map(wrap).join(' | ');
}

function object(schema: Record<string, unknown>, indent: string): string {
  const properties = (schema.properties ?? {}) as Record<string, Schema>;
  const required = new Set((schema.required ?? []) as string[]);
  const inner = `${indent}  `;
  const lines = Object.entries(properties).map(([property, value]) => {
    const optional = required.has(property) ? '' : '?';
    return `${inner}${key(property)}${optional}: ${type(value, inner)};`;
  });
  const rest = schema.additionalProperties;
  if (rest !== undefined && rest !== false && Object.keys(properties).length === 0) {
    return `Record<string, ${rest === true ? 'unknown' : type(rest as Schema, indent)}>`;
  }
  if (lines.length === 0) {
    return 'Record<string, never>';
  }
  return `{\n${lines.join('\n')}\n${indent}}`;
}

function type(schema: Schema, indent = ''): string {
  if (schema === true) {
    return 'unknown';
  }
  if (schema === false) {
    return 'never';
  }
  if (typeof schema.$ref === 'string') {
    return name(schema.$ref);
  }
  if ('const' in schema) {
    return JSON.stringify(schema.const);
  }
  if (Array.isArray(schema.enum)) {
    return union(schema.enum.map((value) => JSON.stringify(value)));
  }
  for (const combinator of ['oneOf', 'anyOf']) {
    const options = schema[combinator];
    if (Array.isArray(options)) {
      const base = { ...schema };
      delete base[combinator];
      const members = (options as Schema[]).map((option) =>
        typeof option === 'object' && base.properties
          ? type(
              {
                ...base,
                ...option,
                required: [
                  ...((base.required ?? []) as string[]),
                  ...((option.required ?? []) as string[]),
                ],
                properties: {
                  ...(base.properties as object),
                  ...((option.properties ?? {}) as object),
                },
              },
              indent,
            )
          : type(option, indent),
      );
      return union(members);
    }
  }
  if (Array.isArray(schema.allOf)) {
    return (schema.allOf as Schema[]).map((part) => wrap(type(part, indent))).join(' & ');
  }
  const types = Array.isArray(schema.type)
    ? (schema.type as string[])
    : [schema.type as string | undefined];
  const members = types.map((each) => {
    if (each === 'array') {
      const items = schema.items as Schema | undefined;
      return items === undefined ? 'unknown[]' : `${wrap(type(items, indent))}[]`;
    }
    if (each === 'object') {
      return object(schema, indent);
    }
    if (each === undefined) {
      return schema.properties ? object(schema, indent) : 'unknown';
    }
    return primitive(each);
  });
  return union(members);
}

// A member of a union or an array's items, in parentheses when it is a union
// or an intersection itself.
function wrap(text: string): string {
  return text.startsWith('{') || !/ [|&] /.test(text) ? text : `(${text})`;
}

// The definitions that `names` reach, or all of them.
function reached(names: string[]): Set<string> {
  const found = new Set<string>();
  const visit = (definition: string): void => {
    if (found.has(definition)) {
      return;
    }
    found.add(definition);
    for (const [, next] of JSON.stringify(input.$defs[definition]).matchAll(/#\/\$defs\/(\w+)/g)) {
      visit(next);
    }
  };
  names.forEach(visit);
  return found;
}

function written(names: Set<string>, source: string): string {
  const lines = [`// Written by ${source}; don't edit by hand.`, ''];
  for (const [definition, schema] of Object.entries(input.$defs)) {
    if (names.has(definition)) {
      lines.push(`export type ${definition} = ${type(schema)};`, '');
    }
  }
  return lines.join('\n');
}

const SCRIPT_TYPES = [
  'Appended',
  'Claimed',
  'LedgerEnd',
  'LedgerShardList',
  'SnapshotObject',
  'SnapshotRef',
  'Tail',
  'Trimmed',
  'Writer',
];

const outputs = {
  'src/generated/api.ts': written(
    new Set(Object.keys(input.$defs)),
    'scripts/generate.ts from schema/api.json',
  ),
  '../script/src/generated/api.ts': written(
    reached(SCRIPT_TYPES),
    "the SDK's scripts/generate.ts from its schema/api.json",
  ),
};

// With `--check`, fails when the written types differ from the schema.
const check = process.argv.includes('--check');
for (const [path, text] of Object.entries(outputs)) {
  const output = new URL(path, root);
  if (!check) {
    writeFileSync(output, text);
  } else if (!existsSync(output) || readFileSync(output, 'utf8') !== text) {
    console.error(`${path} differs from schema/api.json; run \`pnpm generate\``);
    process.exitCode = 1;
  }
}
