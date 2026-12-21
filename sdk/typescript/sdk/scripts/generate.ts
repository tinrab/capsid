// Writes src/generated/api.ts from schema/api.json, which `cargo xtask
// api-schema` writes from the Rust model: one exported type for each
// definition.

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

const lines = ["// Written by scripts/generate.ts from schema/api.json; don't edit by hand.", ''];
for (const [definition, schema] of Object.entries(input.$defs)) {
  lines.push(`export type ${definition} = ${type(schema)};`, '');
}
const output = new URL('src/generated/api.ts', root);
const text = lines.join('\n');
// With `--check`, fails when the written types differ from the schema.
if (process.argv.includes('--check')) {
  if (!existsSync(output) || readFileSync(output, 'utf8') !== text) {
    console.error('src/generated/api.ts differs from schema/api.json; run `pnpm generate`');
    process.exit(1);
  }
} else {
  writeFileSync(output, text);
}
