// A name or an ID as one segment of a route.
export function segment(value: string): string {
  return encodeURIComponent(value);
}
